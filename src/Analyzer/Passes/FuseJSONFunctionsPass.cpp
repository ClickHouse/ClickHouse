#include <Analyzer/Passes/FuseJSONFunctionsPass.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>

#include <Common/MakeIntrusive.h>

#include <Functions/FusedJSONFunctions.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Parsers/ASTFunction.h>

#include <Storages/IStorage.h>
#include <Storages/ProjectionsDescription.h>

#include <algorithm>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_fuse_json_functions;
    extern const SettingsBool optimize_use_projections;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
}

namespace
{

/// Whether the tree reads from a table that is not on this server.
class RemoteStorageVisitor : public InDepthQueryTreeVisitor<RemoteStorageVisitor, true>
{
public:
    void visitImpl(const QueryTreeNodePtr & node)
    {
        StoragePtr storage;
        if (const auto * table_node = node->as<TableNode>())
            storage = table_node->getStorage();
        else if (const auto * table_function_node = node->as<TableFunctionNode>())
            storage = table_function_node->getStorage();

        if (storage && storage->isRemote())
            has_remote_storage = true;
    }

    bool has_remote_storage = false;
};

/// Whether an expression of a key of a table calls a function that can be fused.
bool hasFusableCall(const ASTPtr & ast)
{
    if (!ast)
        return false;

    if (const auto * function = ast->as<ASTFunction>(); function && isFusableJSONFunction(function->name))
        return true;

    return std::any_of(ast->children.begin(), ast->children.end(), [](const ASTPtr & child) { return hasFusableCall(child); });
}

/// A call that can be evaluated by `__JSONFused`: a function of the document, which is a string column of a table,
/// with a path of constant keys and indexes.
bool isFusableCall(const FunctionNode & function_node)
{
    if (!function_node.isOrdinaryCall() || !function_node.isResolved() || !isFusableJSONFunction(function_node.getFunctionName()))
        return false;

    const auto & arguments = function_node.getArguments().getNodes();
    if (arguments.empty())
        return false;

    /// The columns of lambdas and the other expressions are left as they are.
    const auto * document = arguments.front()->as<ColumnNode>();
    if (!document || !document->getColumnSourceOrNull() || !WhichDataType(document->getResultType()).isString())
        return false;

    for (size_t i = 1; i < arguments.size(); ++i)
    {
        const auto * constant = arguments[i]->as<ConstantNode>();
        if (!constant)
            return false;

        const auto & type = constant->getResultType();
        if (!isString(type) && !isNativeInteger(type))
            return false;
    }

    /// The functions that force the type of the result convert low cardinality columns differently, leave them alone.
    const auto & result_type = function_node.getResultType();
    return recursiveRemoveLowCardinality(result_type)->equals(*result_type);
}

/// The calls on a column of one table expression.
struct CallsOnColumn
{
    QueryTreeNodePtr column;
    /// Places of the calls in the tree, so that they can be replaced.
    std::vector<QueryTreeNodePtr *> calls;
};

using ColumnWithSource = std::pair<QueryTreeNodePtrWithHash, QueryTreeNodePtr>;

struct ColumnWithSourceHash
{
    size_t operator()(const ColumnWithSource & key) const noexcept
    {
        return key.first.hash.low64 ^ std::hash<const void *>{}(key.second.get());
    }
};

/// Collects the calls that a lambda contains.
class CollectCallsInLambdaVisitor : public InDepthQueryTreeVisitor<CollectCallsInLambdaVisitor, true>
{
public:
    explicit CollectCallsInLambdaVisitor(QueryTreeNodePtrWithHashIgnoreAliasesSet & calls_)
        : calls(calls_)
    {
    }

    bool needChildVisit(const QueryTreeNodePtr & /*parent*/, const QueryTreeNodePtr & child)
    {
        /// A subquery has its own columns, and its expressions are fused when it is visited.
        return !child->as<QueryNode>() && !child->as<UnionNode>();
    }

    void visitImpl(const QueryTreeNodePtr & node)
    {
        const auto * function_node = node->as<FunctionNode>();
        if (function_node && isFusableCall(*function_node))
            calls.emplace(node);
    }

private:
    QueryTreeNodePtrWithHashIgnoreAliasesSet & calls;
};

class CollectCallsVisitor : public InDepthQueryTreeVisitor<CollectCallsVisitor>
{
public:
    explicit CollectCallsVisitor(ContextPtr context_)
        : context(std::move(context_))
    {
    }

    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        /// The expressions of a subquery are fused when the subquery is visited, in its own context.
        /// The expression of a column belongs to the table. The calls in a lambda are not rewritten, see `blocked_calls`.
        return !parent->as<ColumnNode>() && !parent->as<LambdaNode>() && !child->as<QueryNode>() && !child->as<UnionNode>();
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        if (node->as<LambdaNode>())
        {
            CollectCallsInLambdaVisitor visitor(blocked_calls);
            visitor.visit(node);
            return;
        }

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node || !isFusableCall(*function_node))
            return;

        /// The same place is reached again through a node that has several parents.
        if (!visited_places.insert(&node).second)
            return;

        const auto & column = function_node->getArguments().getNodes().front();
        QueryTreeNodePtr source = column->as<ColumnNode>()->getColumnSourceOrNull();
        if (isMatchedByExpressions(source))
            return;

        auto [it, inserted] = column_to_index.emplace(ColumnWithSource(column, source), columns.size());
        if (inserted)
            columns.push_back({column, {}});
        columns[it->second].calls.push_back(&node);
    }

    /// In the order the columns are found, so that the plans do not depend on the addresses of the nodes.
    std::vector<CallsOnColumn> columns;

    /// The calls that a lambda contains. Such a call stays as it is, and so must the same call outside of the lambda: the planner
    /// finds the keys of `GROUP BY` that a lambda uses by the expression, and a rewritten key would not match it.
    QueryTreeNodePtrWithHashIgnoreAliasesSet blocked_calls;

private:
    /// The projections and the sorting key (to read and aggregate in its order) are matched by the expressions of the query,
    /// which would not match a fused call.
    bool isMatchedByExpressions(const QueryTreeNodePtr & source)
    {
        auto [it, inserted] = source_is_matched_by_expressions.emplace(source.get(), false);
        if (inserted)
        {
            if (const auto * table_node = source->as<TableNode>())
            {
                auto metadata = table_node->getStorage()->getInMemoryMetadataPtr(context, false);
                const bool has_projections = context->getSettingsRef()[Setting::optimize_use_projections] && !metadata->projections.empty();
                it->second = has_projections || hasFusableCall(metadata->getSortingKeyAST());
            }
        }
        return it->second;
    }

    ContextPtr context;
    std::unordered_set<QueryTreeNodePtr *> visited_places;
    std::unordered_map<ColumnWithSource, size_t, ColumnWithSourceHash> column_to_index;
    std::unordered_map<const IQueryTreeNode *, bool> source_is_matched_by_expressions;
};

/// Replaces the calls of `calls_on_column` with the elements of one `__JSONFused`, if there are at least two different calls.
void fuseCalls(
    const CallsOnColumn & calls_on_column, const QueryTreeNodePtrWithHashIgnoreAliasesSet & blocked_calls, const ContextPtr & context)
{
    /// The same call can be in several places, it is evaluated once.
    std::unordered_map<QueryTreeNodePtrWithHashIgnoreAliases, size_t> distinct_call_to_index;
    std::vector<QueryTreeNodePtr> distinct_calls;
    /// The places to replace, with the index of their call among the distinct ones.
    std::vector<std::pair<QueryTreeNodePtr *, size_t>> places;
    places.reserve(calls_on_column.calls.size());

    for (QueryTreeNodePtr * place : calls_on_column.calls)
    {
        if (blocked_calls.contains(*place))
            continue;

        auto [it, inserted] = distinct_call_to_index.emplace(*place, distinct_calls.size());
        if (inserted)
            distinct_calls.push_back(*place);
        places.emplace_back(place, it->second);
    }

    if (distinct_calls.size() < 2)
        return;

    QueryTreeNodes fused_arguments;
    fused_arguments.push_back(calls_on_column.column);
    for (const auto & call : distinct_calls)
    {
        const auto & function_node = call->as<const FunctionNode &>();
        const auto & arguments = function_node.getArguments().getNodes();

        fused_arguments.push_back(std::make_shared<ConstantNode>(function_node.getFunctionName()));
        /// Without the type, the constant would get the smallest type that holds the value.
        fused_arguments.push_back(
            std::make_shared<ConstantNode>(Field(static_cast<UInt64>(arguments.size() - 1)), make_intrusive<DataTypeUInt64>()));
        for (size_t i = 1; i < arguments.size(); ++i)
            fused_arguments.push_back(arguments[i]->clone());
    }

    auto fused_node = createResolvedFunction(context, String(FUSED_JSON_FUNCTION_NAME), std::move(fused_arguments));

    /// Every element has the type of the call it replaces, otherwise the query would have another type.
    std::vector<QueryTreeNodePtr> replacements;
    replacements.reserve(places.size());
    for (const auto & [place, call_index] : places)
    {
        auto replacement = createTupleElementFunction(context, fused_node, call_index + 1);
        if (!replacement->getResultType()->equals(*(*place)->getResultType()))
            return;
        replacements.push_back(std::move(replacement));
    }

    for (size_t i = 0; i < places.size(); ++i)
    {
        QueryTreeNodePtr & call = *places[i].first;

        /// Keep the name of the column, for the consumers that match columns by name.
        replacements[i]->setAlias(call->hasAlias() ? call->getAlias() : call->formatConvertedASTForErrorMessage());
        call = std::move(replacements[i]);
    }
}

class FuseJSONFunctionsVisitor : public InDepthQueryTreeVisitorWithContext<FuseJSONFunctionsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<FuseJSONFunctionsVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        const auto & settings = getSettings();
        if (!settings[Setting::optimize_fuse_json_functions] || settings[Setting::allow_experimental_parallel_reading_from_replicas] != 0)
            return;

        /// The columns of the outer queries are registered in the node, the nodes of the calls must stay in the tree.
        if (query_node->isCorrelated())
            return;

        /// The conditions of `WHERE` and `PREWHERE`, and the join, are left as they are, see the description of the pass.
        QueryTreeNodePtr * expressions[] = {
            &query_node->getProjectionNode(),
            &query_node->getGroupByNode(),
            &query_node->getHaving(),
            &query_node->getWindowNode(),
            &query_node->getQualify(),
            &query_node->getOrderByNode(),
            &query_node->getLimitByNode(),
        };

        CollectCallsVisitor collector(getContext());
        for (auto * expression : expressions)
        {
            if (*expression && !(*expression)->as<QueryNode>() && !(*expression)->as<UnionNode>())
                collector.visit(*expression);
        }

        for (const auto & calls_on_column : collector.columns)
            fuseCalls(calls_on_column, collector.blocked_calls, getContext());
    }
};

}

void FuseJSONFunctionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::optimize_fuse_json_functions])
        return;

    /// A query that reads from a remote table is converted to the text and sent to the other servers, which can run
    /// a version that does not know `__JSONFused`.
    RemoteStorageVisitor remote_storage_visitor;
    remote_storage_visitor.visit(query_tree_node);
    if (remote_storage_visitor.has_remote_storage)
        return;

    FuseJSONFunctionsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
