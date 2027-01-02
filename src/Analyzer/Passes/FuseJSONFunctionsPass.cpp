#include <Analyzer/Passes/FuseJSONFunctionsPass.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>

#include <Common/MakeIntrusive.h>

#include <Functions/FusedJSONFunctions.h>
#include <Functions/IFunction.h>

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
#include <array>
#include <functional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_fuse_json_functions;
    extern const SettingsBool optimize_use_projections;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
}

namespace
{

/// Every element of the result of `__JSONFused` has all of its calls in the expression, so the planning of a query is
/// quadratic in their number. More calls on a column are evaluated by several functions, each parses the document once.
constexpr size_t max_calls_in_fused_function = 16;

/// The stages of the evaluation of an expression of a query that evaluate it for different rows, from the earliest. A call is
/// fused only with the calls of the same stage, otherwise the fused function would evaluate a call for the rows that the stage
/// of the call does not need: the projection is evaluated for the rows that remain after the sorting and `LIMIT`, and
/// the expressions of `ORDER BY` for the rows that remain after `HAVING`.
enum class Stage : uint8_t
{
    /// Before the aggregation, for all the rows: the keys of `GROUP BY` and the arguments of the aggregate functions.
    Aggregation,
    /// After the aggregation, for all the rows (groups): `HAVING`.
    Having,
    /// For the rows that remain after `HAVING`: `ORDER BY` and `LIMIT BY`.
    Sorting,
    /// For the rows that remain after the sorting and `LIMIT`: the projection.
    Projection,
};

constexpr size_t stages_count = 4;

/// Whether the predicate holds for the storage of a table or of a table function in the tree, the subqueries included.
class AnyStorageVisitor : public InDepthQueryTreeVisitor<AnyStorageVisitor, true>
{
public:
    explicit AnyStorageVisitor(std::function<bool(const IStorage &)> predicate_)
        : predicate(std::move(predicate_))
    {
    }

    bool needChildVisit(const QueryTreeNodePtr & /*parent*/, const QueryTreeNodePtr & /*child*/) const { return !found; }

    void visitImpl(const QueryTreeNodePtr & node)
    {
        StoragePtr storage;
        if (const auto * table_node = node->as<TableNode>())
            storage = table_node->getStorage();
        else if (const auto * table_function_node = node->as<TableFunctionNode>())
            storage = table_function_node->getStorage();

        if (storage && predicate(*storage))
            found = true;
    }

    bool found = false;

private:
    std::function<bool(const IStorage &)> predicate;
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

/// Whether the planner can match the expressions of the query with the expressions of the storage: the projections and the keys
/// of a table, that a fused call would not match. The storages that read other tables and the views are not looked into.
bool isStorageMatchedByExpressions(const IStorage & storage, const ContextPtr & context)
{
    if (storage.readsFromOtherTables() || storage.isView())
        return true;

    auto metadata = storage.getInMemoryMetadataPtr(context, false);
    const bool has_projections = context->getSettingsRef()[Setting::optimize_use_projections] && !metadata->projections.empty();
    return has_projections || hasFusableCall(metadata->getSortingKeyAST()) || hasFusableCall(metadata->getPartitionKeyAST());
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

/// Whether the calls in the arguments of the function are left as they are. A window function evaluates its arguments
/// for the rows of the windows, before the other expressions that are evaluated for the rows that remain after them.
/// A function with the short-circuit evaluation, as `if` and `and` are, evaluates an argument only for the rows that need it,
/// while a fused call is evaluated for all the rows.
bool leavesArgumentsAlone(const FunctionNode & function_node)
{
    if (function_node.isWindowCall())
        return true;

    if (!function_node.isOrdinaryCall() || !function_node.isResolved())
        return false;

    IFunctionBase::ShortCircuitSettings settings;
    return function_node.getFunction()->isShortCircuit(settings, function_node.getArguments().getNodes().size());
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

/// Collects the calls that an expression contains, to leave them as they are.
class BlockCallsVisitor : public InDepthQueryTreeVisitor<BlockCallsVisitor, true>
{
public:
    explicit BlockCallsVisitor(QueryTreeNodePtrWithHashIgnoreAliasesSet & calls_)
        : calls(calls_)
    {
    }

    bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child)
    {
        /// A subquery has its own columns, and its expressions are fused when it is visited.
        /// The expression of a column belongs to the table.
        return !parent->as<ColumnNode>() && !child->as<QueryNode>() && !child->as<UnionNode>();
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

    /// Collects the calls of an expression of the query, which is evaluated in the stage.
    void collect(QueryTreeNodePtr & expression, Stage expression_stage)
    {
        if (!expression || expression->as<QueryNode>() || expression->as<UnionNode>())
            return;

        stage = expression_stage;
        visit(expression);
    }

    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        /// The expressions of a subquery are fused when the subquery is visited, in its own context.
        /// The expression of a column belongs to the table. The calls in a lambda or in the arguments of some functions
        /// are not rewritten, see `blocked_calls`. The arguments of an aggregate function are visited by `visitImpl`.
        if (parent->as<ColumnNode>() || parent->as<LambdaNode>() || child->as<QueryNode>() || child->as<UnionNode>())
            return false;

        const auto * function_node = parent->as<FunctionNode>();
        return !function_node || !(leavesArgumentsAlone(*function_node) || function_node->isAggregationCall());
    }

    void visitImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();

        if (node->as<LambdaNode>() || (function_node && leavesArgumentsAlone(*function_node)))
        {
            BlockCallsVisitor visitor(blocked_calls);
            visitor.visit(node);
            return;
        }

        if (!function_node)
            return;

        if (function_node->isAggregationCall())
        {
            /// The arguments are evaluated before the aggregation, wherever the aggregate function is.
            const Stage expression_stage = std::exchange(stage, Stage::Aggregation);
            for (auto & argument : function_node->getArguments().getNodes())
                visit(argument);
            stage = expression_stage;
            return;
        }

        if (!isFusableCall(*function_node))
            return;

        /// The same call can be in several stages, it is evaluated once, in the earliest one, and the other expressions use its column.
        auto [stage_it, stage_inserted] = call_to_stage.emplace(node, stage);
        if (!stage_inserted)
            stage_it->second = std::min(stage_it->second, stage);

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

    /// The calls that are left as they are: the calls that a lambda, a window function, a function with the short-circuit
    /// evaluation, or an expression that is not collected contains, as a condition. Such a call stays as it is, and so must
    /// the same call elsewhere: for example the planner finds the keys of `GROUP BY` that a lambda uses by the expression,
    /// and a rewritten key would not match it. A call of a condition is evaluated once, and its column is used by the other
    /// expressions, so a fused call would be evaluated again. A node of a condition can be the node of another expression too,
    /// as the expression of an alias of `WITH` is.
    QueryTreeNodePtrWithHashIgnoreAliasesSet blocked_calls;

    /// The stage of every call, the earliest one that has it.
    std::unordered_map<QueryTreeNodePtrWithHashIgnoreAliases, Stage> call_to_stage;

private:
    /// The projections and the keys of the tables (to read and aggregate in the order of the sorting key, and to aggregate the
    /// partitions independently) are matched by the expressions of the query, which would not match a fused call. The planner
    /// matches them through the subqueries and the views, so the tables that the source reads are all looked into.
    bool isMatchedByExpressions(const QueryTreeNodePtr & source)
    {
        auto [it, inserted] = source_is_matched_by_expressions.emplace(source.get(), false);
        if (inserted)
        {
            AnyStorageVisitor visitor([this](const IStorage & storage) { return isStorageMatchedByExpressions(storage, context); });
            visitor.visit(source);
            it->second = visitor.found;
        }
        return it->second;
    }

    ContextPtr context;
    Stage stage = Stage::Projection;
    std::unordered_set<QueryTreeNodePtr *> visited_places;
    std::unordered_map<ColumnWithSource, size_t, ColumnWithSourceHash> column_to_index;
    std::unordered_map<const IQueryTreeNode *, bool> source_is_matched_by_expressions;
};

/// Replaces the calls with the indexes in [begin, end) among the distinct calls with the elements of one `__JSONFused`,
/// if there are at least two of them.
void fuseDistinctCalls(
    const QueryTreeNodePtr & column,
    const std::vector<QueryTreeNodePtr> & distinct_calls,
    size_t begin,
    size_t end,
    const std::vector<std::pair<QueryTreeNodePtr *, size_t>> & places,
    const ContextPtr & context)
{
    if (end - begin < 2)
        return;

    QueryTreeNodes fused_arguments;
    fused_arguments.push_back(column);
    for (size_t call_index = begin; call_index < end; ++call_index)
    {
        const auto & function_node = distinct_calls[call_index]->as<const FunctionNode &>();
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
    std::vector<std::pair<QueryTreeNodePtr *, QueryTreeNodePtr>> replacements;
    for (const auto & [place, call_index] : places)
    {
        if (call_index < begin || call_index >= end)
            continue;

        auto replacement = createTupleElementFunction(context, fused_node, call_index - begin + 1);
        if (!replacement->getResultType()->equals(*(*place)->getResultType()))
            return;
        replacements.emplace_back(place, std::move(replacement));
    }

    for (auto & [place, replacement] : replacements)
    {
        QueryTreeNodePtr & call = *place;

        /// Keep the name of the column, for the consumers that match columns by name.
        replacement->setAlias(call->hasAlias() ? call->getAlias() : call->formatConvertedASTForErrorMessage());
        call = std::move(replacement);
    }
}

/// Replaces the calls at `call_places` with the elements of `__JSONFused`.
void fuseCallsAtPlaces(const QueryTreeNodePtr & column, const std::vector<QueryTreeNodePtr *> & call_places, const ContextPtr & context)
{
    /// The same call can be in several places, it is evaluated once.
    std::unordered_map<QueryTreeNodePtrWithHashIgnoreAliases, size_t> distinct_call_to_index;
    std::vector<QueryTreeNodePtr> distinct_calls;
    /// The places to replace, with the index of their call among the distinct ones.
    std::vector<std::pair<QueryTreeNodePtr *, size_t>> places;
    places.reserve(call_places.size());

    for (QueryTreeNodePtr * place : call_places)
    {
        auto [it, inserted] = distinct_call_to_index.emplace(*place, distinct_calls.size());
        if (inserted)
            distinct_calls.push_back(*place);
        places.emplace_back(place, it->second);
    }

    for (size_t begin = 0; begin < distinct_calls.size(); begin += max_calls_in_fused_function)
    {
        const size_t end = std::min(begin + max_calls_in_fused_function, distinct_calls.size());
        fuseDistinctCalls(column, distinct_calls, begin, end, places, context);
    }
}

/// Fuses the calls on a column, the calls of every stage separately.
void fuseCalls(const CallsOnColumn & calls_on_column, const CollectCallsVisitor & collector, const ContextPtr & context)
{
    std::array<std::vector<QueryTreeNodePtr *>, stages_count> places_of_stages;

    for (QueryTreeNodePtr * place : calls_on_column.calls)
    {
        if (!collector.blocked_calls.contains(*place))
            places_of_stages[static_cast<size_t>(collector.call_to_stage.at(*place))].push_back(place);
    }

    for (const auto & places : places_of_stages)
        fuseCallsAtPlaces(calls_on_column.column, places, context);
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

        /// The expressions of `INTERPOLATE` are matched to the columns of the query by the nodes, which would not be there.
        if (query_node->hasInterpolate())
            return;

        /// With `group_by_use_nulls` the analyzer makes the expressions that are equal to a key `Nullable` where they are used,
        /// in the queries with `ROLLUP`, `CUBE`, `GROUPING SETS` and `WITH TOTALS`. A call is not equal to the same call in the key
        /// any more, a key that is replaced would not be found by the other expressions, which are matched to the keys by the nodes,
        /// and they would be evaluated from the document again. `WITH TOTALS` is skipped whatever `group_by_use_nulls_with_totals` is.
        if (settings[Setting::group_by_use_nulls]
            && (query_node->isGroupByWithRollup() || query_node->isGroupByWithCube() || query_node->isGroupByWithGroupingSets()
                || query_node->isGroupByWithTotals()))
            return;

        CollectCallsVisitor collector(getContext());

        /// Only the calls of these expressions are replaced, the calls of every other expression of the query are left as they are:
        /// the conditions (`WHERE`, `PREWHERE`, `QUALIFY`), the join, the windows, `LIMIT AFTER` and `LIMIT UNTIL`, which keep the
        /// nodes of their expressions or are evaluated for other rows, see the description of the pass.
        const std::array<std::pair<QueryTreeNodePtr *, Stage>, 5> collected_expressions = {{
            {&query_node->getProjectionNode(), Stage::Projection},
            {&query_node->getGroupByNode(), Stage::Aggregation},
            {&query_node->getHaving(), Stage::Having},
            {&query_node->getOrderByNode(), Stage::Sorting},
            {&query_node->getLimitByNode(), Stage::Sorting},
        }};

        BlockCallsVisitor block_visitor(collector.blocked_calls);
        for (const auto & child : query_node->getChildren())
        {
            const bool is_collected = std::any_of(
                collected_expressions.begin(),
                collected_expressions.end(),
                [&](const auto & expression) { return expression.first == &child; });

            if (child && !is_collected && !child->as<QueryNode>() && !child->as<UnionNode>())
                block_visitor.visit(child);
        }

        for (const auto & [expression, stage] : collected_expressions)
            collector.collect(*expression, stage);

        for (const auto & calls_on_column : collector.columns)
            fuseCalls(calls_on_column, collector, getContext());
    }
};

}

void FuseJSONFunctionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::optimize_fuse_json_functions])
        return;

    /// A query that reads from a remote table is converted to the text and sent to the other servers, which can run
    /// a version that does not know `__JSONFused`.
    AnyStorageVisitor remote_storage_visitor([](const IStorage & storage) { return storage.isRemote(); });
    remote_storage_visitor.visit(query_tree_node);
    if (remote_storage_visitor.found)
        return;

    FuseJSONFunctionsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
