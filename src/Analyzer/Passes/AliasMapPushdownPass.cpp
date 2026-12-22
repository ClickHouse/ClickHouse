#include <Analyzer/Passes/AliasMapPushdownPass.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/trySimplifyMapLookup.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>

#include <fmt/format.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_map_alias_pushdown;
}

namespace
{

struct TableColKey
{
    const TableNode * table = nullptr;
    String col_name;

    bool operator==(const TableColKey & other) const = default;
};

struct TableColKeyHash
{
    size_t operator()(const TableColKey & key) const
    {
        SipHash hash;
        hash.update(key.table);
        hash.update(key.col_name.size());
        hash.update(key.col_name);
        return hash.get64();
    }
};

bool isConstArrayElementFirstArg(const IQueryTreeNode * parent, const IQueryTreeNode * child)
{
    const auto * fn = parent ? parent->as<FunctionNode>() : nullptr;
    if (!fn || !fn->isResolved() || !fn->isOrdinaryCall() || fn->getFunctionName() != "arrayElement")
        return false;
    const auto & args = fn->getArguments().getNodes();
    if (args.size() != 2 || args[0].get() != child)
        return false;
    const auto * key_const = args[1]->as<ConstantNode>();
    return key_const && !key_const->isNull();
}

using TableColumns = UnorderedSetWithMemoryTracking<TableColKey, TableColKeyHash>;

void collectTableColumnRefs(const QueryTreeNodePtr & node, TableColumns & out, bool grouping = false, const IQueryTreeNode * parent = nullptr)
{
    if (!node || isQueryOrUnionNode(node))
        return;

    if (const auto * column = node->as<ColumnNode>())
    {
        if (grouping && isConstArrayElementFirstArg(parent, column))
            return;
        auto source = column->getColumnSourceOrNull();
        if (const auto * table = source ? source->as<TableNode>() : nullptr)
            out.insert(TableColKey{table, column->getColumnName()});
        if (column->hasExpression())
            collectTableColumnRefs(column->getExpression(), out, grouping);
        return;
    }

    const auto * next_parent = node->getNodeType() == QueryTreeNodeType::LIST ? parent : node.get();
    for (const auto & child : node->getChildren())
        collectTableColumnRefs(child, out, grouping, next_parent);
}

/// Stop at logical columns to preserve their privileges. Restrict inline inputs
/// to avoid discarding a throwing expression such as `throwIf` in an unused value.
bool collectLookupInputs(const QueryTreeNodePtr & node, const TableNode & table, VectorWithMemoryTracking<String> & names)
{
    if (!node)
        return false;
    if (node->as<ConstantNode>())
        return true;
    if (const auto * column = node->as<ColumnNode>())
    {
        if (column->getColumnSourceOrNull().get() != &table)
            return false;
        const auto inputs = column->getAccessCheckColumnNames();
        names.insert(names.end(), inputs.begin(), inputs.end());
        return true;
    }

    const auto * fn = node->as<FunctionNode>();
    if (!fn || !fn->isResolved() || !fn->isOrdinaryCall())
        return false;

    const auto & name = fn->getFunctionName();
    const auto * map_type = typeid_cast<const DataTypeMap *>(fn->getResultType().get());
    if (!map_type || (name != "map" && name != "mapUpdate"))
        return false;

    /// Eliminating a constructor must not eliminate an implicit conversion.
    const auto & args = fn->getArguments().getNodes();
    for (size_t i = 0; i < args.size(); ++i)
    {
        /// An inline argument can hide a throwing expression behind a table alias.
        if (const auto * column = args[i]->as<ColumnNode>(); column && column->hasExpression())
            return false;
        const auto input = args[i]->getResultType();
        if (name == "mapUpdate")
        {
            const auto * input_map = typeid_cast<const DataTypeMap *>(input.get());
            if (!input_map || !haveCompatibleMapLookupKeys(*input_map, *map_type)
                || !isSameType(*input_map->getValueType(), *map_type->getValueType()))
                return false;
        }
        else if (!isSameType(*input, *(i % 2 == 0 ? map_type->getKeyType() : map_type->getValueType())))
            return false;

        if (!collectLookupInputs(args[i], table, names))
            return false;
    }
    return true;
}

class AliasPushdownPrecheckVisitor : public InDepthQueryTreeVisitorWithContext<AliasPushdownPrecheckVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<AliasPushdownPrecheckVisitor>;
    using Base::Base;

    TableColumns forbidden_cols;

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr &)
    {
        return parent->getNodeType() != QueryTreeNodeType::TABLE_FUNCTION;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * qn = node->as<QueryNode>())
        {
            for (const auto & gb_node : qn->getGroupBy().getNodes())
                collectTableColumnRefs(gb_node, forbidden_cols, true);

            for (const auto & corr_node : qn->getCorrelatedColumns().getNodes())
                collectTableColumnRefs(corr_node, forbidden_cols);
        }
    }
};

class AliasMapPushdownVisitor : public InDepthQueryTreeVisitorWithContext<AliasMapPushdownVisitor>
{
public:
    AliasMapPushdownVisitor(ContextPtr context_, AliasPushdownPrecheckVisitor precheck_)
        : InDepthQueryTreeVisitorWithContext(std::move(context_))
        , precheck(std::move(precheck_))
    {}

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr &)
    {
        /// A grouping key can also appear inside a lambda. Visit both occurrences.
        /// `collectLookupInputs` rejects references to lambda arguments.
        return parent->getNodeType() != QueryTreeNodeType::TABLE_FUNCTION;
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * qn = node->as<QueryNode>())
            query_node_stack.push_back(qn);
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            if (!query_node_stack.empty())
                query_node_stack.pop_back();
            return;
        }

        const auto & settings = getSettings();
        if (!settings[Setting::optimize_map_alias_pushdown])
            return;

        if (query_node_stack.empty())
            return;

        auto * fn = node->as<FunctionNode>();
        if (!fn || !fn->isResolved() || !fn->isOrdinaryCall())
            return;

        const auto & args = fn->getArguments().getNodes();
        if (args.size() != 2 || !args[1]->as<ConstantNode>())
            return;

        const auto * map_column = args[0]->as<ColumnNode>();
        if (!(map_column && map_column->hasExpression()) && !args[0]->as<FunctionNode>())
            return;
        if (!isMap(args[0]->getResultType()))
            return;

        const auto & query = *query_node_stack.back();
        const auto & source = query.getJoinTreeNode();
        const auto * table_node = source ? source->as<TableNode>() : nullptr;
        /// A constant lookup is only constant for rows of its source table. Joins and
        /// subtotal rows can supply defaults or NULLs even when the lookup itself folds.
        if (!table_node || table_node->getStorage()->isRemote()
            || query.isGroupByWithRollup() || query.isGroupByWithCube() || query.isGroupByWithGroupingSets() || query.isGroupByWithTotals())
            return;

        VectorWithMemoryTracking<String> inputs;
        if (!collectLookupInputs(args[0], *table_node, inputs) || inputs.empty())
            return;

        if (!precheck.forbidden_cols.empty())
        {
            TableColumns columns;
            collectTableColumnRefs(args[0], columns);
            for (const auto & column : columns)
                if (precheck.forbidden_cols.contains(column))
                    return;
        }

        auto pushed_expr = trySimplifyMapLookup(*fn, getContext(), [table_node](const ColumnNode & column) -> QueryTreeNodePtr
        {
            if (column.getColumnSourceOrNull().get() != table_node)
                return nullptr;
            return column.getExpression();
        });
        if (!pushed_expr)
            return;

        /// Lookups with the same simplified result can require different privileges.
        const auto expr_hash = node->getTreeHash();
        const String synthetic_name = fmt::format("__map_lookup_{:016x}_{:016x}", expr_hash.low64, expr_hash.high64);

        auto wrapped = std::make_shared<ColumnNode>(
            NameAndTypePair{synthetic_name, fn->getResultType()},
            std::move(pushed_expr),
            query.getJoinTreeNodeTyped());
        wrapped->setPushdownMetadata(std::move(inputs), *node);
        if (fn->hasAlias())
            wrapped->setAlias(fn->getAlias());
        node = std::move(wrapped);
    }

private:
    AliasPushdownPrecheckVisitor precheck;
    VectorWithMemoryTracking<const QueryNode *> query_node_stack;
};

}

void AliasMapPushdownPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::optimize_map_alias_pushdown]
        || context->canUseParallelReplicasOnInitiator()
        || context->canUseOffsetParallelReplicas()
        || context->canUseParallelReplicasCustomKey())
        return;

    AliasPushdownPrecheckVisitor precheck(context);
    precheck.visit(query_tree_node);

    AliasMapPushdownVisitor visitor(std::move(context), std::move(precheck));
    visitor.visit(query_tree_node);
}

}
