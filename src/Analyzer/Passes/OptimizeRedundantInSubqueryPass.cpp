#include <Analyzer/Passes/OptimizeRedundantInSubqueryPass.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_redundant_in_subquery;
}

namespace
{

bool isInFunctionName(const String & function_name)
{
    return function_name == "in" || function_name == "globalIn" || function_name == "nullIn" || function_name == "globalNullIn";
}

/// A non-`Nullable` comparable type without nested types, such as a number, a string or a date.
/// A `NULL` is not found in a set by `in`, so a `NULL` value of `k` would not pass `k IN (SELECT k FROM t)`.
bool isSupportedColumnType(const DataTypePtr & type)
{
    const auto unwrapped_type = removeLowCardinality(type);
    return !unwrapped_type->isNullable() && !unwrapped_type->haveSubtypes() && unwrapped_type->isComparable();
}

/// Each read of the column returns the values that are stored in the table, and does not compute them:
/// a default expression such as `now()` or `rand()` is computed on each read for a part without the column.
bool isStoredColumnWithoutDefault(const TableNode & table_node, const ColumnNode & column_node)
{
    if (column_node.hasExpression())
        return false;

    const auto & storage_snapshot = table_node.getStorageSnapshot();
    if (!storage_snapshot || !storage_snapshot->metadata)
        return false;

    const auto * column_description = storage_snapshot->metadata->getColumns().tryGet(column_node.getColumnName());
    if (!column_description)
        return false;

    return column_description->default_desc.kind == ColumnDefaultKind::Default
        && !column_description->default_desc.expression
        && column_description->type->equals(*column_node.getColumnType());
}

/// A subquery `SELECT [DISTINCT] k FROM t`. Returns the column node of `k`, or nullptr.
const ColumnNode * getColumnOfSimpleSubquery(const QueryNode & subquery)
{
    if (!subquery.isResolved()
        || subquery.isCorrelated()
        || subquery.isRecursiveWith()
        || subquery.hasSettingsChanges()
        || subquery.hasWith()
        || subquery.hasPrewhere()
        || subquery.hasWhere()
        || subquery.hasGroupBy()
        || subquery.isGroupByAll()
        || subquery.isGroupByWithTotals()
        || subquery.hasHaving()
        || subquery.hasWindow()
        || subquery.hasQualify()
        || subquery.hasOrderBy()
        || subquery.isOrderByAll()
        || subquery.isShuffle()
        || subquery.hasInterpolate()
        || subquery.hasLimitBy()
        || subquery.isLimitByAll()
        || subquery.hasLimit()
        || subquery.hasLimitAfter()
        || subquery.hasLimitUntil()
        || subquery.hasOffset())
        return nullptr;

    const auto & projection_nodes = subquery.getProjection().getNodes();
    if (projection_nodes.size() != 1)
        return nullptr;

    const auto * column_node = projection_nodes.front()->as<ColumnNode>();
    if (!column_node || column_node->getColumnSourceOrNull().get() != subquery.getJoinTreeNode().get())
        return nullptr;

    return column_node;
}

bool haveSameModifiers(const TableNode & lhs, const TableNode & rhs)
{
    const auto & lhs_modifiers = lhs.getTableExpressionModifiers();
    const auto & rhs_modifiers = rhs.getTableExpressionModifiers();

    if (lhs_modifiers.has_value() != rhs_modifiers.has_value())
        return false;

    if (!lhs_modifiers)
        return true;

    /// `STREAM` reads new rows, which could be different for each read.
    return !lhs_modifiers->hasStream() && !rhs_modifiers->hasStream() && *lhs_modifiers == *rhs_modifiers;
}

/// Checks whether `node` is `k IN (SELECT k FROM t)`, where `k` is a column of `t`, and `t` is the FROM of `query_node`.
bool isRedundantIn(const QueryTreeNodePtr & node, const QueryNode & query_node)
{
    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || !isInFunctionName(function_node->getFunctionName()))
        return false;

    const auto & arguments = function_node->getArguments().getNodes();
    if (arguments.size() != 2)
        return false;

    const auto & join_tree = query_node.getJoinTreeNode();
    const auto * table_node = join_tree->as<TableNode>();
    if (!table_node)
        return false;

    const auto * column_node = arguments[0]->as<ColumnNode>();
    if (!column_node || column_node->getColumnSourceOrNull().get() != join_tree.get())
        return false;

    const auto * subquery_node = arguments[1]->as<QueryNode>();
    if (!subquery_node)
        return false;

    const auto * subquery_column_node = getColumnOfSimpleSubquery(*subquery_node);
    if (!subquery_column_node)
        return false;

    const auto * subquery_table_node = subquery_node->getJoinTreeNode()->as<TableNode>();
    if (!subquery_table_node)
        return false;

    /// Other storages may return different rows for each read, e.g. `GenerateRandom`, `Kafka`, or `URL`.
    const auto & storage = table_node->getStorage();
    if (!storage || storage != subquery_table_node->getStorage() || !storage->isMergeTree())
        return false;

    if (!haveSameModifiers(*table_node, *subquery_table_node))
        return false;

    if (column_node->getColumnName() != subquery_column_node->getColumnName()
        || !column_node->getColumnType()->equals(*subquery_column_node->getColumnType())
        || !isSupportedColumnType(column_node->getColumnType()))
        return false;

    return isStoredColumnWithoutDefault(*table_node, *column_node) && isStoredColumnWithoutDefault(*subquery_table_node, *subquery_column_node);
}

/// Returns the filter without the redundant `IN` conjuncts, or nullptr if nothing is left of it.
/// The nodes of the filter are not modified, because they can be shared with other clauses by an alias.
QueryTreeNodePtr removeRedundantInConjuncts(const QueryTreeNodePtr & node, const QueryNode & query_node, const ContextPtr & context)
{
    if (isRedundantIn(node, query_node))
        return nullptr;

    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || function_node->getFunctionName() != "and")
        return node;

    QueryTreeNodes new_arguments;
    bool changed = false;
    for (const auto & argument : function_node->getArguments().getNodes())
    {
        auto new_argument = removeRedundantInConjuncts(argument, query_node, context);
        if (new_argument != argument)
            changed = true;
        if (new_argument)
            new_arguments.push_back(std::move(new_argument));
    }

    if (!changed)
        return node;

    if (new_arguments.empty())
        return nullptr;

    /// A lone argument of another type, such as `Float64`, is not a valid filter, so it is kept in `and(argument, 1)`.
    if (new_arguments.size() == 1 && new_arguments.front()->getResultType()->equals(*function_node->getResultType()))
        return std::move(new_arguments.front());

    if (new_arguments.size() == 1)
        new_arguments.push_back(std::make_shared<ConstantNode>(static_cast<UInt8>(1)));

    auto and_function_node = std::make_shared<FunctionNode>("and");
    and_function_node->markAsOperator();
    and_function_node->getArguments().getNodes() = std::move(new_arguments);
    resolveOrdinaryFunctionNodeByName(*and_function_node, "and", context);
    return and_function_node;
}

class OptimizeRedundantInSubqueryVisitor : public InDepthQueryTreeVisitorWithContext<OptimizeRedundantInSubqueryVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeRedundantInSubqueryVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (!getSettings()[Setting::optimize_redundant_in_subquery])
            return;

        auto * query_node = node->as<QueryNode>();
        if (!query_node || !query_node->getJoinTreeNode() || !query_node->getJoinTreeNode()->as<TableNode>())
            return;

        if (query_node->hasWhere())
            query_node->getWhere() = removeRedundantInConjuncts(query_node->getWhere(), *query_node, getContext());

        if (query_node->hasPrewhere())
            query_node->getPrewhere() = removeRedundantInConjuncts(query_node->getPrewhere(), *query_node, getContext());
    }
};

}

void OptimizeRedundantInSubqueryPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OptimizeRedundantInSubqueryVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
