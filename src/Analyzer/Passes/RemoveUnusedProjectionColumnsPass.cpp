#include <Analyzer/Passes/RemoveUnusedProjectionColumnsPass.h>

#include <Functions/FunctionFactory.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Analyzer/traverseQueryTree.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool empty_result_for_aggregation_by_constant_keys_on_empty_set;
}

namespace
{

std::unordered_set<size_t> convertUsedColumnNamesToUsedProjectionIndexes(const QueryTreeNodePtr & query_or_union_node, const std::unordered_set<std::string> & used_column_names)
{
    std::unordered_set<size_t> result;

    auto * union_node = query_or_union_node->as<UnionNode>();
    auto * query_node = query_or_union_node->as<QueryNode>();

    const auto & projection_columns = query_node ? query_node->getProjectionColumns() : union_node->computeProjectionColumns();
    size_t projection_columns_size = projection_columns.size();

    for (size_t i = 0; i < projection_columns_size; ++i)
    {
        const auto & projection_column = projection_columns[i];
        if (used_column_names.contains(projection_column.name))
            result.insert(i);
    }

    return result;
}

/// We cannot remove aggregate functions, if query does not contain GROUP BY or arrayJoin from subquery projection
/// With empty_result_for_aggregation_by_constant_keys_on_empty_set = 0 neither with GROUP BY: when its keys are, or later
/// passes make them, constant, the query returns a row for an empty input only while it has aggregate functions.
void updateUsedProjectionIndexes(const QueryTreeNodePtr & query_or_union_node, std::unordered_set<size_t> & used_projection_columns_indexes)
{
    if (auto * union_node = query_or_union_node->as<UnionNode>())
    {
        /// Only a `UNION ALL` can lose a column. In the other unions a column that is not read still decides
        /// which rows the union returns, and a recursive CTE reads its own columns,
        /// see `UnionNode::removeUnusedProjectionColumns`.
        ///
        /// Such a union can be one of the queries of a `UNION ALL`, and then the other queries of this `UNION ALL`
        /// have to keep all the columns as well, because all the queries of a union have the same number of columns.
        /// So all the columns are marked as used, instead of only skipping the union.
        bool keeps_all_columns = union_node->getUnionMode() != SelectUnionMode::UNION_ALL || union_node->hasRecursiveCTETable();

        if (keeps_all_columns)
        {
            auto union_projection_columns = union_node->computeProjectionColumns();
            size_t union_projection_columns_size = union_projection_columns.size();

            for (size_t i = 0; i < union_projection_columns_size; ++i)
                used_projection_columns_indexes.insert(i);

            return;
        }

        for (auto & query_node : union_node->getQueries().getNodes())
            updateUsedProjectionIndexes(query_node, used_projection_columns_indexes);
        return;
    }

    const auto & query_node = query_or_union_node->as<const QueryNode &>();
    const auto & projection_nodes = query_node.getProjection().getNodes();
    size_t projection_nodes_size = projection_nodes.size();

    /// If the query uses DISTINCT, all of its projection columns are
    /// significant — `DISTINCT` deduplicates over the full row of selected
    /// columns, so removing any of them changes the result.
    /// The pass-level guard in `run` skips DISTINCT queries that are direct
    /// FROM-children, but a DISTINCT query reached through a `UNION ALL`
    /// is processed here (via the recursion above) and would otherwise
    /// have its columns silently pruned.
    if (query_node.isDistinct())
    {
        for (size_t i = 0; i < projection_nodes_size; ++i)
            used_projection_columns_indexes.insert(i);
        return;
    }

    bool keep_aggregates = !query_node.hasGroupBy()
        || !query_node.getContext()->getSettingsRef()[Setting::empty_result_for_aggregation_by_constant_keys_on_empty_set];

    for (size_t i = 0; i < projection_nodes_size; ++i)
    {
        const auto & projection_node = projection_nodes[i];
        if ((keep_aggregates && hasAggregateFunctionNodes(projection_node)) || hasFunctionNode(projection_node, "arrayJoin"))
            used_projection_columns_indexes.insert(i);
    }
}

/// EXCEPT and INTERSECT compare the kept column, the next step of a recursive CTE reads it, INTERPOLATE refers to it
/// by name, and it decides which ARRAY JOIN arrays are kept, whose sizes may differ. A storage may return rows that
/// depend on the columns read, see `IStorage::returnsSameRowsForAnyColumns`.
bool canReplaceKeptColumnWithConstant(const QueryTreeNodePtr & query_or_union_node)
{
    auto * union_node = query_or_union_node->as<UnionNode>();
    if (!union_node)
    {
        const auto & query_node = query_or_union_node->as<QueryNode &>();
        if (query_node.hasInterpolate())
            return false;

        auto table_expressions = extractTableExpressions(query_node.getJoinTreeNodeTyped(), true /* add_array_join */, true /* recursive */);
        return std::all_of(table_expressions.begin(), table_expressions.end(), [](const auto & node)
        {
            switch (node->getNodeType())
            {
                case QueryTreeNodeType::ARRAY_JOIN:
                    return false;
                case QueryTreeNodeType::TABLE:
                    return node->template as<TableNode &>().getStorage()->returnsSameRowsForAnyColumns();
                case QueryTreeNodeType::TABLE_FUNCTION:
                    return node->template as<TableFunctionNode &>().getStorage()->returnsSameRowsForAnyColumns();
                default:
                    return true;
            }
        });
    }

    const auto & queries = union_node->getQueries().getNodes();
    return union_node->getUnionMode() == SelectUnionMode::UNION_ALL && !union_node->hasRecursiveCTETable()
        && std::all_of(queries.begin(), queries.end(), canReplaceKeptColumnWithConstant);
}

void replaceKeptColumnWithConstant(const QueryTreeNodePtr & query_or_union_node)
{
    if (auto * union_node = query_or_union_node->as<UnionNode>())
    {
        for (const auto & query : union_node->getQueries().getNodes())
            replaceKeptColumnWithConstant(query);
        return;
    }

    auto & query_node = query_or_union_node->as<QueryNode &>();
    auto constant = std::make_shared<ConstantNode>(UInt64(1));
    /// Column aliases such as `AS t(a, b)` are already applied to the projection names
    query_node.setProjectionAliasesToOverride({});
    query_node.resolveProjectionColumns({{query_node.getProjectionColumns().front().name, constant->getResultType()}});
    query_node.getProjection().getNodes().front() = std::move(constant);
}

void setIsRemovalOfUnusedColumnsDeferred(IQueryTreeNode & query_or_union_node, bool value)
{
    if (auto * query_node = query_or_union_node.as<QueryNode>())
        query_node->setIsRemovalOfUnusedColumnsDeferred(value);
    else
        query_or_union_node.as<UnionNode &>().setIsRemovalOfUnusedColumnsDeferred(value);
}

}

QueryTreeNodePtr RemoveUnusedProjectionColumnsPass::removeDeferred(const QueryTreeNodePtr & query_or_union_node, ContextPtr context)
{
    const auto * query_node = query_or_union_node->as<QueryNode>();
    const auto * union_node = query_or_union_node->as<UnionNode>();

    const bool is_deferred = query_node
        ? query_node->isRemovalOfUnusedColumnsDeferred()
        : (union_node && union_node->isRemovalOfUnusedColumnsDeferred());

    if (!is_deferred)
        return query_or_union_node;

    auto result = query_or_union_node->clone();
    setIsRemovalOfUnusedColumnsDeferred(*result, false);

    RemoveUnusedProjectionColumnsPass().run(result, std::move(context));
    return result;
}

void RemoveUnusedProjectionColumnsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr /*context*/)
{
    struct NodeToVisit
    {
        QueryTreeNodePtr node;
        /// The outermost query, or one of the queries of the outermost union.
        bool is_outermost = false;
    };

    VectorWithMemoryTracking<NodeToVisit> nodes_to_visit;
    nodes_to_visit.push_back({.node = query_tree_node, .is_outermost = true});

    while (!nodes_to_visit.empty())
    {
        auto [node_to_visit, is_outermost] = std::move(nodes_to_visit.back());
        nodes_to_visit.pop_back();

        std::unordered_set<QueryTreeNodePtr> subqueries_nodes_to_visit;
        std::unordered_map<QueryTreeNodePtr, std::unordered_set<std::string>> node_to_used_columns;

        /// The subqueries of `IN` that stay as they are, with everything inside: see the comment in the header.
        const bool defer_subqueries_of_in = header_must_not_change && is_outermost;
        UnorderedSetWithMemoryTracking<const IQueryTreeNode *> deferred_subqueries;

        /// Initialize map with query and union nodes in the FROM clause
        if (auto * query_node = node_to_visit->as<QueryNode>())
        {
            for (const auto & table_expression : extractTableExpressions(query_node->getJoinTreeNodeTyped()))
                if (isQueryOrUnionNode(table_expression))
                    node_to_used_columns.emplace(table_expression, std::unordered_set<std::string>());
        }

        /// Collect information about what columns are used in the query.
        traverseQueryTree(node_to_visit,
            [&subqueries_nodes_to_visit, &node_to_used_columns, &deferred_subqueries, defer_subqueries_of_in](
                const QueryTreeNodePtr & /*parent*/,
                const QueryTreeNodePtr & child
            )
            {
                if (defer_subqueries_of_in)
                {
                    /// The function is visited before its arguments.
                    const auto * function_node = child->as<FunctionNode>();
                    if (function_node && isNameOfInFunction(function_node->getFunctionName()))
                    {
                        const auto & arguments = function_node->getArguments().getNodes();
                        if (arguments.size() == 2 && isQueryOrUnionNode(arguments[1]))
                        {
                            setIsRemovalOfUnusedColumnsDeferred(*arguments[1], true);
                            deferred_subqueries.insert(arguments[1].get());
                        }
                    }
                }

                if (isQueryOrUnionNode(child))
                {
                    if (!deferred_subqueries.contains(child.get()))
                        subqueries_nodes_to_visit.insert(child);

                    auto * query_node = child->as<QueryNode>();
                    auto * union_node = child->as<UnionNode>();

                    const auto & correlated_columns = query_node != nullptr ? query_node->getCorrelatedColumns() : union_node->getCorrelatedColumns();
                    for (const auto & correlated_column : correlated_columns)
                    {
                        auto * column_node = correlated_column->as<ColumnNode>();
                        auto column_source_node = column_node->getColumnSource();
                        auto column_source_node_type = column_source_node->getNodeType();
                        if (column_source_node_type == QueryTreeNodeType::QUERY || column_source_node_type == QueryTreeNodeType::UNION)
                        {
                            if (auto it = node_to_used_columns.find(column_source_node); it != node_to_used_columns.end())
                                it->second.insert(column_node->getColumnName());
                        }
                    }
                    return false;
                }
                return true;
            },
            [&node_to_used_columns](const QueryTreeNodePtr & node)
            {
                const auto node_type = node->getNodeType();
                if (node_type != QueryTreeNodeType::COLUMN)
                    return;

                auto & column_node = node->as<ColumnNode &>();
                if (column_node.getColumnName() == "__grouping_set")
                    return;

                auto column_source_node = column_node.getColumnSource();

                auto it = node_to_used_columns.find(column_source_node);
                /// If the source node is not found in the map then:
                /// 1. Tt's either not a Query or Union node.
                /// 2. It's a correlated column and it comes from the outer scope.
                if (it != node_to_used_columns.end())
                {
                    it->second.insert(column_node.getColumnName());
                }
            });

        /// Pass information about used columns to subqueries and remove unused projection columns
        for (auto & [query_or_union_node, used_columns] : node_to_used_columns)
        {
            /// can't remove columns from distinct, see example - 03023_remove_unused_column_distinct.sql
            if (auto * query_node = query_or_union_node->as<QueryNode>())
            {
                if (query_node->isDistinct())
                    continue;
            }

            auto used_projection_indexes = convertUsedColumnNamesToUsedProjectionIndexes(query_or_union_node, used_columns);
            updateUsedProjectionIndexes(query_or_union_node, used_projection_indexes);

            /// Keep at least 1 column if used projection columns are empty
            bool no_column_is_used = used_projection_indexes.empty();
            if (no_column_is_used)
                used_projection_indexes.insert(0);

            if (auto * union_node = query_or_union_node->as<UnionNode>())
                union_node->removeUnusedProjectionColumns(used_projection_indexes);
            else if (auto * query_node = query_or_union_node->as<QueryNode>())
                query_node->removeUnusedProjectionColumns(used_projection_indexes);

            /// Then the planner reads only what the other clauses need, or the cheapest column, like for `count()` over a table
            if (no_column_is_used && canReplaceKeptColumnWithConstant(query_or_union_node))
                replaceKeptColumnWithConstant(query_or_union_node);
        }

        /// The queries of the outermost union give the names to its columns as well.
        const bool subqueries_are_outermost = is_outermost && node_to_visit->as<UnionNode>() != nullptr;

        for (const auto & subquery_node_to_visit : subqueries_nodes_to_visit)
            nodes_to_visit.push_back({.node = subquery_node_to_visit, .is_outermost = subqueries_are_outermost});
    }
}

}
