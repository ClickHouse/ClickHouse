#include <Analyzer/Passes/RemoveUnusedProjectionColumnsPass.h>

#include <Functions/FunctionFactory.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Analyzer/traverseQueryTree.h>

#include <Core/Settings.h>

#include <Interpreters/Context.h>

#include <optional>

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

/// We cannot remove from the projection of a subquery: the aggregate functions, if they decide whether the query
/// returns a row for an empty input; `arrayJoin`; any column of a query or of a union that needs all its columns.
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

    /// A query without `GROUP BY` returns a row for an empty input only while it has aggregate functions,
    /// so all its aggregate functions are kept.
    bool has_group_by = query_node.hasGroupBy();

    /// With `GROUP BY` the planner removes the constant keys only while the query has aggregate functions
    /// (see `analyzeAggregation`), and the result can depend on it in two cases. A grouping set that has only
    /// constant keys becomes a set without keys, which returns a row for an empty input. And if
    /// `empty_result_for_aggregation_by_constant_keys_on_empty_set` is disabled, a query whose keys are all constant
    /// returns a row for an empty input. Another pass can make a key constant later, so the keys are not looked at:
    /// in these two cases the query does not lose its last aggregate function.
    bool needs_aggregate_function = has_group_by
        && (query_node.isGroupByWithGroupingSets()
            || !query_node.getContext()->getSettingsRef()[Setting::empty_result_for_aggregation_by_constant_keys_on_empty_set]);

    std::optional<size_t> first_column_with_aggregate_function;
    bool uses_aggregate_function = false;

    for (size_t i = 0; i < projection_nodes_size; ++i)
    {
        const auto & projection_node = projection_nodes[i];
        bool has_aggregate_function = hasAggregateFunctionNodes(projection_node);

        if ((!has_group_by && has_aggregate_function) || hasFunctionNode(projection_node, "arrayJoin"))
            used_projection_columns_indexes.insert(i);

        if (has_aggregate_function)
        {
            if (!first_column_with_aggregate_function)
                first_column_with_aggregate_function = i;

            uses_aggregate_function |= used_projection_columns_indexes.contains(i);
        }
    }

    if (needs_aggregate_function && first_column_with_aggregate_function && !uses_aggregate_function)
        used_projection_columns_indexes.insert(*first_column_with_aggregate_function);
}

}

void RemoveUnusedProjectionColumnsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr /*context*/)
{
    QueryTreeNodes nodes_to_visit = { query_tree_node };

    while (!nodes_to_visit.empty())
    {
        auto node_to_visit = std::move(nodes_to_visit.back());
        nodes_to_visit.pop_back();

        std::unordered_set<QueryTreeNodePtr> subqueries_nodes_to_visit;
        std::unordered_map<QueryTreeNodePtr, std::unordered_set<std::string>> node_to_used_columns;

        /// Initialize map with query and union nodes in the FROM clause
        if (auto * query_node = node_to_visit->as<QueryNode>())
        {
            for (const auto & table_expression : extractTableExpressions(query_node->getJoinTreeNodeTyped()))
                if (isQueryOrUnionNode(table_expression))
                    node_to_used_columns.emplace(table_expression, std::unordered_set<std::string>());
        }

        /// Collect information about what columns are used in the query.
        traverseQueryTree(node_to_visit,
            [&subqueries_nodes_to_visit, &node_to_used_columns](
                const QueryTreeNodePtr & /*parent*/,
                const QueryTreeNodePtr & child
            )
            {
                if (isQueryOrUnionNode(child))
                {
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
            if (used_projection_indexes.empty())
                used_projection_indexes.insert(0);

            if (auto * union_node = query_or_union_node->as<UnionNode>())
                union_node->removeUnusedProjectionColumns(used_projection_indexes);
            else if (auto * query_node = query_or_union_node->as<QueryNode>())
                query_node->removeUnusedProjectionColumns(used_projection_indexes);
        }

        for (const auto & subquery_node_to_visit : subqueries_nodes_to_visit)
            nodes_to_visit.push_back(subquery_node_to_visit);
    }
}

}
