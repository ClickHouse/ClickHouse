#include <Planner/Streaming/validateStreamingQueryNode.h>
#include <Planner/Streaming/PlannerStreamingAggregation.h>

#include <Planner/PlannerQueryProcessingInfo.h>
#include <Planner/Utils.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/StreamColumnsUtils.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Analyzer/traverseQueryTree.h>

#include <Interpreters/Context.h>

#include <DataTypes/IDataType.h>

#include <Core/Settings.h>

#include <Common/Exception.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool exact_rows_before_limit;
    extern const SettingsBool extremes;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsBool use_query_cache;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_STREAM;
}

namespace
{

void rejectIf(bool condition, std::string_view construct)
{
    if (condition)
        throw Exception(ErrorCodes::ILLEGAL_STREAM, "{} is not supported over an unbounded STREAM", construct);
}

bool hasStreamColumnInGroupBy(const QueryNode & query_node)
{
    bool has_stream_column = false;
    traverseQueryTree(query_node.getGroupByNode(),
        [](const QueryTreeNodePtr & parent, const QueryTreeNodePtr &) { return !isQueryOrUnionNode(parent); },
        [&](const QueryTreeNodePtr & node) { has_stream_column |= tryGetStreamColumnOfFunctionNode(node).has_value(); });

    return has_stream_column;
}

void validateStreamingAggregation(const QueryTreeNodePtr & query_tree)
{
    const auto & query_node = query_tree->as<QueryNode &>();
    const auto & settings = query_node.getContext()->getSettingsRef();

    const bool has_aggregation = query_node.hasGroupBy() || query_node.isGroupByWithTotals() || query_node.hasHaving() || hasAggregateFunctionNodes(query_tree);
    if (!has_aggregation)
        return;

    const auto grid = tryGetPaneGrid(query_node);
    if (!grid)
    {
        /// Without a window, an aggregation is supported only if it emits every group as soon as it is complete, which is
        /// the case when a key of `GROUP BY` is the current time computed for every block. This is decided by the plan
        /// optimization (see `applyCurrentTimeOrderToAggregation`) and checked by `AggregatingStep::requireFlushOnOrderKeyChange`.
        /// Here only the constructs that cannot be aggregated in this way are rejected.
        rejectIf(query_node.isGroupByWithTotals(), "WITH TOTALS");
        rejectIf(query_node.isGroupByWithRollup() || query_node.isGroupByWithCube() || query_node.isGroupByWithGroupingSets(), "ROLLUP, CUBE or GROUPING SETS");
        rejectIf(!query_node.hasGroupBy(), "HAVING or an aggregate function without GROUP BY and without a window");
        return;
    }

    rejectIf(grid && grid->slide != grid->size, "GROUP BY, HAVING or an aggregate function with a HOP window");
    rejectIf(query_node.isGroupByWithTotals(), "WITH TOTALS");
    rejectIf(query_node.isGroupByWithRollup() || query_node.isGroupByWithCube() || query_node.isGroupByWithGroupingSets(), "ROLLUP, CUBE or GROUPING SETS");
    rejectIf(hasStreamColumnInGroupBy(query_node), "A stream column in a GROUP BY key");
    rejectIf(settings[Setting::group_by_overflow_mode] != OverflowMode::THROW, "The setting group_by_overflow_mode other than throw");
}

}

void validateStreamingQueryNode(const QueryTreeNodePtr & query_tree, const PlannerQueryProcessingInfo & query_processing_info)
{
    const auto & query_node = query_tree->as<QueryNode &>();
    const auto & join_tree = query_node.getJoinTreeNode();
    const auto & settings = query_node.getContext()->getSettingsRef();

    auto join_tree_type = join_tree->getNodeType();
    rejectIf(join_tree_type == QueryTreeNodeType::JOIN || join_tree_type == QueryTreeNodeType::CROSS_JOIN, "JOIN");
    rejectIf(join_tree_type == QueryTreeNodeType::ARRAY_JOIN, "ARRAY JOIN");
    rejectIf(queryHasWithTotalsInAnySubqueryInJoinTree(query_tree), "WITH TOTALS in a subquery");

    bool has_correlated_subquery = false;
    traverseQueryTree(query_tree,
        [&](const QueryTreeNodePtr & parent, const QueryTreeNodePtr &) { return parent == query_tree || !isQueryOrUnionNode(parent); },
        [&](const QueryTreeNodePtr & node) { has_correlated_subquery |= isCorrelatedQueryOrUnionNode(node); });
    rejectIf(has_correlated_subquery, "A correlated subquery");

    validateStreamingAggregation(query_tree);

    rejectIf(query_node.hasWindow() || query_node.hasQualify() || hasWindowFunctionNodes(query_tree), "A window function");
    rejectIf(query_node.hasOrderBy(), "ORDER BY");
    rejectIf(query_node.isShuffle(), "SHUFFLE");
    rejectIf(query_node.isLimitWithTies(), "LIMIT WITH TIES");
    rejectIf(query_node.hasLimitAfter() || query_node.hasLimitUntil(), "LIMIT AFTER or LIMIT UNTIL");

    auto is_negative_or_fractional = [](const QueryTreeNodePtr & node) { return node && !isUInt64(node->getResultType()); };
    bool has_negative_or_fractional_limit = is_negative_or_fractional(query_node.getLimit()) || is_negative_or_fractional(query_node.getOffset())
                                         || is_negative_or_fractional(query_node.getLimitByLimit()) || is_negative_or_fractional(query_node.getLimitByOffset());
    rejectIf(has_negative_or_fractional_limit, "A negative or fractional LIMIT or OFFSET");

    rejectIf(query_node.hasLimit() && settings[Setting::exact_rows_before_limit], "LIMIT with the setting exact_rows_before_limit");
    rejectIf(settings[Setting::extremes], "The setting extremes");
    rejectIf(settings[Setting::use_query_cache], "The setting use_query_cache");
    rejectIf(query_processing_info.getFromStage() != QueryProcessingStage::FetchColumns, "A read up to a stage other than FetchColumns");
    rejectIf(query_processing_info.getToStage() != QueryProcessingStage::Complete, "A processing stage other than Complete");
}

}
