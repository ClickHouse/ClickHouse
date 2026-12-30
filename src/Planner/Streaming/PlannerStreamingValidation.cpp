#include <Planner/Streaming/PlannerStreamingValidation.h>
#include <Planner/Streaming/PlannerStreamingAggregation.h>

#include <Planner/Utils.h>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/StreamColumnsUtils.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Analyzer/traverseQueryTree.h>

#include <Interpreters/Context.h>
#include <Interpreters/SelectQueryOptions.h>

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
    rejectIf(!grid, "GROUP BY, HAVING or an aggregate function without a window");
    rejectIf(query_node.isGroupByWithTotals(), "WITH TOTALS");
    rejectIf(query_node.isGroupByWithRollup() || query_node.isGroupByWithCube() || query_node.isGroupByWithGroupingSets(), "ROLLUP, CUBE or GROUPING SETS");
    rejectIf(hasStreamColumnInGroupBy(query_node), "A stream column in a GROUP BY key");
    rejectIf(settings[Setting::group_by_overflow_mode] != OverflowMode::THROW, "The setting group_by_overflow_mode other than throw");
}

}

void validateStreamingQueryNode(const QueryTreeNodePtr & query_tree, const SelectQueryOptions & select_query_options)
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
    rejectIf(settings[Setting::extremes] && !select_query_options.only_analyze, "The setting extremes");
    rejectIf(settings[Setting::use_query_cache], "The setting use_query_cache");
    rejectIf(select_query_options.to_stage != QueryProcessingStage::Complete, "A processing stage other than Complete");
    rejectIf(select_query_options.build_logical_plan, "A logical plan for another server");
}

void validateStreamingUnionNode(const QueryTreeNodePtr & query_tree, const SelectQueryOptions & select_query_options)
{
    const auto & union_node = query_tree->as<UnionNode &>();
    const auto & settings = union_node.getContext()->getSettingsRef();
    const auto union_mode = union_node.getUnionMode();

    rejectIf(union_mode != SelectUnionMode::UNION_ALL && union_mode != SelectUnionMode::UNION_DISTINCT, "INTERSECT or EXCEPT");
    rejectIf(settings[Setting::use_query_cache], "The setting use_query_cache");
    rejectIf(select_query_options.to_stage != QueryProcessingStage::Complete, "A processing stage other than Complete");
    rejectIf(select_query_options.build_logical_plan, "A logical plan for another server");
}

void validateStreamingReadStage(QueryProcessingStage::Enum from_stage)
{
    rejectIf(from_stage != QueryProcessingStage::FetchColumns, "A read up to a stage other than FetchColumns");
}

}
