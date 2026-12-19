#include <Planner/Streaming/PlannerStreamingAggregation.h>

#include <Planner/PlannerContext.h>
#include <Planner/PlannerExpressionAnalysis.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/StreamColumnsUtils.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Streaming/Aggregation/WindowAggregationStep.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Interpreters/Context.h>

#include <Core/Settings.h>
#include <Core/Streaming/Settings.h>
#include <Core/Streaming/StreamColumns.h>

namespace DB
{

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
}

namespace
{

std::optional<NameAndTypePair> tryGetTimeAttributeOfWindow(const QueryNode & query_node)
{
    if (tryGetWindowSettings(query_node.getJoinTreeNodeTyped()))
        return tryGetStreamColumnSource(query_node.getJoinTreeNodeTyped(), StreamColumn::TimeAttribute);

    return std::nullopt;
}

size_t getNumPartitions(const Names & keys, const Settings & settings)
{
    if (keys.empty())
        return 1;
    else
        return settings[Setting::max_threads];
}

}

std::optional<PaneGrid> tryGetPaneGrid(const QueryNode & query_node)
{
    if (const auto time_attribute = tryGetTimeAttributeOfWindow(query_node))
        return PaneGrid::create(*tryGetWindowSettings(query_node.getJoinTreeNodeTyped()), *time_attribute->type);

    return std::nullopt;
}

ColumnsWithTypeAndName getStreamColumnsAfterAggregation(const QueryNode & query_node)
{
    if (const auto time_attribute = tryGetTimeAttributeOfWindow(query_node))
        return {
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::TimeAttribute)},
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::WindowStart)},
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::WindowEnd)},
        };

    return {};
}

void addStreamingAggregationStep(
    QueryPlan & query_plan,
    PlannerExpressionsAnalysisResult & expression_analysis_result,
    const PlannerContextPtr & planner_context,
    const SelectQueryOptions & select_query_options,
    UsefulSets & useful_sets,
    const QueryNode & query_node)
{
    auto & aggregation = expression_analysis_result.getAggregation();
    addExpressionStep(planner_context, query_plan, aggregation.before_aggregation_actions, {}, select_query_options, "Before GROUP BY", useful_sets, /*allow_in_to_join=*/ false);

    const auto & settings = planner_context->getQueryContext()->getSettingsRef();
    const auto & header = query_plan.getCurrentHeader();
    const auto grid = tryGetPaneGrid(query_node);
    const auto num_partitions = getNumPartitions(aggregation.aggregation_keys, settings);
    auto params = StreamingAggregationParams::create(*header, aggregation.aggregation_keys, aggregation.aggregate_descriptions, settings);

    query_plan.addStep(std::make_unique<WindowAggregationStep>(header, std::move(params), *grid, getStreamColumnName(StreamColumn::TimeAttribute), num_partitions));
}

}
