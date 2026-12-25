#include <Planner/Streaming/PlannerStreamingAggregation.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerExpressionAnalysis.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/StreamColumnsUtils.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Streaming/Aggregation/GlobalAggregationStep.h>
#include <Processors/QueryPlan/Streaming/Aggregation/WindowAggregationStep.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Interpreters/Context.h>
#include <Interpreters/getEffectiveMaxThreads.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <Core/Streaming/Settings.h>
#include <Core/Streaming/StreamColumns.h>

namespace DB
{

namespace
{

std::optional<NameAndTypePair> tryGetTimeAttributeOfUnboundedStream(const QueryNode & query_node)
{
    const auto stream_settings = tryGetStreamSettings(query_node.getJoinTreeNodeTyped());
    if (stream_settings && stream_settings->subscribe_for_updates)
        return tryGetStreamColumnSource(query_node.getJoinTreeNodeTyped(), StreamColumn::TimeAttribute);

    return std::nullopt;
}

AggregateDescription makeTimeAttributeAggregate(const DataTypePtr & time_attribute_type)
{
    AggregateFunctionProperties properties;

    return AggregateDescription{
        .function = AggregateFunctionFactory::instance().get("max", NullsAction::EMPTY, {time_attribute_type}, {}, properties),
        .parameters = {},
        .argument_names = {getStreamColumnName(StreamColumn::TimeAttribute)},
        .column_name = getStreamColumnName(StreamColumn::TimeAttribute),
    };
}

size_t getNumPartitions(const Names & keys, const Context & context)
{
    if (keys.empty())
        return 1;
    else
        return getEffectiveMaxThreads(context);
}

void addWindowAggregationStep(QueryPlan & query_plan, const Context & context, const AggregationAnalysisResult & aggregation, const PaneGrid & grid)
{
    const auto & header = query_plan.getCurrentHeader();
    const auto num_partitions = getNumPartitions(aggregation.aggregation_keys, context);
    auto params = StreamingAggregationParams::create(*header, aggregation.aggregation_keys, aggregation.aggregate_descriptions, context.getSettingsRef());

    query_plan.addStep(std::make_unique<WindowAggregationStep>(header, std::move(params), grid, num_partitions));
}

void addGlobalAggregationStep(QueryPlan & query_plan, const Context & context, const AggregationAnalysisResult & aggregation, const QueryNode & query_node)
{
    auto aggregates = aggregation.aggregate_descriptions;
    if (const auto time_attribute = tryGetTimeAttributeOfUnboundedStream(query_node))
        aggregates.push_back(makeTimeAttributeAggregate(time_attribute->type));

    const auto & header = query_plan.getCurrentHeader();
    const auto num_partitions = getNumPartitions(aggregation.aggregation_keys, context);
    auto params = StreamingAggregationParams::create(*header, aggregation.aggregation_keys, std::move(aggregates), context.getSettingsRef());

    query_plan.addStep(std::make_unique<GlobalAggregationStep>(header, std::move(params), num_partitions));
}

}

std::optional<PaneGrid> tryGetPaneGrid(const QueryNode & query_node)
{
    const auto stream_settings = tryGetStreamSettings(query_node.getJoinTreeNodeTyped());
    const auto time_attribute = tryGetTimeAttributeOfUnboundedStream(query_node);

    if (stream_settings && stream_settings->window && time_attribute)
        return PaneGrid::create(*stream_settings->window, *time_attribute->type);

    return std::nullopt;
}

ColumnsWithTypeAndName getStreamColumnsAfterAggregation(const QueryNode & query_node)
{
    const auto time_attribute = tryGetTimeAttributeOfUnboundedStream(query_node);

    if (time_attribute && tryGetPaneGrid(query_node))
    {
        return {
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::TimeAttribute)},
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::WindowStart)},
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::WindowEnd)},
        };
    }
    else if (time_attribute)
    {
        return {
            {nullptr, time_attribute->type, getStreamColumnName(StreamColumn::TimeAttribute)},
        };
    }

    return {};
}

void addStreamingAggregationStep(
    QueryPlan & query_plan,
    PlannerExpressionsAnalysisResult & expression_analysis_result,
    UsefulSets & useful_sets,
    const PlannerContextPtr & planner_context,
    const QueryNode & query_node,
    const SelectQueryOptions & select_query_options)
{
    auto & aggregation = expression_analysis_result.getAggregation();
    addExpressionStep(planner_context, query_plan, aggregation.before_aggregation_actions, {}, select_query_options, "Before GROUP BY", useful_sets, /*allow_in_to_join=*/ false);

    const auto query_context = planner_context->getQueryContext();

    if (const auto grid = tryGetPaneGrid(query_node))
        addWindowAggregationStep(query_plan, *query_context, aggregation, *grid);
    else
        addGlobalAggregationStep(query_plan, *query_context, aggregation, query_node);
}

}
