#include <Processors/QueryPlan/Streaming/Aggregation/WindowAggregationStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/Streaming/Aggregation/Panes/AggregatePanesTransform.h>
#include <Processors/Streaming/Aggregation/Panes/AssignPanesTransform.h>
#include <Processors/Streaming/Aggregation/Panes/MergePanesTransform.h>
#include <Processors/Streaming/Aggregation/TumbleAggregationTransform.h>
#include <Processors/Streaming/calibrateStream.h>
#include <Processors/Streaming/scatterByKeys.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <IO/Operators.h>

#include <Common/JSONBuilder.h>

namespace DB
{

namespace
{

ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        .data_stream_traits = {
            .returns_single_stream = false,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        .transform_traits = {
            .preserves_number_of_rows = false,
        },
    };
}

SharedHeader makeOutputHeader(const Block & input_header, const StreamingAggregationParams & params, const String & time_attribute_column)
{
    return std::make_shared<const Block>(TumbleAggregationTransform::transformHeader(params, input_header.getByName(time_attribute_column).type));
}

void describeKeys(const Names & keys, IQueryPlanStep::FormatSettings & settings)
{
    settings.out << settings.detail_prefix << "Keys:";
    for (size_t i = 0; i < keys.size(); ++i)
        settings.out << (i == 0 ? " " : ", ") << keys[i];
    settings.out << '\n';
}

void describeKeys(const Names & keys, JSONBuilder::JSONMap & map)
{
    auto keys_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & key : keys)
        keys_array->add(key);

    map.add("Keys", std::move(keys_array));
}

void describeAggregates(const AggregateDescriptions & aggregates, IQueryPlanStep::FormatSettings & settings)
{
    if (aggregates.empty())
        return;

    settings.out << settings.detail_prefix << "Aggregates:\n";
    for (const auto & aggregate : aggregates)
        aggregate.explain(settings.out, settings.detail_prefix, 4);
}

void describeAggregates(const AggregateDescriptions & aggregates, JSONBuilder::JSONMap & map)
{
    if (aggregates.empty())
        return;

    auto aggregates_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & aggregate : aggregates)
    {
        auto aggregate_map = std::make_unique<JSONBuilder::JSONMap>();
        aggregate.explain(*aggregate_map);
        aggregates_array->add(std::move(aggregate_map));
    }

    map.add("Aggregates", std::move(aggregates_array));
}

void buildAggregationWithKeys(QueryPipelineBuilder & pipeline, const SharedHeader & output_header, const StreamingAggregationParams & params, const PaneGrid & grid, const String & time_attribute_column, size_t partitions)
{
    const auto rows_header = std::make_shared<const Block>(AssignPanesTransform::transformHeader(pipeline.getHeader()));
    const auto panes_header = std::make_shared<const Block>(AggregatePanesTransform::transformHeader(params));

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<AssignPanesTransform>(header, rows_header, grid, time_attribute_column);
    });

    scatterByKeys(pipeline, params.keys, partitions);

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<AggregatePanesTransform>(header, panes_header, params, grid);
    });

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<TumbleAggregationTransform>(header, output_header, params, grid);
    });
}

void buildAggregationWithoutKeys(QueryPipelineBuilder & pipeline, const SharedHeader & output_header, const StreamingAggregationParams & params, const PaneGrid & grid, const String & time_attribute_column)
{
    const auto rows_header = std::make_shared<const Block>(AssignPanesTransform::transformHeader(pipeline.getHeader()));
    const auto panes_header = std::make_shared<const Block>(AggregatePanesTransform::transformHeader(params));
    const auto time_attribute_type = pipeline.getHeader().getByName(time_attribute_column).type;

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<AssignPanesTransform>(header, rows_header, grid, time_attribute_column);
    });

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<AggregatePanesTransform>(header, panes_header, params, grid);
    });

    if (pipeline.getNumStreams() > 1)
    {
        calibrateStream(pipeline, /*num_output_streams=*/1);

        pipeline.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<MergePanesTransform>(header, params, grid, time_attribute_type);
        });
    }

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<TumbleAggregationTransform>(header, output_header, params, grid);
    });
}

}

void WindowAggregationStep::updateOutputHeader()
{
    output_header = makeOutputHeader(*input_headers.front(), params, time_attribute_column);
}

String WindowAggregationStep::getName() const
{
    return "WindowAggregation";
}

void WindowAggregationStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & /*settings*/)
{
    if (params.keys.empty())
        buildAggregationWithoutKeys(pipeline, getOutputHeader(), params, grid, time_attribute_column);
    else
        buildAggregationWithKeys(pipeline, getOutputHeader(), params, grid, time_attribute_column, partitions);
}

void WindowAggregationStep::describeActions(FormatSettings & settings) const
{
    describeKeys(params.keys, settings);
    describeAggregates(params.aggregates, settings);

    settings.out << settings.detail_prefix << "Window: size " << grid.size << ", slide " << grid.slide << '\n';
    settings.out << settings.detail_prefix << "Partitions: " << partitions << '\n';
}

void WindowAggregationStep::describeActions(JSONBuilder::JSONMap & map) const
{
    describeKeys(params.keys, map);
    describeAggregates(params.aggregates, map);

    map.add("Window Size", grid.size);
    map.add("Window Slide", grid.slide);
    map.add("Partitions", partitions);
}

WindowAggregationStep::WindowAggregationStep(SharedHeader input_header_, StreamingAggregationParams params_, PaneGrid grid_, String time_attribute_column_, size_t partitions_)
    : ITransformingStep(input_header_, makeOutputHeader(*input_header_, params_, time_attribute_column_), getTraits())
    , params(std::move(params_))
    , grid(grid_)
    , time_attribute_column(std::move(time_attribute_column_))
    , partitions(partitions_)
{
}

}
