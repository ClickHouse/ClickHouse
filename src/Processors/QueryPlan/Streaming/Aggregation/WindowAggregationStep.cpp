#include <Processors/QueryPlan/Streaming/Aggregation/WindowAggregationStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/Streaming/Aggregation/States/KeysCounter.h>
#include <Processors/Streaming/Aggregation/Window/AssignPanesTransform.h>
#include <Processors/Streaming/Aggregation/Window/PaneAggregationTransform.h>
#include <Processors/Streaming/Aggregation/Window/WindowAggregationTransform.h>
#include <Processors/Streaming/scatterByKeys.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Core/Streaming/StreamColumns.h>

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

SharedHeader makeOutputHeader(const Block & input_header, const StreamingAggregationParams & params)
{
    const auto & time_attribute_type = input_header.getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type;
    return std::make_shared<const Block>(WindowAggregationTransform::transformHeader(params, time_attribute_type));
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

}

void WindowAggregationStep::updateOutputHeader()
{
    output_header = makeOutputHeader(*input_headers.front(), params);
}

String WindowAggregationStep::getName() const
{
    return "WindowAggregation";
}

void WindowAggregationStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & /*settings*/)
{
    const auto rows_header = std::make_shared<Block>(AssignPanesTransform::transformHeader(*input_headers.front()));
    const auto panes_header = std::make_shared<Block>(PaneAggregationTransform::transformHeader(params));
    const auto window_keys_counter = std::make_shared<KeysCounter>(params.max_rows_to_group_by);

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<AssignPanesTransform>(header, rows_header, grid);
    });

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        const auto pane_keys_counter = std::make_shared<KeysCounter>(params.max_rows_to_group_by);
        return std::make_shared<PaneAggregationTransform>(header, panes_header, params, grid, pane_keys_counter);
    });

    scatterByKeys(pipeline, params.keys, partitions);

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<WindowAggregationTransform>(header, getOutputHeader(), params, grid, window_keys_counter);
    });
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

WindowAggregationStep::WindowAggregationStep(SharedHeader input_header_, StreamingAggregationParams params_, PaneGrid grid_, size_t partitions_)
    : ITransformingStep(input_header_, makeOutputHeader(*input_header_, params_), getTraits())
    , params(std::move(params_))
    , grid(grid_)
    , partitions(partitions_)
{
}

}
