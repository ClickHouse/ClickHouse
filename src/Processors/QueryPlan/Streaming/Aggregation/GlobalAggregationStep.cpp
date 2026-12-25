#include <Processors/QueryPlan/Streaming/Aggregation/GlobalAggregationStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/Streaming/Aggregation/describeStreamingAggregation.h>
#include <Processors/Streaming/Aggregation/Global/GlobalAggregationTransform.h>
#include <Processors/Streaming/Aggregation/States/KeysCounter.h>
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

SharedHeader makeOutputHeader(const StreamingAggregationParams & params)
{
    return std::make_shared<const Block>(params.finalized_header);
}

}

void GlobalAggregationStep::updateOutputHeader()
{
    output_header = makeOutputHeader(params);
}

String GlobalAggregationStep::getName() const
{
    return "GlobalAggregation";
}

void GlobalAggregationStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & /*settings*/)
{
    const auto keys_counter = std::make_shared<KeysCounter>(params.max_rows_to_group_by);

    scatterByKeys(pipeline, params.keys, partitions);

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<GlobalAggregationTransform>(header, getOutputHeader(), params, keys_counter);
    });
}

void GlobalAggregationStep::describeActions(FormatSettings & settings) const
{
    describeStreamingAggregation(params, settings);
    settings.out << settings.detail_prefix << "Partitions: " << partitions << '\n';
}

void GlobalAggregationStep::describeActions(JSONBuilder::JSONMap & map) const
{
    describeStreamingAggregation(params, map);
    map.add("Partitions", partitions);
}

GlobalAggregationStep::GlobalAggregationStep(SharedHeader input_header_, StreamingAggregationParams params_, size_t partitions_)
    : ITransformingStep(input_header_, makeOutputHeader(params_), getTraits())
    , params(std::move(params_))
    , partitions(partitions_)
{
}

}
