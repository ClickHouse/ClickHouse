#include <Processors/QueryPlan/GatherReceiveStep.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/Sources/NativeCompressedSource.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/receiveExchangeStreams.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Core/SortDescription.h>
#include <Core/Defines.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

void GatherReceiveStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    VectorWithMemoryTracking<ExchangeStreamId> stream_ids;
    for (size_t i = 0; i < num_buckets; ++i)
        stream_ids.emplace_back(exchange_id, i, 0);

    /// The steps after a gather depend on the streams of the sources: a sorted gather merges them
    /// in order, and the merge of partial aggregation results expects every sender's buckets on one
    /// input, in order. So the receive keeps one stream per source, with the deserializer behind it.
    pipeline
        = receiveExchangeStreams(output_header, exchange_id, stream_ids, settings, /*spread_over_max_threads=*/ false, /*advisory=*/ false);

    if (maintain_sort_description && pipeline.getNumStreams() > 1)
    {
        pipeline.addTransform(
            std::make_shared<MergingSortedTransform>(
                output_header,
                num_buckets,
                bindSortDescription(*maintain_sort_description, *output_header),
                /* merge_block_size_rows */ DEFAULT_BLOCK_SIZE,
                /* merge_block_size_bytes */ 0,
                /* max_dynamic_subcolumns */ std::nullopt,
                SortingQueueStrategy::Batch,
                /* limit */ 0,
                /* always_read_till_end */ false,
                /* rows_sources_write_buf */ nullptr,
                /* blocks_are_granules_size */ false));
    }
}

void GatherReceiveStep::serialize(Serialization & ctx) const
{
    writeStringBinary(exchange_id, ctx.out);
    writeVarUInt(num_buckets, ctx.out);
    writeVarUInt(maintain_sort_description.has_value(), ctx.out);
    if (maintain_sort_description.has_value())
        serializeSortDescription(*maintain_sort_description, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);
}

std::unique_ptr<IQueryPlanStep> GatherReceiveStep::deserialize(Deserialization & ctx)
{
    String exchange_id;
    readStringBinary(exchange_id, ctx.in);

    size_t num_buckets = 0;
    readVarUInt(num_buckets, ctx.in);
    if (num_buckets == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "GatherReceiveStep must have at least one bucket");

    std::optional<SortDescription> maintain_sort_description;
    bool has_maintain_sort_description = false;
    readVarUInt(has_maintain_sort_description, ctx.in);
    if (has_maintain_sort_description)
    {
        maintain_sort_description.emplace();
        deserializeSortDescription(*maintain_sort_description, ctx.in, ctx.max_type_complexity);
    }

    return std::make_unique<GatherReceiveStep>(ctx.output_header, exchange_id, num_buckets, std::move(maintain_sort_description));
}

void registerGatherReceiveStep(QueryPlanStepRegistry & registry);
void registerGatherReceiveStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("GatherReceive", GatherReceiveStep::deserialize);
}

}
