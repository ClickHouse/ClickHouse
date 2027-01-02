#include <Processors/QueryPlan/ShuffleSendStep.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/Sinks/NativeCompressedSink.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/scatterByPartition.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Core/ColumnNumbers.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesBinaryEncoding.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

QueryPipelineBuilderPtr ShuffleSendStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings)
{
    auto & pipeline = *pipelines.front();
    auto stream_header = pipeline.getSharedHeader();
    /// Exchanges carry only the main data stream; throw instead of silently dropping totals/extremes.
    if (pipeline.hasTotals() || pipeline.hasExtremes())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ShuffleSendStep does not support pipelines with totals or extremes");

    const String shard_id = settings.parameter_lookup->getParameter("bucket_id").safeGet<String>();

    /// Repartitioning creates num_streams * num_buckets connections in the pipeline.
    /// Cap the number of streams to keep that number small.
    const size_t max_scatter_streams = 16;
    if (pipeline.getNumStreams() > max_scatter_streams)
        pipeline.resize(max_scatter_streams);

    /// Combine small chunks: every chunk becomes at least one packet for each destination. This is ahead of the
    /// scatter, so a destination that does not read cannot hold back the rows that the transform keeps.
    ProgressiveSquashingChunksTransform::addToPipeline(pipeline, settings.max_block_size);

    /// Serialize on every stream ahead of the merge into the one sink of a bucket; otherwise that
    /// sink would serialize its whole bucket alone.
    auto serializer = [&](const SharedHeader & header) -> ProcessorPtr
    {
        return settings.exchange_lookup->createSerializer(header, exchange_id, /*advisory=*/ false);
    };

    if (key_names.empty())
    {
        /// No keys means no placement requirement: spread chunks round-robin. Start at this
        /// source's own bucket so parallel sources do not all begin with destination 0.
        UInt64 source_bucket = 0;
        tryParse<UInt64>(source_bucket, shard_id);
        scatterRoundRobin(pipeline, num_buckets, source_bucket, serializer);
    }
    else
    {
        ColumnNumbers key_columns;
        key_columns.reserve(key_names.size());
        for (const auto & key_name : key_names)
            key_columns.push_back(stream_header->getPositionByName(key_name));

        /// Repartition the data so that stream i carries exactly the rows of bucket i. The receiving task usually hashes
        /// the rows by the same keys again: for its streams, and in the hash tables of `GROUP BY` and `JOIN`.
        scatterByPartition(pipeline, num_buckets, key_columns, hash_cast_types, serializer, mix_key_hash);
    }
    size_t bucket = 0;
    pipeline.setSinks([&](const SharedHeader & header, Pipe::StreamType stream_type)
    {
        chassert(stream_type == Pipe::StreamType::Main);
        String destination_bucket_id = toString(bucket);
        ++bucket;
        return settings.exchange_lookup->createSink(header, ExchangeStreamId(exchange_id, shard_id, destination_bucket_id), /*advisory*/ false);
    });

    if (bucket != num_buckets)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ShuffleSendStep: expected {} buckets, but created only {}", num_buckets, bucket);

    return std::move(pipelines.front());
}

namespace
{

void serializeNames(const Names & names, WriteBuffer & out)
{
    writeVarUInt(names.size(), out);
    for (const String & name : names)
        writeStringBinary(name, out);
}

void deserializeNames(Names & names, ReadBuffer & in)
{
    size_t size = 0;
    readVarUInt(size, in);
    names.clear();
    for (size_t i = 0; i < size; ++i)
        readStringBinary(names.emplace_back(), in);
}

}

void ShuffleSendStep::serialize(Serialization & ctx) const
{
    writeStringBinary(exchange_id, ctx.out);
    serializeNames(key_names, ctx.out);
    writeVarUInt(num_buckets, ctx.out);

    writeVarUInt(hash_cast_types.size(), ctx.out);
    for (const auto & type : hash_cast_types)
    {
        if (ctx.step_version >= 2)
        {
            writeBinary(type != nullptr, ctx.out);
            if (type)
                encodeDataType(type, ctx.out, ctx.data_type_encoding_version);
        }
        else
            writeStringBinary(type ? type->getName() : "", ctx.out);
    }

    if (ctx.step_version >= 1)
        writeBinary(mix_key_hash, ctx.out);
}

std::unique_ptr<IQueryPlanStep> ShuffleSendStep::deserialize(Deserialization & ctx)
{
    String exchange_id;
    readStringBinary(exchange_id, ctx.in);

    Names key_names;
    deserializeNames(key_names, ctx.in);

    size_t num_buckets = 0;
    readVarUInt(num_buckets, ctx.in);
    if (num_buckets == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "ShuffleSendStep must have at least one bucket");

    size_t hash_cast_count = 0;
    readVarUInt(hash_cast_count, ctx.in);
    DataTypes hash_cast_types;
    for (size_t i = 0; i < hash_cast_count; ++i)
    {
        if (ctx.step_version >= 2)
        {
            bool has_type = false;
            readBinary(has_type, ctx.in);
            hash_cast_types.push_back(has_type ? decodeDataType(ctx.in, ctx.max_type_complexity) : nullptr);
        }
        else
        {
            String type_name;
            readStringBinary(type_name, ctx.in);
            hash_cast_types.push_back(type_name.empty() ? nullptr : DataTypeFactory::instance().get(type_name));
        }
    }

    /// The workers that run version 0 do not mix the hash, and all workers must send equal keys to the same bucket.
    bool mix_key_hash = false;
    if (ctx.step_version >= 1)
        readBinary(mix_key_hash, ctx.in);

    return std::make_unique<ShuffleSendStep>(
        ctx.input_headers.front(), exchange_id, std::move(key_names), num_buckets, std::move(hash_cast_types), mix_key_hash);
}

void registerShuffleSendStep(QueryPlanStepRegistry & registry);
void registerShuffleSendStep(QueryPlanStepRegistry & registry)
{
    const QueryPlanStepRegistry::StepVersions versions{
        {0, 0},
        {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SHUFFLE_KEY_HASH_MIX},
        {2, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_IMPLICIT_TIME_ZONES}};
    registry.registerStep("ShuffleSend", ShuffleSendStep::deserialize, versions);
}

}
