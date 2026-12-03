#include <GPU/QueryPlan/GPUAggregatingStep.h>

#if USE_GPU

#include <GPU/CucoGroupBy.cuh>
#include <GPU/CudfGroupBy.cuh>
#include <GPU/GPUColumns.h>
#include <GPU/GPUDevice.h>
#include <GPU/GPUMemory.h>
#include <GPU/GPUTypeMapping.h>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Core/Block.h>
#include <IO/Operators.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/CacheBase.h>
#include <Common/Exception.h>
#include <Common/JSONBuilder.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>

#include <algorithm>
#include <atomic>
#include <array>
#include <memory>
#include <mutex>
#include <unordered_map>

namespace ProfileEvents
{
    extern const Event GPUAggregationRows;
    extern const Event GPUAggregationBatches;
    extern const Event GPUAggregationMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The streams that aggregate the rows, at most, each into groups of its own, as the `AggregatingTransform`s of
/// `AggregatingStep`: as Sirius runs 4 to 8 tasks on a device at once, enough that one waiting for the device leaves it to
/// the others, and few, as each keeps groups of its own.
constexpr size_t max_aggregating_streams = 8;

using Layout = GPUAggregatingStep::Layout;

/** Of a `GROUP BY` on the GPU: the groups it had, by the key of the aggregation it replaces, to make the hash table of
  * `CucoGroupBy` that large at once rather than grow it, which waits for the streams that fill it and moves every group. Kept as
  * `HashTablesStatistics` keeps those of the CPU, apart from them, as those are of the hash tables of the threads.
  */
class GPUGroupsStatistics
{
public:
    static GPUGroupsStatistics & instance()
    {
        static GPUGroupsStatistics statistics;
        return statistics;
    }

    std::optional<size_t> get(const StatsCollectingParams & params)
    {
        const auto cache = getCache(params);
        if (!cache)
            return std::nullopt;
        if (const auto groups = cache->get(params.key))
            return *groups;
        return std::nullopt;
    }

    /// Keeps the most groups seen, until there are far fewer.
    void update(size_t groups, const StatsCollectingParams & params)
    {
        const auto cache = getCache(params);
        if (!cache)
            return;
        const auto known = cache->get(params.key);
        if (!known || *known < groups || groups < *known / 2)
            cache->set(params.key, std::make_shared<size_t>(groups));
    }

private:
    using Cache = CacheBase<UInt64, size_t>;

    /// As in `HashTablesStatistics`, the first query that makes the cache fixes how many entries it keeps, so a query that
    /// keeps none does not make it.
    std::shared_ptr<Cache> getCache(const StatsCollectingParams & params)
    {
        std::lock_guard lock(mutex);
        if (!groups_by_key)
        {
            if (params.max_entries_for_hash_table_stats == 0)
                return nullptr;
            groups_by_key = std::make_shared<Cache>(CurrentMetrics::end(), CurrentMetrics::end(), params.max_entries_for_hash_table_stats);
        }
        return groups_by_key;
    }

    std::mutex mutex;
    std::shared_ptr<Cache> groups_by_key TSA_GUARDED_BY(mutex);
};

/** What the `GPUAggregatingTransform`s of a step share, as `ManyAggregatedData` on the CPU: the groups of all of them, the
  * streams that they and the merges of the buckets run on, and how many of them are done.
  */
struct GPUManyAggregatedData
{
    GPUManyAggregatedData(size_t num_streams, size_t num_buckets_, StatsCollectingParams stats_collecting_params_)
        : num_buckets(num_buckets_)
        , stats_collecting_params(std::move(stats_collecting_params_))
        , own_stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
    {
        for (size_t i = 0; i < num_streams; ++i)
            streams.push_back(std::make_shared<GPU::StreamPtr>(GPU::createStream()));
        for (size_t i = 0; i < num_buckets; ++i)
            bucket_streams.push_back(std::make_shared<GPU::StreamPtr>(GPU::createStream()));
    }

    /// Of a merged bucket: once every bucket is, the groups of all of them are remembered for the next run of the query.
    void bucketMerged(size_t groups)
    {
        const size_t all_groups = num_groups.fetch_add(groups) + groups;
        if (num_merged.fetch_add(1) + 1 == num_buckets && stats_collecting_params.isCollectionAndUseEnabled())
            GPUGroupsStatistics::instance().update(all_groups, stats_collecting_params);
    }

    const size_t num_buckets;
    const StatsCollectingParams stats_collecting_params;

    /// Every stream that `group_by` takes outlives it.
    const std::shared_ptr<GPU::StreamPtr> own_stream;
    std::vector<std::shared_ptr<GPU::StreamPtr>> streams;
    std::vector<std::shared_ptr<GPU::StreamPtr>> bucket_streams;
    std::unique_ptr<GPU::IGroupByStrategy> group_by;

    std::atomic<size_t> num_finished = 0;
    std::atomic<size_t> num_merged = 0;
    std::atomic<size_t> num_groups = 0;
};

using GPUManyAggregatedDataPtr = std::shared_ptr<GPUManyAggregatedData>;

/// A bucket of the groups of every `GPUAggregatingTransform`, to merge.
struct GPUBucketInfo : public ChunkInfoCloneable<GPUBucketInfo>
{
    GPUBucketInfo(GPUManyAggregatedDataPtr data_, size_t bucket_) : data(std::move(data_)), bucket(bucket_) { }
    GPUManyAggregatedDataPtr data;
    size_t bucket;
};

template <typename Info>
std::shared_ptr<Info> infoOrThrow(Chunk & chunk, std::string_view processor)
{
    auto info = chunk.getChunkInfos().extract<Info>();
    if (!info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A chunk without the chunk info that {} takes", processor);
    return info;
}

std::vector<GPU::DeviceColumnView> columnsAt(const GPUChunk & chunk, const std::vector<size_t> & positions)
{
    std::vector<GPU::DeviceColumnView> columns;
    columns.reserve(positions.size());
    for (const size_t position : positions)
        columns.push_back(chunk.column(position));
    return columns;
}

/// Adds the rows of the chunks it takes to the groups of the step, on stream `index` of it, as `AggregatingTransform` on the
/// CPU. The last of the transforms of the step to be done emits a chunk per bucket, for the merges.
class GPUAggregatingTransform : public IAccumulatingTransform
{
public:
    GPUAggregatingTransform(Layout layout_, GPUManyAggregatedDataPtr data_, size_t index)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , layout(std::move(layout_))
        , data(std::move(data_))
        , stream(data->streams.at(index))
    {
    }

    String getName() const override { return "GPUAggregatingTransform"; }

protected:
    void consume(Chunk chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(stream);

        Stopwatch watch;
        data->group_by->addBatch(
            columnsAt(*device_batch, layout.key_positions),
            columnsAt(*device_batch, layout.value_positions),
            device_batch->filterMask(),
            cuda::stream_ref{stream->get()});
        /// Alive until the next batch of the stream.
        previous = device_batch;
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, device_batch->rows());
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
    }

    Chunk generate() override
    {
        if (!done)
        {
            done = true;
            data->group_by->finishStream(cuda::stream_ref{stream->get()});
            previous.reset();
            is_last = data->num_finished.fetch_add(1) + 1 == data->streams.size();
        }
        if (!is_last || next_bucket == data->num_buckets)
            return {};

        Chunk chunk(Columns{}, 1);
        chunk.getChunkInfos().add(std::make_shared<GPUBucketInfo>(data, next_bucket++));
        return chunk;
    }

private:
    const Layout layout;
    const GPUManyAggregatedDataPtr data;
    const std::shared_ptr<GPU::StreamPtr> stream;
    GPUChunkPtr previous;
    bool done = false;
    bool is_last = false;
    size_t next_bucket = 0;
};

/// The row an aggregation without keys emits where no row came, on the device as its groups are.
GPUChunkPtr rowOverNoRows(const Columns & row, const std::vector<GPU::GPUElementType> & types, std::shared_ptr<GPU::StreamPtr> stream)
{
    auto device_batch = std::make_shared<GPUChunk>(stream, 1);
    const cuda::stream_ref own{stream->get()};
    /// The copies read the host memory of the row, so they are waited for: a row, once a query.
    GPU::waitOnFailure(own, [&]
    {
        for (size_t i = 0; i < row.size(); ++i)
        {
            if (GPU::columnKindOf(types[i]) == GPU::GPUColumnKind::Fixed)
            {
                auto values = std::make_shared<GPU::DeviceBuffer>(own);
                values->append(GPU::rawValuesOf(*row[i], 1, GPU::sizeOf(types[i])));
                const GPU::DeviceFixedColumn column{.element_type = types[i], .data = values->data(), .rows = 1};
                device_batch->addColumn(column, std::move(values));
                continue;
            }

            const std::string_view value = row[i]->getDataAt(0);
            /// The offsets, then the bytes of the string, in one buffer.
            const std::array<UInt64, 2> offsets{0, value.size()};
            auto memory = std::make_shared<GPU::DeviceBuffer>(own);
            memory->append(std::string_view(reinterpret_cast<const char *>(offsets.data()), sizeof(offsets)));
            memory->append(value);
            const GPU::DeviceVariableColumn column{
                .offsets = reinterpret_cast<const uint64_t *>(memory->data()),
                .chars = memory->data() + sizeof(offsets),
                .rows = 1,
                .chars_bytes = value.size(),
            };
            device_batch->addColumn(column, std::move(memory));
        }
        GPU::synchronizeStream(own);
    });
    return device_batch;
}

/// Finalizes a bucket of the groups of the step, on a stream of its own, and emits them, on the device, as
/// `MergingAggregatedBucketTransform` on the CPU. The keys of different buckets differ, so the buckets are the groups of the
/// aggregation.
class GPUMergingAggregatedBucketTransform : public ISimpleTransform
{
public:
    GPUMergingAggregatedBucketTransform(Layout layout_, std::optional<Columns> result_over_no_rows_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , layout(std::move(layout_))
        , result_over_no_rows(std::move(result_over_no_rows_))
    {
    }

    String getName() const override { return "GPUMergingAggregatedBucketTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        const auto info = infoOrThrow<GPUBucketInfo>(chunk, getName());
        chunk.clear();
        GPUManyAggregatedData & data = *info->data;
        const size_t bucket = info->bucket;
        const auto & stream = data.bucket_streams.at(bucket);

        Stopwatch watch;
        const size_t num_groups = data.group_by->finalizeBucket(bucket, cuda::stream_ref{stream->get()});
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
        data.bucketMerged(num_groups);

        if (num_groups == 0)
        {
            /// An aggregation without keys, of one bucket, emits its results over no rows.
            if (result_over_no_rows)
            {
                std::vector<GPU::GPUElementType> types;
                for (const auto & aggregate : layout.aggregates)
                    types.push_back(aggregate.result_type);
                chunk = toChunk(rowOverNoRows(*result_over_no_rows, types, stream));
            }
            return;
        }

        auto device_batch = std::make_shared<GPUChunk>(stream, num_groups);
        for (size_t i = 0; i < layout.key_positions.size(); ++i)
            device_batch->addColumn(data.group_by->key(bucket, i), info->data);
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(data.group_by->value(bucket, i), info->data);
        chunk = toChunk(std::move(device_batch));
    }

private:
    const Layout layout;
    const std::optional<Columns> result_over_no_rows;
};

}

GPUAggregatingStep::GPUAggregatingStep(
    SharedHeader input_header_,
    SharedHeader output_header_,
    Names keys_,
    std::vector<Aggregate> aggregates_,
    std::optional<Columns> result_over_no_rows_,
    StatsCollectingParams stats_collecting_params_,
    bool use_hash_table_)
    : ITransformingStep(
          std::move(input_header_), std::move(output_header_), gpuStepTraits(/*per_stream=*/false, /*preserves_number_of_rows=*/false))
    , keys(std::move(keys_))
    , aggregates(std::move(aggregates_))
    , result_over_no_rows(std::move(result_over_no_rows_))
    , stats_collecting_params(std::move(stats_collecting_params_))
    , use_hash_table(use_hash_table_)
{
    const Block & input = *input_headers.front();
    if (aggregates.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A GROUP BY on the GPU of {} keys and no aggregates", keys.size());
    if (output_header->columns() != keys.size() + aggregates.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "A GROUP BY on the GPU of {} keys and {} aggregates emits {} columns",
            keys.size(),
            aggregates.size(),
            output_header->columns());
    for (size_t i = 0; i < keys.size(); ++i)
    {
        const auto * key = input.findByName(keys[i]);
        if (!key || !key->type->equals(*output_header->getByPosition(i).type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Key {} of a GROUP BY on the GPU is not of the type it emits", keys[i]);
    }
    /// `CudfGroupBy` groups at least a column of values, and also without keys as it does with them.
    if (std::ranges::none_of(aggregates, [](const Aggregate & aggregate) { return aggregate.argument.has_value(); }))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A GROUP BY on the GPU of {} keys and aggregates of no column", keys.size());
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const Aggregate & aggregate = aggregates[i];
        const ColumnWithTypeAndName * argument = aggregate.argument ? input.findByName(*aggregate.argument) : nullptr;
        if (aggregate.argument && !argument)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "A GROUP BY on the GPU of {}, whose column is not in its input", aggregate.description);
        const IDataType & result_type = *output_header->getByPosition(keys.size() + i).type;
        if (!GPU::canGroupOnDevice(argument ? argument->type.get() : nullptr, result_type, aggregate.aggregation))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "A GROUP BY on the GPU of {}, which cuDF does not aggregate as ClickHouse does",
                aggregate.description);
    }
    if (result_over_no_rows && (!keys.empty() || result_over_no_rows->size() != aggregates.size()))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "A GROUP BY on the GPU of {} keys and {} aggregates with {} results over no rows",
            keys.size(),
            aggregates.size(),
            result_over_no_rows->size());

    layout.key_positions = positionsIn(input, keys, getName());
    DataTypes key_types;
    for (const size_t position : layout.key_positions)
        key_types.push_back(input.getByPosition(position).type);
    layout.key_types = GPU::groupByKeysOrThrow(key_types);

    std::unordered_map<String, uint32_t> value_by_name;
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const Aggregate & aggregate = aggregates[i];
        uint32_t column = GPU::GPUGroupByAggregate::no_column;
        if (aggregate.argument)
        {
            const auto [value, inserted] = value_by_name.emplace(*aggregate.argument, static_cast<uint32_t>(layout.value_positions.size()));
            if (inserted)
            {
                const size_t position = positionsIn(input, {*aggregate.argument}, getName()).front();
                layout.value_positions.push_back(position);
                layout.value_types.push_back(GPU::uploadTypeOrThrow(*input.getByPosition(position).type));
            }
            column = value->second;
        }
        layout.aggregates.push_back({
            .aggregation = aggregate.aggregation,
            .column = column,
            .result_type = GPU::columnTypeOrThrow(*output_header->getByPosition(keys.size() + i).type),
        });
    }
}

void GPUAggregatingStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const size_t num_streams = std::min(pipeline.getNumStreams(), max_aggregating_streams);
    /// With keys, the groups are split into as many buckets as there are streams, and those of the hash table into as many
    /// slices at most; without, the one group is one bucket.
    const size_t num_buckets = keys.empty() ? 1 : num_streams;

    auto data = std::make_shared<GPUManyAggregatedData>(num_streams, num_buckets, stats_collecting_params);
    if (use_hash_table && !keys.empty() && GPU::CucoGroupBy::canGroup(layout.key_types, layout.value_types, layout.aggregates))
    {
        size_t expected_groups = 0;
        if (stats_collecting_params.isCollectionAndUseEnabled())
        {
            if (const auto hint = GPUGroupsStatistics::instance().get(stats_collecting_params))
                expected_groups = std::min(*hint, stats_collecting_params.max_size_to_preallocate);
        }
        data->group_by = std::make_unique<GPU::CucoGroupBy>(
            layout.key_types, layout.value_types, layout.aggregates, expected_groups, num_buckets, cuda::stream_ref{data->own_stream->get()});
    }
    else
    {
        data->group_by = std::make_unique<GPU::CudfGroupBy>(layout.key_types, layout.value_types, layout.aggregates, num_buckets);
    }

    pipeline.resize(num_streams);
    size_t index = 0;
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUAggregatingTransform>(layout, data, index++); });
    pipeline.resize(num_buckets);
    pipeline.addSimpleTransform([&](const SharedHeader &)
    {
        return std::make_shared<GPUMergingAggregatedBucketTransform>(layout, result_over_no_rows);
    });
}

void GPUAggregatingStep::describeActions(FormatSettings & format_settings) const
{
    if (!keys.empty())
    {
        format_settings.out << format_settings.detail_prefix << "Keys: ";
        for (size_t i = 0; i < keys.size(); ++i)
            format_settings.out << (i == 0 ? "" : ", ") << keys[i];
        format_settings.out << "\n";
    }
    format_settings.out << format_settings.detail_prefix << "Aggregates: ";
    for (size_t i = 0; i < aggregates.size(); ++i)
        format_settings.out << (i == 0 ? "" : ", ") << aggregates[i].description;
    format_settings.out << "\n";
}

void GPUAggregatingStep::describeActions(JSONBuilder::JSONMap & map) const
{
    if (!keys.empty())
    {
        auto keys_array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & key : keys)
            keys_array->add(key);
        map.add("Keys", std::move(keys_array));
    }
    auto aggregates_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & aggregate : aggregates)
        aggregates_array->add(aggregate.description);
    map.add("Aggregates", std::move(aggregates_array));
}

}

#endif
