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

/// The groups of a `GROUP BY` through cuDF on a stream, which outlives them, split into `num_buckets` buckets by a hash of the
/// keys, as those of a two-level aggregation on the CPU.
struct GPUGroups
{
    GPUGroups(const Layout & layout, size_t num_buckets, std::shared_ptr<GPU::StreamPtr> stream_)
        : stream(std::move(stream_))
        , group_by(layout.key_types, layout.value_types, layout.aggregates, num_buckets, cuda::stream_ref{stream->get()})
    {
    }

    const std::shared_ptr<GPU::StreamPtr> stream;
    GPU::CudfGroupBy group_by;
};

using GPUGroupsPtr = std::shared_ptr<GPUGroups>;

/// The groups of a `GROUP BY` in one hash table, which the streams add their batches to at once, on a stream of its own, which
/// outlives them.
struct GPUHashGroups
{
    GPUHashGroups(const Layout & layout, size_t expected_groups)
        : stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
        , group_by(layout.key_types, layout.value_types, layout.aggregates, expected_groups, cuda::stream_ref{stream->get()})
    {
    }

    const std::shared_ptr<GPU::StreamPtr> stream;
    GPU::CucoGroupBy group_by;
};

using GPUHashGroupsPtr = std::shared_ptr<GPUHashGroups>;

/// A slice of the groups of the hash table that a merge emits has at least this many rows, so that what comes after takes them
/// at once: 54M groups of TPC-H A20 in one chunk took 0.6 s to copy to the host.
constexpr size_t min_rows_per_slice = 1UL << 20;

/** What the `GPUAggregatingTransform`s of a step share, as `ManyAggregatedData` on the CPU: the groups of each, or the hash
  * table of all of them, and how many of them are done.
  *
  * Keys that `CucoGroupBy` takes go into its one hash table, where no batch is grouped apart and merged, whatever
  * `CudfGroupBy` would choose by the first batch: on TPC-H, with warm data, the table was faster than each of its strategies.
  * Of keys with 7 groups, 0.54 s rather than 0.82 s of a streaming groupby; of A18, whose keys come sorted, 0.53 s rather
  * than 0.65 s of sorted runs; of A17, 0.8 s rather than 3.2 s of a hash groupby per batch.
  */
struct GPUManyAggregatedData
{
    GPUManyAggregatedData(
        Layout layout_, size_t num_streams, size_t num_buckets_, GPUHashGroupsPtr hash_groups_, StatsCollectingParams stats_collecting_params_)
        : layout(std::move(layout_))
        , num_buckets(num_buckets_)
        , hash_groups(std::move(hash_groups_))
        , stats_collecting_params(std::move(stats_collecting_params_))
        , variants(num_streams)
    {
    }

    /// Once every stream is done: the groups of the hash table, and the slices of them that the merges emit, once.
    void finalizeHashTable()
    {
        std::call_once(finalizing, [&]
        {
            Stopwatch watch;
            num_hash_groups = hash_groups->group_by.finalize();
            ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
            if (stats_collecting_params.isCollectionAndUseEnabled())
                getHashTablesStatistics<GPUGroupByEntry>().update({.groups = num_hash_groups}, stats_collecting_params);
            num_hash_slices = std::clamp<size_t>(num_hash_groups / min_rows_per_slice, 1, num_buckets);
        });
    }

    const Layout layout;
    const size_t num_buckets;
    /// Of a step whose streams add their rows to one hash table; otherwise each aggregates them through cuDF.
    const GPUHashGroupsPtr hash_groups;
    const StatsCollectingParams stats_collecting_params;

    /// Of each stream, through cuDF: made by it at its first batch.
    std::vector<GPUGroupsPtr> variants;
    std::atomic<size_t> num_finished = 0;

    std::once_flag finalizing;
    size_t num_hash_groups = 0;
    size_t num_hash_slices = 0;
};

using GPUManyAggregatedDataPtr = std::shared_ptr<GPUManyAggregatedData>;

/// A bucket of the groups of every `GPUAggregatingTransform`, to merge, or a slice of the groups of the hash table.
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

/// Aggregates the rows of the chunks it takes, on a stream of its own, as `AggregatingTransform` on the CPU: into its groups
/// through cuDF, `variants[index]` of `data`, or into the hash table of all of them. The last of the transforms of the step to
/// be done emits a chunk per bucket, for the merges.
class GPUAggregatingTransform : public IAccumulatingTransform
{
public:
    GPUAggregatingTransform(GPUManyAggregatedDataPtr data_, size_t index_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , data(std::move(data_))
        , index(index_)
        , stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
    {
    }

    String getName() const override { return "GPUAggregatingTransform"; }

protected:
    void consume(Chunk chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(stream);

        Stopwatch watch;
        const auto keys = columnsAt(*device_batch, data->layout.key_positions);
        const auto values = columnsAt(*device_batch, data->layout.value_positions);
        if (data->hash_groups)
        {
            data->hash_groups->group_by.addBatch(keys, values, device_batch->filterMask(), cuda::stream_ref{stream->get()});
            /// The rows the table kept aside are added from it at the next batch of the stream.
            previous = device_batch;
        }
        else
        {
            auto & groups = data->variants.at(index);
            if (!groups)
                groups = std::make_shared<GPUGroups>(data->layout, data->num_buckets, stream);
            groups->group_by.addBatch(keys, values, device_batch->filterMask());
        }
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, device_batch->rows());
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
    }

    Chunk generate() override
    {
        if (!done)
        {
            done = true;
            if (data->hash_groups)
                data->hash_groups->group_by.finishStream(cuda::stream_ref{stream->get()});
            previous.reset();
            is_last = data->num_finished.fetch_add(1) + 1 == data->variants.size();
        }
        if (!is_last || next_bucket == data->num_buckets)
            return {};

        Chunk chunk(Columns{}, 1);
        chunk.getChunkInfos().add(std::make_shared<GPUBucketInfo>(data, next_bucket++));
        return chunk;
    }

private:
    const GPUManyAggregatedDataPtr data;
    const size_t index;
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

/// Merges a bucket of the groups of every `GPUAggregatingTransform`, on a stream of its own, and emits them, on the device, as
/// `MergingAggregatedBucketTransform` on the CPU. The keys of different buckets differ, so the buckets are the groups of the
/// aggregation. Of the hash table, it emits a slice of its groups, which the first of the merges finalizes.
class GPUMergingAggregatedBucketTransform : public ISimpleTransform
{
public:
    explicit GPUMergingAggregatedBucketTransform(std::optional<Columns> result_over_no_rows_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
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
        const Layout & layout = data.layout;

        if (data.hash_groups)
        {
            chunk = sliceOfHashTable(data, info->bucket);
            return;
        }

        Stopwatch watch;
        const auto merged = std::make_shared<GPUGroups>(layout, 1, std::make_shared<GPU::StreamPtr>(GPU::createStream()));
        for (const auto & groups : data.variants)
        {
            /// A stream that took no batch made no groups.
            if (groups)
                merged->group_by.absorbPart(groups->group_by, info->bucket);
        }
        const size_t num_groups = merged->group_by.finalize();
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());

        if (num_groups == 0)
        {
            /// An aggregation without keys, of one bucket, emits its results over no rows.
            if (result_over_no_rows)
            {
                std::vector<GPU::GPUElementType> types;
                for (const auto & aggregate : layout.aggregates)
                    types.push_back(aggregate.result_type);
                chunk = toChunk(rowOverNoRows(*result_over_no_rows, types, merged->stream));
            }
            return;
        }

        auto device_batch = std::make_shared<GPUChunk>(merged->stream, num_groups);
        for (size_t i = 0; i < layout.key_positions.size(); ++i)
            device_batch->addColumn(merged->group_by.key(i), merged);
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(merged->group_by.value(i), merged);
        chunk = toChunk(std::move(device_batch));
    }

private:
    static Chunk sliceOfHashTable(GPUManyAggregatedData & data, size_t slice)
    {
        data.finalizeHashTable();
        const size_t num_groups = data.num_hash_groups;
        if (num_groups == 0 || slice >= data.num_hash_slices)
            return {};

        const size_t begin = num_groups * slice / data.num_hash_slices;
        const size_t end = num_groups * (slice + 1) / data.num_hash_slices;
        const GPUHashGroupsPtr & groups = data.hash_groups;
        auto device_batch = std::make_shared<GPUChunk>(groups->stream, end - begin);
        for (size_t i = 0; i < data.layout.key_positions.size(); ++i)
            device_batch->addColumn(sliceOf(groups->group_by.key(i), begin, end), groups);
        for (size_t i = 0; i < data.layout.aggregates.size(); ++i)
            device_batch->addColumn(sliceOf(groups->group_by.value(i), begin, end), groups);
        return toChunk(std::move(device_batch));
    }

    static GPU::DeviceColumnView sliceOf(const GPU::DeviceColumnView & column, size_t begin, size_t end)
    {
        return GPU::DeviceFixedColumn{
            .element_type = column.fixed.element_type,
            .data = column.fixed.data + begin * GPU::sizeOf(column.fixed.element_type),
            .rows = end - begin};
    }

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

    GPUHashGroupsPtr hash_groups;
    if (use_hash_table && !keys.empty() && GPU::CucoGroupBy::canGroup(layout.key_types, layout.value_types, layout.aggregates))
    {
        size_t expected_groups = 0;
        if (stats_collecting_params.isCollectionAndUseEnabled())
        {
            if (const auto hint = getHashTablesStatistics<GPUGroupByEntry>().getSizeHint(stats_collecting_params))
                expected_groups = std::min(hint->groups, stats_collecting_params.max_size_to_preallocate);
        }
        hash_groups = std::make_shared<GPUHashGroups>(layout, expected_groups);
    }
    auto data = std::make_shared<GPUManyAggregatedData>(layout, num_streams, num_buckets, std::move(hash_groups), stats_collecting_params);

    pipeline.resize(num_streams);
    size_t index = 0;
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUAggregatingTransform>(data, index++); });
    pipeline.resize(num_buckets);
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUMergingAggregatedBucketTransform>(result_over_no_rows); });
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
