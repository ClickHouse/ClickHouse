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

/// The groups of a `GROUP BY` on a stream of their own, which outlives them, split into `num_buckets` buckets by a hash of the
/// keys, as those of a two-level aggregation on the CPU.
struct GPUGroups
{
    GPUGroups(const Layout & layout, size_t num_buckets)
        : stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
        , group_by(layout.key_types, layout.value_types, layout.aggregates, num_buckets, cuda::stream_ref{stream->get()})
    {
    }

    const std::shared_ptr<GPU::StreamPtr> stream;
    GPU::CudfGroupBy group_by;
    /// Of the batches grouped: the groups come from them, and so leave the device only if they were read as they should be.
    GPUChunk::UploadChecks upload_checks;
};

using GPUGroupsPtr = std::shared_ptr<GPUGroups>;

/// What the `GPUAggregatingTransform`s of a step share, as `ManyAggregatedData` on the CPU: the groups of each, and how many
/// of them are done.
struct GPUManyAggregatedData
{
    GPUManyAggregatedData(const Layout & layout, size_t num_streams, size_t num_buckets_)
        : num_buckets(num_buckets_)
    {
        variants.reserve(num_streams);
        for (size_t i = 0; i < num_streams; ++i)
            variants.push_back(std::make_shared<GPUGroups>(layout, num_buckets));
    }

    const size_t num_buckets;
    std::vector<GPUGroupsPtr> variants;
    std::atomic<size_t> num_finished = 0;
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

/// Aggregates the rows of the chunks it takes into the groups of its stream, `variants[index]` of `data`, as
/// `AggregatingTransform` on the CPU. The last of the transforms of the step to be done emits a chunk per bucket of the
/// groups of all of them, for the merges.
class GPUAggregatingTransform : public IAccumulatingTransform
{
public:
    GPUAggregatingTransform(Layout layout_, GPUManyAggregatedDataPtr data_, size_t index)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , layout(std::move(layout_))
        , data(std::move(data_))
        , groups(data->variants.at(index))
    {
    }

    String getName() const override { return "GPUAggregatingTransform"; }

protected:
    void consume(Chunk chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(groups->stream);

        Stopwatch watch;
        groups->group_by.addBatch(
            columnsAt(*device_batch, layout.key_positions), columnsAt(*device_batch, layout.value_positions), device_batch->filterMask());
        groups->upload_checks.insert(groups->upload_checks.end(), device_batch->uploadChecks().begin(), device_batch->uploadChecks().end());
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, device_batch->rows());
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
    }

    Chunk generate() override
    {
        if (!done)
        {
            done = true;
            is_last = data->num_finished.fetch_add(1) + 1 == data->variants.size();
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
    const GPUGroupsPtr groups;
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
                device_batch->addColumn(GPU::DeviceFixedColumn{.element_type = types[i], .data = values->data(), .rows = 1});
                device_batch->holdMemory(std::move(values));
                continue;
            }

            const std::string_view value = row[i]->getDataAt(0);
            const std::array<UInt64, 2> offsets{0, value.size()};
            auto offsets_memory = std::make_shared<GPU::DeviceBuffer>(own);
            offsets_memory->append(std::string_view(reinterpret_cast<const char *>(offsets.data()), sizeof(offsets)));
            auto chars = std::make_shared<GPU::DeviceBuffer>(own);
            chars->append(value);
            device_batch->addColumn(GPU::DeviceVariableColumn{
                .offsets = reinterpret_cast<const uint64_t *>(offsets_memory->data()),
                .chars = chars->data(),
                .rows = 1,
                .chars_bytes = value.size(),
            });
            device_batch->holdMemory(std::move(offsets_memory));
            device_batch->holdMemory(std::move(chars));
        }
        GPU::synchronizeStream(own);
    });
    return device_batch;
}

/// The groups of a `GROUP BY` in one hash table, which the lanes add their batches to at once, on a stream of its own, which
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

    /// Of the batches the lanes add, at once: see `GPUGroups::upload_checks`.
    void addUploadChecks(const GPUChunk::UploadChecks & checks)
    {
        const std::lock_guard lock(upload_checks_mutex);
        upload_checks.insert(upload_checks.end(), checks.begin(), checks.end());
    }

    std::mutex upload_checks_mutex;
    GPUChunk::UploadChecks upload_checks;
};

using GPUHashGroupsPtr = std::shared_ptr<GPUHashGroups>;

/// A lane of a `GROUP BY` in one hash table: adds the rows of the chunks it takes to the table on a stream of its own, and
/// emits a chunk of no rows once its input is done, for the finalize.
class GPUHashGroupingTransform : public IAccumulatingTransform
{
public:
    GPUHashGroupingTransform(Layout layout_, GPUHashGroupsPtr groups_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , layout(std::move(layout_))
        , groups(std::move(groups_))
        , stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
    {
    }

    String getName() const override { return "GPUHashGrouping"; }

protected:
    void consume(Chunk chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(stream);

        Stopwatch watch;
        groups->group_by.addBatch(
            columnsAt(*device_batch, layout.key_positions),
            columnsAt(*device_batch, layout.value_positions),
            device_batch->filterMask(),
            cuda::stream_ref{stream->get()});
        groups->addUploadChecks(device_batch->uploadChecks());
        /// The rows the table kept aside are added from it at the next batch of the lane.
        previous = device_batch;
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, device_batch->rows());
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
    }

    Chunk generate() override
    {
        if (generated)
            return {};
        generated = true;
        groups->group_by.finishStream(cuda::stream_ref{stream->get()});
        previous.reset();
        return Chunk(Columns{}, 1);
    }

private:
    const Layout layout;
    const GPUHashGroupsPtr groups;
    const std::shared_ptr<GPU::StreamPtr> stream;
    GPUChunkPtr previous;
    bool generated = false;
};

/// A slice of the groups that `GPUHashFinalizeTransform` emits has at least this many rows.
constexpr size_t min_rows_per_slice = 1UL << 20;

/// Once every lane is done: the groups of the hash table, on its stream, on the device, in up to `max_slices` chunks, so
/// that what comes after takes them at once: 54M groups of TPC-H A20 in one chunk took 0.6 s to copy to the host.
class GPUHashFinalizeTransform : public IAccumulatingTransform
{
public:
    GPUHashFinalizeTransform(Layout layout_, GPUHashGroupsPtr groups_, size_t max_slices_, StatsCollectingParams stats_collecting_params_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , layout(std::move(layout_))
        , groups(std::move(groups_))
        , max_slices(max_slices_)
        , stats_collecting_params(std::move(stats_collecting_params_))
    {
    }

    String getName() const override { return "GPUHashFinalize"; }

protected:
    void consume(Chunk) override { }

    Chunk generate() override
    {
        if (!finalized)
        {
            finalized = true;
            Stopwatch watch;
            num_groups = groups->group_by.finalize();
            ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
            if (stats_collecting_params.isCollectionAndUseEnabled())
                getHashTablesStatistics<GPUGroupByEntry>().update({.groups = num_groups}, stats_collecting_params);
            num_slices = std::clamp<size_t>(num_groups / min_rows_per_slice, 1, max_slices);
        }
        if (next_slice == num_slices || num_groups == 0)
            return {};

        const size_t begin = num_groups * next_slice / num_slices;
        const size_t end = num_groups * (next_slice + 1) / num_slices;
        ++next_slice;
        auto device_batch = std::make_shared<GPUChunk>(groups->stream, end - begin);
        for (size_t i = 0; i < layout.key_positions.size(); ++i)
            device_batch->addColumn(sliceOf(groups->group_by.key(i), begin, end));
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(sliceOf(groups->group_by.value(i), begin, end));
        /// The stream of the table waits for those of the lanes, which wait for the uploads.
        device_batch->addUploadChecks(groups->upload_checks);
        device_batch->holdMemory(groups);
        return toChunk(std::move(device_batch));
    }

private:
    static GPU::DeviceColumnView sliceOf(const GPU::DeviceColumnView & column, size_t begin, size_t end)
    {
        return GPU::DeviceFixedColumn{
            .element_type = column.fixed.element_type,
            .data = column.fixed.data + begin * GPU::sizeOf(column.fixed.element_type),
            .rows = end - begin};
    }

    const Layout layout;
    const GPUHashGroupsPtr groups;
    const size_t max_slices;
    const StatsCollectingParams stats_collecting_params;
    bool finalized = false;
    size_t num_groups = 0;
    size_t num_slices = 0;
    size_t next_slice = 0;
};

/// Merges a bucket of the groups of every `GPUAggregatingTransform`, on a stream of its own, and emits them, on the device, as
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

        Stopwatch watch;
        const auto merged = std::make_shared<GPUGroups>(layout, 1);
        for (const auto & groups : info->data->variants)
            merged->group_by.absorbPart(groups->group_by, info->bucket);
        const size_t num_groups = merged->group_by.finalize();
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());

        /// The stream of the merge waits for those of the aggregating transforms, which wait for the uploads: the checks are
        /// filled once the groups are copied to the host.
        const auto with_checks = [&](GPUChunkPtr result)
        {
            for (const auto & groups : info->data->variants)
                result->addUploadChecks(groups->upload_checks);
            return toChunk(std::move(result));
        };

        if (num_groups == 0)
        {
            /// An aggregation without keys, of one bucket, emits its results over no rows.
            if (result_over_no_rows)
            {
                std::vector<GPU::GPUElementType> types;
                for (const auto & aggregate : layout.aggregates)
                    types.push_back(aggregate.result_type);
                chunk = with_checks(rowOverNoRows(*result_over_no_rows, types, merged->stream));
            }
            return;
        }

        auto device_batch = std::make_shared<GPUChunk>(merged->stream, num_groups);
        for (size_t i = 0; i < layout.key_positions.size(); ++i)
            device_batch->addColumn(merged->group_by.key(i));
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(merged->group_by.value(i));
        device_batch->holdMemory(merged);
        chunk = with_checks(std::move(device_batch));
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

    if (use_hash_table && !keys.empty() && GPU::CucoGroupBy::canGroup(layout.key_types, layout.value_types, layout.aggregates))
    {
        size_t expected_groups = 0;
        if (stats_collecting_params.isCollectionAndUseEnabled())
        {
            if (const auto hint = getHashTablesStatistics<GPUGroupByEntry>().getSizeHint(stats_collecting_params))
                expected_groups = std::min(hint->groups, stats_collecting_params.max_size_to_preallocate);
        }
        auto groups = std::make_shared<GPUHashGroups>(layout, expected_groups);
        pipeline.resize(num_streams);
        pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUHashGroupingTransform>(layout, groups); });
        pipeline.resize(1);
        pipeline.addSimpleTransform([&](const SharedHeader &)
        {
            return std::make_shared<GPUHashFinalizeTransform>(layout, groups, num_streams, stats_collecting_params);
        });
        pipeline.resize(num_streams);
        return;
    }

    /// With keys, the groups are split into as many buckets as there are streams; without, the one group is one bucket.
    const size_t num_buckets = keys.empty() ? 1 : num_streams;
    auto data = std::make_shared<GPUManyAggregatedData>(layout, num_streams, num_buckets);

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
