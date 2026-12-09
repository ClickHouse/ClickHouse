#include <GPU/QueryPlan/GPUAggregatingStep.h>

#if USE_GPU

#include <GPU/CudfGroupBy.cuh>
#include <GPU/GroupByStrategy.h>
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
#include <unordered_map>

namespace ProfileEvents
{
    extern const Event GPUAggregationRows;
    extern const Event GPUAggregationBatches;
    extern const Event GPUAggregationMicroseconds;
    extern const Event GPUAggregationHashTableBytes;
    extern const Event GPUAggregationHashTableGrowths;
    extern const Event GPUAggregationHashTableGrowthsThroughHost;
    extern const Event GPUAggregationHashTableGrowthMicroseconds;
    extern const Event GPUMemoryPoolPeakBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// From here, for `GPUMemoryPoolPeakBytes`: of the whole device, as the pool is.
void resetMemoryPoolPeak()
{
    uint64_t no_peak = 0;
    GPU::checkCuda(
        cudaMemPoolSetAttribute(GPU::GPUDevice::instance().resources().memory_pool, cudaMemPoolAttrUsedMemHigh, &no_peak),
        "Cannot reset the most memory of the device in use from its pool");
}

void reportMemoryPoolPeak()
{
    uint64_t peak = 0;
    GPU::checkCuda(
        cudaMemPoolGetAttribute(GPU::GPUDevice::instance().resources().memory_pool, cudaMemPoolAttrUsedMemHigh, &peak),
        "Cannot get the most memory of the device in use from its pool");
    ProfileEvents::increment(ProfileEvents::GPUMemoryPoolPeakBytes, peak);
}

}

namespace
{

/// The streams that aggregate the rows, at most, each into groups of its own, as the `AggregatingTransform`s of
/// `AggregatingStep`: as Sirius runs 4 to 8 tasks on a device at once, enough that one waiting for the device leaves it to
/// the others, and few, as each keeps groups of its own.
constexpr size_t max_aggregating_streams = 8;

using Layout = GPUAggregatingStep::Layout;

/** What the `GPUAggregatingTransform`s of a step share, as `ManyAggregatedData` on the CPU: the groups of all of them, the
  * streams that they and the parts of the groups are finalized on, and how many of them are done.
  */
struct GPUManyAggregatedData
{
    GPUManyAggregatedData(size_t num_streams, size_t num_part_streams, GPUGroupsStatistics statistics_)
        : statistics(std::move(statistics_))
        , own_stream(GPU::GPUDevice::instance().nextStream())
    {
        for (size_t i = 0; i < num_streams; ++i)
            streams.push_back(GPU::GPUDevice::instance().nextStream());
        for (size_t i = 0; i < num_part_streams; ++i)
            part_streams.push_back(GPU::GPUDevice::instance().nextStream());
    }

    /// Of a finalized part: once every part is, the groups of all of them are remembered for the next run of the query.
    void partFinalized(size_t groups)
    {
        const size_t all_groups = num_groups.fetch_add(groups) + groups;
        if (num_finalized_parts.fetch_add(1) + 1 == num_parts.load())
            statistics.update(all_groups);
    }

    const GPUGroupsStatistics statistics;

    /// Of the pool of the device, which may give one of them to several lanes, parts and queries. Every stream that
    /// `group_by` takes outlives it.
    const std::shared_ptr<GPU::StreamPtr> own_stream;
    std::vector<std::shared_ptr<GPU::StreamPtr>> streams;
    /// Of each `GPUFinalizingPartTransform`, which finalizes the parts it takes on it.
    std::vector<std::shared_ptr<GPU::StreamPtr>> part_streams;
    std::unique_ptr<GPU::IGroupByStrategy> group_by;

    std::atomic<size_t> num_finished = 0;
    /// Of `group_by->finalize`, once the last lane is finished.
    std::atomic<size_t> num_parts = 0;
    std::atomic<size_t> num_finalized_parts = 0;
    std::atomic<size_t> num_groups = 0;
};

using GPUManyAggregatedDataPtr = std::shared_ptr<GPUManyAggregatedData>;

/// A part of the groups of the step, to finalize.
struct GPUPartInfo : public ChunkInfoCloneable<GPUPartInfo>
{
    GPUPartInfo(GPUManyAggregatedDataPtr data_, size_t part_) : data(std::move(data_)), part(part_) { }
    GPUManyAggregatedDataPtr data;
    size_t part;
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
/// CPU. The last of the transforms of the step to be done finalizes the groups, and emits a chunk per part of them.
class GPUAggregatingTransform : public IAccumulatingTransform
{
public:
    GPUAggregatingTransform(Layout layout_, GPUManyAggregatedDataPtr data_, size_t index)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , layout(std::move(layout_))
        , data(std::move(data_))
        , lane(index)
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
            lane,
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
            data->group_by->finishLane(lane);
            previous.reset();
            is_last = data->num_finished.fetch_add(1) + 1 == data->streams.size();
            if (is_last)
            {
                Stopwatch watch;
                num_parts = data->group_by->finalize();
                data->num_parts = num_parts;
                ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());

                const GPU::GroupByMemory memory = data->group_by->memory();
                ProfileEvents::increment(ProfileEvents::GPUAggregationHashTableBytes, memory.table_bytes);
                ProfileEvents::increment(ProfileEvents::GPUAggregationHashTableGrowths, memory.growths);
                ProfileEvents::increment(ProfileEvents::GPUAggregationHashTableGrowthsThroughHost, memory.growths_through_host);
                ProfileEvents::increment(ProfileEvents::GPUAggregationHashTableGrowthMicroseconds, memory.growth_microseconds);
                reportMemoryPoolPeak();
            }
        }
        if (next_part == num_parts)
            return {};

        Chunk chunk(Columns{}, 1);
        chunk.getChunkInfos().add(std::make_shared<GPUPartInfo>(data, next_part++));
        return chunk;
    }

private:
    const Layout layout;
    const GPUManyAggregatedDataPtr data;
    const size_t lane;
    const std::shared_ptr<GPU::StreamPtr> stream;
    GPUChunkPtr previous;
    bool done = false;
    bool is_last = false;
    /// Of the last to be done.
    size_t num_parts = 0;
    size_t next_part = 0;
};

/// What the `GPUInOrderAggregatingTransform`s of a step share: the groups at the ends of their batches, and their streams.
struct GPUInOrderAggregatedData
{
    explicit GPUInOrderAggregatedData(size_t num_streams, const Layout & layout)
        : group_by(layout.key_types, layout.value_types, layout.aggregates)
    {
        for (size_t i = 0; i < num_streams; ++i)
            streams.push_back(GPU::GPUDevice::instance().nextStream());
    }

    /// Of the pool of the device. Every stream that `group_by` takes outlives it, see `GPU::CudfSortedGroupBy::addBatch`.
    std::vector<std::shared_ptr<GPU::StreamPtr>> streams;
    GPU::CudfSortedGroupBy group_by;
    std::atomic<size_t> num_finished = 0;
};

using GPUInOrderAggregatedDataPtr = std::shared_ptr<GPUInOrderAggregatedData>;

/// The chunk of finished groups, which own their columns, on `stream`; or none of no groups.
Chunk chunkOfGroups(std::shared_ptr<GPU::CudfGroups> groups, const Layout & layout, std::shared_ptr<GPU::StreamPtr> stream)
{
    const size_t rows = groups->rows();
    if (rows == 0)
        return {};
    auto device_batch = std::make_shared<GPUChunk>(std::move(stream), rows);
    for (size_t i = 0; i < layout.key_positions.size(); ++i)
        device_batch->addColumn(groups->key(i), groups);
    for (size_t i = 0; i < layout.aggregates.size(); ++i)
        device_batch->addColumn(groups->value(i), groups);
    return toChunk(std::move(device_batch));
}

/// Groups each batch it takes on stream `index` of the step as soon as it comes, and emits its finished groups: those of
/// no other batch, see `GPU::CudfSortedGroupBy`. The last of the transforms of the step to be done emits the groups at
/// the ends of all the batches.
class GPUInOrderAggregatingTransform : public IAccumulatingTransform
{
public:
    GPUInOrderAggregatingTransform(Layout layout_, GPUInOrderAggregatedDataPtr data_, size_t index)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , layout(std::move(layout_))
        , data(std::move(data_))
        , stream(data->streams.at(index))
    {
    }

    String getName() const override { return "GPUInOrderAggregatingTransform"; }

protected:
    void consume(Chunk chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(stream);

        Stopwatch watch;
        auto groups = std::make_shared<GPU::CudfGroups>();
        data->group_by.addBatch(
            columnsAt(*device_batch, layout.key_positions),
            columnsAt(*device_batch, layout.value_positions),
            device_batch->filterMask(),
            cuda::stream_ref{stream->get()},
            *groups);
        /// Alive until the next batch of the stream, which comes after this one on it.
        previous = device_batch;
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, device_batch->rows());
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());

        if (Chunk groups_chunk = chunkOfGroups(std::move(groups), layout, stream))
            setReadyChunk(std::move(groups_chunk));
    }

    Chunk generate() override
    {
        if (done)
            return {};
        done = true;
        previous.reset();
        if (data->num_finished.fetch_add(1) + 1 != data->streams.size())
            return {};

        Stopwatch watch;
        auto groups = std::make_shared<GPU::CudfGroups>();
        data->group_by.finalize(cuda::stream_ref{stream->get()}, *groups);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
        reportMemoryPoolPeak();
        return chunkOfGroups(std::move(groups), layout, stream);
    }

private:
    const Layout layout;
    const GPUInOrderAggregatedDataPtr data;
    const std::shared_ptr<GPU::StreamPtr> stream;
    GPUChunkPtr previous;
    bool done = false;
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

/// Finalizes the parts of the groups of the step that it takes, on stream `index` of the parts, and emits them, on the
/// device, as `MergingAggregatedBucketTransform` on the CPU does its buckets. The groups of different parts differ.
class GPUFinalizingPartTransform : public ISimpleTransform
{
public:
    GPUFinalizingPartTransform(Layout layout_, std::optional<Columns> result_over_no_rows_, size_t index_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , layout(std::move(layout_))
        , result_over_no_rows(std::move(result_over_no_rows_))
        , index(index_)
    {
    }

    String getName() const override { return "GPUFinalizingPartTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        const auto info = infoOrThrow<GPUPartInfo>(chunk, getName());
        chunk.clear();
        GPUManyAggregatedData & data = *info->data;
        const size_t part = info->part;
        const auto & stream = data.part_streams.at(index);

        Stopwatch watch;
        const size_t num_groups = data.group_by->finalizePart(part, cuda::stream_ref{stream->get()});
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
        data.partFinalized(num_groups);

        if (num_groups == 0)
        {
            /// An aggregation without keys, of one part, emits its results over no rows.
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
            device_batch->addColumn(data.group_by->key(part, i), info->data);
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(data.group_by->value(part, i), info->data);
        chunk = toChunk(std::move(device_batch));
    }

private:
    const Layout layout;
    const std::optional<Columns> result_over_no_rows;
    const size_t index;
};

}

GPUAggregatingStep::GPUAggregatingStep(
    SharedHeader input_header_,
    SharedHeader output_header_,
    Names keys_,
    std::vector<Aggregate> aggregates_,
    std::optional<Columns> result_over_no_rows_,
    GPUGroupsStatistics statistics_,
    bool use_hash_table_,
    bool in_order_)
    : ITransformingStep(
          std::move(input_header_), std::move(output_header_), gpuStepTraits(/*per_stream=*/false, /*preserves_number_of_rows=*/false))
    , keys(std::move(keys_))
    , aggregates(std::move(aggregates_))
    , result_over_no_rows(std::move(result_over_no_rows_))
    , statistics(std::move(statistics_))
    , use_hash_table(use_hash_table_)
    , in_order(in_order_)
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
    /// A `GROUP BY` on the device groups at least a column of values, and also without keys as it does with them.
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
    if (in_order && keys.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A GROUP BY on the GPU in the order of no keys");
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
    resetMemoryPoolPeak();
    if (in_order)
    {
        auto data = std::make_shared<GPUInOrderAggregatedData>(num_streams, layout);
        pipeline.resize(num_streams);
        size_t index = 0;
        pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUInOrderAggregatingTransform>(layout, data, index++); });
        return;
    }
    /// With keys, the parts of the groups are finalized in as many streams as aggregate them; without, the one group is one part.
    const size_t num_part_streams = keys.empty() ? 1 : num_streams;

    auto data = std::make_shared<GPUManyAggregatedData>(num_streams, num_part_streams, statistics);
    GPU::GroupByOptions options{
        .num_lanes = num_streams,
        .num_part_streams = num_part_streams,
        .expected_groups = statistics.expectedGroups(),
        .allow_hash_table = use_hash_table,
        .stream = cuda::stream_ref{data->own_stream->get()},
    };
    data->group_by = GPU::makeGroupByStrategy(layout.key_types, layout.value_types, layout.aggregates, options);

    pipeline.resize(num_streams);
    size_t index = 0;
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUAggregatingTransform>(layout, data, index++); });
    pipeline.resize(num_part_streams);
    size_t part_index = 0;
    pipeline.addSimpleTransform([&](const SharedHeader &)
    {
        return std::make_shared<GPUFinalizingPartTransform>(layout, result_over_no_rows, part_index++);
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
    if (in_order)
        format_settings.out << format_settings.detail_prefix << "In order of the keys\n";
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
    map.add("In Order", in_order);
    auto aggregates_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & aggregate : aggregates)
        aggregates_array->add(aggregate.description);
    map.add("Aggregates", std::move(aggregates_array));
}

}

#endif
