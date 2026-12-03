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
#include <array>
#include <memory>
#include <mutex>
#include <optional>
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

/// The lanes that group the rows, at most: as Sirius runs 4 to 8 tasks on a device at once, enough that one waiting for the
/// device leaves it to the others, and few, as each keeps groups of its own.
constexpr size_t max_lanes = 8;

using Layout = GPUAggregatingStep::Layout;

/** Of a `GROUP BY` on the GPU in one hash table: the groups it had, by the key of the aggregation it replaces, to make the
  * table that large at once rather than grow it, which waits for the streams that fill it and moves every group. Kept as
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

/** How the lanes of a step group the rows of the chunks they take, and the merges after them emit the groups: shared by them,
  * each lane by its index. Every lane is finished before the first merge.
  */
class IGPUGroupingStrategy
{
public:
    virtual ~IGPUGroupingStrategy() = default;

    /// The stream that lane `lane` adds its batches on.
    virtual std::shared_ptr<GPU::StreamPtr> streamOfLane(size_t lane) const = 0;
    /// A batch, on the stream of the lane.
    virtual void addBatch(size_t lane, GPUChunkPtr batch) = 0;
    virtual void finishLane(size_t lane) = 0;
    /// The groups of part `part`, on the device, or no chunk.
    virtual Chunk mergePart(size_t part) = 0;
};

using GPUGroupingStrategyPtr = std::shared_ptr<IGPUGroupingStrategy>;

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

/// The groups of a `GROUP BY` through cuDF on a stream of their own, which outlives them, split into `num_parts` parts by the keys.
struct GPUGroups
{
    GPUGroups(const Layout & layout, size_t num_parts)
        : stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
        , group_by(layout.key_types, layout.value_types, layout.aggregates, num_parts, cuda::stream_ref{stream->get()})
    {
    }

    const std::shared_ptr<GPU::StreamPtr> stream;
    GPU::CudfGroupBy group_by;
};

using GPUGroupsPtr = std::shared_ptr<GPUGroups>;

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

/// Each lane into groups of its own through `CudfGroupBy`, split into parts by a hash of the keys, and each part of the groups
/// of every lane merged on its own, as the buckets of a two-level aggregation are.
class CudfGroupingStrategy final : public IGPUGroupingStrategy
{
public:
    CudfGroupingStrategy(Layout layout_, size_t num_lanes, size_t num_parts, std::optional<Columns> result_over_no_rows_)
        : layout(std::move(layout_))
        , result_over_no_rows(std::move(result_over_no_rows_))
    {
        lanes.reserve(num_lanes);
        for (size_t i = 0; i < num_lanes; ++i)
            lanes.push_back(std::make_shared<GPUGroups>(layout, num_parts));
    }

    std::shared_ptr<GPU::StreamPtr> streamOfLane(size_t lane) const override { return lanes.at(lane)->stream; }

    void addBatch(size_t lane, GPUChunkPtr batch) override
    {
        lanes.at(lane)->group_by.addBatch(
            columnsAt(*batch, layout.key_positions), columnsAt(*batch, layout.value_positions), batch->filterMask());
    }

    void finishLane(size_t) override { }

    Chunk mergePart(size_t part) override
    {
        Stopwatch watch;
        const auto merged = std::make_shared<GPUGroups>(layout, 1);
        for (const auto & lane : lanes)
            merged->group_by.absorbPart(lane->group_by, part);
        const size_t num_groups = merged->group_by.finalize();
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());

        if (num_groups == 0)
        {
            /// An aggregation without keys, of one part, emits its results over no rows.
            if (!result_over_no_rows)
                return {};
            std::vector<GPU::GPUElementType> types;
            for (const auto & aggregate : layout.aggregates)
                types.push_back(aggregate.result_type);
            return toChunk(rowOverNoRows(*result_over_no_rows, types, merged->stream));
        }

        auto device_batch = std::make_shared<GPUChunk>(merged->stream, num_groups);
        for (size_t i = 0; i < layout.key_positions.size(); ++i)
            device_batch->addColumn(merged->group_by.key(i));
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(merged->group_by.value(i));
        device_batch->holdMemory(merged);
        return toChunk(std::move(device_batch));
    }

private:
    const Layout layout;
    const std::optional<Columns> result_over_no_rows;
    std::vector<GPUGroupsPtr> lanes;
};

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
};

using GPUHashGroupsPtr = std::shared_ptr<GPUHashGroups>;

/// A slice of the groups of the hash table that a merge emits has at least this many rows, so that what comes after takes them
/// at once: 54M groups of TPC-H A20 in one chunk took 0.6 s to copy to the host.
constexpr size_t min_rows_per_slice = 1UL << 20;

/** Every lane into the one hash table of `CucoGroupBy`, on a stream of its own, which the first merge finalizes, and each
  * merge emits a slice of its groups. Taken for keys that `CucoGroupBy` takes, whatever `CudfGroupBy` would choose by the
  * first batch: with warm data it was faster than each of those strategies on TPC-H. Of 7 groups, 0.57 s rather than 0.82 s
  * of a streaming groupby; of A18, whose keys come sorted, 0.48 s rather than 0.65 s of sorted runs; of A17, 0.78 s rather
  * than 3.15 s of a hash groupby per batch.
  */
class CucoGroupingStrategy final : public IGPUGroupingStrategy
{
public:
    CucoGroupingStrategy(
        Layout layout_, size_t num_lanes, size_t max_slices_, size_t expected_groups, StatsCollectingParams stats_collecting_params_)
        : layout(std::move(layout_))
        , max_slices(max_slices_)
        , stats_collecting_params(std::move(stats_collecting_params_))
        , groups(std::make_shared<GPUHashGroups>(layout, expected_groups))
        , previous(num_lanes)
    {
        lane_streams.reserve(num_lanes);
        for (size_t i = 0; i < num_lanes; ++i)
            lane_streams.push_back(std::make_shared<GPU::StreamPtr>(GPU::createStream()));
    }

    std::shared_ptr<GPU::StreamPtr> streamOfLane(size_t lane) const override { return lane_streams.at(lane); }

    void addBatch(size_t lane, GPUChunkPtr batch) override
    {
        groups->group_by.addBatch(
            columnsAt(*batch, layout.key_positions),
            columnsAt(*batch, layout.value_positions),
            batch->filterMask(),
            cuda::stream_ref{lane_streams.at(lane)->get()});
        /// The rows the table kept aside are added from it at the next batch of the lane.
        previous.at(lane) = std::move(batch);
    }

    void finishLane(size_t lane) override
    {
        groups->group_by.finishStream(cuda::stream_ref{lane_streams.at(lane)->get()});
        previous.at(lane).reset();
    }

    Chunk mergePart(size_t part) override
    {
        std::call_once(finalized, [&]
        {
            Stopwatch watch;
            num_groups = groups->group_by.finalize();
            ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
            if (stats_collecting_params.isCollectionAndUseEnabled())
                GPUGroupsStatistics::instance().update(num_groups, stats_collecting_params);
            num_slices = std::clamp<size_t>(num_groups / min_rows_per_slice, 1, max_slices);
        });
        if (num_groups == 0 || part >= num_slices)
            return {};

        const size_t begin = num_groups * part / num_slices;
        const size_t end = num_groups * (part + 1) / num_slices;
        auto device_batch = std::make_shared<GPUChunk>(groups->stream, end - begin);
        for (size_t i = 0; i < layout.key_positions.size(); ++i)
            device_batch->addColumn(sliceOf(groups->group_by.key(i), begin, end));
        for (size_t i = 0; i < layout.aggregates.size(); ++i)
            device_batch->addColumn(sliceOf(groups->group_by.value(i), begin, end));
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
    const size_t max_slices;
    const StatsCollectingParams stats_collecting_params;
    const GPUHashGroupsPtr groups;
    std::vector<std::shared_ptr<GPU::StreamPtr>> lane_streams;
    std::vector<GPUChunkPtr> previous;

    std::once_flag finalized;
    size_t num_groups = 0;
    size_t num_slices = 0;
};

/// A lane: adds the rows of the chunks it takes as the strategy of the step does, and emits a chunk of no rows once its input
/// is done.
class GPUGroupingTransform : public IAccumulatingTransform
{
public:
    GPUGroupingTransform(GPUGroupingStrategyPtr strategy_, size_t lane_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , strategy(std::move(strategy_))
        , lane(lane_)
    {
    }

    String getName() const override { return "GPUGrouping"; }

protected:
    void consume(Chunk chunk) override
    {
        GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(strategy->streamOfLane(lane));
        const size_t rows = device_batch->rows();

        Stopwatch watch;
        strategy->addBatch(lane, std::move(device_batch));
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, rows);
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
    }

    Chunk generate() override
    {
        if (generated)
            return {};
        generated = true;
        strategy->finishLane(lane);
        return Chunk(Columns{}, 1);
    }

private:
    const GPUGroupingStrategyPtr strategy;
    const size_t lane;
    bool generated = false;
};

struct PartInfo : public ChunkInfoCloneable<PartInfo>
{
    explicit PartInfo(size_t part_) : part(part_) { }
    size_t part;
};

/// Once every lane is done, emits a chunk per part, for the merges of the parts, which run each on its own.
class GPUSplitLanesTransform : public IAccumulatingTransform
{
public:
    explicit GPUSplitLanesTransform(size_t num_parts_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , num_parts(num_parts_)
    {
    }

    String getName() const override { return "GPUSplitLanes"; }

protected:
    void consume(Chunk) override { }

    Chunk generate() override
    {
        if (next_part == num_parts)
            return {};
        Chunk chunk(Columns{}, 1);
        chunk.getChunkInfos().add(std::make_shared<PartInfo>(next_part++));
        return chunk;
    }

private:
    const size_t num_parts;
    size_t next_part = 0;
};

/// Emits the groups of a part, as the strategy of the step merges them.
class GPUMergePartTransform : public ISimpleTransform
{
public:
    explicit GPUMergePartTransform(GPUGroupingStrategyPtr strategy_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , strategy(std::move(strategy_))
    {
    }

    String getName() const override { return "GPUMergePart"; }

protected:
    void transform(Chunk & chunk) override
    {
        const auto info = infoOrThrow<PartInfo>(chunk, getName());
        chunk = strategy->mergePart(info->part);
    }

private:
    const GPUGroupingStrategyPtr strategy;
};

}

GPUAggregatingStep::GPUAggregatingStep(
    SharedHeader input_header_,
    SharedHeader output_header_,
    Names keys_,
    std::vector<Aggregate> aggregates_,
    std::optional<Columns> result_over_no_rows_,
    StatsCollectingParams stats_collecting_params_)
    : ITransformingStep(
          std::move(input_header_), std::move(output_header_), gpuStepTraits(/*per_stream=*/false, /*preserves_number_of_rows=*/false))
    , keys(std::move(keys_))
    , aggregates(std::move(aggregates_))
    , result_over_no_rows(std::move(result_over_no_rows_))
    , stats_collecting_params(std::move(stats_collecting_params_))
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
    const size_t num_lanes = std::min(pipeline.getNumStreams(), max_lanes);

    /// With keys, the lanes split their groups into as many parts as there are lanes, and the merges emit as many slices of the
    /// hash table at most; without, the one group is one part.
    const size_t num_parts = keys.empty() ? 1 : num_lanes;

    GPUGroupingStrategyPtr strategy;
    if (!keys.empty() && GPU::CucoGroupBy::canGroup(layout.key_types, layout.value_types, layout.aggregates))
    {
        size_t expected_groups = 0;
        if (stats_collecting_params.isCollectionAndUseEnabled())
        {
            if (const auto hint = GPUGroupsStatistics::instance().get(stats_collecting_params))
                expected_groups = std::min(*hint, stats_collecting_params.max_size_to_preallocate);
        }
        strategy = std::make_shared<CucoGroupingStrategy>(layout, num_lanes, num_parts, expected_groups, stats_collecting_params);
    }
    else
    {
        strategy = std::make_shared<CudfGroupingStrategy>(layout, num_lanes, num_parts, result_over_no_rows);
    }

    pipeline.resize(num_lanes);
    size_t lane = 0;
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUGroupingTransform>(strategy, lane++); });
    pipeline.resize(1);
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUSplitLanesTransform>(num_parts); });
    pipeline.resize(num_parts);
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUMergePartTransform>(strategy); });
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
