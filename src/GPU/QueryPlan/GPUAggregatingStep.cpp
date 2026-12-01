#include <GPU/QueryPlan/GPUAggregatingStep.h>

#if USE_GPU

#include <GPU/CudfGroupBy.cuh>
#include <GPU/GPUColumns.h>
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
#include <array>
#include <memory>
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

/// What the processors of the step share: the columns of the input it groups by and aggregates, as the device takes them.
struct AggregationState
{
    std::vector<size_t> key_positions;
    std::vector<GPU::GPUElementType> key_types;
    /// Each column an aggregate is of, once.
    std::vector<size_t> value_positions;
    std::vector<GPU::GPUElementType> value_types;
    std::vector<GPU::GPUGroupByAggregate> aggregates;
    /// The parts the groups of the lanes are split into by the keys, each merged on its own.
    size_t num_parts = 1;
    std::optional<Columns> result_over_no_rows;
};

using AggregationStatePtr = std::shared_ptr<const AggregationState>;

/// The groups of a `GROUP BY` on a stream of their own, which outlives them.
struct GPUGroups
{
    GPUGroups(const AggregationState & state, size_t num_parts)
        : stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
        , group_by(state.key_types, state.value_types, state.aggregates, num_parts, cuda::stream_ref{stream->get()})
    {
    }

    const std::shared_ptr<GPU::StreamPtr> stream;
    GPU::CudfGroupBy group_by;
};

using GPUGroupsPtr = std::shared_ptr<GPUGroups>;

struct LaneGroupsInfo : public ChunkInfoCloneable<LaneGroupsInfo>
{
    explicit LaneGroupsInfo(GPUGroupsPtr lane_) : lane(std::move(lane_)) { }
    GPUGroupsPtr lane;
};

struct LanePartInfo : public ChunkInfoCloneable<LanePartInfo>
{
    LanePartInfo(std::shared_ptr<const std::vector<GPUGroupsPtr>> lanes_, size_t part_) : lanes(std::move(lanes_)), part(part_) { }
    std::shared_ptr<const std::vector<GPUGroupsPtr>> lanes;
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

/// A lane: groups the rows of the chunks it takes on a stream of its own, and then emits its groups, for the merge.
class GPUGroupingTransform : public IAccumulatingTransform
{
public:
    explicit GPUGroupingTransform(AggregationStatePtr state_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , state(std::move(state_))
        , lane(std::make_shared<GPUGroups>(*state, state->num_parts))
    {
    }

    String getName() const override { return "GPUGrouping"; }

protected:
    void consume(Chunk chunk) override
    {
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        device_batch->switchStream(lane->stream);

        Stopwatch watch;
        lane->group_by.addBatch(columnsAt(*device_batch, state->key_positions), columnsAt(*device_batch, state->value_positions), device_batch->filterMask());
        ProfileEvents::increment(ProfileEvents::GPUAggregationRows, device_batch->rows());
        ProfileEvents::increment(ProfileEvents::GPUAggregationBatches);
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());
    }

    Chunk generate() override
    {
        if (generated)
            return {};
        generated = true;

        Chunk chunk(Columns{}, 1);
        chunk.getChunkInfos().add(std::make_shared<LaneGroupsInfo>(lane));
        return chunk;
    }

private:
    const AggregationStatePtr state;
    const GPUGroupsPtr lane;
    bool generated = false;
};

/// Takes the lanes, each of its groups split into parts by a hash of the keys, and emits a chunk per part, for the merges
/// of the parts, which run each on its own.
class GPUSplitLanesTransform : public IAccumulatingTransform
{
public:
    explicit GPUSplitLanesTransform(AggregationStatePtr state_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , state(std::move(state_))
    {
    }

    String getName() const override { return "GPUSplitLanes"; }

protected:
    void consume(Chunk chunk) override { lanes.push_back(infoOrThrow<LaneGroupsInfo>(chunk, getName())->lane); }

    Chunk generate() override
    {
        if (!all_lanes)
            all_lanes = std::make_shared<const std::vector<GPUGroupsPtr>>(std::move(lanes));
        if (next_part == state->num_parts)
            return {};

        Chunk chunk(Columns{}, 1);
        chunk.getChunkInfos().add(std::make_shared<LanePartInfo>(all_lanes, next_part++));
        return chunk;
    }

private:
    const AggregationStatePtr state;
    std::vector<GPUGroupsPtr> lanes;
    std::shared_ptr<const std::vector<GPUGroupsPtr>> all_lanes;
    size_t next_part = 0;
};

/// The row an aggregation without keys emits where no row came, on the device as its groups are.
GPUChunkPtr rowOverNoRows(const Columns & row, const std::vector<GPU::GPUElementType> & types, std::shared_ptr<GPU::StreamPtr> stream)
{
    auto device_batch = std::make_shared<GPUChunk>(stream, 1);
    const cuda::stream_ref own{stream->get()};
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
        /// Held by the chunk, as the copy may read them after it returns.
        auto offsets = std::make_shared<const std::array<UInt64, 2>>(std::array<UInt64, 2>{0, value.size()});
        auto offsets_memory = std::make_shared<GPU::DeviceBuffer>(own);
        offsets_memory->append(std::string_view(reinterpret_cast<const char *>(offsets->data()), sizeof(*offsets)));
        device_batch->holdMemory(std::move(offsets));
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
    return device_batch;
}

/// Merges one part of the groups of every lane, on a stream of its own, and emits them, on the device. The keys of
/// different parts differ, so the parts are the groups of the aggregation.
class GPUMergePartTransform : public ISimpleTransform
{
public:
    explicit GPUMergePartTransform(AggregationStatePtr state_)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , state(std::move(state_))
    {
    }

    String getName() const override { return "GPUMergePart"; }

protected:
    void transform(Chunk & chunk) override
    {
        const auto info = infoOrThrow<LanePartInfo>(chunk, getName());
        chunk.clear();

        Stopwatch watch;
        const auto merged = std::make_shared<GPUGroups>(*state, 1);
        for (const auto & lane : *info->lanes)
            merged->group_by.absorbPart(lane->group_by, info->part);
        const size_t num_groups = merged->group_by.finalize();
        ProfileEvents::increment(ProfileEvents::GPUAggregationMicroseconds, watch.elapsedMicroseconds());

        if (num_groups == 0)
        {
            /// An aggregation without keys, of one part, emits its results over no rows.
            if (state->result_over_no_rows)
            {
                std::vector<GPU::GPUElementType> types;
                for (const auto & aggregate : state->aggregates)
                    types.push_back(aggregate.result_type);
                chunk = toChunk(rowOverNoRows(*state->result_over_no_rows, types, merged->stream));
            }
            return;
        }

        auto device_batch = std::make_shared<GPUChunk>(merged->stream, num_groups);
        for (size_t i = 0; i < state->key_positions.size(); ++i)
            device_batch->addColumn(merged->group_by.key(i));
        for (size_t i = 0; i < state->aggregates.size(); ++i)
            device_batch->addColumn(merged->group_by.value(i));
        device_batch->holdMemory(merged);
        chunk = toChunk(std::move(device_batch));
    }

private:
    const AggregationStatePtr state;
};

}

GPUAggregatingStep::GPUAggregatingStep(
    SharedHeader input_header_,
    SharedHeader output_header_,
    Names keys_,
    std::vector<Aggregate> aggregates_,
    std::optional<Columns> result_over_no_rows_)
    : ITransformingStep(std::move(input_header_), std::move(output_header_), gpuStepTraits(/*per_stream=*/false, /*preserves_number_of_rows=*/false))
    , keys(std::move(keys_))
    , aggregates(std::move(aggregates_))
    , result_over_no_rows(std::move(result_over_no_rows_))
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
    /// `CudfGroupBy` groups at least a column of values, and sums a `Float32` into a `Float32` also without keys, where
    /// ClickHouse sums it into a `Float64`.
    if (std::ranges::none_of(aggregates, [](const Aggregate & aggregate) { return aggregate.argument.has_value(); }))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A GROUP BY on the GPU of {} keys and aggregates of no column", keys.size());
    for (const Aggregate & aggregate : aggregates)
    {
        if (aggregate.aggregation != GPU::GPUAggregationKind::Sum || !aggregate.argument)
            continue;
        const auto * argument = input.findByName(*aggregate.argument);
        if (argument && GPU::elementTypeOf(*argument->type) == GPU::GPUElementType::Float32)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A GROUP BY on the GPU of a sum of a Float32: {}", aggregate.description);
    }
    if (result_over_no_rows && (!keys.empty() || result_over_no_rows->size() != aggregates.size()))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "A GROUP BY on the GPU of {} keys and {} aggregates with {} results over no rows",
            keys.size(),
            aggregates.size(),
            result_over_no_rows->size());
}

void GPUAggregatingStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const Block & input = *input_headers.front();
    auto state = std::make_shared<AggregationState>();

    state->key_positions = positionsIn(input, keys, getName());
    DataTypes key_types;
    for (const size_t position : state->key_positions)
        key_types.push_back(input.getByPosition(position).type);
    state->key_types = GPU::groupByKeysOrThrow(key_types);

    std::unordered_map<String, uint32_t> value_by_name;
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const Aggregate & aggregate = aggregates[i];
        uint32_t column = GPU::GPUGroupByAggregate::no_column;
        if (aggregate.argument)
        {
            const auto [value, inserted] = value_by_name.emplace(*aggregate.argument, static_cast<uint32_t>(state->value_positions.size()));
            if (inserted)
            {
                const size_t position = positionsIn(input, {*aggregate.argument}, getName()).front();
                state->value_positions.push_back(position);
                state->value_types.push_back(GPU::uploadTypeOrThrow(*input.getByPosition(position).type));
            }
            column = value->second;
        }
        state->aggregates.push_back({
            .aggregation = aggregate.aggregation,
            .column = column,
            .result_type = GPU::columnTypeOrThrow(*output_header->getByPosition(keys.size() + i).type),
        });
    }
    state->result_over_no_rows = result_over_no_rows;

    const size_t num_lanes = std::min(pipeline.getNumStreams(), max_lanes);
    /// With keys, the lanes split their groups into as many parts as there are lanes; without, the one group is one part.
    state->num_parts = keys.empty() ? 1 : num_lanes;

    pipeline.resize(num_lanes);
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUGroupingTransform>(state); });
    pipeline.resize(1);
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUSplitLanesTransform>(state); });
    pipeline.resize(state->num_parts);
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUMergePartTransform>(state); });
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
