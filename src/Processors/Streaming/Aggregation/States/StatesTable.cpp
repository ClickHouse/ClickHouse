#include <Processors/Streaming/Aggregation/States/StatesTable.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/DataTypeLowCardinality.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnSparse.h>
#include <Columns/replaceNegativeZeros.h>

#include <IO/ReadBufferFromString.h>

#include <Common/ColumnsHashing.h>
#include <Common/HashTable/HashSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <ranges>
#include <utility>

namespace DB
{

namespace
{

using StatesMap = HashMapWithSavedHash<std::string_view, AggregateDataPtr>;
using RowStates = PaddedPODArray<AggregateDataPtr>;
using KeyHasher = ColumnsHashing::HashMethodSerialized<StatesMap::value_type, StatesMap::mapped_type, false, false>;

ColumnPtr materializeKeyColumn(const ColumnPtr & column)
{
    return replaceNegativeZeros(recursiveRemoveSparse(column->convertToFullColumnIfConst()->convertToFullColumnIfReplicated()));
}

ColumnPtr materializeArgumentColumn(const ColumnPtr & column)
{
    return recursiveRemoveLowCardinality(recursiveRemoveSparse(column->convertToFullColumnIfConst()->convertToFullColumnIfReplicated()));
}

std::pair<Columns, ColumnRawPtrs> materializeColumns(const Columns & columns, const VectorWithMemoryTracking<size_t> & positions, ColumnPtr (*materialize)(const ColumnPtr &))
{
    auto materialized_columns = positions
        | std::views::transform([&](size_t position) { return materialize(columns[position]); })
        | std::ranges::to<Columns>();

    auto raw_columns = materialized_columns
        | std::views::transform([](const ColumnPtr & column) { return column.get(); })
        | std::ranges::to<ColumnRawPtrs>();

    return {std::move(materialized_columns), std::move(raw_columns)};
}

ColumnAggregateFunction & getStatesColumn(const StreamingAggregationParams & params, MutableColumns & columns, size_t aggregate)
{
    return assert_cast<ColumnAggregateFunction &>(*columns[params.keys.size() + aggregate]);
}

const ColumnAggregateFunction & getStatesColumn(const StreamingAggregationParams & params, const Columns & columns, size_t aggregate)
{
    return assert_cast<const ColumnAggregateFunction &>(*columns[params.keys.size() + aggregate]);
}

AggregateDataPtr createStates(const StreamingAggregationParams & params, Arena & arena)
{
    AggregateDataPtr states = arena.alignedAlloc(params.states_layout.size, params.states_layout.alignment);

    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        try
        {
            params.aggregates[i].function->create(states + params.states_layout.state_offsets[i]);
        }
        catch (...)
        {
            for (size_t created = 0; created < i; ++created)
                params.aggregates[created].function->destroy(states + params.states_layout.state_offsets[created]);

            throw;
        }
    }

    return states;
}

void destroyStates(const StreamingAggregationParams & params, StatesMap & per_key_groups, AggregateDataPtr states_without_key) noexcept
{
    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        const auto & function = *params.aggregates[i].function;
        if (function.hasTrivialDestructor())
            continue;

        const size_t offset = params.states_layout.state_offsets[i];

        if (states_without_key)
            function.destroy(states_without_key + offset);

        for (auto & cell : per_key_groups)
            if (cell.getMapped())
                function.destroy(cell.getMapped() + offset);
    }
}

void findOrCreateStatesWithoutKey(const StreamingAggregationParams & params, Arena & arena, AggregateDataPtr & states_without_key, RowStates & row_states)
{
    if (!states_without_key)
        states_without_key = createStates(params, arena);

    std::ranges::fill(row_states, states_without_key);
}

void findOrCreateStatesByKey(const StreamingAggregationParams & params, const ColumnRawPtrs & key_columns, Arena & arena, StatesMap & per_key_groups, RowStates & row_states)
{
    KeyHasher key_hasher(key_columns, {}, KeyHasher::createContext({}));
    for (size_t row = 0; row < row_states.size(); ++row)
    {
        auto result = key_hasher.emplaceKey(per_key_groups, row, arena);

        if (result.isInserted())
        {
            result.setMapped(nullptr);
            result.setMapped(createStates(params, arena));
        }

        row_states[row] = result.getMapped();
    }
}

void addRowsToStates(const StreamingAggregationParams & params, const Columns & columns, RowStates & row_states, Arena & arena)
{
    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        auto [argument_columns, raw_argument_columns] = materializeColumns(columns, params.argument_positions[i], materializeArgumentColumn);
        params.aggregates[i].function->addBatch(0, row_states.size(), row_states.data(), params.states_layout.state_offsets[i], raw_argument_columns.data(), &arena);
    }
}

void mergeRowsIntoStates(const StreamingAggregationParams & params, const Columns & columns, RowStates & row_states, Arena & arena)
{
    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        const auto source_states = getStatesColumn(params, columns, i).getData();
        params.aggregates[i].function->mergeBatch(0, row_states.size(), row_states.data(), params.states_layout.state_offsets[i], source_states.data(), &arena);
    }
}

Chunk finalizeStatesWithoutKey(const StreamingAggregationParams & params, AggregateDataPtr states_without_key, Arena & arena)
{
    auto result_columns = params.finalized_header.cloneEmptyColumns();

    for (size_t i = 0; i < params.aggregates.size(); ++i)
        params.aggregates[i].function->insertMergeResultInto(states_without_key + params.states_layout.state_offsets[i], *result_columns[i], &arena);

    return Chunk(std::move(result_columns), 1);
}

Chunk finalizeUpdatedStatesByKey(const StreamingAggregationParams & params, const ColumnRawPtrs & key_columns, const RowStates & row_states, Arena & arena)
{
    auto result_columns = params.finalized_header.cloneEmptyColumns();
    HashSet<UInt64> seen_states;

    for (size_t row = 0; row < row_states.size(); ++row)
    {
        const bool is_first_row_of_key = seen_states.insert(reinterpret_cast<UInt64>(row_states[row])).second;
        if (!is_first_row_of_key)
            continue;

        for (size_t i = 0; i < params.keys.size(); ++i)
            result_columns[i]->insertFrom(*key_columns[i], row);

        for (size_t i = 0; i < params.aggregates.size(); ++i)
            params.aggregates[i].function->insertMergeResultInto(row_states[row] + params.states_layout.state_offsets[i], *result_columns[params.keys.size() + i], &arena);
    }

    return Chunk(std::move(result_columns), seen_states.size());
}

MutableColumns makeStatesColumns(const StreamingAggregationParams & params, const ArenaPtr & arena, size_t rows)
{
    auto columns = params.states_header.cloneEmptyColumns();

    for (auto & column : columns)
        column->reserve(rows);

    for (size_t i = 0; i < params.aggregates.size(); ++i)
        getStatesColumn(params, columns, i).addArena(arena);

    return columns;
}

void moveStatesIntoColumns(const StreamingAggregationParams & params, AggregateDataPtr & states, MutableColumns & columns)
{
    for (size_t i = 0; i < params.aggregates.size(); ++i)
        getStatesColumn(params, columns, i).getData().push_back(states + params.states_layout.state_offsets[i]);

    states = nullptr;
}

Chunks convertStatesWithoutKeyToChunks(const StreamingAggregationParams & params, const ArenaPtr & arena, AggregateDataPtr & states)
{
    Chunks chunks;

    if (states)
    {
        auto columns = makeStatesColumns(params, arena, 1);
        moveStatesIntoColumns(params, states, columns);
        chunks.emplace_back(std::move(columns), 1);
    }

    return chunks;
}

Chunks convertStatesByKeyToChunks(const StreamingAggregationParams & params, const ArenaPtr & arena, StatesMap & per_key_groups)
{
    chassert(params.max_block_size > 0);

    Chunks chunks;

    auto end = per_key_groups.end();
    auto it = per_key_groups.begin();
    while (it != end)
    {
        auto columns = makeStatesColumns(params, arena, std::min<size_t>(params.max_block_size, per_key_groups.size()));

        size_t rows = 0;
        auto chunk_end = it;
        for (; chunk_end != end && rows < params.max_block_size; ++chunk_end)
        {
            ReadBufferFromString serialized_key(chunk_end->getKey());
            for (size_t i = 0; i < params.keys.size(); ++i)
                columns[i]->deserializeAndInsertFromArena(serialized_key, /*settings=*/nullptr);

            ++rows;
        }

        for (; it != chunk_end; ++it)
            moveStatesIntoColumns(params, it->getMapped(), columns);

        chunks.emplace_back(std::move(columns), rows);
    }

    return chunks;
}

}

StatesTable::StatesTable(const StreamingAggregationParams & params_, const KeysCounterPtr & keys_counter_)
    : params(params_)
    , keys_counter(keys_counter_)
    , arena(std::make_shared<Arena>())
{
}

StatesTable::~StatesTable()
{
    destroyStates(params, per_key_groups, states_without_key);
}

void StatesTable::addRows(const Columns & columns, size_t rows)
{
    chassert(arena);

    if (rows == 0)
        return;

    const auto [key_columns, raw_key_columns] = materializeColumns(columns, params.key_positions, materializeKeyColumn);
    row_states_buffer.resize(rows);
    const size_t keys_before = per_key_groups.size();

    if (params.keys.empty())
        findOrCreateStatesWithoutKey(params, *arena, states_without_key, row_states_buffer);
    else
        findOrCreateStatesByKey(params, raw_key_columns, *arena, per_key_groups, row_states_buffer);

    keys_counter->incrementAndCheck(per_key_groups.size() - keys_before);
    addRowsToStates(params, columns, row_states_buffer, *arena);
}

void StatesTable::addStates(const Columns & columns, size_t rows)
{
    chassert(arena);

    if (rows == 0)
        return;

    const auto [key_columns, raw_key_columns] = materializeColumns(columns, params.states_key_positions, materializeKeyColumn);
    row_states_buffer.resize(rows);
    const size_t keys_before = per_key_groups.size();

    if (params.keys.empty())
        findOrCreateStatesWithoutKey(params, *arena, states_without_key, row_states_buffer);
    else
        findOrCreateStatesByKey(params, raw_key_columns, *arena, per_key_groups, row_states_buffer);

    keys_counter->incrementAndCheck(per_key_groups.size() - keys_before);
    mergeRowsIntoStates(params, columns, row_states_buffer, *arena);
}

Chunk StatesTable::updateStatesAndFinalize(const Columns & columns, size_t rows)
{
    chassert(arena);

    if (rows == 0)
        return Chunk(params.finalized_header.cloneEmptyColumns(), 0);

    const auto [key_columns, raw_key_columns] = materializeColumns(columns, params.key_positions, materializeKeyColumn);
    row_states_buffer.resize(rows);
    const size_t keys_before = per_key_groups.size();

    if (params.keys.empty())
        findOrCreateStatesWithoutKey(params, *arena, states_without_key, row_states_buffer);
    else
        findOrCreateStatesByKey(params, raw_key_columns, *arena, per_key_groups, row_states_buffer);

    keys_counter->incrementAndCheck(per_key_groups.size() - keys_before);
    addRowsToStates(params, columns, row_states_buffer, *arena);

    if (params.keys.empty())
        return finalizeStatesWithoutKey(params, states_without_key, *arena);
    else
        return finalizeUpdatedStatesByKey(params, raw_key_columns, row_states_buffer, *arena);
}

Chunks StatesTable::convertToStatesChunks()
{
    chassert(arena);
    keys_counter->decrement(per_key_groups.size());

    Chunks chunks;
    if (params.keys.empty())
        chunks = convertStatesWithoutKeyToChunks(params, arena, states_without_key);
    else
        chunks = convertStatesByKeyToChunks(params, arena, per_key_groups);

    arena.reset();
    return chunks;
}

}
