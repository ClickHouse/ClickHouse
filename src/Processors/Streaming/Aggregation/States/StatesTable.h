#pragma once

#include <Processors/Chunk.h>
#include <Processors/Streaming/Aggregation/States/KeysCounter.h>

#include <AggregateFunctions/IAggregateFunction_fwd.h>

#include <Columns/IColumn.h>

#include <Common/Arena.h>
#include <Common/HashTable/HashMap.h>
#include <Common/PODArray.h>

namespace DB
{

struct StreamingAggregationParams;

/// For every key, the states of its aggregate functions.
class StatesTable
{
public:
    StatesTable(const StreamingAggregationParams & params_, const KeysCounterPtr & keys_counter_);
    ~StatesTable();

    void addRows(const Columns & columns, size_t rows);
    void addStates(const Columns & columns, size_t rows);
    Chunk updateStatesAndFinalize(const Columns & columns, size_t rows);
    Chunks convertToStatesChunks();

private:
    const StreamingAggregationParams & params;
    const KeysCounterPtr keys_counter;

    ArenaPtr arena;
    HashMapWithSavedHash<std::string_view, AggregateDataPtr> per_key_groups;
    AggregateDataPtr states_without_key = nullptr;

    /// Temporary data - kept between calls to reuse its memory.
    PaddedPODArray<AggregateDataPtr> row_states_buffer;
};

}
