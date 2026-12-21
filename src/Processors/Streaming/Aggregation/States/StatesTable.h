#pragma once

#include <Processors/Chunk.h>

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
    explicit StatesTable(const StreamingAggregationParams & params_);
    ~StatesTable();

    void addRows(const Columns & columns, size_t rows);
    void addStates(const Columns & columns, size_t rows);
    Chunks convertToChunks();

    [[nodiscard]] size_t getNumKeys() const;

private:
    const StreamingAggregationParams & params;

    ArenaPtr arena;
    HashMapWithSavedHash<std::string_view, AggregateDataPtr> per_key_groups;
    AggregateDataPtr states_without_key = nullptr;

    /// Temporary data - kept between calls to reuse its memory.
    PaddedPODArray<AggregateDataPtr> row_states_buffer;
};

}
