#pragma once

#include <Processors/Streaming/Aggregation/States/StatesLayout.h>

#include <Interpreters/AggregateDescription.h>

#include <Core/Block.h>
#include <Core/Names.h>

#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

struct Settings;

struct StreamingAggregationParams
{
    /// The rows before the aggregation, the keys with the states of the aggregates, and the keys with the values of the aggregates.
    const Block input_header;
    const Block states_header;
    const Block finalized_header;
    const UInt64 max_rows_to_group_by = 0;
    const UInt64 max_block_size = 0;

    /// GROUP BY keys: their names and their positions in input_header and in states_header.
    const Names keys;
    const VectorWithMemoryTracking<size_t> key_positions;
    const VectorWithMemoryTracking<size_t> states_key_positions;

    /// Aggregate functions, the positions of their arguments in input_header and the layout of their states.
    const AggregateDescriptions aggregates;
    const VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> argument_positions;
    const StatesLayout states_layout;

public:
    static StreamingAggregationParams create(Block input_header, Names keys, AggregateDescriptions aggregates, const Settings & settings);
};

}
