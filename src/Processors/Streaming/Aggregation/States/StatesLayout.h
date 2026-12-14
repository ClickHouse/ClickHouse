#pragma once

#include <Interpreters/AggregateDescription.h>

#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// The memory of the states of one key: the state of every aggregate function, one after another.
///
///     states           |-- count() --|- max(flag) -|pad|------ uniq(user) ------|
///     state_offsets    ^ [0]         ^ [1]             ^ [2]
///     size             |<------------------------------------------------------>|
struct StatesLayout
{
    const size_t size;
    const size_t alignment;
    const VectorWithMemoryTracking<size_t> state_offsets;

public:
    static StatesLayout create(const AggregateDescriptions & aggregates);
};

}
