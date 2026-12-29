#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <base/types.h>

#include <bit>
#include <cstddef>
#include <type_traits>

namespace DB
{

/// All cells of a table use the same member. An arena pointer survives insertions, but a reference
/// to an inline value is valid only until the next operation that can move cells.
union AggregateStateSlot
{
    AggregateStateSlot() = default;
    explicit AggregateStateSlot(AggregateDataPtr place_) : place(place_) {}

    /// A map used for keys alone still needs a non-null entry in each occupied cell.
    static AggregateStateSlot keyOnly() { return AggregateStateSlot{&key_only_marker}; }

    AggregateDataPtr & pointer() { return place; }
    [[nodiscard]] AggregateDataPtr pointer() const { return place; }

    void setCount(UInt64 value) { inline_value = value; }
    void addCount(UInt64 rows, bool inserted)
    {
        if (inserted)
            setCount(rows);
        else
            inline_value += rows;
    }

    UInt64 & count() { return inline_value; }
    [[nodiscard]] UInt64 count() const { return inline_value; }

    /// `LIMIT BY` stores a group index. Adding one reserves zero for an empty cell.
    static AggregateStateSlot fromGroupIndex(size_t index)
    {
        AggregateStateSlot slot{};
        slot.inline_value = index + 1;
        return slot;
    }

    [[nodiscard]] size_t groupIndex() const { return inline_value - 1; }

    /// Fixed maps and the `LowCardinality` cache use all-zero bytes for an empty slot.
    explicit operator bool() const { return std::bit_cast<UInt64>(*this) != 0; }

private:
    static char key_only_marker;

    AggregateDataPtr place;
    UInt64 inline_value;
};

static_assert(sizeof(AggregateStateSlot) == sizeof(AggregateDataPtr));
static_assert(alignof(AggregateStateSlot) == alignof(AggregateDataPtr));
static_assert(std::is_trivially_copyable_v<AggregateStateSlot>);

}
