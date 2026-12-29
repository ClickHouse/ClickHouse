#pragma once

#include <AggregateFunctions/AggregateStateSlot.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/HashTable/FixedHashMap.h>

#include <functional>
#include <utility>

namespace DB
{

/// A batch borrows the cells of the `UInt8` table. The first lookup of a key creates a row of states.
/// All aggregates share that row. The table takes ownership only after every state is ready.
class AggregateStateLookupTable8
{
    using Table = FixedImplicitZeroHashMapWithCalculatedSize<UInt8, AggregateStateSlot>;

public:
    AggregateStateLookupTable8(Table & table, std::function<AggregateDataPtr()> create_)
        : cells(table.data()), create(std::move(create_))
    {
    }

    [[nodiscard]] ALWAYS_INLINE AggregateDataPtr getOrCreate(UInt8 key) const
    {
        auto & slot = cells[key].getMapped();
        if (!slot) [[unlikely]]
            slot = AggregateStateSlot{create()};
        return slot.pointer();
    }

private:
    Table::cell_type * cells;
    std::function<AggregateDataPtr()> create;
};


/// Implements `addBatchLookupTable8` with temporary tables of states for an 8-bit key.
///
/// Each range of rows in the block gets its own table of 256 states. The loop takes one row from
/// each range in turn, so updates to one key can proceed independently and need no pointer lookup.
/// The tables are then merged into the states of the keys in the order of the ranges.
///
/// For functions like `sum`, `count` and `avg`, this is 1.5 times faster than `addBatchWithNonNullPlaces`
/// with random keys and 3 times faster when a key repeats in many consecutive rows. Functions with
/// large states or a nontrivial `add` see no gain. They get the states from the caller to avoid generating
/// the loop for every instantiation (see `IAggregateFunction::hasAddBatchLookupTable8`).
///
/// `Base` is `IAggregateFunctionDataHelper<Data, Derived>` or one of its descendants.
template <typename Data, typename Derived, typename Base = IAggregateFunctionDataHelper<Data, Derived>>
class IAggregateFunctionDataHelperWithLookupTable8 : public Base
{
public:
    using Base::Base;

    /// There are a thousand temporary states, and they are created and merged without an arena,
    /// so the states have to be small and to have the same size for all instances of the function.
    [[nodiscard]] bool hasAddBatchLookupTable8() const final
    {
        const Derived & func = *static_cast<const Derived *>(this);
        return sizeof(Data) <= max_size_of_state && !func.allocatesMemoryInArena() && func.sizeOfData() == sizeof(Data);
    }

    void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        const AggregateStateLookupTable8 & table,
        size_t place_offset,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const final
    {
        /// The size of the state is known at compile time, so the loops are not generated for large states.
        if constexpr (sizeof(Data) <= max_size_of_state)
        {
            if (hasAddBatchLookupTable8())
            {
                addBatchLookupTable8Impl(row_begin, row_end, table, place_offset, key, columns);
                return;
            }
        }

        /// It throws an exception.
        IAggregateFunction::addBatchLookupTable8(row_begin, row_end, table, place_offset, key, columns, arena);
    }

private:
    static constexpr size_t max_size_of_state = 16;

    /// A state like `SingleValueDataFixed` knows if a row was added to it, so it needs no separate flag.
    static constexpr bool state_has_flag = requires(const Data & data) { data.has(); };

    static bool hasRows(const Data & place, bool flag)
    {
        if constexpr (state_has_flag)
            return place.has();
        else
            return flag;
    }

    void addBatchLookupTable8Impl(
        size_t row_begin,
        size_t row_end,
        const AggregateStateLookupTable8 & table,
        size_t place_offset,
        const UInt8 * key,
        const IColumn ** columns) const
    {
        const Derived & func = *static_cast<const Derived *>(this);

        static constexpr size_t UNROLL_COUNT = 4;

        std::unique_ptr<Data[]> places{new Data[256 * UNROLL_COUNT]};

        /// Keeping the flags separate makes initialization cheaper.
        bool has_data[256 * UNROLL_COUNT]{};

        /// Table `j` gets range `j`, so merging the tables in order preserves row order.
        size_t range_size = (row_end - row_begin) / UNROLL_COUNT;
        for (size_t offset = 0; offset < range_size; ++offset)
        {
            for (size_t j = 0; j < UNROLL_COUNT; ++j)
            {
                size_t row = row_begin + j * range_size + offset;
                size_t idx = j * 256 + key[row];
                if constexpr (!state_has_flag)
                {
                    if (unlikely(!has_data[idx]))
                        has_data[idx] = true;
                }
                func.add(reinterpret_cast<char *>(&places[idx]), columns, row, nullptr);
            }
        }

        /// Each temporary table contributes only the keys it saw.
        for (size_t k = 0; k < 256; ++k)
        {
            for (size_t j = 0; j < UNROLL_COUNT; ++j)
            {
                size_t idx = j * 256 + k;
                if (hasRows(places[idx], has_data[idx]))
                {
                    AggregateDataPtr place = table.getOrCreate(static_cast<UInt8>(k));
                    func.merge(place + place_offset, reinterpret_cast<const char *>(&places[idx]), nullptr);
                }
            }
        }

        /// The remaining rows go directly to their groups after all the ranges.
        for (size_t i = row_begin + range_size * UNROLL_COUNT; i < row_end; ++i)
            func.add(table.getOrCreate(key[i]) + place_offset, columns, i, nullptr);
    }
};

}
