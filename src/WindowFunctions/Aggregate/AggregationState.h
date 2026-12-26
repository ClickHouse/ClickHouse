#pragma once

#include <AggregateFunctions/IAggregateFunction.h>

#include <Interpreters/CancellationBudget.h>

#include <WindowFunctions/Common/WindowArguments.h>

#include <Columns/IColumn.h>

#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/Stopwatch.h>

#include <base/defines.h>
#include <base/types.h>

#include <functional>
#include <memory>

namespace DB
{

/// The state of one aggregate function over a window frame.
/// The methods that take `function_` must get the function this state was created with (`getFunction`).
class AggregationState
{
public:
    explicit AggregationState(AggregateFunctionPtr function_);
    ~AggregationState();

    [[nodiscard]] const IAggregateFunction & getFunction() const { return *function; }

    void recreate() { recreate(*function); }

    ALWAYS_INLINE void recreate(const IAggregateFunction & function_)
    {
        chassert(&function_ == function.get());
        if (created)
        {
            if (!has_trivial_destructor)
                function_.destroy(place.data());
            created = false;
        }

        if (arena && arena->allocatedBytes() > arena_replace_bytes)
            replaceArena();

        function_.create(place.data());
        created = true;
    }

    ALWAYS_INLINE void add(const IAggregateFunction & function_, const WindowArguments & arguments, Int64 begin, Int64 end)
    {
        chassert(&function_ == function.get());
        throwIfNotCreated();
        while (begin < end)
        {
            const ArgumentsSegment segment = arguments.segment(begin, end);
            budget.chargeUnits(segment.row_end - segment.row_begin);
            function_.addBatchSinglePlace(
                segment.row_begin, segment.row_end, place.data(), const_cast<const IColumn **>(segment.columns.data()), arena.get());
            begin += segment.row_end - segment.row_begin;
        }
    }

    ALWAYS_INLINE void merge(const IAggregateFunction & function_, ConstAggregateDataPtr rhs)
    {
        chassert(&function_ == function.get());
        throwIfNotCreated();
        function_.merge(place.data(), rhs, arena.get());
    }

    ALWAYS_INLINE void insertResultInto(const IAggregateFunction & function_, IColumn & result)
    {
        chassert(&function_ == function.get());
        throwIfNotCreated();
        if (is_state)
            function_.insertMergeResultInto(place.data(), result, arena.get());
        else
            function_.insertResultInto(place.data(), result, arena.get());
    }

    ALWAYS_INLINE void repeatLastResult(IColumn & result, Int64 rows)
    {
        if (rows <= 0)
            return;

        size_t units_per_copy = 1;
        if (is_result_size_known)
        {
            /// Unlike `byteSizeAt`, `byteSize` does not visit every element of an array.
            const size_t old_bytes = result.byteSize();
            result.insertRangeFrom(result, result.size() - 1, 1);
            units_per_copy += (result.byteSize() - old_bytes) / CancellationBudget::bytes_per_unit;
        }
        else
        {
            const Stopwatch watch;
            result.insertRangeFrom(result, result.size() - 1, 1);
            units_per_copy += watch.elapsedNanoseconds() / nanoseconds_per_unit;
        }
        budget.chargeUnits(units_per_copy);

        for (Int64 row = 1; row < rows; ++row)
        {
            budget.chargeUnits(units_per_copy);
            result.insertRangeFrom(result, result.size() - 1, 1);
        }
    }

    [[nodiscard]] ConstAggregateDataPtr getData() const
    {
        throwIfNotCreated();
        return place.data();
    }

private:
    static constexpr size_t arena_replace_bytes = 16 << 20;
    /// `CancellationBudget::units_per_check` units are then about 30 ms.
    static constexpr UInt64 nanoseconds_per_unit = 512;

    ALWAYS_INLINE void throwIfNotCreated() const
    {
        if (unlikely(!created))
            throwNotCreated();
    }

    [[noreturn]] static void throwNotCreated();
    void replaceArena();

    const AggregateFunctionPtr function;
    const bool is_state;
    const bool has_trivial_destructor;
    const bool is_result_size_known;

    AlignedBuffer place;
    std::unique_ptr<Arena> arena;
    bool created = false;

    std::function<void()> check_cancellation;
    CancellationBudget budget;
};

}
