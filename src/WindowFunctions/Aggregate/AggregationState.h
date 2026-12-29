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

#include <algorithm>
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

    /// `frame_rows` is the number of rows in the state: finalization can cost as much as all of them
    /// (e.g. `quantileExact` selects over them), so it is charged to the cancellation budget too, except for
    /// `added_rows`, the rows the caller has just added with `add`, which charged them already.
    ALWAYS_INLINE void insertResultInto(const IAggregateFunction & function_, IColumn & result, Int64 frame_rows, Int64 added_rows)
    {
        chassert(&function_ == function.get());

        /// Without this, a run of finalizations that add few rows each, such as the growing prefix of a moving frame
        /// or an unbounded preceding frame, would not reach a cancellation check for a very long time. The charge is
        /// capped, so that cheap finalizations of large frames (e.g. `sum`) do not check the time limit on every row.
        /// The rows added for this finalization are not charged twice: with a state rebuilt from the whole frame on
        /// each row (e.g. `count() OVER (ROWS BETWEEN 200 PRECEDING AND 200 FOLLOWING)`) that was a measurable slowdown.
        const Int64 units = added_rows == 0
            ? 1 + std::clamp<Int64>(frame_rows, 0, max_finalization_units)
            : std::min<Int64>(frame_rows, max_finalization_units) - added_rows;
        if (units > 0)
            budget.chargeUnits(static_cast<size_t>(units));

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

    /// The most units a single finalization is charged: at least 512 finalizations per cancellation check.
    /// The check reads the clock, so with a cheap finalization (e.g. `sum` over an unbounded preceding frame)
    /// a check every 64 rows was a measurable slowdown, while with a costly one (e.g. `quantileExact` over
    /// tens of thousands of rows) 512 finalizations still take a fraction of a second.
    static constexpr Int64 max_finalization_units = CancellationBudget::units_per_check / 512;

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
