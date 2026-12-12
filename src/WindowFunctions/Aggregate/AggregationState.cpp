#include <WindowFunctions/Aggregate/AggregationState.h>
#include <WindowFunctions/Common/WindowArguments.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <Columns/IColumn.h>

#include <Common/Arena.h>
#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr size_t arena_replace_bytes = 16 << 20;

/// The most units a single finalization is charged: at least 512 finalizations per cancellation check.
/// The check reads the clock, so with a cheap finalization (e.g. `sum` over an unbounded preceding frame)
/// a check every 64 rows was a measurable slowdown, while with a costly one (e.g. `quantileExact` over
/// tens of thousands of rows) 512 finalizations still take a fraction of a second.
constexpr Int64 max_finalization_units = CancellationBudget::units_per_check / 512;

[[noreturn]] NO_INLINE void throwNotCreated()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Aggregate state of window function is used after a failed creation");
}

ALWAYS_INLINE void throwIfNot(bool condition)
{
    if (unlikely(!condition))
        throwNotCreated();
}

}

AggregationState::AggregationState(AggregateFunctionPtr function_)
    : function(std::move(function_))
    , is_state(function->isState())
    , place(function->sizeOfData(), function->alignOfData())
    , check_cancellation(makeCancellationCheck(function->getName()))
    , budget(check_cancellation)
{
    if (function->allocatesMemoryInArena())
        arena = std::make_unique<Arena>();

    function->create(place.data());
    created = true;
}

AggregationState::~AggregationState()
{
    if (created)
        function->destroy(place.data());
}

void AggregationState::recreate()
{
    if (created)
    {
        function->destroy(place.data());
        created = false;
    }

    if (arena && arena->allocatedBytes() > arena_replace_bytes)
        arena = std::make_unique<Arena>();

    function->create(place.data());
    created = true;
}

ALWAYS_INLINE void AggregationState::add(const WindowArguments & arguments, Int64 begin, Int64 end)
{
    throwIfNot(created);
    while (begin < end)
    {
        const ArgumentsSegment segment = arguments.segment(begin, end);
        budget.chargeUnits(segment.row_end - segment.row_begin);
        function->addBatchSinglePlace(segment.row_begin, segment.row_end, place.data(), const_cast<const IColumn **>(segment.columns.data()), arena.get());
        begin += segment.row_end - segment.row_begin;
    }
}

void AggregationState::merge(ConstAggregateDataPtr rhs)
{
    throwIfNot(created);
    function->merge(place.data(), rhs, arena.get());
}

void AggregationState::insertResultInto(IColumn & result, Int64 frame_rows, Int64 added_rows)
{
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

    throwIfNot(created);
    if (is_state)
        function->insertMergeResultInto(place.data(), result, arena.get());
    else
        function->insertResultInto(place.data(), result, arena.get());
}

ConstAggregateDataPtr AggregationState::getData() const
{
    throwIfNot(created);
    return place.data();
}

}
