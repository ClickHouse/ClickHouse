#include <WindowFunctions/Aggregate/AggregateWindowFunctionSliding.h>
#include <WindowFunctions/Aggregate/AggregationState.h>
#include <WindowFunctions/Common/WindowArguments.h>
#include <WindowFunctions/Common/WindowBounds.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/IDataType.h>
#include <Interpreters/WindowDescription.h>

#include <Columns/IColumn.h>

#include <Common/Arena.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/types.h>

#include <algorithm>
#include <limits>
#include <memory>

namespace DB
{

namespace
{

constexpr size_t MAX_STATE_BYTES = 256;
constexpr size_t ROWS_IN_CHUNK = 8;

/// For non-nullable numbers `any` and `anyLast` only need one endpoint of the frame.
/// With an unbounded start the prefix evaluator can release the first block, so keep using it there.
class AggregateWindowFunctionFirstLast final : public IAggregateWindowFunction
{
public:
    explicit AggregateWindowFunctionFirstLast(bool last_) : last(last_) {}

    void resetPartition() override {}

    Int64 evaluate(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) override
    {
        for (Int64 i = 0; i < bounds.rows; ++i)
        {
            const Int64 start = bounds.frame_start[i];
            const Int64 end = bounds.frame_end[i];
            if (start == end)
                result.insertDefault();
            else
                arguments.at(0, last ? end - 1 : start).appendTo(result);
        }
        return bounds.frame_start.back();
    }

private:
    const bool last;
};

class AggregationStack
{
public:
    explicit AggregationStack(AggregateFunctionPtr function_)
        : function(std::move(function_))
    {
    }

    [[nodiscard]] ConstAggregateDataPtr getTotalState() const
    {
        return states.back();
    }

    ALWAYS_INLINE void pushChunk(const IAggregateFunction & function_, const WindowArguments & arguments, Int64 rows_begin, Int64 rows_end)
    {
        chassert(&function_ == function.get());
        if (!arena)
            arena = std::make_unique<Arena>();

        AggregateDataPtr new_state = arena->alignedAlloc(std::max<size_t>(function_.sizeOfData(), 1), function_.alignOfData());
        function_.create(new_state);
        while (rows_begin < rows_end)
        {
            const ArgumentsSegment segment = arguments.segment(rows_begin, rows_end);
            function_.addBatchSinglePlace(segment.row_begin, segment.row_end, new_state, const_cast<const IColumn **>(segment.columns.data()), nullptr);
            rows_begin += segment.row_end - segment.row_begin;
        }

        if (!states.empty())
            function_.merge(new_state, states.back(), nullptr);

        states.push_back(new_state);
    }

    void popChunk()
    {
        states.pop_back();
    }

    void clear()
    {
        arena.reset();
        states.clear();
    }

private:
    const AggregateFunctionPtr function;
    std::unique_ptr<Arena> arena;
    VectorWithMemoryTracking<AggregateDataPtr> states;
};

/// The aggregate over a window of rows that only moves forward. A move has the same amortized cost for any window size.
/// It is the two-stack sliding window aggregation: https://orlp.net/blog/two-stack-sliding-window-aggregation/
///
/// It holds the rows [`begin`, `end`), cut in two at `midpoint`:
///
///     begin                   midpoint               end
///       <-----------------------> <-------------------->
///       | chunk | chunk | chunk  |      right part     |
///       \_____ left_stack ______/ \____ right_state ___/
///
class SlidingAggregation
{
public:
    SlidingAggregation(AggregateFunctionPtr function, Int64 rows_in_chunk_)
        : rows_in_chunk(rows_in_chunk_)
        , left_stack(function)
        , right_state(function)
    {
    }

    [[nodiscard]] Int64 getCoveredBegin() const
    {
        return begin;
    }

    [[nodiscard]] Int64 getCoveredEnd() const
    {
        return end;
    }

    void reset()
    {
        left_stack.clear();
        right_state.recreate();
        begin = 0;
        midpoint = 0;
        end = 0;
    }

    ALWAYS_INLINE void pushRowsUntil(const IAggregateFunction & function, const WindowArguments & arguments, Int64 row)
    {
        right_state.add(function, arguments, end, row);
        end = row;
    }

    ALWAYS_INLINE void popRowsUntil(const IAggregateFunction & function, const WindowArguments & arguments, Int64 row)
    {
        end = std::max(end, row);
        if (midpoint < row)
        {
            left_stack.clear();
            begin = end;
            while (begin - rows_in_chunk >= row)
            {
                left_stack.pushChunk(function, arguments, begin - rows_in_chunk, begin);
                begin -= rows_in_chunk;
            }

            right_state.recreate(function);
            midpoint = end;
        }

        while (begin < row)
        {
            left_stack.popChunk();
            begin += rows_in_chunk;
        }
    }

    ALWAYS_INLINE void mergeTotalStateInto(const IAggregateFunction & function, AggregationState & state) const
    {
        if (begin < midpoint)
            state.merge(function, left_stack.getTotalState());

        state.merge(function, right_state.getData());
    }

private:
    const Int64 rows_in_chunk;
    AggregationStack left_stack;
    AggregationState right_state;
    Int64 begin = 0;
    Int64 midpoint = 0;
    Int64 end = 0;
};

class AggregateWindowFunctionSliding final : public IAggregateWindowFunction
{
public:
    AggregateWindowFunctionSliding(AggregateFunctionPtr function, Int64 min_frame_rows_)
        : min_frame_rows(min_frame_rows_)
        , state(function)
        , aggregation(function, ROWS_IN_CHUNK)
    {
    }

    void resetPartition() override
    {
        state.recreate();
        aggregation.reset();
        covered_start = 0;
        covered_end = 0;
    }

    Int64 evaluate(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) override
    {
        const IAggregateFunction & function = state.getFunction();
        for (Int64 from = 0; from < bounds.rows;)
        {
            const Int64 to = findNextFrameChange(bounds, from, /*account_start=*/ true, /*account_end=*/ true);
            const Int64 frame_start = bounds.frame_start[from];
            const Int64 frame_end = bounds.frame_end[from];
            Int64 added_rows = 0;
            if (frame_start != covered_start)
            {
                state.recreate(function);
                covered_start = frame_start;
                covered_end = frame_start;
                if (frame_end - frame_start >= min_frame_rows)
                {
                    aggregation.popRowsUntil(function, arguments, frame_start);
                    aggregation.pushRowsUntil(function, arguments, frame_end);
                    state.add(function, arguments, frame_start, aggregation.getCoveredBegin());
                    added_rows = aggregation.getCoveredBegin() - frame_start;
                    aggregation.mergeTotalStateInto(function, state);
                    covered_end = aggregation.getCoveredEnd();
                }
            }

            if (covered_end < frame_end)
            {
                state.add(function, arguments, covered_end, frame_end);
                added_rows += frame_end - covered_end;
                covered_end = frame_end;
            }

            state.insertResultInto(function, result, frame_end - frame_start, added_rows);
            state.repeatLastResult(result, to - from - 1);
            from = to;
        }

        return covered_start;
    }

private:
    const Int64 min_frame_rows;
    AggregationState state;
    SlidingAggregation aggregation;
    Int64 covered_start = 0;
    Int64 covered_end = 0;
};

}

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionSliding(const AggregateFunctionPtr & function, const WindowDescription & window, UInt64 min_frame_rows)
{
    if (min_frame_rows == 0)
        return nullptr;

    if (window.frame.begin_type == WindowFrame::BoundaryType::Unbounded)
        return nullptr;

    if (function->getArgumentTypes().empty())
        return nullptr;

    if (!function->hasTrivialDestructor() || function->allocatesMemoryInArena())
        return nullptr;

    if (function->sizeOfData() > MAX_STATE_BYTES)
        return nullptr;

    if (function->getArgumentTypes().size() == 1 && isNumber(function->getArgumentTypes().front()))
    {
        const auto name = function->getName();
        if (name == "any" || name == "anyLast")
            return std::make_shared<AggregateWindowFunctionFirstLast>(name == "anyLast");
    }

    return std::make_shared<AggregateWindowFunctionSliding>(function, static_cast<Int64>(std::min<UInt64>(min_frame_rows, std::numeric_limits<Int64>::max())));
}

}
