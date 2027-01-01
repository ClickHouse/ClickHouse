#include <WindowFunctions/Aggregate/AggregateWindowFunctionIntegerSum.h>
#include <WindowFunctions/Common/WindowArguments.h>
#include <WindowFunctions/Common/WindowBounds.h>

#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <Columns/ColumnVector.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/WindowDescription.h>
#include <Common/assert_cast.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <functional>
#include <type_traits>

namespace DB
{

namespace
{

/// Cache the input block for one boundary for the duration of this batch.
template <typename T>
struct SumCursor
{
    using Sum = NearestFieldType<T>;

    const WindowArguments & arguments;
    CancellationBudget & budget;
    const Int64 batch_end = 0;

    Int64 block_start = 0;
    Int64 block_end = 0;
    const T * values = nullptr;

    Sum sumRange(Int64 begin, Int64 end)
    {
        Sum sum = 0;
        while (begin < end)
        {
            if (begin >= block_end)
            {
                const auto segment = arguments.segment(begin, batch_end);
                block_start = begin;
                block_end = begin + static_cast<Int64>(segment.row_end - segment.row_begin);
                values = assert_cast<const ColumnVector<T> &>(*segment.columns[0]).getData().data() + segment.row_begin;
                /// A single frame can bring in many blocks even in a batch of one row.
                budget.chargeUnits(block_end - block_start);
            }

            chassert(block_start <= begin && begin < block_end);
            const Int64 to = std::min(end, block_end);
            for (; begin < to; ++begin)
                sum = common::addIgnoreOverflow(sum, values[begin - block_start]);
        }
        return sum;
    }
};

/// Subtracting two integer prefix sums gives the same modular sum as adding the frame from scratch.
/// Both frame boundaries only move forward, so keep just their difference and read
/// each row at most twice, once as it enters the frame and once as it leaves.
template <typename T, bool average>
class AggregateWindowFunctionIntegerSum final : public IAggregateWindowFunction
{
    using Sum = NearestFieldType<T>;
    using Result = std::conditional_t<average, Float64, Sum>;

public:
    explicit AggregateWindowFunctionIntegerSum(bool unbounded_start_)
        : unbounded_start(unbounded_start_)
        , check_cancellation(makeCancellationCheck(average ? "avg" : "sum"))
        , budget(check_cancellation)
    {
    }

    void resetPartition() override
    {
        covered_start = 0;
        covered_end = 0;
        sum = 0;
    }

    Int64 evaluate(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) override
    {
        auto & data = assert_cast<ColumnVector<Result> &>(result).getData();
        SumCursor<T> left{arguments, budget, bounds.frame_start.back()};
        SumCursor<T> right{arguments, budget, bounds.frame_end.back()};
        for (Int64 i = 0; i < bounds.rows; ++i)
        {
            const Int64 start = bounds.frame_start[i];
            const Int64 end = bounds.frame_end[i];
            if (start >= covered_end)
            {
                /// Disjoint frames. Skip the gap without reading any arguments.
                sum = 0;
                covered_end = start;
            }
            else
                sum = common::subIgnoreOverflow(sum, left.sumRange(covered_start, start));

            sum = common::addIgnoreOverflow(sum, right.sumRange(covered_end, end));
            covered_start = start;
            covered_end = end;

            if constexpr (average)
                data.push_back(AvgFraction<Sum, UInt64>{sum, static_cast<UInt64>(end - start)}.divide());
            else
                data.push_back(sum);
        }
        return unbounded_start ? covered_end : covered_start;
    }

private:
    const bool unbounded_start;
    std::function<void()> check_cancellation;
    CancellationBudget budget;
    Int64 covered_start = 0;
    Int64 covered_end = 0;
    Sum sum = 0;
};

}

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionIntegerSum(const AggregateFunctionPtr & function, const WindowDescription & window)
{
    const auto & types = function->getArgumentTypes();
    if (types.size() != 1 || !isNativeInteger(types.front()))
        return nullptr;

    const auto name = function->getName();
    if (name != "sum" && name != "avg")
        return nullptr;

    const bool unbounded_start = window.frame.begin_type == WindowFrame::BoundaryType::Unbounded;
    auto create = [&]<typename T>() -> AggregateWindowFunctionPtr
    {
        if (name == "avg")
            return std::make_shared<AggregateWindowFunctionIntegerSum<T, true>>(unbounded_start);
        return std::make_shared<AggregateWindowFunctionIntegerSum<T, false>>(unbounded_start);
    };

    switch (types.front()->getTypeId())
    {
        case TypeIndex::UInt8: return create.operator()<UInt8>();
        case TypeIndex::UInt16: return create.operator()<UInt16>();
        case TypeIndex::UInt32: return create.operator()<UInt32>();
        case TypeIndex::UInt64: return create.operator()<UInt64>();
        case TypeIndex::Int8: return create.operator()<Int8>();
        case TypeIndex::Int16: return create.operator()<Int16>();
        case TypeIndex::Int32: return create.operator()<Int32>();
        case TypeIndex::Int64: return create.operator()<Int64>();
        default: return nullptr;
    }
}

}
