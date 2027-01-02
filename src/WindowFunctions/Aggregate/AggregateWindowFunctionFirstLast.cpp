#include <WindowFunctions/Aggregate/AggregateWindowFunctionFirstLast.h>
#include <WindowFunctions/Aggregate/AggregationState.h>
#include <WindowFunctions/Common/WindowArguments.h>
#include <WindowFunctions/Common/WindowBounds.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/WindowDescription.h>

#include <Columns/IColumn.h>

#include <base/types.h>

#include <algorithm>
#include <memory>
#include <utility>

namespace DB
{

namespace
{

/// If there is no NULL to skip, `any` and `anyLast` only need one endpoint of the frame,
/// so they can read it directly instead of maintaining an aggregation state.
/// `anyLast` only needs the last row of the frame, so the rows before it can be released.
/// `any` with an unbounded start would keep the first row of the partition (and its block) alive,
/// while the prefix evaluator can release it, so keep using the prefix evaluator there.
class AggregateWindowFunctionFirstLast final : public IAggregateWindowFunction
{
public:
    AggregateWindowFunctionFirstLast(AggregateFunctionPtr function, bool last_)
        : is_number(isNumber(function->getResultType()))
        , last(last_)
        , empty_state(std::move(function))
    {
    }

    void resetPartition() override {}

    Int64 evaluate(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) override
    {
        if (is_number)
            copyNumbers(bounds, arguments, result);
        else
            copyValues(bounds, arguments, result);

        const Int64 start = bounds.frame_start.back();
        if (last)
            return std::max(start, bounds.frame_end.back() - 1);
        return start;
    }

private:
    static constexpr Int64 EMPTY_FRAME = -1;

    Int64 sourceRow(const WindowBounds & bounds, Int64 i) const
    {
        const Int64 start = bounds.frame_start[i];
        const Int64 end = bounds.frame_end[i];
        if (start == end)
            return EMPTY_FRAME;
        return last ? end - 1 : start;
    }

    void copyNumbers(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const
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
    }

    /// A value can be large and shared by many rows, so its repetitions are charged to the cancellation budget.
    void copyValues(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result)
    {
        for (Int64 from = 0; from < bounds.rows;)
        {
            const Int64 row = sourceRow(bounds, from);
            Int64 to = from + 1;
            while (to < bounds.rows && sourceRow(bounds, to) == row)
                ++to;

            if (row == EMPTY_FRAME)
                empty_state.insertResultInto(empty_state.getFunction(), result, /*frame_rows=*/ 0, /*added_rows=*/ 0);
            else
                arguments.at(0, row).appendTo(result);

            empty_state.repeatLastResult(result, to - from - 1);
            from = to;
        }
    }

    const bool is_number;
    const bool last;
    AggregationState empty_state;
};

/// Whether the value at the endpoint of the frame is the result.
/// A copy of an aggregate state can merge it, and a copy of a `Variant` keeps the alternative that an aggregation state loses.
bool isFrameEndpointResult(const DataTypePtr & type)
{
    return !canContainNull(*type) && !hasAggregateFunctionType(type) && !hasVariantType(type) && !type->hasDynamicStructure();
}

}

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionFirstLast(const AggregateFunctionPtr & function, const WindowDescription & window)
{
    const DataTypes & argument_types = function->getArgumentTypes();
    if (argument_types.size() != 1 || !isFrameEndpointResult(argument_types.front()))
        return nullptr;

    const String name = function->getName();
    if (name == "any" && window.frame.begin_type != WindowFrame::BoundaryType::Unbounded)
        return std::make_shared<AggregateWindowFunctionFirstLast>(function, false);
    if (name == "anyLast")
        return std::make_shared<AggregateWindowFunctionFirstLast>(function, true);

    return nullptr;
}

}
