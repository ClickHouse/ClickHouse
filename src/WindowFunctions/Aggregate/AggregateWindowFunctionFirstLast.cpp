#include <WindowFunctions/Aggregate/AggregateWindowFunctionFirstLast.h>
#include <WindowFunctions/Common/WindowArguments.h>
#include <WindowFunctions/Common/WindowBounds.h>

#include <AggregateFunctions/AggregateFunctionSkipNaN.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/IDataType.h>
#include <Interpreters/WindowDescription.h>

#include <Columns/IColumn.h>

#include <base/types.h>

#include <algorithm>
#include <memory>

namespace DB
{

namespace
{

/// For non-nullable numbers `any` and `anyLast` only need one endpoint of the frame,
/// so they can read it directly instead of maintaining an aggregation state.
/// `anyLast` only needs the last row of the frame, so the rows before it can be released.
/// `any` with an unbounded start would keep the first row of the partition (and its block) alive,
/// while the prefix evaluator can release it, so keep using the prefix evaluator there.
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
        const Int64 start = bounds.frame_start.back();
        if (last)
            return std::max(start, bounds.frame_end.back() - 1);
        return start;
    }

private:
    const bool last;
};

}

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionFirstLast(const AggregateFunctionPtr & function, const WindowDescription & window)
{
    const DataTypes & argument_types = function->getArgumentTypes();
    if (argument_types.size() != 1 || !isNumber(argument_types.front()))
        return nullptr;

    /// The evaluator reads the endpoint of the frame directly, so it would not skip the NaN values that the adapter skips.
    if (isAggregateFunctionSkippingNaN(*function))
        return nullptr;

    const String name = function->getName();
    if (name == "any" && window.frame.begin_type != WindowFrame::BoundaryType::Unbounded)
        return std::make_shared<AggregateWindowFunctionFirstLast>(false);
    if (name == "anyLast")
        return std::make_shared<AggregateWindowFunctionFirstLast>(true);

    return nullptr;
}

}
