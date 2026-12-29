#include <WindowFunctions/Aggregate/AggregateWindowFunctionFirstLast.h>
#include <WindowFunctions/Common/WindowArguments.h>
#include <WindowFunctions/Common/WindowBounds.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/IDataType.h>
#include <Interpreters/WindowDescription.h>

#include <Columns/IColumn.h>

#include <base/types.h>

#include <memory>

namespace DB
{

namespace
{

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

}

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionFirstLast(const AggregateFunctionPtr & function, const WindowDescription & window)
{
    if (window.frame.begin_type == WindowFrame::BoundaryType::Unbounded)
        return nullptr;

    const DataTypes & argument_types = function->getArgumentTypes();
    if (argument_types.size() != 1 || !isNumber(argument_types.front()))
        return nullptr;

    const String name = function->getName();
    if (name == "any")
        return std::make_shared<AggregateWindowFunctionFirstLast>(false);
    if (name == "anyLast")
        return std::make_shared<AggregateWindowFunctionFirstLast>(true);

    return nullptr;
}

}
