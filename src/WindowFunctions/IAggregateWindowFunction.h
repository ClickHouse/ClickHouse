#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Columns/IColumn_fwd.h>
#include <base/types.h>

#include <memory>

namespace DB
{

struct WindowBounds;
struct WindowDescription;
struct WindowFunctionSettings;
class WindowArguments;

class IAggregateWindowFunction
{
public:
    virtual ~IAggregateWindowFunction() = default;

    virtual void resetPartition() = 0;
    virtual Int64 evaluate(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) = 0;

    /// Whether the state is rebuilt from the whole frame each time the frame start moves, so that the work
    /// of a batch can grow with the frame size times the number of rows (see `WindowTransform::computeReadyRows`).
    [[nodiscard]] virtual bool recalculatesFrames() const { return false; }
};

using AggregateWindowFunctionPtr = std::shared_ptr<IAggregateWindowFunction>;

AggregateWindowFunctionPtr createAggregateWindowFunction(AggregateFunctionPtr function, const WindowDescription & window, const WindowFunctionSettings & settings);

}
