#include <WindowFunctions/IAggregateWindowFunction.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionCount.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionCrossTab.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionFirstLast.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionIntegerSum.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionPrefix.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionRecalculate.h>
#include <WindowFunctions/Aggregate/AggregateWindowFunctionSliding.h>
#include <WindowFunctions/Common/WindowFunctionSettings.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

AggregateWindowFunctionPtr createAggregateWindowFunction(AggregateFunctionPtr function, const WindowFrame & frame, const WindowFunctionSettings & settings)
{
    if (auto count = tryCreateAggregateWindowFunctionCount(function))
        return count;
    else if (auto cross_tab = tryCreateAggregateWindowFunctionCrossTab(function, frame))
        return cross_tab;
    else if (auto first_last = tryCreateAggregateWindowFunctionFirstLast(function, frame))
        return first_last;
    else if (auto sum = tryCreateAggregateWindowFunctionIntegerSum(function, frame))
        return sum;
    else if (auto prefix = tryCreateAggregateWindowFunctionPrefix(function, frame))
        return prefix;
    else if (auto sliding = tryCreateAggregateWindowFunctionSliding(function, frame, settings.sliding_aggregation_min_frame_rows))
        return sliding;
    else if (auto recalculate = tryCreateAggregateWindowFunctionRecalculate(function, frame))
        return recalculate;
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No aggregate window function for aggregate function {}", function->getName());
}

}
