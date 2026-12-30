#pragma once

#include <WindowFunctions/IAggregateWindowFunction.h>

namespace DB
{

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionIntegerSum(const AggregateFunctionPtr & function, const WindowDescription & window);

}
