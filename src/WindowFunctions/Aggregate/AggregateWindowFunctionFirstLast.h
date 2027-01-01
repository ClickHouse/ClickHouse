#pragma once

#include <WindowFunctions/IAggregateWindowFunction.h>

namespace DB
{

AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionFirstLast(const AggregateFunctionPtr & function, const WindowDescription & window);

}
