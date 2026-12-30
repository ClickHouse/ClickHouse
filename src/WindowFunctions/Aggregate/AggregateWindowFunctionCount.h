#pragma once

#include <WindowFunctions/IAggregateWindowFunction.h>

namespace DB
{

/// Returns nullptr unless `function` is plain `count` (without a nullable argument or combinators).
AggregateWindowFunctionPtr tryCreateAggregateWindowFunctionCount(const AggregateFunctionPtr & function);

}
