#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <base/types.h>

namespace DB
{

struct AggregateFunctionCountData
{
    UInt64 count = 0;
};

/// The caller supplies the state of a plain `count` in an arena or an aggregate column.
inline UInt64 & getCountState(AggregateDataPtr __restrict place) /// NOLINT(readability-non-const-parameter)
{
    return reinterpret_cast<AggregateFunctionCountData *>(place)->count;
}

}
