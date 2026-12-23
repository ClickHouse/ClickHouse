#pragma once

#include <base/extended_types.h>
#include <cstddef>

namespace DB
{

/// Inclusive evaluation timestamps on the rollup grid, in the query's time scale.
struct TimeSeriesRollupRange
{
    Int64 start;
    Int64 end;
};

/// The requested grid can end in a recent interval that must always be evaluated.
struct TimeSeriesRollupGrid
{
    Int64 start;
    Int64 step;
    size_t points;
    Int64 stable_end;
    Int128 deadline; /// Upper bound on cached timestamps, including read-ahead.
};

}
