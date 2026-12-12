#pragma once

#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>


namespace DB
{

/// The samples of the `histograms` argument of a `timeSeries*ToGrid` function, the rows of the argument one after another: sample
/// `i` has the timestamp `timestamps[i]` and the payload of row `i` of `payloads`. A histogram grid bucket gets runs of them.
template <typename TimestampType>
struct AggregateFunctionTimeseriesHistogramSource
{
    const TimeSeriesHistogramPayloadColumnsView & payloads;
    const TimestampType * const timestamps;
};

}
