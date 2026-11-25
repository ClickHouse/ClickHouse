#pragma once

#include <algorithm>

#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>


namespace DB
{

/// The histogram samples of the windows of a gauge (`delta`), by their records, which stay where they are in the state while its
/// grid is computed: the first and the last sample per grid bucket in a running sum, as for the float samples.
template <typename TimestampType>
class AggregateFunctionTimeseriesHistogramGaugeWindow
{
public:
    using GridScaleTimestampType = DateTime64;
    using GridBucket = AggregateFunctionTimeseriesHistogramSamples<TimestampType>;
    using Record = TimeSeriesHistogramRecord;

    /// The histogram samples of a grid bucket or of a window: the first and the last one, and how many there are.
    struct Summary
    {
        UInt64 count = 0;
        TimestampType first_timestamp{};
        TimestampType last_timestamp{};
        const Record * first_sample = nullptr;
        const Record * last_sample = nullptr;

        /// Appends the samples of `next`, which follow these ones in time.
        void merge(const Summary & next)
        {
            if (next.count == 0)
                return;
            if (count == 0)
            {
                *this = next;
                return;
            }
            last_timestamp = next.last_timestamp;
            last_sample = next.last_sample;
            count += next.count;
        }

        /// Removes the samples of `leaving`, the oldest ones; `new_first` is the oldest of the remaining ones, null if none remain.
        void unmerge(const Summary & leaving, const Summary * new_first)
        {
            count -= leaving.count;
            if (new_first)
            {
                first_timestamp = new_first->first_timestamp;
                first_sample = new_first->first_sample;
            }
        }
    };

    /// Adds the samples of `grid_bucket`, the next one in time, which ends at `bucket_end_timestamp`.
    void add(const GridBucket & grid_bucket, GridScaleTimestampType bucket_end_timestamp)
    {
        Summary summary;
        grid_bucket.forEachSample([&summary](const Record & sample)
        {
            if (summary.count == 0)
                summary.first_sample = &sample;
            summary.last_sample = &sample;
            ++summary.count;
        });
        if (summary.count == 0)
            return;

        summary.first_timestamp = static_cast<TimestampType>(summary.first_sample->timestamp);
        summary.last_timestamp = static_cast<TimestampType>(summary.last_sample->timestamp);
        sliding_sum.add(std::move(summary), bucket_end_timestamp);
    }

    void removeBefore(GridScaleTimestampType cut_off) { sliding_sum.removeBefore(cut_off); }

    [[nodiscard]] const Summary & window() const { return sliding_sum.getCurrentSum(); }

    /// The difference of the last and the first sample of `window`, as Prometheus computes `delta` of histograms; null where
    /// Prometheus drops the window: exponential and custom buckets mixed. The result is valid until the next call.
    TimeSeriesHistogramAccumulator * difference(const Summary & window)
    {
        const Int8 first_schema = window.first_sample->schema;
        const Int8 last_schema = window.last_sample->schema;
        if (TimeSeriesHistogramBuckets::isCustomBuckets(first_schema) != TimeSeriesHistogramBuckets::isCustomBuckets(last_schema))
            return nullptr;

        /// The samples between the first and the last one don't take part in a gauge's schema.
        result.assign(*window.last_sample);
        result.reduceResolution(std::min(first_schema, last_schema));
        result.subtract(*window.first_sample);

        result.setCounterResetHint(TimeSeriesHistogramCounterResetHint::Gauge);
        result.compact();
        return &result;
    }

    /// The count of the first sample; `extrapolationFactor` takes it for the zero point of a counter only.
    static Float64 firstValue(const Summary & window) { return window.first_sample->count; }

    static Float64 differenceValue(const TimeSeriesHistogramAccumulator & difference) { return difference.get().count; }
    static void scale(TimeSeriesHistogramAccumulator & difference, Float64 factor) { difference.multiply(factor); }

private:
    AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

    /// `Summary::merge` is order-dependent (not commutative), so it must take the invertible running-sum path, not the two-stacks path
    /// which combines values out of time order.
    static_assert(decltype(sliding_sum)::is_invertible);

    TimeSeriesHistogramAccumulator result;
};

}
