#pragma once

#include <cstddef>
#include <optional>
#include <type_traits>

#include <base/defines.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/NaNUtils.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>


namespace DB
{

/// Traits of timeSeriesMinToGrid (PromQL min_over_time) and timeSeriesTimestampOfMinToGrid (PromQL ts_of_min_over_time).
///
/// The state keeps the raw samples because the duplicate-timestamp rule keeps the greatest value at a timestamp,
/// which may raise the minimum, and a preaggregated minimum could not undo a smaller value it has already taken.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
struct AggregateFunctionTimeseriesMinTraits
{
    /// Return the timestamp of the minimum (ts_of_min_over_time) instead of the minimum itself.
    static constexpr bool return_timestamp = return_timestamp_;
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// The timestamp is returned as is, with the type of the timestamps in the input columns.
    using ResultType = std::conditional_t<return_timestamp, TimestampType, ValueType>;

    static String getName()
    {
        return return_timestamp ? "timeSeriesTimestampOfMinToGrid" : "timeSeriesMinToGrid";
    }

    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;

    /// The state keeps raw samples; the aggregator's `add` gets the samples of a bucket and finds their minimum.
    using Bucket = typename Samples::Bucket;
    using Sample = typename Samples::Sample;

    /// The minimum of a bucket and the timestamp of the sample holding it.
    struct BucketMinimum
    {
        TimestampType timestamp{};
        ValueType value{};
        bool has_value = false;

        [[nodiscard]] bool empty() const { return !has_value; }

        void add(TimestampType sample_timestamp, ValueType sample_value)
        {
            if (isGreater(sample_timestamp, sample_value))
            {
                timestamp = sample_timestamp;
                value = sample_value;
                has_value = true;
            }
        }

        /// Whether the kept sample is greater than the given one, so the given one replaces it.
        /// The samples are ordered like in Prometheus.
        [[nodiscard]] ALWAYS_INLINE bool isGreater(TimestampType sample_timestamp, ValueType sample_value) const
        {
            /// An empty minimum is also considered greater than any sample.
            if (!has_value)
                return true;

            /// A NaN is greater than any number.
            const bool value_is_nan = isNaN(value);
            if (value_is_nan != isNaN(sample_value))
                return value_is_nan;

            if (!value_is_nan && value != sample_value)
                return value > sample_value;

            /// Of equal values or two NaNs the sample with the smaller timestamp is also considered greater.
            /// The timestamps differ, because the samples of a state are deduplicated in `AggregateFunctionTimeseriesSamples` before they get here.
            return timestamp < sample_timestamp;
        }
    };

    /// Sliding aggregator: finds the minimum of each bucket's samples and keeps a queue of the buckets
    /// which can still hold the minimum of a window.
    struct Aggregator
    {
        /// The queue is ordered both by time and by value: from the front to the back the timestamps go up and the values go up.
        /// So the buckets which left the window are removed from the front, and the front holds the minimum of the window.
        DequeWithMemoryTracking<BucketMinimum> candidates;

        Int64 column_to_grid_multiplier;

        explicit Aggregator(Int64 column_to_grid_multiplier_)
            : column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            BucketMinimum bucket_minimum;
            bucket.forEachChunk([&bucket_minimum](std::span<const Sample> samples)
            {
                for (const auto & [timestamp, value] : samples)
                    bucket_minimum.add(timestamp, value);
            });
            if (bucket_minimum.empty())
                return;

            /// Buckets are added in time order, and a new bucket removes from the back the buckets which are greater than it:
            /// they leave the window before it does, so they cannot hold the minimum again.
            while (!candidates.empty() && candidates.back().isGreater(bucket_minimum.timestamp, bucket_minimum.value))
                candidates.pop_back();
            candidates.push_back(bucket_minimum);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            /// A bucket is fully in or out of the window, so the timestamp of its minimum decides.
            while (!candidates.empty() && static_cast<Int64>(candidates.front().timestamp) * column_to_grid_multiplier <= cut_off)
                candidates.pop_front();
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            if (candidates.empty())
                return std::nullopt;
            const BucketMinimum & minimum = candidates.front();
            if constexpr (return_timestamp)
                return minimum.timestamp;
            else
                return minimum.value;
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 3;
};


/// Aggregate function to calculate PromQL-like min_over_time (or ts_of_min_over_time) on a grid.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
class AggregateFunctionTimeseriesMin final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesMin<TimestampType_, ValueType_, return_timestamp_>,
        AggregateFunctionTimeseriesMinTraits<TimestampType_, ValueType_, return_timestamp_>>
{
public:
    using Traits = AggregateFunctionTimeseriesMinTraits<TimestampType_, ValueType_, return_timestamp_>;

    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesMin, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{Base::column_to_grid_multiplier};
    }
};

/// Each SQL function as a template, so registration names the function directly.
template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesMinToGrid = AggregateFunctionTimeseriesMin<TimestampType, ValueType, /* return_timestamp = */ false>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesTimestampOfMinToGrid = AggregateFunctionTimeseriesMin<TimestampType, ValueType, /* return_timestamp = */ true>;

}
