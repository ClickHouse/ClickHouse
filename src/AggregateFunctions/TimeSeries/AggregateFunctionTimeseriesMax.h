#pragma once

#include <cstddef>
#include <optional>
#include <type_traits>

#include <base/defines.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// Traits of timeSeriesMaxToGrid (PromQL max_over_time) and timeSeriesTimestampOfMaxToGrid (PromQL ts_of_max_over_time).
///
/// The bucket is a preaggregated maximum instead of the raw samples: the duplicate-timestamp rule keeps the greatest
/// value at a timestamp, which is what the maximum keeps anyway (unlike the minimum, see `AggregateFunctionTimeseriesMin.h`).
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
struct AggregateFunctionTimeseriesMaxTraits
{
    /// Return the timestamp of the maximum (ts_of_max_over_time) instead of the maximum itself.
    static constexpr bool return_timestamp = return_timestamp_;
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// The timestamp is returned as is, with the type of the timestamps in the input columns.
    using ResultType = std::conditional_t<return_timestamp, TimestampType, ValueType>;

    static String getName()
    {
        return return_timestamp ? "timeSeriesTimestampOfMaxToGrid" : "timeSeriesMaxToGrid";
    }

    /// The maximum of a bucket and the timestamp of the sample holding it.
    /// The order of the samples is total, so `merge` is commutative and associative.
    struct Bucket
    {
        TimestampType timestamp{};
        ValueType value{};
        bool has_value = false;

        [[nodiscard]] bool empty() const { return !has_value; }

        void add(TimestampType sample_timestamp, ValueType sample_value)
        {
            if (isLess(sample_timestamp, sample_value))
            {
                timestamp = sample_timestamp;
                value = sample_value;
                has_value = true;
            }
        }

        /// Bulk `add`, for the batch bucketing kernel of `AggregateFunctionTimeseriesBase`.
        ALWAYS_INLINE void addMany(const TimestampType * __restrict timestamps, const ValueType * __restrict values, size_t count)
        {
            for (size_t i = 0; i < count; ++i)
                add(timestamps[i], values[i]);
        }

        void merge(const Bucket & other)
        {
            if (other.has_value)
                add(other.timestamp, other.value);
        }

        void serialize(WriteBuffer & buf) const
        {
            writeBinary(has_value, buf);
            writeBinaryLittleEndian(timestamp, buf);
            writeBinaryLittleEndian(value, buf);
        }

        void deserialize(ReadBuffer & buf)
        {
            readBinary(has_value, buf);
            readBinaryLittleEndian(timestamp, buf);
            readBinaryLittleEndian(value, buf);
        }

        template <typename RangeType>
        void checkTimestampsInRange(const RangeType & range) const
        {
            if (has_value && !range.contains(timestamp))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Cannot deserialize data: timestamp {} is outside its bucket's range",
                    static_cast<Int64>(timestamp));
        }

        /// Whether the kept sample is less than the given one, so the given one replaces it.
        /// Samples at different timestamps are ordered like in Prometheus.
        [[nodiscard]] ALWAYS_INLINE bool isLess(TimestampType sample_timestamp, ValueType sample_value) const
        {
            /// An empty bucket is also considered less than any sample.
            if (!has_value)
                return true;

            /// A NaN is less than any number.
            const bool value_is_nan = isNaN(value);
            if (value_is_nan != isNaN(sample_value))
                return value_is_nan;

            if (!value_is_nan && value != sample_value)
                return value < sample_value;

            /// Of equal values or two NaNs the sample with the smaller timestamp is also considered less.
            if (timestamp != sample_timestamp)
                return timestamp < sample_timestamp;

            /// The same timestamp and equal values: only `0` and `-0`, or two NaNs with different bits, still differ.
            return TimeSeriesDuplicateTimestampRule::compareFloats(value, sample_value) < 0;
        }
    };

    /// Sliding aggregator: keeps a queue of the buckets which can still hold the maximum of a window.
    struct Aggregator
    {
        /// The queue is ordered both by time and by value: from the front to the back the timestamps go up and the values go down.
        /// So the buckets which left the window are removed from the front, and the front holds the maximum of the window.
        DequeWithMemoryTracking<Bucket> candidates;

        Int64 column_to_grid_multiplier;

        explicit Aggregator(Int64 column_to_grid_multiplier_)
            : column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            if (bucket.empty())
                return;

            /// Buckets are added in time order, and a new bucket removes from the back the buckets which are less than it:
            /// they leave the window before it does, so they cannot hold the maximum again.
            while (!candidates.empty() && candidates.back().isLess(bucket.timestamp, bucket.value))
                candidates.pop_back();
            candidates.push_back(bucket);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            /// A bucket is fully in or out of the window, so the timestamp of its maximum decides.
            while (!candidates.empty() && static_cast<Int64>(candidates.front().timestamp) * column_to_grid_multiplier <= cut_off)
                candidates.pop_front();
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            if (candidates.empty())
                return std::nullopt;
            const Bucket & maximum = candidates.front();
            if constexpr (return_timestamp)
                return maximum.timestamp;
            else
                return maximum.value;
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 2;
};


/// Aggregate function to calculate PromQL-like max_over_time (or ts_of_max_over_time) on a grid.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
class AggregateFunctionTimeseriesMax final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesMax<TimestampType_, ValueType_, return_timestamp_>,
        AggregateFunctionTimeseriesMaxTraits<TimestampType_, ValueType_, return_timestamp_>>
{
public:
    using Traits = AggregateFunctionTimeseriesMaxTraits<TimestampType_, ValueType_, return_timestamp_>;

    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesMax, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{Base::column_to_grid_multiplier};
    }
};

/// Each SQL function as a template, so registration names the function directly.
template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesMaxToGrid = AggregateFunctionTimeseriesMax<TimestampType, ValueType, /* return_timestamp = */ false>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesTimestampOfMaxToGrid = AggregateFunctionTimeseriesMax<TimestampType, ValueType, /* return_timestamp = */ true>;

}
