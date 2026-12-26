#pragma once

#include <cstddef>
#include <optional>
#include <type_traits>

#include <base/defines.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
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

/// Traits of timeSeriesFirstToGrid (PromQL first_over_time) and timeSeriesTimestampOfFirstToGrid (PromQL ts_of_first_over_time).
///
/// The bucket is its earliest sample: the duplicate-timestamp rule keeps the greatest value at a timestamp, which
/// doesn't change which timestamp is the earliest one.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
struct AggregateFunctionTimeseriesFirstToGridTraits
{
    /// Return the timestamp of the earliest sample (ts_of_first_over_time) instead of its value.
    static constexpr bool return_timestamp = return_timestamp_;
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// The timestamp is returned as is, with the type of the timestamps in the input columns.
    using ResultType = std::conditional_t<return_timestamp, TimestampType, ValueType>;

    static String getName()
    {
        return return_timestamp ? "timeSeriesTimestampOfFirstToGrid" : "timeSeriesFirstToGrid";
    }

    /// The earliest sample of a bucket. Of samples at the same timestamp the one preferred by `TimeSeriesDuplicateTimestampRule::compareFloats` is kept.
    struct Bucket
    {
        TimestampType timestamp{};
        ValueType value{};
        bool has_value = false;

        [[nodiscard]] bool empty() const { return !has_value; }

        void add(TimestampType sample_timestamp, ValueType sample_value)
        {
            if (isLater(sample_timestamp, sample_value))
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

    private:
        /// Whether the kept sample is later than the given one, so the given one replaces it.
        [[nodiscard]] ALWAYS_INLINE bool isLater(TimestampType sample_timestamp, ValueType sample_value) const
        {
            /// An empty bucket is also considered later than any sample.
            if (!has_value)
                return true;

            if (timestamp != sample_timestamp)
                return timestamp > sample_timestamp;

            /// At the same timestamp the sample which is not preferred by the duplicate-timestamp rule is also considered later.
            return TimeSeriesDuplicateTimestampRule::compareFloats(value, sample_value) < 0;
        }
    };

    /// Sliding aggregator: the result at a grid point is the earliest sample inside its window. Buckets arrive in time
    /// order, so the in-window buckets form a queue whose front holds the result; a `SlidingSum` is not needed because
    /// a bucket added at the back never changes the result and the front is dropped in O(1) when it leaves the window.
    struct Aggregator
    {
        DequeWithMemoryTracking<Bucket> window;
        Int64 column_to_grid_multiplier;

        explicit Aggregator(Int64 column_to_grid_multiplier_)
            : column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            if (!bucket.empty())
                window.push_back(bucket);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            /// A bucket is fully in or out of the window, so its earliest sample decides.
            while (!window.empty() && static_cast<Int64>(window.front().timestamp) * column_to_grid_multiplier <= cut_off)
                window.pop_front();
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            if (window.empty())
                return std::nullopt;
            const Bucket & earliest = window.front();
            if constexpr (return_timestamp)
                return earliest.timestamp;
            else
                return earliest.value;
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 1;
};


/// Aggregate function to calculate PromQL-like first_over_time (or ts_of_first_over_time) on a grid.
/// Missing values are filled with NULLs.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_>
class AggregateFunctionTimeseriesFirstToGrid final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesFirstToGrid<TimestampType_, ValueType_, return_timestamp_>,
        AggregateFunctionTimeseriesFirstToGridTraits<TimestampType_, ValueType_, return_timestamp_>>
{
public:
    using Traits = AggregateFunctionTimeseriesFirstToGridTraits<TimestampType_, ValueType_, return_timestamp_>;

    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesFirstToGrid, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{Base::column_to_grid_multiplier};
    }
};

}
