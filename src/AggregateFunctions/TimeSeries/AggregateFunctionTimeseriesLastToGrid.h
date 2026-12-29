#pragma once

#include <cstddef>
#include <optional>
#include <type_traits>
#include <utility>

#include <base/defines.h>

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

/// Traits of the functions returning the latest sample or a part of it:
///   timeSeriesLastToGrid (PromQL last_over_time)                  - the value of the latest sample;
///   timeSeriesTimestampOfLastToGrid (PromQL ts_of_last_over_time) - the timestamp of the latest sample;
///   timeSeriesLastSampleToGrid                                    - both the timestamp and the value.
///
/// The bucket is its latest sample: the duplicate-timestamp rule keeps the greatest value at a timestamp, which
/// doesn't change which timestamp is the latest one.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_, bool return_value_>
struct AggregateFunctionTimeseriesLastToGridTraits
{
    /// Which parts of the latest sample are returned, at least one of them must be set.
    static constexpr bool return_timestamp = return_timestamp_;
    static constexpr bool return_value = return_value_;
    static_assert(return_timestamp || return_value, "Either the timestamp or the value of the latest sample must be returned");

    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// The timestamp is returned as is, with the type of the timestamps in the input columns.
    using ResultType = std::conditional_t<return_timestamp && return_value, std::pair<TimestampType, ValueType>,
        std::conditional_t<return_timestamp, TimestampType, ValueType>>;

    static String getName()
    {
        if constexpr (return_timestamp && return_value)
            return "timeSeriesLastSampleToGrid";
        else if constexpr (return_timestamp)
            return "timeSeriesTimestampOfLastToGrid";
        else
            return "timeSeriesLastToGrid";
    }

    static Strings getResultTupleElementNames() requires (return_timestamp && return_value)
    {
        return {"timestamp", "value"};
    }

    /// The latest sample of a bucket. Of samples at the same timestamp the one preferred by `TimeSeriesDuplicateTimestampRule::compareFloats` is kept.
    struct Bucket
    {
        TimestampType timestamp{};
        ValueType value{};
        bool has_value = false;

        [[nodiscard]] bool empty() const { return !has_value; }

        void add(TimestampType sample_timestamp, ValueType sample_value)
        {
            if (isEarlier(sample_timestamp, sample_value))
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
        /// Whether the kept sample is earlier than the given one, so the given one replaces it.
        [[nodiscard]] ALWAYS_INLINE bool isEarlier(TimestampType sample_timestamp, ValueType sample_value) const
        {
            /// An empty bucket is also considered earlier than any sample.
            if (!has_value)
                return true;

            if (timestamp != sample_timestamp)
                return timestamp < sample_timestamp;

            /// At the same timestamp the sample which is not preferred by the duplicate-timestamp rule is also considered earlier.
            return TimeSeriesDuplicateTimestampRule::compareFloats(value, sample_value) < 0;
        }
    };

    /// Sliding aggregator: the result at a grid point is the latest sample inside its window. Buckets are added in
    /// time order, so each new bucket's sample is newer than the kept one; keeping a single latest sample is enough.
    /// Once that latest sample falls out of the window every older sample is out too, so the window is then empty.
    struct Aggregator
    {
        Bucket latest;
        Int64 column_to_grid_multiplier;

        explicit Aggregator(Int64 column_to_grid_multiplier_)
            : column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            /// `merge` keeps the newer sample and ignores an empty bucket.
            latest.merge(bucket);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            if (latest.has_value && static_cast<Int64>(latest.timestamp) * column_to_grid_multiplier <= cut_off)
                latest = Bucket{};
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            if (latest.empty())
                return std::nullopt;
            if constexpr (return_timestamp && return_value)
                return std::pair{latest.timestamp, latest.value};
            else if constexpr (return_timestamp)
                return latest.timestamp;
            else
                return latest.value;
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 5;
};


/// Aggregate function to calculate PromQL-like last_over_time (or ts_of_last_over_time, or both of them as one sample) on a grid.
/// Missing values are filled with NULLs.
template <typename TimestampType_, typename ValueType_, bool return_timestamp_, bool return_value_>
class AggregateFunctionTimeseriesLastToGrid final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesLastToGrid<TimestampType_, ValueType_, return_timestamp_, return_value_>,
        AggregateFunctionTimeseriesLastToGridTraits<TimestampType_, ValueType_, return_timestamp_, return_value_>>
{
public:
    using Traits = AggregateFunctionTimeseriesLastToGridTraits<TimestampType_, ValueType_, return_timestamp_, return_value_>;

    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesLastToGrid, Traits>;
    using Base::Base;

    Aggregator createAggregator() const
    {
        return Aggregator{Base::column_to_grid_multiplier};
    }
};

}
