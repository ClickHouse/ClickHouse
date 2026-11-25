#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <optional>
#include <type_traits>


#include <DataTypes/DataTypesDecimal.h>
#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionLast2Samples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesHistogramGridWriter.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramLast2Samples.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

template <typename TimestampType_, typename ValueType_, bool is_rate_>
struct AggregateFunctionTimeseriesInstantValueTraits
{
    static constexpr bool is_rate = is_rate_;
    using GridScaleTimestampType = DateTime64;
    using GridScaleIntervalType = Decimal64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// A float value, or a histogram computed from the two newest histogram samples of a window.
    using ResultType = AggregateFunctionTimeSeriesFloatOrHistogramResult<Float64>;

    static String getName()
    {
        return is_rate_ ? "timeSeriesInstantRateToGrid" : "timeSeriesInstantDeltaToGrid";
    }

    using Summary = typename AggregateFunctionLast2Samples<TimestampType, ValueType>::Data;

    /// The grid buckets of the base hold the two newest samples of a grid bucket, of each kind: no other sample of it can be one of
    /// the two newest ones of a window.
    using Bucket = Summary;
    using GridBucketHistograms = AggregateFunctionTimeseriesHistogramLast2Samples<TimestampType>;

    /// The two newest float samples of a window, newest first, which is exactly what `Last2Samples::Data` keeps: the buckets come in
    /// time order, so merging each new bucket keeps the window's newest two.
    class FloatSamplesWindow
    {
    public:
        void add(const Summary & bucket) { latest.merge(bucket); }

        /// Drops the samples that fell out of the window (once the newest is out, the whole window is empty).
        void removeBefore(GridScaleTimestampType cut_off, Int64 column_to_grid_multiplier)
        {
            /// `timestamps[0]` is the newest sample, `timestamps[1]` the previous one.
            if (latest.filled >= 1 && static_cast<Int64>(latest.timestamps[0]) * column_to_grid_multiplier <= cut_off)
                latest.filled = 0;
            else if (latest.filled == 2 && static_cast<Int64>(latest.timestamps[1]) * column_to_grid_multiplier <= cut_off)
                latest.filled = 1;
        }

        [[nodiscard]] size_t size() const { return latest.filled; }

        /// The timestamp of the newest sample (`index` 0) or of the one before it (`index` 1).
        [[nodiscard]] TimestampType timestamp(size_t index) const { return latest.timestamps[index]; }

        /// `irate` or `idelta` of the two samples of the window, `time_difference` apart in the ticks of the input columns.
        [[nodiscard]] Float64 change(Int64 time_difference, Int64 column_ticks_per_second) const
        {
            const Float64 value = static_cast<Float64>(latest.values[0]);
            const Float64 previous_value = static_cast<Float64>(latest.values[1]);

            /// Resets are taken into account for `irate` (counter) but not for `idelta` (gauge).
            const Float64 value_difference = (is_rate && value < previous_value) ? value : (value - previous_value);

            if constexpr (is_rate)
                return value_difference * static_cast<Float64>(column_ticks_per_second) / static_cast<Float64>(time_difference);
            else
                return value_difference;
        }

    private:
        Summary latest;
    };

    /// The two newest histogram samples of a window, newest first, by their records, which stay where they are while the grid of a
    /// state is computed: the grid buckets come in time order with their samples in time order, so they are the last two samples
    /// added.
    class HistogramSamplesWindow
    {
    public:
        /// Adds the samples of `grid_bucket`, the next one in time.
        void add(const GridBucketHistograms & grid_bucket)
        {
            grid_bucket.forEachSample([this](const TimeSeriesHistogramRecord & sample)
            {
                latest_samples[1] = latest_samples[0];
                timestamps[1] = timestamps[0];
                latest_samples[0] = &sample;
                timestamps[0] = static_cast<TimestampType>(sample.timestamp);
                filled = std::min<size_t>(filled + 1, 2);
            });
        }

        /// Drops the samples that fell out of the window (once the newest is out, the whole window is empty).
        void removeBefore(GridScaleTimestampType cut_off, Int64 column_to_grid_multiplier)
        {
            if (filled >= 1 && static_cast<Int64>(timestamps[0]) * column_to_grid_multiplier <= cut_off)
                filled = 0;
            else if (filled == 2 && static_cast<Int64>(timestamps[1]) * column_to_grid_multiplier <= cut_off)
                filled = 1;
        }

        [[nodiscard]] size_t size() const { return filled; }

        /// The timestamp of the newest sample (`index` 0) or of the one before it (`index` 1).
        [[nodiscard]] TimestampType timestamp(size_t index) const { return timestamps[index]; }

        /// `irate` or `idelta` of the two samples of the window, `time_difference` apart in the ticks of the input columns, as
        /// Prometheus computes them; null where the buckets are exponential in one and custom in the other. The result is valid
        /// until the next call.
        [[nodiscard]] NO_INLINE const TimeSeriesHistogramRecord * change(Int64 time_difference, Int64 column_ticks_per_second)
        {
            const TimeSeriesHistogramRecord & newer_sample = *latest_samples[0];
            const TimeSeriesHistogramRecord & older_sample = *latest_samples[1];

            /// `irate`: a counter reset makes the newer sample itself the increase.
            const bool reset = is_rate && TimeSeriesHistogramAccumulator::detectResetForQuery(older_sample, newer_sample);

            if (reset)
            {
                result.assign(newer_sample);
            }
            else if (TimeSeriesHistogramBuckets::isCustomBuckets(newer_sample.schema)
                     != TimeSeriesHistogramBuckets::isCustomBuckets(older_sample.schema))
            {
                return nullptr;
            }
            else
            {
                result.assign(newer_sample);
                result.subtract(older_sample);
            }

            result.setCounterResetHint(TimeSeriesHistogramCounterResetHint::Gauge);
            result.compact();
            if constexpr (is_rate)
            {
                /// Per second, as for the float samples.
                result.multiply(static_cast<Float64>(column_ticks_per_second));
                result.divide(static_cast<Float64>(time_difference));
            }
            return &result.get();
        }

    private:
        /// The newest sample (index 0) and the one before it (index 1), and their timestamps.
        const TimeSeriesHistogramRecord * latest_samples[2]{};
        TimestampType timestamps[2]{};
        size_t filled = 0;
        TimeSeriesHistogramAccumulator result;
    };

    /// The sliding aggregator: `irate`/`idelta` use only the two newest samples of the window, which Prometheus chooses among the
    /// two newest of each kind; a pair of different kinds gives no result.
    struct Aggregator
    {
        FloatSamplesWindow floats;

        /// Null until a histogram grid bucket is added. Kept outside the aggregator so that nothing but the float samples is on
        /// the way of the loop over the grid points of a series without histograms, the common case. A plain pointer deleted by
        /// the inlined destructor: a member with a destructor of its own gets it called with its address, which is inside the
        /// aggregator, and then the aggregator is kept in memory in that loop instead of in registers.
        HistogramSamplesWindow * histograms = nullptr;

        Int64 column_to_grid_multiplier;
        Int64 column_ticks_per_second;

        Aggregator(Int64 column_to_grid_multiplier_, Int64 column_ticks_per_second_)
            : column_to_grid_multiplier(column_to_grid_multiplier_), column_ticks_per_second(column_ticks_per_second_)
        {
        }

        Aggregator(const Aggregator &) = delete;
        Aggregator & operator=(const Aggregator &) = delete;

        ALWAYS_INLINE ~Aggregator() { delete histograms; }

        void add(const Summary & bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            floats.add(bucket);
        }

        void add(const GridBucketHistograms & grid_bucket, GridScaleTimestampType /*bucket_end_timestamp*/)
        {
            if (!histograms)
                histograms = new HistogramSamplesWindow;
            histograms->add(grid_bucket);
        }

        void add(const Summary & bucket, const GridBucketHistograms & grid_bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            add(bucket, bucket_end_timestamp);
            add(grid_bucket, bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            floats.removeBefore(cut_off, column_to_grid_multiplier);
            if (histograms)
                histograms->removeBefore(cut_off, column_to_grid_multiplier);
        }

        /// A histogram result is computed in place and valid until the next call.
        /// Inlined: it is called per grid point, and a window mostly has float samples only.
        [[nodiscard]] ALWAYS_INLINE std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/)
        {
            /// The kind of the two newest samples of the window: they give a result only if they are of one kind.
            enum class NewestPair : UInt8
            {
                None,
                Floats,
                Histograms,
            };

            NewestPair newest = (floats.size() == 2) ? NewestPair::Floats : NewestPair::None;
            if (histograms && (histograms->size() != 0))
            {
                /// The samples of a kind are the two newest ones only if both are newer than every sample of the other kind:
                /// a float and a histogram at one timestamp are a pair of different kinds.
                if ((histograms->size() == 2) && ((floats.size() == 0) || (floats.timestamp(0) < histograms->timestamp(1))))
                    newest = NewestPair::Histograms;
                else if (!((floats.size() == 2) && (histograms->timestamp(0) < floats.timestamp(1))))
                    newest = NewestPair::None;
            }

            if (newest == NewestPair::Floats)
            {
                /// The timestamps of the samples have the scale of the input columns.
                const Int64 time_difference = static_cast<Int64>(floats.timestamp(0)) - static_cast<Int64>(floats.timestamp(1));
                /// A grid bucket keeps one sample per timestamp, and the grid buckets don't overlap.
                if (time_difference <= 0)
                    throwTimestampsNotIncreasing(floats.timestamp(1), floats.timestamp(0));

                return ResultType{floats.change(time_difference, column_ticks_per_second)};
            }

            if (newest == NewestPair::Histograms)
            {
                const Int64 time_difference
                    = static_cast<Int64>(histograms->timestamp(0)) - static_cast<Int64>(histograms->timestamp(1));
                /// A grid bucket keeps one histogram per timestamp, and the grid buckets don't overlap.
                if (time_difference <= 0)
                    throwTimestampsNotIncreasing(histograms->timestamp(1), histograms->timestamp(0));

                /// `change` is not inlined: its code would spread the loop over the grid points.
                const TimeSeriesHistogramRecord * const histogram = histograms->change(time_difference, column_ticks_per_second);
                if (!histogram)
                    return std::nullopt;
                return ResultType{histogram};
            }

            return std::nullopt;
        }

    private:
        [[noreturn]] static NO_INLINE void throwTimestampsNotIncreasing(TimestampType previous_timestamp, TimestampType newest_timestamp)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The two newest samples of a window of {} must have increasing timestamps, got {} after {}",
                getName(), static_cast<Int64>(newest_timestamp), static_cast<Int64>(previous_timestamp));
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 5;

    /// The version of the serialized histogram grid buckets, which follow the float ones in the states of the form
    /// `(samples, histograms)`.
    static constexpr UInt16 HISTOGRAMS_FORMAT_VERSION = 1;
};


/// Aggregate function to calculate instant values (irate and idelta) of timeseries on the specified grid. With the arguments
/// `(samples, histograms)` the samples of both kinds of a series are taken, see `AggregateFunctionTimeseriesBase`.
template <typename TimestampType_, typename ValueType_, bool is_rate_>
class AggregateFunctionTimeseriesInstantValue final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesInstantValue<TimestampType_, ValueType_, is_rate_>,
        AggregateFunctionTimeseriesInstantValueTraits<TimestampType_, ValueType_, is_rate_>>
{
public:
    using Traits = AggregateFunctionTimeseriesInstantValueTraits<TimestampType_, ValueType_, is_rate_>;

    static constexpr bool is_rate = Traits::is_rate;
    using GridScaleTimestampType = typename Traits::GridScaleTimestampType;
    using ValueType = typename Traits::ValueType;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesInstantValue, Traits>;
    using Base::Base;

    typename Traits::Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return typename Traits::Aggregator{Base::column_to_grid_multiplier, Base::column_ticks_per_second};
    }
};

/// Each SQL function as a template with its is_rate variant baked in, so registration names the
/// function directly.
template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesInstantRateToGrid = AggregateFunctionTimeseriesInstantValue<TimestampType, ValueType, true>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesInstantDeltaToGrid = AggregateFunctionTimeseriesInstantValue<TimestampType, ValueType, false>;

}
