#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <optional>
#include <type_traits>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypesDecimal.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesHistogramGridWriter.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramCounterWindow.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramGaugeWindow.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>


namespace DB
{

/// `is_rate` divides the accumulated value by the window;
/// `check_resets` counts resets and clamps extrapolation at zero.
template <typename TimestampType_, typename ValueType_, bool is_rate_, bool check_resets_>
struct AggregateFunctionTimeseriesExtrapolatedValueTraits
{
    static constexpr bool is_rate = is_rate_;
    static constexpr bool check_resets = check_resets_;
    using GridScaleTimestampType = DateTime64;
    using GridScaleIntervalType = Decimal64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    /// A float value, or a histogram computed from the histogram samples of a window.
    using ResultType = AggregateFunctionTimeSeriesFloatOrHistogramResult<Float64>;

    static String getName()
    {
        if constexpr (is_rate)
            return "timeSeriesRateToGrid";
        else if constexpr (check_resets)
            return "timeSeriesIncreaseToGrid";
        else
            return "timeSeriesDeltaToGrid";
    }

    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;

    /// The state keeps raw samples of both kinds; the aggregator's `add` gets the samples of a bucket and preaggregates them
    /// into the summaries of the windows.
    using Bucket = typename Samples::Bucket;
    using Sample = typename Samples::Sample;
    using GridBucketHistograms = AggregateFunctionTimeseriesHistogramSamples<TimestampType>;

    /// Summary of a bucket or of the whole window of float samples: first/last sample, count and reset adjustment.
    /// The timestamps keep the type of the input columns, they are converted to the grid in `extrapolationFactor`.
    struct Summary
    {
        TimestampType first_timestamp = 0;
        ValueType first_value = 0;
        TimestampType last_timestamp = 0;
        ValueType last_value = 0;
        UInt64 count = 0;
        Float64 resets = 0;

        void merge(const Summary & added)
        {
            if (added.count == 0)
                return;
            if (count == 0)
            {
                *this = added;
                return;
            }
            if constexpr (check_resets)
            {
                if (last_value > added.first_value)
                    resets += static_cast<Float64>(last_value);     /// reset across the bucket boundary
            }
            resets += added.resets;
            last_timestamp = added.last_timestamp;
            last_value = added.last_value;
            count += added.count;
        }

        void unmerge(const Summary & leaving, const Summary * new_first)
        {
            resets -= leaving.resets;
            count -= leaving.count;
            if (new_first)
            {
                if constexpr (check_resets)
                {
                    if (leaving.last_value > new_first->first_value)
                        resets -= static_cast<Float64>(leaving.last_value);     /// drop the cross-boundary reset
                }
                first_timestamp = new_first->first_timestamp;
                first_value = new_first->first_value;
            }
        }
    };

    /// The grid parameters of the extrapolation, see `AggregateFunctionTimeseriesBase`.
    struct ExtrapolationParameters
    {
        GridScaleIntervalType window;
        Int64 grid_ticks_per_second;
        Int64 column_to_grid_multiplier;
    };

    /// The factor Prometheus multiplies the difference of a window with to get its rate: `count` samples from `first_timestamp` to
    /// `last_timestamp` (the scale of the input columns) extrapolated towards the bounds of the window of `grid_timestamp`, a
    /// counter from `first_value` not below its zero point. Null for equal timestamps.
    static ALWAYS_INLINE std::optional<Float64> extrapolationFactor(
        Int64 first_timestamp, Int64 last_timestamp, UInt64 count, Float64 first_value, Float64 value_difference,
        GridScaleTimestampType grid_timestamp, const ExtrapolationParameters & parameters)
    {
        /// The extrapolation logic is copied from Prometheus' rate calculation
        /// (https://github.com/prometheus/prometheus/blob/5e124cf4f2b9467e4ae1c679840005e727efd599/promql/functions.go#L127),
        /// licensed under the Apache License 2.0.

        /// The timestamps of the samples have the scale of the input columns, the calculations below use the scale of the grid.
        /// The difference of two timestamps in a window fits Int64 at the scale of the grid because the window does.
        const GridScaleIntervalType time_difference = (last_timestamp - first_timestamp) * parameters.column_to_grid_multiplier;
        if (time_difference == 0)
            return std::nullopt;

        // Duration between first/last samples and boundary of range. Subtract in `Int128` first to avoid
        // both signed overflow on `grid_timestamp - window` and `Float64` precision loss when timestamps
        // are large (e.g. `DateTime64(9)` near present-day epoch ~1.7e18).
        Float64 duration_to_start = static_cast<Float64>(
            static_cast<Int128>(first_timestamp) * parameters.column_to_grid_multiplier
            - static_cast<Int128>(static_cast<Int64>(grid_timestamp))
            + static_cast<Int128>(static_cast<Int64>(parameters.window)));
        Float64 duration_to_end = static_cast<Float64>(
            static_cast<Int128>(static_cast<Int64>(grid_timestamp))
            - static_cast<Int128>(last_timestamp) * parameters.column_to_grid_multiplier);

        const Float64 average_duration_between_samples = static_cast<Float64>(time_difference) / static_cast<Float64>(count - 1);

        // If samples are close enough to the (lower or upper) boundary of the range, we extrapolate the
        // rate all the way to the boundary in question. "Close enough" is up to 10% more than the average
        // duration between samples within the range; otherwise we extrapolate by only half of the average
        // duration between samples (our guess for where the series actually starts or ends).
        const auto extrapolation_threshold = average_duration_between_samples * 1.1;
        Float64 extrapolate_to_interval = static_cast<Float64>(time_difference);

        if (duration_to_start >= extrapolation_threshold)
            duration_to_start = average_duration_between_samples / 2;

        if (check_resets && value_difference > 0 && first_value >= 0)
        {
            // Counters cannot be negative. If we have any slope at all we can extrapolate the zero point
            // of the counter; if that is closer than duration_to_start, take it as the start, avoiding
            // extrapolation to negative counter values.
            Float64 duration_to_zero = static_cast<Float64>(time_difference) * (first_value / value_difference);
            duration_to_start = std::min(duration_to_zero, duration_to_start);
        }

        extrapolate_to_interval += duration_to_start;

        if (duration_to_end >= extrapolation_threshold)
            duration_to_end = average_duration_between_samples / 2;
        extrapolate_to_interval += duration_to_end;

        Float64 factor = extrapolate_to_interval / static_cast<Float64>(time_difference);

        if constexpr (is_rate)
            factor = factor * static_cast<Float64>(parameters.grid_ticks_per_second) / static_cast<Float64>(parameters.window);

        return factor;
    }

    /// The float samples of a window: a `Summary` per bucket in a running sum, which `Summary` is invertible for.
    class FloatSamplesWindow
    {
    public:
        void add(const Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            Summary summary;
            bucket.forEachChunk([&summary](std::span<const Sample> samples)
            {
                for (const auto & [timestamp, value] : samples)
                {
                    if (summary.count == 0)
                    {
                        summary.first_timestamp = timestamp;
                        summary.first_value = value;
                    }
                    else if constexpr (check_resets)
                    {
                        if (summary.last_value > value)
                            summary.resets += static_cast<Float64>(summary.last_value);
                    }
                    summary.last_timestamp = timestamp;
                    summary.last_value = value;
                    ++summary.count;
                }
            });
            if (summary.count == 0)
                return;
            sliding_sum.add(std::move(summary), bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off) { sliding_sum.removeBefore(cut_off); }

        [[nodiscard]] const Summary & window() const { return sliding_sum.getCurrentSum(); }

        /// The difference of the last and the first sample of `window` with the values before the counter resets added back.
        static std::optional<Float64> difference(const Summary & window)
        {
            return static_cast<Float64>(window.last_value) - static_cast<Float64>(window.first_value) + window.resets;
        }

        static Float64 firstValue(const Summary & window) { return static_cast<Float64>(window.first_value); }
        static Float64 differenceValue(Float64 difference) { return difference; }
        static void scale(Float64 & difference, Float64 factor) { difference *= factor; }

    private:
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        /// `Summary::merge` is order-dependent (not commutative), so it must take the invertible running-sum path,
        /// not the two-stacks path which combines values out of time order.
        static_assert(decltype(sliding_sum)::is_invertible);
    };

    /// The histogram samples of the windows: of a counter for `rate` and `increase`, of a gauge for `delta`.
    using HistogramSamplesWindow = std::conditional_t<check_resets,
        AggregateFunctionTimeseriesHistogramCounterWindow<TimestampType>, AggregateFunctionTimeseriesHistogramGaugeWindow<TimestampType>>;

    /// rate, increase or delta over the samples of one kind in a window, as Prometheus computes them: the difference of the last
    /// and the first sample (`Kind::difference`, empty where the window gives no result) times the extrapolation factor.
    template <typename Kind>
    static ALWAYS_INLINE auto extrapolate(Kind & kind, GridScaleTimestampType grid_timestamp, const ExtrapolationParameters & parameters)
        -> decltype(kind.difference(kind.window()))
    {
        using Difference = decltype(kind.difference(kind.window()));
        const auto & window = kind.window();
        if (window.count < 2)
            return Difference{};

        auto difference = kind.difference(window);
        if (!difference)
            return difference;

        const std::optional<Float64> factor = extrapolationFactor(
            static_cast<Int64>(window.first_timestamp), static_cast<Int64>(window.last_timestamp), window.count,
            kind.firstValue(window), Kind::differenceValue(*difference), grid_timestamp, parameters);
        if (!factor)
            return Difference{};

        Kind::scale(*difference, *factor);
        return difference;
    }

    /// The sliding aggregator: one sliding sum per kind of samples. A window with samples of both kinds gives no result, as
    /// Prometheus drops it.
    struct Aggregator
    {
        FloatSamplesWindow floats;
        HistogramSamplesWindow histograms;
        ExtrapolationParameters parameters;

        explicit Aggregator(const ExtrapolationParameters & parameters_) : parameters(parameters_) { }

        void add(const Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            floats.add(bucket, bucket_end_timestamp);
        }

        void add(const GridBucketHistograms & grid_bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            histograms.add(grid_bucket, bucket_end_timestamp);
            has_histograms = true;
        }

        void add(const Bucket & bucket, const GridBucketHistograms & grid_bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            add(bucket, bucket_end_timestamp);
            add(grid_bucket, bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            floats.removeBefore(cut_off);
            if (has_histograms)
                histograms.removeBefore(cut_off);
        }

        /// A histogram result is computed in place and valid until the next call.
        /// Inlined: it is called per grid point, and a window mostly has float samples only.
        [[nodiscard]] ALWAYS_INLINE std::optional<ResultType> getResult(GridScaleTimestampType grid_timestamp)
        {
            if (!has_histograms || (histograms.window().count == 0))
            {
                const std::optional<Float64> value = extrapolate(floats, grid_timestamp, parameters);
                if (!value)
                    return std::nullopt;
                return ResultType{*value};
            }

            return getResultWithHistograms(grid_timestamp);
        }

    private:
        /// The result of a window that has histogram samples. Out of line to keep `getResult` small.
        [[nodiscard]] NO_INLINE std::optional<ResultType> getResultWithHistograms(GridScaleTimestampType grid_timestamp)
        {
            if (floats.window().count != 0)
                return std::nullopt;

            const TimeSeriesHistogramAccumulator * const histogram = extrapolate(histograms, grid_timestamp, parameters);
            if (!histogram)
                return std::nullopt;
            return ResultType{&histogram->get()};
        }

        /// Whether a histogram grid bucket was ever added: without one the histogram windows are not looked at.
        bool has_histograms = false;
    };

    static constexpr UInt16 FORMAT_VERSION = 6;

    /// The version of the serialized histogram grid buckets, which follow the float samples in the states of the form
    /// `(samples, histograms)`.
    static constexpr UInt16 HISTOGRAMS_FORMAT_VERSION = 1;
};


/// Aggregate function to calculate extrapolated values (rate, increase and delta) of timeseries on the specified grid. With the
/// arguments `(samples, histograms)` the samples of both kinds of a series are taken, see `AggregateFunctionTimeseriesBase`.
template <typename TimestampType_, typename ValueType_, bool is_rate_, bool check_resets_>
class AggregateFunctionTimeseriesExtrapolatedValue final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesExtrapolatedValue<TimestampType_, ValueType_, is_rate_, check_resets_>,
        AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_>>
{
public:
    using Traits = AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_>;

    static constexpr bool is_rate = Traits::is_rate;
    static constexpr bool check_resets = Traits::check_resets;
    using GridScaleTimestampType = typename Traits::GridScaleTimestampType;
    using ValueType = typename Traits::ValueType;
    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesExtrapolatedValue, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{{Base::window, Base::grid_ticks_per_second, Base::column_to_grid_multiplier}};
    }
};

/// Each SQL function as a template with its `is_rate` / `check_resets` variant baked in, so
/// registration names the function directly.
template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesRateToGrid = AggregateFunctionTimeseriesExtrapolatedValue<TimestampType, ValueType, /* is_rate = */ true, /* check_resets = */ true>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesIncreaseToGrid = AggregateFunctionTimeseriesExtrapolatedValue<TimestampType, ValueType, /* is_rate = */ false, /* check_resets = */ true>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesDeltaToGrid = AggregateFunctionTimeseriesExtrapolatedValue<TimestampType, ValueType, /* is_rate = */ false, /* check_resets = */ false>;

}
