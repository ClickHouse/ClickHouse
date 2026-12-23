#pragma once

#include <cmath>
#include <cstddef>
#include <cstring>


#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypesDecimal.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>

#include <optional>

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
    using ResultType = Float64;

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

    /// The state keeps raw samples; the aggregator's `add` gets the samples of a bucket and preaggregates them into a `Summary`.
    using Bucket = typename Samples::Bucket;
    using Sample = typename Samples::Sample;

    /// Summary of a bucket or of the whole window: first/last sample, count and reset adjustment.
    /// The timestamps keep the type of the input columns, they are converted to the grid in `getResult`.
    struct Summary
    {
        TimestampType first_timestamp = 0;
        ValueType first_value = 0;
        TimestampType last_timestamp = 0;
        ValueType last_value = 0;
        UInt64 count = 0;
        Float64 resets = 0;
        bool exact_resets = true;

        void addReset(Float64 value)
        {
            resets += value;
            /// Nonnegative integer contributions and all their partial sums are exactly representable below 2^53.
            /// Use a strict bound because 2^53 + 1 can round down to 2^53.
            exact_resets = exact_resets && value >= 0 && value == std::trunc(value) && resets < 0x1p53;
        }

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
                    addReset(static_cast<Float64>(last_value)); /// Reset across the bucket boundary.
                if (added.resets != 0)
                {
                    resets += added.resets;
                    exact_resets = exact_resets && added.exact_resets && resets < 0x1p53;
                }
            }
            last_timestamp = added.last_timestamp;
            last_value = added.last_value;
            count += added.count;
        }

        bool unmerge(const Summary & leaving, const Summary * new_first)
        {
            if (!new_first)
            {
                *this = Summary{};
                return true;
            }

            if constexpr (check_resets)
            {
                const bool boundary_reset = leaving.last_value > new_first->first_value;
                /// Subtracting a large reset can lose a smaller one. Replay the window if removal may be inexact.
                if (!exact_resets && (leaving.resets != 0 || boundary_reset))
                    return false;
                resets -= leaving.resets;
                if (boundary_reset)
                    resets -= static_cast<Float64>(leaving.last_value);
            }

            count -= leaving.count;
            first_timestamp = new_first->first_timestamp;
            first_value = new_first->first_value;
            return true;
        }
    };

    /// Sliding aggregator for rate/increase/delta: preaggregates each bucket into a `Summary` and keeps the window's
    /// summary in a `SlidingSum`. Updates take O(1) per bucket unless removing a reset requires replaying
    /// the retained summaries. `getResult` reads the endpoints, count and resets.
    struct Aggregator
    {
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        /// `Summary::merge` is order-dependent (not commutative), so it must take the invertible running-sum path,
        /// not the two-stacks path which combines values out of time order.
        static_assert(decltype(sliding_sum)::is_invertible);

        GridScaleIntervalType window;
        Int64 grid_ticks_per_second;
        Int64 column_to_grid_multiplier;

        Aggregator(GridScaleIntervalType window_, Int64 grid_ticks_per_second_, Int64 column_to_grid_multiplier_)
            : window(window_), grid_ticks_per_second(grid_ticks_per_second_), column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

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
                            summary.addReset(static_cast<Float64>(summary.last_value));
                    }
                    summary.last_timestamp = timestamp;
                    summary.last_value = value;
                    ++summary.count;
                }
            });
            add(std::move(summary), bucket_end_timestamp);
        }

        void add(Summary summary, GridScaleTimestampType bucket_end_timestamp)
        {
            if (summary.count == 0)
                return;
            sliding_sum.add(std::move(summary), bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            sliding_sum.removeBefore(cut_off);
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType grid_timestamp) const
        {
            const Summary combined = sliding_sum.getCurrentSum();

            /// Need at least two samples to calculate the rate or delta.
            if (combined.count < 2)
                return std::nullopt;

            const Int64 first_timestamp = static_cast<Int64>(combined.first_timestamp);
            const Float64 first_value = static_cast<Float64>(combined.first_value);
            const Int64 last_timestamp = static_cast<Int64>(combined.last_timestamp);
            const Float64 last_value = static_cast<Float64>(combined.last_value);
            const UInt64 total_count = combined.count;
            const Float64 total_resets = combined.resets;

            /// The extrapolation logic is copied from Prometheus' rate calculation
            /// (https://github.com/prometheus/prometheus/blob/5e124cf4f2b9467e4ae1c679840005e727efd599/promql/functions.go#L127),
            /// licensed under the Apache License 2.0.

            /// The timestamps of the samples have the scale of the input columns, the calculations below use the scale of the grid.
            /// The difference of two timestamps in a window fits Int64 at the scale of the grid because the window does.
            const GridScaleIntervalType time_difference = (last_timestamp - first_timestamp) * column_to_grid_multiplier;
            if (time_difference == 0)
                return std::nullopt;

            Float64 value_difference = last_value - first_value + total_resets;

            // Duration between first/last samples and boundary of range. Subtract in `Int128` first to avoid
            // both signed overflow on `grid_timestamp - window` and `Float64` precision loss when timestamps
            // are large (e.g. `DateTime64(9)` near present-day epoch ~1.7e18).
            Float64 duration_to_start = static_cast<Float64>(
                static_cast<Int128>(first_timestamp) * column_to_grid_multiplier
                - static_cast<Int128>(static_cast<Int64>(grid_timestamp))
                + static_cast<Int128>(static_cast<Int64>(window)));
            Float64 duration_to_end = static_cast<Float64>(
                static_cast<Int128>(static_cast<Int64>(grid_timestamp))
                - static_cast<Int128>(last_timestamp) * column_to_grid_multiplier);

            const Float64 average_duration_between_samples = static_cast<Float64>(time_difference) / static_cast<Float64>(total_count - 1);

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
                factor = factor * static_cast<Float64>(grid_ticks_per_second) / static_cast<Float64>(window);

            value_difference *= factor;

            return value_difference;
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 6;
};


/// Aggregate function to calculate extrapolated values (rate, increase and delta) of timeseries on the specified grid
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
        return Aggregator{Base::window, Base::grid_ticks_per_second, Base::column_to_grid_multiplier};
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
