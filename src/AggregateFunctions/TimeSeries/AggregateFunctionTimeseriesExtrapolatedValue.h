#pragma once

#include <cmath>
#include <cstddef>
#include <cstring>


#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypesDecimal.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// `is_rate` divides the accumulated value by the window;
/// `check_resets` counts resets and clamps extrapolation at zero.
template <typename TimestampType_, typename ValueType_, bool is_rate_, bool check_resets_, bool exact_rate_>
struct AggregateFunctionTimeseriesExtrapolatedValueTraits
{
    static constexpr bool is_rate = is_rate_;
    static constexpr bool check_resets = check_resets_;
    /// A template parameter, so the default mode runs the same code as without the exact mode.
    static constexpr bool exact_rate = exact_rate_;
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

    /// The rounding error of `resets`, so the exact mode doesn't lose small resets when a big one leaves the window.
    struct ResetsError
    {
        Float64 resets_error = 0;
        /// Set when an addition to `resets_error` was rounded, so `resets + resets_error` may no longer be exact.
        bool resets_error_inexact = false;
    };
    struct NoResetsError {};

    /// Summary of a bucket or of the whole window: first/last sample, count and reset adjustment.
    /// The timestamps keep the type of the input columns, they are converted to the grid in `getResult`.
    struct Summary : std::conditional_t<exact_rate, ResetsError, NoResetsError>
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
            if constexpr (exact_rate)
                mergeExactResets(added);
            else
            {
                if constexpr (check_resets)
                {
                    if (last_value > added.first_value)
                        resets += static_cast<Float64>(last_value);     /// reset across the bucket boundary
                }
                resets += added.resets;
            }
            last_timestamp = added.last_timestamp;
            last_value = added.last_value;
            count += added.count;
        }

        void unmerge(const Summary & leaving, const Summary * new_first)
        {
            if constexpr (exact_rate)
                unmergeExactResets(leaving, new_first);
            else
            {
                resets -= leaving.resets;
                if constexpr (check_resets)
                {
                    if (new_first && leaving.last_value > new_first->first_value)
                        resets -= static_cast<Float64>(leaving.last_value);     /// drop the cross-boundary reset
                }
            }
            count -= leaving.count;
            if (new_first)
            {
                first_timestamp = new_first->first_timestamp;
                first_value = new_first->first_value;
            }
        }

        /// The exact mode's `merge` and `unmerge` of the resets.
        void mergeExactResets(const Summary & added)
        {
            if constexpr (check_resets)
            {
                if (last_value > added.first_value)
                    addToResets(static_cast<Float64>(last_value));
            }
            addToResets(added.resets);
            addToResetsError(added.resets_error);
            this->resets_error_inexact |= added.resets_error_inexact;
        }

        void unmergeExactResets(const Summary & leaving, const Summary * new_first)
        {
            addToResets(-leaving.resets);
            addToResetsError(-leaving.resets_error);
            if constexpr (check_resets)
            {
                if (new_first && leaving.last_value > new_first->first_value)
                    addToResets(-static_cast<Float64>(leaving.last_value));
            }
        }

        /// `resets += value`, with the rounding error of the addition added to `resets_error` (the TwoSum algorithm).
        void addToResets(Float64 value)
        {
            const Float64 sum = resets + value;
            if (std::isfinite(sum))
            {
                const Float64 value_part = sum - resets;
                addToResetsError((resets - (sum - value_part)) + (value - value_part));
            }
            resets = sum;
        }

        /// `resets_error += value`, noting whether the addition was rounded (TwoSum again; a NaN error counts as rounded).
        void addToResetsError(Float64 value)
        {
            const Float64 sum = this->resets_error + value;
            const Float64 value_part = sum - this->resets_error;
            if ((this->resets_error - (sum - value_part)) + (value - value_part) != 0)
                this->resets_error_inexact = true;
            this->resets_error = sum;
        }
    };

    /// Sliding aggregator for rate/increase/delta: preaggregates each bucket into a `Summary` and keeps the window's
    /// summary in a `SlidingSum`. `Summary` is invertible, so the window is maintained with a single running
    /// sum in O(1) per bucket; `getResult` reads its first/last sample, count and resets.
    struct Aggregator
    {
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        /// `Summary::merge` is order-dependent (not commutative), so it must take the invertible running-sum path,
        /// not the two-stacks path which combines values out of time order.
        static_assert(decltype(sliding_sum)::is_invertible);

        GridScaleIntervalType window;
        Int64 grid_ticks_per_second;
        Int64 column_to_grid_multiplier;
        /// The exact mode: the last sample that left the window, with its timestamp on the grid scale.
        std::optional<std::pair<GridScaleTimestampType, Summary>> last_removed;

        Aggregator(GridScaleIntervalType window_, Int64 grid_ticks_per_second_, Int64 column_to_grid_multiplier_)
            : window(window_), grid_ticks_per_second(grid_ticks_per_second_), column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const typename Samples::Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            if constexpr (exact_rate)
            {
                addExact(bucket);
                return;
            }

            Summary summary;
            bucket.forEachChunk([&summary](std::span<const typename Samples::Sample> span)
            {
                for (const auto & [timestamp, value] : span)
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
            if constexpr (exact_rate)
                removeBeforeExact(cut_off);
            else
                sliding_sum.removeBefore(cut_off);
        }

        /// The exact mode's `add` and `removeBefore`.
        void addExact(const typename Samples::Bucket & bucket)
        {
            /// In the exact mode the buckets cover more than the window (see `getBucketsWindow`), so a bucket can be
            /// partly in the window: each sample is added on its own, with its own timestamp, to leave the window exactly.
            bucket.forEachChunk([this](std::span<const typename Samples::Sample> span)
            {
                for (const auto & [timestamp, value] : span)
                {
                    Summary summary;
                    summary.first_timestamp = timestamp;
                    summary.first_value = value;
                    summary.last_timestamp = timestamp;
                    summary.last_value = value;
                    summary.count = 1;
                    /// The sample is in a bucket, so its timestamp converted to the scale of the grid can't overflow.
                    const GridScaleTimestampType grid_timestamp{static_cast<Int64>(timestamp) * column_to_grid_multiplier};
                    sliding_sum.add(std::move(summary), grid_timestamp);
                }
            });
        }

        void removeBeforeExact(GridScaleTimestampType cut_off)
        {
            /// The exact mode measures from the last sample that left the window.
            for (const auto & timestamp_and_value : sliding_sum.getWindow())
            {
                if (timestamp_and_value.first > cut_off)
                    break;
                last_removed = timestamp_and_value;
            }

            /// The exact mode sums the window again only if the reset sum overflowed or its error term was rounded.
            /// Otherwise `resets + resets_error` is still exact after big resets left.
            if constexpr (check_resets)
            {
                const Float64 resets_before = sliding_sum.getCurrentSum().resets;
                const bool removed = sliding_sum.removeBefore(cut_off);
                /// An addition can set the flag too, so check it even when nothing left the window.
                if ((removed && !std::isfinite(resets_before)) || sliding_sum.getCurrentSum().resets_error_inexact)
                    sliding_sum.recomputeCurrentSum();
            }
            else
                sliding_sum.removeBefore(cut_off);
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType grid_timestamp) const
        {
            const Summary combined = sliding_sum.getCurrentSum();

            if constexpr (exact_rate)
                return getExactResult(combined, grid_timestamp);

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

        /// The exact mode: no extrapolation to the boundaries of the window. The difference is measured from the last sample
        /// before the window if it is not older than `window` before the window's start, otherwise from the first sample in the window.
        [[nodiscard]] std::optional<ResultType> getExactResult(const Summary & combined, GridScaleTimestampType grid_timestamp) const
        {
            if (combined.count == 0)
                return std::nullopt;

            const Float64 first_value = static_cast<Float64>(combined.first_value);
            const Float64 last_value = static_cast<Float64>(combined.last_value);
            Float64 start_value = first_value;

            bool has_previous_sample = false;
            if (last_removed)
            {
                const Summary & previous = last_removed->second;
                /// Subtract in `Int128` for the same reason as in `getResult`.
                const Int128 previous_timestamp = static_cast<Int128>(static_cast<Int64>(previous.last_timestamp)) * column_to_grid_multiplier;
                const Int128 window_length = static_cast<Int128>(static_cast<Int64>(window));
                const Int128 window_start = static_cast<Int128>(static_cast<Int64>(grid_timestamp)) - window_length;
                if (previous_timestamp <= window_start && window_start - previous_timestamp <= window_length)
                {
                    has_previous_sample = true;
                    const Float64 previous_value = static_cast<Float64>(previous.last_value);
                    /// A reset between the previous sample and the window: the counter starts from zero.
                    start_value = (check_resets && previous_value > first_value) ? 0 : previous_value;
                }
            }

            /// Need at least two samples to calculate the rate or delta.
            if (!has_previous_sample && combined.count < 2)
                return std::nullopt;

            /// A compensated sum of the end samples and the resets, so a big value can't cancel out a small change.
            Float64 value_difference = 0;
            Float64 compensation = 0;
            auto add_term = [&](Float64 term)
            {
                const Float64 sum = value_difference + term;
                if (std::isfinite(sum) && std::abs(value_difference) >= std::abs(term))
                    compensation += (value_difference - sum) + term;
                else if (std::isfinite(sum))
                    compensation += (term - sum) + value_difference;
                value_difference = sum;
            };
            add_term(last_value);
            add_term(-start_value);
            if (check_resets && !std::isfinite(combined.resets))
            {
                /// The reset sum alone overflowed: add each reset after the end samples, in time order, as Prometheus does.
                const auto & window_values = sliding_sum.getWindow();
                for (size_t i = 0; i < window_values.size(); ++i)
                {
                    const Summary & value = window_values[i].second;
                    if (i > 0 && window_values[i - 1].second.last_value > value.first_value)
                        add_term(static_cast<Float64>(window_values[i - 1].second.last_value));
                    add_term(value.resets);
                    add_term(value.resets_error);
                }
            }
            else
            {
                add_term(combined.resets);
                add_term(combined.resets_error);
            }
            value_difference += compensation;

            if constexpr (is_rate)
                value_difference /= static_cast<Float64>(window) / static_cast<Float64>(grid_ticks_per_second);

            return value_difference;
        }
    };

    /// The bucket is a view over the sorted chunks of the raw samples; the aggregator's `add` preaggregates its samples into a `Summary`.
    using Bucket = typename Samples::Bucket;

    static constexpr UInt16 FORMAT_VERSION = 5;
};


/// Aggregate function to calculate extrapolated values (rate, increase and delta) of timeseries on the specified grid
template <typename TimestampType_, typename ValueType_, bool is_rate_, bool check_resets_, bool exact_rate_>
class AggregateFunctionTimeseriesExtrapolatedValue final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesExtrapolatedValue<TimestampType_, ValueType_, is_rate_, check_resets_, exact_rate_>,
        AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_, exact_rate_>>
{
public:
    using Traits = AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_, exact_rate_>;

    static constexpr bool is_rate = Traits::is_rate;
    static constexpr bool check_resets = Traits::check_resets;
    static constexpr bool exact_rate = Traits::exact_rate;
    using GridScaleTimestampType = typename Traits::GridScaleTimestampType;
    using ValueType = typename Traits::ValueType;
    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesExtrapolatedValue<TimestampType_, ValueType_, is_rate_, check_resets_, exact_rate_>,
        AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_, exact_rate_>>;

    /// `exact_rate` comes from the optional fifth parameter, so it is a part of the function's type.
    /// The exact mode also keeps the samples before each window in the state (see `getBucketsWindow`), so the states
    /// of the two modes differ.
    AggregateFunctionTimeseriesExtrapolatedValue(const DataTypes & argument_types_, const Array & parameters_,
        GridScaleTimestampType grid_start_, GridScaleTimestampType grid_end_, typename Traits::GridScaleIntervalType grid_step_,
        typename Traits::GridScaleIntervalType window_, UInt32 grid_scale_, UInt32 column_timestamp_scale_)
        : Base(argument_types_, parameters_, grid_start_, grid_end_, grid_step_, getBucketsWindow(window_, grid_scale_), grid_scale_, column_timestamp_scale_)
        , aggregator_window(window_)
    {
    }

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{aggregator_window, Base::grid_ticks_per_second, Base::column_to_grid_multiplier};
    }

    /// See `AggregateFunctionTimeseriesBase::getAggregatorWindow`.
    [[nodiscard]] typename Traits::GridScaleIntervalType getAggregatorWindow() const
    {
        return aggregator_window;
    }

    /// All spellings of one mode (none, 0 or false; any non-zero value) have the same state, so they share one type.
    [[nodiscard]] DataTypePtr getNormalizedStateType() const override
    {
        const Array & parameters = this->getParameters();
        Array normalized_parameters(parameters.begin(), parameters.begin() + std::min<size_t>(parameters.size(), 4));
        if constexpr (exact_rate)
            normalized_parameters.emplace_back(UInt64{1});

        DataTypes normalized_argument_types;
        normalized_argument_types.reserve(this->argument_types.size());
        for (const auto & argument_type : this->argument_types)
            normalized_argument_types.emplace_back(argument_type->getNormalizedType());

        return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), normalized_argument_types, normalized_parameters);
    }

private:
    /// The exact mode measures from the last sample before the window if it is not older than `window` before the window's
    /// start, so the buckets must hold the samples in `[grid_timestamp - 2 * window, grid_timestamp]`: the base class gets
    /// the window `2 * window + 1` for its buckets, while the aggregator keeps `window` (see `getAggregatorWindow`).
    static typename Traits::GridScaleIntervalType getBucketsWindow(typename Traits::GridScaleIntervalType window_, UInt32 grid_scale_)
    {
        /// A negative window is rejected by the base class.
        const Int64 window_value = static_cast<Int64>(window_);
        if (!exact_rate || window_value <= 0)
            return window_;
        /// Timestamps span more than `Int64` ticks, so a capped window could drop the sample before the window: reject it instead.
        static constexpr Int64 max_window = (std::numeric_limits<Int64>::max() - 1) / 2;
        if (window_value > max_window)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Window of {} ticks with scale {} is too large for the exact mode, it should be at most {} ticks",
                window_value, grid_scale_, max_window);
        return 2 * window_value + 1;
    }

    const typename Traits::GridScaleIntervalType aggregator_window;
};

/// Each SQL function as a template with its `is_rate` / `check_resets` variant baked in, so
/// registration names the function directly.
template <typename TimestampType, typename ValueType, bool exact_rate>
using AggregateFunctionTimeseriesRateToGrid = AggregateFunctionTimeseriesExtrapolatedValue<TimestampType, ValueType, /* is_rate = */ true, /* check_resets = */ true, exact_rate>;

template <typename TimestampType, typename ValueType, bool exact_rate>
using AggregateFunctionTimeseriesIncreaseToGrid = AggregateFunctionTimeseriesExtrapolatedValue<TimestampType, ValueType, /* is_rate = */ false, /* check_resets = */ true, exact_rate>;

template <typename TimestampType, typename ValueType, bool exact_rate>
using AggregateFunctionTimeseriesDeltaToGrid = AggregateFunctionTimeseriesExtrapolatedValue<TimestampType, ValueType, /* is_rate = */ false, /* check_resets = */ false, exact_rate>;

}
