#pragma once

#include <cmath>
#include <cstddef>
#include <optional>
#include <utility>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesConstantArgument.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>
#include <AggregateFunctions/TimeSeries/KahanBabuskaNeumaierSum.h>


namespace DB
{

/// Traits for `timeSeriesIntegralToGrid`, the ClickHouse counterpart of the PromQL function `integral`.
template <typename TimestampType_, typename ValueType_>
struct AggregateFunctionTimeseriesIntegralToGridTraits
{
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;

    using ResultType = Float64;

    static constexpr std::string_view name = "timeSeriesIntegralToGrid";

    static String getName()
    {
        return String{name};
    }

    /// Which height an interval between two samples gets. The values are the ones of PromQL.
    enum class Strategy : UInt8
    {
        LeftPoint = 0,   /// The value of the left sample.
        RightPoint = 1,  /// The value of the right sample.
        Trapezoidal = 2, /// The average of the two values.
    };

    /// The areas of a part of the window, one per strategy, and the number of samples in it. All three areas are kept,
    /// because a summary is calculated once and then read by several grid points, which can ask for different strategies.
    /// The compensation makes the result nearly independent of how the two-stacks queue groups the buckets
    /// (see `merge` for where it is not).
    /// No `unmerge`: a floating-point subtraction does not undo an addition (1e18 + 2 + 3 + 5 - 1e18 gives 0).
    /// NOTE: Calculating only the strategies the grid asks for was measured: it saves a few percent of the query time and
    /// no memory, and needs the state when the aggregator is created, so all three are always calculated.
    struct Summary
    {
        /// The sum of the areas of the intervals by left point strategy.
        KahanBabuskaNeumaierSum left_point_area;
        /// The sum of the areas of the intervals by right point strategy.
        KahanBabuskaNeumaierSum right_point_area;
        /// The sum of the areas of the intervals by trapezoidal strategy.
        KahanBabuskaNeumaierSum trapezoidal_area;
        /// The number of samples. The entry for the interval between two buckets has none, so it never makes an empty
        /// window give a result.
        UInt64 sample_count = 0;

        /// Known limits, both because the two-stacks queue adds the summaries in groups and not in the order of time:
        /// - when several values that are far larger than the rest cancel out, the same window can give two results
        ///   on two grids, and neither has to be the one of Prometheus;
        /// - with values near the largest floating-point number a group can overflow, so the result can be infinite
        ///   or NaN where the sum in the order of time is finite, or is another one of the two.
        /// `timeSeriesSumToGrid` has the same overflow limit.
        void merge(const Summary & added)
        {
            left_point_area.add(added.left_point_area);
            right_point_area.add(added.right_point_area);
            trapezoidal_area.add(added.trapezoidal_area);
            sample_count += added.sample_count;
        }
    };

    /// Window aggregator for the integral. The area of an interval between two samples is counted only while both
    /// samples are in the window, so every bucket gives up to two entries to the sliding sum: the interval between
    /// the previous bucket's last sample and its own first sample, which leaves the window with the previous bucket,
    /// and the intervals between its own samples, which leave with the bucket itself.
    ///
    ///     buckets:     |        bucket 1       |        bucket 2       |        bucket 3       |
    ///     samples:           a           b           c           d           e           f
    ///                        +-----------+-----------+-----------+-----------+-----------+
    ///     entries:              bucket 1     bridge     bucket 2     bridge     bucket 3
    ///     leaves with:          bucket 1    bucket 1    bucket 2    bucket 2    bucket 3
    ///
    /// When bucket 1 leaves the window, the sample `b` leaves, and so does the interval from `b` to `c`.
    struct Aggregator
    {
        /// One point of the series.
        struct Sample
        {
            TimestampType timestamp;
            Float64 value;
        };

        /// The last sample of the newest bucket in the window, kept for the bridge to the next bucket.
        struct RememberedSample
        {
            Sample sample;
            /// The end of the bucket of the sample, on the scale of the grid. It differs from the time of the sample:
            /// the bridge and the remembered sample leave the window when this bucket does.
            GridScaleTimestampType bucket_end;
        };

        /// The entries of the buckets and bridges that are in the window.
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        static_assert(!decltype(sliding_sum)::is_invertible);

        /// Empty before the first bucket and after the remembered bucket has left the window.
        std::optional<RememberedSample> remembered_sample;

        /// Converts a difference of two sample timestamps to seconds.
        const Int64 column_ticks_per_second;

        Aggregator(size_t stack_size, Int64 column_ticks_per_second_)
            : sliding_sum(stack_size)
            , column_ticks_per_second(column_ticks_per_second_)
        {
        }

        void add(const Samples & samples, GridScaleTimestampType bucket_end_timestamp)
        {
            Summary bucket_summary;
            Summary bridge;

            std::optional<Sample> previous_sample;
            if (remembered_sample)
                previous_sample = remembered_sample->sample;

            samples.forEachSample([&](TimestampType timestamp, ValueType value)
            {
                const Sample sample{timestamp, static_cast<Float64>(value)};

                if (previous_sample)
                {
                    /// The interval that ends at the first sample of the bucket starts in the remembered bucket.
                    Summary & summary = bucket_summary.sample_count == 0 ? bridge : bucket_summary;
                    addIntervalArea(summary, *previous_sample, sample);
                }

                ++bucket_summary.sample_count;
                previous_sample = sample;
            });

            if (bucket_summary.sample_count == 0)
                return;

            /// The bridge leaves the window together with its left sample, hence the end of the remembered bucket.
            if (remembered_sample)
                sliding_sum.add(std::move(bridge), remembered_sample->bucket_end);
            sliding_sum.add(std::move(bucket_summary), bucket_end_timestamp);

            remembered_sample = RememberedSample{*previous_sample, bucket_end_timestamp};
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            sliding_sum.removeBefore(cut_off);

            /// The same condition as in the sliding sum: the remembered sample leaves with its bucket.
            if (remembered_sample && remembered_sample->bucket_end <= cut_off)
                remembered_sample.reset();
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/, Float64 strategy_value) const
        {
            const Summary & combined = sliding_sum.getCurrentSum();

            /// No samples in the window: Prometheus produces no output point for this grid timestamp.
            if (combined.sample_count == 0)
                return std::nullopt;

            const Strategy strategy = toStrategy(strategy_value);
            switch (strategy)
            {
                case Strategy::LeftPoint:
                    return static_cast<ResultType>(combined.left_point_area.get());
                case Strategy::RightPoint:
                    return static_cast<ResultType>(combined.right_point_area.get());
                case Strategy::Trapezoidal:
                    return static_cast<ResultType>(combined.trapezoidal_area.get());
            }
        }

    private:
        /// Adds the area of the interval between two samples to the summary, under each strategy: the height of the
        /// interval times the seconds between the samples. As in Prometheus, NaN counts as 0 and the rounding error
        /// of the average is kept, so a small value next to a large one is not lost.
        NO_SANITIZE_UNSIGNED_OVERFLOW
        void addIntervalArea(Summary & summary, const Sample & left, const Sample & right) const
        {
            const Float64 left_value = std::isnan(left.value) ? 0 : left.value;
            const Float64 right_value = std::isnan(right.value) ? 0 : right.value;

            /// Subtracted as integers: a floating-point number cannot hold a nanosecond timestamp exactly. The samples
            /// are in the order of time, so the unsigned difference is exact for any two timestamps. It wraps around
            /// on purpose when the left timestamp is negative, which is a time before 1970.
            chassert(left.timestamp <= right.timestamp);
            const Float64 ticks = static_cast<Float64>(
                static_cast<UInt64>(static_cast<Int64>(right.timestamp)) - static_cast<UInt64>(static_cast<Int64>(left.timestamp)));
            const Float64 seconds = ticks / static_cast<Float64>(column_ticks_per_second);

            summary.left_point_area.add(left_value * seconds);
            summary.right_point_area.add(right_value * seconds);

            /// The average of this interval alone: the summary already holds the areas of other intervals.
            KahanBabuskaNeumaierSum average;
            average.add(left_value);
            average.add(right_value);

            /// Two finite values near the floating-point limit overflow when added, so their halves are added instead.
            if (std::isinf(average.get()) && std::isfinite(left_value) && std::isfinite(right_value))
            {
                average = {};
                average.add(left_value / 2);
                average.add(right_value / 2);
            }
            else
            {
                average.scale(0.5);
            }

            average.scale(seconds);
            summary.trapezoidal_area.add(average);
        }

        /// Like in Prometheus, a value that is not 0, 1 or 2 is not an error: it means the trapezoidal strategy,
        /// the default of PromQL.
        static Strategy toStrategy(Float64 value)
        {
            if (value == static_cast<Float64>(Strategy::LeftPoint))
                return Strategy::LeftPoint;
            if (value == static_cast<Float64>(Strategy::RightPoint))
                return Strategy::RightPoint;
            return Strategy::Trapezoidal;
        }
    };

    using Bucket = Samples;

    static constexpr UInt16 FORMAT_VERSION = 1;

    /// When the window is kept in a two-stacks queue instead of being added up again at every grid point.
    /// The queue starts to win at 6 buckets per window on average, and from 16 buckets per window it is twice
    /// as fast, so it is then used whatever the average is. Measured with the benchmark in
    /// `src/AggregateFunctions/examples/timeseries_to_grid_two_stack_vs_recompute.cpp`.
    static constexpr size_t AVG_POPULATED_BPW_TO_ENABLE_TWO_STACKS = 6;
    static constexpr size_t BPW_TO_FORCE_TWO_STACKS = 16;
};


/// Calculates the area under a time series on a grid; the counterpart of the PromQL function `integral`.
template <typename TimestampType_, typename ValueType_>
class AggregateFunctionTimeseriesIntegralToGrid final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesIntegralToGrid<TimestampType_, ValueType_>,
        AggregateFunctionTimeseriesIntegralToGridTraits<TimestampType_, ValueType_>>
{
public:
    using Traits = AggregateFunctionTimeseriesIntegralToGridTraits<TimestampType_, ValueType_>;
    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesIntegralToGrid, Traits>;
    using Base::Base;

    /// The strategy is one more argument after the samples, kept in the state.
    static constexpr size_t num_extra_arguments = 1;
    struct State : Base::State
    {
        /// The strategy of each grid point, as the query gives it: any number.
        AggregateFunctionTimeseriesConstantArgument strategy;
    };

    /// The names used in the error messages for the strategy.
    static constexpr AggregateFunctionTimeseriesConstantArgument::ArgumentName strategy_name{Traits::name, "strategy"};

    Aggregator createAggregator(size_t stack_size_for_two_stacks) const
    {
        return Aggregator{stack_size_for_two_stacks, Base::column_ticks_per_second};
    }

    void addExtraArguments(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** extra_columns,
        const UInt8 * flags, bool flag_value_to_include) const
    {
        data(place)->strategy.captureOrCheck(strategy_name, Base::grid_size, row_begin, row_end, *extra_columns[0], flags, flag_value_to_include);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        Base::mergeImpl(place, rhs, arena);
        data(place)->strategy.merge(strategy_name, data(rhs)->strategy);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        Base::serialize(place, buf, version);
        data(place)->strategy.serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        Base::deserialize(place, buf, version, arena);
        data(place)->strategy.deserialize(strategy_name, buf, Base::grid_size);
    }

    std::optional<Float64> getGridPointResult(const Aggregator & aggregator, ConstAggregateDataPtr place, size_t grid_index) const
    {
        const Float64 strategy_value = data(place)->strategy.at(grid_index);
        return aggregator.getResult(Base::getGridPoint(grid_index), strategy_value);
    }

private:
    static const State * data(ConstAggregateDataPtr __restrict place)
    {
        return reinterpret_cast<const State *>(place);
    }

    static State * data(AggregateDataPtr __restrict place)
    {
        return reinterpret_cast<State *>(place);
    }
};

}
