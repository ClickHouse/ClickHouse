#pragma once

#include <cmath>
#include <cstddef>
#include <optional>
#include <span>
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

    /// The state keeps raw samples; the aggregator's `add` gets the samples of a bucket and preaggregates them into a `Summary`.
    using Bucket = typename Samples::Bucket;
    using Sample = typename Samples::Sample;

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

    /// The struct holds a part of the window: its area under each strategy, its first and last sample, and its
    /// number of samples. All three areas are kept, because several grid points read one summary and can ask for
    /// different strategies; calculating only the ones in use was measured and saves a few percent of the time.
    /// The sums are compensated, so the result barely depends on how the two-stacks queue groups the buckets
    /// (see `merge` for the limits).
    /// No `unmerge`: a floating-point subtraction does not undo an addition (1e18 + 2 + 3 + 5 - 1e18 gives 0).
    struct Summary
    {
        /// One point of the series.
        struct Sample
        {
            TimestampType timestamp;
            Float64 value;
        };

        /// The sum of the areas of the intervals by left point strategy.
        KahanBabuskaNeumaierSum left_point_area;

        /// The sum of the areas of the intervals by right point strategy.
        KahanBabuskaNeumaierSum right_point_area;

        /// The sum of the areas of the intervals by trapezoidal strategy.
        KahanBabuskaNeumaierSum trapezoidal_area;

        /// The first and the last sample of the part. Not set while there are no samples.
        Sample first{};
        Sample last{};

        /// Zero means an empty window, which gives no result.
        UInt64 sample_count = 0;

        /// Converts a difference of two sample timestamps to seconds. It is kept in the summary, because `merge`
        /// gets nothing but the other summary.
        /// The areas are not added up in ticks and divided once at the end, because Prometheus multiplies every
        /// interval by its seconds before adding, and the rounding would differ.
        Int64 column_ticks_per_second = 0;

        /// An empty summary, which only `merge` can fill: the sliding sum starts from it.
        Summary() = default;

        /// A summary that samples can be added to.
        explicit Summary(Int64 column_ticks_per_second_)
            : column_ticks_per_second(column_ticks_per_second_)
        {
        }

        /// Adds a sample that is later than all the samples of the summary.
        void addSample(Sample sample)
        {
            if (sample_count == 0)
                first = sample;
            else
                addIntervalArea(last, sample);

            last = sample;
            ++sample_count;
        }

        /// Adds a part of the window that is next to this one in time, on either side. The interval between the
        /// two parts is counted here, so it is in the window exactly while both of its samples are.
        ///
        /// Known limits, both because the two-stacks queue adds the summaries in groups and not in the order of time:
        /// - when several values that are far larger than the rest cancel out, the same window can give two results
        ///   on two grids, and neither has to be the one of Prometheus;
        /// - with values near the largest floating-point number a group can overflow, so the result can be infinite
        ///   or NaN where the sum in the order of time is finite, or is another one of the two.
        /// `timeSeriesSumToGrid` has the same overflow limit.
        void merge(const Summary & added)
        {
            if (added.sample_count == 0)
                return;

            if (sample_count == 0)
            {
                *this = added;
                return;
            }

            /// The sliding sum guarantees that the added part is next to this one in time, but not on which side:
            /// it can be the older one.
            if (last.timestamp < added.first.timestamp)
            {
                addIntervalArea(last, added.first);
                last = added.last;
            }
            else
            {
                chassert(added.last.timestamp < first.timestamp);
                addIntervalArea(added.last, first);
                first = added.first;
            }

            left_point_area.add(added.left_point_area);
            right_point_area.add(added.right_point_area);
            trapezoidal_area.add(added.trapezoidal_area);
            sample_count += added.sample_count;
        }

    private:
        /// Adds the area of the interval between two samples to the summary, under each strategy: the height of the
        /// interval times the seconds between the samples. As in Prometheus, NaN counts as 0 and the rounding error
        /// of the average is kept, so a small value next to a large one is not lost.
        NO_SANITIZE_UNSIGNED_OVERFLOW
        void addIntervalArea(const Sample & left, const Sample & right)
        {
            const Float64 left_value = std::isnan(left.value) ? 0 : left.value;
            const Float64 right_value = std::isnan(right.value) ? 0 : right.value;

            /// Subtracted as integers: a floating-point number cannot hold a nanosecond timestamp exactly. The samples
            /// are in the order of time, so the unsigned difference is exact for any two timestamps. It wraps around
            /// on purpose when the left timestamp is negative, which is a time before 1970.
            chassert(left.timestamp <= right.timestamp);
            chassert(column_ticks_per_second > 0);
            const Float64 ticks = static_cast<Float64>(
                static_cast<UInt64>(static_cast<Int64>(right.timestamp)) - static_cast<UInt64>(static_cast<Int64>(left.timestamp)));
            const Float64 seconds = ticks / static_cast<Float64>(column_ticks_per_second);

            left_point_area.add(left_value * seconds);
            right_point_area.add(right_value * seconds);

            /// The average of this interval alone: the summary already holds the areas of other intervals.
            KahanBabuskaNeumaierSum average;
            average.add(left_value);
            average.add(right_value);

            if (std::isinf(average.get()) && std::isfinite(left_value) && std::isfinite(right_value)) [[unlikely]]
            {
                /// Two finite values near the floating-point limit overflow, add their halves instead.
                average = {};
                average.add(left_value / 2);
                average.add(right_value / 2);
            }
            else
            {
                average.scale(0.5);
            }

            average.scale(seconds);
            trapezoidal_area.add(average);
        }
    };

    /// Window aggregator for the integral: one summary per bucket in the sliding sum.
    struct Aggregator
    {
        /// The summaries of the buckets that are in the window.
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        static_assert(!decltype(sliding_sum)::is_invertible);

        /// Converts a difference of two sample timestamps to seconds.
        const Int64 column_ticks_per_second;

        Aggregator(size_t stack_size, Int64 column_ticks_per_second_)
            : sliding_sum(stack_size)
            , column_ticks_per_second(column_ticks_per_second_)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            Summary bucket_summary{column_ticks_per_second};

            bucket.forEachChunk([&bucket_summary](std::span<const Sample> samples)
            {
                for (const auto & [timestamp, value] : samples)
                    bucket_summary.addSample({timestamp, static_cast<Float64>(value)});
            });

            if (bucket_summary.sample_count == 0)
                return;

            sliding_sum.add(std::move(bucket_summary), bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            sliding_sum.removeBefore(cut_off);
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

    static constexpr UInt16 FORMAT_VERSION = 2;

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
