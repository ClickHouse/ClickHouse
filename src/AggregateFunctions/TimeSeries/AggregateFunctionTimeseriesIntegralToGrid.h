#pragma once

#include <cmath>
#include <cstddef>
#include <optional>
#include <utility>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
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

    static String getName()
    {
        return "timeSeriesIntegralToGrid";
    }

    /// The area of a part of the window and the number of samples in it. The compensation keeps the result from
    /// depending on how the two-stacks queue groups the buckets.
    /// No `unmerge`: `Float64` subtraction does not undo an addition (1e18 + 2 + 3 + 5 - 1e18 gives 0).
    struct Summary
    {
        /// The sum of the areas of the intervals in this part of the window.
        KahanBabuskaNeumaierSum area;
        /// A bridge has no samples of its own, so it never makes an empty window give a result.
        UInt64 sample_count = 0;

        void merge(const Summary & added)
        {
            area.add(added.area);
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
            /// Timeseries sample point.
            Sample sample;
            /// The end of the bucket of the sample, on the scale of the grid. It differs from the time of the sample:
            /// the bridge and the remembered sample leave the window when this bucket does.
            GridScaleTimestampType bucket_end;
        };

        /// The entries of the buckets and bridges that are in the window.
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        /// The summary has no `unmerge`.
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
                    summary.area.add(intervalArea(*previous_sample, sample));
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

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            const Summary & combined = sliding_sum.getCurrentSum();

            /// No samples in the window: Prometheus produces no output point for this grid timestamp.
            if (combined.sample_count == 0)
                return std::nullopt;

            return static_cast<ResultType>(combined.area.get());
        }

    private:
        /// The average of the two values times the seconds between the samples. As in Prometheus, NaN counts as 0
        /// and the rounding error of the average is kept, so a small value next to a large one is not lost.
        [[nodiscard]] KahanBabuskaNeumaierSum intervalArea(const Sample & left, const Sample & right) const
        {
            const Float64 left_value = std::isnan(left.value) ? 0 : left.value;
            const Float64 right_value = std::isnan(right.value) ? 0 : right.value;

            KahanBabuskaNeumaierSum average;
            average.add(left_value);
            average.add(right_value);

            /// Two finite values near the `Float64` limit overflow when added, so their halves are added instead.
            if (std::isinf(average.sum) && std::isfinite(left_value) && std::isfinite(right_value))
            {
                average = {};
                average.add(left_value / 2);
                average.add(right_value / 2);
            }
            else
            {
                average.sum /= 2;
                average.compensation /= 2;
            }

            /// Subtracted as integers: a `Float64` cannot hold a nanosecond timestamp exactly.
            const Float64 ticks = static_cast<Float64>(static_cast<Int128>(right.timestamp) - static_cast<Int128>(left.timestamp));
            const Float64 seconds = ticks / static_cast<Float64>(column_ticks_per_second);

            return {average.sum * seconds, average.compensation * seconds};
        }
    };

    using Bucket = Samples;

    static constexpr UInt16 FORMAT_VERSION = 1;

    /// Two-stacks thresholds, taken from `timeSeriesSumToGrid`. They are not measured for this function.
    static constexpr size_t AVG_POPULATED_BPW_TO_ENABLE_TWO_STACKS = 6;
    static constexpr size_t BPW_TO_FORCE_TWO_STACKS = 18;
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

    Aggregator createAggregator(size_t stack_size_for_two_stacks) const
    {
        return Aggregator{stack_size_for_two_stacks, Base::column_ticks_per_second};
    }
};

}
