#pragma once

#include <cstddef>
#include <optional>
#include <type_traits>
#include <utility>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>
#include <AggregateFunctions/TimeSeries/KahanBabuskaNeumaierMean.h>
#include <AggregateFunctions/TimeSeries/KahanBabuskaNeumaierSum.h>


namespace DB
{

/// Traits for `timeSeriesSumToGrid` and `timeSeriesAvgToGrid`, the ClickHouse counterparts of PromQL's
/// `sum_over_time` and `avg_over_time`. The first keeps a compensated sum per window (in the generic
/// `AggregateFunctionTimeseriesSlidingSum` container) and the second keeps a compensated mean per window.
template <typename TimestampType_, typename ValueType_, bool is_avg_>
struct AggregateFunctionTimeseriesCompensatedSumTraits
{
    static constexpr bool is_avg = is_avg_;
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;

    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;

    /// The state keeps raw samples; the aggregator's `add` gets the samples of a bucket and preaggregates them into a `Summary`.
    using Bucket = typename Samples::Bucket;
    using Sample = typename Samples::Sample;

    using ResultType = Float64;

    static String getName()
    {
        return is_avg ? "timeSeriesAvgToGrid" : "timeSeriesSumToGrid";
    }

    /// Float64 sum with Kahan-Babuska-Neumaier compensation and a sample count. Without compensation a plain sum
    /// would swallow small samples next to a large one, and its rounding would depend on how the two-stacks queue
    /// groups the buckets. No `unmerge`: Float64 subtraction does not undo an addition (1e18 + 2 + 3 + 5 - 1e18 gives 0).
    struct SumSummary
    {
        KahanBabuskaNeumaierSum sum;
        UInt64 count = 0;

        void add(TimestampType /*timestamp*/, ValueType value)
        {
            sum.add(static_cast<Float64>(value));
            ++count;
        }

        void merge(const SumSummary & added)
        {
            sum.add(added.sum);
            count += added.count;
        }

        [[nodiscard]] UInt64 getCount() const { return count; }

        [[nodiscard]] ResultType getResult() const { return sum.get(); }
    };

    /// The mean of the samples, kept as a mean because their sum may overflow where the mean does not.
    /// Compensated and without `unmerge`, like `SumSummary`.
    struct MeanSummary
    {
        KahanBabuskaNeumaierMean mean;

        void add(TimestampType /*timestamp*/, ValueType value) { mean.add(static_cast<Float64>(value)); }

        void merge(const MeanSummary & added) { mean.merge(added.mean); }

        [[nodiscard]] UInt64 getCount() const { return mean.getCount(); }

        [[nodiscard]] ResultType getResult() const { return mean.get(); }
    };

    using Summary = std::conditional_t<is_avg, MeanSummary, SumSummary>;

    struct Aggregator
    {
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        static_assert(!decltype(sliding_sum)::is_invertible);

        explicit Aggregator(size_t stack_size)
            : sliding_sum(stack_size)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            Summary summary;
            bucket.forEachChunk([&summary](std::span<const Sample> samples)
            {
                for (const auto & [timestamp, value] : samples)
                    summary.add(timestamp, value);
            });

            if (summary.getCount() == 0)
                return;
            sliding_sum.add(std::move(summary), bucket_end_timestamp);
        }

        void removeBefore(GridScaleTimestampType cut_off)
        {
            sliding_sum.removeBefore(cut_off);
        }

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            const Summary combined = sliding_sum.getCurrentSum();

            /// No samples in the window: Prometheus produces no output point for this grid timestamp.
            if (combined.getCount() == 0)
                return std::nullopt;
            return combined.getResult();
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 3;

    /// Two-stacks thresholds, measured by the `timeseries_to_grid_two_stack_vs_recompute` example:
    /// two-stacks first wins at 6 buckets per window and is 2x faster from 18.
    static constexpr size_t AVG_POPULATED_BPW_TO_ENABLE_TWO_STACKS = 6;
    static constexpr size_t BPW_TO_FORCE_TWO_STACKS = 18;
};


/// Calculates the sum (`is_avg_` = false) or the average (`is_avg_` = true) of time series values on a grid;
/// the counterparts of PromQL's `sum_over_time` and `avg_over_time`.
template <typename TimestampType_, typename ValueType_, bool is_avg_>
class AggregateFunctionTimeseriesCompensatedSum final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesCompensatedSum<TimestampType_, ValueType_, is_avg_>,
        AggregateFunctionTimeseriesCompensatedSumTraits<TimestampType_, ValueType_, is_avg_>>
{
public:
    using Traits = AggregateFunctionTimeseriesCompensatedSumTraits<TimestampType_, ValueType_, is_avg_>;
    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesCompensatedSum, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t stack_size_for_two_stacks) const
    {
        return Aggregator{stack_size_for_two_stacks};
    }
};

/// Each SQL function as a template with its is_avg variant baked in, so registration names the
/// function directly.
template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesSumToGrid = AggregateFunctionTimeseriesCompensatedSum<TimestampType, ValueType, /* is_avg_ = */ false>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesAvgToGrid = AggregateFunctionTimeseriesCompensatedSum<TimestampType, ValueType, /* is_avg_ = */ true>;

}
