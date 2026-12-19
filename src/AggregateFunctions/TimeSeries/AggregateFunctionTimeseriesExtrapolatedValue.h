#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypesDecimal.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>
#include <AggregateFunctions/TimeSeries/ITimeSeriesRateToGridStreaming.h>
#include <Common/CurrentThread.h>
#include <Common/HashTable/HashSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>

#include <optional>
#include <type_traits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
}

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

        template <typename CheckCancelled>
        void addBucket(const Bucket & bucket, CheckCancelled && check_cancelled)
        {
            bucket.forEachChunk([this, &check_cancelled](std::span<const Sample> samples)
            {
                for (const auto & [timestamp, value] : samples)
                {
                    check_cancelled();
                    if (count == 0)
                    {
                        first_timestamp = timestamp;
                        first_value = value;
                    }
                    else if constexpr (check_resets)
                    {
                        if (last_value > value)
                            resets += static_cast<Float64>(last_value);
                    }
                    last_timestamp = timestamp;
                    last_value = value;
                    ++count;
                }
            });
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

        Aggregator(GridScaleIntervalType window_, Int64 grid_ticks_per_second_, Int64 column_to_grid_multiplier_)
            : window(window_), grid_ticks_per_second(grid_ticks_per_second_), column_to_grid_multiplier(column_to_grid_multiplier_)
        {
        }

        void add(const Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            Summary summary;
            summary.addBucket(bucket, [] {});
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
        AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_>>,
    public ITimeSeriesRateToGridStreaming
{
public:
    using Traits = AggregateFunctionTimeseriesExtrapolatedValueTraits<TimestampType_, ValueType_, is_rate_, check_resets_>;

    static constexpr bool is_rate = Traits::is_rate;
    static constexpr bool check_resets = Traits::check_resets;
    using TimestampType = typename Traits::TimestampType;
    using GridScaleTimestampType = typename Traits::GridScaleTimestampType;
    using ValueType = typename Traits::ValueType;
    using Summary = typename Traits::Summary;
    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesExtrapolatedValue, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return Aggregator{Base::window, Base::grid_ticks_per_second, Base::column_to_grid_multiplier};
    }

    [[nodiscard]] StatePtr createStreamingState(Limits limits) const override
    {
        auto owner = this->weak_from_this().lock();
        if (!owner)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Streaming {} requires a shared aggregate function", Traits::getName());
        return std::make_unique<StreamingState>(std::move(owner), limits);
    }

    void resetStreamingState(ITimeSeriesRateToGridStreaming::StreamingStateBase & state) const override
    {
        auto & streaming = checkedStreamingState(state);
        streaming.pending.reset();
        /// Do not retain a large series' high-water allocation for subsequent small series.
        constexpr size_t max_retained_bytes = 64 * 1024;
        if (streaming.summaries.capacity() > max_retained_bytes / sizeof(IndexedSummary))
            streaming.summaries = VectorWithMemoryTracking<IndexedSummary>{};
        else
            streaming.summaries.clear();
        streaming.raw_samples = 0;
        streaming.phase = Phase::Ready;
    }

    void addRawSamples(
        ITimeSeriesRateToGridStreaming::StreamingStateBase & state,
        const IColumn & timestamp_column,
        const IColumn & value_column,
        size_t row_begin,
        size_t row_end,
        bool filter_stale_markers) const override
    {
        auto & streaming = checkedStreamingState(state);
        const auto previous_phase = streaming.beginUpdate();
        const auto * typed_timestamps = typeid_cast<const typename Base::TimestampColumnType *>(&timestamp_column);
        const auto * typed_values = typeid_cast<const typename Base::ValueColumnType *>(&value_column);
        if (!typed_timestamps || !typed_values)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Unexpected column types ({}, {}) for streaming {}",
                timestamp_column.getName(),
                value_column.getName(),
                Traits::getName());

        if constexpr (std::is_same_v<TimestampType, DateTime64>)
        {
            if (typed_timestamps->getScale() != Base::column_timestamp_scale)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Unexpected timestamp scale {} (expected {}) for streaming {}",
                    typed_timestamps->getScale(),
                    Base::column_timestamp_scale,
                    Traits::getName());
        }

        const auto & timestamps = typed_timestamps->getData();
        const auto & values = typed_values->getData();
        if (row_begin > row_end || row_end > timestamps.size() || row_end > values.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Invalid raw sample range [{}, {}) for streaming {} (sizes: {}, {})",
                row_begin,
                row_end,
                Traits::getName(),
                timestamps.size(),
                values.size());

        if (row_begin == row_end)
        {
            streaming.phase = previous_phase;
            return;
        }

        const size_t count = row_end - row_begin;
        if (count > streaming.limits.max_raw_samples - streaming.raw_samples)
            throw Exception(
                ErrorCodes::LIMIT_EXCEEDED,
                "Streaming {} exceeded the limit of {} raw samples per series",
                Traits::getName(), streaming.limits.max_raw_samples);
        streaming.raw_samples += count;
        if (!streaming.pending)
            streaming.pending.emplace();

        auto add_run = [&](size_t begin, size_t end)
        {
            /// Each accepted sample populates at most one bucket. When the bucket limit
            /// cannot bind, keep the raw classifier's ability to coalesce adjacent buckets.
            if (streaming.limits.max_grid_buckets >= std::min(Base::bucket_count, streaming.limits.max_raw_samples))
                Base::addSamplesToBuckets(*streaming.pending, timestamps.data(), values.data(), begin, end);
            else
                Base::addSamplesToBuckets(streaming, timestamps.data(), values.data(), begin, end);
        };

        /// Filter Prometheus stale markers BEFORE samples enter `AggregateFunctionTimeseriesSamples`
        /// deduplication, matching the SQL selector path (`fromSelector.cpp`). `compareFloats` orders
        /// NaNs by bit pattern, so deduplicating first would let stale marker `0x7ff0000000000002`
        /// beat `0x7ff0000000000001` and drop the point.
        /// Bound the work between checks even for one long sorted run or a block of only stale markers.
        while (row_begin < row_end)
        {
            CurrentThread::checkIfNotCancelled();
            const size_t block_end = row_begin + std::min(row_end - row_begin, cancellation_interval);
            size_t run_begin = row_begin;
            if constexpr (std::is_same_v<ValueType, Float64>)
            {
                if (filter_stale_markers)
                {
                    for (size_t i = row_begin; i < block_end; ++i)
                    {
                        if (isPrometheusStaleMarker(values[i])) [[unlikely]]
                        {
                            if (run_begin < i)
                                add_run(run_begin, i);
                            run_begin = i + 1;
                        }
                    }
                }
            }

            if (run_begin < block_end)
                add_run(run_begin, block_end);
            row_begin = block_end;
        }
        streaming.phase = Phase::Pending;
    }

    void finishExternalBucket(ITimeSeriesRateToGridStreaming::StreamingStateBase & state) const override
    {
        auto & streaming = checkedStreamingState(state);
        streaming.beginUpdate();
        if (streaming.pending)
        {
            CurrentThread::checkIfNotCancelled();
            auto & summaries = streaming.summaries;
            const auto chunks = streaming.pending->samples.getSortedChunks();
            CurrentThread::checkIfNotCancelled();
            /// A single internal bucket can contain every accepted sample.
            CheckCancellation check_cancelled;
            Base::forEachSampleBucket(chunks, check_cancelled, [&](size_t index, const typename Traits::Bucket & bucket)
            {
                const auto first_timestamp = bucket.first_chunk_samples.front().first;
                if (!summaries.empty() && summaries.back().second.last_timestamp >= first_timestamp)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Ordered raw PromQL rate buckets overlap at timestamps {} and {}; exact compaction is unavailable",
                        static_cast<Int64>(summaries.back().second.last_timestamp),
                        static_cast<Int64>(first_timestamp));

                /// Only the last summary can continue in the next external bucket. Append
                /// individual samples to it: regrouping reset additions changes `Float64` rounding.
                if (summaries.empty() || summaries.back().first != index)
                    summaries.emplace_back(index, Summary{});
                summaries.back().second.addBucket(bucket, check_cancelled);
            });
            streaming.pending.reset();
        }
        streaming.phase = Phase::Ready;
    }

    void insertStreamingResultInto(const ITimeSeriesRateToGridStreaming::StreamingStateBase & state, IColumn & to) const override
    {
        const auto & streaming = checkedStreamingState(state);
        if (streaming.phase != Phase::Ready)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot emit streaming {} with an unfinished external bucket or failed update",
                Traits::getName());

        CurrentThread::checkIfNotCancelled();
        auto & nullable = typeid_cast<ColumnNullable &>(typeid_cast<ColumnArray &>(to).getData());
        const bool had_null_map = nullable.hasNullMap();
        const auto checkpoint = to.getCheckpoint();
        try
        {
            typename Base::ResultWriter writer(to, Base::grid_size);
            writer.addRow();
            auto aggregator = createAggregator(0);
            Base::writeOrderedBuckets(aggregator, nullptr, writer, CheckCancellation{}, [&](auto && visit)
            {
                for (const auto & [index, summary] : streaming.summaries)
                    visit(index, summary);
            });
        }
        catch (...)
        {
            /// The writer grows offsets, values and nulls separately. A checkpoint restores
            /// all three sizes, but not the absence of a lazily materialized null map.
            to.rollback(*checkpoint);
            /// The restored prefix had no nulls. Do not rescan it or ask the mutable
            /// accessor to allocate a map if materialization itself failed.
            if (!had_null_map && nullable.hasNullMap())
                nullable.getNullMapColumnPtr() = nullptr;
            throw;
        }
    }

private:
    using IndexedSummary = std::pair<size_t, Summary>;

    static constexpr size_t cancellation_interval = 4096;

    struct CheckCancellation
    {
        size_t work = 0;

        void operator()()
        {
            if (++work % cancellation_interval == 0)
                CurrentThread::checkIfNotCancelled();
        }
    };

    using PendingSamples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType, CurrentThread::checkIfNotCancelled>;

    struct PendingBucket
    {
        PendingSamples samples;
        HashSetWithStackMemory<UInt64, DefaultHash<UInt64>, 4> new_indices;
    };

    enum class Phase : UInt8
    {
        Ready,
        Pending,
        Failed,
    };

    struct StreamingState final : ITimeSeriesRateToGridStreaming::StreamingStateBase
    {
        StreamingState(AggregateFunctionPtr owner_, Limits limits_)
            : owner(std::move(owner_)), limits(limits_)
        {
        }

        /// A failed allocation, limit check or overlap may leave partial data. Only a
        /// successful update can make the state usable again; otherwise reset is required.
        Phase beginUpdate()
        {
            if (phase == Phase::Failed)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Reset streaming {} after a failed update", Traits::getName());
            return std::exchange(phase, Phase::Failed);
        }

        PendingSamples & storageForBucket(size_t index)
        {
            /// Only the last compacted index can continue. Reject older indices before
            /// they can consume storage without being charged to the bucket budget.
            if (!summaries.empty() && index < summaries.back().first)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA, "Streaming {} received bucket {} before the last compacted bucket {}",
                    Traits::getName(), index, summaries.back().first);

            /// Unmerged parts can revisit a pending index in any order. Charge it once.
            if (summaries.empty() || index > summaries.back().first)
            {
                auto & indices = pending->new_indices;
                if (indices.size() < limits.max_grid_buckets - summaries.size())
                    indices.insert(index);
                else if (!indices.has(index))
                    throw Exception(
                        ErrorCodes::LIMIT_EXCEEDED,
                        "Streaming {} exceeded the limit of {} grid buckets per series",
                        Traits::getName(), limits.max_grid_buckets);
            }
            return pending->samples;
        }

        const AggregateFunctionPtr owner;
        const Limits limits;
        std::optional<PendingBucket> pending;
        VectorWithMemoryTracking<IndexedSummary> summaries;
        size_t raw_samples = 0;
        Phase phase = Phase::Ready;
    };

    StreamingState & checkedStreamingState(ITimeSeriesRateToGridStreaming::StreamingStateBase & state) const
    {
        auto * streaming = dynamic_cast<StreamingState *>(&state);
        if (!streaming || streaming->owner.get() != this)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected streaming state for {}", Traits::getName());
        return *streaming;
    }

    const StreamingState & checkedStreamingState(const ITimeSeriesRateToGridStreaming::StreamingStateBase & state) const
    {
        const auto * streaming = dynamic_cast<const StreamingState *>(&state);
        if (!streaming || streaming->owner.get() != this)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected streaming state for {}", Traits::getName());
        return *streaming;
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
