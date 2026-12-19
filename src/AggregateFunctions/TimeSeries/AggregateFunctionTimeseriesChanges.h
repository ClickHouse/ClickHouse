#pragma once

#include <cstddef>
#include <cstring>

#include <base/bit_cast.h>

#include <DataTypes/DataTypesDecimal.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>

#include <optional>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>


namespace DB
{

template <typename TimestampType_, typename ValueType_, bool is_resets_>
struct AggregateFunctionTimeseriesChangesTraits
{
    static constexpr bool is_resets = is_resets_;
    using GridScaleTimestampType = DateTime64;
    using ValueType = ValueType_;
    using TimestampType = TimestampType_;
    using ResultType = UInt64;

    static String getName()
    {
        return is_resets ? "timeSeriesResetsToGrid" : "timeSeriesChangesToGrid";
    }

    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;

    /// The state keeps raw samples; the aggregator's `add` gets the samples of a bucket and preaggregates them into a `Summary`.
    using Bucket = typename Samples::Bucket;
    using Sample = typename Samples::Sample;

    using GridBucketHistograms = void;

    /// Per-bucket summary for changes/resets and, once combined over a window, the window summary too: the first
    /// and last value, the sample count, and the transition count. `merge` adds a summary at the back of the window
    /// and `unmerge` drops one from the front, each accounting for the transition across the boundary between
    /// adjacent buckets, so a window's transition count is maintained incrementally in O(1).
    struct Summary
    {
        ValueType first_value = 0;
        ValueType last_value = 0;
        UInt64 count = 0;
        UInt64 changes = 0;

        /// Whether the transition prev -> curr is counted: a decrease for resets, or a bitwise value change for changes.
        static bool isCounted(ValueType prev, ValueType curr)
        {
            if constexpr (is_resets)
                return curr < prev;
            else
                return bit_cast<UInt64>(curr) != bit_cast<UInt64>(prev);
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
            if (isCounted(last_value, added.first_value))
                ++changes;      /// transition across the bucket boundary
            changes += added.changes;
            last_value = added.last_value;
            count += added.count;
        }

        void unmerge(const Summary & leaving, const Summary * new_first)
        {
            changes -= leaving.changes;
            count -= leaving.count;
            if (new_first)
            {
                if (isCounted(leaving.last_value, new_first->first_value))
                    --changes;      /// drop the transition across the boundary
                first_value = new_first->first_value;   /// the window's first value is now the new front's
            }
        }
    };

    /// Sliding aggregator for changes/resets: preaggregates each bucket into a `Summary` and keeps the
    /// window's summary in a `SlidingSum`. `Summary` is invertible, so the window is maintained with a single
    /// running sum in O(1) per bucket.
    struct Aggregator
    {
        AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;

        /// `Summary::merge` is order-dependent (not commutative), so it must take the invertible running-sum path,
        /// not the two-stacks path which combines values out of time order.
        static_assert(decltype(sliding_sum)::is_invertible);

        void add(const Bucket & bucket, GridScaleTimestampType bucket_end_timestamp)
        {
            /// Preaggregate the bucket's samples (`forEachChunk` visits them in ascending timestamp order) into a per-bucket summary.
            Summary summary;
            bucket.forEachChunk([&summary](std::span<const Sample> samples)
            {
                for (const auto & sample : samples)
                {
                    const ValueType value = sample.second;
                    if (summary.count == 0)
                        summary.first_value = value;
                    else if (Summary::isCounted(summary.last_value, value))
                        ++summary.changes;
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

        [[nodiscard]] std::optional<ResultType> getResult(GridScaleTimestampType /*grid_timestamp*/) const
        {
            const Summary combined = sliding_sum.getCurrentSum();
            if (combined.count == 0)
                return std::nullopt;
            return combined.changes;
        }
    };

    static constexpr UInt16 FORMAT_VERSION = 5;
};


template <typename TimestampType_, typename ValueType_, bool is_resets_>
class AggregateFunctionTimeseriesChanges final :
    public AggregateFunctionTimeseriesBase<
        AggregateFunctionTimeseriesChanges<TimestampType_, ValueType_, is_resets_>,
        AggregateFunctionTimeseriesChangesTraits<TimestampType_, ValueType_, is_resets_>>
{
public:
    using Traits = AggregateFunctionTimeseriesChangesTraits<TimestampType_, ValueType_, is_resets_>;

    static constexpr bool is_resets = Traits::is_resets;

    using Aggregator = typename Traits::Aggregator;

    using Base = AggregateFunctionTimeseriesBase<AggregateFunctionTimeseriesChanges, Traits>;
    using Base::Base;

    Aggregator createAggregator(size_t /* stack_size_for_two_stacks */) const
    {
        return {};
    }
};

/// Each SQL function as a template with its is_resets variant baked in, so registration names the
/// function directly.
template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesChangesToGrid = AggregateFunctionTimeseriesChanges<TimestampType, ValueType, false>;

template <typename TimestampType, typename ValueType>
using AggregateFunctionTimeseriesResetsToGrid = AggregateFunctionTimeseriesChanges<TimestampType, ValueType, true>;

}
