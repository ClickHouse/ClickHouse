#pragma once

#include <algorithm>
#include <initializer_list>
#include <limits>
#include <optional>
#include <span>

#include <base/defines.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>

#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSamples.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSlidingSum.h>


namespace DB
{

/// The histogram samples of the windows of a counter (`rate`, `increase`), by their records, which stay where they are in the state
/// while its grid is computed. A `Summary` per grid bucket, merged per grid point in time order: it is neither invertible (the
/// lowest schema of a window rises when grid buckets leave, and a reduced resolution can't be restored) nor commutative, as the
/// two-stacks path of the sliding sum requires.
template <typename TimestampType>
class AggregateFunctionTimeseriesHistogramCounterWindow
{
public:
    using GridScaleTimestampType = DateTime64;
    using GridBucket = AggregateFunctionTimeseriesHistogramSamples<TimestampType>;
    using Record = TimeSeriesHistogramRecord;

    /// The kind of buckets of a set of samples, as bits: `Mixed` has both.
    enum class BucketKind : UInt8
    {
        None = 0,
        Exponential = 1,
        Custom = 2,
        Mixed = Exponential | Custom,
    };

    static BucketKind bucketKind(Int8 schema)
    {
        return TimeSeriesHistogramBuckets::isCustomBuckets(schema) ? BucketKind::Custom : BucketKind::Exponential;
    }

    /// The kind of buckets of the union of sets of samples of the kinds `kinds`.
    static BucketKind combine(std::initializer_list<BucketKind> kinds)
    {
        UInt8 result = 0;
        for (const BucketKind kind : kinds)
            result |= static_cast<UInt8>(kind);
        return static_cast<BucketKind>(result);
    }

    /// The histogram samples of a grid bucket or of a window: the first, the second and the last one, how many there are, the schemas
    /// and the kinds of buckets Prometheus checks for the rate of histograms, and the counter resets: the samples followed by a
    /// reset, in time order, the first one being the first sample if `first_pair_resets`.
    struct Summary
    {
        UInt64 count = 0;
        TimestampType first_timestamp{};
        TimestampType last_timestamp{};
        const Record * first_sample = nullptr;
        const Record * second_sample = nullptr;
        const Record * last_sample = nullptr;
        Int8 first_schema = 0;
        Int8 min_schema_after_first = std::numeric_limits<Int8>::max();
        /// The kind of buckets of the samples after the first one.
        BucketKind bucket_kind_after_first = BucketKind::None;
        bool first_pair_resets = false;
        /// Whether the first sample resets after the last sample of the previous grid bucket with histograms.
        bool resets_after_previous = false;
        VectorWithMemoryTracking<const Record *> samples_before_resets;

        /// Appends the samples of `next`, which follow these ones in time.
        void merge(const Summary & next)
        {
            if (next.count == 0)
                return;
            if (count == 0)
            {
                *this = next;
                return;
            }
            if (count == 1)
            {
                second_sample = next.first_sample;
                first_pair_resets = next.resets_after_previous;
            }
            min_schema_after_first = std::min({min_schema_after_first, next.first_schema, next.min_schema_after_first});
            bucket_kind_after_first = combine({bucket_kind_after_first, bucketKind(next.first_schema), next.bucket_kind_after_first});
            if (next.resets_after_previous)
                samples_before_resets.push_back(last_sample);
            samples_before_resets.insert(
                samples_before_resets.end(), next.samples_before_resets.begin(), next.samples_before_resets.end());
            last_timestamp = next.last_timestamp;
            last_sample = next.last_sample;
            count += next.count;
        }
    };

    /// Adds the samples of `grid_bucket`, the next one in time, which ends at `bucket_end_timestamp`.
    void add(const GridBucket & grid_bucket, GridScaleTimestampType bucket_end_timestamp)
    {
        Summary summary;
        grid_bucket.forEachSample([&](const Record & sample)
        {
            const Int8 schema = sample.schema;
            if (summary.count == 0)
            {
                summary.first_timestamp = static_cast<TimestampType>(sample.timestamp);
                summary.first_sample = &sample;
                summary.first_schema = schema;
                summary.resets_after_previous
                    = previous_sample && TimeSeriesHistogramAccumulator::detectResetForQuery(*previous_sample, sample);
            }
            else
            {
                if (summary.count == 1)
                    summary.second_sample = &sample;
                summary.min_schema_after_first = std::min(summary.min_schema_after_first, schema);
                summary.bucket_kind_after_first = combine({summary.bucket_kind_after_first, bucketKind(schema)});
                const bool reset = TimeSeriesHistogramAccumulator::detectResetForQuery(*previous_sample, sample);
                if (summary.count == 1)
                    summary.first_pair_resets = reset;
                if (reset)
                    summary.samples_before_resets.push_back(previous_sample);
            }
            summary.last_timestamp = static_cast<TimestampType>(sample.timestamp);
            summary.last_sample = &sample;
            ++summary.count;
            previous_sample = &sample;
        });

        if (summary.count != 0)
            sliding_sum.add(std::move(summary), bucket_end_timestamp);
    }

    void removeBefore(GridScaleTimestampType cut_off) { sliding_sum.removeBefore(cut_off); }

    [[nodiscard]] const Summary & window() const { return sliding_sum.getCurrentSum(); }

    /// The difference of the last and the first sample of `window` with the samples before the counter resets added back, as
    /// Prometheus computes the rate of a counter of histograms; null where Prometheus drops the window: exponential and custom
    /// buckets mixed. The result is valid until the next call.
    TimeSeriesHistogramAccumulator * difference(const Summary & window)
    {
        /// A counter whose first two samples reset starts from an empty histogram with the layout of the second one instead of the
        /// first one, whose layout doesn't matter then.
        const bool first_replaced = window.first_pair_resets;
        const BucketKind start_bucket_kind = bucketKind(first_replaced ? window.second_sample->schema : window.first_schema);
        /// Every sample after the first one, the last one included, has the kind of buckets of the start and takes part in the schema.
        if (window.bucket_kind_after_first != start_bucket_kind)
            return nullptr;

        const Int8 min_schema
            = first_replaced ? window.min_schema_after_first : std::min(window.first_schema, window.min_schema_after_first);

        /// The reset of the first two samples is accounted for by the empty start, which records it as the first reset.
        chassert(!first_replaced || !window.samples_before_resets.empty());
        const std::span<const Record * const> added_samples
            = std::span<const Record * const>(window.samples_before_resets).subspan(first_replaced ? 1 : 0);

        result.assign(*window.last_sample);
        result.reduceResolution(min_schema);
        if (first_replaced)
            result.subtractEmptyLike(*window.second_sample);
        else
            result.subtract(*window.first_sample);
        for (const Record * const sample : added_samples)
            result.add(*sample);

        result.setCounterResetHint(TimeSeriesHistogramCounterResetHint::Gauge);
        result.compact();
        return &result;
    }

    /// Prometheus extrapolates a counter's zero point from the count of the first sample, the replaced one too.
    static Float64 firstValue(const Summary & window) { return window.first_sample->count; }

    static Float64 differenceValue(const TimeSeriesHistogramAccumulator & difference) { return difference.get().count; }
    static void scale(TimeSeriesHistogramAccumulator & difference, Float64 factor) { difference.multiply(factor); }

private:
    AggregateFunctionTimeseriesSlidingSum<Summary> sliding_sum;
    /// The last sample of the previous grid bucket with histograms.
    const Record * previous_sample = nullptr;
    TimeSeriesHistogramAccumulator result;
};

}
