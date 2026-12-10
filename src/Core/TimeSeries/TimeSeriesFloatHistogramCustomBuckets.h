#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>

#include <span>


namespace DB
{

/// The operations of TimeSeriesHistogramAccumulator on custom buckets: the buckets are the positive ones, the only ones such a
/// histogram has, with the upper bounds `custom_values`.
namespace TimeSeriesFloatHistogramCustomBuckets
{
    /// The buckets of one side of a histogram read in place.
    using BucketsRef = TimeSeriesHistogramBucketPairs<Float64>;

    /// Whether `lhs` and `rhs` are the same bounds.
    bool boundsMatch(std::span<const Float64> lhs, std::span<const Float64> rhs);

    /// The bounds both `lhs` and `rhs` have.
    VectorWithMemoryTracking<Float64> intersectBounds(std::span<const Float64> lhs, std::span<const Float64> rhs);

    /// Writes to `result_counts` the counts of `buckets` with the bounds `bounds` plus `added` with the bounds `added_bounds`, or
    /// minus it if `subtract`, both mapped to the buckets of `intersected_bounds`. `result_counts` has a count per bucket of
    /// `intersected_bounds`, the empty ones included: one per bound and one more for the bucket up to +Inf. It must not overlap
    /// the counts of `buckets` and `added`. `compensations` are the compensation terms of `buckets`, null for a plain sum. With
    /// them the counts are summed by Kahan-Babuska-Neumaier, `added_compensations` are the terms of `added`, empty if it has none,
    /// and `compensations` gets the terms of the result, one per count.
    void addWithMismatchedBounds(
        bool subtract,
        const BucketsRef & buckets,
        VectorWithMemoryTracking<Float64> * compensations,
        std::span<const Float64> bounds,
        const BucketsRef & added,
        std::span<const Float64> added_compensations,
        std::span<const Float64> added_bounds,
        std::span<const Float64> intersected_bounds,
        std::span<Float64> result_counts);

    /// Whether the count up to some bound both `current` with the bounds `current_bounds` and `previous` with the bounds
    /// `previous_bounds` have decreased.
    bool detectResetWithMismatchedBounds(
        const BucketsRef & current,
        std::span<const Float64> current_bounds,
        const BucketsRef & previous,
        std::span<const Float64> previous_bounds);
}

}
