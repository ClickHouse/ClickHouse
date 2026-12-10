#include <Core/TimeSeries/TimeSeriesFloatHistogramCustomBuckets.h>

#include <Core/TimeSeries/KahanBabuskaNeumaierSum.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <base/defines.h>

#include <algorithm>
#include <limits>
#include <utility>


namespace DB
{

namespace
{
    namespace Bounds = TimeSeriesHistogramBuckets;
    using BucketsRef = TimeSeriesFloatHistogramCustomBuckets::BucketsRef;

    /// The sum of the counts of the buckets of `buckets` with the bounds `bounds` from position `pos` on up to `bound`; `pos` is moved
    /// past them.
    Float64 rollupSumForBound(const BucketsRef & buckets, size_t & pos, std::span<const Float64> bounds, Float64 bound)
    {
        Float64 sum = 0;
        for (; (pos != buckets.size()) && (Bounds::getCustomBound(buckets.indexes[pos], bounds) <= bound); ++pos)
            sum += buckets.counts[pos];
        return sum;
    }
}


bool TimeSeriesFloatHistogramCustomBuckets::boundsMatch(std::span<const Float64> lhs, std::span<const Float64> rhs)
{
    /// By value: NaN bounds are rejected on insert, as by Prometheus.
    return std::ranges::equal(lhs, rhs);
}

VectorWithMemoryTracking<Float64> TimeSeriesFloatHistogramCustomBuckets::intersectBounds(
    std::span<const Float64> lhs, std::span<const Float64> rhs)
{
    VectorWithMemoryTracking<Float64> result;
    size_t i = 0;
    size_t j = 0;
    while ((i != lhs.size()) && (j != rhs.size()))
    {
        if (lhs[i] == rhs[j])
        {
            result.push_back(lhs[i]);
            ++i;
            ++j;
        }
        else if (lhs[i] < rhs[j])
            ++i;
        else
            ++j;
    }
    return result;
}

void TimeSeriesFloatHistogramCustomBuckets::addWithMismatchedBounds(
    bool subtract,
    const BucketsRef & buckets,
    VectorWithMemoryTracking<Float64> * compensations,
    std::span<const Float64> bounds,
    const BucketsRef & added,
    std::span<const Float64> added_compensations,
    std::span<const Float64> added_bounds,
    std::span<const Float64> intersected_bounds,
    std::span<Float64> result_counts)
{
    const bool compensated = compensations != nullptr;
    /// Only a plain sum is subtracted from, and only a sum with compensation terms takes the terms of its operand.
    chassert(compensated ? !subtract : added_compensations.empty());

    chassert(result_counts.size() == intersected_bounds.size() + 1);
    std::ranges::fill(result_counts, 0.0);
    VectorWithMemoryTracking<Float64> count_compensations(compensated ? result_counts.size() : 0, 0.0);

    /// `add_compensation(i, target)` adds the compensation term of bucket `i` of `source` to the target bucket, if there is one.
    const auto map_buckets = [&](const BucketsRef & source, std::span<const Float64> source_bounds, bool negate, const auto & add_compensation)
    {
        size_t intersected_index = 0;
        for (size_t i = 0; i != source.size(); ++i)
        {
            const Int32 index = source.indexes[i];
            /// The last bucket goes up to +Inf, as does a bucket without a bound of its own.
            size_t target = intersected_bounds.size();
            if ((index >= 0) && (static_cast<size_t>(index) < source_bounds.size()))
            {
                const Float64 source_bound = source_bounds[index];
                for (; intersected_index != intersected_bounds.size(); ++intersected_index)
                {
                    if (intersected_bounds[intersected_index] >= source_bound)
                    {
                        target = intersected_index;
                        break;
                    }
                }
            }
            const Float64 count = negate ? -source.counts[i] : source.counts[i];
            result_counts[target] = compensated
                ? timeSeriesKahanAdd(count, result_counts[target], count_compensations[target])
                : result_counts[target] + count;
            add_compensation(i, target);
        }
    };

    map_buckets(buckets, bounds, /* negate = */ false, [&](size_t i, size_t target)
    {
        if (compensated)
            result_counts[target] = timeSeriesKahanAdd((*compensations)[i], result_counts[target], count_compensations[target]);
    });
    map_buckets(added, added_bounds, subtract, [&](size_t i, size_t target)
    {
        if (!added_compensations.empty() && (added_compensations[i] != 0))
            result_counts[target] = timeSeriesKahanAdd(added_compensations[i], result_counts[target], count_compensations[target]);
    });

    if (compensated)
        *compensations = std::move(count_compensations);
}

bool TimeSeriesFloatHistogramCustomBuckets::detectResetWithMismatchedBounds(
    const BucketsRef & current,
    std::span<const Float64> current_bounds,
    const BucketsRef & previous,
    std::span<const Float64> previous_bounds)
{
    const auto bound_at = [](std::span<const Float64> bounds, size_t index)
    {
        return (index < bounds.size()) ? bounds[index] : std::numeric_limits<Float64>::infinity();
    };

    /// The positions of the first buckets not summed yet.
    size_t current_pos = 0;
    size_t previous_pos = 0;

    size_t current_index = 0;
    size_t previous_index = 0;
    while ((current_index <= current_bounds.size()) && (previous_index <= previous_bounds.size()))
    {
        const Float64 current_bound = bound_at(current_bounds, current_index);
        const Float64 previous_bound = bound_at(previous_bounds, previous_index);
        if (current_bound == previous_bound)
        {
            const Float64 current_sum = rollupSumForBound(current, current_pos, current_bounds, current_bound);
            const Float64 previous_sum = rollupSumForBound(previous, previous_pos, previous_bounds, current_bound);
            if (current_sum < previous_sum)
                return true;
            ++current_index;
            ++previous_index;
        }
        else if (current_bound < previous_bound)
            ++current_index;
        else
            ++previous_index;
    }
    return false;
}

}
