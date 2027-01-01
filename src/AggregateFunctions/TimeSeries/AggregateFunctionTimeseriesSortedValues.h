#pragma once

#include <algorithm>
#include <cstddef>
#include <utility>

#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/sort.h>
#include <base/types.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The values of one bucket, or of the whole window, sorted by `less`: the `Summary` of the aggregate functions reading
/// their result from the sorted values of the window (`timeSeriesQuantileToGrid`, `timeSeriesMadToGrid`).
/// Merging two summaries is a merge of two sorted runs, and a merged summary can be taken out again by a pass over both
/// sorted runs, so the `SlidingSum` keeps one running summary of the window and the result is read from it without sorting.
/// A window with many times more values than a bucket is not compared value by value: both operations find the place of each value
/// of the bucket with a binary search and move the values between two places as one block.
template <typename ValueType>
struct AggregateFunctionTimeseriesSortedValues
{
    VectorWithMemoryTracking<ValueType> values;

    /// The order of the values: NaN samples are kept and ordered before every real value, like in Prometheus.
    /// It is a strict weak ordering (all NaNs are equivalent), which plain `<` on floats is not.
    /// `lhs >= rhs` is false for a NaN `lhs`, so only `rhs` needs a NaN check.
    static bool less(ValueType lhs, ValueType rhs) { return !isNaN(rhs) && !(lhs >= rhs); }

    /// Adds values in any order.
    void add(VectorWithMemoryTracking<ValueType> && new_values)
    {
        ::sort(new_values.begin(), new_values.end(), less);
        if (values.empty())
        {
            values = std::move(new_values);
            return;
        }

        const size_t old_size = values.size();
        values.insert(values.end(), new_values.begin(), new_values.end());
        std::inplace_merge(values.begin(), values.begin() + old_size, values.end(), less);
    }

    void merge(const AggregateFunctionTimeseriesSortedValues & other)
    {
        if (other.values.empty())
            return;

        if (isMuchLargerThan(other))
        {
            mergeByBlocks(other);
            return;
        }

        const size_t old_size = values.size();
        values.insert(values.end(), other.values.begin(), other.values.end());
        std::inplace_merge(values.begin(), values.begin() + old_size, values.end(), less);
    }

    /// Removes the values of `leaving`, which was merged before: every value of `leaving` drops one equivalent value.
    void unmerge(const AggregateFunctionTimeseriesSortedValues & leaving, const AggregateFunctionTimeseriesSortedValues * /*new_first*/)
    {
        if (isMuchLargerThan(leaving))
        {
            unmergeByBlocks(leaving);
            return;
        }

        size_t kept = 0;
        size_t leaving_index = 0;
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (leaving_index < leaving.values.size() && !less(values[i], leaving.values[leaving_index]))
            {
                ++leaving_index;
                continue;
            }
            values[kept] = values[i];
            ++kept;
        }

        if (leaving_index != leaving.values.size())
            throwValuesWereNotAdded();

        values.resize(kept);
    }

private:
    /// Moving blocks of values is faster than comparing every value from this ratio of the sizes.
    static constexpr size_t MIN_SIZE_RATIO_TO_MOVE_BLOCKS = 48;

    [[nodiscard]] bool isMuchLargerThan(const AggregateFunctionTimeseriesSortedValues & other) const
    {
        return values.size() / MIN_SIZE_RATIO_TO_MOVE_BLOCKS >= other.values.size();
    }

    /// Goes from the largest value to the smallest one, so every block moves right once, to its final position.
    void mergeByBlocks(const AggregateFunctionTimeseriesSortedValues & other)
    {
        size_t block_end = values.size();
        values.resize(block_end + other.values.size());
        const auto begin = values.begin();

        for (size_t i = other.values.size(); i > 0; --i)
        {
            const ValueType value = other.values[i - 1];
            /// The new value goes after the values equivalent to it, like in `std::inplace_merge`.
            auto block = begin + block_end;
            if (block != begin && less(value, *(block - 1)))
                block = std::upper_bound(begin, block - 1, value, less);
            std::copy_backward(block, begin + block_end, begin + block_end + i);
            block_end = block - begin;
            values[block_end + i - 1] = value;
        }
    }

    void unmergeByBlocks(const AggregateFunctionTimeseriesSortedValues & leaving)
    {
        auto block = values.begin();
        auto kept_end = values.begin();

        auto keep_until = [&](auto block_end)
        {
            /// Nothing is dropped before the first block, so it stays in place.
            kept_end = (kept_end == block) ? block_end : std::copy(block, block_end, kept_end);
        };

        for (const ValueType value : leaving.values)
        {
            /// The first of the equivalent values is dropped, like in `unmerge`.
            auto dropped = block;
            if (dropped != values.end() && less(*dropped, value))
                dropped = std::lower_bound(dropped + 1, values.end(), value, less);
            if (dropped == values.end())
                throwValuesWereNotAdded();

            keep_until(dropped);
            block = dropped + 1;
        }
        keep_until(values.end());
        values.erase(kept_end, values.end());
    }

    [[noreturn]] static void throwValuesWereNotAdded()
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove values from the sorted values of a time series window: they were not added");
    }
};

}
