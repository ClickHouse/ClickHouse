#pragma once
#include <algorithm>
#include <cstddef>
#include <base/defines.h>

namespace DB
{

namespace detail
{

/// Narrows `[begin, end]` to the positions where the first one for which `is_before` is false can be, probing at growing distances from `begin`.
/// The probes are not clamped to the end of the range, because that is noticeably slower when the answer is close to `begin`.
template <typename Predicate>
ALWAYS_INLINE void gallop(size_t & begin, size_t & end, size_t step, Predicate && is_before)
{
    while (begin + step <= end)
    {
        const size_t probe = begin + step - 1;
        if (!is_before(probe))
        {
            end = probe;
            return;
        }

        begin = probe + 1;
        step *= 2;
    }
}

}

/// Galloping searches: cheap when the answer is close to the beginning of the range, which is the common case
/// for a cursor advancing over sorted data, and O(log n) otherwise.

/// Returns the first position in `[begin, end)` for which `is_before(position)` is false, or `end`.
/// `is_before` must be true for all positions before the answer and false for all positions from it on.
/// The first probe is at `begin + first_step - 1`: a larger step suits an answer that is known to be not very close.
template <typename Predicate>
ALWAYS_INLINE size_t gallopingPartitionPoint(size_t begin, size_t end, size_t first_step, Predicate && is_before)
{
    detail::gallop(begin, end, first_step, is_before);

    while (begin < end)
    {
        const size_t middle = begin + (end - begin) / 2;
        if (is_before(middle))
            begin = middle + 1;
        else
            end = middle;
    }

    return begin;
}

/// Returns the first position in the sorted range `[first, last)` with a value not less than `target`, or `last`.
/// `less(value, target)` compares a value of the range with `target`, as in `std::lower_bound`.
/// For cheap comparisons it is faster than `gallopingPartitionPoint`, because `std::lower_bound` is branchless for them.
template <typename T, typename Target, typename Less>
const T * gallopingLowerBound(const T * first, const T * last, const Target & target, Less less)
{
    size_t begin = 0;
    size_t end = static_cast<size_t>(last - first);
    detail::gallop(begin, end, /*step=*/ 1, [&](size_t i) { return less(first[i], target); });
    return std::lower_bound(first + begin, first + end, target, less);
}

template <typename T>
const T * gallopingLowerBound(const T * first, const T * last, const T & target)
{
    return gallopingLowerBound(first, last, target, [](const T & lhs, const T & rhs) { return lhs < rhs; });
}

}
