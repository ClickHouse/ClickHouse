#pragma once
#include <algorithm>
#include <cstddef>

namespace DB
{

/// Returns the first position in the sorted range `[first, last)` with a value not less than `target`, or `last`.
/// Galloping search: cheap when the answer is close to `first`, which is the common case for a cursor
/// advancing over dense posting lists, and O(log n) otherwise.
template <typename T>
const T * gallopingLowerBound(const T * first, const T * last, const T & target)
{
    const size_t size = static_cast<size_t>(last - first);
    if (size == 0 || *first >= target)
        return first;

    size_t bound = 1;
    while (bound < size && first[bound] < target)
        bound *= 2;

    /// first[bound / 2] < target, so the answer is in (bound / 2, bound], clamped to the range.
    return std::lower_bound(first + bound / 2 + 1, first + std::min(bound + 1, size), target);
}

}
