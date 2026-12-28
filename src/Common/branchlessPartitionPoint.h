#pragma once

#include <cstddef>

namespace DB
{

/// The number of leading elements for which `is_below` holds. The elements must be partitioned by it, as for `std::partition_point`.
/// The number of steps depends only on `size`, and the steps have no unpredictable branches.
template <typename T, typename IsBelow>
size_t branchlessPartitionPoint(const T * elements, size_t size, IsBelow && is_below)
{
    size_t begin = 0;
    size_t length = size;
    while (length > 1)
    {
        const size_t half = length / 2;
        begin = is_below(elements[begin + half - 1]) ? begin + half : begin;
        length -= half;
    }
    if (length)
        begin += is_below(elements[begin]);
    return begin;
}

}
