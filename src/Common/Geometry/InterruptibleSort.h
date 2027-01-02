#pragma once

#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <bit>

namespace DB::Geo
{

/** Sorts a range as `std::sort` does, and looks at the query while a large range is being sorted:
  * the sort of the nodes of lines with millions of crossings takes seconds.
  *
  * A call of `checkInterrupt` in the comparison is not the way: the comparison is called tens of times for an element,
  * the call costs about as much as a simple comparison, and a comparison with it is no longer inlined into the sort
  * (the sort of the nodes took a half more time with it). So a large range is divided around pivots, as quicksort
  * does it, with a look at the query after every pass, until the parts are small enough for `std::sort` without a look.
  * A range that is not large is sorted by `std::sort` alone.
  *
  * The comparison must be a strict weak ordering. Elements that are equivalent can come out in another order
  * than from `std::sort`, as they can from another implementation of `std::sort`.
  */

/// `std::partition` with a look at the query: one pass over tens of millions of elements is tenths of a second.
/// The elements are swapped as `std::partition` swaps them, and a swap is done when the query is looked at,
/// so the range is the same elements in another order if the look throws.
template <typename Iterator, typename Predicate>
Iterator interruptiblePartition(Iterator first, Iterator last, Predicate predicate)
{
    size_t step = 0;
    while (true)
    {
        while (true)
        {
            if (first == last)
                return first;
            if (!predicate(*first))
                break;
            ++first;
            checkInterruptAtStep(step);
            ++step;
        }
        do
        {
            checkInterruptAtStep(step);
            ++step;
            --last;
            if (first == last)
                return first;
        } while (!predicate(*last));
        std::iter_swap(first, last);
        ++first;
    }
}

template <typename Iterator, typename Less>
void interruptibleSort(Iterator begin, Iterator end, Less less)
{
    /// `std::sort` of a part of this size takes about a millisecond.
    constexpr ptrdiff_t max_part_size = 1 << 15;

    /// The median of three elements divides badly again and again only for special orders of the elements.
    /// Then the rest is left to `std::sort`, which has its own protection from them.
    int passes_left = 2 * std::bit_width(static_cast<size_t>(end - begin));

    while (end - begin > max_part_size && passes_left > 0)
    {
        --passes_left;

        const ptrdiff_t size = end - begin;
        const auto & a = *(begin + size / 4);
        const auto & b = *(begin + size / 2);
        const auto & c = *(begin + size / 4 * 3);
        /// A copy: the elements are moved.
        const auto pivot = less(a, b) ? (less(b, c) ? b : (less(a, c) ? c : a)) : (less(a, c) ? a : (less(b, c) ? c : b));

        const Iterator less_end = interruptiblePartition(begin, end, [&](const auto & element) { return less(element, pivot); });
        Iterator equal_end = less_end;
        /// If nothing is less than the pivot, the elements that are equivalent to it go first, and they are in their
        /// places: the pivot is one of them, so the range gets smaller in any case.
        if (less_end == begin)
            equal_end = interruptiblePartition(begin, end, [&](const auto & element) { return !less(pivot, element); });
        checkInterrupt(static_cast<size_t>(size));

        /// The smaller part by recursion, so that its depth is at most the logarithm of the size.
        if (less_end - begin < end - equal_end)
        {
            interruptibleSort(begin, less_end, less);
            begin = equal_end;
        }
        else
        {
            interruptibleSort(equal_end, end, less);
            end = less_end;
        }
    }

    std::sort(begin, end, less);
    checkInterrupt(static_cast<size_t>(end - begin));
}

}
