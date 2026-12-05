#pragma once

#include <pdqsort.h>
#include <ipnsort.h>
#include <driftsort.h>

#include <base/defines.h>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <type_traits>

#ifndef NDEBUG

#include <pcg_random.hpp>
#include <base/getThreadId.h>

/** Same as libcxx std::__debug_less. Just without dependency on private part of standard library.
  * Check that Comparator induce strict weak ordering.
  */
template <typename Comparator>
class DebugLessComparator
{
public:
    constexpr DebugLessComparator(Comparator & cmp_) // NOLINT(google-explicit-constructor)
        : cmp(cmp_)
    {}

    template <typename LhsType, typename RhsType>
    constexpr bool operator()(const LhsType & lhs, const RhsType & rhs)
    {
        bool lhs_less_than_rhs = cmp(lhs, rhs);
        if (lhs_less_than_rhs)
            chassert(!cmp(rhs, lhs));

        return lhs_less_than_rhs;
    }

    template <typename LhsType, typename RhsType>
    constexpr bool operator()(LhsType & lhs, RhsType & rhs)
    {
        bool lhs_less_than_rhs = cmp(lhs, rhs);
        if (lhs_less_than_rhs)
            chassert(!cmp(rhs, lhs));

        return lhs_less_than_rhs;
    }

private:
    Comparator & cmp;
};

template <typename Comparator>
using ComparatorWrapper = DebugLessComparator<Comparator>;

template <typename RandomIt>
void shuffle(RandomIt first, RandomIt last)
{
    static thread_local pcg64 rng(getThreadId());
    std::shuffle(first, last, rng);
}

#else

template <typename Comparator>
using ComparatorWrapper = Comparator;

#endif

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wold-style-cast"
#pragma clang diagnostic ignored "-Wimplicit-int-float-conversion"
#include <miniselect/floyd_rivest_select.h>

template <typename RandomIt, typename Compare>
void nth_element(RandomIt first, RandomIt nth, RandomIt last, Compare compare)
{
#ifndef NDEBUG
    ::shuffle(first, last);
#endif

    ComparatorWrapper<Compare> compare_wrapper = compare;
    ::miniselect::floyd_rivest_select(first, nth, last, compare_wrapper);

#ifndef NDEBUG
    ::shuffle(first, nth);

    if (nth != last)
        ::shuffle(nth + 1, last);
#endif
}

template <typename RandomIt>
void nth_element(RandomIt first, RandomIt nth, RandomIt last)
{
    using value_type = typename std::iterator_traits<RandomIt>::value_type;
    using comparator = std::less<value_type>;

    ::nth_element(first, nth, last, comparator());
}

template <typename RandomIt, typename Compare>
void sort(RandomIt first, RandomIt last, Compare compare);

namespace sort_detail
{

/** A comparator behind a pointer to a function. The code that gets it depends only on the type of the elements,
  * so all comparators of elements of one type share one copy of that code, and pay with a call for a comparison.
  */
template <typename T>
struct ErasedLess
{
    bool (*function)(void * compare, const T & lhs, const T & rhs);
    void * compare;

    bool operator()(const T & lhs, const T & rhs) const { return function(compare, lhs, rhs); }
};

/// Shorter ranges are not checked for being nearly sorted: there is little to gain on them.
inline constexpr size_t min_size_to_check_if_nearly_sorted = 512;

/// An element of a nearly sorted range is inserted before so many of the elements before it, at most.
/// A range where many elements are farther from their places takes as long to sort this way as in the usual one.
inline constexpr size_t max_shift_of_nearly_sorted = 16;

/** Sorts a range that is nearly sorted, with a number of comparisons and moves that is linear in its size.
  * Returns false if the range is not nearly sorted; the elements are then in some other order.
  *
  * A nearly sorted range is a sorted one where
  * - elements are a little out of their places, as in `2 1 3 5 4 6` (timestamps of events that arrive with a jitter);
  * - or a few elements are far from their places, as 9 and 0 in `1 2 9 3 4 0 5 6`;
  * - or both.
  *
  * This is the drop-merge sort of Emil Ernerfeldt with an insertion sort inside. One pass keeps the elements
  * in sorted order: an element that is not less than the last kept one is appended, an element that is less than
  * a few of the last kept ones is inserted before them, and an element that is less than many of them is dropped.
  * Then the dropped elements are sorted and merged with the kept ones.
  *
  * A kept element that is greater than many elements after it is the one that is far from its place, as 9 above.
  * It is dropped as well, when it is the last kept one and a few elements in a row were less than it. If those
  * were dropped, they are looked at again.
  *
  * The dropped elements stay in the range, between the kept elements and those that are not looked at yet, so
  * the range holds the same elements at every moment and the function can give up at any of them. It gives up
  * when there are many dropped elements for the number of the elements that it has looked at.
  */
template <typename T>
NO_INLINE bool sortNearlySorted(T * first, T * last, ErasedLess<T> less)
{
    /// The last kept element is dropped when so many elements in a row were inserted before it, or were dropped.
    static constexpr size_t max_less_than_last_in_row = 8;

    const size_t size = static_cast<size_t>(last - first);
    if (size < 2)
        return true;

    /// The elements of [first, first + kept) are kept, the elements of [first + kept, first + pos) are dropped.
    size_t kept = 1;
    size_t pos = 1;
    size_t dropped_in_row = 0;
    size_t inserted_in_row = 0;

    while (pos < size)
    {
        if (kept == 0 || !less(first[pos], first[kept - 1]))
        {
            /// The first of the dropped elements gives its place to this one and becomes the last of them.
            if (kept != pos)
                std::swap(first[kept], first[pos]);
            ++kept;
            ++pos;
            dropped_in_row = 0;
            inserted_in_row = 0;
            continue;
        }

        /// The number of the last kept elements that this one is less than, if they are not too many.
        size_t shift = 1;
        if (kept >= 2 && less(first[pos], first[kept - 2]))
        {
            if (kept > max_shift_of_nearly_sorted && less(first[pos], first[kept - 1 - max_shift_of_nearly_sorted]))
            {
                shift = 0;
            }
            else
            {
                shift = 2;
                while (shift < kept && less(first[pos], first[kept - 1 - shift]))
                    ++shift;
            }
        }

        if (shift != 0)
        {
            T element = first[pos];
            first[pos] = first[kept];
            std::copy_backward(first + kept - shift, first + kept, first + kept + 1);
            first[kept - shift] = element;
            ++kept;
            ++pos;
            dropped_in_row = 0;

            ++inserted_in_row;
            if (inserted_in_row == max_less_than_last_in_row)
            {
                --kept;
                inserted_in_row = 0;
            }
        }
        else if (dropped_in_row < max_less_than_last_in_row)
        {
            ++pos;
            ++dropped_in_row;
        }
        else
        {
            /// The elements dropped in a row are in their places, in the order they had.
            pos -= dropped_in_row;
            --kept;
            dropped_in_row = 0;
            inserted_in_row = 0;
        }

        /// Sorting the dropped elements pays off while there are few of them. The constant lets a range begin
        /// with a few elements that are out of order.
        if (pos - kept > 16 + pos / 16)
        {
            if (kept < size / 2)
                return false;

            /// More than a half of the range is in order already. The rest of it is sorted as the dropped elements
            /// are, which is less work than sorting the whole range.
            break;
        }
    }

    const size_t dropped = size - kept;
    if (dropped == 0)
        return true;

    ::sort(first + kept, last, less);

    /// Merge from the end, so that the kept elements move to places that are free.
    auto buffer = std::make_unique_for_overwrite<T[]>(dropped);
    std::copy(first + kept, last, buffer.get());

    size_t rest_of_kept = kept;
    size_t rest_of_dropped = dropped;
    size_t to = size;
    while (rest_of_dropped != 0)
    {
        if (rest_of_kept != 0 && less(buffer[rest_of_dropped - 1], first[rest_of_kept - 1]))
            first[--to] = first[--rest_of_kept];
        else
            first[--to] = buffer[--rest_of_dropped];
    }

    return true;
}

/** Sorts the range and returns true if it is nearly sorted, in the order of the comparator or in the opposite one
  * (see `sortNearlySorted`). Otherwise returns false; the elements are then in some other order.
  *
  * A sample of pairs of elements tells whether to try, so a range in random order costs a few dozen comparisons.
  */
template <typename T>
NO_INLINE bool sortIfNearlySortedImpl(T * first, T * last, ErasedLess<T> less)
{
    /// The sample is 1.5% of the comparisons that the smallest range needs to be sorted.
    static constexpr size_t num_samples = 32;
    /// 1 of 100 000 ranges in random order has so many pairs in one order.
    static constexpr size_t min_samples_in_order = 28;

    const size_t size = static_cast<size_t>(last - first);
    if (size < min_size_to_check_if_nearly_sorted)
        return false;

    /// The elements of a pair are as far apart as an element may be from its place,
    /// so the pairs of a range whose elements are a little out of their places are in order.
    size_t ascending = 0;
    size_t descending = 0;
    const size_t step = (size - max_shift_of_nearly_sorted) / num_samples;
    for (size_t i = 0; i < num_samples; ++i)
    {
        const T & lhs = first[i * step];
        const T & rhs = first[i * step + max_shift_of_nearly_sorted];
        /// Equal elements are in order for both directions.
        ascending += !less(rhs, lhs);
        descending += !less(lhs, rhs);
    }

    if (ascending >= min_samples_in_order && sortNearlySorted(first, last, less))
        return true;

    if (descending >= min_samples_in_order)
    {
        /// Elements that compare equal change their relative order, which a sort that is not stable may do.
        std::reverse(first, last);
        return sortNearlySorted(first, last, less);
    }

    return false;
}

/// The comparator is called through a pointer here, so that the code above is not repeated for every comparator.
template <typename RandomIt, typename Compare>
ALWAYS_INLINE bool sortIfNearlySorted(RandomIt first, RandomIt last, Compare & compare)
{
    using value_type = typename std::iterator_traits<RandomIt>::value_type;

    /// The elements are moved as bytes, and the dropped ones are merged from a buffer.
    if constexpr (std::contiguous_iterator<RandomIt> && std::is_trivially_copyable_v<value_type> && std::default_initializable<value_type>)
    {
        if (static_cast<size_t>(last - first) < min_size_to_check_if_nearly_sorted)
            return false;

        ErasedLess<value_type> less{
            [](void * erased_compare, const value_type & lhs, const value_type & rhs)
            {
                return (*static_cast<Compare *>(erased_compare))(lhs, rhs);
            },
            &compare};

        return sortIfNearlySortedImpl(std::to_address(first), std::to_address(last), less);
    }
    else
    {
        return false;
    }
}

}

/** Moves the `middle - first` least elements to the front, in sorted order.
  *
  * The elements are selected by the Floyd-Rivest algorithm and then sorted by `::sort`, as any other range.
  * `miniselect::floyd_rivest_partial_sort` does the same selection and ends with `std::sort`, so with it every
  * comparator that sorts both a whole range and a part of one had the code of two sorting algorithms.
  *
  * A range that is sorted or nearly sorted, in the requested order or in the opposite one, is common
  * (`ORDER BY ... LIMIT` over data that is stored in the order of the key or close to it), and `std::sort` is
  * faster on it than `::sort`, while what `sortIfNearlySorted` does is faster than both:
  * - If most of the range is requested, the whole range is sorted that way, without the selection. The selection
  *   leaves two runs of opposite directions of a range that was in the opposite order.
  * - Otherwise the selected elements are sorted that way: the selection keeps the order of a range that was in
  *   the requested order, and reverses a range that was in the opposite one.
  */
template <typename RandomIt, typename Compare>
void partial_sort(RandomIt first, RandomIt middle, RandomIt last, Compare compare)
{
#ifndef NDEBUG
    ::shuffle(first, last);
#endif

    if (first != middle)
    {
        ComparatorWrapper<Compare> compare_wrapper = compare;

        const bool most_is_requested = middle - first > (last - first) / 2;

        if (!most_is_requested || !sort_detail::sortIfNearlySorted(first, last, compare_wrapper))
        {
            /// Nothing to select if the whole range is to be sorted.
            if (middle != last)
                ::miniselect::floyd_rivest_select(first, middle - 1, last, compare_wrapper);

            if (most_is_requested || !sort_detail::sortIfNearlySorted(first, middle, compare_wrapper))
                ::sort(first, middle, compare);
        }
    }

#ifndef NDEBUG
    ::shuffle(middle, last);
#endif
}

template <typename RandomIt>
void partial_sort(RandomIt first, RandomIt middle, RandomIt last)
{
    using value_type = typename std::iterator_traits<RandomIt>::value_type;
    using comparator = std::less<value_type>;

    ::partial_sort(first, middle, last, comparator());
}

#pragma clang diagnostic pop

/// Below this measured threshold zeroing and scanning the 256 counters loses to the comparison sorts.
inline constexpr size_t counting_sort_min_size = 64;

template <bool ascending, typename T>
void countingSortByte(T * begin, T * end)
{
    /// XOR with the sign mask maps the values of a signed type to their rank as an unsigned bucket index.
    constexpr uint8_t sign_mask = std::is_signed_v<T> ? 0x80 : 0;

    uint32_t counts[256] = {};
    for (T * p = begin; p != end; ++p)
        ++counts[static_cast<uint8_t>(static_cast<uint8_t>(*p) ^ sign_mask)];

    T * out = begin;
    for (size_t i = 0; i < 256; ++i)
    {
        size_t bucket = ascending ? i : 255 - i;
        T value = static_cast<T>(static_cast<uint8_t>(bucket ^ sign_mask));
        out = std::fill_n(out, counts[bucket], value);
    }
}

/** Unstable sort. Uses ipnsort (a C++ port of the Rust standard library's `slice::sort_unstable`
  * by Lukas Bergdoll and Orson Peters): pattern-defeating quicksort with sorting-network small
  * sort, a block partition with good instruction-level parallelism for expensive comparators, and
  * a heapsort fallback for an O(n log n) worst case. It detects already-sorted and reverse-sorted
  * runs, avoiding the worst case on those inputs. ipnsort needs raw pointers, so the always
  * contiguous iterators are converted with `std::to_address`; the rare non-contiguous
  * random-access iterators (e.g. reverse iterators over contiguous storage) keep using pdqsort.
  *
  * Contiguous ranges of 1-byte integers ordered by plain `std::less`/`std::greater` use counting
  * sort instead.
  */
template <typename RandomIt, typename Compare>
void sort(RandomIt first, RandomIt last, Compare compare)
{
#ifndef NDEBUG
    ::shuffle(first, last);
#endif

    using value_type = typename std::iterator_traits<RandomIt>::value_type;

    if constexpr (std::contiguous_iterator<RandomIt> && std::is_integral_v<value_type> && sizeof(value_type) == 1
        && (std::is_same_v<Compare, std::less<value_type>> || std::is_same_v<Compare, std::greater<value_type>>))
    {
        value_type * begin = std::to_address(first);
        value_type * end = std::to_address(last);
        size_t size = end - begin;

        /// The upper bound prevents overflowing the UInt32 counters of `countingSortByte`.
        if (size >= counting_sort_min_size && size <= std::numeric_limits<uint32_t>::max())
        {
            /// Sorted and reverse-sorted inputs are common, and the histogram pass degenerates on
            /// them into a serial dependency chain of increments hitting the same counter.
            if (std::is_sorted(begin, end, compare))
                return;
            if (std::is_sorted(begin, end, [&](value_type lhs, value_type rhs) { return compare(rhs, lhs); }))
            {
                std::reverse(begin, end);
                return;
            }
            countingSortByte<std::is_same_v<Compare, std::less<value_type>>>(begin, end);
            return;
        }
    }

    ComparatorWrapper<Compare> compare_wrapper = compare;
    if constexpr (std::contiguous_iterator<RandomIt>)
        ::ipnsort::sort(std::to_address(first), std::to_address(last), compare_wrapper);
    else
        ::pdqsort(first, last, compare_wrapper);
}

template <typename RandomIt>
void sort(RandomIt first, RandomIt last)
{
    using value_type = typename std::iterator_traits<RandomIt>::value_type;
    using comparator = std::less<value_type>;
    ::sort(first, last, comparator());
}

/** Stable sort. Uses driftsort (a C++ port of the Rust standard library's `slice::sort` by Orson
  * Peters and Lukas Bergdoll): a powersort merge tree over detected runs with a stable
  * scratch-based quicksort, much faster than `std::stable_sort` (it allocates up to n/2 extra
  * memory). driftsort needs raw pointers; non-contiguous iterators keep using `std::stable_sort`.
  */
template <typename RandomIt, typename Compare>
void stableSort(RandomIt first, RandomIt last, Compare compare)
{
    ComparatorWrapper<Compare> compare_wrapper = compare;
    if constexpr (std::contiguous_iterator<RandomIt>)
        ::driftsort::sort(std::to_address(first), std::to_address(last), compare_wrapper);
    else
        std::stable_sort(first, last, compare_wrapper);
}

template <typename RandomIt>
void stableSort(RandomIt first, RandomIt last)
{
    using value_type = typename std::iterator_traits<RandomIt>::value_type;
    using comparator = std::less<value_type>;
    ::stableSort(first, last, comparator());
}

/** Try to fast sort elements for common sorting patterns:
  * 1. If elements are already sorted.
  * 2. If elements are already almost sorted.
  * 3. If elements are already sorted in reverse order.
  *
  * Returns true if fast sort was performed or elements were already sorted, false otherwise.
  */
template <typename RandomIt, typename Compare>
bool trySort(RandomIt first, RandomIt last, Compare compare)
{
#ifndef NDEBUG
    ::shuffle(first, last);
#endif

    ComparatorWrapper<Compare> compare_wrapper = compare;
    return ::pdqsort_try_sort(first, last, compare_wrapper);
}

template <typename RandomIt>
bool trySort(RandomIt first, RandomIt last)
{
    using value_type = typename std::iterator_traits<RandomIt>::value_type;
    using comparator = std::less<value_type>;
    return ::trySort(first, last, comparator());
}
