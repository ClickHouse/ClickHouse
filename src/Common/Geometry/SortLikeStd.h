#pragma once

#include <Common/Geometry/Types.h>

#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <cstring>
#include <iterator>
#include <new>
#include <type_traits>

/** Sorting with the same result as `std::sort`, where `std::sort` can be called, and safely where it cannot.
  *
  * Boost.Geometry sorts with `std::sort` in many places where the result depends on the algorithm of `std::sort`,
  * not only on the comparison:
  * - the comparison has ties (turns are sorted by `y` alone; segments that leave a point along the same line
  *   are equivalent), and what is done next depends on the order of the equivalent elements;
  * - the comparison is not always an ordering: it is made of equalities with a tolerance and of sides of points
  *   relative to segments, which are not transitive in degenerate configurations (of invalid polygons mostly).
  *
  * So the same result needs the same algorithm, and the functions below call `std::sort` in the same way: for the same
  * initial order and the same answers of the comparison it makes the same permutation (its algorithm depends neither on
  * the type of the elements nor on the type of the iterator, if the comparison is not `std::less` of numbers).
  * It means that the result is the one of Boost.Geometry built with the same standard library: libc++ and libstdc++
  * order equivalent elements differently, if there are more than 16 elements.
  *
  * But `std::sort` requires a strict weak ordering. With a comparison that is not one, its behaviour is undefined:
  * the implementations leave the range, and the hardened libc++ terminates the program. So `std::sort` is called only if
  * - the range is short: up to `max_size_for_insertion_sort` elements every implementation sorts by insertion or by
  *   a network of comparisons, which stay in the range whatever the comparison answers (the iterators are checked
  *   anyway, so the memory safety does not depend on the implementation), or
  * - the comparison is known to be a strict weak ordering of the range: the caller guarantees it
  *   (`sortLikeStdWithOrdering`), or it is checked by comparing all pairs of elements (`sortLikeStd`, for ranges
  *   that are not too long for that).
  * Otherwise the result of Boost.Geometry is not defined (or cannot be known at a reasonable cost), and the range
  * is sorted by a stable merge sort, which needs nothing from the comparison. The caller is told which way it went.
  *
  * The elements are plain records (trivially copyable).
  */

namespace DB::Geo
{

namespace Detail
{

/// Ranges up to this size are sorted by insertion (or by a network of comparisons) in `std::sort`,
/// and the result is the stable order if the comparison is an ordering: up to 23 elements in libc++, up to 16 in libstdc++.
#if defined(_LIBCPP_VERSION)
constexpr size_t max_size_for_insertion_sort = 23;
#else
constexpr size_t max_size_for_insertion_sort = 16;
#endif

/// A stable sort that needs nothing from the comparison: it stays within the range whatever the comparison answers.
/// It gives what `std::sort` gives for ranges of up to `max_size_for_insertion_sort` elements, if the comparison
/// is an ordering (possibly with ties).
template <typename T, typename Less>
void insertionSort(T * begin, T * end, Less && less)
{
    if (end - begin < 2)
        return;

    for (T * current = begin + 1; current < end; ++current)
    {
        if (!less(*current, *(current - 1)))
            continue;

        T value = *current;
        T * position = current;
        do
        {
            *position = *(position - 1);
            --position;
        } while (position > begin && less(value, *(position - 1)));
        *position = value;
    }
}

/// The same for long ranges: a merge sort. `buffer` has the size of the range.
/// The result does not depend on the standard library.
constexpr size_t min_size_for_merge_sort = 17;

template <typename T, typename Less>
void mergeSort(T * begin, T * end, T * buffer, Less && less)
{
    const size_t size = end - begin;
    if (size < min_size_for_merge_sort)
    {
        insertionSort(begin, end, less);
        return;
    }

    T * middle = begin + size / 2;
    mergeSort(begin, middle, buffer, less);
    mergeSort(middle, end, buffer, less);

    T * left = begin;
    T * right = middle;
    T * out = buffer;
    while (left < middle && right < end)
    {
        if (less(*right, *left))
            *out++ = *right++;
        else
            *out++ = *left++;
    }
    out = std::copy(left, middle, out);
    out = std::copy(right, end, out);
    std::copy(buffer, out, begin);
}

/// `std::sort` has left the range or does not stop.
struct StdSortFailure
{
};

/// An iterator over an array that does not let an algorithm read or write outside of it.
template <typename T>
class CheckedIterator
{
public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type = T;
    using difference_type = std::ptrdiff_t;
    using pointer = T *;
    using reference = T &;

    CheckedIterator() = default;
    CheckedIterator(T * data_, difference_type size_, difference_type position_) : data(data_), size(size_), position(position_) {}

    reference operator*() const
    {
        if (position < 0 || position >= size)
            throw StdSortFailure();
        return data[position];
    }

    pointer operator->() const { return &**this; }
    reference operator[](difference_type offset) const { return *(*this + offset); }

    CheckedIterator & operator++()
    {
        ++position;
        return *this;
    }

    CheckedIterator operator++(int)
    {
        CheckedIterator res = *this;
        ++position;
        return res;
    }

    CheckedIterator & operator--()
    {
        --position;
        return *this;
    }

    CheckedIterator operator--(int)
    {
        CheckedIterator res = *this;
        --position;
        return res;
    }

    CheckedIterator & operator+=(difference_type offset)
    {
        position += offset;
        return *this;
    }

    CheckedIterator & operator-=(difference_type offset)
    {
        position -= offset;
        return *this;
    }

    friend CheckedIterator operator+(CheckedIterator it, difference_type offset) { return it += offset; }
    friend CheckedIterator operator+(difference_type offset, CheckedIterator it) { return it += offset; }
    friend CheckedIterator operator-(CheckedIterator it, difference_type offset) { return it -= offset; }
    friend difference_type operator-(const CheckedIterator & left, const CheckedIterator & right) { return left.position - right.position; }
    friend bool operator==(const CheckedIterator & left, const CheckedIterator & right) { return left.position == right.position; }
    friend auto operator<=>(const CheckedIterator & left, const CheckedIterator & right) { return left.position <=> right.position; }

private:
    T * data = nullptr;
    difference_type size = 0;
    difference_type position = 0;
};

/// `std::sort` of a short range (up to `max_size_for_insertion_sort` elements) with a comparison that is possibly
/// not an ordering. Returns false if it has gone wrong (it does not happen with the known implementations);
/// the contents of the range are unspecified then.
template <typename T, typename Less>
bool tryStdSortOfShortRange(T * data, size_t size, Less && less)
{
    chassert(size <= max_size_for_insertion_sort);

    /// An insertion sort makes less than `size * size / 2` comparisons.
    size_t comparisons_left = max_size_for_insertion_sort * max_size_for_insertion_sort;
    try
    {
        const auto difference = static_cast<std::ptrdiff_t>(size);
        std::sort(CheckedIterator<T>(data, difference, 0), CheckedIterator<T>(data, difference, difference), [&](const T & left, const T & right)
        {
            if (comparisons_left == 0)
                throw StdSortFailure();
            --comparisons_left;
            return less(left, right);
        });
        return true;
    }
    catch (const StdSortFailure &)
    {
        return false;
    }
}

/// Whether a comparison is a strict weak ordering of the elements, so that `std::sort` may be called with it.
/// `sorted` are the elements in an order that would be the sorted one (it is made by `mergeSort`).
/// `relation(a, b)` is -1 if `a` is less than `b`, 1 if `b` is less than `a`, 0 if neither is, 2 if both are.
/// It is called for all pairs: `size * (size + 1) / 2` times.
template <typename T, typename Relation>
bool isStrictWeakOrdering(const T * sorted, size_t size, Relation && relation)
{
    for (size_t i = 0; i < size; ++i)
        if (relation(sorted[i], sorted[i]) != 0)
            return false;

    /// The classes of equivalent elements are found by comparing the neighbours;
    /// then every pair must compare as their classes do.
    Vector<UInt8> starts_class(size);
    starts_class[0] = true;
    for (size_t i = 1; i < size; ++i)
    {
        const int result = relation(sorted[i - 1], sorted[i]);
        if (result > 0)
            return false;
        starts_class[i] = result < 0;
    }

    for (size_t i = 0; i + 2 < size; ++i)
    {
        bool same_class = !starts_class[i + 1];
        for (size_t j = i + 2; j < size; ++j)
        {
            same_class = same_class && !starts_class[j];
            if (relation(sorted[i], sorted[j]) != (same_class ? 0 : -1))
                return false;
        }
    }
    return true;
}

}


enum class SortLikeStdResult : UInt8
{
    /// The order is the one that `std::sort` gives.
    LikeStd,
    /// The comparison is not a strict weak ordering of the range, so the behaviour of `std::sort` is undefined
    /// (and the result of an algorithm that calls it there, too). The order is the one of a stable merge sort.
    NotAnOrdering,
    /// The range is too long to check the comparison. The order is the one of a stable merge sort: if the comparison
    /// is an ordering, it differs from the one of `std::sort` only in the order of equivalent elements.
    NotChecked,
};

/// Ranges of more elements than this are not checked by default: the check compares all pairs.
constexpr size_t default_max_size_to_check_ordering = 256;


/// `std::sort` for a comparison that the caller knows to be a strict weak ordering of the range (possibly with ties).
template <typename T, typename Less>
void sortLikeStdWithOrdering(T * begin, T * end, Less && less)
{
    if (static_cast<size_t>(end - begin) <= Detail::max_size_for_insertion_sort)
        Detail::insertionSort(begin, end, less);
    else
        std::sort(begin, end, less);
}

namespace Detail
{

template <typename T, typename Less, typename Relation>
SortLikeStdResult sortLikeStdImpl(T * begin, T * end, Less && less, Relation && relation, size_t max_size_to_check)
{
    static_assert(std::is_trivially_copyable_v<T>);

    const size_t size = end - begin;
    if (size < 2)
        return SortLikeStdResult::LikeStd;

    if (size <= max_size_for_insertion_sort)
    {
        /// A copy is sorted: if `std::sort` fails, the contents of its range are lost.
        alignas(T) std::byte storage[sizeof(T) * max_size_for_insertion_sort];
        std::memcpy(storage, begin, sizeof(T) * size);
        T * copy = std::launder(reinterpret_cast<T *>(storage));
        if (tryStdSortOfShortRange(copy, size, less))
        {
            std::memcpy(begin, copy, sizeof(T) * size);
            return SortLikeStdResult::LikeStd;
        }
        insertionSort(begin, end, less);
        return SortLikeStdResult::NotAnOrdering;
    }

    Vector<T> sorted(begin, end);
    Vector<T> buffer(begin, end);
    mergeSort(sorted.data(), sorted.data() + size, buffer.data(), less);

    SortLikeStdResult result = SortLikeStdResult::NotChecked;
    if (size <= max_size_to_check)
    {
        if (isStrictWeakOrdering(sorted.data(), size, relation))
        {
            std::sort(begin, end, less);
            return SortLikeStdResult::LikeStd;
        }
        result = SortLikeStdResult::NotAnOrdering;
    }

    std::copy(sorted.begin(), sorted.end(), begin);
    return result;
}

}

/** Sorts a range as `std::sort(begin, end, less)` does, if that call is safe; otherwise by a stable merge sort.
  * `less` can be any deterministic function of two elements: nothing but its answers is relied on.
  *
  * - Up to `Detail::max_size_for_insertion_sort` elements: `std::sort` is called (it cannot leave the range);
  *   the cost is the one of `std::sort` and a copy of the range.
  * - Up to `max_size_to_check` elements: the range is sorted by a merge sort, and the comparison is checked to be
  *   a strict weak ordering by `size * (size + 1)` more calls of `less` (two for every pair of elements: about 131 000
  *   for 256 elements); if it is, `std::sort` is called. Two temporary copies of the range are allocated.
  * - More elements: a merge sort (`size * log2(size)` calls of `less`), the result is `NotChecked`.
  */
template <typename T, typename Less>
SortLikeStdResult sortLikeStd(T * begin, T * end, Less && less, size_t max_size_to_check = default_max_size_to_check_ordering)
{
    auto relation = [&](const T & left, const T & right)
    {
        const bool left_is_less = less(left, right);
        const bool right_is_less = less(right, left);
        return left_is_less ? (right_is_less ? 2 : -1) : (right_is_less ? 1 : 0);
    };
    return Detail::sortLikeStdImpl(begin, end, less, relation, max_size_to_check);
}

/** The same for a comparison given as `compare(a, b)`: negative if `a` is less than `b`, positive if `b` is less
  * than `a`, zero if they are equivalent; `std::sort` is called with `compare(a, b) < 0`.
  * The answer for swapped arguments must be the opposite one by construction (if the function computes something from
  * `a` and `b`, it computes the same for `b` and `a`): the check relies on it and calls `compare` once for a pair
  * (`size * (size + 1) / 2` calls: about 33 000 for 256 elements). It pays off when the comparison is expensive.
  */
template <typename T, typename Compare>
SortLikeStdResult sortLikeStdThreeWay(T * begin, T * end, Compare && compare, size_t max_size_to_check = default_max_size_to_check_ordering)
{
    auto less = [&](const T & left, const T & right) { return compare(left, right) < 0; };
    auto relation = [&](const T & left, const T & right)
    {
        const auto result = compare(left, right);
        return result < 0 ? -1 : (result > 0 ? 1 : 0);
    };
    return Detail::sortLikeStdImpl(begin, end, less, relation, max_size_to_check);
}

}
