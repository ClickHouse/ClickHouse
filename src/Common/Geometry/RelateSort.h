#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <iterator>

/** Sorting with comparisons that are not always orderings.
  *
  * Boost.Geometry sorts with `std::sort` by comparisons that are made of equalities with a tolerance, which are not
  * transitive, and that have ties whose order matters afterwards. So its results depend on the algorithm of
  * `std::sort`, and the same results need the same call: for the same initial order and the same answers of
  * the comparison `std::sort` makes the same permutation.
  *
  * But `std::sort` requires an ordering: with a comparison that is not one its behaviour is undefined
  * (the implementations leave the range, and the hardened libc++ terminates the program). So it is called only if
  * - the range is so short that every implementation sorts it by insertion or by a network of comparisons,
  *   which stay in the range whatever the comparison answers (the iterators are checked, not to rely on it), or
  * - the comparison is verified to be an ordering of the range.
  * Otherwise the range is sorted in a way that needs nothing from the comparison.
  */

namespace DB::Geo::RelateSort
{

/// A stable sort that needs nothing from the comparison: it stays within the range whatever the comparison answers.
/// It gives what `std::sort` gives for ranges of up to `max_size_for_insertion_sort` elements, if the comparison
/// is an ordering (possibly with ties).
template <typename T, typename Less>
void insertionSort(T * begin, T * end, Less && less)
{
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

/// Ranges up to this size are sorted by insertion (or by a network of comparisons) in `std::sort`,
/// and the result is the stable order: up to 23 elements in libc++, up to 16 in libstdc++.
#if defined(_LIBCPP_VERSION)
inline constexpr size_t max_size_for_insertion_sort = 23;
#else
inline constexpr size_t max_size_for_insertion_sort = 16;
#endif

inline constexpr size_t min_size_for_merge_sort = 17;

/// A stable sort for long ranges that needs nothing from the comparison. `buffer` has the size of the range.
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

/// `std::sort` of a short range with a comparison that is possibly not an ordering.
/// Returns false if it has gone wrong; the contents of the range are unspecified then.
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

/// Sorts a range of at most `max_size_for_insertion_sort` elements the way `std::sort` does,
/// whatever the comparison is.
template <typename T, typename Less>
void sortShortRangeLikeStd(T * data, size_t size, Less && less)
{
    if (size < 2)
        return;

    T sorted[max_size_for_insertion_sort];
    std::copy(data, data + size, sorted);
    if (tryStdSortOfShortRange(sorted, size, less))
        std::copy(sorted, sorted + size, data);
    else
        insertionSort(data, data + size, less);
}

}
