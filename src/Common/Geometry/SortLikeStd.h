#pragma once

#include <Common/Geometry/SortLikeStdUnchecked.h>
#include <Common/Geometry/Types.h>

#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <compare>
#include <cstddef>
#include <cstring>
#include <exception>
#include <iterator>
#include <limits>
#include <new>
#include <type_traits>

/** Sorting with the same result as `std::sort`, whatever the comparison is.
  *
  * Boost.Geometry sorts with `std::sort` in many places where the result depends on the algorithm of `std::sort`,
  * not only on the comparison:
  * - the comparison has ties (turns are sorted by `y` alone; segments that leave a point along the same line
  *   are equivalent), and what is done next depends on the order of the equivalent elements;
  * - the comparison is not always an ordering: it is made of equalities with a tolerance and of sides of points
  *   relative to segments, which are not transitive in degenerate configurations (of invalid polygons, and of any
  *   polygons whose coordinates are so large that the tolerances are as large as the polygons).
  *
  * So the same result needs the same algorithm, and the functions below call `std::sort` in the same way: for the same
  * initial order and the same answers of the comparison it makes the same permutation. Its algorithm does not depend
  * on the type of the iterator, and it depends on the type of the elements in one respect only: whether they are
  * numbers or records (libc++ has other algorithms for numbers compared by `std::less`, and builds the heap of its
  * heap sort in another way for numbers compared by anything). Boost.Geometry sorts records, so what is sorted here
  * is always records, also when the caller has numbers (the indices of what Boost.Geometry sorts).
  * It means that the result is the one of Boost.Geometry built with the same standard library: libc++ and libstdc++
  * order equivalent elements differently, if there are more than 16 elements.
  *
  * But `std::sort` requires a strict weak ordering. With a comparison that is not one, its behaviour is undefined:
  * the algorithm can leave the range, and the hardened libc++ checks for that inside the algorithm and terminates
  * the program. Still, most of the time the algorithm stays in the range and makes some permutation, and that
  * permutation is the result of Boost.Geometry. So `std::sort` is called this way:
  * - the range is short: up to `max_size_for_insertion_sort` elements every implementation sorts by insertion or by
  *   a network of comparisons, which stay in the range whatever the comparison answers (the iterators are checked
  *   anyway, so the memory safety does not depend on the implementation);
  * - the comparison is known to be a strict weak ordering of the range (`sortLikeStdWithOrdering`): directly;
  * - otherwise: by `stdSortOfIndices`, which runs the algorithm of the library without the checks of the library,
  *   over iterators that do not let it leave the range, and with a limit of the number of comparisons.
  * If the algorithm has left the range or has reached the limit (the cases where Boost.Geometry with the hardened
  * library terminates the program, or does not finish), the range is sorted by a stable merge sort, which needs
  * nothing from the comparison. The caller is told which way it went.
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
        {
            *out = *right;
            ++out;
            ++right;
        }
        else
        {
            *out = *left;
            ++out;
            ++left;
        }
    }
    out = std::copy(left, middle, out);
    out = std::copy(right, end, out);
    std::copy(buffer, out, begin);
}

/// `std::sort` has left the range or does not stop.
struct StdSortFailure : public std::exception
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

/// The limit of the number of comparisons for `stdSortOfIndices`.
/// `std::sort` makes about `size * log2(size)` comparisons if the comparison is an ordering. If it is not,
/// the passes that insert the elements one by one can move every element across the whole range, which is about
/// `size * size` comparisons. The limit is far above that: it is only for the case that an algorithm does not stop.
inline size_t maxComparisonsOfStdSort(size_t size)
{
    constexpr size_t max_size_without_overflow = size_t(1) << 28;
    return size < max_size_without_overflow ? 64 * size * size : std::numeric_limits<size_t>::max();
}

/// `std::sort` of a range of any size with a comparison that is possibly not an ordering.
/// Returns false if `std::sort` has left the range or has not stopped; the range is not changed then.
/// It is not inlined: long ranges are rare, and the callers stay small.
template <typename T, typename Less>
NO_INLINE bool tryStdSortOfLongRange(T * begin, size_t size, Less & less)
{
    /// The highest bit of an index is free for a mark.
    constexpr UInt32 mark = 0x80000000;
    if (size >= mark)
        return false;

    /// The indices of the elements are sorted, and the elements stay where the indices refer to.
    constexpr size_t inline_capacity = 64;
    ElementIndex inline_indices[inline_capacity];
    Vector<ElementIndex> heap_indices;
    ElementIndex * indices = inline_indices;
    if (size > inline_capacity)
    {
        heap_indices.resize(size);
        indices = heap_indices.data();
    }
    for (size_t i = 0; i < size; ++i)
        indices[i].value = static_cast<UInt32>(i);

    struct Context
    {
        const T * elements;
        Less * less;
    };
    Context context{begin, &less};
    const auto less_of_indices = [](ElementIndex left, ElementIndex right, void * context_) -> bool
    {
        const Context & elements_and_less = *static_cast<const Context *>(context_);
        return (*elements_and_less.less)(elements_and_less.elements[left.value], elements_and_less.elements[right.value]);
    };

    if (!stdSortOfIndices(indices, size, less_of_indices, &context, maxComparisonsOfStdSort(size)))
        return false;

    /// Whatever the algorithm has done, the elements are neither lost nor repeated: the indices must be a permutation.
    /// (An algorithm that only swaps and moves the elements of its range always leaves one. It is cheap to make sure.)
    for (size_t i = 0; i < size; ++i)
    {
        const UInt32 index = indices[i].value & ~mark;
        if (index >= size || (indices[index].value & mark))
            return false;
        indices[index].value |= mark;
    }

    /// The elements are put in the order of the indices, in place: the element at `i` becomes the former element
    /// at `indices[i]`. Every index is marked now; an index whose place is filled loses the mark.
    for (size_t i = 0; i < size; ++i)
    {
        if (!(indices[i].value & mark))
            continue;

        const T first = begin[i];
        size_t to = i;
        while (true)
        {
            const size_t from = indices[to].value & ~mark;
            indices[to].value = static_cast<UInt32>(from);
            if (from == i)
            {
                begin[to] = first;
                break;
            }
            begin[to] = begin[from];
            to = from;
        }
    }
    return true;
}

}


enum class SortLikeStdResult : UInt8
{
    /// The order is the one that `std::sort` gives.
    LikeStd,
    /// `std::sort` has left the range or has not stopped (it happens only with a comparison that is not a strict weak
    /// ordering of the range): there is no result of `std::sort`. The order is the one of a stable merge sort.
    Fallback,
};


/// `std::sort` for a comparison that the caller knows to be a strict weak ordering of the range (possibly with ties).
template <typename T, typename Less>
void sortLikeStdWithOrdering(T * begin, T * end, Less && less)
{
    const size_t size = end - begin;
    if (size <= Detail::max_size_for_insertion_sort)
    {
        Detail::insertionSort(begin, end, less);
        return;
    }

    if constexpr (std::is_arithmetic_v<T>)
    {
        /// Numbers are sorted as records of one number: see the comment at the top.
        struct Record
        {
            T value;
        };
        Vector<Record> records(size);
        for (size_t i = 0; i < size; ++i)
            records[i].value = begin[i];
        std::sort(records.begin(), records.end(), [&](const Record & left, const Record & right) { return less(left.value, right.value); });
        for (size_t i = 0; i < size; ++i)
            begin[i] = records[i].value;
    }
    else
        std::sort(begin, end, less);
}

/** Sorts a range as `std::sort(begin, end, less)` does, whenever that call finishes inside the range; otherwise
  * by a stable merge sort. `less` can be any deterministic function of two elements: nothing but its answers
  * is relied on.
  *
  * - Up to `Detail::max_size_for_insertion_sort` elements: `std::sort` is called on a copy of the range (it cannot
  *   leave the range); the cost is the one of `std::sort` and of the copy.
  * - More elements: `std::sort` is called for the indices of the elements, and `less` is called through a pointer
  *   to a function (see `Detail::stdSortOfIndices`); the indices are allocated if there are more than 64 of them.
  */
template <typename T, typename Less>
SortLikeStdResult sortLikeStd(T * begin, T * end, Less && less)
{
    static_assert(std::is_trivially_copyable_v<T>);

    const size_t size = end - begin;
    if (size < 2)
        return SortLikeStdResult::LikeStd;

    if (size <= Detail::max_size_for_insertion_sort)
    {
        /// A copy is sorted: if `std::sort` fails, the contents of its range are lost.
        alignas(T) std::byte storage[sizeof(T) * Detail::max_size_for_insertion_sort];
        std::memcpy(storage, begin, sizeof(T) * size);
        T * copy = std::launder(reinterpret_cast<T *>(storage));
        if (Detail::tryStdSortOfShortRange(copy, size, less))
        {
            std::memcpy(begin, copy, sizeof(T) * size);
            return SortLikeStdResult::LikeStd;
        }
        Detail::insertionSort(begin, end, less);
        return SortLikeStdResult::Fallback;
    }

    if (Detail::tryStdSortOfLongRange(begin, size, less))
        return SortLikeStdResult::LikeStd;

    Vector<T> buffer(begin, end);
    Detail::mergeSort(begin, end, buffer.data(), less);
    return SortLikeStdResult::Fallback;
}

/// The same for a comparison given as `compare(a, b)`: negative if `a` is less than `b`, positive if `b` is less
/// than `a`, zero if they are equivalent; `std::sort` is called with `compare(a, b) < 0`.
template <typename T, typename Compare>
SortLikeStdResult sortLikeStdThreeWay(T * begin, T * end, Compare && compare)
{
    auto less = [&](const T & left, const T & right) { return compare(left, right) < 0; };
    return sortLikeStd(begin, end, less);
}

}
