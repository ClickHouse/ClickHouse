#pragma once

#include <Common/Geometry/Interrupt.h>
#include <base/types.h>

#include <bit>
#include <utility>

/** A sort that orders equivalent elements the way PostGIS has them: the internals of `Buffer.h`.
  *
  * The buffer of PostGIS sorts the connected parts of its graph by their rightmost coordinates with a sort that is
  * not stable, so the order of the polygons of the result that have equal rightmost coordinates (which is usual
  * for data on a grid) is whatever the sort of the C++ library does with them. PostGIS is built with libstdc++,
  * whose `std::sort` is an introsort: the median of three as the pivot, ranges of up to 16 elements are left for
  * a final insertion sort, and a heap sort if the recursion gets too deep. This is the same algorithm, written out
  * so that the result does not depend on the library that this code is built with: up to 16 elements it is a stable
  * insertion sort, and more of them come out in the order of PostGIS.
  *
  * `less` must be a strict weak ordering. The elements are small and cheap to copy.
  *
  * The parts of the graph of a buffer can be millions, so the sort looks at the query: after a pass over a range
  * and between two insertions, where the range is its elements in some order. The order of the result is not changed.
  */

namespace DB::Geo::BufferDetail
{

template <typename T, typename Less>
class IntrosortLikeLibstdcxx
{
public:
    explicit IntrosortLikeLibstdcxx(Less & less_) : less(less_) {}

    void sort(T * first, T * last)
    {
        if (first == last)
            return;
        const size_t size = static_cast<size_t>(last - first);
        introsortLoop(first, last, 2 * (std::bit_width(size) - 1));
        finalInsertionSort(first, last);
    }

private:
    static constexpr ptrdiff_t threshold = 16;
    Less & less;

    void introsortLoop(T * first, T * last, size_t depth_limit)
    {
        while (last - first > threshold)
        {
            if (depth_limit == 0)
            {
                heapSort(first, last);
                return;
            }
            --depth_limit;
            T * cut = partitionAroundPivot(first, last);
            checkInterrupt(static_cast<size_t>(last - first));
            introsortLoop(cut, last, depth_limit);
            last = cut;
        }
    }

    T * partitionAroundPivot(T * first, T * last)
    {
        T * middle = first + (last - first) / 2;
        moveMedianToFirst(first, first + 1, middle, last - 1);

        T * left = first + 1;
        T * right = last;
        T * pivot = first;
        while (true)
        {
            while (less(*left, *pivot))
                ++left;
            --right;
            while (less(*pivot, *right))
                --right;
            if (!(left < right))
                return left;
            std::swap(*left, *right);
            ++left;
        }
    }

    void moveMedianToFirst(T * result, T * a, T * b, T * c)
    {
        if (less(*a, *b))
        {
            if (less(*b, *c))
                std::swap(*result, *b);
            else if (less(*a, *c))
                std::swap(*result, *c);
            else
                std::swap(*result, *a);
        }
        else if (less(*a, *c))
            std::swap(*result, *a);
        else if (less(*b, *c))
            std::swap(*result, *c);
        else
            std::swap(*result, *b);
    }

    void insertionSort(T * first, T * last)
    {
        if (first == last)
            return;
        for (T * i = first + 1; i != last; ++i)
        {
            if (less(*i, *first))
            {
                const T value = *i;
                for (T * j = i; j != first; --j)
                    *j = *(j - 1);
                *first = value;
            }
            else
                unguardedInsert(i);
        }
    }

    /// There is an element before `position` that is not greater than the one at it.
    void unguardedInsert(T * position)
    {
        const T value = *position;
        T * next = position - 1;
        while (less(value, *next))
        {
            *position = *next;
            position = next;
            --next;
        }
        *position = value;
    }

    void finalInsertionSort(T * first, T * last)
    {
        if (last - first > threshold)
        {
            insertionSort(first, first + threshold);
            for (T * i = first + threshold; i != last; ++i)
            {
                checkInterruptAtStep(static_cast<size_t>(i - first));
                unguardedInsert(i);
            }
        }
        else
            insertionSort(first, last);
    }

    void pushHeap(T * first, ptrdiff_t hole, ptrdiff_t top, const T & value)
    {
        ptrdiff_t parent = (hole - 1) / 2;
        while (hole > top && less(first[parent], value))
        {
            first[hole] = first[parent];
            hole = parent;
            parent = (hole - 1) / 2;
        }
        first[hole] = value;
    }

    void adjustHeap(T * first, ptrdiff_t hole, ptrdiff_t length, const T & value)
    {
        const ptrdiff_t top = hole;
        ptrdiff_t second_child = hole;
        while (second_child < (length - 1) / 2)
        {
            second_child = 2 * (second_child + 1);
            if (less(first[second_child], first[second_child - 1]))
                --second_child;
            first[hole] = first[second_child];
            hole = second_child;
        }
        if ((length & 1) == 0 && second_child == (length - 2) / 2)
        {
            second_child = 2 * (second_child + 1);
            first[hole] = first[second_child - 1];
            hole = second_child - 1;
        }
        pushHeap(first, hole, top, value);
    }

    void heapSort(T * first, T * last)
    {
        const ptrdiff_t length = last - first;
        if (length >= 2)
        {
            for (ptrdiff_t parent = (length - 2) / 2;; --parent)
            {
                const T value = first[parent];
                adjustHeap(first, parent, length, value);
                checkInterrupt();
                if (parent == 0)
                    break;
            }
        }
        while (last - first > 1)
        {
            --last;
            const T value = *last;
            *last = *first;
            adjustHeap(first, 0, last - first, value);
            checkInterrupt();
        }
    }
};

template <typename T, typename Less>
void sortLikeLibstdcxx(T * first, T * last, Less less)
{
    IntrosortLikeLibstdcxx<T, Less>(less).sort(first, last);
}

}
