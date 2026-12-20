#pragma once

/// Floyd-Rivest selection algorithm, adapted from `miniselect` (https://github.com/danlark1/miniselect).
///
/// Copyright Danila Kutenin, 2020-.
/// Distributed under the Boost Software License, Version 1.0, see `LICENSE.miniselect.md` in this directory.

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <iterator>
#include <type_traits>
#include <utility>

namespace miniselect
{

namespace floyd_rivest_detail
{

/// Ranges longer than this are first narrowed by recursing into a sample.
inline constexpr std::ptrdiff_t q_cap = 600;

template <typename Iter, typename Compare, typename DiffType = typename std::iterator_traits<Iter>::difference_type>
inline void floydRivestSelectLoop(Iter begin, DiffType left, DiffType right, DiffType k, Compare comp)
{
    while (right > left)
    {
        DiffType size = right - left;
        if (size > q_cap)
        {
            DiffType n = right - left + 1;
            DiffType i = k - left + 1;

            double n_double = static_cast<double>(n);
            double i_double = static_cast<double>(i);
            double k_double = static_cast<double>(k);

            double z = std::log(n_double);
            double s = 0.5 * std::exp(2 * z / 3);
            double sd = 0.5 * std::sqrt(z * s * (n_double - s) / n_double);
            if (i < n / 2)
                sd *= -1.0;

            DiffType new_left = std::max(left, static_cast<DiffType>(k_double - i_double * s / n_double + sd));
            DiffType new_right = std::min(right, static_cast<DiffType>(k_double + static_cast<double>(n - i) * s / n_double + sd));
            floydRivestSelectLoop<Iter, Compare, DiffType>(begin, new_left, new_right, k, comp);
        }

        DiffType i = left;
        DiffType j = right;

        std::swap(begin[left], begin[k]);
        const bool to_swap = comp(begin[left], begin[right]);
        if (to_swap)
            std::swap(begin[left], begin[right]);

        /// Take a reference, so that non-copyable types compile.
        const auto & t = to_swap ? begin[left] : begin[right];
        while (i < j)
        {
            std::swap(begin[i], begin[j]);
            ++i;
            --j;
            while (comp(begin[i], t))
                ++i;
            while (comp(t, begin[j]))
                --j;
        }

        if (to_swap)
        {
            std::swap(begin[left], begin[j]);
        }
        else
        {
            ++j;
            std::swap(begin[right], begin[j]);
        }

        if (j <= k)
            left = j + 1;
        if (k <= j)
            right = j - 1;
    }
}

}

/// Rearranges [begin, end) so that `*mid` is the element that would be there if the range was sorted,
/// with no element of [begin, mid) greater than it and no element of (mid, end) less than it.
template <typename Iter, typename Compare>
inline void floyd_rivest_select(Iter begin, Iter mid, Iter end, Compare comp)
{
    if (mid == end)
        return;

    /// Pass the comparator by lvalue reference.
    using CompareRef = std::add_lvalue_reference_t<Compare>;
    using DiffType = typename std::iterator_traits<Iter>::difference_type;
    floyd_rivest_detail::floydRivestSelectLoop<Iter, CompareRef>(
        begin, DiffType{0}, static_cast<DiffType>(end - begin - 1), static_cast<DiffType>(mid - begin), comp);
}

}
