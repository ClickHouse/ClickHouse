#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <base/extended_types.h>
#include <Common/PODArray.h>
#include <Common/iota.h>
#include <span>
#include <string_view>

#include <algorithm>
#include <type_traits>
#include <Common/Exception.h>

namespace DB
{

/// How many steps if we want to change lhs to rhs.
/// Details in https://en.wikipedia.org/wiki/Levenshtein_distance
size_t levenshteinDistanceCaseInsensitive(const String & lhs, const String & rhs);

/// Fills line `j` of the matrix in `v0`, which holds line `j - 1`.
template <class Element>
ALWAYS_INLINE void fillLevenshteinLine(std::span<const Element> lhs, std::span<const Element> rhs, size_t * v0, size_t j)
{
    const size_t n = rhs.size();
    v0[0] = j;
    size_t prev = j - 1;
    for (size_t i = 1; i <= n; ++i)
    {
        size_t old = v0[i];
        v0[i] = std::min(prev + (lhs[j - 1] != rhs[i - 1]),
                std::min(v0[i - 1], v0[i]) + 1);
        prev = old;
    }
}

/// Not inlined: comparing strings is a call, and next to the code of the budget the loop around it has too few registers.
template <class Element>
NO_INLINE void fillLevenshteinLines(std::span<const Element> lhs, std::span<const Element> rhs, size_t * v0, size_t begin, size_t end)
{
    for (size_t j = begin; j < end; ++j)
        fillLevenshteinLine(lhs, rhs, v0, j);
}

/// The same function as DB::levenshteinDistanceCaseInsensitive, but case sensitive for a more generic approach
/// `Budget` is `CancellationBudget`, whose header is too heavy for this one. Comparing two elements costs `units_per_comparison`.
template <class Element = char, class Budget>
size_t levenshteinDistance(std::span<const Element> lhs, std::span<const Element> rhs, size_t units_per_comparison, Budget & budget)
{
    const size_t m = lhs.size();
    const size_t n = rhs.size();
    if (m==0 || n==0)
    {
        return m + n;
    }
    PODArray<size_t> row(n + 1);
    /// A local pointer: the member of `row` would be read again after every `chargeUnits`.
    size_t * const v0 = row.data();

    iota(v0 + 1, n, size_t(1));

    const size_t units_per_line = n * units_per_comparison;
    if constexpr (std::is_same_v<Element, std::string_view>)
    {
        constexpr size_t max_units = Budget::units_per_instruction_charge;
        size_t lines = m;
        if (m > max_units || m * units_per_line > max_units)
            lines = 1 + max_units / units_per_line;

        for (size_t begin = 1; begin <= m; begin += lines)
        {
            const size_t end = std::min(begin + lines, m + 1);
            budget.chargeUnits((end - begin) * units_per_line);
            fillLevenshteinLines(lhs, rhs, v0, begin, end);
        }
    }
    else
    {
        for (size_t j = 1; j <= m; ++j)
        {
            budget.chargeUnits(units_per_line);
            fillLevenshteinLine(lhs, rhs, v0, j);
        }
    }
    return v0[n];
}

}
