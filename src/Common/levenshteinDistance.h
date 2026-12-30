#pragma once

#include <base/types.h>
#include <base/extended_types.h>
#include <Common/PODArray.h>
#include <Common/iota.h>
#include <span>

#include <algorithm>
#include <type_traits>
#include <Common/Exception.h>

namespace DB
{

/// How many steps if we want to change lhs to rhs.
/// Details in https://en.wikipedia.org/wiki/Levenshtein_distance
size_t levenshteinDistanceCaseInsensitive(const String & lhs, const String & rhs);

/// The same function as DB::levenshteinDistanceCaseInsensitive, but case sensitive for a more generic approach
template <class Element = char>
size_t levenshteinDistance(std::span<const Element> lhs, std::span<const Element> rhs)
{
    const size_t m = lhs.size();
    const size_t n = rhs.size();
    if (m==0 || n==0)
    {
        return m + n;
    }
    PODArray<size_t> v0(n + 1);

    iota(v0.data() + 1, n, size_t(1));

    for (size_t j = 1; j <= m; ++j)
    {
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
    return v0[n];
};

}
