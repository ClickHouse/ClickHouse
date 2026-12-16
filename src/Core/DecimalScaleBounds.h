#pragma once

#include <base/arithmeticOverflow.h>
#include <Common/intExp.h>

#include <algorithm>
#include <array>
#include <limits>
#include <utility>

namespace DB
{

/// The values whose product with a positive `multiplier` fits into `T`. Unlike `common::mulOverflow`, works for big integers.
template <typename T>
struct DecimalScaleBounds
{
    T multiplier;
    T max_multiplicand;
    T min_multiplicand;

    explicit DecimalScaleBounds(T multiplier_)
        : multiplier(multiplier_)
        , max_multiplicand(std::numeric_limits<T>::max() / multiplier_)
        , min_multiplicand(std::numeric_limits<T>::min() / multiplier_)
    {
    }

    /// The bounds of `intExp10OfSize<T>(scale)`, built once per type.
    [[nodiscard]] static const DecimalScaleBounds & ofScale(UInt32 scale)
    {
        /// `intExp10OfSize<T>` saturates to the maximum of `T` from this scale on.
        static constexpr UInt32 saturated_scale = std::numeric_limits<T>::digits10 + 1;
        static const auto table = []<size_t... s>(std::index_sequence<s...>)
        {
            return std::array<DecimalScaleBounds, sizeof...(s)>{DecimalScaleBounds(intExp10OfSize<T>(static_cast<int>(s)))...};
        }(std::make_index_sequence<saturated_scale + 1>{});
        return table[std::min(scale, saturated_scale)];
    }

    [[nodiscard]] bool fits(T value) const { return value >= min_multiplicand && value <= max_multiplicand; }

    /// Same contract as `common::mulOverflow(value, multiplier, res)`.
    bool mulOverflow(T value, T & res) const
    {
        if constexpr (is_big_int_v<T>)
        {
            res = common::mulIgnoreOverflow(value, multiplier);
            return !fits(value);
        }
        else
            return common::mulOverflow(value, multiplier, res);
    }
};

}
