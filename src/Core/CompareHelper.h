#pragma once

#include <bit>
#include <base/defines.h>
#include <base/types.h>
#include <Common/NaNUtils.h>


namespace DB
{

/** Stuff for comparing numbers.
  * Integer values are compared as usual.
  * Floating-point numbers are compared this way that NaNs always end up at the end
  *  (if you don't do this, the sort would not work at all).
  */
template <typename T, typename U = T>
struct CompareHelper
{
    static constexpr bool less(T a, U b, int /*nan_direction_hint*/) { return a < b; }
    static constexpr bool greater(T a, U b, int /*nan_direction_hint*/) { return a > b; }
    static constexpr bool equals(T a, U b, int /*nan_direction_hint*/) { return a == b; }

    /** Compares two numbers. Returns a number less than zero, equal to zero, or greater than zero if a < b, a == b, a > b, respectively.
      * If one of the values is NaN, then
      * - if nan_direction_hint == -1 - NaN are considered less than all numbers;
      * - if nan_direction_hint == 1 - NaN are considered to be larger than all numbers;
      * Essentially: nan_direction_hint == -1 says that the comparison is for sorting in descending order.
      */
    static constexpr int compare(T a, U b, int /*nan_direction_hint*/) { return a > b ? 1 : (a < b ? -1 : 0); }
};

template <typename T>
struct FloatCompareHelper
{
    static constexpr bool less(T a, T b, int nan_direction_hint)
    {
        const bool isnan_a = isNaN(a);
        const bool isnan_b = isNaN(b);

        if (isnan_a && isnan_b)
            return false;
        if (isnan_a)
            return nan_direction_hint < 0;
        if (isnan_b)
            return nan_direction_hint > 0;

        return a < b;
    }

    static constexpr bool greater(T a, T b, int nan_direction_hint)
    {
        const bool isnan_a = isNaN(a);
        const bool isnan_b = isNaN(b);

        if (isnan_a && isnan_b)
            return false;
        if (isnan_a)
            return nan_direction_hint > 0;
        if (isnan_b)
            return nan_direction_hint < 0;

        return a > b;
    }

    static constexpr bool equals(T a, T b, int nan_direction_hint) { return compare(a, b, nan_direction_hint) == 0; }

    static constexpr int compare(T a, T b, int nan_direction_hint)
    {
        const bool isnan_a = isNaN(a);
        const bool isnan_b = isNaN(b);

        if (unlikely(isnan_a || isnan_b))
        {
            if (isnan_a && isnan_b)
                return 0;

            return isnan_a ? nan_direction_hint : -nan_direction_hint;
        }

        // Compare by bit pattern so that -0.0 and 0.0 (which compare equal via
        // IEEE 754 ==) are distinguished. This keeps compare() consistent with
        // tryIsSameValue() in src/DataTypes/Utils.cpp, which compares floats by
        // their bit pattern. Without this, UNION ALL of -0. and 0. incorrectly
        // folds them into one value (#146901).
        using Bits = std::conditional_t<sizeof(T) == 8, UInt64, std::conditional_t<sizeof(T) == 4, UInt32, UInt16>>;
        static_assert(sizeof(Bits) == sizeof(T));
        const Bits a_bits = std::bit_cast<Bits>(a);
        const Bits b_bits = std::bit_cast<Bits>(b);
        return (a_bits > b_bits) ? 1 : ((a_bits < b_bits) ? -1 : 0);
    }
};

template <typename U>
struct CompareHelper<BFloat16, U> : public FloatCompareHelper<BFloat16>
{
};

template <typename U>
struct CompareHelper<Float32, U> : public FloatCompareHelper<Float32>
{
};

template <typename U>
struct CompareHelper<Float64, U> : public FloatCompareHelper<Float64>
{
};

}
