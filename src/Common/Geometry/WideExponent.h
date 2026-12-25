#pragma once

#include <base/types.h>

#include <algorithm>
#include <bit>
#include <cmath>

namespace DB::Geo
{

/// Zero for a number, and not zero for an infinity and for NaN: the difference of a number and itself is zero,
/// and of what is not a number it is NaN. A loop over coordinates collects these bits with `|` and looks at them
/// once, after it is done, so the check of its results is two operations for a coordinate and no branch.
inline UInt64 notFiniteBits(Float64 value)
{
    return std::bit_cast<UInt64>(value - value); /// NOLINT(misc-redundant-expression)
}

/** A number of `Float64` whose exponent of two is kept apart: `mantissa * 2^exponent`, where the absolute value
  * of the mantissa is from 0.5 to 1, or the mantissa is a zero, an infinity or NaN.
  *
  * A formula of a few operations on coordinates at the ends of the range of `Float64` can have a result that is
  * a number while a step of it is not: the difference of -1e308 and 1e308 is infinite, but a quarter of it is not,
  * and the sum of 2e308 and -1e308 is a number although its first term is not. The operations on numbers with
  * a wide exponent round to the 53 bits that the operations of `Float64` round to, and they neither overflow nor
  * underflow, so a formula has the digits that it has in `Float64` for the same numbers of the usual magnitudes.
  *
  * It is for the rare path only: a function calculates in `Float64`, and if a result is not finite, it calculates
  * that result again with a wide exponent. A result that is finite had no step that is not, because an infinity
  * does not become a number again (unless it is divided by, which the formulas that rely on it do not do).
  */
struct WideExponent
{
    Float64 mantissa = 0;
    int exponent = 0;

    WideExponent() = default;

    explicit WideExponent(Float64 value)
    {
        /// The exponent of a number that is not finite is not defined.
        if (std::isfinite(value))
            mantissa = std::frexp(value, &exponent);
        else
            mantissa = value;
    }

    /// The mantissa of a result of an operation is not in its range, and the exponent adds to it.
    WideExponent(Float64 mantissa_, int exponent_)
        : WideExponent(mantissa_)
    {
        if (mantissa != 0 && std::isfinite(mantissa))
            exponent += exponent_;
    }

    /// Infinite if the number is beyond the largest number of `Float64`.
    [[nodiscard]] Float64 value() const { return std::scalbn(mantissa, exponent); }

    [[nodiscard]] WideExponent operator-() const
    {
        WideExponent result = *this;
        result.mantissa = -result.mantissa;
        return result;
    }

    /// The nearest whole number, as `std::rint`.
    [[nodiscard]] WideExponent rounded() const
    {
        /// A number of 53 bits above 2^53 is whole, and a smaller one is a number of `Float64`.
        if (exponent > 53 || !std::isfinite(mantissa))
            return *this;
        return WideExponent(std::rint(value()));
    }

    /// The square root, rounded as `std::sqrt` rounds it.
    [[nodiscard]] WideExponent squareRoot() const
    {
        if (mantissa == 0 || !std::isfinite(mantissa))
            return WideExponent(std::sqrt(mantissa));
        /// An even exponent has a half; an odd one gives a bit to the mantissa.
        const int odd = exponent & 1;
        return WideExponent(std::sqrt(std::scalbn(mantissa, odd)), (exponent - odd) / 2);
    }

    friend WideExponent operator*(const WideExponent & a, const WideExponent & b)
    {
        return WideExponent(a.mantissa * b.mantissa, a.exponent + b.exponent);
    }

    friend WideExponent operator/(const WideExponent & a, const WideExponent & b)
    {
        return WideExponent(a.mantissa / b.mantissa, a.exponent - b.exponent);
    }

    friend WideExponent operator+(const WideExponent & a, const WideExponent & b)
    {
        /// A zero has no exponent of its own: it must not be the larger one of the two.
        if (a.mantissa == 0)
            return WideExponent(a.mantissa + b.mantissa, b.exponent);
        if (b.mantissa == 0)
            return WideExponent(a.mantissa + b.mantissa, a.exponent);
        /// The larger number keeps its mantissa. The smaller one is exact too, unless it is a thousand bits less
        /// than the larger one, and then it does not change the sum however it is rounded.
        const int common = std::max(a.exponent, b.exponent);
        return WideExponent(std::scalbn(a.mantissa, a.exponent - common) + std::scalbn(b.mantissa, b.exponent - common), common);
    }

    friend WideExponent operator-(const WideExponent & a, const WideExponent & b)
    {
        return a + -b;
    }
};

}
