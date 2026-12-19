#pragma once

#include <base/extended_types.h>

#include <algorithm>
#include <bit>
#include <numeric>
#include <utility>


namespace DB
{

/// The greatest common divisor of the absolute values of `a` and `b`. `gcd(0, 0) = 0`.
/// Unlike `std::gcd`, it also supports wide integers (`Int128`, `UInt256`, ...).
/// For signed types, the result is undefined if `a` or `b` is the minimal value of the type,
/// because its absolute value is not representable.
template <typename T>
requires is_integer<T>
constexpr T greatestCommonDivisor(T a, T b)
{
    if constexpr (!is_big_int_v<T>)
    {
        return std::gcd(a, b);
    }
    else
    {
        using U = make_unsigned_t<T>;
        auto abs = [](T x) -> U
        {
            if constexpr (is_signed_v<T>)
                return x < 0 ? U(0) - U(x) : U(x);
            else
                return x;
        };
        auto count_trailing_zeros = [](U x)
        {
            int res = 0;
            while (static_cast<UInt64>(x) == 0)
            {
                x >>= 64;
                res += 64;
            }
            return res + std::countr_zero(static_cast<UInt64>(x));
        };

        /// Mixed binary GCD, as in `boost::integer::gcd`: a modulo step reduces operands of different magnitude quickly,
        /// and the shifts remove common factors of two cheaply.
        U u = abs(a);
        U v = abs(b);
        if (u < v)
            std::swap(u, v);
        if (u == 0)
            return T(v);
        if (v == 0)
            return T(u);

        auto make_odd = [&](U & x)
        {
            int zeros = count_trailing_zeros(x);
            x >>= zeros;
            return zeros;
        };

        int shift = std::min(make_odd(u), make_odd(v));
        while (v > 1)
        {
            u %= v;
            v -= u;
            if (u == 0)
                return T(v << shift);
            if (v == 0)
                return T(u << shift);
            make_odd(u);
            make_odd(v);
            if (u < v)
                std::swap(u, v);
        }
        return T((v == 1 ? v : u) << shift);
    }
}

}
