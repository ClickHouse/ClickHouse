#pragma once

#include <base/extended_types.h>
#include <base/defines.h>
#include <base/sanitizer_defs.h>

// NOLINTBEGIN(google-runtime-int)

namespace common
{
    /// Multiply and ignore overflow.
    ///
    /// These four do the arithmetic in the unsigned type on purpose, which is what keeps them free of
    /// *signed* overflow - but an unsigned wrap is exactly what they exist to perform, so they are the
    /// one place that must stay exempt from `unsigned-integer-overflow`. Without the attribute every
    /// caller in the tree aborts.
    template <typename T1, typename T2>
    inline auto NO_SANITIZE_UNSIGNED_OVERFLOW mulIgnoreOverflow(T1 x, T2 y)
    {
        using Result = decltype(x * y);
        if constexpr (is_integer<Result>)
        {
            using Unsigned = make_unsigned_t<Result>;
            return static_cast<Result>(
                static_cast<Unsigned>(x) * static_cast<Unsigned>(y));
        }
        else
            return x * y;
    }

    template <typename T1, typename T2>
    inline auto NO_SANITIZE_UNSIGNED_OVERFLOW addIgnoreOverflow(T1 x, T2 y)
    {
        using Result = decltype(x + y);
        if constexpr (is_integer<Result>)
        {
            using Unsigned = make_unsigned_t<Result>;
            return static_cast<Result>(
                static_cast<Unsigned>(x) + static_cast<Unsigned>(y));
        }
        else
            return x + y;
    }

    template <typename T1, typename T2>
    inline auto NO_SANITIZE_UNSIGNED_OVERFLOW subIgnoreOverflow(T1 x, T2 y)
    {
        using Result = decltype(x - y);
        if constexpr (is_integer<Result>)
        {
            using Unsigned = make_unsigned_t<Result>;
            return static_cast<Result>(
                static_cast<Unsigned>(x) - static_cast<Unsigned>(y));
        }
        else
            return x - y;
    }

    template <typename T>
    inline auto NO_SANITIZE_UNSIGNED_OVERFLOW negateIgnoreOverflow(T x)
    {
        using Result = decltype(-x);
        if constexpr (is_integer<Result>)
        {
            using Unsigned = make_unsigned_t<Result>;
            return static_cast<Result>(Unsigned{0} - static_cast<Unsigned>(x));
        }
        else
            return -x;
    }

    namespace detail
    {
        /// Only the most significant limbs hold the signs. An addition overflows iff both operands have the sign the result
        /// lacks; a subtraction iff the operands' signs differ and the result lacks the sign of the minuend.
        template <typename T>
        inline Int64 signedHighLimb(const T & x)
        {
            return static_cast<Int64>(x.items[T::_impl::big(0)]);
        }

        template <typename T>
        inline bool addOverflowBySigns(T x, T y, T & res)
        {
            res = addIgnoreOverflow(x, y);
            return ((signedHighLimb(x) ^ signedHighLimb(res)) & (signedHighLimb(y) ^ signedHighLimb(res))) < 0;
        }

        template <typename T>
        inline bool subOverflowBySigns(T x, T y, T & res)
        {
            res = subIgnoreOverflow(x, y);
            return ((signedHighLimb(x) ^ signedHighLimb(y)) & (signedHighLimb(x) ^ signedHighLimb(res))) < 0;
        }
    }

    template <typename T>
    inline bool addOverflow(T x, T y, T & res)
    {
        return __builtin_add_overflow(x, y, &res);
    }

    template <>
    inline bool addOverflow(int x, int y, int & res)
    {
        return __builtin_sadd_overflow(x, y, &res);
    }

    template <>
    inline bool addOverflow(long x, long y, long & res)
    {
        return __builtin_saddl_overflow(x, y, &res);
    }

    template <>
    inline bool addOverflow(long long x, long long y, long long & res)
    {
        return __builtin_saddll_overflow(x, y, &res);
    }

    template <>
    inline bool addOverflow(Int128 x, Int128 y, Int128 & res)
    {
        return detail::addOverflowBySigns(x, y, res);
    }

    template <>
    inline bool addOverflow(UInt128 x, UInt128 y, UInt128 & res)
    {
        res = addIgnoreOverflow(x, y);
        return x > std::numeric_limits<UInt128>::max() - y;
    }

    template <>
    inline bool addOverflow(Int256 x, Int256 y, Int256 & res)
    {
        return detail::addOverflowBySigns(x, y, res);
    }

    template <>
    inline bool addOverflow(UInt256 x, UInt256 y, UInt256 & res)
    {
        res = addIgnoreOverflow(x, y);
        return x > std::numeric_limits<UInt256>::max() - y;
    }

    template <>
    inline bool addOverflow(Int512 x, Int512 y, Int512 & res)
    {
        return detail::addOverflowBySigns(x, y, res);
    }

    template <>
    inline bool addOverflow(UInt512 x, UInt512 y, UInt512 & res)
    {
        res = addIgnoreOverflow(x, y);
        return x > std::numeric_limits<UInt512>::max() - y;
    }

    template <typename T>
    inline bool subOverflow(T x, T y, T & res)
    {
        return __builtin_sub_overflow(x, y, &res);
    }

    template <>
    inline bool subOverflow(int x, int y, int & res)
    {
        return __builtin_ssub_overflow(x, y, &res);
    }

    template <>
    inline bool subOverflow(long x, long y, long & res)
    {
        return __builtin_ssubl_overflow(x, y, &res);
    }

    template <>
    inline bool subOverflow(long long x, long long y, long long & res)
    {
        return __builtin_ssubll_overflow(x, y, &res);
    }

    template <>
    inline bool subOverflow(Int128 x, Int128 y, Int128 & res)
    {
        return detail::subOverflowBySigns(x, y, res);
    }

    template <>
    inline bool subOverflow(UInt128 x, UInt128 y, UInt128 & res)
    {
        res = subIgnoreOverflow(x, y);
        return x < y;
    }

    template <>
    inline bool subOverflow(Int256 x, Int256 y, Int256 & res)
    {
        return detail::subOverflowBySigns(x, y, res);
    }

    template <>
    inline bool subOverflow(UInt256 x, UInt256 y, UInt256 & res)
    {
        res = subIgnoreOverflow(x, y);
        return x < y;
    }

    template <>
    inline bool subOverflow(Int512 x, Int512 y, Int512 & res)
    {
        return detail::subOverflowBySigns(x, y, res);
    }

    template <>
    inline bool subOverflow(UInt512 x, UInt512 y, UInt512 & res)
    {
        res = subIgnoreOverflow(x, y);
        return x < y;
    }

    template <typename T>
    inline bool mulOverflow(T x, T y, T & res)
    {
        return __builtin_mul_overflow(x, y, &res);
    }

    template <typename T, typename U, typename R>
    inline bool mulOverflow(T x, U y, R & res)
    {
        // not built in type, wide integer
        if constexpr (is_big_int_v<T>  || is_big_int_v<R> || is_big_int_v<U>)
        {
            res = mulIgnoreOverflow<R>(x, y);
            return false;
        }
        else
            return __builtin_mul_overflow(x, y, &res);
    }

    template <>
    inline bool mulOverflow(int x, int y, int & res)
    {
        return __builtin_smul_overflow(x, y, &res);
    }

    template <>
    inline bool mulOverflow(long x, long y, long & res)
    {
        return __builtin_smull_overflow(x, y, &res);
    }

    template <>
    inline bool mulOverflow(long long x, long long y, long long & res)
    {
        return __builtin_smulll_overflow(x, y, &res);
    }

    /// Overflow check is not implemented for big integers.

    template <>
    inline bool mulOverflow(Int128 x, Int128 y, Int128 & res)
    {
        res = mulIgnoreOverflow(x, y);
        return false;
    }

    template <>
    inline bool mulOverflow(Int256 x, Int256 y, Int256 & res)
    {
        res = mulIgnoreOverflow(x, y);
        return false;
    }

    template <>
    inline bool mulOverflow(UInt128 x, UInt128 y, UInt128 & res)
    {
        res = mulIgnoreOverflow(x, y);
        return false;
    }

    template <>
    inline bool mulOverflow(UInt256 x, UInt256 y, UInt256 & res)
    {
        res = mulIgnoreOverflow(x, y);
        return false;
    }

    template <>
    inline bool mulOverflow(Int512 x, Int512 y, Int512 & res)
    {
        res = mulIgnoreOverflow(x, y);
        return false;
    }

    template <>
    inline bool mulOverflow(UInt512 x, UInt512 y, UInt512 & res)
    {
        res = mulIgnoreOverflow(x, y);
        return false;
    }
}

// NOLINTEND(google-runtime-int)
