#pragma once

#include <Functions/FunctionHelpers.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Core/AccurateComparison.h>
#include <Core/callOnTypeIndex.h>
#include <Core/DecimalFunctions.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Common/intExp10.h>
#include <Interpreters/castColumn.h>
#include <Functions/IFunction.h>
#include <Common/intExp.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/NaNUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Defines.h>
#include <bit>
#include <cmath>
#include <type_traits>
#include <array>
#include <base/sort.h>
#include <base/sanitizer_defs.h>
#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
}


/// Rounding Functions:
/// - round(x, N) - rounding to nearest (N = 0 by default). Use banker's rounding for floating point numbers.
/// - roundBankers(x, N) - rounding to nearest (N = 0 by default). Use banker's rounding for all numbers.
/// - floor(x, N) is the largest number <= x (N = 0 by default).
/// - ceil(x, N) is the smallest number >= x (N = 0 by default).
/// - trunc(x, N) - is the largest by absolute value number that is not greater than x by absolute value (N = 0 by default).

/// The value of the parameter N (scale):
/// - N > 0: round to the number with N decimal places after the decimal point
/// - N < 0: round to an integer with N zero characters
/// - N = 0: round to an integer

/// Type of the result is the type of argument.
/// For integer arguments, when passing negative scale, overflow can occur. In that case, the behavior is undefined.

/// Controls the behavior of the rounding functions.
enum class ScaleMode : uint8_t
{
    Positive,   // round to a number with N decimal places after the decimal point
    Negative,   // round to an integer with N zero characters
    Zero,       // round to an integer
};

enum class RoundingMode : uint8_t
{
    Round,
    Floor,
    Ceil,
    Trunc,
};

enum class TieBreakingMode : uint8_t
{
    Auto,    /// banker's rounding for floating point numbers, round up otherwise
    Bankers, /// banker's rounding
};

/// For N, no more than the number of digits in the largest type.
using Scale = Int16;


/// Rounding functions for integer values.
template <typename T, RoundingMode rounding_mode, ScaleMode scale_mode, TieBreakingMode tie_breaking_mode>
struct IntegerRoundingComputation
{
    static const size_t data_count = 1;

    static size_t prepare(size_t scale)
    {
        return scale;
    }

    /// Integer overflow is Ok.
    template <bool saturate = true>
    static ALWAYS_INLINE_NO_SANITIZE_UNDEFINED T computeImpl(T x, T scale)
    {
        switch (rounding_mode)
        {
            case RoundingMode::Trunc:
            {
                /// `x - x % scale` instead of `x / scale * scale`. For wide integer types
                /// (`Decimal128`/`Decimal256`) the compiler emits a single divmod helper call
                /// (`__udivmodti4`) that returns both quotient and remainder, so we can
                /// compute the truncated value with a subtraction and skip the multi-word
                /// `imul scale` that the textbook formulation would otherwise require.
                return x - x % scale;
            }
            /// Floor and signed Ceil start from the truncated value, which is never farther from zero than `x`.
            case RoundingMode::Floor:
            {
                T remainder = x % scale;
                x -= remainder;
                if (remainder < 0)
                    x -= scale;
                return x;
            }
            case RoundingMode::Ceil:
            {
                if constexpr (is_signed_v<T>)
                {
                    T remainder = x % scale;
                    x -= remainder;
                    if (remainder > 0)
                        x += scale;
                    return x;
                }
                else
                {
                    /// Saturated, `x` rounds to the largest multiple of `scale`, the result whenever it is representable.
                    if constexpr (saturate)
                        x = std::min(x, static_cast<T>(std::numeric_limits<T>::max() - (scale - 1)));
                    return (x + (scale - 1)) / scale * scale;
                }
            }
            case RoundingMode::Round:
            {
                /// Round the magnitude, which has a spare bit for signed `T`; rounding half away from zero and half to even is symmetric.
                using U = make_unsigned_t<T>;
                const bool negative = x < 0;
                const U magnitude = negative ? static_cast<U>(U(0) - static_cast<U>(x)) : static_cast<U>(x);
                const U half = static_cast<U>(scale) >> 1;
                U clamped = magnitude;
                if constexpr (!is_signed_v<T> && saturate)
                    clamped = std::min(magnitude, static_cast<U>(std::numeric_limits<U>::max() - half));
                const auto shifted = clamped + half;
                const auto quotient = shifted / static_cast<U>(scale);
                auto rounded = quotient * static_cast<U>(scale);
                if constexpr (tie_breaking_mode == TieBreakingMode::Bankers)
                {
                    if (unlikely(rounded == shifted))
                        rounded = (quotient & ~U(1)) * static_cast<U>(scale);
                }
                return negative ? static_cast<T>(U(0) - static_cast<U>(rounded)) : static_cast<T>(rounded);
            }
        }

        std::unreachable();
    }

    static ALWAYS_INLINE T compute(T x, T scale)
    {
        switch (scale_mode)
        {
            case ScaleMode::Zero:
            case ScaleMode::Positive:
                return x;
            case ScaleMode::Negative:
                return computeImpl(x, scale);
        }

        std::unreachable();
    }

    static ALWAYS_INLINE void compute(const T * __restrict in, size_t scale, T * __restrict out)
    requires std::integral<T>
    {
        if constexpr (sizeof(T) <= sizeof(scale) && scale_mode == ScaleMode::Negative)
        {
            if (scale > size_t(std::numeric_limits<T>::max()))
            {
                *out = 0;
                return;
            }
        }
        *out = compute(*in, static_cast<T>(scale));
    }

    static ALWAYS_INLINE void compute(const T * __restrict in, T scale, T * __restrict out)
    requires(!std::integral<T>)
    {
        if constexpr (scale_mode == ScaleMode::Negative && is_big_int_v<T> && !is_signed_v<T>
                      && (rounding_mode == RoundingMode::Ceil || rounding_mode == RoundingMode::Round))
        {
            /// Only `*in > ~scale` can overflow, so a smaller top limb needs no saturation.
            if (unlikely(in->items[T::_impl::big(0)] >= ~scale.items[T::_impl::big(0)]))
                computeSaturated(in, scale, out);
            else
                *out = computeImpl<false>(*in, scale);
        }
        else
            *out = compute(*in, scale);
    }

    static NO_INLINE void computeSaturated(const T * in, T scale, T * out)
    {
        *out = computeImpl(*in, scale);
    }
};


/// `Round` rounds half to even regardless of the current floating point rounding mode, except on x86 without SSE4.1,
/// where `roundeven` would be a libm call needing glibc 2.25, and `rint` rounds half to even only in the default rounding mode.
/// Plain scalar code, so the loop in `FloatRoundingImpl::apply` vectorizes to the widest vectors of the target.

inline float roundWithMode(float x, RoundingMode mode)
{
    switch (mode)
    {
#if defined(__x86_64__) && !defined(__SSE4_1__)
        case RoundingMode::Round: return rintf(x);
#else
        case RoundingMode::Round: return __builtin_roundevenf(x);
#endif
        case RoundingMode::Floor: return floorf(x);
        case RoundingMode::Ceil: return ceilf(x);
        case RoundingMode::Trunc: return truncf(x);
    }

    std::unreachable();
}

inline double roundWithMode(double x, RoundingMode mode)
{
    switch (mode)
    {
#if defined(__x86_64__) && !defined(__SSE4_1__)
        case RoundingMode::Round: return rint(x);
#else
        case RoundingMode::Round: return __builtin_roundeven(x);
#endif
        case RoundingMode::Floor: return floor(x);
        case RoundingMode::Ceil: return ceil(x);
        case RoundingMode::Trunc: return trunc(x);
    }

    std::unreachable();
}

inline BFloat16 roundWithMode(BFloat16 x, RoundingMode mode)
{
    return BFloat16(roundWithMode(Float32(x), mode));
}


/** Implementation of low-level round-off functions for floating-point values.
  */
template <typename T, RoundingMode rounding_mode, ScaleMode scale_mode>
struct FloatRoundingComputation
{
    static constexpr bool is_directed
        = std::is_same_v<T, Float64> && scale_mode != ScaleMode::Zero && rounding_mode != RoundingMode::Round;

    struct Scales
    {
        Float64 scale;
        Float64 inverse;
        /// Values with a magnitude from `limit` have no digits below `10^-N`: the next `Float64` is a step away or more.
        Float64 limit;
    };

    static auto prepare(int digits)
    {
        if constexpr (is_directed)
        {
            static constexpr auto scales = []
            {
                std::array<Scales, std::numeric_limits<UInt64>::digits10 + 1> res{};
                for (int i = 0; auto & item : res)
                {
                    item.scale = static_cast<Float64>(intExp10(i));
                    ++i;
                    item.inverse = 1.0 / item.scale;
                    /// The smallest power of two `p` with `p * 2^-52 * scale >= 1` (`p * 2^-52 >= scale` for a negative `N`).
                    /// It is below 1 for `N > 15`. The products are exact, because `scale` is exact.
                    item.limit = 0x1p-64;
                    while (scale_mode == ScaleMode::Positive ? item.limit * 0x1p-52 * item.scale < 1.0 : item.limit * 0x1p-52 < item.scale)
                        item.limit *= 2.0;
                }
                return res;
            }();
            return scales[digits];
        }
        else
            return T(intExp10(digits));
    }

    static ALWAYS_INLINE T compute(T val, auto scale)
    {
        if constexpr (scale_mode == ScaleMode::Zero)
            return roundWithMode(val, rounding_mode);
        else if constexpr (is_directed)
            return computeDirected(val, scale);
        else if constexpr (scale_mode == ScaleMode::Positive)
        {
            /// `val * scale` overflows only if `val` has no digits after the N-th decimal place.
            const T scaled = val * scale;
            const T res = roundWithMode(scaled, rounding_mode) / scale;
            return isFinite(scaled) ? res : val;
        }
        else
        {
            const T res = roundWithMode(val / scale, rounding_mode) * scale;
            /// Overflows only for `val` at the type max, which has no digits below `scale`.
            return isFinite(res) ? res : val;
        }
    }

private:
    /// `floor(val)` is the largest value not above `val` among all `k / scale` (`k * scale` for a negative `N`) rounded to `Float64`.
    /// `ceil` is the smallest value not below `val`, and `trunc` is `floor` of the magnitude.
    static ALWAYS_INLINE Float64 computeDirected(Float64 val, const Scales & scales)
    {
        const Float64 argument = rounding_mode == RoundingMode::Trunc ? std::abs(val) : val;
        const Float64 scaled
            = scale_mode == ScaleMode::Positive ? argument * scales.scale : divide(argument, scales.scale, scales.inverse);

        /// The rounding of `scaled` moves it by less than a step, so the result is at `k` or one step further in the rounding direction.
        /// Both candidates are computed at once, which is cheaper than deciding first.
        const Float64 k = rounding_mode == RoundingMode::Ceil ? std::floor(scaled) : std::ceil(scaled);
        const Float64 next = rounding_mode == RoundingMode::Ceil ? k + 1.0 : k - 1.0;
        const Float64 at_k = unscale(k, scales);
        const Float64 at_next = unscale(next, scales);
        const Float64 res = (rounding_mode == RoundingMode::Ceil ? at_k < argument : at_k > argument) ? at_next : at_k;

        /// For a large `val` the result is `val`. Otherwise it is `res` with the sign of `val`, which matters for a zero.
        const UInt64 mask = std::abs(val) < scales.limit ? 0x7FFFFFFFFFFFFFFFULL : 0;
        const UInt64 bits = std::bit_cast<UInt64>(val);
        return std::bit_cast<Float64>(bits ^ ((bits ^ std::bit_cast<UInt64>(res)) & mask));
    }

    /// `k / scale` (`k * scale` for a negative `N`) rounded to `Float64`, for an integer `k` up to 2^53.
    static ALWAYS_INLINE Float64 unscale(Float64 k, const Scales & scales)
    {
        if constexpr (scale_mode == ScaleMode::Positive)
            return divide(k, scales.scale, scales.inverse);
        else
            return k * scales.scale;
    }

    /// `a / scale` without a division. It is correctly rounded for an integer `a` up to 2^53: `scale` is `10^N` with `5^N < 2^45`,
    /// so the remainder is exact and the quotient is never close to the middle between two `Float64`.
    static ALWAYS_INLINE Float64 divide(Float64 a, Float64 scale, [[maybe_unused]] Float64 inverse)
    {
#if defined(__FMA__) || defined(__FP_FAST_FMA)
        const Float64 quotient = a * inverse;
        return std::fma(std::fma(-quotient, scale, a), inverse, quotient);
#else
        return a / scale;
#endif
    }
};


/// `hi + lo` approximates `10^n * 2^-192` within a relative 2^-104, with `|lo| <= ulp(hi) / 2`.
struct ScaledExp10
{
    Float64 hi;
    Float64 lo;
};

inline constexpr int max_scaled_exp10 = 338;

const ScaledExp10 & scaledExp10(int n);

/// Rounding with `|N| > 19`, where `10^N` is not exact in the argument type or out of its range. Computed in `Float64`.
template <RoundingMode rounding_mode, ScaleMode scale_mode>
struct FloatRoundingLargeScale
{
    static constexpr int max_exp10 = 308;
    /// From `|x * 10^N| >= 2^53` on, the neighbours of `x` are at least 10^-N away, so `x` is a grid value.
    static constexpr Float64 integer_limit = 0x1p53;
    static constexpr Float64 shift_up = 0x1p192;
    static constexpr Float64 shift_down = 0x1p-192;

    struct Scales
    {
        int digits;
        Float64 hi;
        Float64 lo;
    };

    /// `hi + lo` approximates `10^digits`, times 2^-192 for a positive `N`.
    static Scales prepare(int digits)
    {
        if constexpr (scale_mode == ScaleMode::Positive)
        {
            if (digits > max_scaled_exp10)
                return {digits, 0, 0};
            const auto & power = scaledExp10(digits);
            return {digits, power.hi, power.lo};
        }
        else
        {
            if (digits > max_exp10)
                return {digits, 0, 0};
            const auto & power = scaledExp10(digits);
            return {digits, power.hi * shift_up, power.lo * shift_up};
        }
    }

    /// Rounding `x * 10^N` to nearest may reach an integer from the wrong side of `x`.
    static Float64 clampToDirection(Float64 res, Float64 x)
    {
        if constexpr (rounding_mode == RoundingMode::Floor)
            return std::min(res, x);
        else if constexpr (rounding_mode == RoundingMode::Ceil)
            return std::max(res, x);
        else if constexpr (rounding_mode == RoundingMode::Trunc)
            return x > 0 ? std::min(res, x) : std::max(res, x);
        else
            return res;
    }

    static Float64 divide(Float64 a, Float64 hi, Float64 lo)
    {
        const Float64 quotient = a / hi;
        return quotient + (std::fma(-quotient, hi, a) - quotient * lo) / hi;
    }

    /// `k * 10^-N`.
    static Float64 unscale(Float64 k, const Scales & scales)
    {
        if constexpr (scale_mode == ScaleMode::Positive)
        {
            const Float64 res = divide(k, scales.hi, scales.lo) * shift_down;
            /// Shifting a result at or below `DBL_MIN` down can round it a second time.
            if (std::abs(res) <= std::numeric_limits<Float64>::min())
                return divide(k * shift_down, scales.hi, scales.lo);
            return res;
        }
        else
            return std::fma(k, scales.hi, k * scales.lo);
    }

    /// Rounds `value + residual` to an integer, with `|residual| <= ulp(value) / 2`.
    template <RoundingMode mode>
    static Float64 roundSum(Float64 value, Float64 residual)
    {
        const Float64 res = roundWithMode(value, mode);
        if constexpr (mode == RoundingMode::Round)
        {
            if (value - res == 0.5 && residual > 0)
                return res + 1;
            if (value - res == -0.5 && residual < 0)
                return res - 1;
        }
        else if (res == value)
        {
            if ((mode == RoundingMode::Floor || (mode == RoundingMode::Trunc && value > 0)) && residual < 0)
                return res - 1;
            if ((mode == RoundingMode::Ceil || (mode == RoundingMode::Trunc && value < 0)) && residual > 0)
                return res + 1;
        }
        return res;
    }

    /// `round` rounds `x * 10^N` as a `Float64`, so a decimal tie like `round(4.5e-20, 20)` goes to even.
    static Float64 roundToInteger(Float64 scaled, Float64 residual)
    {
        if constexpr (rounding_mode == RoundingMode::Round)
            return roundWithMode(scaled, RoundingMode::Round);
        else
            return roundSum<rounding_mode>(scaled, residual);
    }

    /// Returns `x` itself when it is the nearest `Float64` to `k * 10^-N`, with `k` the nearest integer to `scaled + residual`.
    static Float64 roundScaled(Float64 x, Float64 scaled, Float64 residual, Float64 rounded, const Scales & scales)
    {
        /// Below 2^50, `round` already returns a grid value unchanged.
        if (rounding_mode != RoundingMode::Round || std::abs(scaled) >= 0x1p50)
        {
            const Float64 nearest = roundSum<RoundingMode::Round>(scaled, residual);
            if (rounded != nearest && unscale(nearest, scales) == x)
                return x;
        }
        return std::copysign(clampToDirection(unscale(rounded, scales), x), x);
    }

    static Float64 compute(Float64 x, const Scales & scales)
    {
        if constexpr (scale_mode == ScaleMode::Positive)
        {
            /// Even subnormal neighbours of `x` are more than 10^-digits apart.
            if (scales.digits > max_scaled_exp10)
                return x;

            const Float64 shifted = x * shift_up;
            const Float64 product = shifted * scales.hi;
            const Float64 error = std::fma(shifted, scales.hi, -product) + shifted * scales.lo;
            const Float64 scaled = product + error;
            if (!(std::abs(scaled) < integer_limit))
                return x;

            const Float64 residual = error - (scaled - product);
            return roundScaled(x, scaled, residual, roundToInteger(scaled, residual), scales);
        }
        else
        {
            if (scales.digits > max_exp10)
            {
                /// Every finite `x` is smaller than 10^digits in magnitude.
                if (!std::isfinite(x) || x == 0)
                    return x;
                if constexpr (rounding_mode == RoundingMode::Ceil)
                {
                    if (x > 0)
                        return std::numeric_limits<Float64>::infinity();
                }
                else if constexpr (rounding_mode == RoundingMode::Floor)
                {
                    if (x < 0)
                        return -std::numeric_limits<Float64>::infinity();
                }
                return std::copysign(0.0, x);
            }

            const Float64 approx = x / scales.hi;
            const Float64 error = (std::fma(-approx, scales.hi, x) - approx * scales.lo) / scales.hi;
            const Float64 quotient = approx + error;
            if (!(std::abs(quotient) < integer_limit))
                return x;

            const Float64 residual = error - (quotient - approx);
            Float64 res = roundToInteger(quotient, residual);
            /// `x / scale` underflows to zero for a tiny nonzero `x`.
            if constexpr (rounding_mode == RoundingMode::Ceil)
                res = (quotient == 0 && x > 0) ? 1 : res;
            else if constexpr (rounding_mode == RoundingMode::Floor)
                res = (quotient == 0 && x < 0) ? -1 : res;
            return roundScaled(x, quotient, residual, res, scales);
        }
    }
};


/** Implementing high-level rounding functions.
  */
template <typename T, RoundingMode rounding_mode, ScaleMode scale_mode>
struct FloatRoundingImpl
{
private:
    static_assert(!is_decimal<T>);

    using Op = FloatRoundingComputation<T, rounding_mode, scale_mode>;
    using LargeScaleOp = FloatRoundingLargeScale<rounding_mode, scale_mode>;
    using Container = typename ColumnVector<T>::Container;
    using ContainerView = typename ColumnVector<T>::ContainerView;

    /// `intExp10` is exact up to 10^19.
    static constexpr int max_exact_digits = std::numeric_limits<UInt64>::digits10;

public:
    static NO_INLINE void apply(ContainerView in, int digits, Container & out)
    {
        const size_t size = in.size();
        const T * __restrict p_in = in.data();
        T * __restrict p_out = out.data();

        if constexpr (scale_mode != ScaleMode::Zero)
        {
            if (digits > max_exact_digits)
            {
                const auto scales = LargeScaleOp::prepare(digits);
                for (size_t i = 0; i < size; ++i)
                    p_out[i] = T(LargeScaleOp::compute(Float64(p_in[i]), scales));
                return;
            }
        }

        const auto scale_value = Op::prepare(digits);
        for (size_t i = 0; i < size; ++i)
            p_out[i] = Op::compute(p_in[i], scale_value);
    }

    static void applyOne(T in, int digits, T & out)
    {
        if constexpr (scale_mode != ScaleMode::Zero)
        {
            if (digits > max_exact_digits)
            {
                out = T(LargeScaleOp::compute(Float64(in), LargeScaleOp::prepare(digits)));
                return;
            }
        }

        out = Op::compute(in, Op::prepare(digits));
    }
};

template <typename T, RoundingMode rounding_mode, ScaleMode scale_mode, TieBreakingMode tie_breaking_mode>
struct IntegerRoundingImpl
{
private:
    using Op = IntegerRoundingComputation<T, rounding_mode, scale_mode, tie_breaking_mode>;
    using Container = typename ColumnVector<T>::Container;
    using ContainerView = typename ColumnVector<T>::ContainerView;

    /// 10^digits for digits <= digits10 of T. The `intExp10OfSize` tables end at 10^76 (at 10^153 for the 512-bit
    /// integers), `UInt256` also holds 10^77 (and `UInt512` holds 10^154).
    static T exactIntExp10(int digits) requires is_big_int_v<T>
    {
        constexpr int table_max = sizeof(T) > sizeof(UInt256) ? 153 : 76;
        if (digits > table_max)
            return T(intExp10OfSize<T>(table_max)) * 10;
        return intExp10OfSize<T>(digits);
    }

    static NO_INLINE void applyRuntimeScale(ContainerView in, T scale, Container & out)
    {
        for (size_t i = 0; i < in.size(); ++i)
            Op::compute(&in[i], scale, &out[i]);
    }

public:
    template <size_t scale>
    static NO_INLINE void applyImpl(ContainerView in, Container & out)
    {
        const T * end_in = in.data() + in.size();

        const T * __restrict p_in = in.data();
        T * __restrict p_out = out.data();

#if defined(__aarch64__)
        /// NEON has no 64-bit multiply-high, so a vectorized division by a constant moves every lane through
        /// general purpose registers and `round(Int64)` got 20% slower. Narrower types vectorize well.
        if constexpr (sizeof(T) >= 8)
        {
            _Pragma("clang loop vectorize(disable)")
            while (p_in < end_in)
            {
                Op::compute(p_in, scale, p_out);
                ++p_in;
                ++p_out;
            }
            return;
        }
#endif

        while (p_in < end_in)
        {
            Op::compute(p_in, scale, p_out);
            ++p_in;
            ++p_out;
        }
    }

    static NO_INLINE void apply(ContainerView in, int digits, Container & out)
    {
        if constexpr (scale_mode != ScaleMode::Negative)
        {
            /// `compute` returns the argument.
            applyImpl<1>(in, out);
        }
        else
        {
            if (digits > std::numeric_limits<T>::digits10)
            {
                /// 10^digits does not fit T, so 0 is the only representable result.
                std::fill(out.begin(), out.end(), T(0));
                return;
            }

            if constexpr (is_big_int_v<T>)
            {
                if (digits > 19)
                {
                    applyRuntimeScale(in, exactIntExp10(digits), out);
                    return;
                }
            }

            /// Manual function cloning for compiler to generate integer division by constant.
            switch (intExp10(digits))
            {
                case 1ULL: return applyImpl<1ULL>(in, out);
                case 10ULL: return applyImpl<10ULL>(in, out);
                case 100ULL: return applyImpl<100ULL>(in, out);
                case 1000ULL: return applyImpl<1000ULL>(in, out);
                case 10000ULL: return applyImpl<10000ULL>(in, out);
                case 100000ULL: return applyImpl<100000ULL>(in, out);
                case 1000000ULL: return applyImpl<1000000ULL>(in, out);
                case 10000000ULL: return applyImpl<10000000ULL>(in, out);
                case 100000000ULL: return applyImpl<100000000ULL>(in, out);
                case 1000000000ULL: return applyImpl<1000000000ULL>(in, out);
                case 10000000000ULL: return applyImpl<10000000000ULL>(in, out);
                case 100000000000ULL: return applyImpl<100000000000ULL>(in, out);
                case 1000000000000ULL: return applyImpl<1000000000000ULL>(in, out);
                case 10000000000000ULL: return applyImpl<10000000000000ULL>(in, out);
                case 100000000000000ULL: return applyImpl<100000000000000ULL>(in, out);
                case 1000000000000000ULL: return applyImpl<1000000000000000ULL>(in, out);
                case 10000000000000000ULL: return applyImpl<10000000000000000ULL>(in, out);
                case 100000000000000000ULL: return applyImpl<100000000000000000ULL>(in, out);
                case 1000000000000000000ULL: return applyImpl<1000000000000000000ULL>(in, out);
                case 10000000000000000000ULL: return applyImpl<10000000000000000000ULL>(in, out);
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected 'scale' parameter passed to function");
            }
        }
    }

    static void applyOne(T in, int digits, T & out)
    {
        if constexpr (scale_mode == ScaleMode::Negative)
        {
            if (digits > std::numeric_limits<T>::digits10)
            {
                out = 0;
                return;
            }
            if constexpr (is_big_int_v<T>)
            {
                Op::compute(&in, exactIntExp10(digits), &out);
                return;
            }
        }
        Op::compute(&in, intExp10(digits), &out);
    }
};


template <is_decimal T, RoundingMode rounding_mode, TieBreakingMode tie_breaking_mode>
class DecimalRoundingImpl
{
private:
    using NativeType = typename T::NativeType;
    using Op = IntegerRoundingComputation<NativeType, rounding_mode, ScaleMode::Negative, tie_breaking_mode>;
    using Container = typename ColumnDecimal<T>::Container;
    using ContainerView = typename ColumnDecimal<T>::ContainerView;

public:
    NO_SANITIZE_UNSIGNED_OVERFLOW
    static NO_INLINE void apply(ContainerView in, UInt32 in_scale, Container & out, Scale scale_arg)
    {
        const Int32 digits = static_cast<Int32>(in_scale) - scale_arg;
        if (digits <= 0)
        {
            memcpy(out.data(), in.data(), in.size() * sizeof(T));
        }
        else if (digits > static_cast<Int32>(DecimalUtils::max_precision<T>))
        {
            /// No non-zero multiple of `10^digits` is representable.
            memset(out.data(), 0, in.size() * sizeof(T));
        }
        else
        {
            auto scale = intExp10OfSize<NativeType>(digits);

            const NativeType * __restrict p_in = reinterpret_cast<const NativeType *>(in.data());
            const NativeType * end_in = reinterpret_cast<const NativeType *>(in.data()) + in.size();
            NativeType * __restrict p_out = reinterpret_cast<NativeType *>(out.data());

            /// The division by a runtime scale is done lane by lane anyway.
            _Pragma("clang loop vectorize(disable)")
            while (p_in < end_in)
            {
                Op::compute(p_in, scale, p_out);
                ++p_in;
                ++p_out;
            }
        }
    }

    NO_SANITIZE_UNSIGNED_OVERFLOW
    static void applyOne(NativeType in, UInt32 in_scale, NativeType& out, Scale scale_arg)
    {
        const Int32 digits = static_cast<Int32>(in_scale) - scale_arg;
        if (digits <= 0)
        {
            memcpy(&out, &in, sizeof(T));
        }
        else if (digits > static_cast<Int32>(DecimalUtils::max_precision<T>))
        {
            out = 0;
        }
        else
        {
            auto scale = intExp10OfSize<NativeType>(digits);
            Op::compute(&in, scale, &out);
        }
    }
};

/// The scale argument can have any integer type. Only these functions depend on it: they check the values and return
/// them as `Scale`, so the code that selects the processing algorithm is not compiled for every type of the scale.

/// Whether the scale argument can have this type.
bool isRoundingScaleType(TypeIndex type_index);

/// The scale from a constant column.
Scale getRoundingScale(const ColumnConst & scale_column);

/// The scales of all rows of a column that is not constant.
void getRoundingScales(const IColumn & scale_column, PaddedPODArray<Scale> & scales);

/// Generic dispatcher
template <typename T, RoundingMode rounding_mode, TieBreakingMode tie_breaking_mode>
struct Dispatcher
{
    template <ScaleMode scale_mode>
    using FunctionRoundingImpl = std::conditional_t<is_floating_point<T>,
        FloatRoundingImpl<T, rounding_mode, scale_mode>,
        IntegerRoundingImpl<T, rounding_mode, scale_mode, tie_breaking_mode>>;

    static ColumnPtr apply(const IColumn * value_col, const IColumn * scale_col = nullptr)
    {
        // Non-const value argument:
        const auto * value_col_typed = checkAndGetColumn<ColumnVector<T>>(value_col);
        if (value_col_typed)
        {
            auto col_res = ColumnVector<T>::create();

            typename ColumnVector<T>::Container & vec_res = col_res->getData();
            vec_res.resize(value_col_typed->getData().size());

            if (!vec_res.empty())
            {
                // Const scale argument:
                if (scale_col == nullptr || isColumnConst(*scale_col))
                {
                    const int scale_arg = (scale_col == nullptr) ? 0 : getRoundingScale(assert_cast<const ColumnConst &>(*scale_col));
                    if (scale_arg == 0)
                        FunctionRoundingImpl<ScaleMode::Zero>::apply(value_col_typed->getData(), 0, vec_res);
                    else if (scale_arg > 0)
                        FunctionRoundingImpl<ScaleMode::Positive>::apply(value_col_typed->getData(), scale_arg, vec_res);
                    else
                        FunctionRoundingImpl<ScaleMode::Negative>::apply(value_col_typed->getData(), -scale_arg, vec_res);
                }
                /// Non-const scale argument:
                else
                {
                    PaddedPODArray<Scale> scales;
                    getRoundingScales(*scale_col, scales);

                    const auto & value_data = value_col_typed->getData();
                    const size_t rows = value_data.size();

                    for (size_t i = 0; i < rows; ++i)
                    {
                        const Scale raw_scale = scales[i];

                        if (raw_scale == 0)
                            FunctionRoundingImpl<ScaleMode::Zero>::applyOne(value_data[i], 0, vec_res[i]);
                        else if (raw_scale > 0)
                            FunctionRoundingImpl<ScaleMode::Positive>::applyOne(value_data[i], raw_scale, vec_res[i]);
                        else
                            FunctionRoundingImpl<ScaleMode::Negative>::applyOne(value_data[i], -raw_scale, vec_res[i]);
                    }
                }
            }
            return col_res;
        }
        // Const value argument:
        const auto * value_col_typed_const = checkAndGetColumnConst<ColumnVector<T>>(value_col);
        if (value_col_typed_const)
        {
            auto value_col_full = value_col_typed_const->convertToFullColumn();
            return apply(value_col_full.get(), scale_col);
        }
        return nullptr;
    }
};

/// Dispatcher for Decimal inputs
template <is_decimal T, RoundingMode rounding_mode, TieBreakingMode tie_breaking_mode>
struct Dispatcher<T, rounding_mode, tie_breaking_mode>
{
public:
    static ColumnPtr apply(const IColumn * value_col, const IColumn * scale_col = nullptr)
    {
        // Non-const value argument:
        const auto * value_col_typed = checkAndGetColumn<ColumnDecimal<T>>(value_col);
        if (value_col_typed)
        {
            typename ColumnDecimal<T>::ContainerView vec_src = value_col_typed->getData();

            auto col_res = ColumnDecimal<T>::create(vec_src.size(), value_col_typed->getScale());
            auto & vec_res = col_res->getData();
            vec_res.resize(vec_src.size());

            if (!vec_res.empty())
            {
                /// Const scale argument:
                if (scale_col == nullptr || isColumnConst(*scale_col))
                {
                    const Scale scale_arg = scale_col == nullptr ? Scale(0) : getRoundingScale(assert_cast<const ColumnConst &>(*scale_col));
                    DecimalRoundingImpl<T, rounding_mode, tie_breaking_mode>::apply(vec_src, value_col_typed->getScale(), vec_res, scale_arg);
                }
                /// Non-const scale argument:
                else
                {
                    PaddedPODArray<Scale> scales;
                    getRoundingScales(*scale_col, scales);

                    const size_t rows = vec_src.size();

                    for (size_t i = 0; i < rows; ++i)
                    {
                        DecimalRoundingImpl<T, rounding_mode, tie_breaking_mode>::applyOne(value_col_typed->getElement(i), value_col_typed->getScale(),
                            reinterpret_cast<typename ColumnDecimal<T>::NativeT&>(col_res->getElement(i)), scales[i]);
                    }
                }
            }

            return col_res;
        }
        // Const value argument:
        const auto * value_col_typed_const = checkAndGetColumnConst<ColumnDecimal<T>>(value_col);
        if (value_col_typed_const)
        {
            auto value_col_full = value_col_typed_const->convertToFullColumn();
            return apply(value_col_full.get(), scale_col);
        }
        return nullptr;
    }
};

/// Functions that round the value of an input parameter of type (U)Int8/16/32/64, Float32/64 or Decimal32/64/128.
/// Accept an additional optional parameter of type (U)Int8/16/32/64 (0 by default).
template <typename Name, RoundingMode rounding_mode, TieBreakingMode tie_breaking_mode>
class FunctionRounding final : public IFunction
{
public:
    static constexpr auto name = Name::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionRounding>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        return arguments.size() > 1 && !arguments[1].is_const;
    }
    /// A row whose result is NULL, or an unused dictionary entry of a `LowCardinality` argument, may hold a scale that
    /// is out of range, and `executeImpl` would throw for it
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        return arguments.size() < 2 || isColumnConst(*arguments[1].column);
    }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(T : Number, [NativeInteger]) -> T";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        const ColumnWithTypeAndName & value_arg = arguments[0];

        const IColumn * scale_column = nullptr;
        if (arguments.size() > 1)
        {
            if (!isRoundingScaleType(arguments[1].type->getTypeId()))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Scale argument for rounding functions must have integer type");
            scale_column = arguments[1].column.get();
        }

        ColumnPtr res;
        auto call_data = [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using DataType = typename Types::RightType;

            res = Dispatcher<DataType, rounding_mode, tie_breaking_mode>::apply(value_arg.column.get(), scale_column);
            return true;
        };

        TypeIndex left_index = value_arg.type->getTypeId();
        if (!callOnBasicType<void, true, true, true, false>(left_index, call_data))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", value_arg.name, getName());

        return res;
    }

    /// Rounding of a native number cannot throw: an integer that does not fit its type wraps around or stops at the
    /// largest multiple of the scale, and a scale beyond the digits of the type gives zero. But a scale that is not
    /// a value of `Scale` throws (see `getRoundingScales`), so the scale has to be a constant that is known to be one.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.empty() || arguments.size() > 2 || !isNativeNumber(removeNullable(removeLowCardinality(arguments[0].type))))
            return {};

        if (arguments.size() == 2)
        {
            if (!arguments[1].column)
                return {};

            if (!tryGetConstantScale(*arguments[1].column))
                return {};
        }
        return false;
    }

    [[nodiscard]] bool isIdempotent(const ColumnsWithTypeAndName & sample_columns) const override
    {
        const auto scale = sample_columns.size() > 1 ? tryGetConstantScale(*sample_columns[1].column) : std::optional<Scale>(0);
        if (!scale)
            return false;

        const WhichDataType which(removeLowCardinalityAndNullable(sample_columns[0].type));
        /// `BFloat16` loses digits in each multiplication and division by the scale: `round(1000, 2)` is 996.
        if (which.isBFloat16() && *scale != 0)
            return false;

        /// Next to the limits of a signed type, the result of rounding away from zero wraps around and is not a rounded value.
        return rounding_mode == RoundingMode::Trunc || which.isFloat() || which.isUInt() || (which.isInt() && *scale >= 0);
    }

    /// `floor`, `ceil` and `trunc` can change their own result: `floor(0.29, 2)` is 0.28, because `0.29 * 100` is less than 29.
    /// `round` does not: its result is nearest to `k / 10^N` for an integer `k`, and times 10^N it is closer than 0.5 to `k`, if `k` is not too large.
    [[nodiscard]] ColumnPtr getPossibleResults(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const override
    {
        const WhichDataType which(removeLowCardinalityAndNullable(arguments[0].type));
        const auto scale = arguments.size() > 1 ? tryGetConstantScale(*arguments[1].column) : std::optional<Scale>(0);
        if (!which.isNativeFloat() || !scale || *scale == 0)
            return nullptr;

        /// `FloatRoundingLargeScale` computes in another way.
        if (std::abs(*scale) > std::numeric_limits<UInt64>::digits10)
            return ColumnUInt8::create(input_rows_count, UInt8(1));

        const ColumnPtr values = removeNullable(arguments[0].column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality());
        if (which.isFloat32())
            return getPossibleResultsImpl(assert_cast<const ColumnFloat32 &>(*values), *scale, 0x1p22);
        return getPossibleResultsImpl(assert_cast<const ColumnFloat64 &>(*values), *scale, 0x1p51);
    }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override
    {
        return true;
    }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        if (isNaNField(left) || isNaNField(right))
            return {};

        /** A signed integer is rounded in its own type, and with a negative scale the result can be outside of the
          * type. Then it wraps around: `round(toInt8(-128), -1)` is 126, and `ceil(toInt8(121), -1)` is -126.
          * So these functions are not monotonic over all the values of a signed integer, only away from its limits:
          * `floor` away from the minimum, `ceil` away from the maximum, `round` away from both. `trunc` rounds
          * towards zero, so its result is always in the type.
          *
          * The scale is not known here. For every scale, the result is in the type for the values up to the largest
          * multiple of the largest power of ten of the type (100 for `Int8`, 30000 for `Int16`): it is a multiple
          * of every smaller power of ten as well, and for a larger scale the result is zero.
          *
          * An unsigned integer does not wrap around: its result is the largest multiple of the scale instead.
          */
        const IDataType * nested_type = &type;
        if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(nested_type))
            nested_type = low_cardinality_type->getDictionaryType().get();
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(nested_type))
            nested_type = nullable_type->getNestedType().get();

        const WhichDataType which(*nested_type);
        if (which.isInt() && rounding_mode != RoundingMode::Trunc)
        {
            if (!which.isNativeInt())
                return {};

            const Int64 max_value = std::numeric_limits<Int64>::max() >> (8 * (sizeof(Int64) - nested_type->getSizeOfValueInMemory()));
            Int64 power_of_ten = 1;
            while (power_of_ten <= max_value / 10)
                power_of_ten *= 10;
            const Int64 largest_multiple = max_value / power_of_ten * power_of_ten;

            const bool can_wrap_at_minimum = rounding_mode != RoundingMode::Ceil;
            const bool can_wrap_at_maximum = rounding_mode != RoundingMode::Floor;
            if (can_wrap_at_minimum && (left.isNull() || !accurateLessOrEqual(Field(-largest_multiple), left)))
                return {};
            if (can_wrap_at_maximum && (right.isNull() || !accurateLessOrEqual(right, Field(largest_multiple))))
                return {};
            return { .is_monotonic = true };
        }

        return { .is_monotonic = true, .is_always_monotonic = true };
    }

private:
    /// A constant scale for which the function does not throw (see `getRoundingScale`).
    static std::optional<Scale> tryGetConstantScale(const IColumn & scale_column)
    {
        const Field scale = scale_column[0];
        if ((scale.getType() != Field::Types::Int64 && scale.getType() != Field::Types::UInt64)
            || !accurateLessOrEqual(Field(Int64(std::numeric_limits<Scale>::min())), scale)
            || !accurateLessOrEqual(scale, Field(Int64(std::numeric_limits<Scale>::max()))))
            return {};
        return static_cast<Scale>(scale.safeGet<Int64>());
    }

    template <typename T>
    static ColumnPtr getPossibleResultsImpl(const ColumnVector<T> & values, Scale scale, Float64 max_scaled_value)
    {
        const size_t rows = values.size();
        const ColumnPtr scale_column = ColumnConst::create(ColumnVector<Scale>::create(1, scale), rows);
        const ColumnPtr rounded = Dispatcher<T, RoundingMode::Round, TieBreakingMode::Auto>::apply(&values, scale_column.get());
        const auto & rounded_data = assert_cast<const ColumnVector<T> &>(*rounded).getData();

        auto res = ColumnUInt8::create(rows);
        const Float64 power = std::pow(10.0, scale);
        for (size_t i = 0; i < rows; ++i)
        {
            const T value = values.getElement(i);
            res->getData()[i] = rounded_data[i] == value || !(std::abs(Float64(value)) * power < max_scaled_value);
        }
        return res;
    }
};


/// Rounds down to a number within explicitly specified array.
/// If the value is less than the minimal bound - returns the minimal bound.
class FunctionRoundDown final : public IFunction
{
public:
    static constexpr auto name = "roundDown";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionRoundDown>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return false; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(X : Number, const Array(B : Number)) -> leastSupertype(X, B)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const DataTypePtr & type_x = arguments[0];

        if (!isNumber(type_x))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Unsupported type {} of first argument of function {}, must be numeric type.",
                            type_x->getName(), getName());

        const DataTypeArray * type_arr = checkAndGetDataType<DataTypeArray>(arguments[1].get());

        if (!type_arr)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Second argument of function {}, must be array of boundaries to round to.", getName());

        const auto type_arr_nested = type_arr->getNestedType();

        if (!isNumber(type_arr_nested))
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Elements of array of second argument of function {} must be numeric type.", getName());
        }
        return getLeastSupertype(DataTypes{type_x, type_arr_nested});
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t) const override
    {
        auto in_column = arguments[0].column;
        const auto & in_type = arguments[0].type;

        auto array_column = arguments[1].column;
        const auto & array_type = arguments[1].type;

        const auto & return_type = result_type;
        auto column_result = return_type->createColumn();
        auto * out = column_result.get();

        if (!in_type->equals(*return_type))
            in_column = castColumn(arguments[0], return_type);

        if (!array_type->equals(*return_type))
            array_column = castColumn(arguments[1], make_intrusive<DataTypeArray>(return_type));

        const auto * in = in_column.get();
        auto boundaries = typeid_cast<const ColumnConst &>(*array_column).getValue<Array>();
        size_t num_boundaries = boundaries.size();
        if (!num_boundaries)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty array is illegal for boundaries in {} function", getName());

        if (!executeNum<UInt8>(in, out, boundaries)
            && !executeNum<UInt16>(in, out, boundaries)
            && !executeNum<UInt32>(in, out, boundaries)
            && !executeNum<UInt64>(in, out, boundaries)
            && !executeNum<Int8>(in, out, boundaries)
            && !executeNum<Int16>(in, out, boundaries)
            && !executeNum<Int32>(in, out, boundaries)
            && !executeNum<Int64>(in, out, boundaries)
            && !executeNum<Float32>(in, out, boundaries)
            && !executeNum<Float64>(in, out, boundaries)
            && !executeDecimal<Decimal32>(in, out, boundaries)
            && !executeDecimal<Decimal64>(in, out, boundaries)
            && !executeDecimal<Decimal128>(in, out, boundaries)
            && !executeDecimal<Decimal256>(in, out, boundaries)
            && !executeDecimal<Decimal512>(in, out, boundaries))
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", in->getName(), getName());
        }

        return column_result;
    }

private:
    template <typename T>
    bool executeNum(const IColumn * in_untyped, IColumn * out_untyped, const Array & boundaries) const
    {
        const auto in = checkAndGetColumn<ColumnVector<T>>(in_untyped);
        auto out = typeid_cast<ColumnVector<T> *>(out_untyped);
        if (!in || !out)
            return false;

        executeImplNumToNum(in->getData(), out->getData(), boundaries);
        return true;
    }

    template <typename T>
    bool executeDecimal(const IColumn * in_untyped, IColumn * out_untyped, const Array & boundaries) const
    {
        const auto in = checkAndGetColumn<ColumnDecimal<T>>(in_untyped);
        auto out = typeid_cast<ColumnDecimal<T> *>(out_untyped);
        if (!in || !out)
            return false;

        executeImplNumToNum(in->getData(), out->getData(), boundaries);
        return true;
    }

    template <typename Container>
    void NO_INLINE executeImplNumToNum(PaddedSpan<const typename Container::value_type> src, Container & dst, const Array & boundaries) const
    {
        using ValueType = typename Container::value_type;
        VectorWithMemoryTracking<ValueType> boundary_values;
        boundary_values.reserve(boundaries.size());
        for (const auto & boundary_field : boundaries)
        {
            auto boundary = static_cast<ValueType>(boundary_field.safeGet<ValueType>());
            /// Drop NaN boundaries: they have no position in the ordering, so keeping them
            /// would break the strict-weak-ordering contract of `::sort` below.
            if constexpr (is_floating_point<ValueType>)
                if (isNaN(boundary))
                    continue;
            boundary_values.push_back(boundary);
        }

        size_t size = src.size();
        dst.resize(size);

        /// No finite boundary to round to (every boundary was NaN). Reachable only for
        /// floating-point ValueType.
        if (boundary_values.empty())
        {
            for (size_t i = 0; i < size; ++i)
                dst[i] = NaNOrZero<ValueType>();
            return;
        }

        ::sort(boundary_values.begin(), boundary_values.end());
        boundary_values.erase(std::unique(boundary_values.begin(), boundary_values.end()), boundary_values.end());

        /// NaN inputs have no defined position in the boundary ordering: every comparison
        /// against NaN is false, which breaks both the linear-search carry-over hint and
        /// `std::upper_bound`'s strict-weak-ordering contract. Propagate NaN through
        /// unchanged so the result is the same in scalar and vector paths.
        if (boundary_values.size() < 32)    /// Just a guess
        {
            /// Linear search with value on previous iteration as a hint.
            /// Not optimal if the size of list is large and distribution of values is uniform random.

            auto begin = boundary_values.begin();
            auto end = boundary_values.end();
            auto it = begin + (end - begin) / 2;

            for (size_t i = 0; i < size; ++i)
            {
                auto value = src[i];

                if constexpr (is_floating_point<ValueType>)
                {
                    if (isNaN(value))
                    {
                        dst[i] = value;
                        continue;
                    }
                }

                if (*it < value)
                {
                    while (it != end && *it <= value)
                        ++it;
                    if (it != begin)
                        --it;
                }
                else
                {
                    while (*it > value && it != begin)
                        --it;
                }

                dst[i] = *it;
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
            {
                if constexpr (is_floating_point<ValueType>)
                {
                    if (isNaN(src[i]))
                    {
                        dst[i] = src[i];
                        continue;
                    }
                }

                auto it = std::upper_bound(boundary_values.begin(), boundary_values.end(), src[i]);
                if (it == boundary_values.end())
                {
                    dst[i] = boundary_values.back();
                }
                else if (it == boundary_values.begin())
                {
                    dst[i] = boundary_values.front();
                }
                else
                {
                    dst[i] = *(it - 1);
                }
            }
        }
    }
};


struct NameRound { static constexpr auto name = "round"; };
struct NameRoundBankers { static constexpr auto name = "roundBankers"; };
struct NameCeil { static constexpr auto name = "ceil"; };
struct NameFloor { static constexpr auto name = "floor"; };
struct NameTrunc { static constexpr auto name = "trunc"; };

using FunctionRound = FunctionRounding<NameRound, RoundingMode::Round, TieBreakingMode::Auto>;
using FunctionRoundBankers = FunctionRounding<NameRoundBankers, RoundingMode::Round, TieBreakingMode::Bankers>;
using FunctionFloor = FunctionRounding<NameFloor, RoundingMode::Floor, TieBreakingMode::Auto>;
using FunctionCeil = FunctionRounding<NameCeil, RoundingMode::Ceil, TieBreakingMode::Auto>;
using FunctionTrunc = FunctionRounding<NameTrunc, RoundingMode::Trunc, TieBreakingMode::Auto>;

}
