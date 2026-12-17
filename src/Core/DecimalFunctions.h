#pragma once

#include <Core/Types.h>
#include <Core/AccurateComparison.h>
#include <Common/Exception.h>
#include <Common/intExp.h>
#include <base/arithmeticOverflow.h>

#include <cmath>
#include <limits>
#include <type_traits>


namespace DB
{

template <typename T>
class DataTypeNumber;

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ARGUMENT_OUT_OF_BOUND;
}

namespace DecimalUtils
{

inline constexpr size_t min_precision = 1;
template <typename T> inline constexpr size_t max_precision = 0;
template <> inline constexpr size_t max_precision<Decimal32> = 9;
template <> inline constexpr size_t max_precision<Decimal64> = 18;
template <> inline constexpr size_t max_precision<DateTime64> = 18;
template <> inline constexpr size_t max_precision<Time64> = 18;
template <> inline constexpr size_t max_precision<Decimal128> = 38;
template <> inline constexpr size_t max_precision<Decimal256> = 76;
template <> inline constexpr size_t max_precision<Decimal512> = 153;

template <typename T>
inline auto scaleMultiplier(UInt32 scale)
{
    if constexpr (std::is_same_v<T, Int32> || std::is_same_v<T, Decimal32>)
        return common::exp10_i32(scale);
    else if constexpr (std::is_same_v<T, Int64> || std::is_same_v<T, Decimal64> || std::is_same_v<T, DateTime64> || std::is_same_v<T, Time64>)
        return common::exp10_i64(scale);
    else if constexpr (std::is_same_v<T, Int128> || std::is_same_v<T, Decimal128>)
        return common::exp10_i128(scale);
    else if constexpr (std::is_same_v<T, Int256> || std::is_same_v<T, Decimal256>)
        return common::exp10_i256(scale);
    else if constexpr (std::is_same_v<T, Int512> || std::is_same_v<T, Decimal512>)
        return common::exp10_i512(scale);
}


/** Components of DecimalX value:
 * whole - represents whole part of decimal, can be negative or positive.
 * fractional - for fractional part of decimal.
 *
 *  0.123 represents  0 /  0.123
 * -0.123 represents  0 / -0.123
 * -1.123 represents -1 /  0.123
 */
template <typename DecimalType>
struct DecimalComponents
{
    using T = typename DecimalType::NativeType;
    T whole;
    T fractional;
};

/// Traits used for determining final Type/Precision/Scale for certain math operations on decimals.
template <typename T>
struct DataTypeDecimalTrait
{
    using FieldType = T;
    const UInt32 precision;
    const UInt32 scale;

    DataTypeDecimalTrait(UInt32 precision_, UInt32 scale_)
        : precision(precision_),
          scale(scale_)
    {}

    /// @returns multiplier for U to become T with correct scale
    template <typename U>
    [[nodiscard]] T scaleFactorFor(const DataTypeDecimalTrait<U> & x, bool) const
    {
        if (scale < x.scale)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Decimal result's scale is less than argument's one");
        const UInt32 scale_delta = scale - x.scale; /// scale_delta >= 0
        return DecimalUtils::scaleMultiplier<typename T::NativeType>(scale_delta);
    }
};

/// Calculates result = x * multiplier + delta.
/// If the multiplication or the addition overflows, returns false or throws DECIMAL_OVERFLOW.
template <typename T, bool throw_on_error>
ALWAYS_INLINE inline bool multiplyAdd(const T & x, const T & multiplier, const T & delta, T & result)
{
    T multiplied = 0;
    if (common::mulOverflow(x, multiplier, multiplied))
    {
        if constexpr (throw_on_error)
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
        return false;
    }

    if (common::addOverflow(multiplied, delta, result))
    {
        if constexpr (throw_on_error)
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
        return false;
    }

    return true;
}

template <typename T>
ALWAYS_INLINE inline T multiplyAdd(const T & x, const T & multiplier, const T & delta)
{
    T res;
    multiplyAdd<T, true>(x, multiplier, delta, res);
    return res;
}

template <typename T>
inline bool tryMultiplyAdd(const T & x, const T & multiplier, const T & delta, T & result)
{
    return multiplyAdd<T, false>(x, multiplier, delta, result);
}

/** Make a decimal value from whole and fractional components with given scale multiplier.
  * where scale_multiplier = scaleMultiplier<T>(scale)
  * this is to reduce number of calls to scaleMultiplier when scale is known.
  *
  * Sign of `whole` controls sign of result: negative whole => negative result, positive whole => positive result.
  * Sign of `fractional` is expected to be positive, otherwise result is undefined.
  * If `scale` is to big (scale > max_precision<DecimalType::NativeType>), result is undefined.
  */

template <typename DecimalType, bool throw_on_error>
inline bool decimalFromComponentsWithMultiplierImpl(
    const typename DecimalType::NativeType & whole,
    const typename DecimalType::NativeType & fractional,
    typename DecimalType::NativeType scale_multiplier,
    DecimalType & result)
{
    using T = typename DecimalType::NativeType;
    const auto fractional_sign = whole < 0 ? -1 : 1;
    T value;
    if (!multiplyAdd<T, throw_on_error>(
            whole, scale_multiplier, fractional_sign * (fractional % scale_multiplier), value))
        return false;
    result = DecimalType(value);
    return true;
}

template <typename DecimalType>
inline DecimalType decimalFromComponentsWithMultiplier(
        const typename DecimalType::NativeType & whole,
        const typename DecimalType::NativeType & fractional,
        typename DecimalType::NativeType scale_multiplier)
{
    DecimalType result{};
    decimalFromComponentsWithMultiplierImpl<DecimalType, true>(whole, fractional, scale_multiplier, result);
    return result;
}

template <typename DecimalType>
inline bool tryGetDecimalFromComponentsWithMultiplier(
    const typename DecimalType::NativeType & whole,
    const typename DecimalType::NativeType & fractional,
    typename DecimalType::NativeType scale_multiplier,
    DecimalType & result)
{
    return decimalFromComponentsWithMultiplierImpl<DecimalType, false>(whole, fractional, scale_multiplier, result);
}

template <typename DecimalType>
inline DecimalType decimalFromComponentsWithMultiplier(
        const DecimalComponents<DecimalType> & components,
        typename DecimalType::NativeType scale_multiplier)
{
    return decimalFromComponentsWithMultiplier<DecimalType>(components.whole, components.fractional, scale_multiplier);
}

template <typename DecimalType>
inline bool tryGetDecimalFromComponentsWithMultiplier(
    const DecimalComponents<DecimalType> & components,
    typename DecimalType::NativeType scale_multiplier,
    DecimalType & result)
{
    return tryGetDecimalFromComponentsWithMultiplier<DecimalType>(components.whole, components.fractional, scale_multiplier, result);
}


/** Make a decimal value from whole and fractional components with given scale.
 *
 * @see `decimalFromComponentsWithMultiplier` for details.
 */
template <typename DecimalType>
inline DecimalType decimalFromComponents(
        const typename DecimalType::NativeType & whole,
        const typename DecimalType::NativeType & fractional,
        UInt32 scale)
{
    using T = typename DecimalType::NativeType;

    return decimalFromComponentsWithMultiplier<DecimalType>(whole, fractional, scaleMultiplier<T>(scale));
}

template <typename DecimalType>
inline bool tryGetDecimalFromComponents(
    const typename DecimalType::NativeType & whole,
    const typename DecimalType::NativeType & fractional,
    UInt32 scale,
    DecimalType & result)
{
    using T = typename DecimalType::NativeType;

    return tryGetDecimalFromComponentsWithMultiplier<DecimalType>(whole, fractional, scaleMultiplier<T>(scale), result);
}

/** Make a decimal value from whole and fractional components with given scale.
 * @see `decimalFromComponentsWithMultiplier` for details.
 */
template <typename DecimalType>
inline DecimalType decimalFromComponents(
        const DecimalComponents<DecimalType> & components,
        UInt32 scale)
{
    return decimalFromComponents<DecimalType>(components.whole, components.fractional, scale);
}

template <typename DecimalType>
inline bool tryGetDecimalFromComponents(
    const DecimalComponents<DecimalType> & components,
    UInt32 scale,
    DecimalType & result)
{
    return tryGetDecimalFromComponents<DecimalType>(components.whole, components.fractional, scale, result);
}

/** Specialized DateTime64 construction functions that correctly handle pre-epoch dates.
 * These functions ensure fractional parts are always treated as positive additive components,
 * which is essential for correct DateTime64 representation of pre-epoch timestamps.
 */
template <bool throw_on_error>
inline bool dateTimeFromComponentsWithMultiplierImpl(
    const Int64 & whole_seconds,
    const Int64 & fractional,
    DateTime64::NativeType scale_multiplier,
    DateTime64 & result)
{
    using T = DateTime64::NativeType;
    T result_value = 0;

    if (!multiplyAdd<T, throw_on_error>(
            T(whole_seconds), scale_multiplier, fractional % scale_multiplier, result_value))
        return false;

    result = DateTime64(result_value);
    return true;
}

inline DateTime64 dateTimeFromComponentsWithMultiplier(
    const Int64 & whole_seconds,
    const Int64 & fractional,
    DateTime64::NativeType scale_multiplier)
{
    DateTime64 result;
    dateTimeFromComponentsWithMultiplierImpl<true>(whole_seconds, fractional, scale_multiplier, result);
    return result;
}

inline bool tryGetDateTimeFromComponentsWithMultiplier(
    const Int64 & whole_seconds,
    const Int64 & fractional,
    DateTime64::NativeType scale_multiplier,
    DateTime64 & result)
{
    return dateTimeFromComponentsWithMultiplierImpl<false>(whole_seconds, fractional, scale_multiplier, result);
}

inline DateTime64 dateTimeFromComponents(
    const Int64 & whole_seconds,
    const Int64 & fractional,
    UInt32 scale)
{
    return dateTimeFromComponentsWithMultiplier(whole_seconds, fractional, scaleMultiplier<DateTime64>(scale));
}

inline bool tryGetDateTimeFromComponents(
    const Int64 & whole_seconds,
    const Int64 & fractional,
    UInt32 scale,
    DateTime64 & result)
{
    return tryGetDateTimeFromComponentsWithMultiplier(whole_seconds, fractional, scaleMultiplier<DateTime64>(scale), result);
}

/** Split decimal into whole and fractional parts with given scale_multiplier.
 * This is an optimization to reduce number of calls to scaleMultiplier on known scale.
 */
template <typename DecimalType>
inline DecimalComponents<DecimalType> splitWithScaleMultiplier(
        const DecimalType & decimal,
        typename DecimalType::NativeType scale_multiplier)
{
    using T = typename DecimalType::NativeType;
    const auto whole = decimal.value / scale_multiplier;
    auto fractional = decimal.value % scale_multiplier;
    if (whole && fractional < T(0))
        fractional *= T(-1);

    return {whole, fractional};
}

/// Split decimal into components: whole and fractional part, @see `DecimalComponents` for details.
template <typename DecimalType>
inline DecimalComponents<DecimalType> split(const DecimalType & decimal, UInt32 scale)
{
    if (scale == 0)
    {
        return {decimal.value, 0};
    }
    return splitWithScaleMultiplier(decimal, scaleMultiplier<typename DecimalType::NativeType>(scale));
}

/// 10^19 is the largest power of ten that fits in 64 bits.
inline constexpr UInt32 max_scale_of_64_bit_multiplier = 19;

/// Whether the multiplier of a `Decimal128` scale takes more than 64 bits. The 128-bit division by such a divisor
/// is a loop over the bits of the quotient (`__udivmodti4`), which takes tens of nanoseconds, while the division
/// by a divisor of 64 bits is one or two `div` instructions.
inline constexpr bool hasWideMultiplier128(UInt32 scale)
{
    return scale > max_scale_of_64_bit_multiplier && scale <= max_precision<Decimal128>;
}

/// `value / 10^scale` for a `Decimal128` scale with a wide multiplier (see `hasWideMultiplier128`).
/// Truncating divisions by positive numbers compose, and both of these multipliers fit in 64 bits.
/// Out of line, so that `getWholePart` and `getFractionalPart` stay small in the loops they are inlined into.
NO_INLINE inline Int128 divideByWideMultiplier128(Int128 value, UInt32 scale)
{
    return value / scaleMultiplier<Int128>(max_scale_of_64_bit_multiplier)
        / scaleMultiplier<Int128>(scale - max_scale_of_64_bit_multiplier);
}

/** Get whole part from decimal.
 *
 * Sign of result follows sign of `decimal` value.
 * If scale is to big, result is undefined.
 *
 * With `may_have_wide_scale`, a `Decimal128` scale with a wide multiplier (see `hasWideMultiplier128`) takes two
 * 64-bit divisions instead. It is for the callers that branch on the scale already, so that the other scales run
 * the same code as without it.
 */
template <typename DecimalType, bool may_have_wide_scale = false>
inline typename DecimalType::NativeType getWholePart(const DecimalType & decimal, UInt32 scale)
{
    if (scale == 0)
        return decimal.value;

    using T = typename DecimalType::NativeType;
    if constexpr (may_have_wide_scale)
    {
        static_assert(std::is_same_v<T, Int128>);
        if (hasWideMultiplier128(scale))
        {
            const T multiplier = scaleMultiplier<T>(scale);
            if (decimal.value < multiplier && decimal.value > -multiplier)
                return T(0);
            return divideByWideMultiplier128(decimal.value, scale);
        }
    }

    return decimal.value / scaleMultiplier<T>(scale);
}


template <typename DecimalType, bool keep_sign = false>
inline typename DecimalType::NativeType getFractionalPartWithScaleMultiplier(
        const DecimalType & decimal,
        typename DecimalType::NativeType scale_multiplier)
{
    using T = typename DecimalType::NativeType;

    /// There's UB with min integer value here. But it does not matter for Decimals cause they use not full integer ranges.
    /// Anycase we make modulo before compare to make scale_multiplier > 1 unaffected.
    T result = decimal.value % scale_multiplier;
    if constexpr (!keep_sign)
        if (decimal.value / scale_multiplier && result < T(0))
            result = -result;

    return result;
}

/** Get fractional part from decimal
 *
 * Result is always positive.
 * If scale is to big, result is undefined.
 * `may_have_wide_scale`: see `getWholePart`.
 */
template <typename DecimalType, bool may_have_wide_scale = false>
inline typename DecimalType::NativeType getFractionalPart(const DecimalType & decimal, UInt32 scale)
{
    if (scale == 0)
        return 0;

    using T = typename DecimalType::NativeType;
    if constexpr (may_have_wide_scale)
    {
        static_assert(std::is_same_v<T, Int128>);
        if (hasWideMultiplier128(scale))
        {
            /// The remainder, without the slow division by the multiplier: see `getWholePart`.
            /// As below, the sign is kept when the whole part is zero.
            const T multiplier = scaleMultiplier<T>(scale);
            if (decimal.value < multiplier && decimal.value > -multiplier)
                return decimal.value;
            const T result = decimal.value - divideByWideMultiplier128(decimal.value, scale) * multiplier;
            return result < T(0) ? -result : result;
        }
    }

    return getFractionalPartWithScaleMultiplier(decimal, scaleMultiplier<T>(scale));
}

/// Decimal to integer/float conversion
/// `may_have_wide_scale`: see `getWholePart`.
template <typename To, typename DecimalType, typename ReturnType, bool may_have_wide_scale = false>
ReturnType convertToImpl(const DecimalType & decimal, UInt32 scale, To & result)
{
    using DecimalNativeType = typename DecimalType::NativeType;
    static constexpr bool throw_exception = std::is_void_v<ReturnType>;

    if constexpr (is_floating_point<To>)
    {
        /// Float64 is enough to accommodate the digits of the biggest decimal (with possible precision loss),
        /// while Float32 is not enough, and it can overflow to infinity.
        result = static_cast<To>(static_cast<Float64>(decimal.value) / static_cast<Float64>(scaleMultiplier<DecimalNativeType>(scale)));
    }
    else if constexpr (is_integer<To> && (sizeof(To) >= sizeof(DecimalNativeType)))
    {
        DecimalNativeType whole = getWholePart<DecimalType, may_have_wide_scale>(decimal, scale);

        if constexpr (is_unsigned_v<To>)
        {
            if (whole < 0)
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Convert overflow");
                else
                    return ReturnType(false);
            }
        }

        result = static_cast<To>(whole);
    }
    else if constexpr (is_integer<To>)
    {
        using CastTo = std::conditional_t<(is_big_int_v<DecimalNativeType> && std::is_same_v<To, UInt8>), uint8_t, To>;

        const DecimalNativeType whole = getWholePart<DecimalType, may_have_wide_scale>(decimal, scale);

        static const constexpr CastTo min_to = std::numeric_limits<To>::min();
        static const constexpr CastTo max_to = std::numeric_limits<To>::max();

        if (whole < min_to || whole > max_to)
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Convert overflow");
            else
                return ReturnType(false);
        }

        result = static_cast<CastTo>(whole);
    }

    return ReturnType(true);
}


template <typename To, typename DecimalType>
To convertTo(const DecimalType & decimal, UInt32 scale)
{
    To result;
    convertToImpl<To, DecimalType, void>(decimal, scale, result);
    return result;
}

template <typename To, typename DecimalType>
bool tryConvertTo(const DecimalType & decimal, UInt32 scale, To & result)
{
    return convertToImpl<To, DecimalType, bool>(decimal, scale, result);
}

/// Whether the conversion of `decimal` to the floating-point type `To` is exact: rounding the converted value
/// back to the nearest tick of `scale` restores `decimal`. All decimals within the resolution of `To` convert
/// to the same value, and this holds for exactly one of them. The ticks are restored by rounding rather than
/// by the truncation of `convertToDecimal`: the nearest double to `0.29` lies below it, so truncating its
/// product with the multiplier would restore `0.28` and reject a conversion that `To` represents as well as
/// it can.
template <is_floating_point To, typename DecimalType>
bool convertsToFloatExactly(const DecimalType & decimal, UInt32 scale)
{
    using NativeType = typename DecimalType::NativeType;
    const Float64 multiplier = static_cast<Float64>(scaleMultiplier<NativeType>(scale));
    const Float64 restored_ticks = std::round(static_cast<Float64>(convertTo<To>(decimal, scale)) * multiplier);
    NativeType restored{};
    return accurate::convertNumeric(restored_ticks, restored) && restored == decimal.value;
}

template <bool is_multiply, bool is_division, typename T, typename U, template <typename> typename DecimalType>
inline auto binaryOpResult(const DecimalType<T> & tx, const DecimalType<U> & ty)
{
    UInt32 scale{};
    if constexpr (is_multiply)
        scale = tx.getScale() + ty.getScale();
    else if constexpr (is_division)
        scale = tx.getScale();
    else
        scale = (tx.getScale() > ty.getScale() ? tx.getScale() : ty.getScale());

    if constexpr (sizeof(T) < sizeof(U))
        return DataTypeDecimalTrait<U>(DecimalUtils::max_precision<U>, scale);
    else
        return DataTypeDecimalTrait<T>(DecimalUtils::max_precision<T>, scale);
}

template <bool, bool, typename T, typename U, template <typename> typename DecimalType>
inline DataTypeDecimalTrait<T> binaryOpResult(const DecimalType<T> & tx, const DataTypeNumber<U> &)
{
    return DataTypeDecimalTrait<T>(DecimalUtils::max_precision<T>, tx.getScale());
}

template <bool, bool, typename T, typename U, template <typename> typename DecimalType>
inline DataTypeDecimalTrait<U> binaryOpResult(const DataTypeNumber<T> &, const DecimalType<U> & ty)
{
    return DataTypeDecimalTrait<U>(DecimalUtils::max_precision<U>, ty.getScale());
}

/// Returns the current time.
DateTime64 getCurrentDateTime64(UInt32 scale);

}

}
