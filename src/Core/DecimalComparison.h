#pragma once

#include <Columns/ColumnConst.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Common/TargetSpecific.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/DecimalFunctions.h>
#include <Core/DecimalScaleBounds.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <base/arithmeticOverflow.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int DECIMAL_OVERFLOW;
}


inline bool allowDecimalComparison(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    if (isColumnedAsDecimal(left_type))
    {
        if (isColumnedAsDecimal(right_type) || isNotDecimalButComparableToDecimal(right_type))
            return true;
    }
    else if (isNotDecimalButComparableToDecimal(left_type) && isColumnedAsDecimal(right_type))
    {
        return true;
    }
    return false;
}

template <size_t> struct ConstructDecInt;
template <> struct ConstructDecInt<1> { using Type = Int32; };
template <> struct ConstructDecInt<2> { using Type = Int32; };
template <> struct ConstructDecInt<4> { using Type = Int32; };
template <> struct ConstructDecInt<8> { using Type = Int64; };
template <> struct ConstructDecInt<16> { using Type = Int128; };
template <> struct ConstructDecInt<32> { using Type = Int256; };
template <> struct ConstructDecInt<64> { using Type = Int512; };

template <typename T, typename U>
struct DecCompareInt
{
    using Type = typename ConstructDecInt<(!is_decimal<U> || sizeof(T) > sizeof(U)) ? sizeof(T) : sizeof(U)>::Type;
    using TypeA = Type;
    using TypeB = Type;
};

/** Compares a 512-bit integer with the decimal `decimal_value / scale_multiplier`: the result is negative if
  * the integer is less, zero if they are equal, and positive if the integer is greater.
  * The decimal is split into its integer part and the rest, which has the same sign and is less than one
  * in absolute value. The integer is compared with the integer part, and if they are equal, with the rest.
  * Nothing is multiplied, so there is no overflow, and it does not matter that half of the values of `UInt512`
  * are above the maximum of `Int512`: the comparison is exact for every pair of values.
  */
template <typename Integer>
requires (std::is_same_v<Integer, Int512> || std::is_same_v<Integer, UInt512>)
int compare512BitIntegerWithDecimal(const Integer & integer, const Int512 & decimal_value, const Int512 & scale_multiplier)
{
    const Int512 integer_part = decimal_value / scale_multiplier;
    const Int512 rest = decimal_value - integer_part * scale_multiplier;

    if constexpr (std::is_same_v<Integer, UInt512>)
    {
        if (integer_part < 0)
            return 1;

        const UInt512 unsigned_integer_part = static_cast<UInt512>(integer_part);
        if (integer != unsigned_integer_part)
            return integer < unsigned_integer_part ? -1 : 1;
    }
    else
    {
        if (integer != integer_part)
            return integer < integer_part ? -1 : 1;
    }

    return rest > 0 ? -1 : (rest < 0 ? 1 : 0);
}

/// A comparison with a decimal is done in two steps. Both arguments are brought to the common integer type
/// (see `compareDecimalColumns`), without the scale: a column of a type with the same representation is used as it is,
/// another one is converted. Then the values are compared, and this is where the scale is applied.
///
/// So the code that depends on the types of the arguments is only the conversion, and it does not depend
/// on the operation: see `compareDecimalColumns`. The loops below are instantiated for an operation
/// and for the common type only, not for every pair of types of the arguments.
namespace DecimalComparisonHelper
{

[[noreturn]] inline void throwWrongColumn()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong column in Decimal comparison");
}

[[noreturn]] inline void throwOverflow()
{
    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Can't compare decimal number due to overflow");
}

inline ColumnPtr NO_INLINE createConstResult(size_t size, UInt8 value)
{
    return DataTypeUInt8().createColumnConst(size, Field(value));
}

/// Converts a value of an argument to the common integer type. Returns false if the value does not fit.
template <typename To, typename From>
ALWAYS_INLINE bool tryConvertForCompare(const From & from, To & to)
{
    if constexpr (is_decimal<From>)
        to = static_cast<To>(from.value);
    else
        to = static_cast<To>(from);

    bool overflow = false;
    if constexpr (sizeof(From) > sizeof(To))
        overflow |= (static_cast<From>(to) != from);
    if constexpr (is_unsigned_v<From>)
        overflow |= (to < 0);

    return !overflow;
}

/// Converts a value of an argument to the common integer type. With the check, throws if the value does not fit.
template <typename To, bool check_overflow, typename From>
ALWAYS_INLINE To convertOneForCompare(const From & from)
{
    To x{};
    [[maybe_unused]] const bool fits = tryConvertForCompare(from, x);
    if constexpr (check_overflow)
    {
        if (!fits)
            throwOverflow();
    }
    return x;
}

template <typename T, typename Op>
void NO_INLINE compareVectorVector(const T * a, const T * b, UInt8 * c, size_t size)
{
    for (size_t i = 0; i < size; ++i)
        c[i] = Op::apply(a[i], b[i]);
}

/// The most frequent case, like `WHERE time < '2000-01-01 00:00:00'`.
MULTITARGET_FUNCTION_X86_V4(
MULTITARGET_FUNCTION_HEADER(
template <typename T, typename Op> void NO_INLINE
), compareVectorConstantImpl, MULTITARGET_FUNCTION_BODY(( /// NOLINT
    const T * __restrict a, T b, UInt8 * __restrict c, size_t size)
{
    for (size_t i = 0; i < size; ++i)
        c[i] = Op::apply(a[i], b);
}))

template <typename T, typename Op>
void compareVectorConstant(const T * a, T b, UInt8 * c, size_t size)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
    {
        compareVectorConstantImpl_x86_64_v4<T, Op>(a, b, c, size);
        return;
    }
#endif

    compareVectorConstantImpl<T, Op>(a, b, c, size);
}

template <typename T, typename Op>
void NO_INLINE compareConstantVector(T a, const T * b, UInt8 * c, size_t size)
{
    for (size_t i = 0; i < size; ++i)
        c[i] = Op::apply(a, b[i]);
}

/// Compares `x` and `y` with one of them multiplied by `bounds.multiplier`. A product that does not fit into `T`
/// is beyond every value of the other side, so its sign decides the result.
template <typename T, typename Op, bool scale_left>
ALWAYS_INLINE UInt8 compareScaled(T x, T y, const DecimalScaleBounds<T> & bounds)
{
    T & scaled = scale_left ? x : y;
    if (!bounds.fits(scaled))
    {
        const T sign = scaled > 0 ? T(1) : T(-1);
        return scale_left ? Op::apply(sign, T(0)) : Op::apply(T(0), sign);
    }
    scaled = common::mulIgnoreOverflow(scaled, bounds.multiplier);
    return Op::apply(x, y);
}

template <typename T, typename Op>
UInt8 NO_INLINE compareScaledValues(T x, T y, const DecimalScaleBounds<T> & bounds, bool scale_left)
{
    if (scale_left)
        return compareScaled<T, Op, true>(x, y, bounds);
    return compareScaled<T, Op, false>(x, y, bounds);
}

/// Compares the column `v` with the constant `k`, one of them (`scale_vector`) multiplied by `multiplier`.
template <typename T, typename Op>
void NO_INLINE compareScaledVectorConstant(const T * v, T k, T multiplier, bool scale_vector, bool v_is_left, UInt8 * c, size_t size)
{
    const UInt8 if_v_below = v_is_left ? Op::apply(T(0), T(1)) : Op::apply(T(1), T(0));
    const UInt8 if_v_above = v_is_left ? Op::apply(T(1), T(0)) : Op::apply(T(0), T(1));

    if (scale_vector)
    {
        /// `v * multiplier` compares with `k` as `v` with `q = floor(k / multiplier)` if the remainder is zero. Otherwise no `v`
        /// is equal, `v <= q` is below `k`, and `q` or `q + 1` is the threshold: with `multiplier = 10`, `d < 1.5` (`q = 1`,
        /// remainder 5) is `d < 2`, `d <= 1.5` is `d <= 1`, `d = 1.5` is all zeros.
        T q = k / multiplier;
        const T remainder = k % multiplier;
        if (remainder < 0)
            q -= 1;
        k = q;
        if (remainder != 0)
        {
            if (if_v_below == if_v_above)
            {
                memset(c, if_v_below, size);
                return;
            }
            /// `v = q` must give the result below `k`.
            if (Op::apply(T(0), T(0)) != if_v_below)
                k += 1;
        }
    }
    else
    {
        const DecimalScaleBounds<T> bounds(multiplier);
        if (!bounds.fits(k))
        {
            /// `k * multiplier` is beyond every value of `v`.
            memset(c, k > 0 ? if_v_below : if_v_above, size);
            return;
        }
        k = common::mulIgnoreOverflow(k, multiplier);
    }

    if (v_is_left)
        compareVectorConstant<T, Op>(v, k, c, size);
    else
        compareConstantVector<T, Op>(k, v, c, size);
}

template <typename T, typename Op>
void NO_INLINE compareScaledVectorVector(const T * a, const T * b, T multiplier, bool scale_left, UInt8 * c, size_t size)
{
    const DecimalScaleBounds<T> bounds(multiplier);
    if (scale_left)
    {
        for (size_t i = 0; i < size; ++i)
            c[i] = compareScaled<T, Op, true>(a[i], b[i], bounds);
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
            c[i] = compareScaled<T, Op, false>(a[i], b[i], bounds);
    }
}

/// Compares `a` and `b`, one of them multiplied by `multiplier`; a null `a` or `b` is the constant `x` or `y`.
template <typename T, typename Op>
ColumnPtr NO_INLINE compareRescaled(const T * a, T x, const T * b, T y, T multiplier, bool scale_left, size_t size)
{
    if (!a && !b)
        return createConstResult(size, compareScaledValues<T, Op>(x, y, DecimalScaleBounds<T>(multiplier), scale_left));

    auto c_res = ColumnUInt8::create(size);
    UInt8 * res_data = c_res->getData().data();
    if (!a)
        compareScaledVectorConstant<T, Op>(b, x, multiplier, !scale_left, false, res_data, size);
    else if (!b)
        compareScaledVectorConstant<T, Op>(a, y, multiplier, scale_left, true, res_data, size);
    else
        compareScaledVectorVector<T, Op>(a, b, multiplier, scale_left, res_data, size);
    return c_res;
}

/// Compares the column `v`, multiplied by `multiplier`, with the constant `k`. The overflow is not checked:
/// the product wraps around.
template <typename T, typename Op>
void NO_INLINE compareMultipliedVectorConstant(const T * v, T k, T multiplier, bool v_is_left, UInt8 * c, size_t size)
{
    if (v_is_left)
    {
        for (size_t i = 0; i < size; ++i)
            c[i] = Op::apply(common::mulIgnoreOverflow(v[i], multiplier), k);
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
            c[i] = Op::apply(k, common::mulIgnoreOverflow(v[i], multiplier));
    }
}

/// Compares `a` and `b`, one of them multiplied by `multiplier`. The overflow is not checked: the product wraps around.
template <typename T, typename Op>
void NO_INLINE compareMultipliedVectorVector(const T * a, const T * b, T multiplier, bool scale_left, UInt8 * c, size_t size)
{
    if (scale_left)
    {
        for (size_t i = 0; i < size; ++i)
            c[i] = Op::apply(common::mulIgnoreOverflow(a[i], multiplier), b[i]);
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
            c[i] = Op::apply(a[i], common::mulIgnoreOverflow(b[i], multiplier));
    }
}

/// Compares the arguments brought to the common type `T`; a null `a` or `b` is the constant `x` or `y`.
/// If `multiplier` is not one, the arguments have different scales, and the left or the right one (`scale_left`)
/// is multiplied by it. With the overflow check, a value whose product does not fit into `T` is compared exactly,
/// see `compareScaled`; without it, the product wraps around.
template <typename T, typename Op>
ColumnPtr NO_INLINE compareValues(const T * a, T x, const T * b, T y, T multiplier, bool scale_left, bool check_overflow, size_t size)
{
    bool multiply = multiplier != T(1);
    if (multiply && check_overflow)
        return compareRescaled<T, Op>(a, x, b, y, multiplier, scale_left, size);

    /// A constant is multiplied once.
    if (multiply && scale_left && !a)
    {
        x = common::mulIgnoreOverflow(x, multiplier);
        multiply = false;
    }
    else if (multiply && !scale_left && !b)
    {
        y = common::mulIgnoreOverflow(y, multiplier);
        multiply = false;
    }

    if (!a && !b)
        return createConstResult(size, Op::apply(x, y));

    auto c_res = ColumnUInt8::create(size);
    UInt8 * res_data = c_res->getData().data();
    if (multiply && a && b)
        compareMultipliedVectorVector<T, Op>(a, b, multiplier, scale_left, res_data, size);
    else if (multiply && a)
        compareMultipliedVectorConstant<T, Op>(a, y, multiplier, true, res_data, size);
    else if (multiply)
        compareMultipliedVectorConstant<T, Op>(b, x, multiplier, false, res_data, size);
    else if (!a)
        compareConstantVector<T, Op>(x, b, res_data, size);
    else if (!b)
        compareVectorConstant<T, Op>(a, y, res_data, size);
    else
        compareVectorVector<T, Op>(a, b, res_data, size);
    return c_res;
}

}

/// The comparison of an operation for every common integer type: what `compareDecimalColumns` needs of the operation.
struct DecimalComparisonKernels
{
    template <typename T>
    using Compare = ColumnPtr (*)(const T * a, T x, const T * b, T y, T multiplier, bool scale_left, bool check_overflow, size_t size);

    Compare<Int32> compare_int32;
    Compare<Int64> compare_int64;
    Compare<Int128> compare_int128;
    Compare<Int256> compare_int256;
    Compare<Int512> compare_int512;
};

template <template <typename, typename> typename Operation>
inline constexpr DecimalComparisonKernels decimal_comparison_kernels
{
    .compare_int32 = &DecimalComparisonHelper::compareValues<Int32, Operation<Int32, Int32>>,
    .compare_int64 = &DecimalComparisonHelper::compareValues<Int64, Operation<Int64, Int64>>,
    .compare_int128 = &DecimalComparisonHelper::compareValues<Int128, Operation<Int128, Int128>>,
    .compare_int256 = &DecimalComparisonHelper::compareValues<Int256, Operation<Int256, Int256>>,
    .compare_int512 = &DecimalComparisonHelper::compareValues<Int512, Operation<Int512, Int512>>,
};

/// Compares two columns, at least one of which is a decimal (`Decimal`, `DateTime64`, `Time64`), and another one
/// is a decimal or an integer. Returns a column of `UInt8`, or nullptr if the types of the arguments are different.
///
/// An integer and a decimal are compared exactly for every pair of values, whatever `check_overflow`. Two decimals
/// with different scales are compared exactly with `check_overflow`; without it, the multiplication by the difference
/// of the scales wraps around. It never throws `DECIMAL_OVERFLOW`.
/// A 512-bit integer must be compared by `compare512BitIntegerWithDecimalColumns` instead (a large `UInt512` is a logical error here).
ColumnPtr compareDecimalColumns(
    const DecimalComparisonKernels & kernels, const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, bool check_overflow);

/// Compares two values, at least one of which is a decimal.
template <typename A, typename B, template <typename, typename> typename Operation>
requires is_decimal<A> || is_decimal<B>
class DecimalComparison
{
public:
    using CompareInt = typename DecCompareInt<A, B>::Type;
    using Op = Operation<CompareInt, CompareInt>;

    static bool compare(A a, B b, UInt32 scale_a, UInt32 scale_b, bool check_overflow)
    {
        static const UInt32 max_scale = (sizeof(A) > sizeof(Int256) || sizeof(B) > sizeof(Int256))
            ? DecimalUtils::max_precision<Decimal512>
            : DecimalUtils::max_precision<Decimal256>;
        if (scale_a > max_scale || scale_b > max_scale)
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Bad scale of decimal field");

        Shift shift;
        if (scale_a < scale_b)
            shift.a = static_cast<CompareInt>(DecimalUtils::scaleMultiplier<B>(scale_b - scale_a));
        if (scale_a > scale_b)
            shift.b = static_cast<CompareInt>(DecimalUtils::scaleMultiplier<A>(scale_a - scale_b));

        if (check_overflow && !shift.none())
        {
            namespace Helper = DecimalComparisonHelper;
            CompareInt x = Helper::convertOneForCompare<CompareInt, true>(a);
            CompareInt y = Helper::convertOneForCompare<CompareInt, true>(b);
            const auto & bounds = DecimalScaleBounds<CompareInt>::ofScale(shift.left() ? scale_b - scale_a : scale_a - scale_b);
            chassert(bounds.multiplier == (shift.left() ? shift.a : shift.b));
            return Helper::compareScaledValues<CompareInt, Op>(x, y, bounds, shift.left());
        }

        if (check_overflow)
            return applyWithScale<true>(a, b, shift);
        return applyWithScale<false>(a, b, shift);
    }

private:
    struct Shift
    {
        CompareInt a = 1;
        CompareInt b = 1;

        [[nodiscard]] bool none() const { return a == 1 && b == 1; }
        [[nodiscard]] bool left() const { return a != 1; }
        [[nodiscard]] bool right() const { return b != 1; }
    };

    template <bool check_overflow>
    static UInt8 applyWithScale(A a, B b, const Shift & shift)
    {
        if (shift.left())
            return apply<check_overflow, true, false>(a, b, shift.a);
        if (shift.right())
            return apply<check_overflow, false, true>(a, b, shift.b);
        return apply<check_overflow, false, false>(a, b, 1);
    }

    template <bool check_overflow, bool scale_left, bool scale_right>
    static ALWAYS_INLINE UInt8 apply(A a, B b, CompareInt scale [[maybe_unused]])
    {
        CompareInt x;
        if constexpr (is_decimal<A>)
            x = a.value;
        else
            x = a;

        CompareInt y;
        if constexpr (is_decimal<B>)
            y = b.value;
        else
            y = static_cast<CompareInt>(b);

        if constexpr (check_overflow)
        {
            bool overflow = false;

            if constexpr (sizeof(A) > sizeof(CompareInt))
                overflow |= (static_cast<A>(x) != a);
            if constexpr (sizeof(B) > sizeof(CompareInt))
                overflow |= (static_cast<B>(y) != b);
            if constexpr (is_unsigned_v<A>)
                overflow |= (x < 0);
            if constexpr (is_unsigned_v<B>)
                overflow |= (y < 0);

            if constexpr (scale_left)
                overflow |= common::mulOverflow(x, scale, x);
            if constexpr (scale_right)
                overflow |= common::mulOverflow(y, scale, y);

            if (overflow)
                throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Can't compare decimal number due to overflow");
        }
        else
        {
            if constexpr (scale_left)
                x = common::mulIgnoreOverflow(x, scale);
            if constexpr (scale_right)
                y = common::mulIgnoreOverflow(y, scale);
        }

        return Op::apply(x, y);
    }
};

}
