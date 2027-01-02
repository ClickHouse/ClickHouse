#pragma once

#include <base/TypeList.h>
#include <base/arithmeticOverflow.h>
#include <base/memcmpSmall.h>
#include <base/simd.h>
#include <Common/DateLUTImpl.h>
#include <Common/TargetSpecific.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/formatIPv6.h>
#include <Common/quoteString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalComparison.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NumberTraits.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/ComparisonOrderDomain.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/IsOperation.h>
#include <Functions/LowCardinalityOfKnownValues.h>
#include <Functions/convertArgumentsFor512BitKernels.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertFieldToType.h>
#include <Functions/ComparisonNames.h>
#include <limits>
#include <algorithm>
#include <array>
#include <cstring>
#include <type_traits>

#if USE_EMBEDDED_COMPILER
#    include <DataTypes/Native.h>
#    include <Functions/castTypeToEither.h>
#    include <llvm/IR/IRBuilder.h>
#endif


namespace DB
{

FormatSettings getFormatSettings(const ContextPtr & context);

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int ARGUMENT_OUT_OF_BOUND;
}

/// For the array/tuple element-comparison path, when there is a scalar position pair a `String`/`FixedString` on one side
/// with a non-string type on the other return true to not allow comparison
static bool hasAlignedStringVsNonStringElement(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    /// Unwrap optional top-level LowCardinality/Nullable on both sides before aligning.
    const auto left = removeLowCardinalityAndNullable(left_type);
    const auto right = removeLowCardinalityAndNullable(right_type);

    if (const auto * left_array = checkAndGetDataType<DataTypeArray>(left.get()))
        if (const auto * right_array = checkAndGetDataType<DataTypeArray>(right.get()))
            return hasAlignedStringVsNonStringElement(left_array->getNestedType(), right_array->getNestedType());

    if (const auto * left_tuple = checkAndGetDataType<DataTypeTuple>(left.get()))
        if (const auto * right_tuple = checkAndGetDataType<DataTypeTuple>(right.get()))
        {
            const DataTypes & left_elems = left_tuple->getElements();
            const DataTypes & right_elems = right_tuple->getElements();
            if (left_elems.size() != right_elems.size())
                return false; /// structural mismatch -- defer to the build probe
            for (size_t i = 0; i < left_elems.size(); ++i)
                if (hasAlignedStringVsNonStringElement(left_elems[i], right_elems[i]))
                    return true;
            return false;
        }

    const WhichDataType left_which(left);
    const WhichDataType right_which(right);

    /// The `FixedString(16)` <-> `IPv6` pair is a genuine full-column comparison (see the dedicated
    /// path in `executeImpl`, where a `FixedString(16)` is treated as the binary representation of an
    /// `IPv6`), not a legacy const-string coercion. It is executable element-wise, so do not reject it.
    auto is_ipv6_binary_fixed_string = [](const DataTypePtr & type)
    {
        const auto * fixed_string = checkAndGetDataType<DataTypeFixedString>(type.get());
        return fixed_string && fixed_string->getN() == IPV6_BINARY_LENGTH;
    };
    if ((left_which.isIPv6() && is_ipv6_binary_fixed_string(right))
        || (right_which.isIPv6() && is_ipv6_binary_fixed_string(left)))
        return false;

    const bool left_is_string = left_which.isStringOrFixedString();
    const bool right_is_string = right_which.isStringOrFixedString();
    return left_is_string != right_is_string;
}

/// Whether `type` has a `String` compared with a `FixedString` of `other_type`: such values are compared zero-padded,
/// unlike after a cast to the common type `String`. Tuples are compared element-wise, so their elements count at any
/// depth; arrays and maps are compared after a cast to the common type, so theirs do not.
static bool hasAlignedStringVsFixedStringElement(const DataTypePtr & type, const DataTypePtr & other_type)
{
    const auto own = removeLowCardinalityAndNullable(type);
    const auto other = removeLowCardinalityAndNullable(other_type);
    if (isString(own) && isFixedString(other))
        return true;

    const auto * own_tuple = checkAndGetDataType<DataTypeTuple>(own.get());
    const auto * other_tuple = checkAndGetDataType<DataTypeTuple>(other.get());
    if (!own_tuple || !other_tuple || own_tuple->getElements().size() != other_tuple->getElements().size())
        return false;

    for (size_t i = 0; i < own_tuple->getElements().size(); ++i)
    {
        if (hasAlignedStringVsFixedStringElement(own_tuple->getElement(i), other_tuple->getElement(i)))
            return true;
    }
    return false;
}

/// For the array element-comparison path: a bare `Nothing` position carries no value, so the element
/// comparator declares `Nothing` and the comparison cannot be executed.
static bool containsUndecidableNothing(const DataTypePtr & type)
{
    const auto inner_type = removeLowCardinality(type);

    if (isNothing(inner_type))
        return true;

    if (inner_type->isNullable())
    {
        const auto nested = removeNullable(inner_type);
        return isNothing(nested) ? false : containsUndecidableNothing(nested);
    }

    if (const auto * tuple_type = checkAndGetDataType<DataTypeTuple>(inner_type.get()))
    {
        for (const auto & element : tuple_type->getElements())
            if (containsUndecidableNothing(element))
                return true;
    }

    return false;
}

/** The kernels for every pair of a 512-bit type with another numeric type would take a lot of code for the types
  * that are rarely used. So only a few pairs have a kernel of their own: a 512-bit integer with a 512-bit integer
  * and with `Float64`, and `Decimal512` with every decimal (see `compareDecimalColumns`).
  * For the other pairs, an argument is converted in advance (see `convertArgumentsFor512BitKernels.h`), and the table
  * of the loops (`num_comparison_table`) has no loops for them.
  * The conversions keep the value of every row and the scale of a decimal, and a comparison depends on nothing else,
  * so the result is identical.
  * An integer and a decimal, if either of them is a 512-bit one, are compared by `compare512BitIntegerWithDecimalColumns`,
  * which is exact for every pair of values and has no kernels. So is a 512-bit integer with a `DateTime64` or a `Time64`,
  * whose values are decimals of the scale of the type: the result does not depend on the order of the arguments.
  */
template <typename T>
constexpr bool is_512_bit_integer = std::is_same_v<T, Int512> || std::is_same_v<T, UInt512>;

template <typename T0, typename T1>
constexpr bool has_number_comparison_kernel
    = (!is_512_bit_integer<T0> && !is_512_bit_integer<T1>)
    || ((is_512_bit_integer<T0> || std::is_same_v<T0, Float64>) && (is_512_bit_integer<T1> || std::is_same_v<T1, Float64>));

/// Compares a column of 512-bit integers with a column of decimals of any width, of `DateTime64` or of `Time64`,
/// row by row with `compare512BitIntegerWithDecimal`, which is exact for every pair of values.
template <template <typename, typename> class Operation, typename Integer>
ColumnPtr compare512BitIntegerWithDecimalColumns(
    const ColumnWithTypeAndName & integer_argument, const ColumnWithTypeAndName & decimal_argument, bool integer_is_left)
{
    const Int512 scale_multiplier = common::exp10_i512(static_cast<int>(getDecimalScale(*decimal_argument.type)));
    const ColumnWithTypeAndName decimal_512 = decimalValuesTo512(decimal_argument);

    const bool integer_is_const = isColumnConst(*integer_argument.column);
    const bool decimal_is_const = isColumnConst(*decimal_512.column);
    const auto & integers = assert_cast<const ColumnVector<Integer> &>(
        integer_is_const ? assert_cast<const ColumnConst &>(*integer_argument.column).getDataColumn() : *integer_argument.column).getData();
    const auto & decimals = assert_cast<const ColumnDecimal<Decimal512> &>(
        decimal_is_const ? assert_cast<const ColumnConst &>(*decimal_512.column).getDataColumn() : *decimal_512.column).getData();

    const auto compare = [&](size_t integer_row, size_t decimal_row) -> UInt8
    {
        const Int32 order = compare512BitIntegerWithDecimal(integers[integer_row], decimals[decimal_row].value, scale_multiplier);
        return integer_is_left ? Operation<Int32, Int32>::apply(order, 0) : Operation<Int32, Int32>::apply(0, order);
    };

    const size_t size = integer_argument.column->size();
    if (integer_is_const && decimal_is_const)
        return DataTypeUInt8().createColumnConst(size, toField(compare(0, 0)));

    auto result = ColumnUInt8::create(size);
    auto & result_data = result->getData();
    for (size_t i = 0; i < size; ++i)
        result_data[i] = compare(integer_is_const ? 0 : i, decimal_is_const ? 0 : i);
    return result;
}

template <template <typename, typename> class Operation, typename Name>
ColumnPtr executeDecimal(const ColumnWithTypeAndName & col_left, const ColumnWithTypeAndName & col_right, bool check_decimal_overflow)
{
    /// The other argument of a 512-bit integer here is a decimal, a `DateTime64` or a `Time64`.
    const WhichDataType which_left(col_left.type);
    const WhichDataType which_right(col_right.type);
    if (which_left.isInt512())
        return compare512BitIntegerWithDecimalColumns<Operation, Int512>(col_left, col_right, true);
    if (which_left.isUInt512())
        return compare512BitIntegerWithDecimalColumns<Operation, UInt512>(col_left, col_right, true);
    if (which_right.isInt512())
        return compare512BitIntegerWithDecimalColumns<Operation, Int512>(col_right, col_left, false);
    if (which_right.isUInt512())
        return compare512BitIntegerWithDecimalColumns<Operation, UInt512>(col_right, col_left, false);

    ColumnPtr res = compareDecimalColumns(decimal_comparison_kernels<Operation>, col_left, col_right, check_decimal_overflow);
    if (!res)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Wrong call for {} with {} and {}", Name::name, col_left.type->getName(), col_right.type->getName());

    return res;
}

/// The first value in `[0, size)` for which the condition holds, or `size`.
/// The condition is false for the values up to some value and true for the rest.
template <typename Condition>
UInt64 firstValueSatisfying(UInt64 size, Condition && condition)
{
    UInt64 begin = 0;
    UInt64 end = size;
    while (begin < end)
    {
        const UInt64 middle = begin + (end - begin) / 2;
        if (condition(middle))
            end = middle;
        else
            begin = middle + 1;
    }
    return begin;
}

/** Compares a column of `Date` or `DateTime` with a constant `DateTime64`, or returns nullptr if the arguments are not these.
  *
  * The usual way is to convert every value of the column to `DateTime64` and to compare the ticks. But the conversion
  * does not decrease: a `Date` becomes the start of its day in the time zone of the `DateTime64`, a `DateTime` is multiplied
  * by the scale, and neither can overflow. So the values of the column that are less than the constant, equal to it
  * and greater than it are three ranges of the values of its type. The two boundaries between them are found once,
  * with the same conversion, and then every comparison is whether a value of the column is inside one range.
  */
template <template <typename, typename> class Operation>
ColumnPtr compareDateOrDateTimeColumnWithConstantDateTime64(
    const ColumnWithTypeAndName & column_argument, const ColumnWithTypeAndName & constant_argument, bool column_is_left)
{
    const WhichDataType which_column(column_argument.type);
    if (!(which_column.isDate() || which_column.isDateTime()) || !WhichDataType(constant_argument.type).isDateTime64())
        return nullptr;

    const auto * dates = checkAndGetColumn<ColumnUInt16>(column_argument.column.get());
    const auto * date_times = checkAndGetColumn<ColumnUInt32>(column_argument.column.get());
    const auto * constant_column = checkAndGetColumn<ColumnConst>(constant_argument.column.get());
    if (!constant_column || !(which_column.isDate() ? dates != nullptr : date_times != nullptr))
        return nullptr;

    /// The type that both arguments are converted to: the `DateTime64` of the constant.
    const DataTypePtr common_type = column_is_left
        ? getLeastSupertype(DataTypes{column_argument.type, constant_argument.type})
        : getLeastSupertype(DataTypes{constant_argument.type, column_argument.type});
    const auto & common_date_time64 = assert_cast<const DataTypeDateTime64 &>(*common_type);
    const Int64 scale_multiplier = DecimalUtils::scaleMultiplier<DateTime64::NativeType>(common_date_time64.getScale());

    const ColumnPtr constant_ticks_column = castColumn({constant_column->getDataColumnPtr(), constant_argument.type, ""}, common_type);
    const Int64 constant_ticks = assert_cast<const ColumnDecimal<DateTime64> &>(*constant_ticks_column).getData()[0].value;

    /// The results for a value of the column that is less than the constant, equal to it and greater than it.
    const UInt8 if_less = column_is_left ? Operation<Int32, Int32>::apply(-1, 0) : Operation<Int32, Int32>::apply(0, -1);
    const UInt8 if_equal = Operation<Int32, Int32>::apply(0, 0);
    const UInt8 if_greater = column_is_left ? Operation<Int32, Int32>::apply(1, 0) : Operation<Int32, Int32>::apply(0, 1);

    auto result = ColumnUInt8::create(column_argument.column->size());
    auto & result_data = result->getData();

    /// `ticks` is the conversion of a value of the type of the column, the same as `ToDateTime64Transform` does.
    const auto compare = [&]<typename T>(const T * data, auto && ticks)
    {
        /// One past the largest value of the type.
        const UInt64 type_end = static_cast<UInt64>(std::numeric_limits<T>::max()) + 1;

        /// The values below `less_end` are less than the constant,
        /// the values from `less_end` to `equal_end` are equal to it, the rest are greater.
        const UInt64 less_end = firstValueSatisfying(type_end, [&](UInt64 value) { return ticks(value) >= constant_ticks; });
        const UInt64 equal_end = firstValueSatisfying(type_end, [&](UInt64 value) { return ticks(value) > constant_ticks; });

        /// The result has two values, so two of the three ranges that are next to each other have the same one,
        /// or it is the first and the last. Either way, it is one range and the rest of the values.
        UInt64 range_begin = 0;
        UInt64 range_end = 0;
        UInt8 inside = 0;
        UInt8 outside = 0;
        if (if_less == if_equal)
        {
            range_end = equal_end;
            inside = if_less;
            outside = if_greater;
        }
        else if (if_equal == if_greater)
        {
            range_end = less_end;
            inside = if_less;
            outside = if_greater;
        }
        else
        {
            chassert(if_less == if_greater);
            range_begin = less_end;
            range_end = equal_end;
            inside = if_equal;
            outside = if_less;
        }

        const size_t size = result_data.size();
        if (range_end - range_begin == type_end)
        {
            /// Every value of the type is inside, and the size of the range does not fit the type.
            memset(result_data.data(), inside, size);
            return;
        }

        /// One comparison: the subtraction wraps a value below the range around to a value above its size.
        /// The wraparound is intended, so it is done by `subIgnoreOverflow`, which the sanitizer does not check.
        const T range_begin_value = static_cast<T>(range_begin);
        const T range_size = static_cast<T>(range_end - range_begin);
        for (size_t i = 0; i < size; ++i)
            result_data[i] = static_cast<T>(common::subIgnoreOverflow(data[i], range_begin_value)) < range_size ? inside : outside;
    };

    if (dates)
    {
        const DateLUTImpl & time_zone = common_date_time64.getTimeZone();
        compare(dates->getData().data(), [&](UInt64 day)
        {
            return static_cast<Int64>(time_zone.fromDayNum(DayNum(static_cast<UInt16>(day)))) * scale_multiplier;
        });
    }
    else
    {
        compare(date_times->getData().data(), [&](UInt64 seconds) { return static_cast<Int64>(seconds) * scale_multiplier; });
    }

    return result;
}


/** Comparison functions: ==, !=, <, >, <=, >=.
  * The comparison functions always return 0 or 1 (UInt8).
  *
  * You can compare the following types:
  * - numbers and decimals;
  * - strings and fixed strings;
  * - dates;
  * - datetimes;
  *   within each group, but not from different groups;
  * - tuples (lexicographic comparison).
  *
  * Exception: You can compare the date and datetime with a constant string. Example: EventDate = '2015-01-01'.
  */


#if USE_X86_64_MULTITARGET_CODE
/// Compares `size` 16-byte values ordered by their bytes (`IPv6`, `FixedString(16)`); `Op` is over `int`.
template <typename Op, bool b_is_constant>
X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE void compareBigEndian16_x86_64_v4(
    const UInt8 * __restrict a, const UInt8 * __restrict b, UInt8 * __restrict c, size_t size)
{
    for (size_t i = 0; i < size; ++i)
    {
        if constexpr (b_is_constant)
            c[i] = Op::apply(compareBigEndian16Halves(a + i * 16, b), 0);
        else
            c[i] = Op::apply(compareBigEndian16Halves(a + i * 16, b + i * 16), 0);
    }
}

template <typename Op> struct OrderedComparisonOverInt { using Type = void; };
template <typename A, typename B> struct OrderedComparisonOverInt<LessOp<A, B>> { using Type = LessOp<int, int>; };
template <typename A, typename B> struct OrderedComparisonOverInt<GreaterOp<A, B>> { using Type = GreaterOp<int, int>; };
template <typename A, typename B> struct OrderedComparisonOverInt<LessOrEqualsOp<A, B>> { using Type = LessOrEqualsOp<int, int>; };
template <typename A, typename B> struct OrderedComparisonOverInt<GreaterOrEqualsOp<A, B>> { using Type = GreaterOrEqualsOp<int, int>; };
#endif


/// The loops of a comparison of two numbers. The arguments are not typed, so that the loops of every pair of types
/// have the same signature and can be called through `NumComparisonKernels`: `a` and `b` are the values of the types
/// `A` and `B`; `size` values for a column and one value for a constant.
template <typename A, typename B, typename Op>
struct NumComparisonImpl
{
    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(static void), vectorVectorImpl, MULTITARGET_FUNCTION_BODY(( /// NOLINT
        const A * __restrict a_pos, const B * __restrict b_pos, UInt8 * __restrict c_pos, size_t size)
    {
        const A * a_end = a_pos + size;

        while (a_pos < a_end)
        {
            *c_pos = Op::apply(*a_pos, *b_pos);
            ++a_pos;
            ++b_pos;
            ++c_pos;
        }
    }))

#if USE_X86_64_MULTITARGET_CODE
    using OrderedOpOverInt = typename OrderedComparisonOverInt<Op>::Type;
    static constexpr bool is_ordered_ipv6 = std::is_same_v<A, IPv6> && std::is_same_v<B, IPv6> && !std::is_void_v<OrderedOpOverInt>;
#endif

    static void NO_INLINE vectorVector(const void * a, const void * b, UInt8 * c, size_t size)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            if constexpr (is_ordered_ipv6)
                compareBigEndian16_x86_64_v4<OrderedOpOverInt, false>(
                    static_cast<const UInt8 *>(a), static_cast<const UInt8 *>(b), c, size);
            else
                vectorVectorImpl_x86_64_v4(static_cast<const A *>(a), static_cast<const B *>(b), c, size);
            return;
        }
#endif

        vectorVectorImpl(static_cast<const A *>(a), static_cast<const B *>(b), c, size);
    }


    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(static void), vectorConstantImpl, MULTITARGET_FUNCTION_BODY(( /// NOLINT
        const A * __restrict a_pos, B b, UInt8 * __restrict c_pos, size_t size)
    {
        const A * a_end = a_pos + size;

        while (a_pos < a_end)
        {
            *c_pos = Op::apply(*a_pos, b);
            ++a_pos;
            ++c_pos;
        }
    }))

    static void NO_INLINE vectorConstant(const void * a, const void * b, UInt8 * c, size_t size)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            if constexpr (is_ordered_ipv6)
                compareBigEndian16_x86_64_v4<OrderedOpOverInt, true>(
                    static_cast<const UInt8 *>(a), static_cast<const UInt8 *>(b), c, size);
            else
                vectorConstantImpl_x86_64_v4(static_cast<const A *>(a), *static_cast<const B *>(b), c, size);
            return;
        }
#endif

        vectorConstantImpl(static_cast<const A *>(a), *static_cast<const B *>(b), c, size);
    }
};

/// The loops of a comparison for a pair of numeric types. This is all the code that is compiled for a pair:
/// everything around the loops is done by `executeNumComparison`, which does not depend on the types.
struct NumComparisonKernels
{
    using Loop = void (*)(const void * a, const void * b, UInt8 * c, size_t size);

    /// Compares the columns `a` and `b`.
    Loop vector_vector = nullptr;
    /// Compares the column `a` with the constant `b`.
    Loop vector_constant = nullptr;
    /// Compares a constant with a column. The arguments are swapped, the column goes first:
    /// it is the comparison of a column with a constant by the symmetric operation.
    Loop constant_vector = nullptr;
};

template <typename A, typename B, typename Op>
inline constexpr NumComparisonKernels num_comparison_kernels
{
    .vector_vector = &NumComparisonImpl<A, B, Op>::vectorVector,
    .vector_constant = &NumComparisonImpl<A, B, Op>::vectorConstant,
    .constant_vector = &NumComparisonImpl<B, A, typename Op::SymmetricOp>::vectorConstant,
};

/// The numeric types that are compared with each other by `NumComparisonImpl`.
using ComparisonNumberTypes
    = TypeList<UInt8, UInt16, UInt32, UInt64, UInt128, UInt256, UInt512, Int8, Int16, Int32, Int64, Int128, Int256, Int512, BFloat16, Float32, Float64>;

/// The types that are compared by `NumComparisonImpl` only with the same type.
using ComparisonSameTypes = TypeList<UUID, IPv4, IPv6>;

/// The loops for every pair of `ComparisonNumberTypes`, indexed by the positions of the types in the list.
using NumComparisonTable = std::array<std::array<NumComparisonKernels, ComparisonNumberTypes::size>, ComparisonNumberTypes::size>;
using NumComparisonSameTypeTable = std::array<NumComparisonKernels, ComparisonSameTypes::size>;

/// A pair without the loops (see `has_number_comparison_kernel`) has empty kernels.
template <template <typename, typename> class Op, typename A, typename B>
constexpr NumComparisonKernels getNumComparisonKernels()
{
    if constexpr (has_number_comparison_kernel<A, B>)
        return num_comparison_kernels<A, B, Op<A, B>>;
    else
        return {};
}

template <template <typename, typename> class Op, typename A, typename... Bs>
constexpr std::array<NumComparisonKernels, sizeof...(Bs)> makeNumComparisonTableRow(TypeList<Bs...>)
{
    return {{getNumComparisonKernels<Op, A, Bs>()...}};
}

template <template <typename, typename> class Op, typename... As>
constexpr NumComparisonTable makeNumComparisonTable(TypeList<As...> types)
{
    return {{makeNumComparisonTableRow<Op, As>(types)...}};
}

template <template <typename, typename> class Op, typename... Ts>
constexpr NumComparisonSameTypeTable makeNumComparisonSameTypeTable(TypeList<Ts...>)
{
    return {{num_comparison_kernels<Ts, Ts, Op<Ts, Ts>>...}};
}

template <template <typename, typename> class Op>
inline constexpr NumComparisonTable num_comparison_table = makeNumComparisonTable<Op>(ComparisonNumberTypes{});

template <template <typename, typename> class Op>
inline constexpr NumComparisonSameTypeTable num_comparison_same_type_table = makeNumComparisonSameTypeTable<Op>(ComparisonSameTypes{});

/// Compares two columns of `ComparisonNumberTypes` (full or constant) with the loops from the table.
/// Returns nullptr if the left column is something else, and throws if only the right one is.
ColumnPtr executeNumComparison(const NumComparisonTable & table, const IColumn & left, const IColumn & right, const char * function_name);

/// Compares two columns of the same type of `ComparisonSameTypes` (full or constant). Returns nullptr for other columns.
ColumnPtr executeNumComparisonOfSameType(const NumComparisonSameTypeTable & table, const IColumn & left, const IColumn & right);


template <typename Op>
struct StringComparisonImpl
{
    static void NO_INLINE string_vector_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;
        ColumnString::Offset prev_b_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            c[i] = Op::apply(memcmpSmallAllowOverflow15(
                a_data.data() + prev_a_offset, a_offsets[i] - prev_a_offset,
                b_data.data() + prev_b_offset, b_offsets[i] - prev_b_offset), 0);

            prev_a_offset = a_offsets[i];
            prev_b_offset = b_offsets[i];
        }
    }

    static void NO_INLINE string_vector_fixed_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            c[i] = Op::apply(memcmpSmallLikeZeroPaddedAllowOverflow15(
                a_data.data() + prev_a_offset, a_offsets[i] - prev_a_offset,
                b_data.data() + i * b_n, b_n), 0);

            prev_a_offset = a_offsets[i];
        }
    }

    static void NO_INLINE string_vector_constant( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::Offset b_size,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            c[i] = Op::apply(memcmpSmallAllowOverflow15(
                a_data.data() + prev_a_offset, a_offsets[i] - prev_a_offset,
                b_data.data(), b_size), 0);

            prev_a_offset = a_offsets[i];
        }
    }

    /// `String` vector vs constant `FixedString`. `string_vector_constant` uses a plain
    /// `memcmp`, which respects the constant's trailing NUL padding and disagrees with the
    /// `String` vs `FixedString` vector path (which uses zero-padded comparison, per SQL
    /// semantics that `toFixedString('abc', 5) = 'abc'`).
    static void NO_INLINE string_vector_constant_fixed_string( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            c[i] = Op::apply(memcmpSmallLikeZeroPaddedAllowOverflow15(
                a_data.data() + prev_a_offset, a_offsets[i] - prev_a_offset,
                b_data.data(), b_n), 0);

            prev_a_offset = a_offsets[i];
        }
    }

    static void fixed_string_vector_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        StringComparisonImpl<typename Op::SymmetricOp>::string_vector_fixed_string_vector(b_data, b_offsets, a_data, a_n, c);
    }

    static void NO_INLINE fixed_string_vector_fixed_string_vector_16( /// NOLINT
        ColumnString::CharsView a_data,
        ColumnString::CharsView b_data,
        PaddedPODArray<UInt8> & c)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            compareBigEndian16_x86_64_v4<Op, false>(a_data.data(), b_data.data(), c.data(), a_data.size() / 16);
            return;
        }
#endif

        size_t size = a_data.size();

        for (size_t i = 0, j = 0; i < size; i += 16, ++j)
            c[j] = Op::apply(memcmp16(&a_data[i], &b_data[i]), 0);
    }

    static void NO_INLINE fixed_string_vector_constant_16( /// NOLINT
        ColumnString::CharsView a_data,
        ColumnString::CharsView b_data,
        PaddedPODArray<UInt8> & c)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            compareBigEndian16_x86_64_v4<Op, true>(a_data.data(), b_data.data(), c.data(), a_data.size() / 16);
            return;
        }
#endif

        size_t size = a_data.size();

        for (size_t i = 0, j = 0; i < size; i += 16, ++j)
            c[j] = Op::apply(memcmp16(&a_data[i], &b_data[0]), 0); /// NOLINT(readability-container-data-pointer)
    }

    static void NO_INLINE fixed_string_vector_fixed_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        if (a_n == 16 && b_n == 16)
        {
            /** Specialization if both sizes are 16.
              * To more efficient comparison of IPv6 addresses stored in FixedString(16).
              */
            fixed_string_vector_fixed_string_vector_16(a_data, b_data, c);
        }
        else if (a_n == b_n)
        {
            size_t size = a_data.size();
            for (size_t i = 0, j = 0; i < size; i += a_n, ++j)
                c[j] = Op::apply(memcmpSmallAllowOverflow15(a_data.data() + i, b_data.data() + i, a_n), 0);
        }
        else
        {
            size_t size = a_data.size() / a_n;

            for (size_t i = 0; i < size; ++i)
                c[i] = Op::apply(memcmpSmallLikeZeroPaddedAllowOverflow15(a_data.data() + i * a_n, a_n, b_data.data() + i * b_n, b_n), 0);
        }
    }

    static void NO_INLINE fixed_string_vector_constant( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::Offset b_size,
        PaddedPODArray<UInt8> & c)
    {
        if (a_n == 16 && b_size == 16)
        {
            fixed_string_vector_constant_16(a_data, b_data, c);
        }
        else if (a_n == b_size)
        {
            size_t size = a_data.size();
            for (size_t i = 0, j = 0; i < size; i += a_n, ++j)
                c[j] = Op::apply(memcmpSmallAllowOverflow15(a_data.data() + i, b_data.data(), a_n), 0);
        }
        else
        {
            size_t size = a_data.size();
            for (size_t i = 0, j = 0; i < size; i += a_n, ++j)
                c[j] = Op::apply(memcmpSmallLikeZeroPaddedAllowOverflow15(a_data.data() + i, a_n, b_data.data(), b_size), 0);
        }
    }

    static void constant_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_size,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        StringComparisonImpl<typename Op::SymmetricOp>::string_vector_constant(b_data, b_offsets, a_data, a_size, c);
    }

    static void constant_fixed_string_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        StringComparisonImpl<typename Op::SymmetricOp>::string_vector_constant_fixed_string(b_data, b_offsets, a_data, a_n, c);
    }

    static void constant_fixed_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_size,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        StringComparisonImpl<typename Op::SymmetricOp>::fixed_string_vector_constant(b_data, b_n, a_data, a_size, c);
    }
};


/// Comparisons for equality/inequality are implemented slightly more efficient.
template <bool positive>
struct StringEqualsImpl
{
    static void NO_INLINE string_vector_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;
        ColumnString::Offset prev_b_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            auto a_size = a_offsets[i] - prev_a_offset;
            auto b_size = b_offsets[i] - prev_b_offset;

            c[i] = positive == memequalSmallAllowOverflow15(
                a_data.data() + prev_a_offset, a_size,
                b_data.data() + prev_b_offset, b_size);

            prev_a_offset = a_offsets[i];
            prev_b_offset = b_offsets[i];
        }
    }

    static void NO_INLINE string_vector_fixed_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            auto a_size = a_offsets[i] - prev_a_offset;

            c[i] = positive == memequalSmallLikeZeroPaddedAllowOverflow15(
                a_data.data() + prev_a_offset, a_size,
                b_data.data() + b_n * i, b_n);

            prev_a_offset = a_offsets[i];
        }
    }

    static void NO_INLINE string_vector_constant( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::Offset b_size,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;

        if (b_size == 0)
        {
            /*
             * Add the fast path of string comparison if the string constant is empty
             * and b_size is 0. If a_size is also 0, both of string a and b are empty
             * string. There is no need to call memequalSmallAllowOverflow15() for
             * string comparison.
             */
            for (size_t i = 0; i < size; ++i)
            {
                auto a_size = a_offsets[i] - prev_a_offset;

                if (a_size == 0)
                    c[i] = positive;
                else
                    c[i] = !positive;

                prev_a_offset = a_offsets[i];
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
            {
                auto a_size = a_offsets[i] - prev_a_offset;

                c[i] = positive == memequalSmallAllowOverflow15(
                    a_data.data() + prev_a_offset, a_size,
                    b_data.data(), b_size);

                prev_a_offset = a_offsets[i];
            }
        }
    }

    /// `String` vector vs constant `FixedString`. See the same-named method in
    /// `StringComparisonImpl` for the rationale: the constant's trailing NUL padding
    /// must not be respected, otherwise the result disagrees with the `String` vs
    /// `FixedString` vector path.
    static void NO_INLINE string_vector_constant_fixed_string( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::OffsetsView a_offsets,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_offsets.size();
        ColumnString::Offset prev_a_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            auto a_size = a_offsets[i] - prev_a_offset;

            c[i] = positive == memequalSmallLikeZeroPaddedAllowOverflow15(
                a_data.data() + prev_a_offset, a_size,
                b_data.data(), b_n);

            prev_a_offset = a_offsets[i];
        }
    }

    static void NO_INLINE fixed_string_vector_fixed_string_vector_16( /// NOLINT
        ColumnString::CharsView a_data,
        ColumnString::CharsView b_data,
        PaddedPODArray<UInt8> & c)
    {
        size_t size = a_data.size() / 16;

        for (size_t i = 0; i < size; ++i)
            c[i] = positive == memequal16(
                a_data.data() + i * 16,
                b_data.data() + i * 16);
    }

    /// For `a_n` up to the size of `Vector`: a row is compared with one load, without a loop over its bytes or a branch.
    /// The load reads past the row, up to `sizeof(Vector) - 1` bytes, which fits in the padding of the chars.
    template <typename Vector>
    static void NO_INLINE fixed_string_vector_constant_up_to_vector_size( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::Offset b_size,
        PaddedPODArray<UInt8> & c)
    {
        static_assert(ColumnString::CharsView::pad_right >= sizeof(Vector) - 1);
        chassert(a_n <= sizeof(Vector));

        const size_t size = a_data.size() / a_n;

        /// The shorter side is zero-padded, so a constant with a non-zero byte past `a_n` is equal to no row.
        if (b_size > a_n && !memoryIsZeroSmallAllowOverflow15(b_data.data() + a_n, b_size - a_n))
        {
            memset(c.data(), !positive, size);
            return;
        }

        Vector constant{};
        memcpy(&constant, b_data.data(), std::min(a_n, b_size));
        Vector significant_bytes{};
        memset(&significant_bytes, 0xFF, a_n);

        for (size_t i = 0; i < size; ++i)
        {
            Vector row;
            SIMD::load(row, a_data.data() + i * a_n);
            c[i] = positive != SIMD::anyNonZero((row ^ constant) & significant_bytes);
        }
    }

    static void NO_INLINE fixed_string_vector_fixed_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        /** Specialization if both sizes are 16.
          * To more efficient comparison of IPv6 addresses stored in FixedString(16).
          */
        if (a_n == 16 && b_n == 16)
        {
            fixed_string_vector_fixed_string_vector_16(a_data, b_data, c);
        }
        else if (a_n == b_n)
        {
            size_t size = a_data.size() / a_n;
            for (size_t i = 0; i < size; ++i)
                c[i] = positive == memequalSmallAllowOverflow15(a_data.data() + i * a_n, a_n, b_data.data() + i * a_n, a_n);
        }
        else
        {
            size_t size = a_data.size() / a_n;
            for (size_t i = 0; i < size; ++i)
                c[i] = positive == memequalSmallLikeZeroPaddedAllowOverflow15(a_data.data() + i * a_n, a_n, b_data.data() + i * b_n, b_n);
        }
    }

    static void NO_INLINE fixed_string_vector_constant( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::Offset b_size,
        PaddedPODArray<UInt8> & c)
    {
        if (a_n <= 16)
        {
            fixed_string_vector_constant_up_to_vector_size<UInt8x16>(a_data, a_n, b_data, b_size, c);
        }
        else if (a_n <= 32)
        {
            fixed_string_vector_constant_up_to_vector_size<UInt8x32>(a_data, a_n, b_data, b_size, c);
        }
        else
        {
            size_t size = a_data.size() / a_n;
            for (size_t i = 0; i < size; ++i)
                c[i] = positive == memequalSmallLikeZeroPaddedAllowOverflow15(a_data.data() + i * a_n, a_n, b_data.data(), b_size);
        }
    }

    static void fixed_string_vector_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        string_vector_fixed_string_vector(b_data, b_offsets, a_data, a_n, c);
    }

    static void constant_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_size,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        string_vector_constant(b_data, b_offsets, a_data, a_size, c);
    }

    static void constant_fixed_string_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_n,
        ColumnString::CharsView b_data, ColumnString::OffsetsView b_offsets,
        PaddedPODArray<UInt8> & c)
    {
        string_vector_constant_fixed_string(b_data, b_offsets, a_data, a_n, c);
    }

    static void constant_fixed_string_vector( /// NOLINT
        ColumnString::CharsView a_data, ColumnString::Offset a_size,
        ColumnString::CharsView b_data, ColumnString::Offset b_n,
        PaddedPODArray<UInt8> & c)
    {
        fixed_string_vector_constant(b_data, b_n, a_data, a_size, c);
    }
};


template <typename A, typename B>
struct StringComparisonImpl<EqualsOp<A, B>> : StringEqualsImpl<true> {};

template <typename A, typename B>
struct StringComparisonImpl<NotEqualsOp<A, B>> : StringEqualsImpl<false> {};


/// Generic version, implemented for columns of same type.
template <typename Op>
struct GenericComparisonImpl
{
    static void NO_INLINE vectorVector(const IColumn & a, const IColumn & b, PaddedPODArray<UInt8> & c)
    {
        for (size_t i = 0, size = a.size(); i < size; ++i)
            c[i] = Op::apply(a.compareAt(i, i, b, 1), 0);
    }

    static void NO_INLINE vectorConstant(const IColumn & a, const IColumn & b, PaddedPODArray<UInt8> & c)
    {
        auto b_materialized = b.cloneResized(1)->convertToFullColumnIfConst();
        for (size_t i = 0, size = a.size(); i < size; ++i)
            c[i] = Op::apply(a.compareAt(i, 0, *b_materialized, 1), 0);
    }

    static void constantVector(const IColumn & a, const IColumn & b, PaddedPODArray<UInt8> & c)
    {
        GenericComparisonImpl<typename Op::SymmetricOp>::vectorConstant(b, a, c);
    }

    static void constantConstant(const IColumn & a, const IColumn & b, UInt8 & c)
    {
        c = Op::apply(a.compareAt(0, 0, b, 1), 0);
    }
};


#if USE_EMBEDDED_COMPILER

template <template <typename, typename> typename Op> struct CompileOp;

template <> struct CompileOp<EqualsOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool /*is_signed*/)
    {
        return x->getType()->isIntegerTy() ? b.CreateICmpEQ(x, y) : b.CreateFCmpOEQ(x, y); /// qNaNs always compare false
    }
};

template <> struct CompileOp<IsNotDistinctFromOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool /*is_signed*/)
    {
        return x->getType()->isIntegerTy() ? b.CreateICmpEQ(x, y) : b.CreateFCmpOEQ(x, y);
    }
};

template <> struct CompileOp<NotEqualsOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool /*is_signed*/)
    {
        return x->getType()->isIntegerTy() ? b.CreateICmpNE(x, y) : b.CreateFCmpUNE(x, y);
    }
};

template <> struct CompileOp<LessOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool is_signed)
    {
        return x->getType()->isIntegerTy() ? (is_signed ? b.CreateICmpSLT(x, y) : b.CreateICmpULT(x, y)) : b.CreateFCmpOLT(x, y);
    }
};

template <> struct CompileOp<GreaterOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool is_signed)
    {
        return x->getType()->isIntegerTy() ? (is_signed ? b.CreateICmpSGT(x, y) : b.CreateICmpUGT(x, y)) : b.CreateFCmpOGT(x, y);
    }
};

template <> struct CompileOp<LessOrEqualsOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool is_signed)
    {
        return x->getType()->isIntegerTy() ? (is_signed ? b.CreateICmpSLE(x, y) : b.CreateICmpULE(x, y)) : b.CreateFCmpOLE(x, y);
    }
};

template <> struct CompileOp<GreaterOrEqualsOp>
{
    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * x, llvm::Value * y, bool is_signed)
    {
        return x->getType()->isIntegerTy() ? (is_signed ? b.CreateICmpSGE(x, y) : b.CreateICmpUGE(x, y)) : b.CreateFCmpOGE(x, y);
    }
};

/// The function of a comparison that emits its code for two values of one type, `CompileOp<Op>::compile`.
using CompileComparisonOperation = llvm::Value * (*)(llvm::IRBuilder<> &, llvm::Value *, llvm::Value *, bool);

/// The types of the numbers whose comparison is compiled.
using CompilableComparisonTypes = TypeList<UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, Float32, Float64>;

template <template <typename, typename> class Op, typename Left, typename... Rights>
constexpr bool isComparisonCompilableWith(TypeList<Rights...>)
{
    return (... && Op<Left, Rights>::compilable);
}

/// Whether `Op` is compilable for every pair of the types, so that the check does not have to look at the operation.
template <template <typename, typename> class Op, typename... Lefts>
constexpr bool isComparisonCompilableForAllPairs(TypeList<Lefts...> types)
{
    return (... && isComparisonCompilableWith<Op, Lefts>(types));
}

/** `isCompilableImpl` and `compileImpl` of `FunctionComparison`.
  *
  * The comparison of two native numbers is compiled if they have a common native type: both sides are converted to it
  * and compared by the function of the operation. This does not depend on the operation, so it is not in the class:
  * there it was instantiated for every pair of types of every operation, and the linker does not fold such instances,
  * although their machine code is the same (a function that has to destroy something when an exception is thrown
  * through it is not a subject of the folding of identical code).
  */
bool isCompilableComparison(const DataTypes & arguments, const DataTypePtr & result_type);
llvm::Value * compileComparison(
    llvm::IRBuilderBase & builder, const ValuesWithType & arguments, CompileComparisonOperation compile_operation);

#endif

/** Whether a comparison of two values of these types can throw an exception, see `IFunction::canThrow`.
  *
  * A comparison does not throw as long as both sides are compared the way they are stored, or the
  * narrower side is only widened: numbers are compared by an accurate numeric comparison, strings
  * byte-wise, and values of exactly the same type by `IColumn::compareAt`. It throws as soon as one
  * of the sides has to be interpreted as something else: a string parsed as a date, a time or a
  * tuple (`CANNOT_PARSE_DATE`), a string validated against an enum, or decimals of different scales
  * brought to a common scale, which can overflow (`DECIMAL_OVERFLOW`).
  *
  * These are the same groups of types that `getComparisonOrderDomainForType` keys its domains by:
  * a comparison inside one domain is direct, a comparison across domains goes through a conversion.
  * Types that are not listed here are reported as throwing, which is always safe: it only means
  * that an optimization is lost.
  */
inline bool comparisonCanThrow(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    /// `Nullable` and `LowCardinality` are unwrapped by the default implementations before the
    /// comparison itself is executed.
    const auto left = removeNullable(removeLowCardinality(left_type));
    const auto right = removeNullable(removeLowCardinality(right_type));

    const WhichDataType which_left(left);
    const WhichDataType which_right(right);

    /// Compared by an accurate numeric comparison of both sides as they are stored, without
    /// converting either of them. `Enum` is compared by its underlying numeric value.
    auto is_number = [](const WhichDataType & which)
    {
        return which.isInt() || which.isUInt() || which.isFloat() || which.isEnum();
    };
    if (is_number(which_left) && is_number(which_right))
        return false;

    /// Compared byte-wise, `FixedString` of different sizes is zero-padded to the wider one.
    if (which_left.isStringOrFixedString() && which_right.isStringOrFixedString())
        return false;

    /// Both share the days-since-epoch order, `Date` is only widened to `Date32`.
    if (which_left.isDateOrDate32() && which_right.isDateOrDate32())
        return false;

    /// Types that are compared through their scale. Equal scales are compared as the stored
    /// integers (the narrower side is only widened), different scales are rescaled to a common
    /// scale first, and that multiplication can overflow.
    enum class ScaledKind : uint8_t
    {
        TimePoint,
        TimeOfDay,
        Decimal,
    };
    using ScaleAndKind = std::pair<ScaledKind, UInt32>;

    auto scale_and_kind = [](const DataTypePtr & type, const WhichDataType & which) -> std::optional<ScaleAndKind>
    {
        if (which.isDateTime())
            return ScaleAndKind{ScaledKind::TimePoint, 0};
        if (const auto * date_time64 = typeid_cast<const DataTypeDateTime64 *>(type.get()))
            return ScaleAndKind{ScaledKind::TimePoint, date_time64->getScale()};
        if (which.isTime())
            return ScaleAndKind{ScaledKind::TimeOfDay, 0};
        if (const auto * time64 = typeid_cast<const DataTypeTime64 *>(type.get()))
            return ScaleAndKind{ScaledKind::TimeOfDay, time64->getScale()};
        if (which.isDecimal())
            return ScaleAndKind{ScaledKind::Decimal, getDecimalScale(*type)};
        return {};
    };

    if (const auto left_scaled = scale_and_kind(left, which_left);
        left_scaled && left_scaled == scale_and_kind(right, which_right))
        return false;

    /// Tuples are compared element-wise by `executeTuple`. A tuple comparison cannot throw if and
    /// only if both sides have the same non-zero number of elements and each corresponding element
    /// comparison cannot throw.
    if (const auto * left_tuple = checkAndGetDataType<DataTypeTuple>(left.get()))
    {
        if (const auto * right_tuple = checkAndGetDataType<DataTypeTuple>(right.get()))
        {
            const auto & left_elements = left_tuple->getElements();
            const auto & right_elements = right_tuple->getElements();

            if (left_elements.empty() || left_elements.size() != right_elements.size())
                return true;

            for (size_t i = 0; i < left_elements.size(); ++i)
            {
                if (comparisonCanThrow(left_elements[i], right_elements[i]))
                    return true;
            }

            return false;
        }

        return true;
    }

    /// Values of exactly the same type are compared by `IColumn::compareAt`, which reads the values
    /// as they are stored. `Variant`, `Dynamic`, `JSON` and `Tuple` are excluded: a comparison of
    /// those dispatches on the type of every individual row, or decomposes into element comparisons.
    if (left->equals(*right) && !which_left.isVariant() && !which_left.isDynamic() && !which_left.isObject() && !which_left.isTuple())
        return false;

    return true;
}

struct ComparisonParams
{
    bool check_decimal_overflow = false;
    bool validate_enum_literals_in_operators = false;
    bool use_variant_default_implementation = true;
    FormatSettings format_settings;
    /// The hash of the session settings `format_settings` was derived from (see `getFormatSettingsHash`).
    UInt64 format_settings_hash = 0;

    explicit ComparisonParams(const ContextPtr & context);

    ComparisonParams() = default;

    /// Everything here decides what a comparison produces for the same arguments (how a string literal
    /// is read as a `DateTime`, whether an enum literal or a decimal overflow throws), so a hash that
    /// keys an expression has to see it all. See `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const;
};

template <template <typename, typename> class Op, typename Name, bool is_null_safe_cmp_mode = false>
class FunctionComparison final : public IFunction
{
public:
    static constexpr auto name = Name::name;

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionComparison>(context ? ComparisonParams(context) : ComparisonParams()); }

    explicit FunctionComparison(ComparisonParams params_) : params(std::move(params_)) {}

    [[nodiscard]] bool ALWAYS_INLINE  useDefaultImplementationForNulls() const override { return is_null_safe_cmp_mode ? false : true; }
    [[nodiscard]] bool ALWAYS_INLINE  useDefaultImplementationForVariant() const override { return is_null_safe_cmp_mode ? false : params.use_variant_default_implementation; }
    [[nodiscard]] bool isNameInsensitive() const override { return true; }
    [[nodiscard]] bool isBooleanValued() const override { return true; }

    /// Compare dictionary positions directly for LowCardinality(String / FixedString) = and != with a constant.
    [[nodiscard]] ColumnPtr executeForLowCardinalityResultImpl(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if constexpr (is_null_safe_cmp_mode
            || (!std::is_same_v<Op<int, int>, EqualsOp<int, int>>
                && !std::is_same_v<Op<int, int>, NotEqualsOp<int, int>>))
        {
            return nullptr;
        }
        else
        {
            if (input_rows_count == 0 || arguments.size() != 2)
                return nullptr;

            size_t lc_arg = 2;
            if (typeid_cast<const ColumnLowCardinality *>(arguments[0].column.get()) && isColumnConst(*arguments[1].column))
                lc_arg = 0;
            else if (typeid_cast<const ColumnLowCardinality *>(arguments[1].column.get()) && isColumnConst(*arguments[0].column))
                lc_arg = 1;
            else
                return nullptr;

            const size_t const_arg = 1 - lc_arg;
            const auto & lc_col = assert_cast<const ColumnLowCardinality &>(*arguments[lc_arg].column);
            const auto & const_col = assert_cast<const ColumnConst &>(*arguments[const_arg].column);
            if (const_col.onlyNull())
                return nullptr;

            ColumnPtr const_data_col = const_col.getDataColumnPtr()->convertToFullColumnIfLowCardinality();
            if (const_data_col->isSparse())
                const_data_col = const_data_col->convertToFullColumnIfSparse();
            if (const_data_col->isNullable())
            {
                if (const_data_col->isNullAt(0))
                    return nullptr;
                const_data_col = assert_cast<const ColumnNullable &>(*const_data_col).getNestedColumnPtr();
            }
            if (!const_data_col->supportsGetDataAt())
                return nullptr;

            const auto & lc_type = assert_cast<const DataTypeLowCardinality &>(*arguments[lc_arg].type);
            const DataTypePtr lc_nested_type = removeNullable(lc_type.getDictionaryType());
            const DataTypePtr const_nested_type = removeNullable(removeLowCardinality(arguments[const_arg].type));
            if (!lc_nested_type->equals(*const_nested_type) || !WhichDataType(lc_nested_type).isStringOrFixedString())
                return nullptr;

            constexpr bool is_not_equals = std::is_same_v<Op<int, int>, NotEqualsOp<int, int>>;
            const auto & res_lc_type = assert_cast<const DataTypeLowCardinality &>(*result_type);
            const bool is_nullable = lc_col.nestedIsNullable();
            if (res_lc_type.getDictionaryType()->isNullable() != is_nullable)
                return nullptr;

            const std::optional<UInt64> maybe_target = lc_col.getDictionary().getOrFindValueIndex(const_data_col->getDataAt(0));

            auto build_uniform_non_nullable = [&](UInt8 val) -> ColumnPtr
            {
                chassert(!is_nullable);
                auto values = res_lc_type.getDictionaryType()->createColumn();
                if (val != 0)
                    values->insert(Field(static_cast<UInt64>(val)));
                LowCardinalityOfKnownValues known(res_lc_type, *values);
                const UInt8 slot = (val != 0) ? static_cast<UInt8>(known.positions[0]) : 0;
                auto idx = ColumnUInt8::create(input_rows_count, slot);
                return ColumnLowCardinality::create(
                    MutableColumnPtr(std::move(known.dictionary)), MutableColumnPtr(std::move(idx)), /*is_shared=*/false);
            };

            if (!is_nullable && !maybe_target)
                return build_uniform_non_nullable(is_not_equals ? 1 : 0);

            auto res_indexes = ColumnUInt8::create(input_rows_count);
            UInt8 * __restrict res_data = res_indexes->getData().data();
            const IColumn & src_indexes = lc_col.getIndexes();
            UInt8 any_one = 0;

            auto fill_for_index_type = [&]<typename IndexType>(IndexType) -> bool
            {
                const IndexType * __restrict src = assert_cast<const ColumnVector<IndexType> &>(src_indexes).getData().data();
                const bool target_in_range = maybe_target.has_value()
                    && (*maybe_target <= static_cast<UInt64>(std::numeric_limits<IndexType>::max()));

                if (!is_nullable)
                {
                    if (!target_in_range)
                        return false;
                    const IndexType target = static_cast<IndexType>(*maybe_target);
                    UInt8 seen_one = 0;
                    if constexpr (is_not_equals)
                    {
                        for (size_t i = 0; i < input_rows_count; ++i)
                        {
                            const UInt8 v = static_cast<UInt8>(src[i] != target);
                            res_data[i] = v;
                            seen_one |= v;
                        }
                    }
                    else
                    {
                        for (size_t i = 0; i < input_rows_count; ++i)
                        {
                            const UInt8 v = static_cast<UInt8>(src[i] == target);
                            res_data[i] = v;
                            seen_one |= v;
                        }
                    }
                    any_one = seen_one;
                    return true;
                }

                /// Nullable dictionary slots: 0 is NULL, 1 is 0, 2 is 1.
                if (!target_in_range)
                {
                    constexpr UInt8 non_null_slot = is_not_equals ? 2 : 1;
                    UInt8 seen_non_null = 0;
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        const UInt8 is_non_null = static_cast<UInt8>(src[i] != 0);
                        res_data[i] = is_non_null ? non_null_slot : 0;
                        seen_non_null |= is_non_null;
                    }
                    any_one = is_not_equals ? seen_non_null : 0;
                    return true;
                }

                const IndexType target = static_cast<IndexType>(*maybe_target);
                UInt8 seen_one = 0;
                if constexpr (is_not_equals)
                {
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        const UInt8 v = (src[i] == 0) ? 0 : static_cast<UInt8>(src[i] != target ? 2 : 1);
                        res_data[i] = v;
                        seen_one |= static_cast<UInt8>(v == 2);
                    }
                }
                else
                {
                    for (size_t i = 0; i < input_rows_count; ++i)
                    {
                        const UInt8 v = (src[i] == 0) ? 0 : static_cast<UInt8>(src[i] == target ? 2 : 1);
                        res_data[i] = v;
                        seen_one |= static_cast<UInt8>(v == 2);
                    }
                }
                any_one = seen_one;
                return true;
            };

            bool filled = false;
            switch (lc_col.getSizeOfIndexType())
            {
                case sizeof(UInt8): filled = fill_for_index_type(UInt8{}); break;
                case sizeof(UInt16): filled = fill_for_index_type(UInt16{}); break;
                case sizeof(UInt32): filled = fill_for_index_type(UInt32{}); break;
                case sizeof(UInt64): filled = fill_for_index_type(UInt64{}); break;
                default: throwUnexpectedLowCardinalityIndexType(lc_col.getSizeOfIndexType());
            }

            if (!filled)
                return build_uniform_non_nullable(is_not_equals ? 1 : 0);

            const bool has_one = (any_one != 0);
            auto values = res_lc_type.getDictionaryType()->createColumn();
            if (has_one)
                values->insert(Field(static_cast<UInt64>(1)));
            LowCardinalityOfKnownValues known(res_lc_type, *values);
            chassert(!has_one || known.positions[0] == (is_nullable ? 2U : 1U));

            return ColumnLowCardinality::create(
                MutableColumnPtr(std::move(known.dictionary)), MutableColumnPtr(std::move(res_indexes)), /*is_shared=*/false);
        }
    }
private:
    const ComparisonParams params;

    static ComparisonOrderDomain getComparisonOrderDomainForType(const DataTypePtr & type)
    {
        using Kind = ComparisonOrderDomain::Kind;

        const auto nested_type = removeLowCardinality(type);
        if (nested_type->isNullable())
            return {};
        /// All integer and float widths (`BFloat16` included) share one accurate numeric order
        /// that never rounds the integer side; `Enum` compares by its underlying numeric value.
        if (isInteger(nested_type) || isFloat(nested_type) || isEnum(nested_type))
            return {.kind = Kind::Number};
        if (isString(nested_type))
            return {.kind = Kind::String};
        if (isDateOrDate32(nested_type))
            return {.kind = Kind::Date};
        if (isDateTime(nested_type))
            return {.kind = Kind::TimePoint, .scale = 0};
        if (const auto * datetime64_type = typeid_cast<const DataTypeDateTime64 *>(nested_type.get()))
            return {.kind = Kind::TimePoint, .scale = datetime64_type->getScale()};
        /// Mixed `Time64` scales rescale and can throw `DECIMAL_OVERFLOW` (interval arithmetic can
        /// leave values beyond the clamped range), so the scale keys the domain, like `TimePoint`.
        if (WhichDataType(nested_type).isTime())
            return {.kind = Kind::TimeOfDay, .scale = 0};
        if (const auto * time64_type = typeid_cast<const DataTypeTime64 *>(nested_type.get()))
            return {.kind = Kind::TimeOfDay, .scale = time64_type->getScale()};
        /// Equal-scale decimals compare their underlying integers directly (regardless of width);
        /// mixed scales rescale and can throw `DECIMAL_OVERFLOW`, so the scale keys the domain.
        if (isDecimal(nested_type))
            return {.kind = Kind::Decimal, .scale = getDecimalScale(*nested_type)};
        /// Cross-width `FixedString` comparisons zero-pad into one shared byte order; `String`
        /// stays separate, it distinguishes values that differ only in trailing zero bytes.
        if (isFixedString(nested_type))
            return {.kind = Kind::FixedString};
        /// Remaining comparable types chain only with their equal type and its canonical order.
        /// Three-valued comparisons (Nullable Tuple elements) never reach the pass at all.
        return {.kind = Kind::ExactType, .exact_type = nested_type};
    }

    ColumnPtr executeString(const IColumn * c0, const IColumn * c1) const
    {
        checkStackSize();

        const ColumnString * c0_string = checkAndGetColumn<ColumnString>(c0);
        const ColumnString * c1_string = checkAndGetColumn<ColumnString>(c1);
        const ColumnFixedString * c0_fixed_string = checkAndGetColumn<ColumnFixedString>(c0);
        const ColumnFixedString * c1_fixed_string = checkAndGetColumn<ColumnFixedString>(c1);

        const ColumnConst * c0_const = checkAndGetColumnConstStringOrFixedString(c0);
        const ColumnConst * c1_const = checkAndGetColumnConstStringOrFixedString(c1);

        if (!((c0_string || c0_fixed_string || c0_const) && (c1_string || c1_fixed_string || c1_const)))
            return nullptr;

        std::optional<ColumnString::CharsView> c0_const_chars;
        std::optional<ColumnString::CharsView> c1_const_chars;
        ColumnString::Offset c0_const_size = 0;
        ColumnString::Offset c1_const_size = 0;
        const ColumnString      * c0_const_string       = nullptr;
        const ColumnFixedString * c0_const_fixed_string = nullptr;
        const ColumnString      * c1_const_string       = nullptr;
        const ColumnFixedString * c1_const_fixed_string = nullptr;

        if (c0_const)
        {
            c0_const_string = checkAndGetColumn<ColumnString>(&c0_const->getDataColumn());
            c0_const_fixed_string = checkAndGetColumn<ColumnFixedString>(&c0_const->getDataColumn());

            if (c0_const_string)
            {
                c0_const_chars = c0_const_string->getChars();
                c0_const_size = c0_const_string->getDataAt(0).size();
            }
            else if (c0_const_fixed_string)
            {
                c0_const_chars = c0_const_fixed_string->getChars();
                c0_const_size = c0_const_fixed_string->getN();
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "ColumnConst contains not String nor FixedString column");
        }

        if (c1_const)
        {
            c1_const_string = checkAndGetColumn<ColumnString>(&c1_const->getDataColumn());
            c1_const_fixed_string = checkAndGetColumn<ColumnFixedString>(&c1_const->getDataColumn());

            if (c1_const_string)
            {
                c1_const_chars = c1_const_string->getChars();
                c1_const_size = c1_const_string->getDataAt(0).size();
            }
            else if (c1_const_fixed_string)
            {
                c1_const_chars = c1_const_fixed_string->getChars();
                c1_const_size = c1_const_fixed_string->getN();
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "ColumnConst contains not String nor FixedString column");
        }

        using StringImpl = StringComparisonImpl<Op<int, int>>;

        if (c0_const && c1_const)
        {
            auto res = executeString(&c0_const->getDataColumn(), &c1_const->getDataColumn());
            if (!res)
                return nullptr;

            return ColumnConst::create(res, c0_const->size());
        }

        auto c_res = ColumnUInt8::create();
        ColumnUInt8::Container & vec_res = c_res->getData();
        vec_res.resize(c0->size());

        if (c0_string && c1_string)
            StringImpl::string_vector_string_vector(
                c0_string->getChars(), c0_string->getOffsets(), c1_string->getChars(), c1_string->getOffsets(), c_res->getData());
        else if (c0_string && c1_fixed_string)
            StringImpl::string_vector_fixed_string_vector(
                c0_string->getChars(), c0_string->getOffsets(), c1_fixed_string->getChars(), c1_fixed_string->getN(), c_res->getData());
        else if (c0_string && c1_const_fixed_string)
            StringImpl::string_vector_constant_fixed_string(
                c0_string->getChars(), c0_string->getOffsets(), *c1_const_chars, c1_const_size, c_res->getData());
        else if (c0_string && c1_const)
            StringImpl::string_vector_constant(
                c0_string->getChars(), c0_string->getOffsets(), *c1_const_chars, c1_const_size, c_res->getData());
        else if (c0_fixed_string && c1_string)
            StringImpl::fixed_string_vector_string_vector(
                c0_fixed_string->getChars(), c0_fixed_string->getN(), c1_string->getChars(), c1_string->getOffsets(), c_res->getData());
        else if (c0_fixed_string && c1_fixed_string)
            StringImpl::fixed_string_vector_fixed_string_vector(
                c0_fixed_string->getChars(),
                c0_fixed_string->getN(),
                c1_fixed_string->getChars(),
                c1_fixed_string->getN(),
                c_res->getData());
        else if (c0_fixed_string && c1_const)
            StringImpl::fixed_string_vector_constant(
                c0_fixed_string->getChars(), c0_fixed_string->getN(), *c1_const_chars, c1_const_size, c_res->getData());
        else if (c0_const_fixed_string && c1_string)
            StringImpl::constant_fixed_string_string_vector(
                *c0_const_chars, c0_const_size, c1_string->getChars(), c1_string->getOffsets(), c_res->getData());
        else if (c0_const && c1_string)
            StringImpl::constant_string_vector(
                *c0_const_chars, c0_const_size, c1_string->getChars(), c1_string->getOffsets(), c_res->getData());
        else if (c0_const && c1_fixed_string)
            StringImpl::constant_fixed_string_vector(
                *c0_const_chars, c0_const_size, c1_fixed_string->getChars(), c1_fixed_string->getN(), c_res->getData());
        else
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal columns {} and {} of arguments of function {}",
                c0->getName(),
                c1->getName(),
                getName());

        return c_res;
    }

    [[nodiscard]] bool acceptsArgumentTypes(const DataTypes & arguments, const DataTypePtr & result_type) const
    {
        try
        {
            return getReturnTypeImpl(arguments)->equals(*result_type);
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT)
                return false;
            throw;
        }
    }

    ColumnPtr executeWithConstString(
            const DataTypePtr & result_type, const IColumn * col_left_untyped, const IColumn * col_right_untyped,
            const DataTypePtr & left_type, const DataTypePtr & right_type, size_t input_rows_count) const
    {
        checkStackSize();

        /// To compare something with const string, we cast constant to appropriate type and compare as usual.
        /// It is ok to throw exception if value is not convertible.
        /// We should deal with possible overflows, e.g. toUInt8(1) = '257' should return false.

        const ColumnConst * left_const = checkAndGetColumnConstStringOrFixedString(col_left_untyped);
        const ColumnConst * right_const = checkAndGetColumnConstStringOrFixedString(col_right_untyped);

        if (!left_const && !right_const)
            return nullptr;

        const IDataType * type_string = left_const ? left_type.get() : right_type.get();
        const DataTypePtr & type_to_compare = !left_const ? left_type : right_type;

        Field string_value = left_const ? left_const->getField() : right_const->getField();

        auto is_string_not_in_enum = [this, &string_value]<typename T>(const EnumValues<T> * enum_values) -> bool
        {
            if constexpr (!IsOperation<Op>::equals && !IsOperation<Op>::not_equals)
                return false;
            if (params.validate_enum_literals_in_operators)
                return false;
            if (!enum_values || string_value.getType() != Field::Types::String)
                return false;
            T res;
            return !enum_values->tryGetValue(res, string_value.safeGet<String>());
        };

        if (is_string_not_in_enum(typeid_cast<const DataTypeEnum8 *>(type_to_compare.get()))
         || is_string_not_in_enum(typeid_cast<const DataTypeEnum16 *>(type_to_compare.get())))
        {
            return DataTypeUInt8().createColumnConst(input_rows_count, IsOperation<Op>::not_equals);
        }

        Field converted = convertFieldToType(string_value, *type_to_compare, type_string, params.format_settings);

        DataTypePtr type_of_converted = type_to_compare;
        if (converted.isNull())
        {
            converted = convertFieldToTypeWithWiderIntegers(string_value, type_of_converted, type_string, params.format_settings);
            const DataTypes wider_arguments
                = left_const ? DataTypes{type_of_converted, type_to_compare} : DataTypes{type_to_compare, type_of_converted};
            /// `executeImpl` is safe only for argument types that `getReturnTypeImpl` accepts.
            if (!converted.isNull() && !acceptsArgumentTypes(wider_arguments, result_type))
                converted = Field();
        }

        /// If not possible to convert, != yields true and = false; ordering yields false unless the constant is outside the type's range.
        if (converted.isNull())
        {
            if constexpr (IsOperation<Op>::less || IsOperation<Op>::less_or_equals
                       || IsOperation<Op>::greater || IsOperation<Op>::greater_or_equals)
            {
                /// Every value of the type is on one known side of an out-of-range integer constant.
                /// `x <= C` and `x > C` must stay complementary: an inverting rewrite relies on it.
                const auto range = string_value.getType() == Field::Types::String
                    ? classifyIntegerLiteralRange(string_value.safeGet<String>(), *type_to_compare)
                    : IntegerLiteralRange::NotApplicable;

                if (range == IntegerLiteralRange::AboveMax || range == IntegerLiteralRange::BelowMin)
                {
                    const bool left_is_less
                        = left_const ? range == IntegerLiteralRange::BelowMin : range == IntegerLiteralRange::AboveMax;
                    const bool result = left_is_less
                        ? IsOperation<Op>::less || IsOperation<Op>::less_or_equals
                        : IsOperation<Op>::greater || IsOperation<Op>::greater_or_equals;
                    return result_type->createColumnConst(input_rows_count, static_cast<UInt8>(result));
                }

                /// A composite constant that could not be read with wider integer elements has no single side to answer for.
                const WhichDataType which_to_compare(removeNullable(type_to_compare));
                if (which_to_compare.isArray() || which_to_compare.isTuple() || which_to_compare.isMap())
                    throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                        "Cannot compare with '{}': an integer in it does not fit {}, and the constant cannot be compared by value",
                        string_value.safeGet<String>(), type_to_compare->getName());
            }

            return result_type->createColumnConst(input_rows_count, IsOperation<Op>::not_equals);
        }

        ColumnPtr column_converted = type_of_converted->createColumnConst(input_rows_count, converted);

        ColumnsWithTypeAndName tmp_columns{
            {left_const ? column_converted : col_left_untyped->getPtr(), left_const ? type_of_converted : type_to_compare, ""},
            {!left_const ? column_converted : col_right_untyped->getPtr(), !left_const ? type_of_converted : type_to_compare, ""},
        };

        return executeImpl(tmp_columns, result_type, input_rows_count);
    }

    [[nodiscard]] ColumnPtr executeTuple(
        const DataTypePtr & result_type, const ColumnWithTypeAndName & c0, const ColumnWithTypeAndName & c1,
        size_t input_rows_count) const
    {
        /** We will lexicographically compare the tuples. This is done as follows:
          * x == y : x1 == y1 && x2 == y2 ...
          * x != y : x1 != y1 || x2 != y2 ...
          *
          * x < y:   x1 < y1 || (x1 == y1 && (x2 < y2 || (x2 == y2 ... && xn < yn))
          * x > y:   x1 > y1 || (x1 == y1 && (x2 > y2 || (x2 == y2 ... && xn > yn))
          * x <= y:  x1 < y1 || (x1 == y1 && (x2 < y2 || (x2 == y2 ... && xn <= yn))
          *
          * Recursive form:
          * x <= y:  x1 < y1 || (x1 == y1 && x_tail <= y_tail)
          *
          * x >= y:  x1 > y1 || (x1 == y1 && (x2 > y2 || (x2 == y2 ... && xn >= yn))
          */
        const size_t tuple_size = typeid_cast<const DataTypeTuple &>(*c0.type).getElements().size();

        if (0 == tuple_size)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Comparison of zero-sized tuples is not implemented.");

        if (tuple_size != typeid_cast<const DataTypeTuple &>(*c1.type).getElements().size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compare tuples of different sizes.");

        if (result_type->onlyNull())
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        ColumnsWithTypeAndName x(tuple_size);
        ColumnsWithTypeAndName y(tuple_size);

        const auto * x_const = checkAndGetColumnConst<ColumnTuple>(c0.column.get());
        const auto * y_const = checkAndGetColumnConst<ColumnTuple>(c1.column.get());

        Columns x_columns;
        Columns y_columns;

        if (x_const)
            x_columns = convertConstTupleToConstantElements(*x_const);
        else
            x_columns = assert_cast<const ColumnTuple &>(*c0.column).getColumnsCopy();

        if (y_const)
            y_columns = convertConstTupleToConstantElements(*y_const);
        else
            y_columns = assert_cast<const ColumnTuple &>(*c1.column).getColumnsCopy();

        for (size_t i = 0; i < tuple_size; ++i)
        {
            x[i].type = static_cast<const DataTypeTuple &>(*c0.type).getElements()[i];
            y[i].type = static_cast<const DataTypeTuple &>(*c1.type).getElements()[i];

            x[i].column = x_columns[i];
            y[i].column = y_columns[i];

            /// An element of type `Nothing` or `Nullable(Nothing)` is an untyped NULL. A non-null-safe comparison with NULL
            /// is NULL whatever the other value, so compare a typed NULL pair and let the other elements decide the result.
            if constexpr (!is_null_safe_cmp_mode)
            {
                if (x[i].type->onlyNull() || isNothing(x[i].type) || y[i].type->onlyNull() || isNothing(y[i].type))
                {
                    auto null_type = makeNullable(make_intrusive<DataTypeUInt8>());
                    x[i] = {null_type->createColumnConstWithDefaultValue(input_rows_count), null_type, ""};
                    y[i] = x[i];
                }
            }
        }

        return executeTupleImpl(x, y, tuple_size, input_rows_count);
    }

    [[nodiscard]] ColumnPtr executeTupleImpl(const ColumnsWithTypeAndName & x,
                          const ColumnsWithTypeAndName & y, size_t tuple_size,
                          size_t input_rows_count) const;

    [[nodiscard]] ColumnPtr executeTupleEqualityImpl(
            std::shared_ptr<IFunctionOverloadResolver> func_compare,
            std::shared_ptr<IFunctionOverloadResolver> func_convolution,
            const ColumnsWithTypeAndName & x,
            const ColumnsWithTypeAndName & y,
            size_t tuple_size,
            size_t input_rows_count) const
    {
        if (0 == tuple_size)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Comparison of zero-sized tuples is not implemented.");

        ColumnsWithTypeAndName convolution_columns(tuple_size);
        ColumnsWithTypeAndName tmp_columns(2);

        for (size_t i = 0; i < tuple_size; ++i)
        {
            tmp_columns[0] = x[i];
            tmp_columns[1] = y[i];

            auto impl = func_compare->build(tmp_columns);
            convolution_columns[i].type = impl->getResultType();

            /// Comparison of the elements.
            convolution_columns[i].column = impl->execute(tmp_columns, impl->getResultType(), input_rows_count, /* dry_run = */ false);
        }

        if (tuple_size == 1)
        {
            /// Do not call AND for single-element tuple.
            return convolution_columns[0].column;
        }

        /// Logical convolution.
        auto impl = func_convolution->build(convolution_columns);
        return impl->execute(convolution_columns, impl->getResultType(), input_rows_count, /* dry_run = */ false);
    }

    [[nodiscard]] ColumnPtr executeTupleLessGreaterImpl(
            std::shared_ptr<IFunctionOverloadResolver> func_compare_head,
            std::shared_ptr<IFunctionOverloadResolver> func_compare_tail,
            std::shared_ptr<IFunctionOverloadResolver> func_and,
            std::shared_ptr<IFunctionOverloadResolver> func_or,
            std::shared_ptr<IFunctionOverloadResolver> func_equals,
            const ColumnsWithTypeAndName & x,
            const ColumnsWithTypeAndName & y,
            size_t tuple_size,
            size_t input_rows_count) const
    {
        if (0 == tuple_size)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Comparison of zero-sized tuples is not implemented");

        ColumnsWithTypeAndName less_columns(tuple_size);
        ColumnsWithTypeAndName equal_columns(tuple_size - 1);
        ColumnsWithTypeAndName tmp_columns(2);

        /// Pairwise comparison of the inequality of all elements; on the equality of all elements except the last.
        /// (x[i], y[i], x[i] < y[i], x[i] == y[i])
        for (size_t i = 0; i < tuple_size; ++i)
        {
            tmp_columns[0] = x[i];
            tmp_columns[1] = y[i];

            if (i + 1 != tuple_size)
            {
                auto impl_head = func_compare_head->build(tmp_columns);
                less_columns[i].type = impl_head->getResultType();
                less_columns[i].column = impl_head->execute(tmp_columns, less_columns[i].type, input_rows_count, /* dry_run = */ false);

                auto impl_equals = func_equals->build(tmp_columns);
                equal_columns[i].type = impl_equals->getResultType();
                equal_columns[i].column = impl_equals->execute(tmp_columns, equal_columns[i].type, input_rows_count, /* dry_run = */ false);

            }
            else
            {
                auto impl_tail = func_compare_tail->build(tmp_columns);
                less_columns[i].type = impl_tail->getResultType();
                less_columns[i].column = impl_tail->execute(tmp_columns, less_columns[i].type, input_rows_count, /* dry_run = */ false);
            }
        }

        /// Combination. Complex code - make a drawing. It can be replaced by a recursive comparison of tuples.
        /// Last column contains intermediate result.
        /// Code is generally equivalent to:
        ///   res = `x < y`[tuple_size - 1];
        ///   for (int i = tuple_size - 2; i >= 0; --i)
        ///       res = (res && `x == y`[i]) || `x < y`[i];
        size_t i = tuple_size - 1;
        tmp_columns[0] = less_columns[i];
        while (i > 0)
        {
            --i;

            tmp_columns[1] = equal_columns[i];
            auto func_and_adaptor = func_and->build(tmp_columns);

            tmp_columns[0].column = func_and_adaptor->execute(tmp_columns, func_and_adaptor->getResultType(), input_rows_count, /* dry_run = */ false);
            tmp_columns[0].type = func_and_adaptor->getResultType();

            tmp_columns[1] = less_columns[i];
            auto func_or_adaptor = func_or->build(tmp_columns);

            tmp_columns[0].column = func_or_adaptor->execute(tmp_columns, func_or_adaptor->getResultType(), input_rows_count, /* dry_run = */ false);
            tmp_columns[tmp_columns.size() - 1].type = func_or_adaptor->getResultType();
        }

        return tmp_columns[0].column;
    }

    ColumnPtr executeGenericIdenticalTypes(const IColumn * c0, const IColumn * c1) const
    {
        bool c0_const = isColumnConst(*c0);
        bool c1_const = isColumnConst(*c1);

        /// This is a paranoid check to protect from a broken query analysis.
        if (c0->isNullable() != c1->isNullable())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Columns are assumed to be of identical types, but they are different in Nullable");

        if (c0_const && c1_const)
        {
            UInt8 res = 0;
            GenericComparisonImpl<Op<int, int>>::constantConstant(*c0, *c1, res);
            return DataTypeUInt8().createColumnConst(c0->size(), toField(res));
        }

        auto c_res = ColumnUInt8::create();
        ColumnUInt8::Container & vec_res = c_res->getData();
        vec_res.resize(c0->size());

        if (c0_const)
            GenericComparisonImpl<Op<int, int>>::constantVector(*c0, *c1, vec_res);
        else if (c1_const)
            GenericComparisonImpl<Op<int, int>>::vectorConstant(*c0, *c1, vec_res);
        else
            GenericComparisonImpl<Op<int, int>>::vectorVector(*c0, *c1, vec_res);

        return c_res;
    }

    [[nodiscard]] ColumnPtr executeGeneric(const ColumnWithTypeAndName & c0, const ColumnWithTypeAndName & c1) const
    {
        DataTypePtr common_type = getLeastSupertype(DataTypes{c0.type, c1.type});
        ColumnPtr c0_converted = castColumn(c0, common_type);
        ColumnPtr c1_converted = castColumn(c1, common_type);

        return executeGenericIdenticalTypes(c0_converted.get(), c1_converted.get());
    }

    /// Aligned common-prefix elements of two array columns, gathered into flat equally-sized
    /// columns so they can be compared with a single batch scalar comparison.
    struct GatheredArrayElements
    {
        /// The gathered element columns with `LowCardinality` and top-level `Nullable` removed,
        ColumnsWithTypeAndName element_args;
        /// Keep the gathered `Nullable` columns alive: the null map pointers below point into them.
        ColumnPtr full_elements0;
        ColumnPtr full_elements1;
        /// Null maps of the gathered elements (nullptr when the elements are not `Nullable`).
        std::optional<NullMapView> null_map0;
        std::optional<NullMapView> null_map1;
        /// Per row: the aligned prefix length both arrays share.
        PaddedPODArray<UInt64> common_lengths;
        /// Per row: whether array0 is shorter(-1), equals(0), bigger(1) than array1.
        PaddedPODArray<Int8> length_cmp;
        /// Total number of gathered element pairs.
        size_t num_elements = 0;
    };

    [[nodiscard]] GatheredArrayElements gatherAlignedArrayElements(
        const ColumnWithTypeAndName & column_type_name0,
        const ColumnWithTypeAndName & column_type_name1,
        size_t input_rows_count) const
    {
        /// First, unwrap the two array columns
        chassert(column_type_name0.column && column_type_name1.column);
        ColumnPtr full_column0 = column_type_name0.column->convertToFullColumnIfConst();
        ColumnPtr full_column1 = column_type_name1.column->convertToFullColumnIfConst();

        /// With ColumnArray we have access to offsets and we can handle array of arrays
        const auto & column_array0 = assert_cast<const ColumnArray &>(*full_column0);
        const auto & column_array1 = assert_cast<const ColumnArray &>(*full_column1);
        /// Fetch all offsets from both ColumnArrays
        const auto & offsets0 = column_array0.getOffsets();
        const auto & offsets1 = column_array1.getOffsets();
        /// Create the storage for the indexes
        auto indexes0 = ColumnUInt64::create();
        auto indexes1 = ColumnUInt64::create();
        auto & idx0 = indexes0->getData();
        auto & idx1 = indexes1->getData();

        GatheredArrayElements gathered;
        gathered.common_lengths.resize(input_rows_count);
        gathered.length_cmp.resize(input_rows_count);

        ColumnArray::Offset prev0 = 0;
        ColumnArray::Offset prev1 = 0;

        /// For each row, collect(Gather) indices of the aligned elements (the common prefix of both arrays)
        /// and remember the common length and the sign of the length difference for the tie-break.
        /// Handles [1] = [1] as well as [[1]] = [[1]]
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            ColumnArray::Offset off0 = offsets0[row];
            ColumnArray::Offset off1 = offsets1[row];
            size_t len0 = off0 - prev0;
            size_t len1 = off1 - prev1;
            size_t common = std::min(len0, len1);

            for (size_t k = 0; k < common; ++k)
            {
                /// stores consecutive common positions on both arrays
                idx0.push_back(prev0 + k);
                idx1.push_back(prev1 + k);
            }

            gathered.common_lengths[row] = common;
            gathered.length_cmp[row] = len0 < len1 ? -1 : (len0 == len1 ? 0 : 1);/// shorter(-1), equals(0), greater(1)

            /// update previous positions with current offsets
            prev0 = off0;
            prev1 = off1;
        }

        gathered.num_elements = idx0.size();

        /// Now we can gather aligned elements into two equally-sized columns and compare them all at once.
        /// The element types may be wrapped in `LowCardinality` (e.g. `Array(LowCardinality(Nullable(UInt64)))`);
        DataTypePtr nested_type0 = recursiveRemoveLowCardinality(assert_cast<const DataTypeArray &>(*column_type_name0.type).getNestedType());
        DataTypePtr nested_type1 = recursiveRemoveLowCardinality(assert_cast<const DataTypeArray &>(*column_type_name1.type).getNestedType());
        /// Strip it recursively from both the types and the gathered columns so the `Nullable` unwrapping just
        /// below and the scalar comparison see plain columns.
        gathered.full_elements0 = recursiveRemoveLowCardinality(column_array0.getDataPtr()->index(*indexes0, 0));
        gathered.full_elements1 = recursiveRemoveLowCardinality(column_array1.getDataPtr()->index(*indexes1, 0));
        ColumnPtr elements0 = gathered.full_elements0;
        ColumnPtr elements1 = gathered.full_elements1;
        if (const auto * nullable0 = checkAndGetColumn<ColumnNullable>(gathered.full_elements0.get()))
        {
            gathered.null_map0 = nullable0->tryGetNullMapData();
            elements0 = nullable0->getNestedColumnPtr();
        }
        if (const auto * nullable1 = checkAndGetColumn<ColumnNullable>(gathered.full_elements1.get()))
        {
            gathered.null_map1 = nullable1->tryGetNullMapData();
            elements1 = nullable1->getNestedColumnPtr();
        }

        gathered.element_args = ColumnsWithTypeAndName{
            {elements0, removeNullable(nested_type0), "left"},
            {elements1, removeNullable(nested_type1), "right"}};

        return gathered;
    }

    /// Compares the gathered aligned elements with the given scalar comparison; returns its
    /// full (non-const) `UInt8` result over all gathered element pairs.
    static ColumnPtr compareGatheredElements(const FunctionOverloadResolverPtr & resolver, const GatheredArrayElements & gathered)
    {
        /// Recurse over indexes to compare flat columns at element-level
        auto impl = resolver->build(gathered.element_args);

        /// A `Nothing` element type has no values, so it cannot be executed and yields a `ColumnNothing`
        /// the callers cannot consume.
        if (isNothing(impl->getResultType()))
        {
            /// A `Nothing` side is masked when all its gathered elements are NULL. With no elements, this holds
            /// even if the `Nullable` column has no null map.
            auto masked = [&](size_t arg, std::optional<NullMapView> null_map)
            {
                if (!isNothing(removeLowCardinality(gathered.element_args[arg].type)))
                    return false;
                if (gathered.num_elements == 0)
                    return true;
                return null_map
                    && std::all_of(null_map->begin(), null_map->begin() + gathered.num_elements,
                                   [](UInt8 byte) { return byte != 0; });
            };

            if (masked(0, gathered.null_map0) || masked(1, gathered.null_map1))
                return ColumnUInt8::create(gathered.num_elements, UInt8(0));

            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal types of arguments ({}, {})"
                " of function {}", backQuote(gathered.element_args[0].type->getName()),
                backQuote(gathered.element_args[1].type->getName()), backQuote(name));
        }

        return impl->execute(gathered.element_args, impl->getResultType(), gathered.num_elements, /*dry_run=*/false)->convertToFullColumnIfConst();
    }

    /// Lexicographic equality of two arrays: they are equal iff their lengths match and all aligned elements are equal
    /// (a NULL element is equal only to another NULL). For `!=` and `isDistinctFrom` (instantiated with `NotEqualsOp`)
    /// the result is inverted into inequality.
    [[nodiscard]] ColumnPtr executeArrayLexicographicEqualityImpl(
        const FunctionOverloadResolverPtr & equals_resolver,
        const ColumnWithTypeAndName & column_type_name0,
        const ColumnWithTypeAndName & column_type_name1,
        size_t input_rows_count) const
    {
        static constexpr bool invert = IsOperation<Op>::not_equals;

        GatheredArrayElements gathered = gatherAlignedArrayElements(column_type_name0, column_type_name1, input_rows_count);

        ColumnPtr equals_col = compareGatheredElements(equals_resolver, gathered);
        const auto & element_equals = assert_cast<const ColumnUInt8 &>(*equals_col).getData();

        /// Fold the unwrapped null maps into element-level equality using array NULL semantics.
        auto elem_is_null = [](std::optional<NullMapView> null_map, size_t j) -> bool { return null_map && (*null_map)[j]; };

        /// Null-safe element equality: a NULL is equal only to another NULL.
        auto elements_equal = [&](size_t j) -> bool
        {
            bool n0 = elem_is_null(gathered.null_map0, j);
            bool n1 = elem_is_null(gathered.null_map1, j);
            if (n0 || n1)
                return n0 && n1;
            return element_equals[j];
        };

        auto result = ColumnUInt8::create(input_rows_count);
        auto & res = result->getData();

        size_t pos = 0;
        /// For each row from both Arrays
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            size_t common_length = gathered.common_lengths[row];

            /// Arrays of different lengths are never equal; otherwise all aligned elements must match.
            bool equal = gathered.length_cmp[row] == 0;
            for (size_t k = 0; equal && k < common_length; ++k)
                equal = elements_equal(pos + k);
            res[row] = invert ? !equal : equal;

            pos += common_length; /// advance to the next subarray
        }

        return result;
    }

    /// Lexicographic order comparison (`<`, `<=`, `>`, `>=`) of two arrays: the first differing aligned element decides via `order_resolver`
    /// A NULL element is equal only to another NULL and sorts after every non-NULL value. The result is always a non-Nullable `UInt8`
    [[nodiscard]] ColumnPtr executeArrayLexicographicLessGreaterImpl(
        const FunctionOverloadResolverPtr & equals_resolver,
        const FunctionOverloadResolverPtr & order_resolver,
        const ColumnWithTypeAndName & column_type_name0,
        const ColumnWithTypeAndName & column_type_name1,
        size_t input_rows_count) const
    {
        /// Direction for NULL ordering and the length tie-break.
        static constexpr bool order_is_less = IsOperation<Op>::less || IsOperation<Op>::less_or_equals;
        /// True for `<=` and `>=`.
        static constexpr bool or_equals = IsOperation<Op>::less_or_equals || IsOperation<Op>::greater_or_equals;

        GatheredArrayElements gathered = gatherAlignedArrayElements(column_type_name0, column_type_name1, input_rows_count);

        ColumnPtr equals_col = compareGatheredElements(equals_resolver, gathered);
        const auto & element_equals = assert_cast<const ColumnUInt8 &>(*equals_col).getData();
        ColumnPtr order_col = compareGatheredElements(order_resolver, gathered);
        const auto & element_order = assert_cast<const ColumnUInt8 &>(*order_col).getData();

        /// Fold the unwrapped null maps into element-level equality/order using array NULL semantics.
        auto elem_is_null = [](std::optional<NullMapView> null_map, size_t j) -> bool { return null_map && (*null_map)[j]; };

        /// Null-safe element equality: a NULL is equal only to another NULL.
        auto elements_equal = [&](size_t j) -> bool
        {
            bool n0 = elem_is_null(gathered.null_map0, j);
            bool n1 = elem_is_null(gathered.null_map1, j);
            if (n0 || n1)
                return n0 && n1;
            return element_equals[j];
        };

        /// Order of the first differing element, with NULL sorting after every non-NULL value.
        auto element_precedes = [&](size_t j) -> UInt8
        {
            bool n0 = elem_is_null(gathered.null_map0, j);
            bool n1 = elem_is_null(gathered.null_map1, j);
            /// Exactly one side is NULL here: both-NULL counts as equal and never reaches this point.
            if (n0 || n1)
                return (order_is_less ? n1 : n0) ? 1 : 0;
            return element_order[j];
        };

        auto result = ColumnUInt8::create(input_rows_count);
        auto & res = result->getData();

        size_t pos = 0;
        /// For each row from both Arrays
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            size_t common_length = gathered.common_lengths[row];

            /// The first differing element decides; if the common prefix is equal, the shorter array is "less".
            UInt8 value = 0;
            bool decided = false;
            for (size_t k = 0; k < common_length; ++k)
            {
                if (!elements_equal(pos + k))
                {
                    value = element_precedes(pos + k);
                    decided = true;
                    break;
                }
            }
            if (!decided)
            {
                Int8 lc = gathered.length_cmp[row];
                if (order_is_less)
                    value = or_equals ? lc <= 0 : lc < 0;
                else
                    value = or_equals ? lc >= 0 : lc > 0;
            }
            res[row] = value;

            pos += common_length; /// advance to the next subarray
        }

        return result;
    }

    /// Entry point for array-vs-array comparison: chooses the strategy based on the least
    /// supertype of the arguments.
    [[nodiscard]] ColumnPtr  executeArray(
        const ColumnWithTypeAndName & c0,
        const ColumnWithTypeAndName & c1,
        size_t input_rows_count) const
    {
        if (tryGetLeastSupertype(DataTypes{c0.type, c1.type}))
            return executeGeneric(c0, c1);
        /// when leastSupertype does not exist (e.g. `Array(UInt64)` vs `Array(Int64)`), the arrays are compared lexicographically
        /// element-by-element with the accurate scalar comparison.
        return executeArrayLexicographic(c0, c1, input_rows_count);
    }

    /// Implemented as a template specialization per operator (`=`, `!=`, `<`, `<=`, `>`, `>=` and the null-safe variants)
    [[nodiscard]] ColumnPtr executeArrayLexicographic(
        const ColumnWithTypeAndName & column_type_name0,
        const ColumnWithTypeAndName & column_type_name1,
        size_t input_rows_count) const;

public:
    [[nodiscard]] String getName() const override
    {
        return name;
    }

    void updateHash(SipHash & hash) const override { params.updateHash(hash); }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] ComparisonOrderDomain getComparisonOrderDomain(const DataTypes & arguments) const override
    {
        if constexpr (is_null_safe_cmp_mode || IsOperation<Op>::not_equals)
            return {};

        if (arguments.size() != 2)
            return {};

        auto left_domain = getComparisonOrderDomainForType(arguments[0]);
        if (!left_domain.isValid() || left_domain != getComparisonOrderDomainForType(arguments[1]))
            return {};
        return left_domain;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// Documentation-only — comparison is defined for numbers (cross-type via
    /// least-supertype), strings, dates, UUIDs, IPv4/IPv6, equivalent enums,
    /// and same-arity tuples (element-wise). Result is `UInt8` for the
    /// null-safe variants (`isDistinctFrom` / `isNotDistinctFrom`) and for
    /// non-Nullable inputs; otherwise `Nullable(UInt8)` propagates from any
    /// Nullable element. The DSL doesn't capture this matrix concisely, so
    /// the legacy `getReturnTypeImpl(DataTypes)` remains authoritative;
    /// the string is surfaced via `system.functions`.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any, Any) -> UInt8";
    }

    /// Bypass the DSL — the (Any, Any) -> UInt8 signature is documentation-only
    /// and does not capture Nullable propagation for tuples. Delegate to the
    /// legacy `DataTypes` overload, which performs full validation and wraps
    /// the result in `Nullable(UInt8)` when any tuple element is nullable.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & arg : arguments)
            types.push_back(arg.type);
        return getReturnTypeImpl(types);
    }

    /// A comparison is cheap, so it is not worth executing it lazily, but it is not free of
    /// exceptions either: comparing a date to a string parses that string. These two properties
    /// have to be answered separately.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.size() != 2)
            return true;
        if (!comparisonCanThrow(arguments[0].type, arguments[1].type))
            return false;
        /// A constant string is converted to the other argument's type once, before any row is compared (`executeWithConstString`).
        for (size_t i = 0; i < 2; ++i)
        {
            const ColumnConst * constant = arguments[i].column ? checkAndGetColumnConstStringOrFixedString(arguments[i].column) : nullptr;
            if (!constant)
                continue;
            const DataTypePtr type_to_compare = removeNullable(removeLowCardinality(arguments[1 - i].type));
            const DataTypePtr type_string = removeNullable(removeLowCardinality(arguments[i].type));
            return comparisonCanThrow(type_to_compare, type_to_compare)
                || tryConvertFieldToType(constant->getField(), *type_to_compare, type_string.get(), params.format_settings).isNull();
        }
        return true;
    }
    /// Get result types by argument types. If the function does not apply to these arguments, throw an exception.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if ((name == NameEquals::name || name == NameNotEquals::name))
        {
            if (!arguments[0]->isComparableForEquality() || !arguments[1]->isComparableForEquality())
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal types of arguments ({}, {}) of function {}, because some of them are not comparable for equality",
                    backQuote(arguments[0]->getName()),
                    backQuote(arguments[1]->getName()),
                    backQuote(getName()));
        }
        else if (!arguments[0]->isComparable() || !arguments[1]->isComparable())
        {
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal types of arguments ({}, {}) of function {}, because some of them are not comparable",
                backQuote(arguments[0]->getName()),
                backQuote(arguments[1]->getName()),
                backQuote(getName()));
        }

        WhichDataType left(arguments[0].get());
        WhichDataType right(arguments[1].get());

        const DataTypeTuple * left_tuple = checkAndGetDataType<DataTypeTuple>(arguments[0].get());
        const DataTypeTuple * right_tuple = checkAndGetDataType<DataTypeTuple>(arguments[1].get());

        bool both_represented_by_number = arguments[0]->isValueRepresentedByNumber() && arguments[1]->isValueRepresentedByNumber();
        bool has_date = left.isDateOrDate32() || right.isDateOrDate32();

        if (!((both_represented_by_number && !has_date)   /// Do not allow to compare date and number.
            || (left.isStringOrFixedString() || right.isStringOrFixedString())  /// Everything can be compared with string by conversion.
            /// You can compare the date, datetime, or datetime64 and an enumeration with a constant string.
            || ((left.isDate() || left.isDate32() || left.isDateTime() || left.isDateTime64()) && (right.isDate() || right.isDate32() || right.isDateTime() || right.isDateTime64()) && left.idx == right.idx) /// only date vs date, or datetime vs datetime
            || (left.isUUID() && right.isUUID())
            || ((left.isIPv4() || left.isIPv6()) && (right.isIPv4() || right.isIPv6()))
            || (left.isEnum() && right.isEnum() && arguments[0]->getName() == arguments[1]->getName()) /// only equivalent enum type values can be compared against
            || (left_tuple && right_tuple && left_tuple->getElements().size() == right_tuple->getElements().size())
            || (arguments[0]->equals(*arguments[1]))))
        {
            if (!tryGetLeastSupertype(arguments))
            {
                /// Arrays with elements types bigger than 32 bits (e.g. `Array(Int64)` vs
                /// `Array(UInt64)`, can still be compared
                /// element-wise using the accurate scalar comparison.
                const auto * left_array = checkAndGetDataType<DataTypeArray>(arguments[0].get());
                const auto * right_array = checkAndGetDataType<DataTypeArray>(arguments[1].get());
                if (left_array && right_array)
                {
                    /// Array element comparison treats inner NULLs as regular comparable values (a NULL
                    /// is equal only to another NULL and sorts after every non-NULL value)
                    auto left_nested_type = removeLowCardinalityAndNullable(left_array->getNestedType());
                    auto right_nested_type = removeLowCardinalityAndNullable(right_array->getNestedType());

                    /// Recurse directly instead of going through an overload resolver.
                    DataTypePtr element_result_type = getReturnTypeImpl(DataTypes{left_nested_type, right_nested_type});

                    /// Reject only aligned string-vs-non-string positions
                    bool has_string_vs_non_string = hasAlignedStringVsNonStringElement(left_nested_type, right_nested_type);

                    /// The element comparator yields `UInt8` for the mixed signed/unsigned case. For a
                    /// nested-`Nullable` composite element (e.g. `Tuple(Nullable(T))`) it yields `Nullable(UInt8)`;
                    const bool is_equality = (name == NameEquals::name || name == NameNotEquals::name);
                    const bool element_result_ok
                        = WhichDataType(element_result_type.get()).isUInt8()
                        || (is_equality && element_result_type->isNullable()
                            && WhichDataType(removeNullable(element_result_type).get()).isUInt8());
                    /// Tested on the unstripped nested types, so the `Nullable` arms stay visible.
                    if (element_result_ok && !has_string_vs_non_string
                        && !containsUndecidableNothing(left_array->getNestedType())
                        && !containsUndecidableNothing(right_array->getNestedType()))
                        return make_intrusive<DataTypeUInt8>();
                }

                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal types of arguments ({}, {})"
                    " of function {}", backQuote(arguments[0]->getName()), backQuote(arguments[1]->getName()), backQuote(getName()));
            }
        }

        bool both_tuples = left_tuple && right_tuple;
        if (both_tuples || (left_tuple && right.isStringOrFixedString()) || (left.isStringOrFixedString() && right_tuple))
        {
            auto func = std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionComparison<Op, Name>>(params));

            bool has_nullable = false;
            bool has_null = false;
            bool has_nothing = false;

            const DataTypeTuple * any_tuple = left_tuple ? left_tuple : right_tuple;
            size_t size = any_tuple->getElements().size();
            for (size_t i = 0; i < size; ++i)
            {
                DataTypePtr element_type = any_tuple->getElement(i);
                if (both_tuples)
                {
                    ColumnsWithTypeAndName args = {{nullptr, left_tuple->getElements()[i], ""},
                                                   {nullptr, right_tuple->getElements()[i], ""}};
                    element_type = func->build(args)->getResultType();
                }
                else
                {
                    /// One side is `String`/`FixedString`. At runtime the string is parsed as a tuple
                    /// value matching the structure of the tuple side and compared element-wise.
                    /// Recursively compute the element-vs-string comparison type so that nested
                    /// `Nullable` (or `Nothing`/`Dynamic`/`Variant`) elements transitively propagate
                    /// `Nullable` to the outer return type. Without this, e.g.
                    /// `Tuple(Tuple(Nullable(String))) <= String` would be inferred as `UInt8`
                    /// while the runtime produces `Nullable(UInt8)`, tripping the type-mismatch
                    /// assertion in the analyzer's constant-folding path (STID 3344-4a3c).
                    const DataTypePtr & string_side_type = left_tuple ? arguments[1] : arguments[0];
                    ColumnsWithTypeAndName args = left_tuple
                        ? ColumnsWithTypeAndName{{nullptr, element_type, ""}, {nullptr, string_side_type, ""}}
                        : ColumnsWithTypeAndName{{nullptr, string_side_type, ""}, {nullptr, element_type, ""}};
                    element_type = func->build(args)->getResultType();
                }
                has_nullable = has_nullable || element_type->isNullable() || isDynamic(element_type);

                /// Nullable(Nothing)
                has_null = has_null || element_type->onlyNull();

                /// Nothing
                has_nothing = has_nothing || isNothing(element_type);
            }

            // In null-safe cmp mode, return DataTypeUInt8 (null-safe comparison always produces a definite result)
            if (is_null_safe_cmp_mode)
                return make_intrusive<DataTypeUInt8>();

            if (has_nothing)
                return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>());
            /// If any element comparison is nullable, return type will also be nullable.
            /// We useDefaultImplementationForNulls, but it doesn't work for tuples.
            if (has_null)
                return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>());
            if (has_nullable)
                return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>());
        }

        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        checkStackSize();

        const auto & col_with_type_and_name_left = arguments[0];
        const auto & col_with_type_and_name_right = arguments[1];
        const IColumn * col_left_untyped = col_with_type_and_name_left.column.get();
        const IColumn * col_right_untyped = col_with_type_and_name_right.column.get();

        const DataTypePtr & left_type = col_with_type_and_name_left.type;
        const DataTypePtr & right_type = col_with_type_and_name_right.type;

        /// The case when arguments are the same (tautological comparison). Return constant.
        /// NOTE: Nullable types are special case.
        /// (BTW, this function use default implementation for Nullable, so Nullable types cannot be here. Check just in case.)
        if (left_type->equals(*right_type) &&
            !left_type->isNullable() &&
            !isTuple(left_type) &&
            !WhichDataType(left_type).isFloat() &&
            col_left_untyped == col_right_untyped)
        {
            ColumnPtr result_column;

            /// Always true: =, <=, >=
            if constexpr (IsOperation<Op>::equals
                || IsOperation<Op>::less_or_equals
                || IsOperation<Op>::greater_or_equals)
            {
                result_column = DataTypeUInt8().createColumnConst(input_rows_count, 1u);
            }
            else
            {
                result_column = DataTypeUInt8().createColumnConst(input_rows_count, 0u);
            }

            if (!isColumnConst(*col_left_untyped))
                result_column = result_column->convertToFullColumnIfConst();

            return result_column;
        }

        WhichDataType which_left{left_type};
        WhichDataType which_right{right_type};

        const bool left_is_num = col_left_untyped->isNumeric();
        const bool right_is_num = col_right_untyped->isNumeric();

        const bool left_is_string = which_left.isStringOrFixedString();
        const bool right_is_string = which_right.isStringOrFixedString();

        const bool left_is_float = which_left.isFloat();
        const bool right_is_float = which_right.isFloat();

        const bool left_is_ipv4 = which_left.isIPv4();
        const bool right_is_ipv4 = which_right.isIPv4();
        const bool left_is_ipv6 = which_left.isIPv6();
        const bool right_is_ipv6 = which_right.isIPv6();
        const bool left_is_fixed_string = which_left.isFixedString();
        const bool right_is_fixed_string = which_right.isFixedString();
        size_t fixed_string_size =
            left_is_fixed_string ?
                assert_cast<const DataTypeFixedString &>(*left_type).getN() :
                (right_is_fixed_string ? assert_cast<const DataTypeFixedString &>(*right_type).getN() : 0);

        bool date_and_time_datetime = (which_left.idx != which_right.idx) && (which_left.isDate() || which_left.isDate32() || which_left.isTime() || which_left.isTime64() || which_left.isDateTime() || which_left.isDateTime64())
            && (which_right.isDate() || which_right.isDate32() || which_right.isTime() || which_right.isTime64() || which_right.isDateTime() || which_right.isDateTime64());

        /// Interval data types can be compared only when having equal units.
        bool left_is_interval = which_left.isInterval();
        bool right_is_interval = which_right.isInterval();

        bool types_equal = left_type->equals(*right_type);

        ColumnPtr res;
        if (left_is_num && right_is_num && !date_and_time_datetime
            && (!left_is_interval || !right_is_interval || types_equal))
        {
            /// See `has_number_comparison_kernel`.
            ColumnPtr col_left_number = col_with_type_and_name_left.column;
            ColumnPtr col_right_number = col_with_type_and_name_right.column;
            const TypeIndex left_number_type = col_left_number->getDataType();
            const TypeIndex right_number_type = col_right_number->getDataType();
            if (left_number_type != right_number_type
                && (left_number_type == TypeIndex::Int512 || left_number_type == TypeIndex::UInt512
                    || right_number_type == TypeIndex::Int512 || right_number_type == TypeIndex::UInt512))
            {
                col_left_number = widenNumberColumnFor512BitInteger(col_left_number);
                col_right_number = widenNumberColumnFor512BitInteger(col_right_number);
            }

            res = executeNumComparison(num_comparison_table<Op>, *col_left_number, *col_right_number, Name::name);
            if (!res)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of the first argument of function {}",
                    col_left_untyped->getName(), getName());

            return res;
        }
        if (checkAndGetDataType<DataTypeTuple>(left_type.get()) && checkAndGetDataType<DataTypeTuple>(right_type.get()))
        {
            return executeTuple(result_type, col_with_type_and_name_left, col_with_type_and_name_right, input_rows_count);
        }
        if (left_is_string && right_is_string)
        {
            res = executeString(col_left_untyped, col_right_untyped);
            if (res)
                return res;
        }
        res = executeWithConstString(result_type, col_left_untyped, col_right_untyped, left_type, right_type, input_rows_count);
        if (res)
            return res;
        if (types_equal && (which_left.isUUID() || which_left.isIPv4() || which_left.isIPv6()))
        {
            res = executeNumComparisonOfSameType(num_comparison_same_type_table<Op>, *col_left_untyped, *col_right_untyped);
            if (res)
                return res;
        }
        if ((((left_is_ipv6 && right_is_fixed_string) || (right_is_ipv6 && left_is_fixed_string))
             && fixed_string_size == IPV6_BINARY_LENGTH)
            || ((left_is_ipv4 || left_is_ipv6) && (right_is_ipv4 || right_is_ipv6)))
        {
            /// Special treatment for FixedString(16) as a binary representation of IPv6 & for comparing IPv4 & IPv6 values -
            /// CAST is customized for this cases
            ColumnPtr left_column = left_is_ipv6 ? col_with_type_and_name_left.column : castColumn(col_with_type_and_name_left, right_type);
            ColumnPtr right_column
                = right_is_ipv6 ? col_with_type_and_name_right.column : castColumn(col_with_type_and_name_right, left_type);

            return executeGenericIdenticalTypes(left_column.get(), right_column.get());
        }
        if ((isColumnedAsDecimal(left_type) || isColumnedAsDecimal(right_type)))
        {
            /// Comparing different date/time types requires implicit conversion to a common type
            if (date_and_time_datetime)
            {
                /// Unless it is a column of `Date` or `DateTime` and a constant `DateTime64`.
                if (ColumnPtr res_with_constant = compareDateOrDateTimeColumnWithConstantDateTime64<Op>(
                        col_with_type_and_name_left, col_with_type_and_name_right, true))
                    return res_with_constant;
                if (ColumnPtr res_with_constant = compareDateOrDateTimeColumnWithConstantDateTime64<Op>(
                        col_with_type_and_name_right, col_with_type_and_name_left, false))
                    return res_with_constant;

                DataTypePtr common_type = getLeastSupertype(DataTypes{left_type, right_type});
                ColumnPtr c0_converted = castColumn(col_with_type_and_name_left, common_type);
                ColumnPtr c1_converted = castColumn(col_with_type_and_name_right, common_type);
                return executeDecimal<Op, Name>(
                    {c0_converted, common_type, "left"}, {c1_converted, common_type, "right"}, params.check_decimal_overflow);
            }

            /// Check does another data type is comparable to Decimal, includes Int and Float.
            if (!allowDecimalComparison(left_type, right_type) && !date_and_time_datetime)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "No operation {} between {} and {}",
                    getName(),
                    left_type->getName(),
                    right_type->getName());
            /// When Decimal comparing to Float32/64/16, we convert both of them into Float64.
            /// Other systems like MySQL and Spark also do as this.
            if (left_is_float || right_is_float)
            {
                const auto converted_type = make_intrusive<DataTypeFloat64>();
                ColumnPtr c0_converted = castColumn(col_with_type_and_name_left, converted_type);
                ColumnPtr c1_converted = castColumn(col_with_type_and_name_right, converted_type);

                auto new_arguments
                    = ColumnsWithTypeAndName{{c0_converted, converted_type, "left"}, {c1_converted, converted_type, "right"}};
                return executeImpl(new_arguments, result_type, input_rows_count);
            }
            return executeDecimal<Op, Name>(col_with_type_and_name_left, col_with_type_and_name_right, params.check_decimal_overflow);
        }
        if (date_and_time_datetime)
        {
            DataTypePtr common_type = getLeastSupertype(DataTypes{left_type, right_type});
            ColumnPtr c0_converted = castColumn(col_with_type_and_name_left, common_type);
            ColumnPtr c1_converted = castColumn(col_with_type_and_name_right, common_type);
            res = executeNumComparison(num_comparison_table<Op>, *c0_converted, *c1_converted, Name::name);
            if (!res)
                res = executeDecimal<Op, Name>(
                    {c0_converted, common_type, "left"}, {c1_converted, common_type, "right"}, params.check_decimal_overflow);
            if (!res)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Date related common types can only be UInt32/UInt64/Int32/Decimal");
            return res;
        }
        if (types_equal)
        {
            return executeGenericIdenticalTypes(col_left_untyped, col_right_untyped);
        }

        /// Arrays are compared in executeArray, which chooses the comparison strategy based on
        /// the least supertype of the arguments.
        if (which_left.isArray() && which_right.isArray())
        {
            return executeArray(col_with_type_and_name_left, col_with_type_and_name_right, input_rows_count);
        }

        return executeGeneric(col_with_type_and_name_left, col_with_type_and_name_right);
    }

    [[nodiscard]] ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
    {
        for (const auto & argument : arguments)
        {
            ColumnPtr column = argument.column;

            if (!column || !isColumnConst(*column))
                continue;

            if (column->isNullAt(0))
            {
                /// If the result type cannot hold NULL values (e.g. LowCardinality(UInt8) when
                /// comparing with a Variant column that contains NULL but is not Nullable itself),
                /// don't constant-fold — let the runtime execution path handle NULL correctly.
                if (!canContainNull(*result_type))
                    return nullptr;
                return result_type->createColumnConst(1, Null());
            }
        }

        return nullptr;
    }

#if USE_EMBEDDED_COMPILER
    /// The check and the code do not depend on the operation, as long as it is compilable for every pair of the types.
    static_assert(isComparisonCompilableForAllPairs<Op>(CompilableComparisonTypes{}));

    [[nodiscard]] bool isCompilableImpl(const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return isCompilableComparison(arguments, result_type);
    }

    llvm::Value * compileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr &) const override
    {
        return compileComparison(builder, arguments, &CompileOp<Op>::compile);
    }
#endif
};

}
