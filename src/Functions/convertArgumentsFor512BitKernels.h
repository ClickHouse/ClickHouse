#pragma once

#include <algorithm>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/intExp.h>
#include <Common/typeid_cast.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/castColumn.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
}

/** The 512-bit types are rarely used, and a kernel of a binary function for every pair of a 512-bit type with
  * another numeric type takes a lot of code. So the arithmetic and comparison functions have kernels only for
  * a few pairs with a 512-bit type, and the other argument is converted in advance by the functions below.
  * A conversion here keeps the value of every row, so it can be used wherever the result of a function
  * depends only on the values of its arguments.
  */

/// Converts a narrower decimal to `Decimal512` of the same scale. Any other argument is returned as is.
inline ColumnWithTypeAndName widenDecimalTo512(const ColumnWithTypeAndName & argument)
{
    const WhichDataType which(argument.type);
    if (!which.isDecimal32() && !which.isDecimal64() && !which.isDecimal128() && !which.isDecimal256())
        return argument;

    const DataTypePtr widened_type
        = std::make_shared<DataTypeDecimal<Decimal512>>(DecimalUtils::max_precision<Decimal512>, getDecimalScale(*argument.type));
    return {castColumn(argument, widened_type), widened_type, argument.name};
}

/// Converts an argument of a pair with `Decimal512`: a narrower decimal to `Decimal512` of the same scale,
/// an integer of up to 256 bits to `Int512`. Any other argument is returned as is.
inline ColumnWithTypeAndName widenArgumentForDecimal512(const ColumnWithTypeAndName & argument)
{
    const WhichDataType which(argument.type);
    if ((which.isInt() || which.isUInt()) && !which.isInt512() && !which.isUInt512())
    {
        const DataTypePtr widened_type = std::make_shared<DataTypeInt512>();
        return {castColumn(argument, widened_type), widened_type, argument.name};
    }

    return widenDecimalTo512(argument);
}

/// Converts a 512-bit integer that is compared with a `DateTime64` or a `Time64` of the scale `scale` to `Int512`,
/// limiting it to the range from -10^(153 - scale) to 10^(153 - scale). These types hold 64-bit values, so every
/// value of them is strictly inside the range, and an integer outside of it compares with them as the bound does.
/// The comparison brings the integer to the scale of the other argument, multiplying it by 10^scale, and the bound
/// multiplied by it still fits into `Int512`. So the comparison cannot overflow, and it does not matter that half of
/// the values of `UInt512` are above the maximum of `Int512`.
/// It is not for the decimals: a `Decimal512` can hold a value that takes all the 512 bits.
inline ColumnWithTypeAndName limit512BitIntegerForComparisonWithTime(const ColumnWithTypeAndName & argument, UInt32 scale)
{
    const Int512 bound = common::exp10_i512(static_cast<int>(DecimalUtils::max_precision<Decimal512> - scale));

    const bool is_const = isColumnConst(*argument.column);
    const IColumn & source = is_const ? assert_cast<const ColumnConst &>(*argument.column).getDataColumn() : *argument.column;

    auto limited = ColumnVector<Int512>::create(source.size());
    auto & to = limited->getData();
    if (const auto * unsigned_column = typeid_cast<const ColumnVector<UInt512> *>(&source))
    {
        const UInt512 unsigned_bound = static_cast<UInt512>(bound);
        const auto & from = unsigned_column->getData();
        for (size_t i = 0; i < from.size(); ++i)
            to[i] = from[i] > unsigned_bound ? bound : static_cast<Int512>(from[i]);
    }
    else
    {
        const auto & from = assert_cast<const ColumnVector<Int512> &>(source).getData();
        for (size_t i = 0; i < from.size(); ++i)
            to[i] = from[i] > bound ? bound : (from[i] < -bound ? -bound : from[i]);
    }

    ColumnPtr column = std::move(limited);
    if (is_const)
        column = ColumnConst::create(column, argument.column->size());
    return {column, std::make_shared<DataTypeInt512>(), argument.name};
}

/// Converts a 512-bit integer to the 256-bit integer of the same signedness, for an operation with a narrower
/// decimal, whose result is of the type of the decimal. Any other argument is returned as is.
/// A value that does not fit into the result of the operation is an overflow: with `check_overflow`, it is
/// an exception, as it is in the kernel of the decimal with an integer of any other width, and without it
/// the upper bits are dropped, as that kernel drops them. So a value that does not fit into 256 bits is treated
/// here in the same way.
/// `rows_without_result` is the null map of the divisor of a division: the kernel does not calculate the rows
/// where the divisor is `NULL`, so a value in such a row cannot be an overflow. It has one element if the divisor
/// is a constant.
inline ColumnWithTypeAndName narrowIntegerFrom512(
    const ColumnWithTypeAndName & argument, bool check_overflow, const PaddedPODArray<UInt8> * rows_without_result = nullptr)
{
    const WhichDataType which(argument.type);
    if (!which.isInt512() && !which.isUInt512())
        return argument;

    if (check_overflow)
    {
        const bool is_const = isColumnConst(*argument.column);
        const IColumn & source = is_const ? assert_cast<const ColumnConst &>(*argument.column).getDataColumn() : *argument.column;

        /// Whether no row has a result, and whether the rows are to be looked up one by one.
        /// A constant argument, or a constant divisor, is without a result if every divisor is `NULL`. It is so
        /// for a block without rows as well: a header is calculated on such a block, and nothing overflows there.
        bool is_every_row_without_result = false;
        bool is_checked_by_row = false;
        if (rows_without_result)
        {
            if (is_const || rows_without_result->size() != source.size())
                is_every_row_without_result = std::ranges::all_of(*rows_without_result, [](UInt8 is_null) { return is_null != 0; });
            else
                is_checked_by_row = true;
        }

        const auto check = [&](const auto & values)
        {
            for (size_t row = 0; row < values.size(); ++row)
            {
                if (is_checked_by_row && (*rows_without_result)[row])
                    continue;

                /// The upper half is the sign extension of the lower half for a signed value, and zero for an unsigned one.
                const auto & value = values[row];
                using Wide = std::decay_t<decltype(value)>;
                using Narrow = std::conditional_t<is_signed_v<Wide>, Int256, UInt256>;
                if (static_cast<Wide>(static_cast<Narrow>(value)) != value)
                    throw Exception(
                        ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow: the operand does not fit into the 256 bits of an integer");
            }
        };

        if (is_every_row_without_result)
        {
            /// Nothing is calculated, so nothing can overflow.
        }
        else if (which.isInt512())
            check(assert_cast<const ColumnVector<Int512> &>(source).getData());
        else
            check(assert_cast<const ColumnVector<UInt512> &>(source).getData());
    }

    const DataTypePtr narrowed_type = which.isInt512() ? DataTypePtr(std::make_shared<DataTypeInt256>()) : DataTypePtr(std::make_shared<DataTypeUInt256>());
    return {castColumn(argument, narrowed_type), narrowed_type, argument.name};
}

/// Converts a column of numbers that is compared with a column of 512-bit integers: narrower integers to
/// the 512-bit integer of the same signedness, narrower floating point numbers to `Float64`.
/// The column is identified by the type of its values, because the columns of other data types,
/// such as `Date` or `Enum8`, hold numbers as well. Any other column is returned as is.
inline ColumnPtr widenNumberColumnFor512BitInteger(const ColumnPtr & column)
{
    const auto convert = [&]<typename From, typename To>(TypeList<From, To>) -> ColumnPtr
    {
        return castColumn({column, std::make_shared<DataTypeNumber<From>>(), ""}, std::make_shared<DataTypeNumber<To>>());
    };

    switch (column->getDataType())
    {
        case TypeIndex::UInt8: return convert(TypeList<UInt8, UInt512>{});
        case TypeIndex::UInt16: return convert(TypeList<UInt16, UInt512>{});
        case TypeIndex::UInt32: return convert(TypeList<UInt32, UInt512>{});
        case TypeIndex::UInt64: return convert(TypeList<UInt64, UInt512>{});
        case TypeIndex::UInt128: return convert(TypeList<UInt128, UInt512>{});
        case TypeIndex::UInt256: return convert(TypeList<UInt256, UInt512>{});
        case TypeIndex::Int8: return convert(TypeList<Int8, Int512>{});
        case TypeIndex::Int16: return convert(TypeList<Int16, Int512>{});
        case TypeIndex::Int32: return convert(TypeList<Int32, Int512>{});
        case TypeIndex::Int64: return convert(TypeList<Int64, Int512>{});
        case TypeIndex::Int128: return convert(TypeList<Int128, Int512>{});
        case TypeIndex::Int256: return convert(TypeList<Int256, Int512>{});
        case TypeIndex::BFloat16: return convert(TypeList<BFloat16, Float64>{});
        case TypeIndex::Float32: return convert(TypeList<Float32, Float64>{});
        default: return column;
    }
}

}
