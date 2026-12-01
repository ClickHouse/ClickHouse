#pragma once

#include <Columns/IColumn.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/castColumn.h>


namespace DB
{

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

/// Converts a 512-bit integer to the 256-bit integer of the same signedness. Any other argument is returned as is.
/// Unlike the conversions above, this one is possible only if every value fits into 256 bits: it throws otherwise.
inline ColumnWithTypeAndName narrowIntegerFrom512(const ColumnWithTypeAndName & argument)
{
    const WhichDataType which(argument.type);
    DataTypePtr narrowed_type;
    if (which.isInt512())
        narrowed_type = std::make_shared<DataTypeInt256>();
    else if (which.isUInt512())
        narrowed_type = std::make_shared<DataTypeUInt256>();
    else
        return argument;

    return {castColumnAccurate(argument, narrowed_type), narrowed_type, argument.name};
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
