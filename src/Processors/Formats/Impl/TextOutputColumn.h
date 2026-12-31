#pragma once

#include <Core/TypeId.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteHelpers.h>


namespace DB
{

class IColumn;
class IDataType;
class ISerialization;

/// A column of a chunk written by a text row output format, with its serialization.
/// If the column is exactly `ColumnVector<T>` written by exactly `SerializationNumber<T>`, or exactly `ColumnDecimal<T>` written by
/// exactly `SerializationDecimal<T>`, `number_type` is the type of its values, `number_data` its data and `decimal_scale` the scale
/// of a decimal; otherwise `number_type` is `TypeIndex::Nothing`.
struct TextOutputColumn
{
    const IColumn * column = nullptr;
    const ISerialization * serialization = nullptr;
    TypeIndex number_type = TypeIndex::Nothing;
    const void * number_data = nullptr;
    UInt32 decimal_scale = 0;
};

[[nodiscard]] TextOutputColumn getTextOutputColumn(const IColumn & column, const ISerialization & serialization, const IDataType & type);

/// Writes a value of a number type that `writeNumberText` does not write inline. `scale` is the scale of a decimal.
[[noreturn]] void throwUnexpectedNumberType(TypeIndex type);

template <typename T>
void writeOtherNumberText(const T & value, UInt32 scale, WriteBuffer & out, const FormatSettings & settings);

/// Writes the value in row `row_num` as `SerializationNumber` or `SerializationDecimal` writes it in text formats. Returns false for
/// other columns.
ALWAYS_INLINE inline bool writeNumberText(const TextOutputColumn & column, size_t row_num, WriteBuffer & out, const FormatSettings & settings)
{
    switch (column.number_type)
    {
        case TypeIndex::Nothing: return false;
        case TypeIndex::UInt8: writeText(static_cast<const UInt8 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::UInt16: writeText(static_cast<const UInt16 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::UInt32: writeText(static_cast<const UInt32 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::UInt64: writeText(static_cast<const UInt64 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::Int8: writeText(static_cast<const Int8 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::Int16: writeText(static_cast<const Int16 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::Int32: writeText(static_cast<const Int32 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::Int64: writeText(static_cast<const Int64 *>(column.number_data)[row_num], out); return true;
        case TypeIndex::Float32:
            writeFloatText(static_cast<const Float32 *>(column.number_data)[row_num], out, settings, settings.always_write_decimal_point_in_float_and_decimal);
            return true;
        case TypeIndex::Float64:
            writeFloatText(static_cast<const Float64 *>(column.number_data)[row_num], out, settings, settings.always_write_decimal_point_in_float_and_decimal);
            return true;
        case TypeIndex::UInt128: writeOtherNumberText(static_cast<const UInt128 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::UInt256: writeOtherNumberText(static_cast<const UInt256 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::UInt512: writeOtherNumberText(static_cast<const UInt512 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::Int128: writeOtherNumberText(static_cast<const Int128 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::Int256: writeOtherNumberText(static_cast<const Int256 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::Int512: writeOtherNumberText(static_cast<const Int512 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::BFloat16: writeOtherNumberText(static_cast<const BFloat16 *>(column.number_data)[row_num], 0, out, settings); return true;
        case TypeIndex::Decimal32:
            writeOtherNumberText(static_cast<const Decimal32 *>(column.number_data)[row_num], column.decimal_scale, out, settings);
            return true;
        case TypeIndex::Decimal64:
            writeOtherNumberText(static_cast<const Decimal64 *>(column.number_data)[row_num], column.decimal_scale, out, settings);
            return true;
        case TypeIndex::Decimal128:
            writeOtherNumberText(static_cast<const Decimal128 *>(column.number_data)[row_num], column.decimal_scale, out, settings);
            return true;
        case TypeIndex::Decimal256:
            writeOtherNumberText(static_cast<const Decimal256 *>(column.number_data)[row_num], column.decimal_scale, out, settings);
            return true;
        case TypeIndex::Decimal512:
            writeOtherNumberText(static_cast<const Decimal512 *>(column.number_data)[row_num], column.decimal_scale, out, settings);
            return true;
        default:
            throwUnexpectedNumberType(column.number_type);
    }
}

}
