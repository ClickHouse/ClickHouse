#include <Processors/Formats/Impl/TextOutputColumn.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Common/Exception.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/Serializations/SerializationDecimal.h>
#include <DataTypes/Serializations/SerializationNumber.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

template <typename T>
[[nodiscard]] bool trySetNumberData(const IColumn & column, const ISerialization & serialization, const IDataType & type, TextOutputColumn & result)
{
    if constexpr (is_decimal<T>)
    {
        if (typeid(serialization) != typeid(SerializationDecimal<T>) || typeid(column) != typeid(ColumnDecimal<T>)
            || typeid(type) != typeid(DataTypeDecimal<T>))
            return false;

        result.number_data = assert_cast<const ColumnDecimal<T> &>(column).getData().data();
        result.decimal_scale = assert_cast<const DataTypeDecimal<T> &>(type).getScale();
    }
    else
    {
        if (typeid(serialization) != typeid(SerializationNumber<T>) || typeid(column) != typeid(ColumnVector<T>))
            return false;

        result.number_data = assert_cast<const ColumnVector<T> &>(column).getData().data();
    }

    result.number_type = TypeToTypeIndex<T>;
    return true;
}

template <typename... T>
[[nodiscard]] TextOutputColumn getTextOutputColumnImpl(const IColumn & column, const ISerialization & serialization, const IDataType & type)
{
    TextOutputColumn result{.column = &column, .serialization = &serialization};
    const TypeIndex type_id = type.getTypeId();
    static_cast<void>(((type_id == TypeToTypeIndex<T> && trySetNumberData<T>(column, serialization, type, result)) || ...));
    return result;
}

}

TextOutputColumn getTextOutputColumn(const IColumn & column, const ISerialization & serialization, const IDataType & type)
{
    return getTextOutputColumnImpl<
        UInt8, UInt16, UInt32, UInt64, UInt128, UInt256, UInt512,
        Int8, Int16, Int32, Int64, Int128, Int256, Int512,
        BFloat16, Float32, Float64,
        Decimal32, Decimal64, Decimal128, Decimal256, Decimal512>(column, serialization, type);
}

void throwUnexpectedNumberType(TypeIndex type)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type {} of a number column of a text output format", type);
}

template <typename T>
void writeOtherNumberText(const T & value, UInt32 scale, WriteBuffer & out, const FormatSettings & settings)
{
    if constexpr (is_decimal<T>)
        writeText(value, scale, out, settings.decimal_trailing_zeros,
                  /* fixed_fractional_length= */ false, /* fractional_length= */ 0,
                  settings.always_write_decimal_point_in_float_and_decimal);
    else if constexpr (is_floating_point<T>)
        writeFloatText(value, out, settings, settings.always_write_decimal_point_in_float_and_decimal);
    else
        writeText(value, out);
}

template void writeOtherNumberText<UInt128>(const UInt128 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<UInt256>(const UInt256 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<UInt512>(const UInt512 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Int128>(const Int128 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Int256>(const Int256 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Int512>(const Int512 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<BFloat16>(const BFloat16 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Decimal32>(const Decimal32 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Decimal64>(const Decimal64 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Decimal128>(const Decimal128 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Decimal256>(const Decimal256 &, UInt32, WriteBuffer &, const FormatSettings &);
template void writeOtherNumberText<Decimal512>(const Decimal512 &, UInt32, WriteBuffer &, const FormatSettings &);

}
