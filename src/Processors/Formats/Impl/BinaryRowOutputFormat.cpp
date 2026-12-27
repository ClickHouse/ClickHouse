#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Processors/Formats/Impl/BinaryRowOutputFormat.h>
#include <Processors/Port.h>
#include <Formats/FormatFactory.h>
#include <Formats/registerWithNamesAndTypes.h>


namespace DB
{

BinaryRowOutputFormat::BinaryRowOutputFormat(WriteBuffer & out_, SharedHeader header, bool with_names_, bool with_types_, const FormatSettings & format_settings_)
    : IRowOutputFormat(std::move(header), out_), with_names(with_names_), with_types(with_types_), format_settings(format_settings_)
{
}

void BinaryRowOutputFormat::writePrefix()
{
    const auto & header = getPort(PortKind::Main).getHeader();
    size_t columns = header.columns();

    if (with_names || with_types)
    {
        writeVarUInt(columns, out);
    }

    if (with_names)
    {
        for (size_t i = 0; i < columns; ++i)
        {
            writeStringBinary(header.safeGetByPosition(i).name, out);
        }
    }

    if (with_types)
    {
        if (format_settings.binary.encode_types_in_binary_format)
        {
            for (size_t i = 0; i < columns; ++i)
                encodeDataType(header.safeGetByPosition(i).type, out);
        }
        else
        {
            for (size_t i = 0; i < columns; ++i)
                writeStringBinary(header.safeGetByPosition(i).type->getName(), out);
        }
    }
}

namespace
{

/// The size of a value of `column` if `serialization` writes it as its raw little-endian bytes, 0 otherwise.
template <typename... T>
[[nodiscard]] UInt8 rawValueSizeImpl(const IColumn & column, const ISerialization & serialization)
{
    if constexpr (std::endian::native != std::endian::little)
        return 0;

    /// At most one of the types matches, so the sum is either its size or zero.
    return static_cast<UInt8>(
        (((typeid(serialization) == typeid(SerializationNumber<T>) && typeid(column) == typeid(ColumnVector<T>)) ? sizeof(T) : 0) + ...));
}

[[nodiscard]] UInt8 rawValueSize(const IColumn & column, const ISerialization & serialization)
{
    return rawValueSizeImpl<UInt8, UInt16, UInt32, UInt64, UInt128, UInt256, Int8, Int16, Int32, Int64, Int128, Int256, Float32, Float64>(
        column, serialization);
}

template <size_t size>
ALWAYS_INLINE void writeRawValue(const char * values, size_t row_num, WriteBuffer & out)
{
    out.write(values + row_num * size, size);
}

}

void BinaryRowOutputFormat::consume(Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    const auto & columns = chunk.getColumns();
    updateSerializationsIfNeeded(columns);

    raw_value_sizes.resize(num_columns);
    raw_values.resize(num_columns);
    bool has_raw_values = false;
    for (size_t i = 0; i < num_columns; ++i)
    {
        raw_value_sizes[i] = rawValueSize(*columns[i], *serializations[i]);
        raw_values[i] = raw_value_sizes[i] ? columns[i]->getRawData().data() : nullptr;
        has_raw_values |= raw_value_sizes[i] != 0;
    }

    if (!has_raw_values)
    {
        for (size_t row = 0; row < num_rows; ++row)
        {
            for (size_t i = 0; i < num_columns; ++i)
                serializations[i]->serializeBinary(*columns[i], row, out, format_settings);
            first_row = false;
        }
        return;
    }

    for (size_t row = 0; row < num_rows; ++row)
    {
        for (size_t i = 0; i < num_columns; ++i)
        {
            switch (raw_value_sizes[i])
            {
                case 1: writeRawValue<1>(raw_values[i], row, out); break;
                case 2: writeRawValue<2>(raw_values[i], row, out); break;
                case 4: writeRawValue<4>(raw_values[i], row, out); break;
                case 8: writeRawValue<8>(raw_values[i], row, out); break;
                case 16: writeRawValue<16>(raw_values[i], row, out); break;
                case 32: writeRawValue<32>(raw_values[i], row, out); break;
                default: serializations[i]->serializeBinary(*columns[i], row, out, format_settings); break;
            }
        }
        first_row = false;
    }
}

void BinaryRowOutputFormat::writeField(const IColumn & column, const ISerialization & serialization, size_t row_num)
{
    serialization.serializeBinary(column, row_num, out, format_settings);
}


void registerOutputFormatRowBinary(FormatFactory & factory);
void registerOutputFormatRowBinary(FormatFactory & factory)
{
    auto register_func = [&](const String & format_name, bool with_names, bool with_types)
    {
        factory.registerOutputFormat(format_name, [with_names, with_types](
            WriteBuffer & buf,
            const Block & sample,
            const FormatSettings & format_settings,
            FormatFilterInfoPtr /*format_filter_info*/)
        {
            return std::make_shared<BinaryRowOutputFormat>(buf, std::make_shared<const Block>(sample), with_names, with_types, format_settings);
        });
        factory.markOutputFormatSupportsParallelFormatting(format_name);
    };

    registerWithNamesAndTypes("RowBinary", register_func);

    factory.markOutputFormatNotTTYFriendly("RowBinary");
    factory.markOutputFormatNotTTYFriendly("RowBinaryWithNames");
    factory.markOutputFormatNotTTYFriendly("RowBinaryWithNamesAndTypes");
    factory.setContentType("RowBinary", "application/octet-stream");
    factory.setContentType("RowBinaryWithNames", "application/octet-stream");
    factory.setContentType("RowBinaryWithNamesAndTypes", "application/octet-stream");
}

}
