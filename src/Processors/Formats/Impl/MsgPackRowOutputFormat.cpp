#include <Processors/Formats/Impl/MsgPackRowOutputFormat.h>
#include <Processors/Port.h>

#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>

#include <Core/UUID.h>

#include <IO/WriteHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnLowCardinality.h>

#include <Formats/FormatFactory.h>
#include <Formats/MsgPack.h>
#include <Formats/MsgPackExtensionTypes.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

void writeBinaryString(std::string_view data, WriteBuffer & out)
{
    MsgPack::writeBinaryHeader(data.size(), out);
    out.write(data.data(), data.size());
}

}

MsgPackRowOutputFormat::MsgPackRowOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_)
    : IRowOutputFormat(std::move(header_), out_), format_settings(format_settings_) {}

void MsgPackRowOutputFormat::serializeField(const IColumn & column, const DataTypePtr & data_type, size_t row_num)
{
    switch (data_type->getTypeId())
    {
        case TypeIndex::UInt8:
        {
            MsgPack::writeUnsignedInteger(assert_cast<const ColumnUInt8 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::Date: [[fallthrough]];
        case TypeIndex::UInt16:
        {
            MsgPack::writeUnsignedInteger(assert_cast<const ColumnUInt16 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::DateTime: [[fallthrough]];
        case TypeIndex::UInt32:
        {
            MsgPack::writeUnsignedInteger(assert_cast<const ColumnUInt32 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::IPv4:
        {
            MsgPack::writeUnsignedInteger(assert_cast<const ColumnIPv4 &>(column).getElement(row_num).toUnderType(), out);
            return;
        }
        case TypeIndex::UInt64:
        {
            MsgPack::writeUnsignedInteger(assert_cast<const ColumnUInt64 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::Enum8: [[fallthrough]];
        case TypeIndex::Int8:
        {
            MsgPack::writeSignedInteger(assert_cast<const ColumnInt8 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::Enum16: [[fallthrough]];
        case TypeIndex::Int16:
        {
            MsgPack::writeSignedInteger(assert_cast<const ColumnInt16 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::Date32: [[fallthrough]];
        case TypeIndex::Int32:
        {
            MsgPack::writeSignedInteger(assert_cast<const ColumnInt32 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::Int64:
        {
            MsgPack::writeSignedInteger(assert_cast<const ColumnInt64 &>(column).getElement(row_num), out);
            return;
        }
        /// The bytes of the value in memory.
        case TypeIndex::Int128: [[fallthrough]];
        case TypeIndex::UInt128: [[fallthrough]];
        case TypeIndex::Int256: [[fallthrough]];
        case TypeIndex::UInt256: [[fallthrough]];
        case TypeIndex::Int512: [[fallthrough]];
        case TypeIndex::UInt512: [[fallthrough]];
        case TypeIndex::Decimal128: [[fallthrough]];
        case TypeIndex::Decimal256: [[fallthrough]];
        case TypeIndex::Decimal512: [[fallthrough]];
        case TypeIndex::String: [[fallthrough]];
        case TypeIndex::FixedString: [[fallthrough]];
        case TypeIndex::IPv6:
        {
            writeBinaryString(column.getDataAt(row_num), out);
            return;
        }
        case TypeIndex::Float32:
        {
            MsgPack::writeFloat32(assert_cast<const ColumnFloat32 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::Float64:
        {
            MsgPack::writeFloat64(assert_cast<const ColumnFloat64 &>(column).getElement(row_num), out);
            return;
        }
        case TypeIndex::DateTime64:
        {
            /// As `uint 64`: a negative value is written as its two's complement.
            MsgPack::writeUnsignedInteger(static_cast<UInt64>(assert_cast<const DataTypeDateTime64::ColumnType &>(column).getElement(row_num).value), out);
            return;
        }
        case TypeIndex::Decimal32:
        {
            MsgPack::writeSignedInteger(assert_cast<const ColumnDecimal<Decimal32> &>(column).getElement(row_num).value, out);
            return;
        }
        case TypeIndex::Decimal64:
        {
            MsgPack::writeSignedInteger(assert_cast<const ColumnDecimal<Decimal64> &>(column).getElement(row_num).value, out);
            return;
        }
        case TypeIndex::Array:
        {
            checkStackSize();
            const auto & nested_type = assert_cast<const DataTypeArray &>(*data_type).getNestedType();
            const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
            const IColumn & nested_column = column_array.getData();
            ColumnArray::OffsetsView offsets = column_array.getOffsets();
            size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
            size_t size = offsets[row_num] - offset;
            MsgPack::writeArrayHeader(size, out);
            for (size_t i = 0; i < size; ++i)
            {
                serializeField(nested_column, nested_type, offset + i);
            }
            return;
        }
        case TypeIndex::Tuple:
        {
            checkStackSize();
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*data_type);
            const auto & nested_types = tuple_type.getElements();
            const ColumnTuple & column_tuple = assert_cast<const ColumnTuple &>(column);
            const auto & nested_columns = column_tuple.getColumns();
            MsgPack::writeArrayHeader(nested_types.size(), out);
            for (size_t i = 0; i < nested_types.size(); ++i)
                serializeField(*nested_columns[i], nested_types[i], row_num);
            return;
        }
        case TypeIndex::Nullable:
        {
            const auto & nested_type = assert_cast<const DataTypeNullable &>(*data_type).getNestedType();
            const ColumnNullable & column_nullable = assert_cast<const ColumnNullable &>(column);
            if (!column_nullable.isNullAt(row_num))
                serializeField(column_nullable.getNestedColumn(), nested_type, row_num);
            else
                MsgPack::writeNil(out);
            return;
        }
        case TypeIndex::Nothing:
        {
            MsgPack::writeNil(out);
            return;
        }
        case TypeIndex::Map:
        {
            checkStackSize();
            const auto & map_column = assert_cast<const ColumnMap &>(column);
            const auto & nested_column = map_column.getNestedColumn();
            const auto & key_value_columns = map_column.getNestedData().getColumns();
            const auto & key_column = key_value_columns[0];
            const auto & value_column = key_value_columns[1];

            const auto & map_type = assert_cast<const DataTypeMap &>(*data_type);
            const auto & offsets = nested_column.getOffsets();
            size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
            size_t size = offsets[row_num] - offset;
            MsgPack::writeMapHeader(size, out);
            for (size_t i = 0; i < size; ++i)
            {
                serializeField(*key_column, map_type.getKeyType(), offset + i);
                serializeField(*value_column, map_type.getValueType(), offset + i);
            }
            return;
        }
        case TypeIndex::LowCardinality:
        {
            const auto & lc_column = assert_cast<const ColumnLowCardinality &>(column);
            const auto & dict_type = assert_cast<const DataTypeLowCardinality &>(*data_type).getDictionaryType();
            auto dict_column = lc_column.getDictionary().getNestedColumn();
            size_t index = lc_column.getIndexAt(row_num);
            serializeField(*dict_column, dict_type, index);
            return;
        }
        case TypeIndex::UUID:
        {
            const UUID value = assert_cast<const ColumnUUID &>(column).getElement(row_num);
            switch (format_settings.msgpack.output_uuid_representation)
            {
                case FormatSettings::MsgPackUUIDRepresentation::BIN:
                {
                    MsgPack::writeBinaryHeader(sizeof(UUID), out);
                    writeBinary(value, out);
                    return;
                }
                case FormatSettings::MsgPackUUIDRepresentation::STR:
                {
                    /// The text of a UUID always has 36 characters.
                    MsgPack::writeStringHeader(36, out);
                    writeText(value, out);
                    return;
                }
                case FormatSettings::MsgPackUUIDRepresentation::EXT:
                {
                    MsgPack::writeExtensionHeader(sizeof(UUID), Int8(MsgPackExtensionTypes::UUIDType), out);
                    writeBinaryBigEndian(UUIDHelpers::getHighBytes(value), out);
                    writeBinaryBigEndian(UUIDHelpers::getLowBytes(value), out);
                    return;
                }
            }
        }
        default:
            break;
    }
    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type {} is not supported for MsgPack output format", data_type->getName());
}

void MsgPackRowOutputFormat::write(const Columns & columns, size_t row_num)
{
    size_t columns_size = columns.size();
    for (size_t i = 0; i < columns_size; ++i)
    {
        serializeField(*columns[i], types[i], row_num);
    }
}


void registerOutputFormatMsgPack(FormatFactory & factory);
void registerOutputFormatMsgPack(FormatFactory & factory)
{
    factory.registerOutputFormat("MsgPack", [](
            WriteBuffer & buf,
            const Block & sample,
            const FormatSettings & settings,
            FormatFilterInfoPtr /*format_filter_info*/)
    {
        return std::make_shared<MsgPackRowOutputFormat>(buf, std::make_shared<const Block>(sample), settings);
    });
    factory.markOutputFormatSupportsParallelFormatting("MsgPack");
    factory.markOutputFormatNotTTYFriendly("MsgPack");
    factory.setContentType("MsgPack", "application/octet-stream");
}

}
