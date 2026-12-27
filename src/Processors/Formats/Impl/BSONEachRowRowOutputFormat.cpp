#include <Processors/Formats/Impl/BSONEachRowRowOutputFormat.h>

#include <Formats/FormatFactory.h>
#include <Formats/BSONTypes.h>

#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Common/isValidUTF8.h>
#include <Core/UUID.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnDecimal.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesDecimal.h>

#include <IO/WriteHelpers.h>
#include <IO/WriteBufferValidUTF8.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <Processors/Port.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
}

/// BSON element names (column names, `Tuple` element names, `Map` keys) are NUL-terminated UTF-8 strings. Write
/// them as they are, only replacing invalid UTF-8; the input format reads them back verbatim. A zero byte would end
/// the name early and corrupt the document, so it is written as `\u0000`, as before (see `02593_bson_more_types`).
static String toValidUTF8String(std::string_view name)
{
    /// Nothing to replace or escape, the usual case: this runs per row for every `Tuple` element name and `Map` key.
    /// (`isAllASCII` accepts the zero byte, hence the second check.)
    if (isAllASCII(reinterpret_cast<const UInt8 *>(name.data()), name.size()) && !name.contains('\0'))
        return String(name);

    WriteBufferFromOwnString buf;
    {
        WriteBufferValidUTF8 validating_buf(buf);
        for (const char c : name)
        {
            if (c == '\0')
                writeCString("\\u0000", validating_buf);
            else
                writeChar(c, validating_buf);
        }
        /// The destructor of `WriteBufferValidUTF8` catches and suppresses a failure of the final
        /// flush, which would leave `buf` empty (or partial). Flush explicitly so a failure
        /// propagates as itself.
        validating_buf.finalize();
    }
    return buf.str();
}

/// The text of a `Map` key, which becomes a BSON element name. A `FixedString` key is written without its zero
/// padding, which the input format restores, only if the rest is a name that `toValidUTF8String` keeps as is and
/// never makes from other bytes: valid UTF-8 without `\u0000` and U+FFFD. Any other key is written in full.
static void serializeMapKeyText(
    const IColumn & key_column,
    bool is_fixed_string_key,
    const ISerialization & key_serialization,
    size_t row_num,
    WriteBuffer & buf,
    const FormatSettings & settings)
{
    if (is_fixed_string_key)
    {
        std::string_view key = key_column.getDataAt(row_num);
        size_t first_zero = key.find('\0');
        if (first_zero != std::string_view::npos && key.find_first_not_of('\0', first_zero) == std::string_view::npos)
        {
            std::string_view name = key.substr(0, first_zero);
            if (UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(name.data()), name.size()) && !name.contains("\\u0000")
                && !name.contains("\xEF\xBF\xBD"))
            {
                writeString(name, buf);
                return;
            }
        }
    }
    key_serialization.serializeText(key_column, row_num, buf, settings);
}

BSONEachRowRowOutputFormat::BSONEachRowRowOutputFormat(
    WriteBuffer & out_, SharedHeader header_, const FormatSettings & settings_)
    : IRowOutputFormat(std::move(header_), out_), settings(settings_)
{
    const auto & sample = getPort(PortKind::Main).getHeader();
    fields.reserve(sample.columns());
    for (const auto & field : sample.getNamesAndTypes())
        fields.emplace_back(toValidUTF8String(field.name), field.type);
}

static void writeBSONSize(size_t size, WriteBuffer & buf)
{
    if (size > MAX_BSON_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too large document/value size: {}. Maximum allowed size: {}.", size, MAX_BSON_SIZE);

    writeBinaryLittleEndian(BSONSizeT(size), buf);
}

template <typename Type>
static void writeBSONType(Type type, WriteBuffer & buf)
{
    UInt8 value = UInt8(type);
    writeBinary(value, buf);
}

static void writeBSONTypeAndKeyName(BSONType type, const String & name, WriteBuffer & buf)
{
    writeBSONType(type, buf);
    writeString(name, buf);
    writeChar(0x00, buf);
}

template <typename ColumnType, typename ValueType>
static void writeBSONNumber(BSONType type, const IColumn & column, size_t row_num, const String & name, WriteBuffer & buf)
{
    writeBSONTypeAndKeyName(type, name, buf);
    writeBinaryLittleEndian(ValueType(assert_cast<const ColumnType &>(column).getElement(row_num)), buf);
}

template <typename StringColumnType>
static void writeBSONString(const IColumn & column, size_t row_num, const String & name, WriteBuffer & buf, bool as_bson_string)
{
    const auto & string_column = assert_cast<const StringColumnType &>(column);
    std::string_view data = string_column.getDataAt(row_num);
    if (as_bson_string)
    {
        writeBSONTypeAndKeyName(BSONType::STRING, name, buf);
        writeBSONSize(data.size() + 1, buf);
        writeString(data, buf);
        writeChar(0x00, buf);
    }
    else
    {
        writeBSONTypeAndKeyName(BSONType::BINARY, name, buf);
        writeBSONSize(data.size(), buf);
        writeBSONType(BSONBinarySubtype::BINARY, buf);
        writeString(data, buf);
    }
}

template <class ColumnType>
static void writeBSONBigInteger(const IColumn & column, size_t row_num, const String & name, WriteBuffer & buf)
{
    writeBSONTypeAndKeyName(BSONType::BINARY, name, buf);
    writeBSONSize(sizeof(typename ColumnType::ValueType), buf);
    writeBSONType(BSONBinarySubtype::BINARY, buf);
    writeBinaryLittleEndian(assert_cast<const ColumnType &>(column).getElement(row_num), buf);
}

const ISerialization & BSONEachRowRowOutputFormat::getMapKeySerialization(const DataTypePtr & key_type)
{
    auto & serialization = map_key_serializations[key_type];
    if (!serialization)
        serialization = key_type->getDefaultSerialization();
    return *serialization;
}

size_t BSONEachRowRowOutputFormat::countBSONFieldSize(const IColumn & column, const DataTypePtr & data_type, size_t row_num, const String & name)
{
    size_t size = 1; // Field type
    size += name.size() + 1; // Field name and \0
    switch (data_type->getTypeId())
    {
        case TypeIndex::Int8: [[fallthrough]];
        case TypeIndex::Int16: [[fallthrough]];
        case TypeIndex::UInt16: [[fallthrough]];
        case TypeIndex::Date: [[fallthrough]];
        case TypeIndex::Date32: [[fallthrough]];
        case TypeIndex::Decimal32: [[fallthrough]];
        case TypeIndex::IPv4: [[fallthrough]];
        case TypeIndex::Enum8: [[fallthrough]];
        case TypeIndex::Enum16: [[fallthrough]];
        case TypeIndex::Int32:
        {
            return size + sizeof(Int32);
        }
        case TypeIndex::UInt8:
        {
            if (isBool(data_type))
                return size + 1;

            return size + sizeof(Int32);
        }
        case TypeIndex::Float32: [[fallthrough]];
        case TypeIndex::Float64: [[fallthrough]];
        case TypeIndex::UInt32: [[fallthrough]];
        case TypeIndex::Int64: [[fallthrough]];
        case TypeIndex::UInt64: [[fallthrough]];
        case TypeIndex::DateTime: [[fallthrough]];
        case TypeIndex::Decimal64: [[fallthrough]];
        case TypeIndex::DateTime64:
        {
            return size + sizeof(UInt64);
        }
        case TypeIndex::Int128: [[fallthrough]];
        case TypeIndex::UInt128: [[fallthrough]];
        case TypeIndex::Decimal128:
        {
            return size + sizeof(BSONSizeT) + 1 + sizeof(UInt128); // Size of a binary + binary subtype + 16 bytes of value
        }
        case TypeIndex::Int256: [[fallthrough]];
        case TypeIndex::UInt256: [[fallthrough]];
        case TypeIndex::Decimal256:
        {
            return size + sizeof(BSONSizeT) + 1 + sizeof(UInt256); // Size of a binary + binary subtype + 32 bytes of value
        }
        case TypeIndex::Int512: [[fallthrough]];
        case TypeIndex::UInt512: [[fallthrough]];
        case TypeIndex::Decimal512:
        {
            return size + sizeof(BSONSizeT) + 1 + sizeof(UInt512); // Size of a binary + binary subtype + 64 bytes of value
        }
        case TypeIndex::String:
        {
            const auto & string_column = assert_cast<const ColumnString &>(column);
            return size + sizeof(BSONSizeT) + string_column.getDataAt(row_num).size() + 1; // Size of data + data + \0 or BSON subtype (in case of BSON binary)
        }
        case TypeIndex::FixedString:
        {
            const auto & string_column = assert_cast<const ColumnFixedString &>(column);
            return size + sizeof(BSONSizeT) + string_column.getN() + 1; // Size of data + data + \0 or BSON subtype (in case of BSON binary)
        }
        case TypeIndex::IPv6:
        {
            return size + sizeof(BSONSizeT) + 1 + sizeof(IPv6); // Size of data + BSON binary subtype + 16 bytes of value
        }
        case TypeIndex::UUID:
        case TypeIndex::UUID2:
        {
            return size + sizeof(BSONSizeT) + 1 + sizeof(UUID); // Size of data + BSON binary subtype + 16 bytes of value
        }
        case TypeIndex::LowCardinality:
        {
            const auto & lc_column = assert_cast<const ColumnLowCardinality &>(column);
            auto dict_type = assert_cast<const DataTypeLowCardinality *>(data_type.get())->getDictionaryType();
            auto dict_column = lc_column.getDictionary().getNestedColumn();
            size_t index = lc_column.getIndexAt(row_num);
            return countBSONFieldSize(*dict_column, dict_type, index, name);
        }
        case TypeIndex::Nullable:
        {
            auto nested_type = removeNullable(data_type);
            const ColumnNullable & column_nullable = assert_cast<const ColumnNullable &>(column);
            if (column_nullable.isNullAt(row_num))
                return size; /// Null has no value, just type
            return countBSONFieldSize(column_nullable.getNestedColumn(), nested_type, row_num, name);
        }
        case TypeIndex::Array:
        {
            checkStackSize();
            size_t document_size = sizeof(BSONSizeT); // Size of a document

            const auto & nested_type = assert_cast<const DataTypeArray *>(data_type.get())->getNestedType();
            const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
            const IColumn & nested_column = column_array.getData();
            ColumnArray::OffsetsView offsets = column_array.getOffsets();
            size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
            size_t array_size = offsets[row_num] - offset;

            size_t document_index = nested_document_sizes.size();
            nested_document_sizes.push_back(0);
            for (size_t i = 0; i < array_size; ++i)
                document_size += countBSONFieldSize(nested_column, nested_type, offset + i, std::to_string(i)); // Add size of each value from array

            document_size += sizeof(BSON_DOCUMENT_END); // Add final \0
            nested_document_sizes[document_index] = document_size;
            return size + document_size;
        }
        case TypeIndex::Tuple:
        {
            checkStackSize();
            size_t document_size = sizeof(BSONSizeT); // Size of a document

            const auto * tuple_type = assert_cast<const DataTypeTuple *>(data_type.get());
            const auto & nested_types = tuple_type->getElements();
            const auto & nested_names = tuple_type->getElementNames();
            const auto & tuple_column = assert_cast<const ColumnTuple &>(column);
            const auto & nested_columns = tuple_column.getColumns();

            size_t document_index = nested_document_sizes.size();
            nested_document_sizes.push_back(0);
            for (size_t i = 0; i < nested_columns.size(); ++i)
            {
                String key_name = toValidUTF8String(nested_names[i]);
                document_size += countBSONFieldSize(*nested_columns[i], nested_types[i], row_num, key_name); // Add size of each value from tuple
            }

            document_size += sizeof(BSON_DOCUMENT_END); // Add final \0
            nested_document_sizes[document_index] = document_size;
            return size + document_size;
        }
        case TypeIndex::Map:
        {
            checkStackSize();
            size_t document_size = sizeof(BSONSizeT); // Size of a document

            const auto & map_type = assert_cast<const DataTypeMap &>(*data_type);
            const auto & key_type = map_type.getKeyType();
            const auto & value_type = map_type.getValueType();

            const auto & map_column = assert_cast<const ColumnMap &>(column);
            const auto & nested_column = map_column.getNestedColumn();
            const auto & key_value_columns = map_column.getNestedData().getColumns();
            const auto & key_column = key_value_columns[0];
            const auto & value_column = key_value_columns[1];
            const auto & offsets = nested_column.getOffsets();
            size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
            size_t map_size = offsets[row_num] - offset;

            size_t document_index = nested_document_sizes.size();
            nested_document_sizes.push_back(0);
            if (map_size && key_type->getTypeId() == TypeIndex::String)
            {
                const auto & key_strings = assert_cast<const ColumnString &>(*key_column);
                for (size_t i = 0; i < map_size; ++i)
                {
                    String key_name = toValidUTF8String(key_strings.getDataAt(offset + i));
                    document_size += countBSONFieldSize(*value_column, value_type, offset + i, key_name);
                }
            }
            else if (map_size)
            {
                WriteBufferFromOwnString buf;
                const auto & key_serialization = getMapKeySerialization(key_type);
                bool is_fixed_string_key = isFixedString(removeLowCardinality(*key_type));
                for (size_t i = 0; i < map_size; ++i)
                {
                    serializeMapKeyText(*key_column, is_fixed_string_key, key_serialization, offset + i, buf, settings);
                    auto s = countBSONFieldSize(*value_column, value_type, offset + i, toValidUTF8String(buf.str()));
                    document_size += s;
                    buf.restart();
                }
            }

            document_size += sizeof(BSON_DOCUMENT_END); // Add final \0
            nested_document_sizes[document_index] = document_size;
            return size + document_size;
        }
        default:
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type {} is not supported in BSON output format", data_type->getName());
    }
}

void BSONEachRowRowOutputFormat::serializeField(const IColumn & column, const DataTypePtr & data_type, size_t row_num, const String & name)
{
    switch (data_type->getTypeId())
    {
        case TypeIndex::Float32:
        {
            writeBSONNumber<ColumnFloat32, double>(BSONType::DOUBLE, column, row_num, name, out);
            break;
        }
        case TypeIndex::Float64:
        {
            writeBSONNumber<ColumnFloat64, double>(BSONType::DOUBLE, column, row_num, name, out);
            break;
        }
        case TypeIndex::Enum8: [[fallthrough]];
        case TypeIndex::Int8:
        {
            writeBSONNumber<ColumnInt8, Int32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::UInt8:
        {
            if (isBool(data_type))
                writeBSONNumber<ColumnUInt8, bool>(BSONType::BOOL, column, row_num, name, out);
            else
                writeBSONNumber<ColumnUInt8, Int32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::Enum16: [[fallthrough]];
        case TypeIndex::Int16:
        {
            writeBSONNumber<ColumnInt16, Int32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::Date: [[fallthrough]];
        case TypeIndex::UInt16:
        {
            writeBSONNumber<ColumnUInt16, Int32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::Date32: [[fallthrough]];
        case TypeIndex::Int32:
        {
            writeBSONNumber<ColumnInt32, Int32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::DateTime: [[fallthrough]];
        case TypeIndex::UInt32:
        {
            writeBSONNumber<ColumnUInt32, Int64>(BSONType::INT64, column, row_num, name, out);
            break;
        }
        case TypeIndex::Int64:
        {
            writeBSONNumber<ColumnInt64, Int64>(BSONType::INT64, column, row_num, name, out);
            break;
        }
        case TypeIndex::UInt64:
        {
            writeBSONNumber<ColumnUInt64, UInt64>(BSONType::INT64, column, row_num, name, out);
            break;
        }
        case TypeIndex::Int128:
        {
            writeBSONBigInteger<ColumnInt128>(column, row_num, name, out);
            break;
        }
        case TypeIndex::UInt128:
        {
            writeBSONBigInteger<ColumnUInt128>(column, row_num, name, out);
            break;
        }
        case TypeIndex::Int256:
        {
            writeBSONBigInteger<ColumnInt256>(column, row_num, name, out);
            break;
        }
        case TypeIndex::UInt256:
        {
            writeBSONBigInteger<ColumnUInt256>(column, row_num, name, out);
            break;
        }
        case TypeIndex::Int512:
        {
            writeBSONBigInteger<ColumnInt512>(column, row_num, name, out);
            break;
        }
        case TypeIndex::UInt512:
        {
            writeBSONBigInteger<ColumnUInt512>(column, row_num, name, out);
            break;
        }
        case TypeIndex::Decimal32:
        {
            writeBSONNumber<ColumnDecimal<Decimal32>, Decimal32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::DateTime64:
        {
            const auto & datetime_column = assert_cast<const ColumnDecimal<DateTime64> &>(column);
            auto milliseconds = convertDecimals<DataTypeDateTime64, DataTypeDateTime64>(
                datetime_column.getElement(row_num), datetime_column.getScale(), BSON_DATETIME_SCALE);
            writeBSONTypeAndKeyName(BSONType::DATETIME, name, out);
            writeBinaryLittleEndian(milliseconds.value, out);
            break;
        }
        case TypeIndex::Decimal64:
        {
            writeBSONNumber<ColumnDecimal<Decimal64>, Decimal64>(BSONType::INT64, column, row_num, name, out);
            break;
        }
        case TypeIndex::Decimal128:
        {
            writeBSONBigInteger<ColumnDecimal<Decimal128>>(column, row_num, name, out);
            break;
        }
        case TypeIndex::Decimal256:
        {
            writeBSONBigInteger<ColumnDecimal<Decimal256>>(column, row_num, name, out);
            break;
        }
        case TypeIndex::Decimal512:
        {
            writeBSONBigInteger<ColumnDecimal<Decimal512>>(column, row_num, name, out);
            break;
        }
        case TypeIndex::String:
        {
            writeBSONString<ColumnString>(column, row_num, name, out, settings.bson.output_string_as_string);
            break;
        }
        case TypeIndex::FixedString:
        {
            writeBSONString<ColumnFixedString>(column, row_num, name, out, settings.bson.output_string_as_string);
            break;
        }
        case TypeIndex::IPv4:
        {
            writeBSONNumber<ColumnIPv4, Int32>(BSONType::INT32, column, row_num, name, out);
            break;
        }
        case TypeIndex::IPv6:
        {
            writeBSONTypeAndKeyName(BSONType::BINARY, name, out);
            writeBSONSize(sizeof(IPv6), out);
            writeBSONType(BSONBinarySubtype::BINARY, out);
            writeBinary(assert_cast<const ColumnIPv6 &>(column).getElement(row_num), out);
            break;
        }
        case TypeIndex::UUID:
        case TypeIndex::UUID2:
        {
            writeBSONTypeAndKeyName(BSONType::BINARY, name, out);
            writeBSONSize(sizeof(UUID), out);
            writeBSONType(BSONBinarySubtype::UUID, out);
            UUID value = assert_cast<const ColumnUUID &>(column).getElement(row_num);
            /// UUID2's binary interchange representation is the canonical big-endian bytes, as in RowBinary
            /// and Native - that is the stored value written big-endian. UUID keeps its historical raw
            /// storage layout.
            if (data_type->getTypeId() == TypeIndex::UUID2)
                writeBinaryBigEndian(value, out);
            else
                writeBinaryLittleEndian(value, out);
            break;
        }
        case TypeIndex::LowCardinality:
        {
            const auto & lc_column = assert_cast<const ColumnLowCardinality &>(column);
            auto dict_type = assert_cast<const DataTypeLowCardinality *>(data_type.get())->getDictionaryType();
            auto dict_column = lc_column.getDictionary().getNestedColumn();
            size_t index = lc_column.getIndexAt(row_num);
            serializeField(*dict_column, dict_type, index, name);
            break;
        }
        case TypeIndex::Nullable:
        {
            auto nested_type = removeNullable(data_type);
            const ColumnNullable & column_nullable = assert_cast<const ColumnNullable &>(column);
            if (!column_nullable.isNullAt(row_num))
                serializeField(column_nullable.getNestedColumn(), nested_type, row_num, name);
            else
                writeBSONTypeAndKeyName(BSONType::NULL_VALUE, name, out);
            break;
        }
        case TypeIndex::Array:
        {
            const auto & nested_type = assert_cast<const DataTypeArray *>(data_type.get())->getNestedType();
            const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
            const IColumn & nested_column = column_array.getData();
            ColumnArray::OffsetsView offsets = column_array.getOffsets();
            size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
            size_t array_size = offsets[row_num] - offset;

            writeBSONTypeAndKeyName(BSONType::ARRAY, name, out);
            writeBSONSize(nested_document_sizes[next_nested_document], out);
            ++next_nested_document;

            for (size_t i = 0; i < array_size; ++i)
                serializeField(nested_column, nested_type, offset + i, std::to_string(i));

            writeChar(BSON_DOCUMENT_END, out);
            break;
        }
        case TypeIndex::Tuple:
        {
            const auto * tuple_type = assert_cast<const DataTypeTuple *>(data_type.get());
            const auto & nested_types = tuple_type->getElements();
            const auto & nested_names = tuple_type->getElementNames();
            const auto & tuple_column = assert_cast<const ColumnTuple &>(column);
            const auto & nested_columns = tuple_column.getColumns();

            BSONType bson_type =  tuple_type->hasExplicitNames() ? BSONType::DOCUMENT : BSONType::ARRAY;
            writeBSONTypeAndKeyName(bson_type, name, out);
            writeBSONSize(nested_document_sizes[next_nested_document], out);
            ++next_nested_document;

            for (size_t i = 0; i < nested_columns.size(); ++i)
                serializeField(*nested_columns[i], nested_types[i], row_num, toValidUTF8String(nested_names[i]));

            writeChar(BSON_DOCUMENT_END, out);
            break;
        }
        case TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*data_type);
            const auto & key_type = map_type.getKeyType();
            const auto & value_type = map_type.getValueType();

            const auto & map_column = assert_cast<const ColumnMap &>(column);
            const auto & nested_column = map_column.getNestedColumn();
            const auto & key_value_columns = map_column.getNestedData().getColumns();
            const auto & key_column = key_value_columns[0];
            const auto & value_column = key_value_columns[1];
            const auto & offsets = nested_column.getOffsets();
            size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
            size_t map_size = offsets[row_num] - offset;

            writeBSONTypeAndKeyName(BSONType::DOCUMENT, name, out);
            writeBSONSize(nested_document_sizes[next_nested_document], out);
            ++next_nested_document;

            if (map_size && key_type->getTypeId() == TypeIndex::String)
            {
                const auto & key_strings = assert_cast<const ColumnString &>(*key_column);
                for (size_t i = 0; i < map_size; ++i)
                    serializeField(*value_column, value_type, offset + i, toValidUTF8String(key_strings.getDataAt(offset + i)));
            }
            else if (map_size)
            {
                WriteBufferFromOwnString buf;
                const auto & key_serialization = getMapKeySerialization(key_type);
                bool is_fixed_string_key = isFixedString(removeLowCardinality(*key_type));
                for (size_t i = 0; i < map_size; ++i)
                {
                    serializeMapKeyText(*key_column, is_fixed_string_key, key_serialization, offset + i, buf, settings);
                    serializeField(*value_column, value_type, offset + i, toValidUTF8String(buf.str()));
                    buf.restart();
                }
            }

            writeChar(BSON_DOCUMENT_END, out);
            break;
        }
        default:
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type {} is not supported in BSON output format", data_type->getName());
    }
}

void BSONEachRowRowOutputFormat::write(const Columns & columns, size_t row_num)
{
    /// We should calculate and write document size before its content
    size_t document_size = sizeof(BSONSizeT);
    /// Remember calculated sizes for nested documents, so we won't need to recalculate them while serializing.
    nested_document_sizes.clear();
    next_nested_document = 0;
    for (size_t i = 0; i != columns.size(); ++i)
        document_size += countBSONFieldSize(*columns[i], fields[i].type, row_num, fields[i].name);
    document_size += sizeof(BSON_DOCUMENT_END);

    size_t document_start = out.count();
    writeBSONSize(document_size, out);

    for (size_t i = 0; i != columns.size(); ++i)
        serializeField(*columns[i], fields[i].type, row_num, fields[i].name);

    chassert(next_nested_document == nested_document_sizes.size());
    writeChar(BSON_DOCUMENT_END, out);

    size_t actual_document_size = out.count() - document_start;
    if (actual_document_size != document_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The actual size of the BSON document does not match the estimated size: {} != {}",
            actual_document_size,
            document_size);
}

void registerOutputFormatBSONEachRow(FormatFactory & factory);
void registerOutputFormatBSONEachRow(FormatFactory & factory)
{
    factory.registerOutputFormat(
        "BSONEachRow",
        [](WriteBuffer & buf, const Block & sample, const FormatSettings & _format_settings, FormatFilterInfoPtr /*format_filter_info*/)
        { return std::make_shared<BSONEachRowRowOutputFormat>(buf, std::make_shared<const Block>(sample), _format_settings); });
    factory.markOutputFormatSupportsParallelFormatting("BSONEachRow");
    factory.markOutputFormatNotTTYFriendly("BSONEachRow");
    factory.setContentType("BSONEachRow", "application/octet-stream");
}

}
