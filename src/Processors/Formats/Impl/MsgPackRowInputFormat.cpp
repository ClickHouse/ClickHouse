#include <Processors/Formats/Impl/MsgPackRowInputFormat.h>

#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Core/Defines.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>

#include <Formats/EscapingRuleUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/MsgPackExtensionTypes.h>
#include <Formats/checkEnumValue.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_DATA;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_UUID;
    extern const int LOGICAL_ERROR;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int TOO_DEEP_RECURSION;
}

namespace
{

/// Makes the next value contiguous in memory, calls `callback(begin, end)` with it and moves past it.
/// Returns false at the end of the data. A value that the data ends in gives an exception.
/// `check_header` is called with the header of the value as soon as it is in memory, before the rest is read, so that
/// a value of the wrong type is refused before it is buffered.
/// The checkpoint is set only when a value crosses the end of the buffer.
template <typename CheckHeader, typename Callback>
bool readValue(PeekableReadBuffer & buf, MsgPack::ValueScanner & scanner, bool schema_inference, CheckHeader && check_header, Callback && callback)
{
    if (buf.eof())
        return false;

    MsgPack::ValueHeader header;
    bool header_checked = false;
    if (MsgPack::parseHeader(buf.position(), buf.buffer().end(), header))
    {
        check_header(header);
        header_checked = true;

        /// A value without nested values that is complete in the buffer.
        if (header.kind != MsgPack::ValueKind::Array && header.kind != MsgPack::ValueKind::Map
            && (!MsgPack::hasPayload(header.kind) || header.length <= buf.available() - header.size))
        {
            const size_t size = header.size + (MsgPack::hasPayload(header.kind) ? header.length : 0);
            callback(buf.position(), buf.position() + size);
            buf.position() += size;
            return true;
        }
    }

    scanner.reset();
    size_t size = 0;
    std::optional<PeekableReadBufferCheckpoint> checkpoint;
    while (!scanner.scan(buf.position(), buf.available(), size))
    {
        if (!checkpoint)
            checkpoint.emplace(buf);
        buf.position() = buf.buffer().end();
        if (buf.eof())
        {
            if (schema_inference)
                throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected end of file while parsing msgpack object");
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of file while parsing msgpack object.");
        }
        buf.position() = buf.buffer().end();
        buf.makeContinuousMemoryFromCheckpointToPos();
        buf.rollbackToCheckpoint();

        /// The header was split between two buffers.
        if (!header_checked && MsgPack::parseHeader(buf.position(), buf.buffer().end(), header))
        {
            check_header(header);
            header_checked = true;
        }
    }

    callback(buf.position(), buf.position() + size);
    buf.position() += size;
    return true;
}

void noCheck(const MsgPack::ValueHeader &) {}

/// Throws if an array or a map cannot be inserted into a column of the type.
void checkContainerType(const MsgPack::ValueHeader & header, const DataTypePtr & type)
{
    if (header.kind == MsgPack::ValueKind::Array)
    {
        if (isArray(type))
            return;
        const auto & non_nullable_type = removeNullable(type);
        if (!isTuple(non_nullable_type))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack array into column with type {}", type->getName());
        const size_t tuple_size = assert_cast<const DataTypeTuple &>(*non_nullable_type).getElements().size();
        if (header.length != tuple_size)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack array with size {} into Tuple column with {} elements", header.length, tuple_size);
    }
    else if (header.kind == MsgPack::ValueKind::Map)
    {
        if (!isMap(type))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack map into column with type {}.", type->getName());
    }
}

/// Reads the header of a value that `MsgPack::ValueScanner` found complete, and moves `pos` past the header.
/// Returns the payload of a string, binary or extension.
std::string_view readCheckedHeader(const char *& pos, const char * end, MsgPack::ValueHeader & header)
{
    if (!MsgPack::parseHeader(pos, end, header))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incomplete MsgPack value after it was checked");
    pos += header.size;
    if (!MsgPack::hasPayload(header.kind))
        return {};
    if (header.length > static_cast<size_t>(end - pos))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incomplete MsgPack value after it was checked");
    std::string_view payload(pos, header.length);
    pos += header.length;
    return payload;
}

/// Moves `pos` past one value that is complete in memory.
void skipCheckedValue(const char *& pos, const char * end, MsgPack::ValueScanner & skipper)
{
    skipper.reset();
    size_t size = 0;
    if (!skipper.scan(pos, end - pos, size))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incomplete MsgPack value after it was checked");
    pos += size;
}

}

MsgPackRowInputFormat::MsgPackRowInputFormat(SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & settings)
    : MsgPackRowInputFormat(std::move(header_), std::make_unique<PeekableReadBuffer>(in_), std::move(params_), settings) {}

MsgPackRowInputFormat::MsgPackRowInputFormat(SharedHeader header_, std::unique_ptr<PeekableReadBuffer> buf_, Params params_, const FormatSettings & settings)
    : IRowInputFormat(header_, *buf_, std::move(params_))
    , buf(std::move(buf_))
    , data_types(header_->getDataTypes())
    , null_as_default(settings.null_as_default)
    , check_conversion_from_numbers_to_enum(settings.check_conversion_from_numbers_to_enum)
{
}

void MsgPackRowInputFormat::setReadBuffer(ReadBuffer & in_)
{
    buf = std::make_unique<PeekableReadBuffer>(in_);
    IRowInputFormat::setReadBuffer(*buf);
}

void MsgPackRowInputFormat::resetReadBuffer()
{
    buf.reset();
    IRowInputFormat::resetReadBuffer();
}

template <typename InsertFunc>
static bool checkAndInsertNullable(IColumn & column, const DataTypePtr & type, InsertFunc insert_func)
{
    if (type->isNullable())
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(column);
        auto & nested_column = nullable_column.getNestedColumn();
        const auto & nested_type = assert_cast<const DataTypeNullable *>(type.get())->getNestedType();
        insert_func(nested_column, nested_type);
        nullable_column.getNullMapColumn().insertValue(0);
        return true;
    }

    return false;
}

template <typename InsertFunc>
static bool checkAndInsertLowCardinality(IColumn & column, const DataTypePtr & type, InsertFunc insert_func)
{
    if (type->lowCardinality())
    {
        auto & lc_column = assert_cast<ColumnLowCardinality &>(column);
        auto tmp_column = lc_column.getDictionary().getNestedColumn()->cloneEmpty();
        auto dict_type = assert_cast<const DataTypeLowCardinality *>(type.get())->getDictionaryType();
        insert_func(*tmp_column, dict_type);
        lc_column.insertFromFullColumn(*tmp_column, 0);
        return true;
    }
    return false;
}

template <typename T>
static void insertInteger(IColumn & column, const DataTypePtr & type, T value, bool check_conversion_from_numbers_to_enum)
{
    auto insert_func = [&](IColumn & column_, const DataTypePtr & type_)
    {
        insertInteger(column_, type_, value, check_conversion_from_numbers_to_enum);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    switch (type->getTypeId())
    {
        case TypeIndex::UInt8:
        {
            assert_cast<ColumnUInt8 &>(column).insertValue(static_cast<UInt8>(value));
            break;
        }
        case TypeIndex::Date: [[fallthrough]];
        case TypeIndex::UInt16:
        {
            assert_cast<ColumnUInt16 &>(column).insertValue(static_cast<UInt16>(value));
            break;
        }
        case TypeIndex::DateTime: [[fallthrough]];
        case TypeIndex::UInt32:
        {
            assert_cast<ColumnUInt32 &>(column).insertValue(static_cast<UInt32>(value));
            break;
        }
        case TypeIndex::UInt64:
        {
            assert_cast<ColumnUInt64 &>(column).insertValue(value);
            break;
        }
        case TypeIndex::Enum8:
        {
            if (check_conversion_from_numbers_to_enum)
                checkEnumValue<DataTypeEnum8>(*type, value);
            assert_cast<ColumnInt8 &>(column).insertValue(static_cast<Int8>(value));
            break;
        }
        case TypeIndex::Int8:
        {
            assert_cast<ColumnInt8 &>(column).insertValue(static_cast<Int8>(value));
            break;
        }
        case TypeIndex::Enum16:
        {
            if (check_conversion_from_numbers_to_enum)
                checkEnumValue<DataTypeEnum16>(*type, value);
            assert_cast<ColumnInt16 &>(column).insertValue(static_cast<Int16>(value));
            break;
        }
        case TypeIndex::Int16:
        {
            assert_cast<ColumnInt16 &>(column).insertValue(static_cast<Int16>(value));
            break;
        }
        case TypeIndex::Date32: [[fallthrough]];
        case TypeIndex::Int32:
        {
            assert_cast<ColumnInt32 &>(column).insertValue(static_cast<Int32>(value));
            break;
        }
        case TypeIndex::Int64:
        {
            assert_cast<ColumnInt64 &>(column).insertValue(value);
            break;
        }
        case TypeIndex::DateTime64:
        {
            assert_cast<DataTypeDateTime64::ColumnType &>(column).insertValue(value);
            break;
        }
        case TypeIndex::IPv4:
        {
            assert_cast<ColumnIPv4 &>(column).insertValue(IPv4(static_cast<UInt32>(value)));
            break;
        }
        case TypeIndex::Decimal32:
        {
            assert_cast<ColumnDecimal<Decimal32> &>(column).insertValue(static_cast<Int32>(value));
            break;
        }
        case TypeIndex::Decimal64:
        {
            assert_cast<ColumnDecimal<Decimal64> &>(column).insertValue(value);
            break;
        }
        default:
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack integer into column with type {}.", type->getName());
    }
}

template <typename ColumnType>
static void insertFromBinaryRepresentation(IColumn & column, const DataTypePtr & type, const char * value, size_t size)
{
    if (size != sizeof(typename ColumnType::ValueType))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of {} value: {}", type->getName(), size);

    assert_cast<ColumnType &>(column).insertData(value, size);
}

static void insertString(IColumn & column, const DataTypePtr & type, const char * value, size_t size, bool bin)
{
    auto insert_func = [&](IColumn & column_, const DataTypePtr & type_)
    {
        insertString(column_, type_, value, size, bin);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (isUUID(type))
    {
        if (bin)
        {
            insertFromBinaryRepresentation<ColumnUUID>(column, type, value, size);
            return;
        }

        ReadBufferFromMemory buf(value, size);
        UUID uuid;
        readUUIDText(uuid, buf);
        if (!buf.eof())
            throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Cannot parse UUID from a MessagePack string of {} bytes", size);

        assert_cast<ColumnUUID &>(column).insertValue(uuid);
        return;
    }

    if (bin)
    {
        switch (type->getTypeId())
        {
            case TypeIndex::IPv6:
                insertFromBinaryRepresentation<ColumnIPv6>(column, type, value, size);
                return;
            case TypeIndex::Int128:
                insertFromBinaryRepresentation<ColumnInt128>(column, type, value, size);
                return;
            case TypeIndex::UInt128:
                insertFromBinaryRepresentation<ColumnUInt128>(column, type, value, size);
                return;
            case TypeIndex::Int256:
                insertFromBinaryRepresentation<ColumnInt256>(column, type, value, size);
                return;
            case TypeIndex::Int512:
                insertFromBinaryRepresentation<ColumnInt512>(column, type, value, size);
                return;
            case TypeIndex::UInt256:
                insertFromBinaryRepresentation<ColumnUInt256>(column, type, value, size);
                return;
            case TypeIndex::UInt512:
                insertFromBinaryRepresentation<ColumnUInt512>(column, type, value, size);
                return;
            case TypeIndex::Decimal128:
                insertFromBinaryRepresentation<ColumnDecimal<Decimal128>>(column, type, value, size);
                return;
            case TypeIndex::Decimal256:
                insertFromBinaryRepresentation<ColumnDecimal<Decimal256>>(column, type, value, size);
                return;
            case TypeIndex::Decimal512:
                insertFromBinaryRepresentation<ColumnDecimal<Decimal512>>(column, type, value, size);
                return;
            default:
                break;
        }
    }

    if (!isStringOrFixedString(type))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack string into column with type {}.", type->getName());

    column.insertData(value, size);
}

static void insertFloat32(IColumn & column, const DataTypePtr & type, Float32 value) // NOLINT
{
    auto insert_func = [&](IColumn & column_, const DataTypePtr & type_)
    {
        insertFloat32(column_, type_, value);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!WhichDataType(type).isFloat32())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack float32 into column with type {}.", type->getName());

    assert_cast<ColumnFloat32 &>(column).insertValue(value);
}

static void insertFloat64(IColumn & column, const DataTypePtr & type, Float64 value) // NOLINT
{
    auto insert_func = [&](IColumn & column_, const DataTypePtr & type_)
    {
        insertFloat64(column_, type_, value);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!WhichDataType(type).isFloat64())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack float64 into column with type {}.", type->getName());

    assert_cast<ColumnFloat64 &>(column).insertValue(value);
}

static void insertNull(IColumn & column, const DataTypePtr & type, UInt8 * read, bool null_as_default)
{
    auto insert_func = [&](IColumn & column_, const DataTypePtr & type_)
    {
        insertNull(column_, type_, read, null_as_default);
    };

    /// LowCardinality(Nullable(...))
    if (checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!type->isNullable())
    {
        if (!null_as_default)
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack null into non-nullable column with type {}.", type->getName());
        if (type->isDefaultInsertTrivial())
            column.insertDefault();
        else
            type->insertDefaultInto(column);
        /// In case of default on null column can have defined DEFAULT expression that should be used.
        if (read)
            *read = false;
        return;
    }

    assert_cast<ColumnNullable &>(column).insertDefault();
}

static void insertUUID(IColumn & column, const DataTypePtr & type, const char * value, size_t size)
{
    auto insert_func = [&](IColumn & column_, const DataTypePtr & type_)
    {
        insertUUID(column_, type_, value, size);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!isUUID(type))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack UUID into column with type {}.", type->getName());
    if (size != sizeof(UUID))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of the MessagePack UUID extension: {}", size);
    ReadBufferFromMemory buf(value, size);
    UUID uuid;
    readBinaryBigEndian(UUIDHelpers::getHighBytes(uuid), buf);
    readBinaryBigEndian(UUIDHelpers::getLowBytes(uuid), buf);
    assert_cast<ColumnUUID &>(column).insertValue(uuid);
}

void MsgPackRowInputFormat::insertValue(const char *& pos, const char * end, IColumn & column, const DataTypePtr & type, UInt8 * read)
{
    MsgPack::ValueHeader header;
    const std::string_view payload = readCheckedHeader(pos, end, header);

    switch (header.kind)
    {
        case MsgPack::ValueKind::Nil:
            insertNull(column, type, read, null_as_default);
            return;
        case MsgPack::ValueKind::Boolean:
            insertInteger(column, type, UInt64(header.boolean_value), check_conversion_from_numbers_to_enum);
            return;
        case MsgPack::ValueKind::UnsignedInteger:
            insertInteger(column, type, header.unsigned_value, check_conversion_from_numbers_to_enum);
            return;
        case MsgPack::ValueKind::SignedInteger:
            insertInteger(column, type, header.signed_value, check_conversion_from_numbers_to_enum);
            return;
        case MsgPack::ValueKind::Float32:
            insertFloat32(column, type, header.float32_value);
            return;
        case MsgPack::ValueKind::Float64:
            insertFloat64(column, type, header.float64_value);
            return;
        case MsgPack::ValueKind::String:
            insertString(column, type, payload.data(), payload.size(), false);
            return;
        case MsgPack::ValueKind::Binary:
            insertString(column, type, payload.data(), payload.size(), true);
            return;
        case MsgPack::ValueKind::Extension:
            if (header.extension_type != Int8(MsgPackExtensionTypes::UUIDType))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported MsgPack extension type: {:x}", header.extension_type);
            insertUUID(column, type, payload.data(), payload.size());
            return;
        case MsgPack::ValueKind::Array:
        {
            /// A value is at most as deep as its type, so the recursion is bounded by the nesting of the type.
            checkStackSize();
            checkContainerType(header, type);
            const size_t size = header.length;
            if (isArray(type))
            {
                const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
                ColumnArray & column_array = assert_cast<ColumnArray &>(column);
                ColumnArray::Offsets & offsets = column_array.getOffsets();
                IColumn & nested_column = column_array.getData();
                offsets.push_back(offsets.back() + size);
                for (size_t i = 0; i < size; ++i)
                    insertValue(pos, end, nested_column, nested_type, nullptr);
                return;
            }

            /// `checkContainerType` checked that it is a `Tuple` or a `Nullable(Tuple)` of the size of the array.
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*removeNullable(type));
            const auto & nested_types = tuple_type.getElements();

            /// An array is not null, so a `Nullable(Tuple)` gets a non-null row.
            IColumn * column_ptr = &column;
            if (type->isNullable())
            {
                auto & nullable_column = assert_cast<ColumnNullable &>(column);
                nullable_column.getNullMapColumn().insertValue(0);
                column_ptr = &nullable_column.getNestedColumn();
            }

            ColumnTuple & column_tuple = assert_cast<ColumnTuple &>(*column_ptr);
            /// There are no nested columns to grow, so we must explicitly increment the column size.
            /// Otherwise, `column.size()` will return 0 for empty tuples columns.
            if (nested_types.empty())
                column_tuple.addSize(1);
            for (size_t i = 0; i < nested_types.size(); ++i)
                insertValue(pos, end, column_tuple.getColumn(i), nested_types[i], nullptr);
            return;
        }
        case MsgPack::ValueKind::Map:
        {
            checkStackSize();
            checkContainerType(header, type);
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            ColumnMap & column_map = assert_cast<ColumnMap &>(column);
            ColumnArray::Offsets & offsets = column_map.getNestedColumn().getOffsets();
            /// Use `getColumn` to obtain a direct `IColumn &` rather than `getColumns()[i]`, which returns a `ColumnPtr`
            /// by value and bumps `use_count` to 2; `WrappedPtr::operator*` would then trip the `use_count() == 1`
            /// check of `assumeMutableRef`.
            IColumn & key_column = column_map.getNestedData().getColumn(0);
            IColumn & value_column = column_map.getNestedData().getColumn(1);
            const size_t size = header.length;
            offsets.push_back(offsets.back() + size);
            for (size_t i = 0; i < size; ++i)
            {
                insertValue(pos, end, key_column, map_type.getKeyType(), nullptr);
                insertValue(pos, end, value_column, map_type.getValueType(), nullptr);
            }
            return;
        }
    }
}

size_t MsgPackRowInputFormat::countRows(size_t max_block_size)
{
    size_t num_rows = 0;
    size_t columns = getPort().getHeader().columns();

    while (!buf->eof() && num_rows < max_block_size)
    {
        for (size_t i = 0; i < columns; ++i)
        {
            /// A row that ends between columns is incomplete.
            if (!readValue(*buf, scanner, /*schema_inference=*/ false, noCheck, [](const char *, const char *) {}))
            {
                if (i != 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough values to complete the row.");
                return num_rows;
            }
        }
        ++num_rows;
    }

    return num_rows;
}

bool MsgPackRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & ext)
{
    ext.read_columns.resize(columns.size(), true);
    for (size_t column_index = 0; column_index != columns.size(); ++column_index)
    {
        auto insert = [&](const char * begin, const char * end)
        {
            insertValue(begin, end, *columns[column_index], data_types[column_index], &ext.read_columns[column_index]);
        };

        auto check_header = [&](const MsgPack::ValueHeader & header)
        {
            checkContainerType(header, data_types[column_index]);
        };

        if (!readValue(*buf, scanner, /*schema_inference=*/ false, check_header, insert))
        {
            if (column_index != 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough values to complete the row.");
            return false;
        }
    }
    return true;
}

MsgPackSchemaReader::MsgPackSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : IRowSchemaReader(buf, format_settings_)
    , buf(in_)
    , number_of_columns(format_settings_.msgpack.number_of_columns)
    /// Arrays and maps nested deeper than `max_parser_depth` are refused anywhere in the value, also where the type
    /// is decided before (after a nil in an array, in the pairs of a map after the first).
    , scanner(format_settings_.max_parser_depth)
{
    if (!number_of_columns)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "You must specify setting input_format_msgpack_number_of_columns "
                        "to extract table schema from MsgPack data");

    /// Guard against absurdly large values that would cause std::length_error
    /// or trigger sanitizer OOM aborts in vector::reserve() below.
    /// Uses the same limit as Native format readers (see Core/Defines.h).
    if (number_of_columns > DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "input_format_msgpack_number_of_columns = {} is too large "
                        "(maximum: {})",
                        number_of_columns, DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS);
}

DataTypePtr MsgPackSchemaReader::getDataType(const char *& pos, const char * end, size_t depth)
{
    /// An explicit limit for the recursion: every value (also a scalar) deeper than `max_parser_depth` is refused.
    /// checkStackSize is a last-resort backstop if max_parser_depth is raised.
    /// max_parser_depth == 0 means unlimited (matching the SQL parser), leaving only checkStackSize.
    if (format_settings.max_parser_depth != 0 && depth > format_settings.max_parser_depth)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
            "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
            format_settings.max_parser_depth);
    checkStackSize();

    MsgPack::ValueHeader header;
    readCheckedHeader(pos, end, header);

    switch (header.kind)
    {
        case MsgPack::ValueKind::UnsignedInteger: [[fallthrough]];
        case MsgPack::ValueKind::SignedInteger:
            return make_intrusive<DataTypeInt64>();
        case MsgPack::ValueKind::Float32:
            return make_intrusive<DataTypeFloat32>();
        case MsgPack::ValueKind::Float64:
            return make_intrusive<DataTypeFloat64>();
        case MsgPack::ValueKind::Boolean:
            return make_intrusive<DataTypeUInt8>();
        case MsgPack::ValueKind::Binary: [[fallthrough]];
        case MsgPack::ValueKind::String:
            return make_intrusive<DataTypeString>();
        case MsgPack::ValueKind::Nil:
            return nullptr;
        case MsgPack::ValueKind::Extension:
            if (header.extension_type == Int8(MsgPackExtensionTypes::UUIDType))
            {
                /// The same check as when the value is read.
                if (header.length != sizeof(UUID))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of the MessagePack UUID extension: {}", header.length);
                return make_intrusive<DataTypeUUID>();
            }
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Msgpack extension type {:x} is not supported", header.extension_type);
        case MsgPack::ValueKind::Array:
        {
            if (!header.length)
                return nullptr;

            /// The scanner found the whole array in memory, so its size is bounded by the data.
            DataTypes nested_types;
            nested_types.reserve(header.length);
            bool nested_types_are_equal = true;
            bool has_unknown_type = false;
            for (size_t i = 0; i != header.length; ++i)
            {
                /// After an element of unknown type the array has no type: the rest is only skipped.
                if (has_unknown_type)
                {
                    skipCheckedValue(pos, end, skipper);
                    continue;
                }

                auto nested_type = getDataType(pos, end, depth + 1);
                if (!nested_type)
                {
                    has_unknown_type = true;
                    continue;
                }

                /// Compare only against the first element. Comparing the first element to itself is
                /// pointless and would recurse through the whole (possibly deeply nested) type via
                /// DataTypeArray::equals, which is itself unguarded recursion.
                if (!nested_types.empty())
                    nested_types_are_equal &= nested_type->equals(*nested_types[0]);
                nested_types.push_back(nested_type);
            }

            if (has_unknown_type)
                return nullptr;

            if (nested_types_are_equal)
                return make_intrusive<DataTypeArray>(nested_types[0]);

            return make_intrusive<DataTypeTuple>(std::move(nested_types));
        }
        case MsgPack::ValueKind::Map:
        {
            if (!header.length)
                return nullptr;

            /// The type comes from the first pair.
            auto key_type = getDataType(pos, end, depth + 1);
            auto value_type = getDataType(pos, end, depth + 1);
            for (size_t i = 1; i != header.length; ++i)
            {
                skipCheckedValue(pos, end, skipper);
                skipCheckedValue(pos, end, skipper);
            }

            if (key_type && value_type)
                return make_intrusive<DataTypeMap>(removeNullable(key_type), value_type);
            return nullptr;
        }
    }
}

std::optional<DataTypes> MsgPackSchemaReader::readRowAndGetDataTypes()
{
    if (buf.eof())
        return {};

    DataTypes data_types;
    data_types.reserve(number_of_columns);
    for (size_t i = 0; i != number_of_columns; ++i)
    {
        DataTypePtr type;
        auto infer = [&](const char * begin, const char * end)
        {
            type = getDataType(begin, end, 1);
        };

        if (!readValue(buf, scanner, /*schema_inference=*/ true, noCheck, infer))
            throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected eof while parsing msgpack object");
        data_types.push_back(std::move(type));
    }

    return data_types;
}

void registerInputFormatMsgPack(FormatFactory & factory);
void registerInputFormatMsgPack(FormatFactory & factory)
{
    factory.registerInputFormat("MsgPack", [](
            ReadBuffer & buf,
            const Block & sample,
            const RowInputFormatParams & params,
            const FormatSettings & settings)
    {
        return std::make_shared<MsgPackRowInputFormat>(std::make_shared<const Block>(sample), buf, params, settings);
    }, /*supports_reset_parser=*/ true);
    factory.registerFileExtension("messagepack", "MsgPack");

    factory.setDocumentation("MsgPack", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

ClickHouse supports reading and writing [MessagePack](https://msgpack.org/) data files.

## Data types matching {#data-types-matching}

| MessagePack data type (`INSERT`)                                   | ClickHouse data type                                                                                    | MessagePack data type (`SELECT`) |
|--------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------|----------------------------------|
| `uint N`, `positive fixint`                                        | [`UIntN`](/reference/data-types/int-uint)                                                  | `uint N`                         |
| `int N`, `negative fixint`                                         | [`IntN`](/reference/data-types/int-uint)                                                   | `int N`                          |
| `bool`                                                             | [`UInt8`](/reference/data-types/int-uint)                                                  | `uint 8`                         |
| `fixstr`, `str 8`, `str 16`, `str 32`, `bin 8`, `bin 16`, `bin 32` | [`String`](/reference/data-types/string)                                                   | `bin 8`, `bin 16`, `bin 32`      |
| `fixstr`, `str 8`, `str 16`, `str 32`, `bin 8`, `bin 16`, `bin 32` | [`FixedString`](/reference/data-types/fixedstring)                                         | `bin 8`, `bin 16`, `bin 32`      |
| `float 32`                                                         | [`Float32`](/reference/data-types/float)                                                   | `float 32`                       |
| `float 64`                                                         | [`Float64`](/reference/data-types/float)                                                   | `float 64`                       |
| `uint 16`                                                          | [`Date`](/reference/data-types/date)                                                       | `uint 16`                        |
| `int 32`                                                           | [`Date32`](/reference/data-types/date32)                                                   | `int 32`                         |
| `uint 32`                                                          | [`DateTime`](/reference/data-types/datetime)                                               | `uint 32`                        |
| `uint 64`                                                          | [`DateTime64`](/reference/data-types/datetime)                                             | `uint 64`                        |
| `fixarray`, `array 16`, `array 32`                                 | [`Array`](/reference/data-types/array)/[`Tuple`](/reference/data-types/tuple) | `fixarray`, `array 16`, `array 32` |
| `fixmap`, `map 16`, `map 32`                                       | [`Map`](/reference/data-types/map)                                                         | `fixmap`, `map 16`, `map 32`     |
| `uint 32`                                                          | [`IPv4`](/reference/data-types/ipv4)                                                       | `uint 32`                        |
| `bin 8`                                                            | [`String`](/reference/data-types/string)                                                   | `bin 8`                          |
| `int 8`                                                            | [`Enum8`](/reference/data-types/enum)                                                      | `int 8`                          |
| `bin 8`                                                            | [`(U)Int128`/`(U)Int256`/`(U)Int512`](/reference/data-types/int-uint)                        | `bin 8`                          |
| `int 32`                                                           | [`Decimal32`](/reference/data-types/decimal)                                               | `int 32`                         |
| `int 64`                                                           | [`Decimal64`](/reference/data-types/decimal)                                               | `int 64`                         |
| `bin 8`                                                            | [`Decimal128`/`Decimal256`/`Decimal512`](/reference/data-types/decimal)                      | `bin 8 `                         |

## Example usage {#example-usage}

Writing to a file ".msgpk":

```sql
$ clickhouse-client --query="CREATE TABLE msgpack (array Array(UInt8)) ENGINE = Memory;"
$ clickhouse-client --query="INSERT INTO msgpack VALUES ([0, 1, 2, 3, 42, 253, 254, 255]), ([255, 254, 253, 42, 3, 2, 1, 0])";
$ clickhouse-client --query="SELECT * FROM msgpack FORMAT MsgPack" > tmp_msgpack.msgpk;
```

## Format settings {#format-settings}

| Setting                                                                                                                                    | Description                                                                                    | Default |
|--------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------|---------|
| [`input_format_msgpack_number_of_columns`](/reference/settings/formats/input-format#input_format_msgpack_number_of_columns)       | the number of columns in inserted MsgPack data. Used for automatic schema inference from data. | `0`     |
| [`output_format_msgpack_uuid_representation`](/reference/settings/formats/output-format#output_format_msgpack_uuid_representation) | the way how to output UUID in MsgPack format.                                                  | `EXT`   |
)DOCS_MD"});
}

void registerMsgPackSchemaReader(FormatFactory & factory);
void registerMsgPackSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader("MsgPack", [](ReadBuffer & buf, const FormatSettings & settings)
    {
        return std::make_shared<MsgPackSchemaReader>(buf, settings);
    });
    factory.registerAdditionalInfoForSchemaCacheGetter("MsgPack", [](const FormatSettings & settings)
    {
            String result = getAdditionalFormatInfoForAllRowBasedFormats(settings);
            return result + fmt::format(", number_of_columns={}", settings.msgpack.number_of_columns);
    });
    /// A row is as many values as there are columns.
    factory.registerNumRowsDependOnColumnNamesChecker("MsgPack", [](const FormatSettings &) { return true; });
}

}
