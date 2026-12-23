#include <Processors/Formats/Impl/MsgPackRowInputFormat.h>

#include <Common/assert_cast.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Core/Defines.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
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
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/// Makes the next value contiguous in memory, calls `callback(begin, end)` with it and moves past it.
/// Returns false at the end of the data. A value that the data ends in gives an exception.
/// The checkpoint is set only when a value crosses the end of the buffer. Used to count rows and in schema inference;
/// rows are read from the stream without buffering a whole value.
template <bool schema_inference, typename Callback>
bool readValueToMemory(PeekableReadBuffer & buf, MsgPack::ValueScanner & scanner, Callback && callback)
{
    if (buf.eof())
        return false;

    /// A value without nested values that is complete in the buffer. In schema inference, extensions go through the
    /// scanner, which checks them.
    MsgPack::ValueHeader header;
    if (MsgPack::parseHeader(buf.position(), buf.buffer().end(), header)
        && header.kind != MsgPack::ValueKind::Array && header.kind != MsgPack::ValueKind::Map
        && (!schema_inference || header.kind != MsgPack::ValueKind::Extension)
        && (!MsgPack::hasPayload(header.kind) || header.length <= buf.available() - header.size))
    {
        const size_t size = header.size + (MsgPack::hasPayload(header.kind) ? header.length : 0);
        callback(buf.position(), buf.position() + size);
        buf.position() += size;
        return true;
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
            if constexpr (schema_inference)
                throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected end of file while parsing msgpack object");
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of file while parsing msgpack object.");
        }
        buf.position() = buf.buffer().end();
        buf.makeContinuousMemoryFromCheckpointToPos();
        buf.rollbackToCheckpoint();
    }

    callback(buf.position(), buf.position() + size);
    buf.position() += size;
    return true;
}

[[noreturn]] void throwUnexpectedEndOfRow()
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of file while parsing msgpack object.");
}

/// Reads the header of the next value from the stream. The header can be split between buffers.
void readHeader(ReadBuffer & in, MsgPack::ValueHeader & header)
{
    if (MsgPack::parseHeader(in.position(), in.buffer().end(), header))
    {
        in.position() += header.size;
        return;
    }

    /// The longest header has 9 bytes.
    char bytes[9];
    size_t size = 0;
    while (!MsgPack::parseHeader(bytes, bytes + size, header))
    {
        if (size == sizeof(bytes))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MsgPack header longer than 9 bytes");
        if (in.eof())
            throwUnexpectedEndOfRow();
        bytes[size] = *in.position();
        ++size;
        ++in.position();
    }
}

/// Reads the payload of a string, binary or extension from the stream. If it is not in the buffer, it is copied into
/// `storage`, which grows only with the data that is actually read.
std::string_view readPayload(ReadBuffer & in, size_t length, StringWithMemoryTracking & storage)
{
    if (in.available() >= length)
    {
        std::string_view payload(in.position(), length);
        in.position() += length;
        return payload;
    }

    storage.clear();
    while (storage.size() < length)
    {
        if (in.eof())
            throwUnexpectedEndOfRow();
        const size_t part = std::min(in.available(), length - storage.size());
        storage.append(in.position(), part);
        in.position() += part;
    }
    return storage;
}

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

/// Throws if a string, binary or extension cannot be inserted into a column of the type, with the same errors as
/// on insertion. It is checked by the header, before the payload is read: a payload that is refused is neither buffered
/// nor read, also when the data ends inside it.
void checkPayloadType(const MsgPack::ValueHeader & header, const DataTypePtr & type)
{
    /// The type that the value is inserted as: without `Nullable` and `LowCardinality`. Raw pointers, so that no
    /// reference counter is touched for every value.
    const IDataType * nested_type = type.get();
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(nested_type))
        nested_type = nullable_type->getNestedType().get();
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(nested_type))
        nested_type = low_cardinality_type->getDictionaryType().get();
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(nested_type))
        nested_type = nullable_type->getNestedType().get();

    if (header.kind == MsgPack::ValueKind::Extension)
    {
        MsgPack::checkExtensionType(header.extension_type);
        if (!isUUID(*nested_type))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack UUID into column with type {}.", nested_type->getName());
        MsgPack::checkUUIDExtensionSize(header.length);
        return;
    }

    if (isString(*nested_type))
        return;

    /// The lengths that cannot fit are refused here, before the payload is read: with the same errors as on insertion.
    if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(nested_type))
    {
        if (header.length > fixed_string_type->getN())
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string for FixedString column");
        return;
    }

    if (isUUID(*nested_type))
    {
        if (header.kind == MsgPack::ValueKind::Binary && header.length != sizeof(UUID))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of {} value: {}", nested_type->getName(), header.length);
        /// The longest text of a UUID has 36 characters.
        if (header.kind == MsgPack::ValueKind::String && header.length > 36)
            throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Cannot parse UUID from a MessagePack string of {} bytes", header.length);
        return;
    }

    if (header.kind == MsgPack::ValueKind::Binary)
    {
        switch (nested_type->getTypeId())
        {
            case TypeIndex::IPv6: [[fallthrough]];
            case TypeIndex::Int128: [[fallthrough]];
            case TypeIndex::UInt128: [[fallthrough]];
            case TypeIndex::Int256: [[fallthrough]];
            case TypeIndex::Int512: [[fallthrough]];
            case TypeIndex::UInt256: [[fallthrough]];
            case TypeIndex::UInt512: [[fallthrough]];
            case TypeIndex::Decimal128: [[fallthrough]];
            case TypeIndex::Decimal256: [[fallthrough]];
            case TypeIndex::Decimal512:
                if (header.length != nested_type->getSizeOfValueInMemory())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of {} value: {}", nested_type->getName(), header.length);
                return;
            default:
                break;
        }
    }

    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack string into column with type {}.", nested_type->getName());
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
    MsgPack::checkUUIDExtensionSize(size);
    ReadBufferFromMemory buf(value, size);
    UUID uuid;
    readBinaryBigEndian(UUIDHelpers::getHighBytes(uuid), buf);
    readBinaryBigEndian(UUIDHelpers::getLowBytes(uuid), buf);
    assert_cast<ColumnUUID &>(column).insertValue(uuid);
}

void MsgPackRowInputFormat::readValue(IColumn & top_column, const DataTypePtr & top_type, UInt8 * read)
{
    /// The value is read from the stream and inserted as it is read, so that an error is found at the first value that
    /// does not fit, without buffering the rest. It needs no recursion: the open arrays, tuples and maps are in
    /// `open_containers`. They are only opened when the type of the column has them, so there are at most as many as
    /// the nesting of the type.
    open_containers.clear();
    IColumn * column = &top_column;
    const DataTypePtr * type = &top_type;
    UInt8 * read_flag = read;

    while (true)
    {
        MsgPack::ValueHeader header;
        readHeader(*buf, header);

        bool opened = false;
        switch (header.kind)
        {
            case MsgPack::ValueKind::Nil:
                insertNull(*column, *type, read_flag, null_as_default);
                break;
            case MsgPack::ValueKind::Boolean:
                insertInteger(*column, *type, UInt64(header.boolean_value), check_conversion_from_numbers_to_enum);
                break;
            case MsgPack::ValueKind::UnsignedInteger:
                insertInteger(*column, *type, header.unsigned_value, check_conversion_from_numbers_to_enum);
                break;
            case MsgPack::ValueKind::SignedInteger:
                insertInteger(*column, *type, header.signed_value, check_conversion_from_numbers_to_enum);
                break;
            case MsgPack::ValueKind::Float32:
                insertFloat32(*column, *type, header.float32_value);
                break;
            case MsgPack::ValueKind::Float64:
                insertFloat64(*column, *type, header.float64_value);
                break;
            case MsgPack::ValueKind::String:
            {
                checkPayloadType(header, *type);
                const std::string_view payload = readPayload(*buf, header.length, payload_storage);
                insertString(*column, *type, payload.data(), payload.size(), false);
                break;
            }
            case MsgPack::ValueKind::Binary:
            {
                checkPayloadType(header, *type);
                const std::string_view payload = readPayload(*buf, header.length, payload_storage);
                insertString(*column, *type, payload.data(), payload.size(), true);
                break;
            }
            case MsgPack::ValueKind::Extension:
            {
                checkPayloadType(header, *type);
                const std::string_view payload = readPayload(*buf, header.length, payload_storage);
                insertUUID(*column, *type, payload.data(), payload.size());
                break;
            }
            case MsgPack::ValueKind::Array:
            {
                checkContainerType(header, *type);
                if (isArray(*type))
                {
                    const auto & array_type = assert_cast<const DataTypeArray &>(**type);
                    ColumnArray & column_array = assert_cast<ColumnArray &>(*column);
                    ColumnArray::Offsets & offsets = column_array.getOffsets();
                    offsets.push_back(offsets.back() + header.length);
                    if (header.length)
                    {
                        open_containers.push_back({OpenContainer::Kind::Array, &array_type, &column_array.getData(), header.length, 0});
                        opened = true;
                    }
                    break;
                }

                /// `checkContainerType` checked that it is a `Tuple` or a `Nullable(Tuple)` of the size of the array.
                /// An array is not null, so a `Nullable(Tuple)` gets a non-null row.
                const IDataType * tuple_type = type->get();
                IColumn * tuple_column = column;
                if ((*type)->isNullable())
                {
                    auto & nullable_column = assert_cast<ColumnNullable &>(*column);
                    nullable_column.getNullMapColumn().insertValue(0);
                    tuple_column = &nullable_column.getNestedColumn();
                    tuple_type = assert_cast<const DataTypeNullable &>(**type).getNestedType().get();
                }

                /// There are no nested columns to grow, so we must explicitly increment the column size.
                /// Otherwise, `column.size()` will return 0 for empty tuples columns.
                if (header.length == 0)
                    assert_cast<ColumnTuple &>(*tuple_column).addSize(1);
                else
                {
                    open_containers.push_back({OpenContainer::Kind::Tuple, tuple_type, tuple_column, header.length, 0});
                    opened = true;
                }
                break;
            }
            case MsgPack::ValueKind::Map:
            {
                checkContainerType(header, *type);
                ColumnMap & column_map = assert_cast<ColumnMap &>(*column);
                ColumnArray::Offsets & offsets = column_map.getNestedColumn().getOffsets();
                offsets.push_back(offsets.back() + header.length);
                if (header.length)
                {
                    /// A key and a value for every pair, at most 2 * (2^32 - 1).
                    open_containers.push_back({OpenContainer::Kind::Map, type->get(), &column_map.getNestedData(), header.length * 2, 0});
                    opened = true;
                }
                break;
            }
        }

        /// A value is complete: it is an item of the innermost open container, which can be complete in turn.
        if (!opened)
        {
            while (true)
            {
                if (open_containers.empty())
                    return;
                OpenContainer & innermost = open_containers.back();
                ++innermost.index;
                if (innermost.index < innermost.size)
                    break;
                open_containers.pop_back();
            }
        }

        /// The column and the type of the next item.
        const OpenContainer & innermost = open_containers.back();
        read_flag = nullptr;
        switch (innermost.kind)
        {
            case OpenContainer::Kind::Array:
                column = innermost.column;
                type = &assert_cast<const DataTypeArray &>(*innermost.type).getNestedType();
                break;
            case OpenContainer::Kind::Tuple:
                /// Use `getColumn` to obtain a direct `IColumn &` rather than `getColumns()[i]`, which returns a
                /// `ColumnPtr` by value and bumps `use_count` to 2; `WrappedPtr::operator*` would then trip the
                /// `use_count() == 1` check of `assumeMutableRef`.
                column = &assert_cast<ColumnTuple &>(*innermost.column).getColumn(innermost.index);
                type = &assert_cast<const DataTypeTuple &>(*innermost.type).getElements()[innermost.index];
                break;
            case OpenContainer::Kind::Map:
            {
                const auto & map_type = assert_cast<const DataTypeMap &>(*innermost.type);
                const bool is_value = innermost.index % 2;
                column = &assert_cast<ColumnTuple &>(*innermost.column).getColumn(is_value);
                type = is_value ? &map_type.getValueType() : &map_type.getKeyType();
                break;
            }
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
            if (!readValueToMemory</*schema_inference=*/ false>(*buf, scanner, [](const char *, const char *) {}))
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
        if (buf->eof())
        {
            if (column_index != 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough values to complete the row.");
            return false;
        }
        readValue(*columns[column_index], data_types[column_index], &ext.read_columns[column_index]);
    }
    return true;
}

MsgPackSchemaReader::MsgPackSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : IRowSchemaReader(buf, format_settings_)
    , buf(in_)
    , number_of_columns(format_settings_.msgpack.number_of_columns)
    /// Arrays and maps nested deeper than `max_parser_depth` are refused anywhere in the value, also where the type
    /// is decided before (after a nil in an array, in the pairs of a map after the first). The extensions are checked
    /// everywhere in the value too, as reading checks them.
    , scanner(format_settings_.max_parser_depth, /*check_extensions_=*/ true)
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

    /// The same checks of the column names as after the first row, before the row is read.
    const Strings column_names = splitColumnNames(format_settings_.column_names_for_schema_inference);
    if (!column_names.empty() && column_names.size() != number_of_columns)
        throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The number of column names {} differs with the number of types {}",
                        column_names.size(), number_of_columns);
    UnorderedSetWithMemoryTracking<std::string_view> names_set;
    for (const auto & name : column_names)
    {
        if (!names_set.insert(name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Duplicate column name found while schema inference: \"{}\"", name);
    }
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

    /// Every value gets its own type object, not one shared by all values: the references to one object are then bounded
    /// by the copies of one array type into a `Tuple`, which `chargeTupleElements` limits. A shared object would collect
    /// a reference from every value of every row and wrap the 32-bit reference counter of `IDataType`.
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
            /// The scanner already checked it, as reading does.
            MsgPack::checkExtension(header);
            return make_intrusive<DataTypeUUID>();
        case MsgPack::ValueKind::Array:
        {
            if (!header.length)
                return nullptr;

            /// The type is folded element by element: while all elements have the type of the first one, only the
            /// first is kept, so the memory does not grow with the number of elements. Only when the types differ, the
            /// array becomes a `Tuple` with the type of every element.
            /// The `Tuple` elements charged to the row count only the types that are kept: what an element charged is
            /// given back when its type is dropped, and what the array charged when it has no type.
            const UInt64 charged_before_array = tuple_elements_in_row;
            DataTypePtr first_type;
            /// The `Tuple` elements inside the type of the first element, which every copy of that type also has.
            UInt64 first_type_charge = 0;
            DataTypes tuple_types;
            bool has_unknown_type = false;
            for (size_t i = 0; i != header.length; ++i)
            {
                /// After an element of unknown type the array has no type: the rest is only skipped.
                if (has_unknown_type)
                {
                    skipCheckedValue(pos, end, skipper);
                    continue;
                }

                const UInt64 charged_before_element = tuple_elements_in_row;
                auto nested_type = getDataType(pos, end, depth + 1);
                if (!nested_type)
                {
                    has_unknown_type = true;
                    continue;
                }

                if (!first_type)
                {
                    first_type = std::move(nested_type);
                    first_type_charge = tuple_elements_in_row - charged_before_element;
                    continue;
                }

                /// Compare only against the first element. Comparing the first element to itself is
                /// pointless and would recurse through the whole (possibly deeply nested) type via
                /// DataTypeArray::equals, which is itself unguarded recursion.
                if (tuple_types.empty())
                {
                    if (nested_type == first_type || nested_type->equals(*first_type))
                    {
                        tuple_elements_in_row = charged_before_element;
                        continue;
                    }
                    /// The array becomes a `Tuple` with a type for every element: its size is charged to the row before
                    /// any element type is copied. The elements before are all equal to the first one, and the `i - 1`
                    /// copies of its type are charged with the `Tuple` elements inside it, as every copy is a separate
                    /// part of the result: the generic code after inference (`makeNullableRecursively`) builds a new
                    /// type for each, which references the same nested objects. So the charge of a row is the number of
                    /// `Tuple` elements in its types written out in full. No overflow: `i < header.length <= 2^32 - 1` and
                    /// `first_type_charge <= MAX_TUPLE_ELEMENTS_IN_ROW`.
                    chargeTupleElements(header.length + (i - 1) * first_type_charge);
                    tuple_types.reserve(header.length);
                    tuple_types.assign(i, first_type);
                }
                tuple_types.push_back(std::move(nested_type));
            }

            if (has_unknown_type)
            {
                tuple_elements_in_row = charged_before_array;
                return nullptr;
            }

            if (tuple_types.empty())
                return make_intrusive<DataTypeArray>(first_type);

            return make_intrusive<DataTypeTuple>(std::move(tuple_types));
        }
        case MsgPack::ValueKind::Map:
        {
            if (!header.length)
                return nullptr;

            /// The type comes from the first pair. Without a key type the map has no type, so the value is only skipped.
            const UInt64 charged_before_map = tuple_elements_in_row;
            auto key_type = getDataType(pos, end, depth + 1);
            DataTypePtr value_type;
            if (key_type)
                value_type = getDataType(pos, end, depth + 1);
            else
                skipCheckedValue(pos, end, skipper);
            for (size_t i = 1; i != header.length; ++i)
            {
                skipCheckedValue(pos, end, skipper);
                skipCheckedValue(pos, end, skipper);
            }

            if (key_type && value_type)
                return make_intrusive<DataTypeMap>(removeNullable(key_type), value_type);
            tuple_elements_in_row = charged_before_map;
            return nullptr;
        }
    }
}

void MsgPackSchemaReader::chargeTupleElements(UInt64 elements)
{
    if (elements > MAX_TUPLE_ELEMENTS_IN_ROW - tuple_elements_in_row)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Too many elements in the Tuple types inferred from a MsgPack row: an array of {} elements of different types "
            "after {} other elements, the maximum is {}. Specify the structure manually",
            elements, tuple_elements_in_row, MAX_TUPLE_ELEMENTS_IN_ROW);
    tuple_elements_in_row += elements;
}

std::optional<DataTypes> MsgPackSchemaReader::readRowAndGetDataTypes()
{
    if (buf.eof())
        return {};

    tuple_elements_in_row = 0;

    DataTypes data_types;
    data_types.reserve(number_of_columns);
    for (size_t i = 0; i != number_of_columns; ++i)
    {
        DataTypePtr type;
        auto infer = [&](const char * begin, const char * end)
        {
            type = getDataType(begin, end, 1);
        };

        if (!readValueToMemory</*schema_inference=*/ true>(buf, scanner, infer))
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
            /// The names are quoted: `schema_inference_hints` in the common part is free text too, and two free texts
            /// without quotes could give equal keys for different settings.
            return result + fmt::format(
                ", number_of_columns={}, column_names_for_schema_inference={}",
                settings.msgpack.number_of_columns, quoteString(settings.column_names_for_schema_inference));
    });
    /// A row is as many values as there are columns.
    factory.registerNumRowsDependOnColumnNamesChecker("MsgPack", [](const FormatSettings &) { return true; });
}

}
