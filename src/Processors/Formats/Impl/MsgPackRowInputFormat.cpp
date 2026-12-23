#include <Formats/FormatFactory.h>
#include <Processors/Formats/Impl/MsgPackRowInputFormat.h>
#include <Core/UUID.h>

#if USE_MSGPACK

/// FIXME: there is some issue with clang-15, that incorrectly detect a
/// "Attempt to free released memory" in msgpack::unpack(), because of delete
/// operator for zone (from msgpack/v1/detail/cpp11_zone.hpp), hence NOLINT
///
/// NOTE: that I was not able to suppress it locally, only with
/// NOLINTBEGIN/NOLINTEND
//
// NOLINTBEGIN(clang-analyzer-cplusplus.NewDelete)

#include <cstdlib>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Core/Defines.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromMemory.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnLowCardinality.h>

#include <Formats/MsgPackExtensionTypes.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/checkEnumValue.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_DATA;
    extern const int BAD_ARGUMENTS;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int TOO_DEEP_RECURSION;
}

MsgPackRowInputFormat::MsgPackRowInputFormat(SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & settings)
    : MsgPackRowInputFormat(std::move(header_), std::make_unique<PeekableReadBuffer>(in_), std::move(params_), settings) {}

MsgPackRowInputFormat::MsgPackRowInputFormat(SharedHeader header_, std::unique_ptr<PeekableReadBuffer> buf_, Params params_, const FormatSettings & settings)
    : IRowInputFormat(header_, *buf_, std::move(params_)), buf(std::move(buf_)), visitor(settings.null_as_default, settings.check_conversion_from_numbers_to_enum), parser(visitor), data_types(header_->getDataTypes())  {}

void MsgPackRowInputFormat::resetParser()
{
    IRowInputFormat::resetParser();
    parser.init();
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

void MsgPackVisitor::set_info(IColumn & column, DataTypePtr type, UInt8 & read) // NOLINT
{
    while (!info_stack.empty())
    {
        info_stack.pop();
    }
    info_stack.push(Info{column, type, false, std::nullopt, &read});
}

void MsgPackVisitor::init()
{
    info_stack = {};
}

template <typename InsertFunc>
static bool checkAndInsertNullable(IColumn & column, DataTypePtr type, InsertFunc insert_func)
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
static bool checkAndInsertLowCardinality(IColumn & column, DataTypePtr type, InsertFunc insert_func)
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
static void insertInteger(IColumn & column, DataTypePtr type, T value, bool check_conversion_from_numbers_to_enum)
{
    auto insert_func = [&](IColumn & column_, DataTypePtr type_)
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
static void insertFromBinaryRepresentation(IColumn & column, DataTypePtr type, const char * value, size_t size)
{
    if (size != sizeof(typename ColumnType::ValueType))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of {} value: {}", type->getName(), size);

    assert_cast<ColumnType &>(column).insertData(value, size);
}

static void insertString(IColumn & column, DataTypePtr type, const char * value, size_t size, bool bin)
{
    auto insert_func = [&](IColumn & column_, DataTypePtr type_)
    {
        insertString(column_, type_, value, size, bin);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (isUUID(type) || isUUID2(type))
    {
        ReadBufferFromMemory buf(value, size);
        UUID uuid;
        if (bin && isUUID2(type))
        {
            /// UUID2's binary interchange representation is the canonical big-endian bytes, as in RowBinary
            /// and Native - reading them big-endian yields the stored value directly.
            readBinaryBigEndian(uuid, buf);
            assert_cast<ColumnUUID &>(column).insertValue(uuid);
            return;
        }
        if (bin)
            readBinary(uuid, buf);
        else
            readUUIDText(uuid, buf);

        /// The text form is the logical UUID value; UUID2 stores the two 64-bit halves swapped relative to it.
        if (isUUID2(type))
            uuid = UUIDHelpers::swapHalves(uuid);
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

static void insertFloat32(IColumn & column, DataTypePtr type, Float32 value) // NOLINT
{
    auto insert_func = [&](IColumn & column_, DataTypePtr type_)
    {
        insertFloat32(column_, type_, value);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!WhichDataType(type).isFloat32())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack float32 into column with type {}.", type->getName());

    assert_cast<ColumnFloat32 &>(column).insertValue(value);
}

static void insertFloat64(IColumn & column, DataTypePtr type, Float64 value) // NOLINT
{
    auto insert_func = [&](IColumn & column_, DataTypePtr type_)
    {
        insertFloat64(column_, type_, value);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!WhichDataType(type).isFloat64())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack float64 into column with type {}.", type->getName());

    assert_cast<ColumnFloat64 &>(column).insertValue(value);
}

static void insertNull(IColumn & column, DataTypePtr type, UInt8 * read, bool null_as_default)
{
    auto insert_func = [&](IColumn & column_, DataTypePtr type_)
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

static void insertUUID(IColumn & column, DataTypePtr type, const char * value, size_t size)
{
    auto insert_func = [&](IColumn & column_, DataTypePtr type_)
    {
        insertUUID(column_, type_, value, size);
    };

    if (checkAndInsertNullable(column, type, insert_func) || checkAndInsertLowCardinality(column, type, insert_func))
        return;

    if (!isUUID(type) && !isUUID2(type))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack UUID into column with type {}.", type->getName());
    ReadBufferFromMemory buf(value, size);
    UUID uuid;
    readBinaryBigEndian(UUIDHelpers::getHighBytes(uuid), buf);
    readBinaryBigEndian(UUIDHelpers::getLowBytes(uuid), buf);
    /// UUID2 stores the two 64-bit halves swapped relative to the logical UUID value.
    if (isUUID2(type))
        uuid = UUIDHelpers::swapHalves(uuid);
    assert_cast<ColumnUUID &>(column).insertValue(uuid);
}

bool MsgPackVisitor::visit_positive_integer(UInt64 value) // NOLINT
{
    insertInteger(info_stack.top().column, info_stack.top().type, value, check_conversion_from_numbers_to_enum);
    return true;
}

bool MsgPackVisitor::visit_negative_integer(Int64 value) // NOLINT
{
    insertInteger(info_stack.top().column, info_stack.top().type, value, check_conversion_from_numbers_to_enum);
    return true;
}

bool MsgPackVisitor::visit_str(const char * value, size_t size) // NOLINT
{
    insertString(info_stack.top().column, info_stack.top().type, value, size, false);
    return true;
}

bool MsgPackVisitor::visit_bin(const char * value, size_t size) // NOLINT
{
    insertString(info_stack.top().column, info_stack.top().type, value, size, true);
    return true;
}

bool MsgPackVisitor::visit_float32(Float32 value) // NOLINT
{
    insertFloat32(info_stack.top().column, info_stack.top().type, value);
    return true;
}

bool MsgPackVisitor::visit_float64(Float64 value) // NOLINT
{
    insertFloat64(info_stack.top().column, info_stack.top().type, value);
    return true;
}

bool MsgPackVisitor::visit_boolean(bool value)
{
    insertInteger(info_stack.top().column, info_stack.top().type, UInt64(value), check_conversion_from_numbers_to_enum);
    return true;
}

bool MsgPackVisitor::start_array(size_t size) // NOLINT
{
    if (isArray(info_stack.top().type))
    {
        auto nested_type = assert_cast<const DataTypeArray &>(*info_stack.top().type).getNestedType();
        ColumnArray & column_array = assert_cast<ColumnArray &>(info_stack.top().column);
        ColumnArray::Offsets & offsets = column_array.getOffsets();
        IColumn & nested_column = column_array.getData();
        offsets.push_back(offsets.back() + size);
        if (size > 0)
            info_stack.push(Info{nested_column, nested_type, false, size, nullptr});
    }
    else if (isTuple(removeNullable(info_stack.top().type)))
    {
        const auto & tuple_type = assert_cast<const DataTypeTuple &>(*removeNullable(info_stack.top().type));
        const auto & nested_types = tuple_type.getElements();
        if (size != nested_types.size())
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack array with size {} into Tuple column with {} elements", size, nested_types.size());

        /// If the type is Nullable, reaching start_array means the value
        /// is non-null (for nulls, the parser calls visit_nil instead).
        /// So we can safely unwrap the Nullable to work with the inner
        /// ColumnTuple directly.
        IColumn * column_ptr = &info_stack.top().column;
        if (info_stack.top().type->isNullable())
        {
            auto & nullable_column = assert_cast<ColumnNullable &>(*column_ptr);
            nullable_column.getNullMapColumn().insertValue(0);
            column_ptr = &nullable_column.getNestedColumn();
        }

        ColumnTuple & column_tuple = assert_cast<ColumnTuple &>(*column_ptr);
        /// Push nested columns into stack in reverse order.
        for (ssize_t i = static_cast<ssize_t>(nested_types.size()) - 1; i >= 0; --i)
            info_stack.push(Info{column_tuple.getColumn(i), nested_types[i], true, std::nullopt, nullptr});

        /// There are no nested columns to grow, so we must explicitly increment the column size.
        /// Otherwise, `column.size()` will return 0 for empty tuples columns.
        if (nested_types.empty())
            column_tuple.addSize(1);
    }
    else
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack array into column with type {}", info_stack.top().type->getName());
    }

    return true;
}


bool MsgPackVisitor::end_array_item() // NOLINT
{
    if (info_stack.top().is_tuple_element)
        info_stack.pop();
    else
    {
        chassert(info_stack.top().array_size.has_value());
        auto & current_array_size = *info_stack.top().array_size;
        --current_array_size;
        if (current_array_size == 0)
            info_stack.pop();
    }
    return true;
}

bool MsgPackVisitor::start_map(uint32_t size) // NOLINT
{
    if (!isMap(info_stack.top().type))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot insert MessagePack map into column with type {}.", info_stack.top().type->getName());
    ColumnArray & column_array = assert_cast<ColumnMap &>(info_stack.top().column).getNestedColumn();
    ColumnArray::Offsets & offsets = column_array.getOffsets();
    offsets.push_back(offsets.back() + size);
    return true;
}

bool MsgPackVisitor::start_map_key() // NOLINT
{
    /// Use `getColumn(0)` to obtain a direct `IColumn &` rather than `getColumns()[0]`,
    /// which returns a `ColumnPtr` by value and bumps `use_count` to 2; the subsequent
    /// `WrappedPtr::operator*` would then trip `assumeMutableRef`'s `use_count() == 1` check.
    IColumn & key_column = assert_cast<ColumnMap &>(info_stack.top().column).getNestedData().getColumn(0);
    auto key_type = assert_cast<const DataTypeMap &>(*info_stack.top().type).getKeyType();
    info_stack.push(Info{key_column, key_type, false, std::nullopt, nullptr});
    return true;
}

bool MsgPackVisitor::end_map_key() // NOLINT
{
    info_stack.pop();
    return true;
}

bool MsgPackVisitor::start_map_value() // NOLINT
{
    /// Same `getColumn` vs `getColumns()[i]` distinction as in `start_map_key`.
    IColumn & value_column = assert_cast<ColumnMap &>(info_stack.top().column).getNestedData().getColumn(1);
    auto value_type = assert_cast<const DataTypeMap &>(*info_stack.top().type).getValueType();
    info_stack.push(Info{value_column, value_type, false, std::nullopt, nullptr});
    return true;
}

bool MsgPackVisitor::end_map_value() // NOLINT
{
    info_stack.pop();
    return true;
}

bool MsgPackVisitor::visit_nil()
{
    insertNull(info_stack.top().column, info_stack.top().type, info_stack.top().read, null_as_default);
    return true;
}

bool MsgPackVisitor::visit_ext(const char * value, uint32_t size)
{
    int8_t type = *value;
    if (*value == int8_t(MsgPackExtensionTypes::UUIDType))
    {
        insertUUID(info_stack.top().column, info_stack.top().type, value + 1, size - 1);
        return true;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported MsgPack extension type: {:x}", type);
}

void MsgPackVisitor::parse_error(size_t, size_t) // NOLINT
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Error occurred while parsing msgpack data.");
}

template <typename Parser>
bool MsgPackRowInputFormat::readObject(Parser & msgpack_parser)
{
    if (buf->eof())
        return false;

    std::optional<PeekableReadBufferCheckpoint> checkpoint;
    size_t offset = 0;
    /// execute() returns parse_return, not bool: both error statuses are negative and so are
    /// indistinguishable from success under a boolean test.
    while (true)
    {
        const msgpack::parse_return status = msgpack_parser.execute(buf->position(), buf->available(), offset);
        if (status == msgpack::PARSE_SUCCESS || status == msgpack::PARSE_EXTRA_BYTES)
            break;
        if (status != msgpack::PARSE_CONTINUE)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Error occurred while parsing msgpack data.");
        if (!checkpoint)
            checkpoint.emplace(*buf);
        buf->position() = buf->buffer().end();
        if (buf->eof())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected end of file while parsing msgpack object.");
        buf->position() = buf->buffer().end();
        buf->makeContinuousMemoryFromCheckpointToPos();
        buf->rollbackToCheckpoint();
    }
    buf->position() += offset;
    return true;
}

size_t MsgPackRowInputFormat::countRows(size_t max_block_size)
{
    size_t num_rows = 0;
    msgpack::null_visitor null_visitor;
    msgpack::detail::parse_helper<msgpack::null_visitor> null_parser(null_visitor);

    size_t columns = getPort().getHeader().columns();

    while (!buf->eof() && num_rows < max_block_size)
    {
        for (size_t i = 0; i < columns; ++i)
        {
            /// A row that ends between columns is incomplete.
            if (!readObject(null_parser))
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
    size_t column_index = 0;
    bool has_more_data = true;
    ext.read_columns.resize(columns.size(), true);
    for (; column_index != columns.size(); ++column_index)
    {
        visitor.set_info(*columns[column_index], data_types[column_index], ext.read_columns[column_index]);
        has_more_data = readObject(parser);
        if (!has_more_data)
            break;
    }
    if (!has_more_data)
    {
        if (column_index != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Not enough values to complete the row.");
        return false;
    }
    return true;
}

MsgPackSchemaReader::MsgPackSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : IRowSchemaReader(buf, format_settings_), buf(in_), number_of_columns(format_settings_.msgpack.number_of_columns)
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


/// Reference (don't copy) zero-length STR/BIN payloads: msgpack copies them via
/// memcpy(dst, null, 0), which is UB under the nonnull attribute. The empty payload
/// is never dereferenced during schema inference.
static bool msgpackReferenceEmptyData(msgpack::type::object_type, size_t size, void *)
{
    return size == 0;
}

msgpack::object_handle MsgPackSchemaReader::readObject()
{
    if (buf.eof())
        throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected eof while parsing msgpack object");

    PeekableReadBufferCheckpoint checkpoint{buf};
    size_t offset = 0;
    bool need_more_data = true;
    msgpack::object_handle object_handle;

    /// Pull the next chunk into the peekable window and retry, or reject at end of input.
    auto grow_or_reject = [&]
    {
        buf.position() = buf.buffer().end();
        if (buf.eof())
            throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected end of file while parsing msgpack object");
        buf.position() = buf.buffer().end();
        buf.makeContinuousMemoryFromCheckpointToPos();
        buf.rollbackToCheckpoint();
    };

    while (need_more_data)
    {
        offset = 0;
        /// msgpack::unpack builds the whole object tree up front: for every array/map/str/bin/ext it
        /// eagerly allocates storage sized by the count/length declared in the header, before reading the
        /// payload. A corrupted or fuzzed header can declare up to 0xffffffff elements, driving a single
        /// multi-gigabyte allocation that bypasses the query memory tracker and aborts under a sanitizer
        /// (allocation-size-too-big) or throws std::bad_alloc in release. Bound every container by the
        /// bytes currently buffered: a valid element occupies at least one encoded byte, so a fully
        /// buffered object never trips the bound, while an over-declaration throws msgpack::size_overflow,
        /// handled below exactly like insufficient_bytes (grow and retry, reject once the whole input is
        /// buffered and it still does not fit).
        const size_t available = buf.buffer().end() - buf.position();
        /// A map is the exception: msgpack allocates sizeof(object_kv) (a key plus a value) per declared
        /// pair, but a valid pair is two encoded objects and so occupies at least two bytes. Bounding the
        /// pair count by the byte count (like arrays/str/bin) would let a malformed map32 over-declare by
        /// almost 2x and still drive a large allocation before the payload is found short. Cap map pairs by
        /// available / 2 instead: a fully buffered valid map has payload >= 2 * pairs, so it never trips the
        /// bound, while an over-declaration is rejected before the allocation.
        const size_t map_available = available / 2;
        /// Also bound the nesting depth. msgpack::unpack builds the DOM tree eagerly, so a deeply nested
        /// header (arrays/maps nested many levels deep) would allocate the whole deep tree before
        /// getDataType gets to enforce max_parser_depth. Thread the setting through so unpack rejects it
        /// while building. max_parser_depth == 0 means unlimited (matching getDataType and the SQL parser);
        /// msgpack spells unlimited as 0xffffffff.
        const size_t depth_limit = format_settings.max_parser_depth ? format_settings.max_parser_depth : 0xffffffff;
        const msgpack::unpack_limit limit(available, map_available, available, available, available, depth_limit);
        try
        {
            object_handle = msgpack::unpack(
                buf.position(), available, offset,
                msgpackReferenceEmptyData, nullptr, limit);
            need_more_data = false;
        }
        catch (msgpack::depth_size_overflow &)
        {
            /// depth_size_overflow derives from size_overflow, so this catch must precede it. Deep nesting
            /// is not a "need more data" condition: reject with the same message getDataType uses.
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
                "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
                format_settings.max_parser_depth);
        }
        catch (msgpack::insufficient_bytes &)
        {
            grow_or_reject();
        }
        catch (msgpack::size_overflow &)
        {
            grow_or_reject();
        }
    }
    buf.position() += offset;
    return object_handle;
}

DataTypePtr MsgPackSchemaReader::getDataType(const msgpack::object & object, size_t depth)
{
    /// MsgPack arrays and maps can be nested arbitrarily deep, and msgpack::unpack builds the
    /// whole object tree iteratively (heap), so a deeply nested object would overflow the native
    /// stack during this recursive descent. Reject deep nesting early (before building the type)
    /// with an explicit limit: this keeps inference cheap and interruptible instead of walking and
    /// allocating a pathologically deep type that later code (e.g. makeNullableRecursively) would
    /// also recurse over. checkStackSize is a last-resort backstop if max_parser_depth is raised.
    /// max_parser_depth == 0 means unlimited (matching the SQL parser), leaving only checkStackSize.
    if (format_settings.max_parser_depth != 0 && depth > format_settings.max_parser_depth)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
            "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
            format_settings.max_parser_depth);
    checkStackSize();

    switch (object.type)
    {
        case msgpack::type::object_type::POSITIVE_INTEGER: [[fallthrough]];
        case msgpack::type::object_type::NEGATIVE_INTEGER:
            return make_intrusive<DataTypeInt64>();
        case msgpack::type::object_type::FLOAT32:
            return make_intrusive<DataTypeFloat32>();
        case msgpack::type::object_type::FLOAT64:
            return make_intrusive<DataTypeFloat64>();
        case msgpack::type::object_type::BOOLEAN:
            return make_intrusive<DataTypeUInt8>();
        case msgpack::type::object_type::BIN: [[fallthrough]];
        case msgpack::type::object_type::STR:
            return make_intrusive<DataTypeString>();
        case msgpack::type::object_type::ARRAY:
        {
            msgpack::object_array object_array = object.via.array;
            if (!object_array.size)
                return nullptr;

            DataTypes nested_types;
            nested_types.reserve(object_array.size);
            bool nested_types_are_equal = true;
            for (size_t i = 0; i != object_array.size; ++i)
            {
                auto nested_type = getDataType(object_array.ptr[i], depth + 1);
                if (!nested_type)
                    return nullptr;

                /// Compare only against the first element. Comparing the first element to itself is
                /// pointless and would recurse through the whole (possibly deeply nested) type via
                /// DataTypeArray::equals, which is itself unguarded recursion.
                if (!nested_types.empty())
                    nested_types_are_equal &= nested_type->equals(*nested_types[0]);
                nested_types.push_back(nested_type);
            }

            if (nested_types_are_equal)
                return make_intrusive<DataTypeArray>(nested_types[0]);

            return make_intrusive<DataTypeTuple>(std::move(nested_types));
        }
        case msgpack::type::object_type::MAP:
        {
            msgpack::object_map object_map = object.via.map;
            if (object_map.size)
            {
                auto key_type = getDataType(object_map.ptr[0].key, depth + 1);
                auto value_type = getDataType(object_map.ptr[0].val, depth + 1);
                if (key_type && value_type)
                    return make_intrusive<DataTypeMap>(removeNullable(key_type), value_type);
            }
            return nullptr;
        }
        case msgpack::type::object_type::NIL:
            return nullptr;
        case msgpack::type::object_type::EXT:
        {
            msgpack::object_ext object_ext = object.via.ext;
            if (object_ext.type() == int8_t(MsgPackExtensionTypes::UUIDType))
                return make_intrusive<DataTypeUUID>();
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Msgpack extension type {:x} is not supported", object_ext.type());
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
        auto object_handle = readObject();
        data_types.push_back(getDataType(object_handle.get(), 1));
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

// NOLINTEND(clang-analyzer-cplusplus.NewDelete)

#else

namespace DB
{
class FormatFactory;
void registerInputFormatMsgPack(FormatFactory &);
void registerMsgPackSchemaReader(FormatFactory &);
void registerInputFormatMsgPack(FormatFactory &)
{
}

void registerMsgPackSchemaReader(FormatFactory &)
{
}
}

#endif
