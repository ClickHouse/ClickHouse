#include <Processors/Formats/Impl/Parquet/VariantBinaryDecoder.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/Impl/Parquet/UUIDUtils.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/castColumn.h>
#include <Processors/Formats/Impl/Parquet/VariantEncoding.h>
#include <Processors/Formats/Impl/Parquet/VariantUtils.h>
#include <base/arithmeticOverflow.h>

#include <functional>
#include <limits>
#include <unordered_set>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace DB::Parquet::VariantReader
{

namespace
{

void ensureVariantRemaining(const UInt8 * ptr, const UInt8 * end, size_t bytes, std::string_view what)
{
    if (static_cast<size_t>(end - ptr) < bytes)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: unexpected end of {}", what);
}

VariantBasicType decodeVariantBasicType(UInt8 header)
{
    switch (header & VARIANT_BASIC_TYPE_MASK)
    {
        case static_cast<UInt8>(VariantBasicType::Primitive):
            return VariantBasicType::Primitive;
        case static_cast<UInt8>(VariantBasicType::ShortString):
            return VariantBasicType::ShortString;
        case static_cast<UInt8>(VariantBasicType::Object):
            return VariantBasicType::Object;
        case static_cast<UInt8>(VariantBasicType::Array):
            return VariantBasicType::Array;
        default:
            UNREACHABLE();
    }
}

std::optional<VariantPrimitiveType> tryDecodeVariantPrimitiveType(UInt8 value_header)
{
    switch (value_header)
    {
        case static_cast<UInt8>(VariantPrimitiveType::Null):
            return VariantPrimitiveType::Null;
        case static_cast<UInt8>(VariantPrimitiveType::BooleanTrue):
            return VariantPrimitiveType::BooleanTrue;
        case static_cast<UInt8>(VariantPrimitiveType::BooleanFalse):
            return VariantPrimitiveType::BooleanFalse;
        case static_cast<UInt8>(VariantPrimitiveType::Int8):
            return VariantPrimitiveType::Int8;
        case static_cast<UInt8>(VariantPrimitiveType::Int16):
            return VariantPrimitiveType::Int16;
        case static_cast<UInt8>(VariantPrimitiveType::Int32):
            return VariantPrimitiveType::Int32;
        case static_cast<UInt8>(VariantPrimitiveType::Int64):
            return VariantPrimitiveType::Int64;
        case static_cast<UInt8>(VariantPrimitiveType::Double):
            return VariantPrimitiveType::Double;
        case static_cast<UInt8>(VariantPrimitiveType::Decimal4):
            return VariantPrimitiveType::Decimal4;
        case static_cast<UInt8>(VariantPrimitiveType::Decimal8):
            return VariantPrimitiveType::Decimal8;
        case static_cast<UInt8>(VariantPrimitiveType::Decimal16):
            return VariantPrimitiveType::Decimal16;
        case static_cast<UInt8>(VariantPrimitiveType::Date):
            return VariantPrimitiveType::Date;
        case static_cast<UInt8>(VariantPrimitiveType::TimestampMicros):
            return VariantPrimitiveType::TimestampMicros;
        case static_cast<UInt8>(VariantPrimitiveType::TimestampNtzMicros):
            return VariantPrimitiveType::TimestampNtzMicros;
        case static_cast<UInt8>(VariantPrimitiveType::Float):
            return VariantPrimitiveType::Float;
        case static_cast<UInt8>(VariantPrimitiveType::Binary):
            return VariantPrimitiveType::Binary;
        case static_cast<UInt8>(VariantPrimitiveType::String):
            return VariantPrimitiveType::String;
        case static_cast<UInt8>(VariantPrimitiveType::TimeNtzMicros):
            return VariantPrimitiveType::TimeNtzMicros;
        case static_cast<UInt8>(VariantPrimitiveType::TimestampNanos):
            return VariantPrimitiveType::TimestampNanos;
        case static_cast<UInt8>(VariantPrimitiveType::TimestampNtzNanos):
            return VariantPrimitiveType::TimestampNtzNanos;
        case static_cast<UInt8>(VariantPrimitiveType::UUID):
            return VariantPrimitiveType::UUID;
        default:
            return std::nullopt;
    }
}

UInt64 readVariantLittleEndianVariable(const UInt8 *& ptr, const UInt8 * end, size_t size, std::string_view what)
{
    ensureVariantRemaining(ptr, end, size, what);

    switch (size)
    {
        case 1:
        {
            UInt64 value = *ptr;
            ++ptr;
            return value;
        }
        case 2:
        {
            UInt16 value {};
            memcpy(&value, ptr, sizeof(value));
            transformEndianness<std::endian::native, std::endian::little>(value);
            ptr += sizeof(value);
            return value;
        }
        case 4:
        {
            UInt32 value {};
            memcpy(&value, ptr, sizeof(value));
            transformEndianness<std::endian::native, std::endian::little>(value);
            ptr += sizeof(value);
            return value;
        }
        case 8:
        {
            UInt64 value {};
            memcpy(&value, ptr, sizeof(value));
            transformEndianness<std::endian::native, std::endian::little>(value);
            ptr += sizeof(value);
            return value;
        }
        default:
        {
            UInt64 value = 0;
            for (size_t i = 0; i < size; ++i)
                value |= static_cast<UInt64>(ptr[i]) << (8 * i);
            ptr += size;
            return value;
        }
    }
}

void checkVariantObjectFieldCount(const FormatSettings & format_settings, UInt64 num_fields)
{
    if (format_settings.binary.max_object_size && num_fields > format_settings.binary.max_object_size)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Too many fields in `Parquet` `VARIANT` object: {}. The maximum is: {}. To increase the maximum, use setting `format_binary_max_object_size`",
            num_fields,
            format_settings.binary.max_object_size);
    }
}

void checkVariantArraySize(const FormatSettings & format_settings, UInt64 num_elements)
{
    if (format_settings.binary.max_binary_array_size && num_elements > format_settings.binary.max_binary_array_size)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Too large `Parquet` `VARIANT` array size: {}. The maximum is: {}. To increase the maximum, use setting `format_binary_max_array_size`",
            num_elements,
            format_settings.binary.max_binary_array_size);
    }
}

void checkVariantMetadataDictionarySize(const FormatSettings & format_settings, UInt64 dictionary_size)
{
    if (format_settings.binary.max_object_size && dictionary_size > format_settings.binary.max_object_size)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Too large `Parquet` `VARIANT` metadata dictionary size: {}. The maximum is: {}. To increase the maximum, use setting `format_binary_max_object_size`",
            dictionary_size,
            format_settings.binary.max_object_size);
    }
}

void checkVariantStringSize(const FormatSettings & format_settings, UInt64 size)
{
    if (format_settings.binary.max_binary_string_size && size > format_settings.binary.max_binary_string_size)
    {
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large string size: {}. The maximum is: {}. To increase the maximum, use setting `format_binary_max_string_size`",
            size,
            format_settings.binary.max_binary_string_size);
    }
}

void checkVariantPayloadSize(const FormatSettings & format_settings, UInt64 size, std::string_view what)
{
    if (format_settings.binary.max_binary_string_size && size > format_settings.binary.max_binary_string_size)
    {
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large `Parquet` `VARIANT` {} size: {}. The maximum is: {}. To increase the maximum, use setting `format_binary_max_string_size`",
            what,
            size,
            format_settings.binary.max_binary_string_size);
    }
}

size_t checkedVariantByteSize(UInt64 count, size_t element_size, std::string_view what)
{
    UInt64 total = 0;
    bool overflow = common::mulOverflow(count, static_cast<UInt64>(element_size), total);
    if constexpr (sizeof(size_t) < sizeof(UInt64))
        overflow = overflow || static_cast<UInt64>(static_cast<size_t>(total)) != total;

    if (overflow)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Too large `Parquet` `VARIANT` {} size: {} items with element size {}",
            what,
            count,
            static_cast<UInt64>(element_size));
    }

    return static_cast<size_t>(total);
}

size_t checkedVariantByteSizeWithSentinel(UInt64 count, size_t element_size, std::string_view what)
{
    UInt64 count_with_sentinel = 0;
    if (common::addOverflow(count, UInt64{1}, count_with_sentinel))
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Too large `Parquet` `VARIANT` {} size: {} items with element size {}",
            what,
            count,
            static_cast<UInt64>(element_size));
    }

    return checkedVariantByteSize(count_with_sentinel, element_size, what);
}

void checkVariantCollectionPayloadSize(UInt64 previous_offset, const UInt8 * values, const UInt8 * end, std::string_view what)
{
    if (previous_offset != static_cast<UInt64>(end - values))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid {} payload size", what);
}

/// Byte ranges of the children of a `VARIANT` object or array within its values section. Object field offsets
/// follow field-name order while the values may be stored in any physical order, so offsets need not
/// start at zero or increase. Other writers lay out array elements in any order as well (see the
/// `iceberg_v3_spark_variant` fixture of `05623_iceberg_impala_v3_variant`), so arrays are read the same way.
/// The last offset is the total size of the values section, and each child extends up to the next greater
/// offset. Children must not share a start position.
struct VariantObjectChildRanges
{
    VectorWithMemoryTracking<std::pair<UInt64, UInt64>> ranges;
    UInt64 total_size = 0;
};

VariantObjectChildRanges readVariantObjectChildRanges(
    const UInt8 * field_offsets, size_t field_offsets_bytes, size_t field_offset_size, UInt64 num_elements, UInt64 available_size)
{
    VariantObjectChildRanges result;
    VectorWithMemoryTracking<UInt64> starts;
    starts.reserve(static_cast<size_t>(num_elements));
    const UInt8 * offsets_ptr = field_offsets;
    for (UInt64 i = 0; i < num_elements; ++i)
        starts.push_back(readVariantLittleEndianVariable(offsets_ptr, field_offsets + field_offsets_bytes, field_offset_size, "`VARIANT` object field offset"));
    result.total_size = readVariantLittleEndianVariable(offsets_ptr, field_offsets + field_offsets_bytes, field_offset_size, "`VARIANT` object field offset");

    if (result.total_size > available_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid object child offset");

    VectorWithMemoryTracking<UInt64> sorted_starts = starts;
    std::sort(sorted_starts.begin(), sorted_starts.end());
    for (size_t i = 0; i < sorted_starts.size(); ++i)
    {
        if (sorted_starts[i] >= result.total_size || (i > 0 && sorted_starts[i] == sorted_starts[i - 1]))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid object child offset");
    }

    result.ranges.reserve(starts.size());
    for (UInt64 start : starts)
    {
        auto next = std::upper_bound(sorted_starts.begin(), sorted_starts.end(), start);
        result.ranges.emplace_back(start, next == sorted_starts.end() ? result.total_size : *next);
    }
    return result;
}

template <typename T>
T readVariantPOD(const UInt8 *& ptr, const UInt8 * end, std::string_view what)
{
    ensureVariantRemaining(ptr, end, sizeof(T), what);

    T value {};
    memcpy(&value, ptr, sizeof(value));
    transformEndianness<std::endian::native, std::endian::little>(value);
    ptr += sizeof(value);
    return value;
}

UUID readVariantUUID(const UInt8 *& ptr, const UInt8 * end, std::string_view what)
{
    ensureVariantRemaining(ptr, end, sizeof(UUID), what);

    UUID value = decodeParquetUUID(ptr);
    ptr += sizeof(UUID);
    return value;
}

std::optional<UInt64> tryFindMetadataFieldId(const VariantMetadata & metadata, std::string_view name)
{
    if (metadata.strings_sorted)
    {
        auto it = std::lower_bound(metadata.strings.begin(), metadata.strings.end(), name);
        if (it != metadata.strings.end() && *it == name)
            return static_cast<UInt64>(it - metadata.strings.begin());
        return std::nullopt;
    }

    auto it = std::find(metadata.strings.begin(), metadata.strings.end(), name);
    if (it == metadata.strings.end())
        return std::nullopt;

    return static_cast<UInt64>(it - metadata.strings.begin());
}

/// The field names of an object must be unique: a repeated field id, or two field ids of the same string
/// of an unsorted dictionary, is a duplicate. Returns the canonical field id to compare with resolved ids.
UInt64 checkUniqueObjectFieldId(const VariantMetadata & metadata, UnorderedSetWithMemoryTracking<UInt64> & seen_field_ids, UInt64 field_id)
{
    const UInt64 canonical_field_id = metadata.canonicalFieldId(field_id);
    if (!seen_field_ids.insert(canonical_field_id).second)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Malformed `Parquet` `VARIANT`: duplicate object field '{}' (field id {})",
            metadata.strings[field_id],
            field_id);
    return canonical_field_id;
}

bool hasNestedPathComponent(const ParsedVariantPath & path, size_t step_idx)
{
    return step_idx + 1 < path.steps.size();
}

template <typename ColumnType, typename ValueType>
ColumnPtr makeSingleValueColumn(const DataTypePtr & type, ValueType value)
{
    auto column = type->createColumn();
    assert_cast<ColumnType &>(*column).insertValue(value);
    return column;
}

ColumnPtr makeSingleStringColumn(const DataTypePtr & type, std::string_view value)
{
    auto column = type->createColumn();
    assert_cast<ColumnString &>(*column).insertData(value.data(), value.size());
    return column;
}

template <typename T>
void storeScalarPrimitiveValue(ScalarExactValue & result, ScalarExactValue::PrimitiveKind primitive_kind, T value)
{
    result.primitive_kind = primitive_kind;
    result.exact_column.reset();
    result.exact_row_num = 0;
    result.exact_string_view.reset();

    static_assert(sizeof(T) <= sizeof(result.primitive_bits));
    memcpy(&result.primitive_bits, &value, sizeof(T));
}

template <typename T>
T loadScalarPrimitiveValue(ScalarExactValue::PrimitiveKind /*kind*/, UInt64 bits)
{
    T result {};
    static_assert(sizeof(T) <= sizeof(bits));
    memcpy(&result, &bits, sizeof(T));
    return result;
}

/// Materialize one primitive POD (`kind`, `bits`) of the matching ClickHouse type as a 1-row column.
ColumnPtr materializeScalarPrimitivePOD(
    ScalarExactValue::PrimitiveKind primitive_kind, UInt64 primitive_bits, const DataTypePtr & exact_type)
{
    switch (primitive_kind)
    {
        case ScalarExactValue::PrimitiveKind::UInt8:
            return makeSingleValueColumn<ColumnUInt8>(exact_type, loadScalarPrimitiveValue<UInt8>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Int8:
            return makeSingleValueColumn<ColumnInt8>(exact_type, loadScalarPrimitiveValue<Int8>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Int16:
            return makeSingleValueColumn<ColumnInt16>(exact_type, loadScalarPrimitiveValue<Int16>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Int32:
            return makeSingleValueColumn<ColumnInt32>(exact_type, loadScalarPrimitiveValue<Int32>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Int64:
            return makeSingleValueColumn<ColumnInt64>(exact_type, loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Float32:
            return makeSingleValueColumn<ColumnFloat32>(exact_type, loadScalarPrimitiveValue<Float32>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Float64:
            return makeSingleValueColumn<ColumnFloat64>(exact_type, loadScalarPrimitiveValue<Float64>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::Date32:
            return makeSingleValueColumn<ColumnDate32>(exact_type, loadScalarPrimitiveValue<Int32>(primitive_kind, primitive_bits));
        case ScalarExactValue::PrimitiveKind::DateTime64:
            return makeSingleValueColumn<ColumnDateTime64>(exact_type, static_cast<DateTime64>(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits)));
        case ScalarExactValue::PrimitiveKind::Time64:
            return makeSingleValueColumn<ColumnTime64>(exact_type, static_cast<Time64>(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits)));
        case ScalarExactValue::PrimitiveKind::Decimal32:
            return makeSingleValueColumn<ColumnDecimal<Decimal32>>(exact_type, Decimal32(loadScalarPrimitiveValue<Int32>(primitive_kind, primitive_bits)));
        case ScalarExactValue::PrimitiveKind::Decimal64:
            return makeSingleValueColumn<ColumnDecimal<Decimal64>>(exact_type, Decimal64(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits)));
        case ScalarExactValue::PrimitiveKind::None:
            break;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot materialize `Parquet` `VARIANT` scalar exact value without payload");
}

/// True when the exact value is carried directly as a `ScalarExactValue` POD primitive
/// (plain primitive / temporal / decimal32-64 / bool) rather than a 1-row `exact_column`.
bool variantValueHasPrimitivePOD(const VariantValue & value)
{
    return value.exact_primitive_kind != ScalarExactValue::PrimitiveKind::None;
}

/// Insert the primitive POD value directly into a column of the matching ClickHouse type,
/// avoiding any per-scalar 1-row `IColumn` allocation.
void insertPrimitivePODIntoColumn(
    IColumn & column, ScalarExactValue::PrimitiveKind primitive_kind, UInt64 primitive_bits)
{
    switch (primitive_kind)
    {
        case ScalarExactValue::PrimitiveKind::UInt8:
            assert_cast<ColumnUInt8 &>(column).insertValue(loadScalarPrimitiveValue<UInt8>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Int8:
            assert_cast<ColumnInt8 &>(column).insertValue(loadScalarPrimitiveValue<Int8>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Int16:
            assert_cast<ColumnInt16 &>(column).insertValue(loadScalarPrimitiveValue<Int16>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Int32:
            assert_cast<ColumnInt32 &>(column).insertValue(loadScalarPrimitiveValue<Int32>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Int64:
            assert_cast<ColumnInt64 &>(column).insertValue(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Float32:
            assert_cast<ColumnFloat32 &>(column).insertValue(loadScalarPrimitiveValue<Float32>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Float64:
            assert_cast<ColumnFloat64 &>(column).insertValue(loadScalarPrimitiveValue<Float64>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::Date32:
            assert_cast<ColumnDate32 &>(column).insertValue(loadScalarPrimitiveValue<Int32>(primitive_kind, primitive_bits));
            return;
        case ScalarExactValue::PrimitiveKind::DateTime64:
            assert_cast<ColumnDateTime64 &>(column).insertValue(static_cast<DateTime64>(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits)));
            return;
        case ScalarExactValue::PrimitiveKind::Time64:
            assert_cast<ColumnTime64 &>(column).insertValue(static_cast<Time64>(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits)));
            return;
        case ScalarExactValue::PrimitiveKind::Decimal32:
            assert_cast<ColumnDecimal<Decimal32> &>(column).insertValue(Decimal32(loadScalarPrimitiveValue<Int32>(primitive_kind, primitive_bits)));
            return;
        case ScalarExactValue::PrimitiveKind::Decimal64:
            assert_cast<ColumnDecimal<Decimal64> &>(column).insertValue(Decimal64(loadScalarPrimitiveValue<Int64>(primitive_kind, primitive_bits)));
            return;
        case ScalarExactValue::PrimitiveKind::None:
            break;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot insert `Parquet` `VARIANT` primitive scalar value without payload");
}

/// Convenience wrapper: insert the primitive POD carried by a `VariantValue`.
void insertPrimitivePODIntoColumn(IColumn & column, const VariantValue & value)
{
    insertPrimitivePODIntoColumn(column, value.exact_primitive_kind, value.exact_primitive_bits);
}

VariantValue makeExactValue(ColumnPtr exact_column, DataTypePtr exact_type, size_t exact_row_num = 0)
{
    VariantValue value;
    value.kind = VariantValue::Kind::ExactValue;
    value.exact_type = std::move(exact_type);
    value.exact_column = std::move(exact_column);
    value.exact_row_num = exact_row_num;
    return value;
}

VariantValue makeExactStringValue(std::string_view exact_string_view, DataTypePtr exact_type)
{
    VariantValue value;
    value.kind = VariantValue::Kind::ExactValue;
    value.exact_type = std::move(exact_type);
    value.exact_string_view = exact_string_view;
    return value;
}

VariantValue makeExactScalarValue(ScalarExactValue exact_value)
{
    VariantValue value;
    value.kind = VariantValue::Kind::ExactValue;
    value.exact_type = std::move(exact_value.exact_type);
    value.exact_row_num = exact_value.exact_row_num;
    value.exact_string_view = exact_value.exact_string_view;
    value.exact_primitive_kind = exact_value.primitive_kind;
    value.exact_primitive_bits = exact_value.primitive_bits;
    // For plain primitive/temporal/decimal32/64/bool leaves the value is carried directly as the
    // `ScalarExactValue` POD (`exact_primitive_kind` / `exact_primitive_bits`) and no per-scalar
    // 1-row `IColumn` is allocated. Types that need a real 1-row column irreducibly
    // (`UUID` / `Decimal128` / `Binary`, which keep `primitive_kind == None` and a
    // non-null `exact_column`) keep carrying their `exact_column`.
    value.exact_column = std::move(exact_value.exact_column);
    return value;
}

VariantValue makeArrayValue(VectorWithMemoryTracking<VariantValue> elements, DataTypePtr exact_type = {})
{
    VariantValue value;
    value.kind = VariantValue::Kind::Array;
    value.exact_type = std::move(exact_type);
    value.array_elements = std::move(elements);
    return value;
}

VariantValue makeObjectValue(MapWithMemoryTracking<String, VariantValue> fields, DataTypePtr exact_type = {})
{
    VariantValue value;
    value.kind = VariantValue::Kind::Object;
    value.exact_type = std::move(exact_type);
    value.object_fields = std::move(fields);
    return value;
}

template <typename T>
DecodedVariantValue decodeVariantScaledIntegerValue(VariantPrimitiveType primitive_type, T value, UInt8 scale)
{
    /// The carrier is widened when the scale does not fit the physical width's maximum precision.
    auto exact_type = getParquetVariantScalarType(primitive_type, scale);
    switch (getVariantDecimalCarrierWidth(primitive_type, scale))
    {
        case 4:
            return {.value = makeExactValue(makeSingleValueColumn<ColumnDecimal<Decimal32>>(exact_type, Decimal32(static_cast<Int32>(value))), exact_type)};
        case 8:
            return {.value = makeExactValue(makeSingleValueColumn<ColumnDecimal<Decimal64>>(exact_type, Decimal64(static_cast<Int64>(value))), exact_type)};
        default:
            return {.value = makeExactValue(makeSingleValueColumn<ColumnDecimal<Decimal128>>(exact_type, Decimal128(static_cast<Int128>(value))), exact_type)};
    }
}

enum class ScalarExactDecodeStatus
{
    Exact,
    Null,
    Unsupported,
};

ScalarExactDecodeStatus tryDecodeScalarExactValueImpl(
    const UInt8 *& ptr,
    const UInt8 * end,
    ScalarExactValue & result,
    const FormatSettings & format_settings)
{
    ensureVariantRemaining(ptr, end, 1, "`VARIANT` value header");
    UInt8 header = *ptr;
    ++ptr;

    VariantBasicType basic_type = decodeVariantBasicType(header);
    UInt8 value_header = header >> VARIANT_VALUE_HEADER_SHIFT;

    if (basic_type == VariantBasicType::ShortString)
    {
        UInt8 size = value_header;
        checkVariantStringSize(format_settings, size);
        ensureVariantRemaining(ptr, end, size, "`VARIANT` short string payload");
        result.exact_type = getParquetVariantScalarType(VariantPrimitiveType::String);
        result.primitive_kind = ScalarExactValue::PrimitiveKind::None;
        result.exact_column.reset();
        result.exact_row_num = 0;
        result.exact_string_view = std::string_view(reinterpret_cast<const char *>(ptr), size);
        ptr += size;
        return ScalarExactDecodeStatus::Exact;
    }

    if (basic_type != VariantBasicType::Primitive)
        return ScalarExactDecodeStatus::Unsupported;

    auto primitive_type_opt = tryDecodeVariantPrimitiveType(value_header);
    if (!primitive_type_opt)
        return ScalarExactDecodeStatus::Unsupported;

    VariantPrimitiveType primitive_type = *primitive_type_opt;
    switch (primitive_type)
    {
        case VariantPrimitiveType::Null:
            return ScalarExactDecodeStatus::Null;
        case VariantPrimitiveType::BooleanTrue:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::UInt8, UInt8(1));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::BooleanFalse:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::UInt8, UInt8(0));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Int8:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Int8, readVariantPOD<Int8>(ptr, end, "`VARIANT` `INT8`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Int16:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Int16, readVariantPOD<Int16>(ptr, end, "`VARIANT` `INT16`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Int32:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Int32, readVariantPOD<Int32>(ptr, end, "`VARIANT` `INT32`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Int64:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Int64, readVariantPOD<Int64>(ptr, end, "`VARIANT` `INT64`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Float:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Float32, readVariantPOD<Float32>(ptr, end, "`VARIANT` `FLOAT`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Double:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Float64, readVariantPOD<Float64>(ptr, end, "`VARIANT` `DOUBLE`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Decimal4:
        case VariantPrimitiveType::Decimal8:
        case VariantPrimitiveType::Decimal16:
        {
            UInt8 scale = readVariantPOD<UInt8>(ptr, end, "`VARIANT` decimal scale");
            Int128 unscaled;
            if (primitive_type == VariantPrimitiveType::Decimal4)
                unscaled = readVariantPOD<Int32>(ptr, end, "`VARIANT` `DECIMAL4` value");
            else if (primitive_type == VariantPrimitiveType::Decimal8)
                unscaled = readVariantPOD<Int64>(ptr, end, "`VARIANT` `DECIMAL8` value");
            else
                unscaled = readVariantPOD<Int128>(ptr, end, "`VARIANT` `DECIMAL16` value");

            /// The scale may not fit the physical width's carrier, in which case the value is widened.
            auto exact_type = getParquetVariantScalarType(primitive_type, scale);
            result.exact_type = exact_type;
            switch (getVariantDecimalCarrierWidth(primitive_type, scale))
            {
                case 4:
                    storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Decimal32, static_cast<Int32>(unscaled));
                    break;
                case 8:
                    storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Decimal64, static_cast<Int64>(unscaled));
                    break;
                default:
                    result.primitive_kind = ScalarExactValue::PrimitiveKind::None;
                    result.exact_column = makeSingleValueColumn<ColumnDecimal<Decimal128>>(exact_type, Decimal128(unscaled));
                    result.exact_row_num = 0;
                    result.exact_string_view.reset();
                    break;
            }
            return ScalarExactDecodeStatus::Exact;
        }
        case VariantPrimitiveType::Date:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Date32, readVariantPOD<Int32>(ptr, end, "`VARIANT` `DATE`"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::TimestampMicros:
        case VariantPrimitiveType::TimestampNtzMicros:
        case VariantPrimitiveType::TimestampNanos:
        case VariantPrimitiveType::TimestampNtzNanos:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::DateTime64, readVariantPOD<Int64>(ptr, end, "`VARIANT` temporal primitive"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::TimeNtzMicros:
            result.exact_type = getParquetVariantScalarType(primitive_type);
            storeScalarPrimitiveValue(result, ScalarExactValue::PrimitiveKind::Time64, readVariantPOD<Int64>(ptr, end, "`VARIANT` temporal primitive"));
            return ScalarExactDecodeStatus::Exact;
        case VariantPrimitiveType::Binary:
        {
            UInt32 size = readVariantPOD<UInt32>(ptr, end, "`VARIANT` binary size");
            checkVariantStringSize(format_settings, size);
            ensureVariantRemaining(ptr, end, size, "`VARIANT` binary payload");
            /// Keep the raw bytes, like the structure-detected reader in `VariantEncoding.cpp`:
            /// a `String` holds arbitrary bytes, and text encodings belong to the output format.
            std::string_view bytes(reinterpret_cast<const char *>(ptr), size);
            ptr += size;
            auto exact_type = getParquetVariantScalarType(primitive_type);
            result.exact_type = exact_type;
            result.primitive_kind = ScalarExactValue::PrimitiveKind::None;
            result.exact_column = makeSingleStringColumn(exact_type, bytes);
            result.exact_row_num = 0;
            result.exact_string_view.reset();
            return ScalarExactDecodeStatus::Exact;
        }
        case VariantPrimitiveType::String:
        {
            UInt32 size = readVariantPOD<UInt32>(ptr, end, "`VARIANT` string size");
            checkVariantStringSize(format_settings, size);
            ensureVariantRemaining(ptr, end, size, "`VARIANT` string payload");
            result.exact_type = getParquetVariantScalarType(primitive_type);
            result.primitive_kind = ScalarExactValue::PrimitiveKind::None;
            result.exact_column.reset();
            result.exact_row_num = 0;
            result.exact_string_view = std::string_view(reinterpret_cast<const char *>(ptr), size);
            ptr += size;
            return ScalarExactDecodeStatus::Exact;
        }
        case VariantPrimitiveType::UUID:
        {
            auto exact_type = getParquetVariantScalarType(primitive_type);
            result.exact_type = exact_type;
            result.primitive_kind = ScalarExactValue::PrimitiveKind::None;
            result.exact_column = makeSingleValueColumn<ColumnUUID>(exact_type, readVariantUUID(ptr, end, "`VARIANT` `UUID`"));
            result.exact_row_num = 0;
            result.exact_string_view.reset();
            return ScalarExactDecodeStatus::Exact;
        }
    }

    return ScalarExactDecodeStatus::Unsupported;
}

const DataTypePtr & getParquetVariantJSONObjectType()
{
    static thread_local DataTypePtr type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);
    return type;
}

DataTypePtr tryBuildExactArrayType(const VectorWithMemoryTracking<DecodedVariantValue> & elements)
{
    DataTypePtr element_type;
    bool has_nulls = false;

    for (const auto & element : elements)
    {
        if (element.value.isNull())
        {
            has_nulls = true;
            continue;
        }

        if (!element.value.exact_type)
            return {};

        if (!element_type)
        {
            element_type = element.value.exact_type;
            continue;
        }

        if (!element_type->equals(*element.value.exact_type))
            return {};
    }

    if (!element_type)
        return {};

    /// No exact type when the element type cannot be inside `Nullable` (e.g. `[[1], null]`); the
    /// array is then materialized through `inferVariantMaterializationType`.
    if (has_nulls)
    {
        element_type = makeVariantExactOutputTypeNullable(element_type);
        if (!element_type)
            return {};
    }

    return make_intrusive<DataTypeArray>(element_type);
}

DataTypePtr tryBuildExactArrayType(const VectorWithMemoryTracking<VariantValue> & elements)
{
    DataTypePtr element_type;
    bool has_nulls = false;

    for (const auto & element : elements)
    {
        if (element.isNull())
        {
            has_nulls = true;
            continue;
        }

        if (!element.exact_type)
            return {};

        if (!element_type)
        {
            element_type = element.exact_type;
            continue;
        }

        if (!element_type->equals(*element.exact_type))
            return {};
    }

    if (!element_type)
        return {};

    /// No exact type when the element type cannot be inside `Nullable` (e.g. `[[1], null]`); the
    /// array is then materialized through `inferVariantMaterializationType`.
    if (has_nulls)
    {
        element_type = makeVariantExactOutputTypeNullable(element_type);
        if (!element_type)
            return {};
    }

    return make_intrusive<DataTypeArray>(element_type);
}

DecodedVariantValue decodeValueImpl(const VariantMetadata & metadata, const UInt8 *& ptr, const UInt8 * end, const FormatSettings & format_settings, size_t depth)
{
    checkVariantReadDepth(format_settings, depth);

    {
        const UInt8 * scalar_ptr = ptr;
        ScalarExactValue exact_value;
        if (tryDecodeScalarExactValueImpl(scalar_ptr, end, exact_value, format_settings) == ScalarExactDecodeStatus::Exact)
        {
            ptr = scalar_ptr;
            return {.value = makeExactScalarValue(std::move(exact_value))};
        }
    }

    ensureVariantRemaining(ptr, end, 1, "`VARIANT` value header");
    UInt8 header = *ptr;
    ++ptr;

    VariantBasicType basic_type = decodeVariantBasicType(header);
    UInt8 value_header = header >> VARIANT_VALUE_HEADER_SHIFT;

    switch (basic_type)
    {
        case VariantBasicType::Primitive:
        {
            auto primitive_type_opt = tryDecodeVariantPrimitiveType(value_header);
            if (!primitive_type_opt)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported `Parquet` `VARIANT` primitive tag: {}", static_cast<UInt32>(value_header));

            VariantPrimitiveType primitive_type = *primitive_type_opt;
            switch (primitive_type)
            {
                case VariantPrimitiveType::Null:
                    return {};
                case VariantPrimitiveType::BooleanTrue:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnUInt8>(exact_type, UInt8(1)), exact_type)};
                }
                case VariantPrimitiveType::BooleanFalse:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnUInt8>(exact_type, UInt8(0)), exact_type)};
                }
                case VariantPrimitiveType::Int8:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnInt8>(exact_type, readVariantPOD<Int8>(ptr, end, "`VARIANT` `INT8`")), exact_type)};
                }
                case VariantPrimitiveType::Int16:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnInt16>(exact_type, readVariantPOD<Int16>(ptr, end, "`VARIANT` `INT16`")), exact_type)};
                }
                case VariantPrimitiveType::Int32:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnInt32>(exact_type, readVariantPOD<Int32>(ptr, end, "`VARIANT` `INT32`")), exact_type)};
                }
                case VariantPrimitiveType::Int64:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnInt64>(exact_type, readVariantPOD<Int64>(ptr, end, "`VARIANT` `INT64`")), exact_type)};
                }
                case VariantPrimitiveType::Float:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnFloat32>(exact_type, readVariantPOD<Float32>(ptr, end, "`VARIANT` `FLOAT`")), exact_type)};
                }
                case VariantPrimitiveType::Double:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnFloat64>(exact_type, readVariantPOD<Float64>(ptr, end, "`VARIANT` `DOUBLE`")), exact_type)};
                }
                case VariantPrimitiveType::Decimal4:
                {
                    UInt8 scale = readVariantPOD<UInt8>(ptr, end, "`VARIANT` `DECIMAL4` scale");
                    return decodeVariantScaledIntegerValue(primitive_type, readVariantPOD<Int32>(ptr, end, "`VARIANT` `DECIMAL4` value"), scale);
                }
                case VariantPrimitiveType::Decimal8:
                {
                    UInt8 scale = readVariantPOD<UInt8>(ptr, end, "`VARIANT` `DECIMAL8` scale");
                    return decodeVariantScaledIntegerValue(primitive_type, readVariantPOD<Int64>(ptr, end, "`VARIANT` `DECIMAL8` value"), scale);
                }
                case VariantPrimitiveType::Decimal16:
                {
                    UInt8 scale = readVariantPOD<UInt8>(ptr, end, "`VARIANT` `DECIMAL16` scale");
                    return decodeVariantScaledIntegerValue(primitive_type, readVariantPOD<Int128>(ptr, end, "`VARIANT` `DECIMAL16` value"), scale);
                }
                case VariantPrimitiveType::Date:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    Int32 value = readVariantPOD<Int32>(ptr, end, "`VARIANT` `DATE`");
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnDate32>(exact_type, value), exact_type)};
                }
                case VariantPrimitiveType::TimestampMicros:
                case VariantPrimitiveType::TimestampNtzMicros:
                case VariantPrimitiveType::TimeNtzMicros:
                case VariantPrimitiveType::TimestampNanos:
                case VariantPrimitiveType::TimestampNtzNanos:
                {
                    const Int64 value = readVariantPOD<Int64>(ptr, end, "`VARIANT` temporal primitive");
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    if (primitive_type == VariantPrimitiveType::TimeNtzMicros)
                        return {.value = makeExactValue(makeSingleValueColumn<ColumnTime64>(exact_type, static_cast<Time64>(value)), exact_type)};

                    return {.value = makeExactValue(makeSingleValueColumn<ColumnDateTime64>(exact_type, static_cast<DateTime64>(value)), exact_type)};
                }
                case VariantPrimitiveType::Binary:
                {
                    UInt32 size = readVariantPOD<UInt32>(ptr, end, "`VARIANT` binary size");
                    checkVariantStringSize(format_settings, size);
                    ensureVariantRemaining(ptr, end, size, "`VARIANT` binary payload");
                    /// Keep the raw bytes, see the same primitive in `tryDecodeScalarExactValueImpl`.
                    std::string_view bytes(reinterpret_cast<const char *>(ptr), size);
                    ptr += size;
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleStringColumn(exact_type, bytes), exact_type)};
                }
                case VariantPrimitiveType::String:
                {
                    UInt32 size = readVariantPOD<UInt32>(ptr, end, "`VARIANT` string size");
                    checkVariantStringSize(format_settings, size);
                    ensureVariantRemaining(ptr, end, size, "`VARIANT` string payload");
                    std::string_view value(reinterpret_cast<const char *>(ptr), size);
                    ptr += size;
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactStringValue(value, exact_type)};
                }
                case VariantPrimitiveType::UUID:
                {
                    auto exact_type = getParquetVariantScalarType(primitive_type);
                    return {.value = makeExactValue(makeSingleValueColumn<ColumnUUID>(exact_type, readVariantUUID(ptr, end, "`VARIANT` `UUID`")), exact_type)};
                }
            }

            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported `Parquet` `VARIANT` primitive tag: {}", static_cast<UInt32>(primitive_type));
        }
        case VariantBasicType::ShortString:
        {
            UInt8 size = value_header;
            checkVariantStringSize(format_settings, size);
            ensureVariantRemaining(ptr, end, size, "`VARIANT` short string payload");
            std::string_view value(reinterpret_cast<const char *>(ptr), size);
            ptr += size;
            auto exact_type = getParquetVariantScalarType(VariantPrimitiveType::String);
            return {.value = makeExactStringValue(value, exact_type)};
        }
        case VariantBasicType::Object:
        {
            size_t field_offset_size = (value_header & VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
            size_t field_id_size = ((value_header >> VARIANT_FIELD_ID_SIZE_MINUS_ONE_SHIFT) & VARIANT_FIELD_ID_SIZE_MINUS_ONE_MASK) + 1;
            bool is_large = ((value_header >> VARIANT_OBJECT_IS_LARGE_SHIFT) & 0x01) != 0;
            UInt64 num_elements = is_large ? readVariantPOD<UInt32>(ptr, end, "`VARIANT` object field count") : readVariantPOD<UInt8>(ptr, end, "`VARIANT` object field count");
            checkVariantObjectFieldCount(format_settings, num_elements);

            const UInt8 * field_ids = ptr;
            size_t field_ids_bytes = checkedVariantByteSize(num_elements, field_id_size, "`object field ids`");
            ensureVariantRemaining(field_ids, end, field_ids_bytes, "`VARIANT` object field ids");
            ptr += field_ids_bytes;

            const UInt8 * field_offsets = ptr;
            size_t field_offsets_bytes = checkedVariantByteSizeWithSentinel(num_elements, field_offset_size, "`object field offsets`");
            ensureVariantRemaining(field_offsets, end, field_offsets_bytes, "`VARIANT` object field offsets");
            ptr += field_offsets_bytes;

            const UInt8 * values = ptr;
            const UInt8 * field_ids_ptr = field_ids;
            auto child_ranges = readVariantObjectChildRanges(
                field_offsets, field_offsets_bytes, field_offset_size, num_elements, static_cast<UInt64>(end - values));

            MapWithMemoryTracking<String, VariantValue> object;
            UnorderedSetWithMemoryTracking<UInt64> seen_field_ids;
            seen_field_ids.reserve(static_cast<size_t>(num_elements));
            for (UInt64 i = 0; i < num_elements; ++i)
            {
                UInt64 field_id = readVariantLittleEndianVariable(field_ids_ptr, field_ids + field_ids_bytes, field_id_size, "`VARIANT` object field id");
                if (field_id >= metadata.strings.size())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid object child metadata");
                checkUniqueObjectFieldId(metadata, seen_field_ids, field_id);

                const auto [child_begin, child_end] = child_ranges.ranges[i];
                const UInt8 * child_ptr = values + child_begin;
                auto child = decodeValueImpl(metadata, child_ptr, values + child_end, format_settings, depth + 1);
                if (child_ptr != values + child_end)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid object child size");

                object.emplace(String(metadata.strings[field_id]), std::move(child.value));
            }

            ptr = values + child_ranges.total_size;
            return {.value = makeObjectValue(std::move(object), getParquetVariantJSONObjectType())};
        }
        case VariantBasicType::Array:
        {
            size_t field_offset_size = (value_header & VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
            bool is_large = ((value_header >> VARIANT_ARRAY_IS_LARGE_SHIFT) & 0x01) != 0;
            UInt64 num_elements = is_large ? readVariantPOD<UInt32>(ptr, end, "`VARIANT` array element count") : readVariantPOD<UInt8>(ptr, end, "`VARIANT` array element count");
            checkVariantArraySize(format_settings, num_elements);

            const UInt8 * field_offsets = ptr;
            size_t field_offsets_bytes = checkedVariantByteSizeWithSentinel(num_elements, field_offset_size, "`array offsets`");
            ensureVariantRemaining(field_offsets, end, field_offsets_bytes, "`VARIANT` array offsets");
            ptr += field_offsets_bytes;

            const UInt8 * values = ptr;
            auto child_ranges = readVariantObjectChildRanges(
                field_offsets, field_offsets_bytes, field_offset_size, num_elements, static_cast<UInt64>(end - values));

            VectorWithMemoryTracking<VariantValue> array;
            array.reserve(static_cast<size_t>(num_elements));
            VectorWithMemoryTracking<DecodedVariantValue> elements;
            elements.reserve(static_cast<size_t>(num_elements));
            for (const auto & [child_begin, child_end] : child_ranges.ranges)
            {
                const UInt8 * child_ptr = values + child_begin;
                auto child = decodeValueImpl(metadata, child_ptr, values + child_end, format_settings, depth + 1);
                if (child_ptr != values + child_end)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid array child size");
                array.emplace_back(child.value);
                elements.push_back(std::move(child));
            }

            ptr = values + child_ranges.total_size;
            return {.value = makeArrayValue(std::move(array), tryBuildExactArrayType(elements))};
        }
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: unexpected basic type tag");
}

void writeVariantValueAsJSON(const VariantValue & value, WriteBuffer & out, const FormatSettings & format_settings, size_t depth);

std::optional<VariantValue> extractSubcolumnValueImpl(const VariantValue & value, const ParsedVariantPath & path, const FormatSettings & format_settings, size_t depth, size_t step_idx)
{
    checkVariantReadDepth(format_settings, depth);

    if (step_idx >= path.steps.size())
        return value;

    const auto & step = path.steps[step_idx];
    const bool has_nested_path = hasNestedPathComponent(path, step_idx);

    /// Object keys are matched by the unescaped path component: a literal key `a.b` is the path `a%2Eb`,
    /// while the path `a.b` is the key `b` inside the key `a`.
    auto extract_from_object_like = [&](const auto & fields) -> std::optional<VariantValue>
    {
        for (const auto & [field_name, child] : fields)
        {
            if (field_name != step.key)
                continue;

            if (!has_nested_path)
                return child;

            return extractSubcolumnValueImpl(child, path, format_settings, depth + 1, step_idx + 1);
        }

        return std::nullopt;
    };

    if (value.isObject())
        return extract_from_object_like(value.object_fields);

    if (value.isTuple())
        return extract_from_object_like(value.tuple_elements);

    if (value.isArray())
    {
        VectorWithMemoryTracking<VariantValue> projected_elements;
        projected_elements.reserve(value.array_elements.size());
        for (const auto & element : value.array_elements)
        {
            auto projected_element = extractSubcolumnValueImpl(element, path, format_settings, depth + 1, step_idx);
            projected_elements.emplace_back(projected_element ? std::move(*projected_element) : VariantValue {});
        }

        DataTypePtr exact_array_type = tryBuildExactArrayType(projected_elements);
        return makeArrayValue(std::move(projected_elements), std::move(exact_array_type));
    }

    return std::nullopt;
}

void writeVariantValueAsJSON(const VariantValue & value, WriteBuffer & out, const FormatSettings & format_settings, size_t depth)
{
    checkVariantReadDepth(format_settings, depth);

    switch (value.kind)
    {
        case VariantValue::Kind::Null:
            writeCString("null", out);
            return;
        case VariantValue::Kind::ExactValue:
            if (!value.exact_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot serialize `Parquet` `VARIANT` exact value without payload");

            if (value.exact_string_view.has_value())
            {
                writeJSONString(*value.exact_string_view, out, format_settings);
                return;
            }

            if (variantValueHasPrimitivePOD(value))
            {
                auto materialized = materializeScalarPrimitivePOD(value.exact_primitive_kind, value.exact_primitive_bits, value.exact_type);
                value.exact_type->getDefaultSerialization()->serializeTextJSON(*materialized, 0, out, format_settings);
                return;
            }

            if (!value.exact_column)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot serialize `Parquet` `VARIANT` exact value without payload");

            value.exact_type->getDefaultSerialization()->serializeTextJSON(*value.exact_column, value.exact_row_num, out, format_settings);
            return;
        case VariantValue::Kind::Array:
            writeChar('[', out);
            for (size_t i = 0; i < value.array_elements.size(); ++i)
            {
                if (i != 0)
                    writeChar(',', out);
                writeVariantValueAsJSON(value.array_elements[i], out, format_settings, depth + 1);
            }
            writeChar(']', out);
            return;
        case VariantValue::Kind::Object:
            writeChar('{', out);
            for (auto it = value.object_fields.begin(); it != value.object_fields.end(); ++it)
            {
                if (it != value.object_fields.begin())
                    writeChar(',', out);
                writeJSONString(it->first, out, format_settings);
                writeChar(':', out);
                writeVariantValueAsJSON(it->second, out, format_settings, depth + 1);
            }
            writeChar('}', out);
            return;
        case VariantValue::Kind::Tuple:
            writeChar('{', out);
            for (size_t i = 0; i < value.tuple_elements.size(); ++i)
            {
                if (i != 0)
                    writeChar(',', out);
                writeJSONString(value.tuple_elements[i].first, out, format_settings);
                writeChar(':', out);
                writeVariantValueAsJSON(value.tuple_elements[i].second, out, format_settings, depth + 1);
            }
            writeChar('}', out);
            return;
    }
}

MutableColumnPtr materializeVariantValueColumnImpl(const VariantValue & value, const DataTypePtr & type, const FormatSettings & format_settings, size_t depth);

MutableColumnPtr materializeSingleExactValueColumn(const VariantValue & value)
{
    if (!value.exact_type)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot materialize `Parquet` `VARIANT` exact value without payload");

    if (variantValueHasPrimitivePOD(value))
    {
        auto column = value.exact_type->createColumn();
        insertPrimitivePODIntoColumn(*column, value);
        return column;
    }

    auto column = value.exact_type->createColumn();
    if (value.exact_column)
    {
        column->insertFrom(*value.exact_column, value.exact_row_num);
        return column;
    }

    if (value.exact_string_view.has_value())
    {
        assert_cast<ColumnString &>(*column).insertData(value.exact_string_view->data(), value.exact_string_view->size());
        return column;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot materialize `Parquet` `VARIANT` exact value without payload");
}

/// The `SKIP` and `SKIP REGEXP` rules of a requested `JSON` type, checked the same way as `JSON` parsing does.
class JSONPathsToSkip
{
public:
    JSONPathsToSkip(const DataTypeObject & object_type, const FormatSettings & format_settings)
        : paths_to_skip(object_type.getPathsToSkip())
        , use_partial_match(format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp)
    {
    }

    [[nodiscard]] bool empty() const { return !paths_to_skip || (paths_to_skip->getPaths().empty() && paths_to_skip->getRegexps().empty()); }

    /// Called for every prefix of a path on the way down, so a skipped prefix skips the nested paths too.
    [[nodiscard]] bool shouldSkip(const String & path) const
    {
        return paths_to_skip && paths_to_skip->shouldSkip(path, use_partial_match);
    }

private:
    DataTypeObject::PathsToSkipPtr paths_to_skip;
    bool use_partial_match;
};

bool tryInsertObjectLikeValueIntoTypedColumn(
    IColumn & column,
    const DataTypeObject & object_type,
    const VariantValue & value,
    const FormatSettings & format_settings,
    size_t depth)
{
    if (!value.isObjectLike())
        return false;

    auto & object_column = assert_cast<ColumnObject &>(column);
    const size_t row_start_size = object_column.size();
    const auto & typed_paths = object_type.getTypedPaths();
    const JSONPathsToSkip paths_to_skip(object_type, format_settings);

    /// Like `JSONExtractTree`, a dot inside a key is escaped only with `json_type_escape_dots_in_keys`.
    const bool escape_dots_in_json_keys = format_settings.json.json_type_escape_dots_in_keys;
    auto append_key = [escape_dots_in_json_keys](std::string_view current_path, std::string_view key, bool is_root)
    {
        String path(current_path);
        if (!is_root)
            path.push_back('.');
        if (escape_dots_in_json_keys)
            escapeDotInJSONKey(path, key);
        else
            path += key;
        return path;
    };

    /// Paths in shared data must be sorted in each row, but the walk visits keys in the order of the
    /// object keys, which differs from the order of the flattened escaped paths (`a-` < `a.z`).
    VectorWithMemoryTracking<std::pair<String, MutableColumnPtr>> shared_data_entries;

    /// Without `json_type_escape_dots_in_keys` a key with a dot is not escaped, so the key `a.b` and the key `b`
    /// inside the key `a` are the same path. Like `JSON` parsing, such a duplicate path is skipped with
    /// `type_json_skip_duplicated_paths`, and is an error otherwise. With escaped keys, every path is unique.
    UnorderedSetWithMemoryTracking<String> inserted_paths;
    auto claim_path = [&](const String & path)
    {
        if (escape_dots_in_json_keys || inserted_paths.insert(path).second)
            return true;
        if (format_settings.json.type_json_skip_duplicated_paths)
            return false;
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Cannot insert data into JSON column: Duplicate path found while reading `Parquet` `VARIANT`: {}. "
            "You can enable setting `type_json_skip_duplicated_paths` to skip duplicated paths during insert "
            "or setting `json_type_escape_dots_in_keys` to keep keys with dots separate from nested objects",
            path);
    };

    /// Inserts the value of a `Dynamic` column at `row` into the dynamic path `path`, or into shared data.
    auto insert_dynamic_value = [&](const String & path, ColumnPtr dynamic_value_column, size_t row)
    {
        if (!claim_path(path))
            return;

        const auto & dynamic_value = assert_cast<const ColumnDynamic &>(*dynamic_value_column);
        if (auto dynamic_it = object_column.getDynamicPathsPtrs().find(path); dynamic_it != object_column.getDynamicPathsPtrs().end())
        {
            dynamic_it->second->insertFrom(dynamic_value, row);
            return;
        }

        if (auto * new_dynamic_path = object_column.tryToAddNewDynamicPath(path))
        {
            new_dynamic_path->insertFrom(dynamic_value, row);
            return;
        }

        auto single_value = dynamic_value.cloneEmpty();
        single_value->insertFrom(dynamic_value, row);
        shared_data_entries.emplace_back(path, std::move(single_value));
    };

    std::function<void(const VariantValue &, const String &, size_t, bool)> append_paths;
    append_paths = [&](const VariantValue & current_value, const String & current_path, size_t current_depth, bool is_root)
    {
        checkVariantReadDepth(format_settings, current_depth);

        if (!is_root)
        {
            if (!paths_to_skip.empty() && paths_to_skip.shouldSkip(current_path))
                return;

            /// A declared path takes the whole value, even an object, like in `JSON` parsing.
            if (auto typed_it = typed_paths.find(current_path); typed_it != typed_paths.end())
            {
                if (!claim_path(current_path))
                    return;
                auto value_column = materializeVariantValueColumnImpl(current_value, typed_it->second, format_settings, current_depth);
                object_column.getTypedPaths().at(current_path)->insertFrom(*value_column, 0);
                return;
            }
        }

        if (current_value.isObject())
        {
            for (const auto & [key, child] : current_value.object_fields)
                append_paths(child, append_key(current_path, key, is_root), current_depth + 1, false);
            return;
        }

        if (current_value.isTuple())
        {
            for (const auto & [key, child] : current_value.tuple_elements)
                append_paths(child, append_key(current_path, key, is_root), current_depth + 1, false);
            return;
        }

        /// A shredded object is reconstructed as a `JSON` value. Its paths are paths of this object under
        /// `current_path`, not a `JSON` value stored in one path, otherwise `j.a.b` of `{"a":{"b":1}}` is not found.
        if (current_value.isExactValue() && current_value.exact_column && current_value.exact_type
            && !current_value.exact_string_view.has_value())
        {
            if (const auto * nested_object_type = typeid_cast<const DataTypeObject *>(current_value.exact_type.get()))
            {
                const auto & nested_object = assert_cast<const ColumnObject &>(*current_value.exact_column);
                const auto & nested_typed_paths = nested_object_type->getTypedPaths();
                const DataTypePtr nested_dynamic_type = nested_object_type->getDynamicType();
                const String path_prefix = is_root ? String{} : current_path + ".";

                /// The value of a nested path as a value of its own type: a `Dynamic` value is unwrapped.
                auto make_nested_leaf_value = [&](const ColumnObject::SortedPathsIterator::PathInfo & info) -> VariantValue
                {
                    if (info.type == ColumnObject::SortedPathsIterator::PathType::TYPED)
                        return makeExactValue(info.column, nested_typed_paths.at(String(info.path)), info.row);

                    const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*info.column);
                    if (dynamic_column.isNullAt(info.row))
                        return VariantValue{};
                    auto value_type = dynamic_column.getTypeAt(info.row);
                    auto value_column = castColumn({info.column->cut(info.row, 1), nested_dynamic_type, "__parquet_variant_value"}, value_type)
                                            ->convertToFullColumnIfConst();
                    return makeExactValue(std::move(value_column), std::move(value_type), 0);
                };

                /// The flattened paths of the nested object skip their intermediate objects, e.g. `a.b.c` skips `a.b`.
                /// A skipped intermediate path skips the nested paths, and a declared intermediate path takes the
                /// whole object, so the nested paths under it are collected into an object value for it.
                MapWithMemoryTracking<String, VariantValue> declared_intermediate_values;

                for (ColumnObject::SortedPathsIterator it(
                         nested_object, current_value.exact_row_num, format_settings.json.type_json_skip_null_typed_paths);
                     !it.end();
                     it.next())
                {
                    const auto info = it.getCurrentPathInfo();
                    String child_path = path_prefix + String(info.path);

                    bool skip_path = false;
                    const String * declared_intermediate_path = nullptr;
                    /// Every dot of a flattened path separates two keys (a dot inside a key is `%2E` when escaped).
                    for (size_t dot_pos = info.path.find('.'); dot_pos != std::string_view::npos; dot_pos = info.path.find('.', dot_pos + 1))
                    {
                        String intermediate_path = path_prefix + String(info.path.substr(0, dot_pos));
                        if (!paths_to_skip.empty() && paths_to_skip.shouldSkip(intermediate_path))
                        {
                            skip_path = true;
                            break;
                        }
                        if (auto typed_it = typed_paths.find(intermediate_path); typed_it != typed_paths.end())
                        {
                            declared_intermediate_path = &typed_it->first;
                            break;
                        }
                    }

                    if (skip_path)
                        continue;

                    if (declared_intermediate_path)
                    {
                        auto & object_value = declared_intermediate_values[*declared_intermediate_path];
                        object_value.kind = VariantValue::Kind::Object;
                        VariantValue * node = &object_value;
                        std::string_view rest = std::string_view(child_path).substr(declared_intermediate_path->size() + 1);
                        for (size_t dot_pos = rest.find('.'); dot_pos != std::string_view::npos; dot_pos = rest.find('.'))
                        {
                            auto & child = node->object_fields[unescapeVariantJSONPathComponent(rest.substr(0, dot_pos), escape_dots_in_json_keys)];
                            if (!child.isObject())
                            {
                                child.clear();
                                child.kind = VariantValue::Kind::Object;
                            }
                            node = &child;
                            rest = rest.substr(dot_pos + 1);
                        }
                        node->object_fields[unescapeVariantJSONPathComponent(rest, escape_dots_in_json_keys)] = make_nested_leaf_value(info);
                        continue;
                    }

                    if (info.type == ColumnObject::SortedPathsIterator::PathType::TYPED)
                    {
                        append_paths(
                            makeExactValue(info.column, nested_typed_paths.at(String(info.path)), info.row),
                            child_path,
                            current_depth + 1,
                            false);
                        continue;
                    }

                    /// The value of a dynamic path or of shared data is a `Dynamic` value.
                    checkVariantReadDepth(format_settings, current_depth + 1);
                    if (!paths_to_skip.empty() && paths_to_skip.shouldSkip(child_path))
                        continue;
                    if (auto typed_it = typed_paths.find(child_path); typed_it != typed_paths.end())
                    {
                        if (!claim_path(child_path))
                            continue;
                        auto single_value = info.column->cut(info.row, 1);
                        auto casted = castColumn({single_value, nested_dynamic_type, "__parquet_variant_value"}, typed_it->second);
                        object_column.getTypedPaths().at(child_path)->insertFrom(*casted->convertToFullColumnIfConst(), 0);
                        continue;
                    }
                    insert_dynamic_value(child_path, info.column, info.row);
                }

                for (const auto & [declared_path, object_value] : declared_intermediate_values)
                    append_paths(object_value, declared_path, current_depth + 1, false);
                return;
            }
        }

        auto dynamic_value_column = materializeVariantValueColumnImpl(current_value, object_type.getDynamicType(), format_settings, current_depth);
        insert_dynamic_value(current_path, std::move(dynamic_value_column), 0);
    };

    append_paths(value, String {}, depth, true);

    std::sort(
        shared_data_entries.begin(),
        shared_data_entries.end(),
        [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; });

    auto [shared_data_paths, shared_data_values] = object_column.getSharedDataPathsAndValues();
    for (const auto & [path, dynamic_value_column] : shared_data_entries)
        ColumnObject::serializePathAndValueIntoSharedData(
            shared_data_paths, shared_data_values, path, assert_cast<const ColumnDynamic &>(*dynamic_value_column), 0);
    object_column.getSharedDataOffsets().push_back(shared_data_paths->size());

    for (auto & [_, subcolumn] : object_column.getTypedPaths())
    {
        if (subcolumn->size() == row_start_size)
            subcolumn->insertDefault();
    }

    for (auto & [_, subcolumn] : object_column.getDynamicPathsPtrs())
    {
        if (subcolumn->size() == row_start_size)
            subcolumn->insertDefault();
    }

    return true;
}

/// `VARIANT` has no unsigned integer primitives, and the integer primitives of all widths are one logical
/// type: the writer stores `UInt8`, `UInt16` and `UInt32` as the next wider signed primitive (`INT16`,
/// `INT32`, `INT64`), `UInt64` up to the `Int64` range as `INT64`, and an untyped residual integer may
/// use the narrowest signed primitive that holds it. When the `Variant` carrier has no arm of the stored
/// signed type, put the value into an integer arm that holds it: first the only arm that the writer
/// stores as the stored type (`UInt8` for `INT16`), then a wider signed arm, then another unsigned arm.
std::optional<std::pair<ColumnVariant::Discriminator, ColumnPtr>> tryCastToIntegerVariantArm(
    const DataTypeVariant & variant_type, const DataTypePtr & source_type, const ColumnPtr & source_column)
{
    const auto source_type_id = source_type->getTypeId();
    if (source_type_id != TypeIndex::Int8 && source_type_id != TypeIndex::Int16 && source_type_id != TypeIndex::Int32 && source_type_id != TypeIndex::Int64)
        return std::nullopt;

    auto try_cast_to_arm = [&](ColumnVariant::Discriminator discr) -> std::optional<std::pair<ColumnVariant::Discriminator, ColumnPtr>>
    {
        const auto & arm_type = variant_type.getVariant(discr);
        auto casted = castColumnAccurateOrNull({source_column, source_type, "__parquet_variant_value"}, arm_type);
        const auto & nullable_casted = assert_cast<const ColumnNullable &>(*casted);
        if (nullable_casted.isNullAt(0))
            return std::nullopt;
        return std::make_pair(discr, nullable_casted.getNestedColumnPtr());
    };

    /// The member the value was written from, e.g. `UInt8` of `Variant(UInt8, Int32)` for a stored `INT16`.
    if (auto member = tryGetVariantMemberOfWrittenType(variant_type, source_type->getName()))
    {
        const auto member_type_id = variant_type.getVariant(*member)->getTypeId();
        if (member_type_id == TypeIndex::UInt8 || member_type_id == TypeIndex::UInt16 || member_type_id == TypeIndex::UInt32
            || member_type_id == TypeIndex::UInt64)
        {
            if (auto arm = try_cast_to_arm(static_cast<ColumnVariant::Discriminator>(*member)))
                return arm;
        }
    }

    /// Pairs of an arm type name and its width when it is signed (0 for the unsigned arms).
    static constexpr std::pair<std::string_view, size_t> candidates[] = {
        {"Int16", 2}, {"Int32", 4}, {"Int64", 8}, {"UInt8", 0}, {"UInt16", 0}, {"UInt32", 0}, {"UInt64", 0}};

    const size_t source_width = source_type->getSizeOfValueInMemory();
    for (const auto & [candidate_name, signed_width] : candidates)
    {
        /// Only a wider signed arm: an arm of the same signed type is found by name before this.
        if (signed_width != 0 && signed_width <= source_width)
            continue;

        auto discr = variant_type.tryGetVariantDiscriminator(String(candidate_name));
        if (!discr)
            continue;

        if (auto arm = try_cast_to_arm(*discr))
            return arm;
    }

    return std::nullopt;
}

/// With `output_format_parquet_enum_as_byte_array = 0` the writer stores an `Enum8` or `Enum16` member of a `Variant`
/// as its underlying integer (a shredded `INT8`/`INT16` or a residual integer primitive), so the value is read back as
/// an integer. When no integer arm took it, put it into the only enum arm that has this value.
template <typename EnumType>
bool enumHasIntegerValue(const IDataType & type, Int64 value)
{
    using FieldType = typename EnumType::FieldType;
    if (value < std::numeric_limits<FieldType>::min() || value > std::numeric_limits<FieldType>::max())
        return false;
    return assert_cast<const EnumType &>(type).hasValue(static_cast<FieldType>(value));
}

std::optional<std::pair<ColumnVariant::Discriminator, ColumnPtr>> tryCastToEnumVariantArm(
    const DataTypeVariant & variant_type, const DataTypePtr & source_type, const ColumnPtr & source_column)
{
    const auto source_type_id = source_type->getTypeId();
    if (source_type_id != TypeIndex::Int8 && source_type_id != TypeIndex::Int16 && source_type_id != TypeIndex::Int32 && source_type_id != TypeIndex::Int64)
        return std::nullopt;

    const Int64 value = source_column->getInt(0);
    std::optional<size_t> enum_member;
    const auto & members = variant_type.getVariants();
    for (size_t i = 0; i < members.size(); ++i)
    {
        const auto member_type_id = members[i]->getTypeId();
        const bool has_value = (member_type_id == TypeIndex::Enum8 && enumHasIntegerValue<DataTypeEnum8>(*members[i], value))
            || (member_type_id == TypeIndex::Enum16 && enumHasIntegerValue<DataTypeEnum16>(*members[i], value));
        if (!has_value)
            continue;
        /// Ambiguous: the value cannot be attributed to one of the enum members.
        if (enum_member)
            return std::nullopt;
        enum_member = i;
    }

    if (!enum_member)
        return std::nullopt;

    ColumnPtr casted = castColumnAccurate({source_column, source_type, "__parquet_variant_value"}, members[*enum_member])->convertToFullColumnIfConst();
    return std::make_pair(static_cast<ColumnVariant::Discriminator>(*enum_member), std::move(casted));
}

/// A shredded `Enum8` member is stored as an `INT8` and an `Enum16` member as an `INT16` (with
/// `output_format_parquet_enum_as_byte_array = 0`). When the `Variant` carrier has no arm of the stored type (it is
/// found by name before this), the value was written from the enum member of this width, not from a wider integer
/// member, which is stored as its own type. Not when an unsigned member is stored as the same type (`UInt8` as
/// `INT16`): then the integer arms decide, as before.
std::optional<std::pair<ColumnVariant::Discriminator, ColumnPtr>> tryCastToEnumVariantArmOfStoredWidth(
    const DataTypeVariant & variant_type, const DataTypePtr & source_type, const ColumnPtr & source_column)
{
    const auto source_type_id = source_type->getTypeId();
    TypeIndex enum_type_id = TypeIndex::Nothing;
    if (source_type_id == TypeIndex::Int8)
        enum_type_id = TypeIndex::Enum8;
    else if (source_type_id == TypeIndex::Int16)
        enum_type_id = TypeIndex::Enum16;
    else
        return std::nullopt;

    if (auto member = tryGetVariantMemberOfWrittenType(variant_type, source_type->getName()))
    {
        const auto member_type_id = variant_type.getVariant(*member)->getTypeId();
        if (member_type_id == TypeIndex::UInt8 || member_type_id == TypeIndex::UInt16 || member_type_id == TypeIndex::UInt32
            || member_type_id == TypeIndex::UInt64)
            return std::nullopt;
    }

    const Int64 value = source_column->getInt(0);
    std::optional<size_t> enum_member;
    const auto & members = variant_type.getVariants();
    for (size_t i = 0; i < members.size(); ++i)
    {
        if (members[i]->getTypeId() != enum_type_id)
            continue;
        const bool has_value = enum_type_id == TypeIndex::Enum8 ? enumHasIntegerValue<DataTypeEnum8>(*members[i], value)
                                                                : enumHasIntegerValue<DataTypeEnum16>(*members[i], value);
        if (!has_value)
            continue;
        /// Ambiguous: the value cannot be attributed to one of the enum members.
        if (enum_member)
            return std::nullopt;
        enum_member = i;
    }

    if (!enum_member)
        return std::nullopt;

    ColumnPtr casted = castColumnAccurate({source_column, source_type, "__parquet_variant_value"}, members[*enum_member])->convertToFullColumnIfConst();
    return std::make_pair(static_cast<ColumnVariant::Discriminator>(*enum_member), std::move(casted));
}

/// `VARIANT` has one primitive per family of temporal and decimal types, so a value read back has the type of
/// the primitive, not the type it was written from: a `Date` is read as `Date32`, a `DateTime` as
/// `DateTime64(6, 'UTC')`, a `Decimal(P, S)` with the carrier width of its primitive. When the `Variant` carrier
/// has no arm of the read type, put the value into an arm of the same family that holds it exactly: the value
/// cast to the arm and back must be equal to it. Date arms are preferred for a date, as it has no time part.
std::optional<std::pair<ColumnVariant::Discriminator, ColumnPtr>> tryCastToLosslessVariantArm(
    const DataTypeVariant & variant_type, const DataTypePtr & source_type, const ColumnPtr & source_column)
{
    const WhichDataType source(*source_type);
    auto is_candidate = [&](const IDataType & arm_type, size_t pass)
    {
        const WhichDataType arm(arm_type);
        if (source.isDateOrDate32())
            return pass == 0 ? arm.isDateOrDate32() : arm.isDateTimeOrDateTime64();
        if (source.isDateTimeOrDateTime64())
            return pass == 0 && arm.isDateTimeOrDateTime64();
        if (source.isDecimal())
            return pass == 0 && arm.isDecimal();
        if (source.isTime() || source.isTime64())
            return pass == 0 && (arm.isTime() || arm.isTime64());
        return false;
    };

    const auto & variants = variant_type.getVariants();
    for (size_t pass = 0; pass < 2; ++pass)
    {
        for (size_t discr = 0; discr < variants.size(); ++discr)
        {
            const DataTypePtr & arm_type = variants[discr];
            if (!is_candidate(*arm_type, pass))
                continue;

            auto casted = castColumnAccurateOrNull({source_column, source_type, "__parquet_variant_value"}, arm_type);
            const auto & nullable_casted = assert_cast<const ColumnNullable &>(*casted);
            if (nullable_casted.isNullAt(0))
                continue;

            ColumnPtr arm_column = nullable_casted.getNestedColumnPtr();
            ColumnPtr round_trip = castColumn({arm_column, arm_type, "__parquet_variant_value"}, source_type)->convertToFullColumnIfConst();
            if (round_trip->compareAt(0, 0, *source_column, 1) != 0)
                continue;

            return std::make_pair(static_cast<ColumnVariant::Discriminator>(discr), arm_column);
        }
    }

    return std::nullopt;
}

/// The elements of an array read back have the types of their primitives as well (e.g. a `UInt8` is read as
/// `Int16`), so an array does not match the arm it was written from by name. When the `Variant` carrier has
/// exactly one array arm, put the array into it if the elements hold their values exactly: the cast is accurate
/// (it throws for a value out of the range of the element type), and the array cast back must be equal to it.
std::optional<std::pair<ColumnVariant::Discriminator, ColumnPtr>> tryCastToLosslessVariantArrayArm(
    const DataTypeVariant & variant_type, const DataTypePtr & source_type, const ColumnPtr & source_column)
{
    if (!isArray(source_type))
        return std::nullopt;

    std::optional<ColumnVariant::Discriminator> array_arm;
    const auto & variants = variant_type.getVariants();
    for (size_t discr = 0; discr < variants.size(); ++discr)
    {
        if (!isArray(variants[discr]))
            continue;
        if (array_arm)
            return std::nullopt;
        array_arm = static_cast<ColumnVariant::Discriminator>(discr);
    }
    if (!array_arm)
        return std::nullopt;

    const DataTypePtr & arm_type = variants[*array_arm];
    ColumnPtr arm_column = castColumnAccurate({source_column, source_type, "__parquet_variant_value"}, arm_type)->convertToFullColumnIfConst();
    ColumnPtr round_trip = castColumn({arm_column, arm_type, "__parquet_variant_value"}, source_type)->convertToFullColumnIfConst();
    if (round_trip->compareAt(0, 0, *source_column, 1) != 0)
        return std::nullopt;

    return std::make_pair(*array_arm, arm_column);
}

/// `depth` counts the containers around the value, like the writer and `decodeValueImpl` do: an element of an
/// array or of a tuple, and every key of an object, is one level deeper. Wrapper types (`Nullable`,
/// `LowCardinality`, `Dynamic`, `Variant`) do not add a level, so a value that is written under `max_parser_depth`
/// can be read back under the same limit.
void insertVariantValueIntoTypedColumn(
    IColumn & column,
    const DataTypePtr & type,
    const VariantValue & value,
    const FormatSettings & format_settings,
    size_t depth)
{
    checkVariantReadDepth(format_settings, depth);

    if (value.isNull())
    {
        column.insertDefault();
        return;
    }

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(column);
        insertVariantValueIntoTypedColumn(nullable_column.getNestedColumn(), nullable_type->getNestedType(), value, format_settings, depth);
        nullable_column.getNullMapData().push_back(UInt8(0));
        return;
    }

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
    {
        auto materialized = materializeVariantValueColumnImpl(value, low_cardinality_type->getDictionaryType(), format_settings, depth);
        auto casted = castColumn({std::move(materialized), low_cardinality_type->getDictionaryType(), "__parquet_variant_exact_value"}, type);
        column.insertFrom(*casted->convertToFullColumnIfConst(), 0);
        return;
    }

    if (typeid_cast<const DataTypeDynamic *>(type.get()))
    {
        auto & dynamic_column = assert_cast<ColumnDynamic &>(column);

        if (value.exact_type && !value.exact_string_view.has_value() && variantValueHasPrimitivePOD(value))
        {
            auto materialized = materializeSingleExactValueColumn(value);
            dynamic_column.insertTypedValueFrom(*materialized, value.exact_type, 0);
            return;
        }

        if (value.exact_type && !value.exact_string_view.has_value() && value.exact_column)
        {
            dynamic_column.insertTypedValueFrom(*value.exact_column, value.exact_type, value.exact_row_num);
            return;
        }

        auto source_type = value.exact_type ? value.exact_type : inferVariantMaterializationType(value, format_settings, depth);
        auto source_column = materializeVariantValueColumnImpl(value, source_type, format_settings, depth);
        dynamic_column.insertTypedValueFrom(*source_column, source_type, 0);
        return;
    }

    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(type.get()))
    {
        auto source_type = value.exact_type ? value.exact_type : inferVariantMaterializationType(value, format_settings, depth);
        if (auto discr = variant_type->tryGetVariantDiscriminator(source_type->getName()))
        {
            auto & variant_column = assert_cast<ColumnVariant &>(column);
            if (value.exact_type && !value.exact_string_view.has_value() && variantValueHasPrimitivePOD(value) && source_type->equals(*value.exact_type))
            {
                auto materialized = materializeSingleExactValueColumn(value);
                variant_column.insertIntoVariantFrom(*discr, *materialized, 0);
                return;
            }

            if (value.exact_type && !value.exact_string_view.has_value() && value.exact_column && source_type->equals(*value.exact_type))
            {
                variant_column.insertIntoVariantFrom(*discr, *value.exact_column, value.exact_row_num);
                return;
            }

            auto source_column = materializeVariantValueColumnImpl(value, source_type, format_settings, depth);
            variant_column.insertIntoVariantFrom(*discr, *source_column, 0);
            return;
        }

        ColumnPtr source_column = materializeVariantValueColumnImpl(value, source_type, format_settings, depth);
        if (auto enum_arm = tryCastToEnumVariantArmOfStoredWidth(*variant_type, source_type, source_column))
        {
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(enum_arm->first, *enum_arm->second, 0);
            return;
        }

        if (auto integer_arm = tryCastToIntegerVariantArm(*variant_type, source_type, source_column))
        {
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(integer_arm->first, *integer_arm->second, 0);
            return;
        }

        if (auto lossless_arm = tryCastToLosslessVariantArm(*variant_type, source_type, source_column))
        {
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(lossless_arm->first, *lossless_arm->second, 0);
            return;
        }

        if (auto array_arm = tryCastToLosslessVariantArrayArm(*variant_type, source_type, source_column))
        {
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(array_arm->first, *array_arm->second, 0);
            return;
        }

        if (auto enum_arm = tryCastToEnumVariantArm(*variant_type, source_type, source_column))
        {
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(enum_arm->first, *enum_arm->second, 0);
            return;
        }

        /// A member the writer encodes as another type, e.g. an enum written as its name `String`.
        if (auto member = tryGetVariantMemberOfWrittenType(*variant_type, source_type->getName()))
        {
            ColumnPtr member_column = castColumnAccurate(
                {source_column, source_type, "__parquet_variant_value"}, variant_type->getVariant(*member))->convertToFullColumnIfConst();
            assert_cast<ColumnVariant &>(column).insertIntoVariantFrom(static_cast<ColumnVariant::Discriminator>(*member), *member_column, 0);
            return;
        }

        auto casted = castColumn({source_column, source_type, "__parquet_variant_value"}, type);
        column.insertFrom(*casted->convertToFullColumnIfConst(), 0);
        return;
    }

    if (value.isExactValue())
    {
        if (!value.exact_type)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot materialize `Parquet` `VARIANT` exact value without payload");

        if (value.exact_string_view.has_value())
        {
            if (value.exact_type->equals(*type))
            {
                assert_cast<ColumnString &>(column).insertData(value.exact_string_view->data(), value.exact_string_view->size());
                return;
            }

            auto casted = castColumn({materializeSingleExactValueColumn(value), value.exact_type, "__parquet_variant_exact_value"}, type);
            column.insertFrom(*casted->convertToFullColumnIfConst(), 0);
            return;
        }

        if (value.exact_type->equals(*type))
        {
            if (variantValueHasPrimitivePOD(value))
                insertPrimitivePODIntoColumn(column, value);
            else
                column.insertFrom(*value.exact_column, value.exact_row_num);
            return;
        }

        /// A reconstructed value holding objects or `Dynamic` values (e.g. `JSON`, `Array(JSON)`, `Array(Dynamic)`) read
        /// into a declared path of a requested `JSON` type, e.g. `Tuple`, `Map` or `Array(Tuple(...))`: there is no `CAST`
        /// from `JSON` to `Tuple`, and none between arrays of different dimensions, so parse the value as `JSON` text,
        /// the same as `JSON` parsing does for a declared path.
        if (value.exact_type->hasDynamicSubcolumns() && !isObject(type) && !isDynamic(type))
        {
            String json;
            {
                WriteBufferFromString buffer(json);
                writeVariantValueAsJSON(value, buffer, format_settings, depth + 1);
                buffer.finalize();
            }
            ReadBufferFromString buffer(json);
            type->getDefaultSerialization()->deserializeTextJSON(column, buffer, format_settings);
            assertEOF(buffer);
            return;
        }

        auto casted = castColumn({materializeSingleExactValueColumn(value), value.exact_type, "__parquet_variant_exact_value"}, type);
        column.insertFrom(*casted->convertToFullColumnIfConst(), 0);
        return;
    }

    if (typeid_cast<const DataTypeString *>(type.get()))
    {
        String json;
        {
            WriteBufferFromString buffer(json);
            writeVariantValueAsJSON(value, buffer, format_settings, depth + 1);
            buffer.finalize();
        }
        column.insertData(json.data(), json.size());
        return;
    }

    if (const auto * object_type = typeid_cast<const DataTypeObject *>(type.get()))
    {
        /// A `VARIANT` value is not necessarily an object (e.g. a top-level array or scalar requested as `JSON`).
        if (!tryInsertObjectLikeValueIntoTypedColumn(column, *object_type, value, format_settings, depth))
        {
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot read `Parquet` `VARIANT` value of type {} as {}: an object is expected",
                value.exact_type ? value.exact_type->getName() : inferVariantMaterializationType(value, format_settings, depth + 1)->getName(),
                type->getName());
        }
        return;
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
    {
        /// Reachable with a declared path of a requested `JSON` type, which takes any value.
        if (!value.isArray())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a non-array `Parquet` `VARIANT` value as {}", type->getName());

        auto & array_column = assert_cast<ColumnArray &>(column);
        auto & offsets = array_column.getOffsets();
        size_t next_offset = offsets.empty() ? 0 : offsets.back();
        for (const auto & element : value.array_elements)
        {
            insertVariantValueIntoTypedColumn(array_column.getData(), array_type->getNestedType(), element, format_settings, depth + 1);
            ++next_offset;
        }
        offsets.push_back(next_offset);
        return;
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        /// An unnamed `Tuple` is written as an array, and is read from one by position, as from `JSON` text.
        if (!tuple_type->hasExplicitNames() && value.isArray())
        {
            if (value.array_elements.size() != tuple_type->getElements().size())
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot read a `Parquet` `VARIANT` array of {} elements as {}",
                    value.array_elements.size(),
                    type->getName());

            auto & tuple_column = assert_cast<ColumnTuple &>(column);
            for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
                insertVariantValueIntoTypedColumn(
                    tuple_column.getColumn(i), tuple_type->getElement(i), value.array_elements[i], format_settings, depth + 1);
            if (tuple_type->getElements().empty())
                tuple_column.addSize(1);
            return;
        }

        /// An object is read as a `Tuple` with a declared path of a requested `JSON` type.
        if (!value.isObjectLike())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a non-object `Parquet` `VARIANT` value as {}", type->getName());

        auto & tuple_column = assert_cast<ColumnTuple &>(column);
        for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
        {
            const auto & field_name = tuple_type->getNameByPosition(i + 1);
            const VariantValue * field_value = nullptr;
            if (value.isObject())
            {
                if (auto it = value.object_fields.find(field_name); it != value.object_fields.end())
                    field_value = &it->second;
            }
            else
            {
                auto it = std::find_if(
                    value.tuple_elements.begin(),
                    value.tuple_elements.end(),
                    [&](const auto & element) { return element.first == field_name; });
                if (it != value.tuple_elements.end())
                    field_value = &it->second;
            }

            if (!field_value)
                tuple_column.getColumn(i).insertDefault();
            else
                insertVariantValueIntoTypedColumn(tuple_column.getColumn(i), tuple_type->getElement(i), *field_value, format_settings, depth + 1);
        }

        if (tuple_type->getElements().empty())
            tuple_column.addSize(1);
        return;
    }

    /// A `Map` only comes from a declared path of a requested `JSON` type: parse the value as `JSON`
    /// text, the same as `JSON` parsing does for a declared path.
    if (typeid_cast<const DataTypeMap *>(type.get()) && (value.isObjectLike() || value.isArray()))
    {
        String json;
        {
            WriteBufferFromString buffer(json);
            writeVariantValueAsJSON(value, buffer, format_settings, depth + 1);
            buffer.finalize();
        }
        ReadBufferFromString buffer(json);
        type->getDefaultSerialization()->deserializeTextJSON(column, buffer, format_settings);
        assertEOF(buffer);
        return;
    }

    /// Other types: convert the value of its own type with `CAST`, which throws when there is no conversion.
    if (value.isObjectLike() || value.isArray())
    {
        auto source_type = inferVariantMaterializationType(value, format_settings, depth + 1);
        auto source_column = materializeVariantValueColumnImpl(value, source_type, format_settings, depth + 1);
        auto casted = castColumn({std::move(source_column), source_type, "__parquet_variant_value"}, type);
        column.insertFrom(*casted->convertToFullColumnIfConst(), 0);
        return;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported exact `Parquet` `VARIANT` materialization for type {}", type->getName());
}

MutableColumnPtr materializeVariantValueColumnImpl(const VariantValue & value, const DataTypePtr & type, const FormatSettings & format_settings, size_t depth)
{
    auto column = type->createColumn();
    insertVariantValueIntoTypedColumn(*column, type, value, format_settings, depth);
    return column;
}

}

void insertExactValueIntoColumn(IColumn & column, const VariantValue & value, const FormatSettings & format_settings)
{
    if (!value.exact_type)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot insert `Parquet` `VARIANT` value without exact type directly");

    if (value.exact_string_view.has_value())
    {
        assert_cast<ColumnString &>(column).insertData(value.exact_string_view->data(), value.exact_string_view->size());
        return;
    }

    /// Plain primitive/temporal/decimal32-64/bool leaves are carried as a POD in
    /// `exact_primitive_kind` / `exact_primitive_bits`; insert them directly without a per-scalar
    /// 1-row `IColumn`. The caller guarantees the output column type matches `value.exact_type`.
    if (variantValueHasPrimitivePOD(value))
    {
        insertPrimitivePODIntoColumn(column, value);
        return;
    }

    if (!value.exact_column)
    {
        auto source_column = materializeExactValueColumn(value, format_settings);
        column.insertFrom(*source_column, 0);
        return;
    }

    column.insertFrom(*value.exact_column, value.exact_row_num);
}

const VariantMetadata & VariantMetadataCache::get(std::string_view metadata_blob, const FormatSettings & format_settings)
{
    checkVariantPayloadSize(format_settings, metadata_blob.size(), "`metadata` blob");

    auto [it, inserted] = cache.try_emplace(String(metadata_blob), VariantMetadata {});
    if (inserted)
        it->second = decodeMetadata(it->first, format_settings);

    return it->second;
}

ParsedVariantPath parseVariantPath(std::string_view path, bool escape_dots_in_json_keys)
{
    /// Every dot separates two keys, as in the writer: an empty key (a leading, trailing or doubled dot) is
    /// preserved, so the path `a.` is the key `a` holding the empty key. `Nested::splitName` does not split
    /// at a leading or trailing dot, so it is not used here.
    ParsedVariantPath parsed_path;
    if (path.empty())
        return parsed_path;

    while (true)
    {
        const size_t dot = path.find('.');
        ParsedVariantPathStep step;
        step.key = unescapeVariantJSONPathComponent(path.substr(0, dot), escape_dots_in_json_keys);
        parsed_path.steps.push_back(std::move(step));

        if (dot == std::string_view::npos)
            return parsed_path;
        path.remove_prefix(dot + 1);
    }
}

ResolvedVariantPath resolveVariantPath(const VariantMetadata & metadata, const ParsedVariantPath & path)
{
    ResolvedVariantPath resolved_path;
    resolved_path.parsed_path = path;
    resolved_path.steps.reserve(path.steps.size());

    for (size_t step_idx = 0; step_idx < path.steps.size(); ++step_idx)
    {
        ResolvedVariantPathStep resolved_step;
        auto field_id = tryFindMetadataFieldId(metadata, path.steps[step_idx].key);
        if (hasNestedPathComponent(path, step_idx))
            resolved_step.nested_key_field_id = field_id;
        else
            resolved_step.exact_match_field_id = field_id;
        resolved_path.steps.push_back(std::move(resolved_step));
    }

    return resolved_path;
}

VariantMetadata decodeMetadata(std::string_view metadata_blob, const FormatSettings & format_settings)
{
    if (metadata_blob.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: empty `metadata` blob");

    checkVariantPayloadSize(format_settings, metadata_blob.size(), "`metadata` blob");

    const auto * ptr = reinterpret_cast<const UInt8 *>(metadata_blob.data());
    const auto * end = ptr + metadata_blob.size();

    UInt8 header = *ptr;

    ++ptr;
    UInt8 version = header & VARIANT_METADATA_VERSION_MASK;
    if (version != 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported `Parquet` `VARIANT` metadata version: {}", static_cast<UInt32>(version));

    size_t offset_size = ((header >> VARIANT_METADATA_OFFSET_SIZE_MINUS_ONE_SHIFT) & VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
    UInt64 dictionary_size = readVariantLittleEndianVariable(ptr, end, offset_size, "`VARIANT` metadata dictionary size");
    checkVariantMetadataDictionarySize(format_settings, dictionary_size);

    const UInt8 * offsets = ptr;
    size_t offsets_bytes = checkedVariantByteSizeWithSentinel(dictionary_size, offset_size, "`metadata offsets`");
    ensureVariantRemaining(offsets, end, offsets_bytes, "`VARIANT` metadata offsets");
    ptr += offsets_bytes;

    const UInt8 * strings_data = ptr;
    const UInt8 * offsets_ptr = offsets;
    UInt64 previous_offset = readVariantLittleEndianVariable(offsets_ptr, offsets + offsets_bytes, offset_size, "`VARIANT` metadata offset");
    if (previous_offset != 0 || previous_offset > static_cast<UInt64>(end - strings_data))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid `metadata` first offset");

    VariantMetadata metadata;
    metadata.strings_sorted = ((header >> VARIANT_METADATA_SORTED_STRINGS_SHIFT) & 0x01) != 0;
    metadata.strings.reserve(dictionary_size);
    for (UInt64 i = 0; i < dictionary_size; ++i)
    {
        UInt64 next_offset = readVariantLittleEndianVariable(offsets_ptr, offsets + offsets_bytes, offset_size, "`VARIANT` metadata offset");
        if (next_offset < previous_offset || next_offset > static_cast<UInt64>(end - strings_data))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid `metadata` string offsets");

        checkVariantPayloadSize(format_settings, next_offset - previous_offset, "`metadata` string");

        metadata.strings.emplace_back(reinterpret_cast<const char *>(strings_data + previous_offset), static_cast<size_t>(next_offset - previous_offset));
        previous_offset = next_offset;
    }

    if (previous_offset != static_cast<UInt64>(end - strings_data))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid `metadata` payload size");

    if (metadata.strings_sorted)
    {
        /// A sorted dictionary must consist of unique strings in lexicographic order.
        for (size_t i = 1; i < metadata.strings.size(); ++i)
        {
            if (metadata.strings[i - 1] == metadata.strings[i])
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: duplicate `metadata` dictionary string '{}'", metadata.strings[i]);
            if (metadata.strings[i - 1] > metadata.strings[i])
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: unsorted `metadata` dictionary with sorted flag set");
        }
    }
    else
    {
        /// An unsorted dictionary may repeat a string; only the field names within an object must be unique.
        /// Map every field id to the first id of its string, which `tryFindMetadataFieldId` returns.
        UnorderedMapWithMemoryTracking<std::string_view, UInt64> first_field_ids;
        first_field_ids.reserve(metadata.strings.size());
        for (size_t i = 0; i < metadata.strings.size(); ++i)
        {
            auto [it, inserted] = first_field_ids.try_emplace(metadata.strings[i], i);
            if (inserted)
                continue;

            if (metadata.canonical_field_ids.empty())
            {
                metadata.canonical_field_ids.resize(metadata.strings.size());
                for (size_t j = 0; j < metadata.strings.size(); ++j)
                    metadata.canonical_field_ids[j] = j;
            }
            metadata.canonical_field_ids[i] = it->second;
        }
    }

    return metadata;
}

DecodedVariantValue decodeValue(const VariantMetadata & metadata, std::string_view value_blob, const FormatSettings & format_settings)
{
    checkVariantPayloadSize(format_settings, value_blob.size(), "`value` blob");

    const auto * begin = reinterpret_cast<const UInt8 *>(value_blob.data());
    const auto * end = begin + value_blob.size();

    const UInt8 * consumed = begin;
    auto value = decodeValueImpl(metadata, consumed, end, format_settings, /* depth */ 0);
    if (consumed != end)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: trailing bytes in `value` blob");

    return value;
}

/// Status of a scalar-leaf-only traversal through `tryDecodeValueByPathGeneric` is reported through
/// the public `ScalarExactPathStatus` enum. In scalar-leaf-only mode the walker never materializes
/// array/object members: at a scalar leaf it reports `Exact`/`Null`, when the path is absent it
/// reports `Missing`, and at an object/array leaf (or an array encountered while still descending)
/// it reports `Unsupported` so the caller can fall back to the full tree decode.

/// Matcher for the string-keyed `ParsedVariantPath` walk. Each object node matches a path step by its
/// unescaped `key`: the last step is the result (the exact match), the other steps are descended into.
struct ParsedVariantPathMatcher
{
    /// The result is always consumed immediately by the caller (never stored), and `path` is a live
    /// reference into the walker's argument, so returning a const reference to it cannot dangle.
    static const ParsedVariantPath & parsedPathOf(const ParsedVariantPath & path)
    {
        return path; /// NOLINT(bugprone-return-const-ref-from-parameter)
    }

    static bool canMatchExact(const ParsedVariantPath & path, size_t step_idx)
    {
        return !hasNestedPathComponent(path, step_idx);
    }

    static bool matchesExact(const ParsedVariantPath & path, size_t step_idx, UInt64, std::string_view field_name)
    {
        return field_name == path.steps[step_idx].key;
    }

    static bool canMatchNested(const ParsedVariantPath &, size_t, bool has_nested_path)
    {
        return has_nested_path;
    }

    static bool matchesNested(const ParsedVariantPath & path, size_t step_idx, UInt64, std::string_view field_name)
    {
        return field_name == path.steps[step_idx].key;
    }
};

/// Matcher for the field-id-keyed `ResolvedVariantPath` walk. Each object node matches a path step
/// by the resolved canonical field ids (`exact_match_field_id` of the last step for the exact match,
/// `nested_key_field_id` of the other steps for the nested descent); a missing resolution disables that match.
struct ResolvedVariantPathMatcher
{
    static const ParsedVariantPath & parsedPathOf(const ResolvedVariantPath & path)
    {
        return path.parsed_path;
    }

    static bool canMatchExact(const ResolvedVariantPath & path, size_t step_idx)
    {
        return path.steps[step_idx].exact_match_field_id.has_value();
    }

    static bool matchesExact(const ResolvedVariantPath & path, size_t step_idx, UInt64 field_id, std::string_view)
    {
        return field_id == *path.steps[step_idx].exact_match_field_id;
    }

    static bool canMatchNested(const ResolvedVariantPath & path, size_t step_idx, bool has_nested_path)
    {
        return has_nested_path && path.steps[step_idx].nested_key_field_id.has_value();
    }

    static bool matchesNested(const ResolvedVariantPath & path, size_t step_idx, UInt64 field_id, std::string_view)
    {
        return field_id == *path.steps[step_idx].nested_key_field_id;
    }
};

/// Single recursive by-path object walker shared by both the string-keyed (`ParsedVariantPath`) and
/// the field-id-keyed (`ResolvedVariantPath`) reads. `Matcher` abstracts the only difference between
/// the two — how a path step is matched against a child field at an object node. `scalar_leaf_only`
/// is a compile-time flag: when true the walker takes the scalar fast path (never building members)
/// and reports its outcome through `*scalar_status`; the dead branches compile out otherwise.
template <typename Matcher, typename PathType, bool scalar_leaf_only>
static bool tryDecodeValueByPathGeneric(
    const VariantMetadata & metadata,
    const UInt8 * begin,
    const UInt8 * end,
    const PathType & path,
    VariantValue & result,
    const FormatSettings & format_settings,
    size_t depth,
    size_t step_idx,
    ScalarExactPathStatus * scalar_status)
{
    checkVariantReadDepth(format_settings, depth);

    if (step_idx >= path.steps.size())
    {
        if constexpr (scalar_leaf_only)
        {
            const UInt8 * ptr = begin;
            ScalarExactValue scalar;
            auto decode_status = tryDecodeScalarExactValueImpl(ptr, end, scalar, format_settings);
            if (decode_status == ScalarExactDecodeStatus::Unsupported)
            {
                *scalar_status = ScalarExactPathStatus::Unsupported;
                return false;
            }
            if (ptr != end)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid child size while decoding scalar path");
            if (decode_status == ScalarExactDecodeStatus::Null)
            {
                result.clear();
                *scalar_status = ScalarExactPathStatus::Null;
                return false;
            }
            result = makeExactScalarValue(std::move(scalar));
            *scalar_status = ScalarExactPathStatus::Exact;
            return true;
        }
        else
        {
            const UInt8 * ptr = begin;
            auto value = decodeValueImpl(metadata, ptr, end, format_settings, depth);
            if (ptr != end)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid child size while decoding path");
            result = std::move(value.value);
            return true;
        }
    }

    ensureVariantRemaining(begin, end, 1, "`VARIANT` value header");
    const UInt8 * ptr = begin;
    UInt8 header = *ptr;
    ++ptr;

    VariantBasicType basic_type = decodeVariantBasicType(header);
    UInt8 value_header = header >> VARIANT_VALUE_HEADER_SHIFT;

    if (basic_type == VariantBasicType::Array)
    {
        if constexpr (scalar_leaf_only)
        {
            *scalar_status = ScalarExactPathStatus::Unsupported;
            return false;
        }
        else
        {
            size_t field_offset_size = (value_header & VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
            bool is_large = ((value_header >> VARIANT_ARRAY_IS_LARGE_SHIFT) & 0x01) != 0;
            UInt64 num_elements = is_large ? readVariantPOD<UInt32>(ptr, end, "`VARIANT` array element count") : readVariantPOD<UInt8>(ptr, end, "`VARIANT` array element count");
            checkVariantArraySize(format_settings, num_elements);

            const UInt8 * field_offsets = ptr;
            size_t field_offsets_bytes = checkedVariantByteSizeWithSentinel(num_elements, field_offset_size, "`array offsets`");
            ensureVariantRemaining(field_offsets, end, field_offsets_bytes, "`VARIANT` array offsets");
            ptr += field_offsets_bytes;

            const UInt8 * values = ptr;
            auto child_ranges = readVariantObjectChildRanges(
                field_offsets, field_offsets_bytes, field_offset_size, num_elements, static_cast<UInt64>(end - values));

            VectorWithMemoryTracking<VariantValue> projected_elements;
            projected_elements.reserve(static_cast<size_t>(num_elements));
            for (const auto & [child_offset_begin, child_offset_end] : child_ranges.ranges)
            {
                const UInt8 * child_begin = values + child_offset_begin;
                const UInt8 * child_end = values + child_offset_end;

                VariantValue child_result;
                bool decoded = tryDecodeValueByPathGeneric<Matcher, PathType, false>(metadata, child_begin, child_end, path, child_result, format_settings, depth + 1, step_idx, nullptr);
                projected_elements.emplace_back(decoded ? std::move(child_result) : VariantValue {});
            }

            checkVariantCollectionPayloadSize(child_ranges.total_size, values, end, "`array`");

            DataTypePtr exact_array_type = tryBuildExactArrayType(projected_elements);
            result = makeArrayValue(std::move(projected_elements), std::move(exact_array_type));
            return true;
        }
    }

    if (basic_type != VariantBasicType::Object)
    {
        const UInt8 * value_ptr = begin;
        decodeValueImpl(metadata, value_ptr, end, format_settings, depth);
        if (value_ptr != end)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid value size while decoding path");
        if constexpr (scalar_leaf_only)
            *scalar_status = ScalarExactPathStatus::Missing;
        return false;
    }

    size_t field_offset_size = (value_header & VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
    size_t field_id_size = ((value_header >> VARIANT_FIELD_ID_SIZE_MINUS_ONE_SHIFT) & VARIANT_FIELD_ID_SIZE_MINUS_ONE_MASK) + 1;
    bool is_large = ((value_header >> VARIANT_OBJECT_IS_LARGE_SHIFT) & 0x01) != 0;
    UInt64 num_elements = is_large ? readVariantPOD<UInt32>(ptr, end, "`VARIANT` object field count") : readVariantPOD<UInt8>(ptr, end, "`VARIANT` object field count");
    checkVariantObjectFieldCount(format_settings, num_elements);

    const UInt8 * field_ids = ptr;
    size_t field_ids_bytes = checkedVariantByteSize(num_elements, field_id_size, "`object field ids`");
    ensureVariantRemaining(field_ids, end, field_ids_bytes, "`VARIANT` object field ids");
    ptr += field_ids_bytes;

    const UInt8 * field_offsets = ptr;
    size_t field_offsets_bytes = checkedVariantByteSizeWithSentinel(num_elements, field_offset_size, "`object field offsets`");
    ensureVariantRemaining(field_offsets, end, field_offsets_bytes, "`VARIANT` object field offsets");
    ptr += field_offsets_bytes;

    const UInt8 * values = ptr;
    const UInt8 * field_ids_ptr = field_ids;
    auto child_ranges = readVariantObjectChildRanges(
        field_offsets, field_offsets_bytes, field_offset_size, num_elements, static_cast<UInt64>(end - values));

    const bool has_nested_path = hasNestedPathComponent(Matcher::parsedPathOf(path), step_idx);
    const bool can_match_exact = Matcher::canMatchExact(path, step_idx);
    const bool can_match_nested = Matcher::canMatchNested(path, step_idx, has_nested_path);

    const UInt8 * nested_begin = nullptr;
    const UInt8 * nested_end = nullptr;
    const UInt8 * exact_begin = nullptr;
    const UInt8 * exact_end = nullptr;

    UnorderedSetWithMemoryTracking<UInt64> seen_field_ids;
    seen_field_ids.reserve(static_cast<size_t>(num_elements));
    for (UInt64 i = 0; i < num_elements; ++i)
    {
        UInt64 field_id = readVariantLittleEndianVariable(field_ids_ptr, field_ids + field_ids_bytes, field_id_size, "`VARIANT` object field id");
        if (field_id >= metadata.strings.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid object child metadata");
        const UInt64 canonical_field_id = checkUniqueObjectFieldId(metadata, seen_field_ids, field_id);

        const UInt8 * child_begin = values + child_ranges.ranges[i].first;
        const UInt8 * child_end = values + child_ranges.ranges[i].second;
        std::string_view field_name = metadata.strings[field_id];

        if (!exact_begin && can_match_exact && Matcher::matchesExact(path, step_idx, canonical_field_id, field_name))
        {
            exact_begin = child_begin;
            exact_end = child_end;
        }

        if (!nested_begin && can_match_nested && Matcher::matchesNested(path, step_idx, canonical_field_id, field_name))
        {
            nested_begin = child_begin;
            nested_end = child_end;
        }
    }

    checkVariantCollectionPayloadSize(child_ranges.total_size, values, end, "`object`");

    if (exact_begin)
        return tryDecodeValueByPathGeneric<Matcher, PathType, scalar_leaf_only>(metadata, exact_begin, exact_end, path, result, format_settings, depth + 1, path.steps.size(), scalar_status);

    if (nested_begin)
        return tryDecodeValueByPathGeneric<Matcher, PathType, scalar_leaf_only>(metadata, nested_begin, nested_end, path, result, format_settings, depth + 1, step_idx + 1, scalar_status);

    if constexpr (scalar_leaf_only)
        *scalar_status = ScalarExactPathStatus::Missing;
    return false;
}

bool tryDecodeValueByPath(const VariantMetadata & metadata, std::string_view value_blob, const ParsedVariantPath & path, VariantValue & result, const FormatSettings & format_settings, size_t depth)
{
    checkVariantPayloadSize(format_settings, value_blob.size(), "`value` blob");
    const auto * begin = reinterpret_cast<const UInt8 *>(value_blob.data());
    const auto * end = begin + value_blob.size();
    return tryDecodeValueByPathGeneric<ParsedVariantPathMatcher, ParsedVariantPath, false>(metadata, begin, end, path, result, format_settings, depth, 0, nullptr);
}

bool tryDecodeValueByPath(const VariantMetadata & metadata, std::string_view value_blob, const ResolvedVariantPath & path, VariantValue & result, const FormatSettings & format_settings, size_t depth)
{
    checkVariantPayloadSize(format_settings, value_blob.size(), "`value` blob");
    const auto * begin = reinterpret_cast<const UInt8 *>(value_blob.data());
    const auto * end = begin + value_blob.size();
    return tryDecodeValueByPathGeneric<ResolvedVariantPathMatcher, ResolvedVariantPath, false>(metadata, begin, end, path, result, format_settings, depth, 0, nullptr);
}

ScalarExactPathStatus tryDecodeScalarLeafByPath(
    const VariantMetadata & metadata,
    std::string_view value_blob,
    const ResolvedVariantPath & path,
    VariantValue & result,
    const FormatSettings & format_settings,
    size_t depth)
{
    checkVariantPayloadSize(format_settings, value_blob.size(), "`value` blob");
    const auto * begin = reinterpret_cast<const UInt8 *>(value_blob.data());
    const auto * end = begin + value_blob.size();
    ScalarExactPathStatus scalar_status = ScalarExactPathStatus::Missing;
    tryDecodeValueByPathGeneric<ResolvedVariantPathMatcher, ResolvedVariantPath, true>(metadata, begin, end, path, result, format_settings, depth, 0, &scalar_status);
    return scalar_status;
}

ScalarExactPathStatus tryDecodeScalarLeaf(
    const VariantMetadata & metadata,
    std::string_view value_blob,
    VariantValue & result,
    const FormatSettings & format_settings,
    size_t depth)
{
    static const ResolvedVariantPath empty_path;
    return tryDecodeScalarLeafByPath(metadata, value_blob, empty_path, result, format_settings, depth);
}

bool collectObjectFieldSlicesByResolvedIds(
    const VariantMetadata & metadata,
    std::string_view value_blob,
    const VectorWithMemoryTracking<UInt64> & field_ids,
    VectorWithMemoryTracking<std::optional<std::string_view>> & result_slices,
    const FormatSettings & format_settings,
    size_t depth)
{
    checkVariantReadDepth(format_settings, depth);
    result_slices.assign(field_ids.size(), std::nullopt);
    if (field_ids.empty())
        return true;

    checkVariantPayloadSize(format_settings, value_blob.size(), "`value` blob");
    const auto * begin = reinterpret_cast<const UInt8 *>(value_blob.data());
    const auto * end = begin + value_blob.size();

    ensureVariantRemaining(begin, end, 1, "`VARIANT` value header");
    const UInt8 * ptr = begin;
    UInt8 header = *ptr;
    ++ptr;

    VariantBasicType basic_type = decodeVariantBasicType(header);
    UInt8 value_header = header >> VARIANT_VALUE_HEADER_SHIFT;

    if (basic_type != VariantBasicType::Object)
    {
        const UInt8 * value_ptr = begin;
        decodeValueImpl(metadata, value_ptr, end, format_settings, depth);
        if (value_ptr != end)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid value size while collecting object field slices");
        return false;
    }

    size_t field_offset_size = (value_header & VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK) + 1;
    size_t field_id_size = ((value_header >> VARIANT_FIELD_ID_SIZE_MINUS_ONE_SHIFT) & VARIANT_FIELD_ID_SIZE_MINUS_ONE_MASK) + 1;
    bool is_large = ((value_header >> VARIANT_OBJECT_IS_LARGE_SHIFT) & 0x01) != 0;
    UInt64 num_elements = is_large ? readVariantPOD<UInt32>(ptr, end, "`VARIANT` object field count") : readVariantPOD<UInt8>(ptr, end, "`VARIANT` object field count");
    checkVariantObjectFieldCount(format_settings, num_elements);

    const UInt8 * field_ids_data = ptr;
    size_t field_ids_bytes = checkedVariantByteSize(num_elements, field_id_size, "`object field ids`");
    ensureVariantRemaining(field_ids_data, end, field_ids_bytes, "`VARIANT` object field ids");
    ptr += field_ids_bytes;

    const UInt8 * field_offsets = ptr;
    size_t field_offsets_bytes = checkedVariantByteSizeWithSentinel(num_elements, field_offset_size, "`object field offsets`");
    ensureVariantRemaining(field_offsets, end, field_offsets_bytes, "`VARIANT` object field offsets");
    ptr += field_offsets_bytes;

    const UInt8 * values = ptr;
    const UInt8 * field_ids_ptr = field_ids_data;
    auto child_ranges = readVariantObjectChildRanges(
        field_offsets, field_offsets_bytes, field_offset_size, num_elements, static_cast<UInt64>(end - values));

    UnorderedSetWithMemoryTracking<UInt64> seen_field_ids;
    seen_field_ids.reserve(static_cast<size_t>(num_elements));
    for (UInt64 i = 0; i < num_elements; ++i)
    {
        UInt64 field_id = readVariantLittleEndianVariable(field_ids_ptr, field_ids_data + field_ids_bytes, field_id_size, "`VARIANT` object field id");
        if (field_id >= metadata.strings.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed `Parquet` `VARIANT`: invalid object child metadata");
        const UInt64 canonical_field_id = checkUniqueObjectFieldId(metadata, seen_field_ids, field_id);

        const auto [child_begin, child_end] = child_ranges.ranges[i];
        for (size_t requested_idx = 0; requested_idx < field_ids.size(); ++requested_idx)
        {
            if (result_slices[requested_idx].has_value() || field_ids[requested_idx] != canonical_field_id)
                continue;

            result_slices[requested_idx] = std::string_view(
                reinterpret_cast<const char *>(values + child_begin),
                static_cast<size_t>(child_end - child_begin));
        }
    }

    checkVariantCollectionPayloadSize(child_ranges.total_size, values, end, "`object`");
    return true;
}

std::optional<VariantValue> extractSubcolumnValue(const VariantValue & value, const ParsedVariantPath & path, const FormatSettings & format_settings, size_t depth)
{
    return extractSubcolumnValueImpl(value, path, format_settings, depth, 0);
}

void fillVariantValueJSON(const VariantValue & value, String & out, const FormatSettings & format_settings)
{
    out.clear();
    WriteBufferFromString buffer(out);
    /// The keys of decoded objects are literal keys, not `JSON` paths: `{"a.b":1}` stays as is.
    writeVariantValueAsJSON(value, buffer, format_settings, /* depth */ 0);
    buffer.finalize();
}

MutableColumnPtr materializeExactValueColumn(const VariantValue & value, const FormatSettings & format_settings)
{
    if (!value.exact_type)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot materialize `Parquet` `VARIANT` value without exact type");

    if (value.isExactValue())
        return materializeSingleExactValueColumn(value);

    return materializeVariantValueColumnImpl(value, value.exact_type, format_settings, /* depth */ 0);
}

void insertValueIntoOutput(
    IColumn & output_column,
    const DataTypePtr & output_type,
    const VariantValue & value,
    const FormatSettings & format_settings)
{
    insertVariantValueIntoTypedColumn(output_column, output_type, value, format_settings, /* depth */ 0);
}

}
