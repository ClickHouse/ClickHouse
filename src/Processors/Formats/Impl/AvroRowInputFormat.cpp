#include <atomic>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#if USE_AVRO

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUTImpl.h>
#include <Common/checkStackSize.h>
#include <Core/AccurateComparison.h>
#include <Core/Field.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeUUID2.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/transformTypesRecursively.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationMap.h>
#include <DataTypes/Serializations/SerializationTuple.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Functions/DateTimeTransforms.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <fmt/format.h>
#include <Processors/Formats/Impl/AvroConfluentSchemaRegistry.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Processors/Formats/Impl/ParallelParsingInputFormat.h>
#include <Processors/Formats/Impl/Parquet/VariantEncoding.h>
#include <base/EnumReflection.h>
#include <base/unaligned.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Compiler.hh>
#include <DataFile.hh>
#include <Decoder.hh>
#include <Node.hh>
#include <NodeImpl.hh>
#include <Types.hh>
#include <ValidSchema.hh>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int THERE_IS_NO_COLUMN;
    extern const int INCORRECT_DATA;
    extern const int ILLEGAL_COLUMN;
    extern const int TYPE_MISMATCH;
    extern const int CANNOT_PARSE_UUID;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int AVRO_EXCEPTION;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

bool AvroInputStreamReadBufferAdapter::next(const uint8_t ** data, size_t * len)
{
    if (in.eof())
    {
        *len = 0;
        return false;
    }

    *data = reinterpret_cast<const uint8_t *>(in.position());
    *len = in.available();

    in.position() += in.available();
    return true;
}

void AvroInputStreamReadBufferAdapter::backup(size_t len)
{
    in.position() -= len;
}

void AvroInputStreamReadBufferAdapter::skip(size_t len)
{
    in.tryIgnore(len);
}

size_t AvroInputStreamReadBufferAdapter::byteCount() const
{
    return in.count();
}

/// Helper to convert and insert a numeric value.
/// Only floating-point to integer/float conversions can cause undefined behavior,
/// so we only apply range checks for floating-point source types.
/// Integer-to-integer conversions are always defined (may truncate/wrap).
template <typename Source, typename Target, typename Column, bool is_ipv4 = false>
static void convertAndInsert(Column & column, Source value, TypeIndex type_index)
{
    auto insert = [&](Target value_to_insert)
    {
        if constexpr (is_ipv4)
            column.insertValue(IPv4(value_to_insert));
        else
            column.insertValue(value_to_insert);
    };

    if constexpr (std::is_floating_point_v<Source>)
    {
        // Float-to-integer, float-to-float overflow, and casting NaN to integer are UB - must check
        Target converted;
        if ((!std::is_floating_point_v<Target> && isNaN(value)) ||
         !accurate::convertNumeric<Source, Target, /* strict= */ false>(value, converted))
        {
            throw Exception(
                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                "Cannot convert Avro value {} to {}", value, magic_enum::enum_name(type_index));
        }
        insert(converted);
    }
    else
    {
        // Integer-to-integer conversions are always defined (may truncate/wrap)
        insert(static_cast<Target>(value));
    }
}

/// Insert value with conversion to the column of target type.
template <typename T>
static void insertNumber(IColumn & column, WhichDataType type, T value)
{
    switch (type.idx)
    {
        case TypeIndex::UInt8:
            convertAndInsert<T, UInt8>(assert_cast<ColumnUInt8 &>(column), value, type.idx);
            break;
        case TypeIndex::Date:
            [[fallthrough]];
        case TypeIndex::UInt16:
            convertAndInsert<T, UInt16>(assert_cast<ColumnUInt16 &>(column), value, type.idx);
            break;
        case TypeIndex::DateTime:
            [[fallthrough]];
        case TypeIndex::UInt32:
            convertAndInsert<T, UInt32>(assert_cast<ColumnUInt32 &>(column), value, type.idx);
            break;
        case TypeIndex::UInt64:
            convertAndInsert<T, UInt64>(assert_cast<ColumnUInt64 &>(column), value, type.idx);
            break;
        case TypeIndex::Int8:
            convertAndInsert<T, Int8>(assert_cast<ColumnInt8 &>(column), value, type.idx);
            break;
        case TypeIndex::Int16:
            convertAndInsert<T, Int16>(assert_cast<ColumnInt16 &>(column), value, type.idx);
            break;
        case TypeIndex::Date32:
            [[fallthrough]];
        case TypeIndex::Int32:
            convertAndInsert<T, Int32>(assert_cast<ColumnInt32 &>(column), value, type.idx);
            break;
        case TypeIndex::Int64:
            convertAndInsert<T, Int64>(assert_cast<ColumnInt64 &>(column), value, type.idx);
            break;
        case TypeIndex::Float32:
            convertAndInsert<T, Float32>(assert_cast<ColumnFloat32 &>(column), value, type.idx);
            break;
        case TypeIndex::Float64:
            convertAndInsert<T, Float64>(assert_cast<ColumnFloat64 &>(column), value, type.idx);
            break;
        case TypeIndex::Decimal32:
            convertAndInsert<T, Int32>(assert_cast<ColumnDecimal<Decimal32> &>(column), value, type.idx);
            break;
        case TypeIndex::Decimal64:
            convertAndInsert<T, Int64>(assert_cast<ColumnDecimal<Decimal64> &>(column), value, type.idx);
            break;
        case TypeIndex::DateTime64:
            convertAndInsert<T, Int64>(assert_cast<ColumnDecimal<DateTime64> &>(column), value, type.idx);
            break;
        case TypeIndex::IPv4:
            convertAndInsert<T, UInt32, ColumnIPv4, true>(assert_cast<ColumnIPv4 &>(column), value, type.idx);
            break;
        default:
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type is not compatible with Avro");
    }
}

template <typename DecimalType>
static AvroDeserializer::DeserializeFn createDecimalDeserializeFn(const avro::NodePtr & root_node, const DataTypePtr & target_type, bool is_fixed)
{
    auto logical_type = root_node->logicalType();
    size_t fixed_size = 0;
    if (is_fixed)
        fixed_size = root_node->fixedSize();
    const auto & decimal_type = assert_cast<const DecimalType &>(*target_type);
    if (decimal_type.getScale() != static_cast<UInt32>(logical_type.scale()) || decimal_type.getPrecision() != static_cast<UInt32>(logical_type.precision()))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot insert Avro decimal with scale {} and precision {} to ClickHouse type {} with scale {} and precision {}",
            logical_type.scale(),
            logical_type.precision(),
            target_type->getName(),
            decimal_type.getScale(),
            decimal_type.getPrecision());

    return [tmp = std::vector<uint8_t>(), target_type, fixed_size](IColumn & column, avro::Decoder & decoder) mutable // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `avro::Decoder` returns and fills std::vector
    {
        static constexpr size_t field_type_size = sizeof(typename DecimalType::FieldType);
        if (fixed_size)
            tmp = decoder.decodeFixed(fixed_size);
        else
            tmp = decoder.decodeBytes();

        if (tmp.size() > field_type_size || tmp.empty())
            throw Exception(
                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                "Cannot parse type {}, expected non-empty binary data with size equal to or less than {}, got {}",
                target_type->getName(),
                field_type_size,
                tmp.size());
        if (tmp.size() != field_type_size)
        {
            /// Extent value to required size by adding padding.
            /// Check if value is negative or positive.
            VectorWithMemoryTracking<uint8_t> padding;
            if (tmp[0] & 128)
                padding = VectorWithMemoryTracking<uint8_t>(field_type_size - tmp.size(), 0xff);
            else
                padding = VectorWithMemoryTracking<uint8_t>(field_type_size - tmp.size(), 0);
            tmp.insert(tmp.begin(), padding.begin(), padding.end());
        }

        typename DecimalType::FieldType field;
        ReadBufferFromString buf(tmp);
        readBinaryBigEndian(field.value, buf);
        assert_cast<typename DecimalType::ColumnType &>(column).insertValue(field);
        return true;
    };
}

static std::string nodeToJSON(avro::NodePtr root_node)
{
    std::ostringstream ss;      // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    ss.exceptions(std::ios::failbit);
    root_node->printJson(ss, 0);
    return ss.str();
}

static std::string nodeName(avro::NodePtr node)
{
    if (node->hasName())
        return node->name().simpleName();
    return avro::toString(node->type());
}

static bool canBeDeserializedFromFixed(const DataTypePtr & target_type, size_t fixed_size)
{
    switch (target_type->getTypeId())
    {
        case TypeIndex::String:
            return true;
        case TypeIndex::FixedString: [[fallthrough]];
        case TypeIndex::IPv6: [[fallthrough]];
        case TypeIndex::Int8: [[fallthrough]];
        case TypeIndex::UInt8: [[fallthrough]];
        case TypeIndex::Int16: [[fallthrough]];
        case TypeIndex::UInt16: [[fallthrough]];
        case TypeIndex::Int32: [[fallthrough]];
        case TypeIndex::UInt32: [[fallthrough]];
        case TypeIndex::Int64: [[fallthrough]];
        case TypeIndex::UInt64: [[fallthrough]];
        case TypeIndex::Int128: [[fallthrough]];
        case TypeIndex::UInt128: [[fallthrough]];
        case TypeIndex::Int256: [[fallthrough]];
        case TypeIndex::UInt256: [[fallthrough]];
        case TypeIndex::Int512: [[fallthrough]];
        case TypeIndex::UInt512:
            return target_type->getSizeOfValueInMemory() == fixed_size;
        default:
            return false;
    }
}

AvroDeserializer::DeserializeFn AvroDeserializer::tryCreateVariantDeserializeFn(const avro::NodePtr & node, const DataTypePtr & target_type)
{
    /// Iceberg v3 stores a `variant` in Avro as a record of two `bytes` fields, `metadata` and `value`.
    if (!isDynamic(target_type) && !isObject(removeNullable(target_type)))
        return {};
    if (node->type() != avro::AVRO_RECORD || node->leaves() != 2
        || node->leafAt(0)->type() != avro::AVRO_BYTES || node->leafAt(1)->type() != avro::AVRO_BYTES)
        return {};
    size_t metadata_position = 0;
    if (node->nameAt(0) == "value" && node->nameAt(1) == "metadata")
        metadata_position = 1;
    else if (node->nameAt(0) != "metadata" || node->nameAt(1) != "value")
        return {};

    return [variant_decoder = Parquet::VariantValueDecoder(target_type, current_column_name, Parquet::VariantSettings(settings)),
            metadata_position,
            blobs = std::array<std::string, 2>()](IColumn & column, avro::Decoder & decoder) mutable
    {
        decoder.decodeString(blobs[0]);
        decoder.decodeString(blobs[1]);
        variant_decoder.decode(blobs[metadata_position], blobs[1 - metadata_position], column);
        return true;
    };
}

AvroDeserializer::DeserializeFn AvroDeserializer::createDeserializeFn(const avro::NodePtr & root_node, const DataTypePtr & target_type, const String & path)
{
    checkStackSize();

    if (target_type->lowCardinality())
    {
        const auto * lc_type = assert_cast<const DataTypeLowCardinality *>(target_type.get());
        auto dict_deserialize = createDeserializeFn(root_node, lc_type->getDictionaryType(), path);
        return [dict_deserialize](IColumn & column, avro::Decoder & decoder)
        {
            auto & lc_column = assert_cast<ColumnLowCardinality &>(column);
            auto tmp_column = lc_column.getDictionary().getNestedColumn()->cloneEmpty();
            auto res = dict_deserialize(*tmp_column, decoder);
            lc_column.insertFromFullColumn(*tmp_column, 0);
            return res;
        };
    }

    const WhichDataType target = WhichDataType(target_type);

    switch (root_node->type())
    {
        case avro::AVRO_STRING: [[fallthrough]];
        case avro::AVRO_BYTES:
            if (target.isUUID() || target.isUUID2())
            {
                return [tmp = std::string(), is_uuid2 = target.isUUID2()](IColumn & column, avro::Decoder & decoder) mutable
                {
                    decoder.decodeString(tmp);
                    if (tmp.length() != 36)
                        throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Cannot parse uuid {}", tmp);

                    UUID uuid = parseUUID({reinterpret_cast<const UInt8 *>(tmp.data()), tmp.length()});
                    /// UUID2 stores the two 64-bit halves swapped relative to the logical UUID value.
                    if (is_uuid2)
                        uuid = UUIDHelpers::swapHalves(uuid);
                    assert_cast<DataTypeUUID::ColumnType &>(column).insertValue(uuid);
                    return true;
                };
            }
            if (target.isString() || target.isFixedString())
            {
                return [tmp = std::string()](IColumn & column, avro::Decoder & decoder) mutable
                {
                    decoder.decodeString(tmp);
                    column.insertData(tmp.c_str(), tmp.length());
                    return true;
                };
            }
            if (target.isDecimal32())
                return createDecimalDeserializeFn<DataTypeDecimal32>(root_node, target_type, false);
            if (target.isDecimal64())
                return createDecimalDeserializeFn<DataTypeDecimal64>(root_node, target_type, false);
            if (target.isDecimal128())
                return createDecimalDeserializeFn<DataTypeDecimal128>(root_node, target_type, false);
            if (target.isDecimal256())
                return createDecimalDeserializeFn<DataTypeDecimal256>(root_node, target_type, false);
            if (target.isDecimal512())
                return createDecimalDeserializeFn<DataTypeDecimal512>(root_node, target_type, false);
            if (target.isDateTime64())
                return createDecimalDeserializeFn<DataTypeDateTime64>(root_node, target_type, false);
            break;
        case avro::AVRO_INT:
            if (target.isDate32())
            {
                /// Avro `date` is a day count since the epoch, and it is inferred as `Date32`.
                /// Validate it against the range of `Date32` instead of storing an impossible date,
                /// the same invariant that the Arrow, Arrow IPC, Parquet and ORC readers enforce.
                const auto date_time_overflow_behavior = settings.date_time_overflow_behavior;
                return [target, date_time_overflow_behavior](IColumn & column, avro::Decoder & decoder)
                {
                    Int32 days_num = decoder.decodeInt();
                    if (days_num > DATE_LUT_MAX_EXTEND_DAY_NUM || days_num < DATE_LUT_MIN_EXTEND_DAY_NUM)
                    {
                        if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                            days_num = (days_num < DATE_LUT_MIN_EXTEND_DAY_NUM) ? DATE_LUT_MIN_EXTEND_DAY_NUM : DATE_LUT_MAX_EXTEND_DAY_NUM;
                        else
                            throw Exception(
                                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                                "Input value {} exceeds the range of type Date32, which is [{}, {}]",
                                days_num,
                                DATE_LUT_MIN_EXTEND_DAY_NUM,
                                DATE_LUT_MAX_EXTEND_DAY_NUM);
                    }
                    insertNumber(column, target, days_num);
                    return true;
                };
            }
            if (target.isDate())
            {
                /// An Avro `date` day count can exceed the range of `Date`, so validate it
                /// instead of silently wrapping in the `UInt16` representation,
                /// the same way the ORC reader validates a `Date` type hint.
                const auto date_time_overflow_behavior = settings.date_time_overflow_behavior;
                return [target, date_time_overflow_behavior](IColumn & column, avro::Decoder & decoder)
                {
                    Int32 days_num = decoder.decodeInt();
                    if (days_num > DATE_LUT_MAX_DAY_NUM || days_num < 0)
                    {
                        if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                            days_num = (days_num < 0) ? 0 : DATE_LUT_MAX_DAY_NUM;
                        else
                            throw Exception(
                                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                                "Input value {} exceeds the range of type Date, which is [0, {}]",
                                days_num,
                                DATE_LUT_MAX_DAY_NUM);
                    }
                    insertNumber(column, target, days_num);
                    return true;
                };
            }
            if (target.isDateTime() && root_node->logicalType().type() == avro::LogicalType::DATE)
            {
                /// An Avro `date` is a day count since the epoch, while the generic numeric branch
                /// below would insert it as raw unix seconds. Convert the day count to midnight of
                /// that day in the column's time zone, validating the same [0, MAX_DATETIME_DAY_NUM]
                /// window that `ToDateTimeImpl` uses, the same way the other format readers do.
                const auto date_time_overflow_behavior = settings.date_time_overflow_behavior;
                return [target_type, date_time_overflow_behavior](IColumn & column, avro::Decoder & decoder)
                {
                    Int32 days_num = decoder.decodeInt();
                    if (days_num > MAX_DATETIME_DAY_NUM || days_num < 0)
                    {
                        if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                            days_num = (days_num < 0) ? 0 : MAX_DATETIME_DAY_NUM;
                        else
                            throw Exception(
                                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                                "Input value {} exceeds the day range of type DateTime, which is [0, {}]",
                                days_num,
                                MAX_DATETIME_DAY_NUM);
                    }
                    const auto & time_zone = assert_cast<const DataTypeDateTime &>(*target_type).getTimeZone();
                    assert_cast<ColumnVector<UInt32> &>(column).insertValue(
                        static_cast<UInt32>(time_zone.fromDayNum(ExtendedDayNum(days_num))));
                    return true;
                };
            }
            if (target.isDateTime64() && root_node->logicalType().type() == avro::LogicalType::DATE)
            {
                /// Same for DateTime64: convert the day count to midnight of that day instead of
                /// inserting it as raw ticks. The day count is validated against the window that the
                /// target scale can actually represent, which is narrower than the `Date32` range at
                /// high precision - a scale-9 `DateTime64` stops at `2262-04-11`.
                const auto date_time_overflow_behavior = settings.date_time_overflow_behavior;
                const auto & dt64_type = assert_cast<const DataTypeDateTime64 &>(*target_type);
                const Int64 scale_multiplier = DecimalUtils::scaleMultiplier<DateTime64::NativeType>(dt64_type.getScale());
                const auto [min_day, max_day] = getDateTime64DayNumRange(scale_multiplier, dt64_type.getTimeZone());
                return [target_type, date_time_overflow_behavior, scale_multiplier, min_day, max_day](IColumn & column, avro::Decoder & decoder)
                {
                    Int32 days_num = decoder.decodeInt();
                    if (days_num > max_day || days_num < min_day)
                    {
                        if (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                            days_num = (days_num < min_day) ? min_day : max_day;
                        else
                            throw Exception(
                                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                                "Input value {} exceeds the day range representable by type {}, which is [{}, {}]",
                                days_num,
                                target_type->getName(),
                                min_day,
                                max_day);
                    }
                    const auto & dt64 = assert_cast<const DataTypeDateTime64 &>(*target_type);
                    const Int64 seconds = dt64.getTimeZone().fromDayNum(ExtendedDayNum(days_num));
                    assert_cast<ColumnDecimal<DateTime64> &>(column).insertValue(
                        DecimalUtils::decimalFromComponentsWithMultiplier<DateTime64>(seconds, 0, scale_multiplier));
                    return true;
                };
            }
            if (target_type->isValueRepresentedByNumber())
            {
                return [target](IColumn & column, avro::Decoder & decoder)
                {
                    insertNumber(column, target, decoder.decodeInt());
                    return true;
                };
            }
            break;
        case avro::AVRO_LONG:
            if (target_type->isValueRepresentedByNumber())
            {
                return [target](IColumn & column, avro::Decoder & decoder)
                {
                    insertNumber(column, target, decoder.decodeLong());
                    return true;
                };
            }
            break;
        case avro::AVRO_FLOAT:
            if (target_type->isValueRepresentedByNumber())
            {
                return [target](IColumn & column, avro::Decoder & decoder)
                {
                    insertNumber(column, target, decoder.decodeFloat());
                    return true;
                };
            }
            break;
        case avro::AVRO_DOUBLE:
            if (target_type->isValueRepresentedByNumber())
            {
                return [target](IColumn & column, avro::Decoder & decoder)
                {
                    insertNumber(column, target, decoder.decodeDouble());
                    return true;
                };
            }
            break;
        case avro::AVRO_BOOL:
            if (target_type->isValueRepresentedByNumber())
            {
                return [target](IColumn & column, avro::Decoder & decoder)
                {
                    // Cast bool to UInt8 since accurate::convertNumeric doesn't support bool
                    insertNumber(column, target, static_cast<UInt8>(decoder.decodeBool()));
                    return true;
                };
            }
            break;
        case avro::AVRO_ARRAY:
            if (target.isArray())
            {
                auto nested_source_type = root_node->leafAt(0);
                auto nested_target_type = assert_cast<const DataTypeArray &>(*target_type).getNestedType();
                auto nested_deserialize = createDeserializeFn(nested_source_type, nested_target_type, appendAvroUUID2Path(path, "element"));
                return [nested_deserialize](IColumn & column, avro::Decoder & decoder)
                {
                    ColumnArray & column_array = assert_cast<ColumnArray &>(column);
                    ColumnArray::Offsets & offsets = column_array.getOffsets();
                    IColumn & nested_column = column_array.getData();
                    auto read_array = [&]()
                    {
                        size_t total = 0;
                        for (size_t n = decoder.arrayStart(); n != 0; n = decoder.arrayNext())
                        {
                            total += n;
                            for (size_t i = 0; i < n; ++i)
                            {
                                nested_deserialize(nested_column, decoder);
                            }
                        }
                        offsets.push_back(offsets.back() + total);
                    };

                    SerializationArray::readArraySafe(column, read_array);
                    return true;
                };
            }
            /// Non-string-key maps are encoded in Avro as an array of two-field key/value
            /// records (Avro native maps only allow string keys). This is what Iceberg /
            /// Spark write for MAP<K, V> with a non-string K. A ClickHouse Map is physically
            /// Array(Tuple(key, value)), so decode the array of records straight into it.
            if (target.isMap())
            {
                const auto & items_node = root_node->leafAt(0);
                if (items_node->type() == avro::AVRO_RECORD && items_node->leaves() == 2)
                {
                    const auto & map_type = assert_cast<const DataTypeMap &>(*target_type);
                    const auto & keys_type = map_type.getKeyType();
                    const auto & values_type = map_type.getValueType();

                    /// Use name-based routing only when BOTH canonical field names are
                    /// present, so that an ordinary 2-field record with just one field
                    /// named "key" or "value" is not silently reinterpreted. Otherwise
                    /// fall back to positional order (field 0 = key, field 1 = value).
                    int key_field_index = 0;
                    bool has_key_name = items_node->nameAt(0) == "key" || items_node->nameAt(1) == "key";
                    bool has_value_name = items_node->nameAt(0) == "value" || items_node->nameAt(1) == "value";
                    if (has_key_name && has_value_name)
                        key_field_index = items_node->nameAt(0) == "key" ? 0 : 1;

                    /// Avro record fields are encoded positionally, so build a deserializer for
                    /// each field in declared order together with the column it targets.
                    VectorWithMemoryTracking<std::pair<DeserializeFn, bool>> field_deserializers;
                    field_deserializers.reserve(2);
                    for (int i = 0; i != 2; ++i)
                    {
                        bool is_key = i == key_field_index;
                        field_deserializers.emplace_back(
                            createDeserializeFn(
                                items_node->leafAt(i),
                                is_key ? keys_type : values_type,
                                appendAvroUUID2Path(appendAvroUUID2Path(path, "element"), items_node->nameAt(i))),
                            is_key);
                    }

                    return [field_deserializers](IColumn & column, avro::Decoder & decoder)
                    {
                        ColumnMap & column_map = assert_cast<ColumnMap &>(column);
                        ColumnArray & column_array = column_map.getNestedColumn();
                        ColumnArray::Offsets & offsets = column_array.getOffsets();
                        ColumnTuple & nested_columns = column_map.getNestedData();
                        IColumn & keys_column = nested_columns.getColumn(0);
                        IColumn & values_column = nested_columns.getColumn(1);
                        auto read_map = [&]()
                        {
                            size_t total = 0;
                            for (size_t n = decoder.arrayStart(); n != 0; n = decoder.arrayNext())
                            {
                                total += n;
                                for (size_t i = 0; i < n; ++i)
                                    for (const auto & [field_deserialize, is_key] : field_deserializers)
                                        field_deserialize(is_key ? keys_column : values_column, decoder);
                            }
                            offsets.push_back(offsets.back() + total);
                        };

                        SerializationMap::readMapSafe(column, read_map);
                        return true;
                    };
                }
            }
            break;
        case avro::AVRO_UNION:
        {
            if (root_node->leaves() == 1)
            {
                auto nested_deserialize = createDeserializeFn(root_node->leafAt(0), target_type, path);
                return [nested_deserialize](IColumn & column, avro::Decoder & decoder)
                {
                    readUnionIndex(decoder, 1);
                    nested_deserialize(column, decoder);
                    return true;
                };
            }

            if (root_node->leaves() == 2
                && (root_node->leafAt(0)->type() == avro::AVRO_NULL || root_node->leafAt(1)->type() == avro::AVRO_NULL))
            {
                int non_null_union_index = root_node->leafAt(0)->type() == avro::AVRO_NULL ? 1 : 0;
                if (auto variant_deserialize = tryCreateVariantDeserializeFn(root_node->leafAt(non_null_union_index), target_type))
                {
                    return [non_null_union_index, variant_deserialize, target_type](IColumn & column, avro::Decoder & decoder)
                    {
                        if (readUnionIndex(decoder, 2) == static_cast<size_t>(non_null_union_index))
                            return variant_deserialize(column, decoder);
                        /// NULL, or an empty object for `JSON`, the same as a variant null.
                        if (target_type->isDefaultInsertTrivial())
                            column.insertDefault();
                        else
                            target_type->insertDefaultInto(column);
                        return true;
                    };
                }
                if (target.isNullable())
                {
                    auto nested_deserialize = createDeserializeFn(root_node->leafAt(non_null_union_index), removeNullable(target_type), path);
                    return [non_null_union_index, nested_deserialize](IColumn & column, avro::Decoder & decoder)
                    {
                        ColumnNullable & col = assert_cast<ColumnNullable &>(column);
                        if (readUnionIndex(decoder, 2) == static_cast<size_t>(non_null_union_index))
                        {
                            nested_deserialize(col.getNestedColumn(), decoder);
                            col.getNullMapData().push_back(false);
                        }
                        else
                        {
                            col.insertDefault();
                        }
                        return true;
                    };
                }
                if (null_as_default)
                {
                    auto nested_deserialize = createDeserializeFn(root_node->leafAt(non_null_union_index), target_type, path);
                    return [non_null_union_index, nested_deserialize, target_type](IColumn & column, avro::Decoder & decoder)
                    {
                        if (readUnionIndex(decoder, 2) == static_cast<size_t>(non_null_union_index))
                        {
                            nested_deserialize(column, decoder);
                            return true;
                        }
                        if (target_type->isDefaultInsertTrivial())
                            column.insertDefault();
                        else
                            target_type->insertDefaultInto(column);
                        return false;
                    };
                }

                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot insert Avro Union(Null, {}) into non-nullable type {}. To use default value on NULL, enable setting "
                    "input_format_null_as_default",
                    avro::toString(root_node->leafAt(non_null_union_index)->type()),
                    target_type->getName());
            }

            if (target.isVariant())
            {
                const auto & variant_type = assert_cast<const DataTypeVariant &>(*target_type);
                const auto & nested_types = variant_type.getVariants();

                using AvroUnionIndex = size_t;
                MapWithMemoryTracking<AvroUnionIndex, ColumnVariant::Discriminator> union_index_to_global_discriminator;
                VectorWithMemoryTracking<DeserializeFn> nested_deserializers;
                nested_deserializers.reserve(root_node->leaves());

                UnorderedSetWithMemoryTracking<ColumnVariant::Discriminator> used_discriminators;

                size_t non_null_size = 0;
                for (size_t i = 0; i != root_node->leaves(); ++i)
                    if (root_node->leafAt(static_cast<int>(i))->type() != avro::AVRO_NULL)
                        ++non_null_size;

                bool union_has_null = false;
                for (size_t i = 0; i != root_node->leaves(); ++i)
                {
                    const auto & avro_node = root_node->leafAt(static_cast<int>(i));
                    if (avro_node->type() == avro::AVRO_NULL)
                    {
                        union_has_null = true;
                        nested_deserializers.emplace_back();
                        union_index_to_global_discriminator.insert_or_assign(i, ColumnVariant::NULL_DISCRIMINATOR);
                        continue;
                    }
                    const auto branch_path = getAvroVariantAlternativePath(path, non_null_size, i);
                    const auto variant = AvroSchemaReader::avroNodeToDataType(avro_node, /*allow_nullable_tuple_type=*/true, uuid2_paths, branch_path);

                    /// The type of a branch is inferred with the `UUID2` paths of the file, the same way as by schema
                    /// inference, so an exact match is the alternative the branch was written from. A file without the
                    /// paths (written by another writer, or by an older version) has `UUID` for every Avro `uuid`, and a
                    /// destination given explicitly can have the other UUID type, so an alternative that differs only by
                    /// `UUID` and `UUID2` is compatible too. Prefer an alternative that is not taken by a previous branch,
                    /// so that the branches of `Variant(Tuple(x UUID), Tuple(x UUID2))` from a file without the paths,
                    /// which have the same inferred type, go to different alternatives, and an exact match over another one.
                    std::optional<ColumnVariant::Discriminator> exact_discriminator;
                    VectorWithMemoryTracking<ColumnVariant::Discriminator> compatible_discriminators;
                    for (size_t d = 0; d < nested_types.size(); ++d)
                    {
                        if (variant->equals(*nested_types[d]))
                        {
                            exact_discriminator = static_cast<ColumnVariant::Discriminator>(d);
                            continue;
                        }
                        auto replaced = replaceNestedTypesInPair(variant, nested_types[d], [](const DataTypePtr & left, const DataTypePtr & right) -> DataTypePtr
                        {
                            if (left->equals(*right))
                                return left;
                            if ((isUUID(left) && isUUID2(right)) || (isUUID2(left) && isUUID(right)))
                                return right;
                            return nullptr;
                        });
                        if (replaced && replaced->equals(*nested_types[d]))
                            compatible_discriminators.push_back(static_cast<ColumnVariant::Discriminator>(d));
                    }

                    std::optional<ColumnVariant::Discriminator> corresponding_discriminator;
                    if (exact_discriminator && !used_discriminators.contains(*exact_discriminator))
                        corresponding_discriminator = exact_discriminator;
                    for (auto d : compatible_discriminators)
                        if (!corresponding_discriminator && !used_discriminators.contains(d))
                            corresponding_discriminator = d;
                    if (!corresponding_discriminator)
                        corresponding_discriminator = exact_discriminator;
                    if (!corresponding_discriminator && !compatible_discriminators.empty())
                        corresponding_discriminator = compatible_discriminators.front();

                    if (!corresponding_discriminator)
                        throw Exception(
                            ErrorCodes::ILLEGAL_COLUMN,
                            "Destination {} and Avro Union containing {} are not compatible. If this is an issue, then let the Input "
                            "Format infer the schema from the Avro message instead of providing custom Variant type.",
                            variant_type.getName(),
                            variant->getName());

                    nested_deserializers.emplace_back(createDeserializeFn(avro_node, nested_types[*corresponding_discriminator], branch_path));
                    used_discriminators.insert(corresponding_discriminator.value());
                    union_index_to_global_discriminator.insert_or_assign(i, std::move(corresponding_discriminator.value()));
                }

                /// Named branches (records, enums, fixed) with identical structure map to the same variant,
                /// so compare distinct types, not branches.
                if (used_discriminators.size() != nested_types.size())
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The number of distinct (non-null) union types in Avro record ({}) does not match the number of types in "
                        "destination Variant type ({}).",
                        used_discriminators.size(),
                        nested_types.size());

                return [union_has_null,
                        deserializers = std::move(nested_deserializers),
                        discriminators_map = std::move(union_index_to_global_discriminator)](IColumn & column, avro::Decoder & decoder)
                {
                    auto & column_variant = assert_cast<ColumnVariant &>(column);

                    const AvroUnionIndex union_index = readUnionIndex(decoder, deserializers.size());
                    const auto global_discriminator = discriminators_map.at(union_index);
                    if (union_has_null && global_discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                    {
                        column_variant.insertDefault();
                        return true;
                    }

                    const auto local_discriminator = column_variant.localDiscriminatorByGlobal(global_discriminator);
                    auto & variant = column_variant.getVariantByLocalDiscriminator(local_discriminator);
                    deserializers[union_index](variant, decoder);

                    column_variant.getLocalDiscriminators().push_back(local_discriminator);
                    column_variant.getOffsets().push_back(variant.size() - 1);
                    return true;
                };
            }
            break;
        }
        case avro::AVRO_NULL:
            if (canContainNull(*target_type))
            {
                return [](IColumn & column, avro::Decoder & decoder)
                {
                    decoder.decodeNull();
                    column.insertDefault();
                    return true;
                };
            }
            else if (null_as_default)
            {
                return [target_type](IColumn & column, avro::Decoder & decoder)
                {
                    decoder.decodeNull();
                    if (target_type->isDefaultInsertTrivial())
                        column.insertDefault();
                    else
                        target_type->insertDefaultInto(column);
                    return false;
                };
            }
            else
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot insert Avro Null into non-nullable type {}. To use default value on NULL, enable setting "
                    "input_format_null_as_default", target_type->getName());
            }
        case avro::AVRO_ENUM:
            if (target.isString())
            {
                VectorWithMemoryTracking<std::string> symbols;
                symbols.reserve(root_node->names());
                for (int i = 0; i < static_cast<int>(root_node->names()); ++i)
                {
                    symbols.push_back(root_node->nameAt(i));
                }
                return [symbols](IColumn & column, avro::Decoder & decoder)
                {
                    size_t enum_index = decoder.decodeEnum();
                    if (enum_index >= symbols.size())
                    {
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Avro enum index {} is out of range, the schema has {} symbols", enum_index, symbols.size());
                    }
                    const auto & enum_symbol = symbols[enum_index];
                    column.insertData(enum_symbol.c_str(), enum_symbol.length());
                    return true;
                };
            }
            if (target.isEnum())
            {
                const auto & enum_type = dynamic_cast<const IDataTypeEnum &>(*target_type);
                Row symbol_mapping;
                for (int i = 0; i < static_cast<int>(root_node->names()); ++i)
                {
                    symbol_mapping.push_back(enum_type.castToValue(root_node->nameAt(i)));
                }
                return [symbol_mapping](IColumn & column, avro::Decoder & decoder)
                {
                    size_t enum_index = decoder.decodeEnum();
                    if (enum_index >= symbol_mapping.size())
                    {
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Avro enum index {} is out of range, the schema has {} symbols", enum_index, symbol_mapping.size());
                    }
                    column.insert(symbol_mapping[enum_index]);
                    return true;
                };
            }
            break;
        case avro::AVRO_FIXED:
        {
            size_t fixed_size = root_node->fixedSize();
            if (canBeDeserializedFromFixed(target_type, fixed_size))
            {
                return [tmp_fixed = std::vector<uint8_t>(fixed_size)](IColumn & column, avro::Decoder & decoder) mutable // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `avro::Decoder` returns and fills std::vector
                {
                    decoder.decodeFixed(tmp_fixed.size(), tmp_fixed);
                    column.insertData(reinterpret_cast<const char *>(tmp_fixed.data()), tmp_fixed.size());
                    return true;
                };
            }
            if (target.isUUID() || target.isUUID2())
            {
                if (fixed_size == sizeof(UUID))
                {
                    /// RFC 4122 binary form: 16 big-endian bytes.
                    return [tmp_fixed = std::vector<uint8_t>(sizeof(UUID)), is_uuid2 = target.isUUID2()](IColumn & column, avro::Decoder & decoder) mutable // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `avro::Decoder` returns and fills std::vector
                    {
                        decoder.decodeFixed(tmp_fixed.size(), tmp_fixed);
                        UUID uuid;
                        UUIDHelpers::getHighBytes(uuid) = unalignedLoadBigEndian<UInt64>(tmp_fixed.data());
                        UUIDHelpers::getLowBytes(uuid) = unalignedLoadBigEndian<UInt64>(tmp_fixed.data() + sizeof(UInt64));
                        /// UUID2 stores the two 64-bit halves swapped relative to the logical UUID value.
                        if (is_uuid2)
                            uuid = UUIDHelpers::swapHalves(uuid);
                        assert_cast<DataTypeUUID::ColumnType &>(column).insertValue(uuid);
                        return true;
                    };
                }
                return [tmp = std::vector<uint8_t>(), fixed_size, is_uuid2 = target.isUUID2()](IColumn & column, avro::Decoder & decoder) mutable // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `avro::Decoder` returns and fills std::vector
                {
                    decoder.decodeFixed(fixed_size, tmp);
                    if (tmp.size() != 36)
                        throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Cannot parse UUID from Avro type Fixed of size {}, expected size 16 (binary) or 36 (text)", fixed_size);

                    UUID uuid = parseUUID({reinterpret_cast<const UInt8 *>(tmp.data()), tmp.size()});
                    /// UUID2 stores the two 64-bit halves swapped relative to the logical UUID value.
                    if (is_uuid2)
                        uuid = UUIDHelpers::swapHalves(uuid);
                    assert_cast<DataTypeUUID::ColumnType &>(column).insertValue(uuid);
                    return true;
                };
            }
            if (target.isDecimal32())
                return createDecimalDeserializeFn<DataTypeDecimal32>(root_node, target_type, true);
            if (target.isDecimal64())
                return createDecimalDeserializeFn<DataTypeDecimal64>(root_node, target_type, true);
            if (target.isDecimal128())
                return createDecimalDeserializeFn<DataTypeDecimal128>(root_node, target_type, true);
            if (target.isDecimal256())
                return createDecimalDeserializeFn<DataTypeDecimal256>(root_node, target_type, true);
            if (target.isDecimal512())
                return createDecimalDeserializeFn<DataTypeDecimal512>(root_node, target_type, true);
            if (target.isDateTime64())
                return createDecimalDeserializeFn<DataTypeDateTime64>(root_node, target_type, true);
            break;
        }
        case avro::AVRO_SYMBOLIC:
        {
            const auto & sym_name = root_node->name().fullname();
            if (!symbolic_deserialize_guard.insert(sym_name).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Recursive Avro schema is not supported: type '{}' references itself", sym_name);
            auto result = createDeserializeFn(avro::resolveSymbol(root_node), target_type, path);
            symbolic_deserialize_guard.erase(sym_name);
            return result;
        }
        case avro::AVRO_RECORD:
        {
            if (target.isTuple())
            {
                const DataTypeTuple & tuple_type = assert_cast<const DataTypeTuple &>(*target_type);
                const auto & nested_types = tuple_type.getElements();
                VectorWithMemoryTracking<std::pair<DeserializeFn, size_t>> nested_deserializers;
                nested_deserializers.reserve(root_node->leaves());
                if (root_node->leaves() != nested_types.size())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "The number of leaves in record doesn't match the number of elements in tuple");

                for (int i = 0; i != static_cast<int>(root_node->leaves()); ++i)
                {
                    const auto & name = root_node->nameAt(i);
                    size_t pos = tuple_type.getPositionByName(name);
                    auto nested_deserializer = createDeserializeFn(root_node->leafAt(i), nested_types[pos], appendAvroUUID2Path(path, name));
                    nested_deserializers.emplace_back(nested_deserializer, pos);
                }

                return [nested_deserializers](IColumn & column, avro::Decoder & decoder)
                {
                    ColumnTuple & column_tuple = assert_cast<ColumnTuple &>(column);
                    /// Do not copy the column vector — copying the `WrappedPtr`s bumps each
                    /// element's `use_count()` to 2, which then trips `chassert(use_count() == 1)`
                    /// in `WrappedPtr::operator*` -> `assumeMutableRef` inside the deserializer.
                    /// Access elements directly via `getColumn` to keep `use_count == 1`.
                    auto read_tuple=[&]()
                    {
                        for (const auto & [nested_deserializer, pos] : nested_deserializers)
                            nested_deserializer(column_tuple.getColumn(pos), decoder);
                    };
                    SerializationTuple::readElementsSafe(column, read_tuple);
                    return true;
                };
            }
            if (auto variant_deserialize = tryCreateVariantDeserializeFn(root_node, target_type))
                return variant_deserialize;
            break;
        }
        case avro::AVRO_MAP:
        {
            if (target.isMap())
            {
                const auto & map_type = assert_cast<const DataTypeMap &>(*target_type);
                const auto & keys_type = map_type.getKeyType();
                const auto & values_type = map_type.getValueType();
                auto keys_source_type = root_node->leafAt(0);
                auto values_source_type = root_node->leafAt(1);
                auto keys_serialization = keys_type->getDefaultSerialization();
                auto keys_deserializer = [keys_serialization, this](IColumn & column, avro::Decoder & decoder)
                {
                    String key = decoder.decodeString();
                    ReadBufferFromString buf(key);
                    keys_serialization->deserializeWholeText(column, buf, settings);
                    return true;
                };

                auto values_deserializer = createDeserializeFn(values_source_type, values_type, appendAvroUUID2Path(path, "value"));
                return [keys_deserializer, values_deserializer](IColumn & column, avro::Decoder & decoder)
                {
                    ColumnMap & column_map = assert_cast<ColumnMap &>(column);
                    ColumnArray & column_array = column_map.getNestedColumn();
                    ColumnArray::Offsets & offsets = column_array.getOffsets();
                    ColumnTuple & nested_columns = column_map.getNestedData();
                    IColumn & keys_column = nested_columns.getColumn(0);
                    IColumn & values_column = nested_columns.getColumn(1);
                    auto read_map = [&]()
                    {
                        size_t total = 0;
                        for (size_t n = decoder.mapStart(); n != 0; n = decoder.mapNext())
                        {
                            total += n;
                            for (size_t i = 0; i < n; ++i)
                            {
                                keys_deserializer(keys_column, decoder);
                                values_deserializer(values_column, decoder);
                            }
                        }
                        offsets.push_back(offsets.back() + total);
                    };

                    SerializationMap::readMapSafe(column, read_map);
                    return true;
                };
            }
            break;
        }
        default:
            break;
    }

    if (target.isNullable())
    {
        auto nested_deserialize = createDeserializeFn(root_node, removeNullable(target_type), path);
        return [nested_deserialize](IColumn & column, avro::Decoder & decoder)
        {
            ColumnNullable & col = assert_cast<ColumnNullable &>(column);
            nested_deserialize(col.getNestedColumn(), decoder);
            col.getNullMapData().push_back(false);
            return true;
        };
    }

    throw Exception(ErrorCodes::ILLEGAL_COLUMN,
        "Type {} is not compatible with Avro {}:\n{}",
        target_type->getName(), avro::toString(root_node->type()), nodeToJSON(root_node));
}

size_t AvroDeserializer::readUnionIndex(avro::Decoder & decoder, size_t num_branches)
{
    size_t index = decoder.decodeUnionIndex();
    if (index >= num_branches)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Union index out of boundary: got {}, the number of branches is {}", index, num_branches);
    return index;
}

AvroDeserializer::SkipFn AvroDeserializer::createSkipFn(const avro::NodePtr & root_node)
{
    checkStackSize();

    switch (root_node->type())
    {
        case avro::AVRO_STRING:
            return [](avro::Decoder & decoder) { decoder.skipString(); };
        case avro::AVRO_BYTES:
            return [](avro::Decoder & decoder) { decoder.skipBytes(); };
        case avro::AVRO_INT:
            return [](avro::Decoder & decoder) { decoder.decodeInt(); };
        case avro::AVRO_LONG:
            return [](avro::Decoder & decoder) { decoder.decodeLong(); };
        case avro::AVRO_FLOAT:
            return [](avro::Decoder & decoder) { decoder.decodeFloat(); };
        case avro::AVRO_DOUBLE:
            return [](avro::Decoder & decoder) { decoder.decodeDouble(); };
        case avro::AVRO_BOOL:
            return [](avro::Decoder & decoder) { decoder.decodeBool(); };
        case avro::AVRO_ARRAY:
        {
            auto nested_skip_fn = createSkipFn(root_node->leafAt(0));
            return [nested_skip_fn](avro::Decoder & decoder)
            {
                for (size_t n = decoder.arrayStart(); n != 0; n = decoder.arrayNext())
                {
                    for (size_t i = 0; i < n; ++i)
                    {
                        nested_skip_fn(decoder);
                    }
                }
            };
        }
        case avro::AVRO_UNION:
        {
            VectorWithMemoryTracking<SkipFn> union_skip_fns;
            union_skip_fns.reserve(root_node->leaves());
            for (int i = 0; i < static_cast<int>(root_node->leaves()); ++i)
            {
                union_skip_fns.push_back(createSkipFn(root_node->leafAt(i)));
            }
            return [union_skip_fns](avro::Decoder & decoder)
            {
                union_skip_fns[readUnionIndex(decoder, union_skip_fns.size())](decoder);
            };
        }
        case avro::AVRO_NULL:
            return [](avro::Decoder & decoder) { decoder.decodeNull(); };
        case avro::AVRO_ENUM:
            return [](avro::Decoder & decoder) { decoder.decodeEnum(); };
        case avro::AVRO_FIXED:
        {
            auto fixed_size = root_node->fixedSize();
            return [fixed_size](avro::Decoder & decoder) { decoder.skipFixed(fixed_size); };
        }
        case avro::AVRO_MAP:
        {
            auto value_skip_fn = createSkipFn(root_node->leafAt(1));
            return [value_skip_fn](avro::Decoder & decoder)
            {
                for (size_t n = decoder.mapStart(); n != 0; n = decoder.mapNext())
                {
                    for (size_t i = 0; i < n; ++i)
                    {
                        decoder.skipString();
                        value_skip_fn(decoder);
                    }
                }
            };
        }
        case avro::AVRO_RECORD:
        {
            VectorWithMemoryTracking<SkipFn> field_skip_fns;
            field_skip_fns.reserve(root_node->leaves());
            for (int i = 0; i < static_cast<int>(root_node->leaves()); ++i)
            {
                field_skip_fns.push_back(createSkipFn(root_node->leafAt(i)));
            }
            return [field_skip_fns](avro::Decoder & decoder)
            {
                for (const auto & skip_fn : field_skip_fns)
                    skip_fn(decoder);
            };
        }
        case avro::AVRO_SYMBOLIC:
        {
            auto [it, inserted] = symbolic_skip_fn_map.emplace(root_node->name(), SkipFn{});
            if (inserted)
            {
                it->second = createSkipFn(avro::resolveSymbol(root_node));
            }
            return [&skip_fn = it->second](avro::Decoder & decoder)
            {
                checkStackSize();
                skip_fn(decoder);
            };
        }
        default:
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unsupported Avro type {} ({})", root_node->name().fullname(), int(root_node->type()));
    }
}

void AvroDeserializer::Action::deserializeNested(MutableColumns & columns, avro::Decoder & decoder, RowReadExtension & ext) const
{
    /// We should deserialize all nested columns together, because
    /// in avro we have single row Array(Record) and we can
    /// deserialize it once.

    VectorWithMemoryTracking<ColumnArray::Offsets *> arrays_offsets;
    arrays_offsets.reserve(nested_column_indexes.size());
    VectorWithMemoryTracking<IColumn *> nested_columns;
    nested_columns.reserve(nested_column_indexes.size());
    for (size_t index : nested_column_indexes)
    {
        ColumnArray & column_array = assert_cast<ColumnArray &>(*columns[index]);
        arrays_offsets.push_back(&column_array.getOffsets());
        nested_columns.push_back(&column_array.getData());
    }

    size_t total = 0;
    for (size_t n = decoder.arrayStart(); n != 0; n = decoder.arrayNext())
    {
        total += n;
        for (size_t i = 0; i < n; ++i)
        {
            size_t read_index = 0;
            for (const auto & field_action : nested_field_actions)
            {
                if (const auto * deserialize = std::get_if<DeserializeFn>(&field_action))
                {
                    ext.read_columns[nested_column_indexes[read_index]] = (*deserialize)(*nested_columns[read_index], decoder);
                    ++read_index;
                }
                else
                    std::get<SkipFn>(field_action)(decoder);
            }
        }
    }

    for (auto & offsets : arrays_offsets)
        offsets->push_back(offsets->back() + total);
}

static inline std::string concatPath(const std::string & a, const std::string & b)
{
    return a.empty() ? b : a + "." + b;
}

AvroDeserializer::Action AvroDeserializer::createAction(
    const Block & header, const avro::NodePtr & node, const std::string & current_path, const std::string & uuid2_path)
{
    checkStackSize();

    if (node->type() == avro::AVRO_SYMBOLIC)
    {
        /// continue traversal only if some column name starts with current_path
        auto keep_going = std::any_of(header.begin(), header.end(), [&current_path](const ColumnWithTypeAndName & col)
        {
            return col.name.starts_with(current_path);
        });
        auto resolved_node = avro::resolveSymbol(node);

        /// When we do not need to descend into the referenced type, take the safe skip path.
        /// `createSkipFn` handles cyclic symbolic references via `symbolic_skip_fn_map` (lazy
        /// placeholder that is filled in on first resolution). So legitimately recursive
        /// schemas (e.g. a LinkedList with optional self-reference) are still readable when
        /// the requested columns do not traverse into the cycle.
        if (!keep_going)
            return AvroDeserializer::Action(createSkipFn(resolved_node));

        /// If we do need to descend, we cannot build a finite deserializer when the same
        /// symbolic reference appears on the current path — that would require infinite
        /// unrolling. Guard with a path-stack (insert on entry, erase on exit) so sibling
        /// re-uses of the same named type are allowed, and only back-edges are rejected.
        const auto & sym_name = node->name().fullname();
        if (!symbolic_deserialize_guard.insert(sym_name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Recursive Avro schema is not supported: type '{}' references itself", sym_name);
        Action result = createAction(header, resolved_node, current_path, uuid2_path);
        symbolic_deserialize_guard.erase(sym_name);
        return result;
    }

    if (header.has(current_path) && !absent_columns.contains(current_path))
    {
        auto target_column_idx = header.getPositionByName(current_path);
        if (column_bound[target_column_idx])
            return AvroDeserializer::Action(createSkipFn(node));
        const auto & column = header.getByPosition(target_column_idx);
        try
        {
            current_column_name = column.name;
            AvroDeserializer::Action action(static_cast<int>(target_column_idx), createDeserializeFn(node, column.type, uuid2_path));
            column_found[target_column_idx] = true;
            column_bound[target_column_idx] = true;
            return action;
        }
        catch (Exception & e)
        {
            e.addMessage("column " + column.name);
            throw;
        }
    }
    else if (node->type() == avro::AVRO_RECORD)
    {
        VectorWithMemoryTracking<AvroDeserializer::Action> field_actions(node->leaves());
        /// A top-level field named like a column is read for it, not a nested path of the same name: a column shadows a subcolumn.
        auto shadows_nested_paths = [&](int i) { return current_path.empty() && header.has(node->nameAt(i)); };
        for (bool shadowing_fields : {true, false})
        {
            for (int i = 0; i < static_cast<int>(node->leaves()); ++i)
            {
                if (shadows_nested_paths(i) != shadowing_fields)
                    continue;
                const auto & field_node = node->leafAt(i);
                const auto & field_name = node->nameAt(i);
                field_actions[i] = createAction(header, field_node, concatPath(current_path, field_name), appendAvroUUID2Path(uuid2_path, field_name));
            }
        }
        return AvroDeserializer::Action::recordAction(field_actions);
    }
    else if (node->type() == avro::AVRO_UNION)
    {
        /// Only one branch is read per row, so each one starts from the columns bound before the union.
        const auto bound_before_union = column_bound;
        auto bound_in_any_branch = column_bound;
        VectorWithMemoryTracking<AvroDeserializer::Action> branch_actions(node->leaves());
        for (int i = 0; i < static_cast<int>(node->leaves()); ++i)
        {
            column_bound = bound_before_union;
            const auto & branch_node = node->leafAt(i);
            const auto & branch_name = nodeName(branch_node);
            branch_actions[i] = createAction(header, branch_node, concatPath(current_path, branch_name), appendAvroUUID2Path(uuid2_path, branch_name));
            for (size_t j = 0; j < column_bound.size(); ++j)
                bound_in_any_branch[j] = bound_in_any_branch[j] || column_bound[j];
        }
        column_bound = std::move(bound_in_any_branch);
        return AvroDeserializer::Action::unionAction(branch_actions);
    }
    else if (node->type() == avro::AVRO_ARRAY)
    {
        /// If header doesn't have column with current_path name and node is Array(Record),
        /// check if we have a flattened Nested table with such name.
        Names nested_names = Nested::getAllNestedColumnsForTable(header, current_path);
        std::erase_if(
            nested_names,
            [&](const String & name) { return absent_columns.contains(name) || column_bound[header.getPositionByName(name)]; });
        auto nested_avro_node = node->leafAt(0);
        if (nested_names.empty() || nested_avro_node->type() != avro::AVRO_RECORD)
            return AvroDeserializer::Action(createSkipFn(node));

        /// Check that all nested columns are Arrays.
        UnorderedMapWithMemoryTracking<String, DataTypePtr> nested_types;
        for (const auto & name : nested_names)
        {
            auto type = header.getByName(name).type;
            if (!isArray(type))
                return AvroDeserializer::Action(createSkipFn(node));
            nested_types[Nested::splitName(name).second] = assert_cast<const DataTypeArray *>(type.get())->getNestedType();
        }

        /// Read or skip every field in Avro schema order to keep the decoder at the next record boundary.
        VectorWithMemoryTracking<Action::NestedFieldAction> nested_field_actions;
        nested_field_actions.reserve(nested_avro_node->leaves());
        VectorWithMemoryTracking<size_t> nested_indexes;
        nested_indexes.reserve(nested_types.size());
        for (int i = 0; i != static_cast<int>(nested_avro_node->leaves()); ++i)
        {
            const auto & name = nested_avro_node->nameAt(i);
            const auto & field = nested_avro_node->leafAt(i);
            const auto type = nested_types.find(name);
            if (type == nested_types.end())
            {
                nested_field_actions.emplace_back(createSkipFn(field));
                continue;
            }

            current_column_name = Nested::concatenateName(current_path, name);
            const size_t nested_column_index = header.getPositionByName(current_column_name);
            nested_field_actions.emplace_back(
                createDeserializeFn(field, type->second, appendAvroUUID2Path(appendAvroUUID2Path(uuid2_path, "element"), name)));
            nested_indexes.push_back(nested_column_index);
            column_found[nested_column_index] = true;
        }

        for (size_t index : nested_indexes)
            column_bound[index] = true;
        return AvroDeserializer::Action(std::move(nested_indexes), std::move(nested_field_actions));
    }
    else
    {
        return AvroDeserializer::Action(createSkipFn(node));
    }
}

AvroDeserializer::AvroDeserializer(DataTypePtr data_type, const std::string & column_name, const avro::ValidSchema & schema, bool allow_missing_fields, bool null_as_default_, const FormatSettings & settings_)
    : null_as_default(null_as_default_), settings(settings_)
{
    const auto & schema_root = schema.root();
    if (schema_root->type() != avro::AVRO_RECORD)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Root schema must be a record");

    Block header;
    header.insert({data_type->createColumn(), data_type, column_name});

    column_types = header.getDataTypes();
    column_found.resize(header.columns());
    column_bound.resize(header.columns());
    row_action = createAction(header, schema_root, column_name, appendAvroUUID2Path(/*path=*/"", column_name));
    // fail on missing fields when allow_missing_fields = false
    if (!allow_missing_fields)
    {
        for (size_t i = 0; i < header.columns(); ++i)
        {
            if (!column_found[i])
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Field {} not found in Avro schema", header.getByPosition(i).name);
        }
    }

}

AvroDeserializer::AvroDeserializer(
    const Block & header,
    const avro::ValidSchema & schema,
    bool allow_missing_fields,
    bool null_as_default_,
    const FormatSettings & settings_,
    const NameSet & absent_columns_,
    const NameSet & absent_columns_without_default,
    const ColumnMapper * column_mapper,
    UnorderedSetWithMemoryTracking<String> uuid2_paths_)
    : absent_columns(absent_columns_), null_as_default(null_as_default_), settings(settings_), uuid2_paths(std::move(uuid2_paths_))
{
    const auto & schema_root = schema.root();
    if (schema_root->type() != avro::AVRO_RECORD)
    {
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Root schema must be a record");
    }

    if (column_mapper && column_mapper->hasIcebergInitialDefaults())
    {
        absent_column_defaults.resize(header.columns());
        for (size_t i = 0; i < header.columns(); ++i)
        {
            const auto & column = header.getByPosition(i);
            if (!absent_columns.contains(column.name) || absent_columns_without_default.contains(column.name))
                continue;
            /// A column of the header, or the field that has it as a subcolumn.
            if (auto value = column_mapper->getIcebergInitialDefault(
                    column_mapper->getIcebergFieldPath(column.name), column.name, column.type, ColumnMapper::IcebergPathKind::Column))
                absent_column_defaults[i] = std::move(*value);
        }
    }

    column_types = header.getDataTypes();
    column_found.resize(header.columns());
    column_bound.resize(header.columns());
    row_action = createAction(header, schema_root);
    // fail on missing fields when allow_missing_fields = false
    if (!allow_missing_fields)
    {
        for (size_t i = 0; i < header.columns(); ++i)
        {
            if (!column_found[i] && !absent_columns.contains(header.getByPosition(i).name))
            {
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Field {} not found in Avro schema", header.getByPosition(i).name);
            }
        }
    }
}

void AvroDeserializer::deserializeRow(MutableColumns & columns, avro::Decoder & decoder, RowReadExtension & ext) const
{
    size_t row = columns[0]->size() + 1;
    ext.read_columns.assign(columns.size(), false);
    row_action.execute(columns, decoder, ext);
    for (size_t i = 0; i < ext.read_columns.size(); ++i)
    {
        /// Insert default in missing columns.
        if (columns[i]->size() == row)
            continue;
        if (i < absent_column_defaults.size() && absent_column_defaults[i])
        {
            columns[i]->insert(*absent_column_defaults[i]);
            ext.read_columns[i] = true;
        }
        else
            column_types[i]->insertDefaultInto(*columns[i]);
    }
}

AvroRowInputFormat::AvroRowInputFormat(SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & format_settings_)
    : IRowInputFormat(std::move(header_), in_, std::move(params_)), format_settings(format_settings_)
{
}

namespace
{

void collectIcebergFieldIds(const Poco::Dynamic::Var & schema, UnorderedSetWithMemoryTracking<Int64> & field_ids)
{
    checkStackSize();

    if (schema.type() == typeid(Poco::JSON::Array::Ptr))
    {
        for (const auto & element : *schema.extract<Poco::JSON::Array::Ptr>())
            collectIcebergFieldIds(element, field_ids);
    }
    else if (schema.type() == typeid(Poco::JSON::Object::Ptr))
    {
        for (const auto & [key, value] : *schema.extract<Poco::JSON::Object::Ptr>())
        {
            if (key == "field-id" || key == "element-id" || key == "key-id" || key == "value-id")
            {
                if (value.isInteger())
                    field_ids.insert(value.convert<Int64>());
            }
            else
                collectIcebergFieldIds(value, field_ids);
        }
    }
}

/// A record of an Avro schema written for Iceberg: whether all its fields have field ids, and their ids.
struct IcebergAvroRecord
{
    bool all_fields_have_ids = true;
    UnorderedSetWithMemoryTracking<Int64> field_ids;
};

/// The key of the top-level record in `IcebergAvroRecords`; Iceberg field ids are positive.
constexpr Int64 ICEBERG_AVRO_ROOT_RECORD = std::numeric_limits<Int64>::min();

/// The records of an Avro schema by the field id of the field, list element or map value that has them.
using IcebergAvroRecords = UnorderedMapWithMemoryTracking<Int64, IcebergAvroRecord>;

std::optional<Int64> getIcebergId(const Poco::JSON::Object::Ptr & object, const String & key)
{
    if (!object->has(key) || !object->get(key).isInteger())
        return {};
    return object->get(key).convert<Int64>();
}

void collectIcebergAvroRecords(const Poco::Dynamic::Var & type, std::optional<Int64> owner_id, IcebergAvroRecords & records)
{
    checkStackSize();

    if (type.type() == typeid(Poco::JSON::Array::Ptr))
    {
        /// A union, like `["null", {"type": "record", ...}]`.
        for (const auto & branch : *type.extract<Poco::JSON::Array::Ptr>())
            collectIcebergAvroRecords(branch, owner_id, records);
        return;
    }
    if (type.type() != typeid(Poco::JSON::Object::Ptr))
        return;

    const auto & object = type.extract<Poco::JSON::Object::Ptr>();
    const String kind = object->has("type") && object->get("type").isString() ? object->getValue<String>("type") : String{};
    if (kind == "record")
    {
        auto fields = object->getArray("fields");
        IcebergAvroRecord record;
        for (size_t i = 0; fields && i < fields->size(); ++i)
        {
            auto field = fields->getObject(static_cast<unsigned>(i));
            if (!field)
            {
                record.all_fields_have_ids = false;
                continue;
            }
            auto field_id = getIcebergId(field, "field-id");
            if (field_id)
                record.field_ids.insert(*field_id);
            else
                record.all_fields_have_ids = false;
            if (field->has("type"))
                collectIcebergAvroRecords(field->get("type"), field_id, records);
        }
        if (owner_id)
            records[*owner_id] = std::move(record);
    }
    else if (kind == "array" && object->has("items"))
        collectIcebergAvroRecords(object->get("items"), getIcebergId(object, "element-id"), records);
    else if (kind == "map" && object->has("values"))
        collectIcebergAvroRecords(object->get("values"), getIcebergId(object, "value-id"), records);
}

/// Whether the field `path` of the storage encoding is proven absent from the file: the record that would have it identifies all
/// its fields by id and none of them has its id, or the struct, list or map that would have it is absent itself.
bool isAbsentFromIcebergAvroFile(
    const String & path, const ColumnMapper & column_mapper, const IcebergAvroRecords & records,
    const UnorderedSetWithMemoryTracking<Int64> & file_field_ids)
{
    const auto & storage_encoding = column_mapper.getStorageColumnEncoding();
    auto field_id = storage_encoding.find(path);
    if (field_id == storage_encoding.end())
        return false;

    const String parent = column_mapper.getIcebergParentPath(path);
    Int64 container_id = ICEBERG_AVRO_ROOT_RECORD;
    if (!parent.empty())
    {
        auto parent_id = storage_encoding.find(parent);
        if (parent_id == storage_encoding.end())
            return false;
        container_id = parent_id->second;
    }

    if (auto record = records.find(container_id); record != records.end())
        return record->second.all_fields_have_ids && !record->second.field_ids.contains(field_id->second);
    /// A list element or a map key or value of a stored list or map, or a field of a record that is not found by its id.
    if (parent.empty() || file_field_ids.contains(container_id))
        return false;
    return isAbsentFromIcebergAvroFile(parent, column_mapper, records, file_field_ids);
}

/// Iceberg reads a field whose id is not in a data file as NULL. Returns the columns of `header` whose field (the field that has
/// it, for a subcolumn) is proven absent from the file by `isAbsentFromIcebergAvroFile`. Those of them in a struct that is absent
/// too and has no struct default are NULL whatever their `initial-default`: they are also added to `columns_without_default`.
NameSet getColumnsAbsentFromIcebergFile(
    const Block & header,
    const ColumnMapper & column_mapper,
    const std::map<std::string, std::vector<uint8_t>> & metadata, // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `avro::DataFileReaderBase::metadata` returns std::map
    NameSet & columns_without_default)
{
    auto it = metadata.find("avro.schema");
    if (it == metadata.end())
        return {};

    String schema_json(it->second.begin(), it->second.end());
    if (!schema_json.contains("\"field-id\""))
        return {};

    Poco::JSON::Parser parser;
    auto root = parser.parse(schema_json);
    if (root.type() != typeid(Poco::JSON::Object::Ptr))
        return {};

    IcebergAvroRecords records;
    collectIcebergAvroRecords(root, ICEBERG_AVRO_ROOT_RECORD, records);
    auto root_record = records.find(ICEBERG_AVRO_ROOT_RECORD);
    if (root_record == records.end() || root_record->second.field_ids.empty() || !root_record->second.all_fields_have_ids)
        return {};

    UnorderedSetWithMemoryTracking<Int64> file_field_ids;
    collectIcebergFieldIds(root, file_field_ids);

    NameSet result;
    const auto & storage_encoding = column_mapper.getStorageColumnEncoding();
    for (const auto & column : header)
    {
        const String field = column_mapper.getIcebergFieldPath(column.name);
        if (!isAbsentFromIcebergAvroFile(field, column_mapper, records, file_field_ids))
            continue;
        result.insert(column.name);
        String child = field;
        for (String parent = column_mapper.getIcebergParentPath(child); !parent.empty(); parent = column_mapper.getIcebergParentPath(child))
        {
            auto parent_id = storage_encoding.find(parent);
            if (parent_id == storage_encoding.end() || file_field_ids.contains(parent_id->second))
                break;
            /// The struct is the one that has the field `child`, not a column that has its dot-joined name.
            const Field * parent_default = column_mapper.getIcebergInitialDefault(parent, column_mapper.getIcebergParentKind(child));
            if (!parent_default || parent_default->getType() != Field::Types::Tuple)
            {
                columns_without_default.insert(column.name);
                break;
            }
            child = parent;
        }
    }
    return result;
}

}

void AvroRowInputFormat::readPrefix()
{
    file_reader_ptr = std::make_unique<avro::DataFileReaderBase>(
        std::make_unique<AvroInputStreamReadBufferAdapter>(*in), MAX_AVRO_SCHEMA_DEPTH);
    NameSet absent_columns;
    NameSet absent_columns_without_default;
    if (column_mapper)
    {
        absent_columns = getColumnsAbsentFromIcebergFile(
            output.getHeader(), *column_mapper, file_reader_ptr->metadata(), absent_columns_without_default);
        /// Iceberg row lineage columns are stored only by a rewritten data file: a file without them reads them as NULL.
        size_t index = 0;
        for (const auto * name : {"_row_id", "_last_updated_sequence_number"})
        {
            if (output.getHeader().has(name) && !column_mapper->getStorageColumnEncoding().contains(name)
                && !file_reader_ptr->dataSchema().root()->nameIndex(name, index))
                absent_columns.insert(name);
        }
    }
    deserializer_ptr = std::make_unique<AvroDeserializer>(
        output.getHeader(),
        file_reader_ptr->dataSchema(),
        format_settings.avro.allow_missing_fields,
        format_settings.null_as_default,
        format_settings,
        absent_columns,
        absent_columns_without_default,
        column_mapper.get(),
        AvroSchemaReader::readUUID2Paths(file_reader_ptr->metadata(), format_settings));
    file_reader_ptr->init();
}

bool AvroRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & ext)
{
    if (file_reader_ptr->hasMore())
    {
        file_reader_ptr->decr();
        deserializer_ptr->deserializeRow(columns, file_reader_ptr->decoder(), ext);
        return true;
    }
    return false;
}

/// A count taken from the block headers is only sound while the library checks every declared count against the payload.
bool AvroRowInputFormat::supportsCountRows() const
{
    return file_reader_ptr && file_reader_ptr->checksDeclaredObjectCount();
}

size_t AvroRowInputFormat::countRows(size_t max_block_size)
{
    size_t num_rows = 0;
    while (file_reader_ptr->hasMore() && num_rows < max_block_size)
    {
        file_reader_ptr->decr();
        file_reader_ptr->decoder().drain();
        ++num_rows;
    }

    return num_rows;
}

static uint32_t readConfluentSchemaId(ReadBuffer & in)
{
    uint8_t magic = 0;
    uint32_t schema_id = 0;

    try
    {
        readBinaryBigEndian(magic, in);
        readBinaryBigEndian(schema_id, in);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CANNOT_READ_ALL_DATA)
        {
            /* empty or incomplete message without Avro Confluent magic number or schema id */
            throw Exception(ErrorCodes::INCORRECT_DATA, "Missing AvroConfluent magic byte or schema identifier.");
        }
        throw;
    }

    if (magic != 0x00)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid magic byte before AvroConfluent schema identifier. "
            "Must be zero byte, found {} instead", int(magic));
    }

    return schema_id;
}

AvroConfluentRowInputFormat::AvroConfluentRowInputFormat(
    SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & format_settings_)
    : IRowInputFormat(std::move(header_), in_, std::move(params_))
    , schema_registry(getConfluentSchemaRegistry(format_settings_))
    , format_settings(format_settings_)

{
}

void AvroConfluentRowInputFormat::readPrefix()
{
    input_stream = std::make_unique<AvroInputStreamReadBufferAdapter>(*in);
    decoder = avro::binaryDecoder();
    decoder->init(*input_stream);
}

bool AvroConfluentRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & ext)
{
    if (in->eof())
    {
        return false;
    }
    // skip tombstone records (kafka messages with null value)
    if (in->available() == 0)
    {
        return false;
    }
    SchemaId schema_id = readConfluentSchemaId(*in);
    const auto & deserializer = getOrCreateDeserializer(schema_id);
    deserializer.deserializeRow(columns, *decoder, ext);
    decoder->drain();
    return true;
}

void AvroConfluentRowInputFormat::syncAfterError()
{
    // skip until the end of current kafka message
    in->tryIgnore(in->available());
}

const AvroDeserializer & AvroConfluentRowInputFormat::getOrCreateDeserializer(SchemaId schema_id)
{
    auto it = deserializer_cache.find(schema_id);
    if (it == deserializer_cache.end())
    {
        auto schema = schema_registry->getSchema(
            schema_id,
            format_settings.avro.schema_registry_timeouts,
            format_settings.avro.schema_registry_retry);
        it = deserializer_cache.try_emplace(
            schema_id, output.getHeader(), schema, format_settings.avro.allow_missing_fields, format_settings.null_as_default, format_settings).first;
    }
    return it->second;
}

AvroSchemaReader::AvroSchemaReader(ReadBuffer & in_, bool confluent_, const FormatSettings & format_settings_)
    : ISchemaReader(in_), confluent(confluent_), format_settings(format_settings_)
{
}

NamesAndTypesList AvroSchemaReader::readSchema()
{
    avro::NodePtr root_node;
    UnorderedSetWithMemoryTracking<String> uuid2_paths;
    if (confluent)
    {
        UInt32 schema_id = readConfluentSchemaId(in);
        root_node = getConfluentSchemaRegistry(format_settings)->getSchema(
            schema_id,
            format_settings.avro.schema_registry_timeouts,
            format_settings.avro.schema_registry_retry).root();
    }
    else
    {
        auto file_reader_ptr = std::make_unique<avro::DataFileReaderBase>(
            std::make_unique<AvroInputStreamReadBufferAdapter>(in), MAX_AVRO_SCHEMA_DEPTH);
        root_node = file_reader_ptr->dataSchema().root();
        uuid2_paths = readUUID2Paths(file_reader_ptr->metadata(), format_settings);
    }

    if (root_node->type() != avro::Type::AVRO_RECORD)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Root schema must be a record");

    NamesAndTypesList names_and_types;
    for (int i = 0; i != static_cast<int>(root_node->leaves()); ++i)
    {
        checkStackSize();
        UnorderedSetWithMemoryTracking<std::string> seen_names;
        names_and_types.emplace_back(
            root_node->nameAt(i),
            avroNodeToDataTypeImpl(
                root_node->leafAt(i), seen_names, format_settings.schema_inference_allow_nullable_tuple_type, uuid2_paths, appendAvroUUID2Path(/*path=*/"", root_node->nameAt(i))));
    }

    return names_and_types;
}

UnorderedSetWithMemoryTracking<String> AvroSchemaReader::readUUID2Paths(
    const std::map<std::string, std::vector<uint8_t>> & metadata, const FormatSettings & format_settings) /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the type of `avro::DataFileReaderBase::metadata`
{
    UnorderedSetWithMemoryTracking<String> uuid2_paths;
    auto it = metadata.find(AVRO_UUID2_PATHS_METADATA_KEY);
    if (it == metadata.end())
        return uuid2_paths;

    ReadBufferFromMemory buf(reinterpret_cast<const char *>(it->second.data()), it->second.size());
    assertChar('[', buf);
    if (!checkChar(']', buf))
    {
        do
        {
            String uuid2_path;
            readJSONString(uuid2_path, buf, format_settings.json);
            uuid2_paths.insert(std::move(uuid2_path));
        } while (checkChar(',', buf));
        assertChar(']', buf);
    }
    assertEOF(buf);
    return uuid2_paths;
}

DataTypePtr AvroSchemaReader::avroNodeToDataType(avro::NodePtr node, bool allow_nullable_tuple_type)
{
    return avroNodeToDataType(node, allow_nullable_tuple_type, /*uuid2_paths=*/{}, /*path=*/{});
}

DataTypePtr AvroSchemaReader::avroNodeToDataType(
    const avro::NodePtr & node, bool allow_nullable_tuple_type, const UnorderedSetWithMemoryTracking<String> & uuid2_paths, const String & path)
{
    UnorderedSetWithMemoryTracking<std::string> seen_names;
    return avroNodeToDataTypeImpl(node, seen_names, allow_nullable_tuple_type, uuid2_paths, path);
}

DataTypePtr AvroSchemaReader::avroNodeToDataTypeImpl(
    const avro::NodePtr & node,
    UnorderedSetWithMemoryTracking<std::string> & seen_names,
    bool allow_nullable_tuple_type,
    const UnorderedSetWithMemoryTracking<String> & uuid2_paths,
    const String & path)
{
    checkStackSize();

    /// Recurse into a nested node at the same path (`Nullable` unions) or at a child path (array elements, map values,
    /// record fields, `Variant` alternatives).
    auto infer = [&](const avro::NodePtr & nested_node, const String & nested_path)
    {
        return avroNodeToDataTypeImpl(nested_node, seen_names, allow_nullable_tuple_type, uuid2_paths, nested_path);
    };
    auto make_uuid = [&]() -> DataTypePtr
    {
        if (uuid2_paths.contains(path))
            return make_intrusive<DataTypeUUID2>();
        return make_intrusive<DataTypeUUID>();
    };

    switch (node->type())
    {
        case avro::Type::AVRO_INT:
        {
            if (node->logicalType().type() == avro::LogicalType::DATE)
                return {make_intrusive<DataTypeDate32>()};

            return {make_intrusive<DataTypeInt32>()};
        }
        case avro::Type::AVRO_LONG:
        {
            auto logical_type = node->logicalType();
            if (logical_type.type() == avro::LogicalType::TIMESTAMP_MILLIS)
                return {make_intrusive<DataTypeDateTime64>(3)};
            if (logical_type.type() == avro::LogicalType::TIMESTAMP_MICROS)
                return {make_intrusive<DataTypeDateTime64>(6)};

            return make_intrusive<DataTypeInt64>();
        }
        case avro::Type::AVRO_BOOL:
            return DataTypeFactory::instance().get("Bool");
        case avro::Type::AVRO_FLOAT:
            return make_intrusive<DataTypeFloat32>();
        case avro::Type::AVRO_DOUBLE:
            return make_intrusive<DataTypeFloat64>();
        case avro::Type::AVRO_STRING: [[fallthrough]];
        case avro::Type::AVRO_BYTES:
        {
            auto logical_type = node->logicalType();
            if (logical_type.type() == avro::LogicalType::UUID)
                return make_uuid();

            if (logical_type.type() == avro::LogicalType::DECIMAL)
                return createDecimal<DataTypeDecimal>(logical_type.precision(), logical_type.scale());

            return make_intrusive<DataTypeString>();
        }
        case avro::Type::AVRO_ENUM:
        {
            if (node->names() <= 128)
            {
                EnumValues<Int8>::Values values;
                for (int i = 0; i != static_cast<int>(node->names()); ++i)
                    values.emplace_back(node->nameAt(i), i);
                return make_intrusive<DataTypeEnum8>(std::move(values));
            }
            if (node->names() <= 32768)
            {
                EnumValues<Int16>::Values values;
                for (int i = 0; i != static_cast<int>(node->names()); ++i)
                    values.emplace_back(node->nameAt(i), i);
                return make_intrusive<DataTypeEnum16>(std::move(values));
            }

            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "ClickHouse supports only 8 and 16-bit Enum.");
        }
        case avro::Type::AVRO_FIXED:
        {
            auto logical_type = node->logicalType();
            if (logical_type.type() == avro::LogicalType::UUID)
                return make_uuid();

            if (logical_type.type() == avro::LogicalType::DECIMAL)
                return createDecimal<DataTypeDecimal>(logical_type.precision(), logical_type.scale());

            return make_intrusive<DataTypeFixedString>(node->fixedSize());
        }
        case avro::Type::AVRO_ARRAY:
            return make_intrusive<DataTypeArray>(infer(node->leafAt(0), appendAvroUUID2Path(path, "element")));
        case avro::Type::AVRO_NULL:
            return make_intrusive<DataTypeNothing>();
        case avro::Type::AVRO_UNION:
        {
            // Treat union[T] as just T
            if (node->leaves() == 1)
            {
                return infer(node->leafAt(0), path);
            }

            // Treat union[T, NULL] and union[NULL, T] as Nullable(T)
            if (
                node->leaves() == 2
                && (node->leafAt(0)->type() == avro::Type::AVRO_NULL || node->leafAt(1)->type() == avro::Type::AVRO_NULL))
            {
                int nested_leaf_index = node->leafAt(0)->type() == avro::Type::AVRO_NULL ? 1 : 0;
                auto nested_type = infer(node->leafAt(nested_leaf_index), path);
                if (isTuple(nested_type) && !allow_nullable_tuple_type)
                    return nested_type;
                return nested_type->canBeInsideNullable() ? makeNullable(nested_type) : nested_type;
            }

            // Treat union[T1, T2, …] as Variant(T1, T2)
            const int avro_union_size = static_cast<int>(node->leaves());

            DataTypes nested_types;
            nested_types.reserve(avro_union_size);

            size_t non_null_size = 0;
            for (int i = 0; i != avro_union_size; ++i)
                if (node->leafAt(i)->type() != avro::Type::AVRO_NULL)
                    ++non_null_size;

            for (int i = 0; i != avro_union_size; ++i)
            {
                // We skip the null union type in Variant, since it is encoded using the null discriminator (implicitly all Variants can "contain null").
                if (node->leafAt(i)->type() == avro::Type::AVRO_NULL) continue;

                const auto & avro_node = node->leafAt(i);
                nested_types.push_back(infer(avro_node, getAvroVariantAlternativePath(path, non_null_size, i)));
            }
            return make_intrusive<DataTypeVariant>(nested_types);
        }
        case avro::Type::AVRO_SYMBOLIC:
        {
            auto resolved = avro::resolveSymbol(node);
            return infer(resolved, path);
        }
        case avro::Type::AVRO_RECORD:
        {
            const auto & name = node->name().fullname();
            if (!seen_names.insert(name).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Recursive Avro schema is not supported: type '{}' references itself", name);

            DataTypes nested_types;
            nested_types.reserve(node->leaves());
            Names nested_names;
            nested_names.reserve(node->leaves());
            for (int i = 0; i != static_cast<int>(node->leaves()); ++i)
            {
                nested_types.push_back(infer(node->leafAt(i), appendAvroUUID2Path(path, node->nameAt(i))));
                nested_names.push_back(node->nameAt(i));
            }

            seen_names.erase(name);
            return make_intrusive<DataTypeTuple>(nested_types, nested_names);
        }
        case avro::Type::AVRO_MAP:
            return make_intrusive<DataTypeMap>(infer(node->leafAt(0), appendAvroUUID2Path(path, "key")), infer(node->leafAt(1), appendAvroUUID2Path(path, "value")));
        default:
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Avro column {} is not supported for inserting.", nodeName(node));
    }
}

namespace
{

/// Per-stream state for the Avro parallel-parsing segmentation engine: the file's OCF header
/// (read only once, at the start) and its 16-byte sync marker. Prepending `header` to every
/// emitted segment makes each segment a standalone OCF that an unchanged AvroRowInputFormat parses.
struct AvroSegmentationState
{
    String header;
    std::array<UInt8, 16> sync{};
    bool header_read = false;
};

/// The segmentator rejects a malformed container before the per-segment `avro::DataFileReaderBase` sees
/// it, so it reports `AVRO_EXCEPTION`, as the sequential reader does for the same input.
void readAvroStrict(ReadBuffer & in, char * to, size_t n)
{
    if (in.read(to, n) != n)
        throw Exception(ErrorCodes::AVRO_EXCEPTION, "Unexpected end of Avro input");
}

/// Read one Avro `long` (ZigZag varint) from `in`, appending every consumed byte to `raw`.
/// Mirrors `avro::BinaryDecoder::doDecodeLong` (contrib/avro/lang/c++/impl/BinaryDecoder.cc).
Int64 copyAvroLong(ReadBuffer & in, String & raw)
{
    UInt64 encoded = 0;
    size_t shift = 0;
    while (true)
    {
        if (shift >= 64)
            throw Exception(ErrorCodes::AVRO_EXCEPTION, "Avro varint is too long");
        if (in.eof())
            throw Exception(ErrorCodes::AVRO_EXCEPTION, "Unexpected end of Avro input while reading a varint");

        auto c = static_cast<UInt8>(*in.position());
        ++in.position();
        raw.push_back(static_cast<char>(c));

        encoded |= static_cast<UInt64>(c & 0x7F) << shift;
        if ((c & 0x80) == 0)
            break;
        shift += 7;
    }
    return decodeZigZag(encoded);
}

/// Grow and read in bounded steps, so an untrusted/corrupt length cannot pre-allocate gigabytes before
/// the read discovers the input is truncated (it throws once a step cannot be filled).
constexpr size_t AVRO_SEGMENT_COPY_STEP = 1 << 20;

/// `Dst` is the header `String` or the segment `Memory`, which needs `resizeAmortized` to grow cheaply.
template <typename Dst>
void copyAvroBytes(ReadBuffer & in, Dst & dst, size_t n)
{
    while (n)
    {
        size_t step = std::min(n, AVRO_SEGMENT_COPY_STEP);
        size_t old = dst.size();
        if constexpr (std::is_same_v<Dst, DB::Memory<>>)
            dst.resizeAmortized(old + step);
        else
            dst.resize(old + step);
        readAvroStrict(in, dst.data() + old, step);
        n -= step;
    }
}

/// Copy the OCF header verbatim (magic + metadata map + 16-byte sync) into `state`. Let the Avro
/// library parse the header instead of hand-rolling the metadata-map format; `readParsedValueIntoString`
/// captures exactly the bytes the parse consumes, which is the header ending in the 16-byte sync marker.
void readAvroOCFHeader(ReadBuffer & in, AvroSegmentationState & state)
{
    state.header.clear();
    readParsedValueIntoString(state.header, in, [](ReadBuffer & buf)
    {
        avro::DataFileReaderBase reader(std::make_unique<AvroInputStreamReadBufferAdapter>(buf), MAX_AVRO_SCHEMA_DEPTH);
    });
    memcpy(state.sync.data(), state.header.data() + state.header.size() - 16, 16);
    state.header_read = true;
}

void appendToMemory(const char * src, size_t n, DB::Memory<> & memory)
{
    size_t old = memory.size();
    memory.resizeAmortized(old + n);
    memcpy(memory.data() + old, src, n);
}

Int64 copyAvroLongToMemory(ReadBuffer & in, DB::Memory<> & memory)
{
    String tmp;
    Int64 v = copyAvroLong(in, tmp);
    appendToMemory(tmp.data(), tmp.size(), memory);
    return v;
}

/// Cut the OCF into segments on block (sync) boundaries. Each segment is `header + N whole blocks`,
/// a standalone OCF. Rows never straddle a boundary, so there is no stitch step.
std::pair<bool, size_t> fileSegmentationEngineAvro(
    ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t max_rows, AvroSegmentationState & state)
{
    if (!state.header_read)
        readAvroOCFHeader(in, state);

    appendToMemory(state.header.data(), state.header.size(), memory);

    size_t rows_in_segment = 0;
    bool eof = false;
    bool stopped = false;
    while (true)
    {
        /// The only legal EOF place: a well-formed file ends right after a block's sync marker.
        /// Inside a block, throw on unexpected EOF
        if (in.eof())
        {
            eof = true;
            break;
        }

        const size_t block_start = memory.size();
        Int64 object_count = copyAvroLongToMemory(in, memory);
        Int64 byte_count = copyAvroLongToMemory(in, memory);
        /// Same messages as `avro::DataFileReaderBase::readDataBlock`.
        if (object_count < 0)
            throw Exception(ErrorCodes::AVRO_EXCEPTION, "Invalid data file. Negative object count in block header: {}", object_count);
        if (byte_count < 0)
            throw Exception(ErrorCodes::AVRO_EXCEPTION, "Invalid data file. Negative byte count in block header: {}", byte_count);

        /// A single block can be far larger than `min_bytes`, so copy it in steps and check between them.
        for (size_t remaining = static_cast<size_t>(byte_count); remaining > 0;)
        {
            CurrentThread::checkIfNotCancelled();
            /// Check non-kill pipeline stop (e.g. LIMIT).
            if (isSegmentatorParsingFinished())
            {
                memory.resize(block_start);
                stopped = true;
                break;
            }

            size_t step = std::min(remaining, AVRO_SEGMENT_COPY_STEP);
            copyAvroBytes(in, memory, step);
            remaining -= step;
        }
        if (stopped)
            break;

        char sync[16];
        readAvroStrict(in, sync, sizeof(sync));
        if (memcmp(sync, state.sync.data(), sizeof(sync)) != 0)
            throw Exception(ErrorCodes::AVRO_EXCEPTION, "Avro sync marker mismatch while segmenting the file");
        appendToMemory(sync, sizeof(sync), memory);

        rows_in_segment += static_cast<size_t>(object_count);

        if (memory.size() - state.header.size() >= min_bytes)
            break;
        if (max_rows && rows_in_segment >= max_rows)
            break;
    }

    /// No more data when at EOF or stopped.
    return {!eof && !stopped, rows_in_segment};
}

}

void registerInputFormatAvro(FormatFactory & factory);
void registerInputFormatAvro(FormatFactory & factory)
{
    factory.registerInputFormat("Avro", [](
        ReadBuffer & buf,
        const Block & sample,
        const RowInputFormatParams & params,
        const FormatSettings & settings)
    {
        return std::make_shared<AvroRowInputFormat>(std::make_shared<const Block>(sample), buf, params, settings);
    }, /*supports_reset_parser=*/ true);

    factory.markFormatSupportsSubsetOfColumns("Avro");

    /// Parallel parsing of Avro OCF via sync-marker segmentation. Registered for "Avro" only --
    /// "AvroConfluent" is a schema-registry-framed stream, not an OCF, so it has no header/sync/blocks.
    factory.registerFileSegmentationEngineCreator("Avro", [](const FormatSettings &) -> FormatFactory::FileSegmentationEngine
    {
        auto state = std::make_shared<AvroSegmentationState>();
        return [state](ReadBuffer & in, DB::Memory<> & memory, size_t min_bytes, size_t max_rows)
        {
            return fileSegmentationEngineAvro(in, memory, min_bytes, max_rows, *state);
        };
    });

    factory.registerInputFormat("AvroConfluent",[](
        ReadBuffer & buf,
        const Block & sample,
        const RowInputFormatParams & params,
        const FormatSettings & settings)
    {
        return std::make_shared<AvroConfluentRowInputFormat>(std::make_shared<const Block>(sample), buf, params, settings);
    }, /*supports_reset_parser=*/ true);

    factory.markFormatSupportsSubsetOfColumns("AvroConfluent");

    factory.setDocumentation("Avro", Documentation{
        .description = R"DOCS_MD(
import DataTypeMapping from '/snippets/data-types-matching.mdx';

| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[Apache Avro](https://avro.apache.org/) is a row-oriented serialization format that uses binary encoding for efficient data processing. The `Avro` format supports reading and writing [Avro data files](https://avro.apache.org/docs/current/specification/#object-container-files). This format expects self-describing messages with an embedded schema. If you're using Avro with a schema registry, refer to the [`AvroConfluent`](/reference/formats/Avro/AvroConfluent) format.

## Data type mapping {#data-type-mapping}

<DataTypeMapping/>

## Format settings {#format-settings}

| Setting                                     | Description                                                                                         | Default |
|---------------------------------------------|-----------------------------------------------------------------------------------------------------|---------|
| `input_format_avro_allow_missing_fields`    | Whether to use a default value instead of throwing an error when a field is not found in the schema. | `0`     |
| `input_format_null_as_default`              | Whether to use a default value instead of throwing an error when inserting a `null` value into a column that cannot store `NULL`. |   `1`   |
| `output_format_avro_codec`                  | Compression algorithm for Avro output files. Possible values: `null`, `deflate`, `snappy`, `zstd`, `bzip2`, `xz`.|         |
| `output_format_avro_sync_interval`          | Sync marker frequency in Avro files (in bytes). | `16384` |
| `output_format_avro_string_column_pattern`  | Regular expression to identify `String` columns for Avro string type mapping. By default, ClickHouse `String` columns are written as Avro `bytes` type.                                 |         |
| `output_format_avro_rows_in_file`           | Maximum number of rows per Avro output file. When this limit is reached, a new file is created (if the storage system supports file splitting).                                                         | `1`     |

## Examples {#examples}

### Reading Avro data {#reading-avro-data}

To read data from an Avro file into a ClickHouse table:

```bash
$ cat file.avro | clickhouse-client --query="INSERT INTO {some_table} FORMAT Avro"
```

The root schema of the ingested Avro file must be of type `record`.

To find the correspondence between table columns and fields of Avro schema, ClickHouse compares their names. 
This comparison is case-sensitive and unused fields are skipped.

Data types of ClickHouse table columns can differ from the corresponding fields of the Avro data inserted. When inserting data, ClickHouse interprets data types according to the table above and then [casts](/reference/functions/regular-functions/type-conversion-functions#CAST) the data to the corresponding column type.

A record of exactly two `bytes` fields named `metadata` and `value`, which is how Iceberg v3 stores a `variant` in Avro, is read into a [`Dynamic`](/reference/data-types/dynamic) or [`JSON`](/reference/data-types/newjson) column with the [variant binary encoding](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md), the same way as a `VARIANT` column of the `Parquet` format.

While importing data, when a field is not found in the schema and setting [`input_format_avro_allow_missing_fields`](/reference/settings/formats/input-format#input_format_avro_allow_missing_fields) is enabled, the default value will be used instead of throwing an error.

### Parallel parsing {#parallel-parsing}

When [`input_format_parallel_parsing`](/reference/settings/formats/input-format#input_format_parallel_parsing) is enabled, an Avro object container file is split on its block (sync marker) boundaries and the blocks are parsed on several threads. Because whole blocks are buffered and decoded concurrently, peak memory grows with the number of parsing threads; set `input_format_parallel_parsing = 0` to parse sequentially and keep memory low. This does not apply to [`AvroConfluent`](/reference/formats/Avro/AvroConfluent), which is not an object container file.

### Writing Avro data {#writing-avro-data}

To write data from a ClickHouse table into an Avro file:

```bash
$ clickhouse-client --query="SELECT * FROM {some_table} FORMAT Avro" > file.avro
```

Column names must:

- Start with `[A-Za-z_]`
- Be followed by only `[A-Za-z0-9_]`

The output compression and sync interval for Avro files can be configured using the [`output_format_avro_codec`](/reference/settings/formats/output-format#output_format_avro_codec) and [`output_format_avro_sync_interval`](/reference/settings/formats/output-format#output_format_avro_sync_interval) settings, respectively.

### Inferring the Avro schema {#inferring-the-avro-schema}

Using the ClickHouse [`DESCRIBE`](/reference/statements/describe-table) function, you can quickly view the inferred format of an Avro file like the following example. 
This example includes the URL of a publicly accessible Avro file in the ClickHouse S3 public bucket:

```sql
DESCRIBE url('https://clickhouse-public-datasets.s3.eu-central-1.amazonaws.com/hits.avro', 'Avro');

┌─name───────────────────────┬─type────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ WatchID                    │ Int64           │              │                    │         │                  │                │
│ JavaEnable                 │ Int32           │              │                    │         │                  │                │
│ Title                      │ String          │              │                    │         │                  │                │
│ GoodEvent                  │ Int32           │              │                    │         │                  │                │
│ EventTime                  │ Int32           │              │                    │         │                  │                │
│ EventDate                  │ Date32          │              │                    │         │                  │                │
│ CounterID                  │ Int32           │              │                    │         │                  │                │
│ ClientIP                   │ Int32           │              │                    │         │                  │                │
│ ClientIP6                  │ FixedString(16) │              │                    │         │                  │                │
│ RegionID                   │ Int32           │              │                    │         │                  │                │
...
│ IslandID                   │ FixedString(16) │              │                    │         │                  │                │
│ RequestNum                 │ Int32           │              │                    │         │                  │                │
│ RequestTry                 │ Int32           │              │                    │         │                  │                │
└────────────────────────────┴─────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```
)DOCS_MD"});

    factory.setDocumentation("AvroConfluent", Documentation{
        .description = R"DOCS_MD(
import DataTypesMatching from '/snippets/data-types-matching.mdx';

| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[Apache Avro](https://avro.apache.org/) is a row-oriented serialization format that uses binary encoding for efficient data processing. The `AvroConfluent` format supports reading and writing Avro-encoded messages using the [Confluent Schema Registry](https://docs.confluent.io/current/schema-registry/index.html) (or API-compatible services).

Each message uses the Confluent wire format: a magic byte (`0x00`) followed by a 4-byte big-endian schema ID, followed by the Avro binary datum. When reading, ClickHouse resolves the schema ID by querying the registry. When writing, ClickHouse registers the schema derived from the output columns and prepends the resulting ID to each row. Schemas are cached for optimal performance.

<a id="data-types-matching"></a>
## Data type mapping {#data-type-mapping}

<DataTypesMatching/>

## Format settings {#format-settings}

[//]: # "NOTE These settings can be set at a session-level, but this isn't common and documenting it too prominently can be confusing to users."

| Setting                                              | Description                                                                                         | Default |
|------------------------------------------------------|-----------------------------------------------------------------------------------------------------|---------|
| `input_format_avro_allow_missing_fields`             | Whether to use a default value instead of throwing an error when a field is not found in the schema. | `0`     |
| `input_format_null_as_default`                       | Whether to use a default value instead of throwing an error when inserting a `null` value into a column that cannot store `NULL`. |   `1`   |
| `format_avro_schema_registry_url`                    | The Confluent Schema Registry URL. For basic authentication, URL-encoded credentials can be included directly in the URL path. |         |
| `format_avro_schema_registry_connection_timeout`     | Connection timeout in seconds for the Schema Registry HTTP client (used for both schema fetch and registration). Must be greater than 0; a value of 600 (10 minutes) or more is reduced to 599. | `1`     |
| `format_avro_schema_registry_send_timeout`           | Send timeout in seconds for the Schema Registry HTTP client. Must be greater than 0; a value of 600 (10 minutes) or more is reduced to 599. | `1`     |
| `format_avro_schema_registry_receive_timeout`        | Receive timeout in seconds for the Schema Registry HTTP client. Must be greater than 0; a value of 600 (10 minutes) or more is reduced to 599. | `1`     |
| `output_format_avro_confluent_subject`               | For output: the subject name under which the schema is registered in the Schema Registry. Required when writing. |         |
| `output_format_avro_string_column_pattern`           | For output: regexp of String columns to serialize as Avro `string` (default is `bytes`). |         |

## Examples {#examples}

### Reading from Kafka {#reading-from-kafka}

To read an Avro-encoded Kafka topic using the [Kafka table engine](/reference/engines/table-engines/integrations/kafka), use the `format_avro_schema_registry_url` setting to provide the URL of the schema registry.

```sql
CREATE TABLE topic1_stream
(
    field1 String,
    field2 String
)
ENGINE = Kafka()
SETTINGS
kafka_broker_list = 'kafka-broker',
kafka_topic_list = 'topic1',
kafka_group_name = 'group1',
kafka_format = 'AvroConfluent',
format_avro_schema_registry_url = 'http://schema-registry-url';

SELECT * FROM topic1_stream;
```

### Writing to Kafka {#writing-to-kafka}

To write AvroConfluent messages to a Kafka topic, set both the schema registry URL and the subject name. The schema is automatically registered with the registry on the first write.

```sql
CREATE TABLE topic1_sink
(
    field1 String,
    field2 String
)
ENGINE = Kafka()
SETTINGS
kafka_broker_list = 'kafka-broker',
kafka_topic_list = 'topic1',
kafka_format = 'AvroConfluent',
format_avro_schema_registry_url = 'http://schema-registry-url',
output_format_avro_confluent_subject = 'topic1-value';

INSERT INTO topic1_sink VALUES ('hello', 'world');
```

#### Using basic authentication {#using-basic-authentication}

If your schema registry requires basic authentication (e.g., if you're using Confluent Cloud), you can provide URL-encoded credentials in the `format_avro_schema_registry_url` setting.

```sql
CREATE TABLE topic1_stream
(
    field1 String,
    field2 String
)
ENGINE = Kafka()
SETTINGS
kafka_broker_list = 'kafka-broker',
kafka_topic_list = 'topic1',
kafka_group_name = 'group1',
kafka_format = 'AvroConfluent',
format_avro_schema_registry_url = 'https://<username>:<password>@schema-registry-url';
```

## Troubleshooting {#troubleshooting}

To monitor ingestion progress and debug errors with the Kafka consumer, you can query the [`system.kafka_consumers` system table](/reference/system-tables/kafka_consumers). If your deployment has multiple replicas (e.g., ClickHouse Cloud), you must use the [`clusterAllReplicas`](/reference/functions/table-functions/cluster) table function.

```sql
SELECT * FROM clusterAllReplicas('default',system.kafka_consumers)
ORDER BY assignments.partition_id ASC;
```

If you run into schema resolution issues, you can use [kafkacat](https://github.com/edenhill/kafkacat) with [clickhouse-local](/concepts/features/tools-and-utilities/clickhouse-local) to troubleshoot:

```bash
$ kafkacat -b kafka-broker  -C -t topic1 -o beginning -f '%s' -c 3 | clickhouse-local   --input-format AvroConfluent --format_avro_schema_registry_url 'http://schema-registry' -S "field1 Int64, field2 String"  -q 'select *  from table'
1 a
2 b
3 c
```
)DOCS_MD"});
}

void registerAvroSchemaReader(FormatFactory & factory);
void registerAvroSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader("Avro", [](ReadBuffer & buf, const FormatSettings & settings)
    {
           return std::make_shared<AvroSchemaReader>(buf, false, settings);
    });

    factory.registerSchemaReader("AvroConfluent", [](ReadBuffer & buf, const FormatSettings & settings)
    {
        return std::make_shared<AvroSchemaReader>(buf, true, settings);
    });

    for (const auto * format_name : {"Avro", "AvroConfluent"})
    {
        factory.registerAdditionalInfoForSchemaCacheGetter(format_name, [](const FormatSettings & settings)
        {
            return fmt::format(
                "schema_inference_allow_nullable_tuple_type={}", settings.schema_inference_allow_nullable_tuple_type);
        });
    }
}

}

#else

namespace DB
{
class FormatFactory;
void registerInputFormatAvro(FormatFactory &);
void registerAvroSchemaReader(FormatFactory &);
void registerInputFormatAvro(FormatFactory &)
{
}

void registerAvroSchemaReader(FormatFactory &) {}
}

#endif
