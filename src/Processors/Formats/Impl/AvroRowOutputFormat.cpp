#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#if USE_AVRO

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatFactory.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/Impl/AvroConfluentSchemaRegistry.h>
#include <Processors/Port.h>
#include <boost/algorithm/string.hpp>
#include <DataFile.hh>
#include <Encoder.hh>
#include <Node.hh>
#include <NodeImpl.hh>
#include <Schema.hh>
#include <Common/re2.h>
#include <Common/checkStackSize.h>
#include <base/arithmeticOverflow.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
    extern const int CANNOT_WRITE_AFTER_BUFFER_CANCELED;
}

class AvroSerializerTraits
{
public:
    explicit AvroSerializerTraits(const FormatSettings & settings_)
        : string_to_string_regexp(settings_.avro.string_column_pattern)
    {
        if (!string_to_string_regexp.ok())
            throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP, "Avro: cannot compile re2: {}, error: {}. "
                "Look at https://github.com/google/re2/wiki/Syntax for reference.",
                settings_.avro.string_column_pattern, string_to_string_regexp.error());
    }

    bool isStringAsString(const String & column_name)
    {
        return RE2::PartialMatch(column_name, string_to_string_regexp);
    }

private:
    const RE2 string_to_string_regexp;
};

bool OutputStreamWriteBufferAdapter::next(uint8_t ** data, size_t * len)
{
    /// The encoder asks for more space only when the previous span is full.
    out.position() += reserved;
    reserved = 0;
    if (out.isCanceled())
        throw Exception(ErrorCodes::CANNOT_WRITE_AFTER_BUFFER_CANCELED, "Cannot write to canceled buffer");
    out.nextIfAtEnd();
    *data = reinterpret_cast<uint8_t *>(out.position());
    *len = out.available();
    reserved = *len;
    return true;
}

void OutputStreamWriteBufferAdapter::backup(size_t len)
{
    chassert(len <= reserved);
    out.position() += reserved - len;
    reserved = 0;
}

void OutputStreamWriteBufferAdapter::flush()
{
    out.position() += reserved;
    reserved = 0;
}

namespace
{

template <typename DecimalType>
AvroSerializer::SchemaWithSerializeFn createDecimalSchemaWithSerializeFn(const DataTypePtr & data_type)
{
    auto schema = avro::BytesSchema();
    const auto & provided_type = assert_cast<const DecimalType &>(*data_type);
    auto logical_type = avro::LogicalType(avro::LogicalType::DECIMAL);
    logical_type.setScale(provided_type.getScale());
    logical_type.setPrecision(provided_type.getPrecision());
    schema.root()->setLogicalType(logical_type);
    return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
    {
        const auto & col = assert_cast<const typename DecimalType::ColumnType &>(column);
        WriteBufferFromOwnString buf;
        writeBinaryBigEndian(col.getElement(row_num).value, buf);
        encoder.encodeBytes(reinterpret_cast<const uint8_t *>(buf.str().data()), buf.str().size());
    }};
}

template <typename BigIntegerType>
AvroSerializer::SchemaWithSerializeFn createBigIntegerSchemaWithSerializeFn(const DataTypePtr & data_type, size_t type_name_increment)
{
    auto schema = avro::FixedSchema(sizeof(BigIntegerType), boost::algorithm::to_lower_copy(data_type->getName()) + std::to_string(type_name_increment));
    return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
    {
        const auto & col = assert_cast<const ColumnVector<BigIntegerType> &>(column);
        WriteBufferFromOwnString buf;
        writeBinary(col.getElement(row_num), buf);
        encoder.encodeFixed(reinterpret_cast<const uint8_t *>(buf.str().data()), buf.str().size());
    }};
}

}
AvroSerializer::SchemaWithSerializeFn AvroSerializer::createSchemaWithSerializeFn(const DataTypePtr & data_type, size_t & type_name_increment, const String & column_name, const String & column_path)
{
    checkStackSize();

    ++type_name_increment;

    switch (data_type->getTypeId())
    {
        case TypeIndex::UInt8:
            if (isBool(data_type))
                return {avro::BoolSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
                {
                    encoder.encodeBool(assert_cast<const ColumnUInt8 &>(column).getElement(row_num));
                }};

            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnUInt8 &>(column).getElement(row_num));
            }};
        case TypeIndex::Int8:
            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnInt8 &>(column).getElement(row_num));
            }};
        case TypeIndex::UInt16:
            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnUInt16 &>(column).getElement(row_num));
            }};
        case TypeIndex::Int16:
            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnInt16 &>(column).getElement(row_num));
            }};
        case TypeIndex::UInt32: [[fallthrough]];
        case TypeIndex::DateTime:
            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnUInt32 &>(column).getElement(row_num));
            }};
        case TypeIndex::IPv4:
            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnIPv4 &>(column).getElement(row_num));
            }};
        case TypeIndex::Int32:
            return {avro::IntSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeInt(assert_cast<const ColumnInt32 &>(column).getElement(row_num));
            }};
        case TypeIndex::UInt64:
            return {avro::LongSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeLong(assert_cast<const ColumnUInt64 &>(column).getElement(row_num));
            }};
        case TypeIndex::Int64:
            return {avro::LongSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeLong(assert_cast<const ColumnInt64 &>(column).getElement(row_num));
            }};
        case TypeIndex::Float32:
            return {avro::FloatSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeFloat(assert_cast<const ColumnFloat32 &>(column).getElement(row_num));
            }};
        case TypeIndex::Float64:
            return {avro::DoubleSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                encoder.encodeDouble(assert_cast<const ColumnFloat64 &>(column).getElement(row_num));
            }};
        case TypeIndex::Int128:
            return createBigIntegerSchemaWithSerializeFn<Int128>(data_type, type_name_increment);
        case TypeIndex::UInt128:
            return createBigIntegerSchemaWithSerializeFn<UInt128>(data_type, type_name_increment);
        case TypeIndex::Int256:
            return createBigIntegerSchemaWithSerializeFn<Int256>(data_type, type_name_increment);
        case TypeIndex::UInt256:
            return createBigIntegerSchemaWithSerializeFn<UInt256>(data_type, type_name_increment);
        case TypeIndex::Int512:
            return createBigIntegerSchemaWithSerializeFn<Int512>(data_type, type_name_increment);
        case TypeIndex::UInt512:
            return createBigIntegerSchemaWithSerializeFn<UInt512>(data_type, type_name_increment);
        case TypeIndex::Date:
        {
            auto schema = avro::IntSchema();
            schema.root()->setLogicalType(avro::LogicalType(avro::LogicalType::DATE));
            return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                UInt16 date = assert_cast<const DataTypeDate::ColumnType &>(column).getElement(row_num);
                encoder.encodeInt(date);
            }};
        }
        case TypeIndex::Date32:
        {
            auto schema = avro::IntSchema();
            schema.root()->setLogicalType(avro::LogicalType(avro::LogicalType::DATE));
            return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                Int32 date = assert_cast<const ColumnInt32 &>(column).getElement(row_num);
                encoder.encodeInt(date);
            }};
        }
        case TypeIndex::DateTime64:
        {
            auto schema = avro::LongSchema();
            const auto & provided_type = assert_cast<const DataTypeDateTime64 &>(*data_type);

            if (provided_type.getScale() == 3)
                schema.root()->setLogicalType(avro::LogicalType(avro::LogicalType::TIMESTAMP_MILLIS));
            else if (provided_type.getScale() == 6)
                schema.root()->setLogicalType(avro::LogicalType(avro::LogicalType::TIMESTAMP_MICROS));
            else
                return createDecimalSchemaWithSerializeFn<DataTypeDateTime64>(data_type);

            return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const auto & col = assert_cast<const DataTypeDateTime64::ColumnType &>(column);
                encoder.encodeLong(col.getElement(row_num));
            }};
        }
        case TypeIndex::Time:
        case TypeIndex::Time64:
        {
            /// Avro `time-micros` is a time of day: microseconds since midnight in [00:00:00, 24:00:00).
            /// It is also what Iceberg requires for its `time`, so it is used for every scale.
            const bool is_time64 = WhichDataType(data_type).isTime64();
            const UInt32 scale = is_time64 ? getDecimalScale(*data_type) : 0;
            if (scale > 6)
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Type {} is not supported for Avro output: Avro `time-micros` has microsecond precision",
                    data_type->getName());
            const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(6 - scale);

            auto schema = avro::LongSchema();
            schema.root()->setLogicalType(avro::LogicalType(avro::LogicalType::TIME_MICROS));
            return {schema, [is_time64, multiplier, data_type](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                static constexpr Int64 microseconds_per_day = 24LL * 60 * 60 * 1'000'000;
                const Int64 value = is_time64
                    ? assert_cast<const ColumnDecimal<Time64> &>(column).getElement(row_num).value
                    : Int64(assert_cast<const ColumnInt32 &>(column).getElement(row_num));
                Int64 microseconds = 0;
                if (common::mulOverflow(value, multiplier, microseconds) || microseconds < 0 || microseconds >= microseconds_per_day)
                {
                    WriteBufferFromOwnString text;
                    data_type->getDefaultSerialization()->serializeText(column, row_num, text, FormatSettings{});
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Value {} of type {} is out of range [00:00:00, 24:00:00) of Avro `time-micros`",
                        text.str(), data_type->getName());
                }
                encoder.encodeLong(microseconds);
            }};
        }
        case TypeIndex::Decimal32:
        {
            return createDecimalSchemaWithSerializeFn<DataTypeDecimal32>(data_type);
        }
        case TypeIndex::Decimal64:
        {
            return createDecimalSchemaWithSerializeFn<DataTypeDecimal64>(data_type);
        }
        case TypeIndex::Decimal128:
        {
            return createDecimalSchemaWithSerializeFn<DataTypeDecimal128>(data_type);
        }
        case TypeIndex::Decimal256:
        {
            return createDecimalSchemaWithSerializeFn<DataTypeDecimal256>(data_type);
        }
        case TypeIndex::Decimal512:
        {
            return createDecimalSchemaWithSerializeFn<DataTypeDecimal512>(data_type);
        }
        case TypeIndex::String:
        {
            /// Iceberg `string` and `binary` both read as DataTypeString; on the Iceberg path pick
            /// from the source logical type, else keep the regex-driven choice.
            bool as_string = traits->isStringAsString(column_name);
            if (column_mapper && column_mapper->hasIcebergStringInfo())
                as_string = column_mapper->isIcebergStringPath(column_path);
            if (as_string)
                return {
                    avro::StringSchema(),
                    [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
                    {
                        const std::string_view & s = assert_cast<const ColumnString &>(column).getDataAt(row_num);
                        encoder.encodeString(std::string(s));
                    }};
            else
                return {avro::BytesSchema(), [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
                    {
                        const std::string_view & s = assert_cast<const ColumnString &>(column).getDataAt(row_num);
                        encoder.encodeBytes(reinterpret_cast<const uint8_t *>(s.data()), s.size());
                    }
                };
        }
        case TypeIndex::FixedString:
        {
            auto size = data_type->getSizeOfValueInMemory();
            auto schema = avro::FixedSchema(static_cast<int>(size), "fixed_" + toString(type_name_increment));
            return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const std::string_view & s = assert_cast<const ColumnFixedString &>(column).getDataAt(row_num);
                encoder.encodeFixed(reinterpret_cast<const uint8_t *>(s.data()), s.size());
            }};
        }
        case TypeIndex::IPv6:
        {
            auto schema = avro::FixedSchema(sizeof(IPv6), "ipv6_" + toString(type_name_increment));
            return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const std::string_view & s = assert_cast<const ColumnIPv6 &>(column).getDataAt(row_num);
                encoder.encodeFixed(reinterpret_cast<const uint8_t *>(s.data()), s.size());
            }};
        }
        case TypeIndex::Enum8:
        {
            auto schema = avro::EnumSchema("enum8_" + toString(type_name_increment));    /// type names must be different for different types.
            UnorderedMapWithMemoryTracking<DataTypeEnum8::FieldType, size_t> enum_mapping;
            const auto & enum_values = assert_cast<const DataTypeEnum8 &>(*data_type).getValues();
            for (size_t i = 0; i < enum_values.size(); ++i)
            {
                schema.addSymbol(enum_values[i].first);
                enum_mapping.emplace(enum_values[i].second, i);
            }
            return {schema, [enum_mapping](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                auto enum_value = assert_cast<const DataTypeEnum8::ColumnType &>(column).getElement(row_num);
                auto it = enum_mapping.find(enum_value);
                if (it == enum_mapping.end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Enum8 value {} in Avro output", enum_value);
                encoder.encodeEnum(it->second);
            }};
        }
        case TypeIndex::Enum16:
        {
            auto schema = avro::EnumSchema("enum16" + toString(type_name_increment));
            UnorderedMapWithMemoryTracking<DataTypeEnum16::FieldType, size_t> enum_mapping;
            const auto & enum_values = assert_cast<const DataTypeEnum16 &>(*data_type).getValues();
            for (size_t i = 0; i < enum_values.size(); ++i)
            {
                schema.addSymbol(enum_values[i].first);
                enum_mapping.emplace(enum_values[i].second, i);
            }
            return {schema, [enum_mapping](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                auto enum_value = assert_cast<const DataTypeEnum16::ColumnType &>(column).getElement(row_num);
                auto it = enum_mapping.find(enum_value);
                if (it == enum_mapping.end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Enum16 value {} in Avro output", enum_value);
                encoder.encodeEnum(it->second);
            }};
        }
        case TypeIndex::UUID:
        {
            auto schema = avro::StringSchema();
            schema.root()->setLogicalType(avro::LogicalType(avro::LogicalType::UUID));
            return {schema, [](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const auto & uuid = assert_cast<const DataTypeUUID::ColumnType &>(column).getElement(row_num);
                const auto serialized_uuid = formatUUID(uuid);
                encoder.encodeBytes(reinterpret_cast<const uint8_t *>(serialized_uuid.data()), serialized_uuid.size());
            }};
        }
        case TypeIndex::Array:
        {
            const auto & array_type = assert_cast<const DataTypeArray &>(*data_type);
            auto nested_mapping = createFieldSchemaWithSerializeFn(array_type.getNestedType(), type_name_increment, column_name, Nested::concatenateName(column_path, "element"));
            auto schema = avro::ArraySchema(nested_mapping.schema);
            return {
                schema,
                [nested_mapping](const IColumn & column, size_t row_num, avro::Encoder & encoder)
                {
                    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
                    ColumnArray::OffsetsView offsets = column_array.getOffsets();
                    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
                    size_t next_offset = offsets[row_num];
                    size_t row_count = next_offset - offset;
                    const IColumn & nested_column = column_array.getData();

                    encoder.arrayStart();
                    if (row_count > 0)
                    {
                        encoder.setItemCount(row_count);
                    }
                    for (size_t i = offset; i < next_offset; ++i)
                    {
                        nested_mapping.serialize(nested_column, i, encoder);
                    }
                    encoder.arrayEnd();
                }};
        }
        case TypeIndex::Nullable:
        {
            auto nested_type = removeNullable(data_type);
            auto nested_mapping = createSchemaWithSerializeFn(nested_type, type_name_increment, column_name, column_path);
            if (nested_type->getTypeId() == TypeIndex::Nothing)
            {
                return nested_mapping;
            }
            avro::UnionSchema union_schema;
            union_schema.addType(avro::NullSchema());
            union_schema.addType(nested_mapping.schema);
            return {union_schema, [nested_mapping](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const ColumnNullable & col = assert_cast<const ColumnNullable &>(column);
                if (!col.isNullAt(row_num))
                {
                    encoder.encodeUnionIndex(1);
                    nested_mapping.serialize(col.getNestedColumn(), row_num, encoder);
                }
                else
                {
                    encoder.encodeUnionIndex(0);
                    encoder.encodeNull();
                }
            }};
        }
        case TypeIndex::LowCardinality:
        {
            const auto & nested_type = removeLowCardinality(data_type);
            auto nested_mapping = createSchemaWithSerializeFn(nested_type, type_name_increment, column_name, column_path);
            return {nested_mapping.schema, [nested_mapping](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const auto & col = assert_cast<const ColumnLowCardinality &>(column);
                nested_mapping.serialize(*col.getDictionary().getNestedColumn(), col.getIndexAt(row_num), encoder);
            }};
        }
        case TypeIndex::Nothing:
            return {avro::NullSchema(), [](const IColumn &, size_t, avro::Encoder & encoder) { encoder.encodeNull(); }};
        case TypeIndex::Variant:
        {
            const auto & variant_type = assert_cast<const DataTypeVariant &>(*data_type);

            avro::UnionSchema union_schema;
            const auto & nested_types = variant_type.getVariants();

            VectorWithMemoryTracking<SerializeFn> nested_serializers;
            nested_serializers.reserve(nested_types.size());

            for (const auto & nested_type : nested_types)
            {
                const auto [schema, serialize] = createSchemaWithSerializeFn(nested_type, type_name_increment, column_name, column_path);
                union_schema.addType(schema);
                nested_serializers.push_back(serialize);
            }

            // Since Variants have no schema-guaranteed nullability, we need to always include the null as one of the options in Avro Union.
            // This is because Variant is considered Null in case it doesn't have any of the variants defined.
            const auto null_union_index = nested_types.size();
            union_schema.addType(avro::NullSchema());

            return {
                static_cast<avro::Schema>(union_schema),
                [serializers = std::move(nested_serializers),
                 null_union_index](const IColumn & column, const size_t row_num, avro::Encoder & encoder)
                {
                    const auto & col = assert_cast<const ColumnVariant &>(column);
                    const auto global_discriminator = col.globalDiscriminatorAt(row_num);

                    if (global_discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                    {
                        encoder.encodeUnionIndex(null_union_index);
                        encoder.encodeNull();
                    }
                    else
                    {
                        size_t offset = col.offsetAt(row_num);
                        encoder.encodeUnionIndex(global_discriminator);
                        serializers[global_discriminator](col.getVariantByGlobalDiscriminator(global_discriminator), offset, encoder);
                    }
                }};
        }
        case TypeIndex::Tuple:
        {
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*data_type);
            const auto & nested_types = tuple_type.getElements();
            const auto & nested_names = tuple_type.getElementNames();
            VectorWithMemoryTracking<SerializeFn> nested_serializers;
            nested_serializers.reserve(nested_types.size());
            /// We should use unique names for records. Otherwise avro will reuse schema of this record later
            /// for all records with the same name.
            auto schema = avro::RecordSchema(column_name + "_" + std::to_string(type_name_increment));
            for (size_t i = 0; i != nested_types.size(); ++i)
            {
                auto nested_mapping = createFieldSchemaWithSerializeFn(nested_types[i], type_name_increment, nested_names[i], Nested::concatenateName(column_path, nested_names[i]));
                schema.addField(nested_names[i], nested_mapping.schema);
                nested_serializers.push_back(nested_mapping.serialize);
            }

            return {schema, [nested_serializers](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const ColumnTuple & column_tuple = assert_cast<const ColumnTuple &>(column);
                const auto & nested_columns = column_tuple.getColumns();
                for (size_t i = 0; i != nested_serializers.size(); ++i)
                    nested_serializers[i](*nested_columns[i], row_num, encoder);
            }};
        }
        case TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*data_type);
            const auto & keys_type = map_type.getKeyType();
            auto keys_serialization = keys_type->getDefaultSerialization();

            auto keys_serializer = [keys_serialization, this](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                WriteBufferFromOwnString buf;
                keys_serialization->serializeText(column, row_num, buf, settings);
                encoder.encodeString(buf.str());
            };

            const auto & values_type = map_type.getValueType();
            auto values_mapping = createFieldSchemaWithSerializeFn(values_type, type_name_increment, column_name + ".value", Nested::concatenateName(column_path, "value"));
            auto schema = avro::MapSchema(values_mapping.schema);

            return {schema, [keys_serializer, values_mapping](const IColumn & column, size_t row_num, avro::Encoder & encoder)
            {
                const ColumnMap & column_map = assert_cast<const ColumnMap &>(column);
                const ColumnArray & column_array = column_map.getNestedColumn();
                ColumnArray::OffsetsView offsets = column_array.getOffsets();
                size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
                size_t next_offset = offsets[row_num];
                size_t row_count = next_offset - offset;
                const ColumnTuple & nested_columns = column_map.getNestedData();
                const IColumn & keys_column = nested_columns.getColumn(0);
                const IColumn & values_column = nested_columns.getColumn(1);

                encoder.mapStart();
                if (row_count > 0)
                    encoder.setItemCount(row_count);

                for (size_t i = offset; i < next_offset; ++i)
                {
                    keys_serializer(keys_column, i, encoder);
                    values_mapping.serialize(values_column, i, encoder);
                }
                encoder.mapEnd();
            }};
        }
        default:
            break;
    }
    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type {} is not supported for Avro output", data_type->getName());
}

AvroSerializer::SchemaWithSerializeFn AvroSerializer::createFieldSchemaWithSerializeFn(const DataTypePtr & data_type, size_t & type_name_increment, const String & column_name, const String & column_path)
{
    auto mapping = createSchemaWithSerializeFn(data_type, type_name_increment, column_name, column_path);

    if (!column_mapper || !column_mapper->hasIcebergRequiredInfo() || !column_mapper->isIcebergOptionalPath(column_path))
        return mapping;

    /// A union already encodes the null branch (Nullable, Variant), and Avro forbids a union of
    /// unions; a null schema would give the duplicate `["null", "null"]`. Both already express
    /// optionality, so wrapping them would be wrong rather than redundant.
    const auto schema_type = mapping.schema.type();
    if (schema_type == avro::AVRO_UNION || schema_type == avro::AVRO_NULL)
        return mapping;

    avro::UnionSchema union_schema;
    union_schema.addType(avro::NullSchema());
    union_schema.addType(mapping.schema);
    /// The ClickHouse column at an optional path is not Nullable (that is why the type cannot carry
    /// the flag), so it is never null and only the non-null branch is ever encoded.
    return {union_schema, [nested_serialize = mapping.serialize](const IColumn & column, size_t row_num, avro::Encoder & encoder)
    {
        encoder.encodeUnionIndex(1);
        nested_serialize(column, row_num, encoder);
    }};
}

AvroSerializer::AvroSerializer(const ColumnsWithTypeAndName & columns, std::unique_ptr<AvroSerializerTraits> traits_, const FormatSettings & settings_, ColumnMapperPtr column_mapper_)
    : traits(std::move(traits_)), settings(settings_), column_mapper(std::move(column_mapper_))
{
    avro::RecordSchema record_schema("row");

    size_t type_name_increment = 0;
    for (const auto & column : columns)
    {
        try
        {
            auto field_mapping = createFieldSchemaWithSerializeFn(column.type, type_name_increment, column.name, /*column_path=*/column.name);
            serialize_fns.push_back(field_mapping.serialize);
            //TODO: verify name starts with A-Za-z_
            record_schema.addField(column.name, field_mapping.schema);
        }
        catch (Exception & e)
        {
            e.addMessage("column " + column.name);
            throw;
        }
    }

    if (column_mapper)
        setIcebergFieldIds(record_schema.root(), /*path=*/"");

    valid_schema.setSchema(record_schema);
}

void AvroSerializer::setIcebergFieldIds(const avro::NodePtr & node, const String & path)
{
    switch (node->type())
    {
        case avro::AVRO_RECORD:
        {
            /// Set each field's id by its dotted path (as in IcebergSchemaProcessor) and descend.
            auto * node_record = dynamic_cast<avro::NodeRecord *>(node.get());
            if (!node_record)
                return;

            const auto & encoding = column_mapper->getStorageColumnEncoding();
            const size_t num_fields = node->leaves();

            std::vector<int> field_ids(num_fields, -1); // STYLE_CHECK_ALLOW_STD_CONTAINERS -- built for `avro::NodeRecord::setFieldIds`, which takes std::vector
            for (size_t i = 0; i < num_fields; ++i)
            {
                const String field_path = Nested::concatenateName(path, node->nameAt(static_cast<int>(i)));
                if (auto it = encoding.find(field_path); it != encoding.end())
                    field_ids[i] = static_cast<int>(it->second);

                setIcebergFieldIds(node->leafAt(static_cast<int>(i)), field_path);
            }
            node_record->setFieldIds(field_ids);
            return;
        }
        case avro::AVRO_UNION:
        {
            /// Nullable/Variant union: the id belongs to the wrapped type, so descend without
            /// extending the path (nested records in e.g. Nullable(Tuple(...)) still get ids).
            for (size_t i = 0; i < node->leaves(); ++i)
                setIcebergFieldIds(node->leafAt(static_cast<int>(i)), path);
            return;
        }
        case avro::AVRO_ARRAY:
        {
            /// The element sits under "<path>.element" (matches traverseComplexType for lists).
            setIcebergFieldIds(node->leafAt(0), Nested::concatenateName(path, "element"));
            return;
        }
        case avro::AVRO_MAP:
        {
            /// Only the map value (leaf 1) can carry a nested record; keys are always strings.
            if (node->leaves() >= 2)
                setIcebergFieldIds(node->leafAt(1), Nested::concatenateName(path, "value"));
            return;
        }
        default:
            return;
    }
}

void AvroSerializer::serializeRow(const Columns & columns, size_t row_num, avro::Encoder & encoder)
{
    size_t num_columns = columns.size();
    for (size_t i = 0; i < num_columns; ++i)
    {
        serialize_fns[i](*columns[i], row_num, encoder);
    }
}

static avro::Codec getCodec(const std::string & codec_name)
{
    if (codec_name.empty())
    {
#ifdef SNAPPY_CODEC_AVAILABLE
        return avro::Codec::SNAPPY_CODEC;
#else
        return avro::Codec::DEFLATE_CODEC;
#endif
    }

    if (codec_name == "null")    return avro::Codec::NULL_CODEC;
    if (codec_name == "deflate") return avro::Codec::DEFLATE_CODEC;
    if (codec_name == "zstd")
        return avro::Codec::ZSTD_CODEC;
#ifdef SNAPPY_CODEC_AVAILABLE
    if (codec_name == "snappy")
        return avro::Codec::SNAPPY_CODEC;
#endif
#ifdef BZIP2_CODEC_AVAILABLE
    if (codec_name == "bzip2")
        return avro::Codec::BZIP2_CODEC;
#endif
#ifdef XZ_CODEC_AVAILABLE
    if (codec_name == "xz")
        return avro::Codec::XZ_CODEC;
#endif

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Avro codec {} is not available", codec_name);
}

AvroRowOutputFormat::AvroRowOutputFormat(
    WriteBuffer & out_, SharedHeader header_, const FormatSettings & settings_, ColumnMapperPtr column_mapper_)
    : IRowOutputFormat(header_, out_)
    , settings(settings_)
    , serializer(header_->getColumnsWithTypeAndName(), std::make_unique<AvroSerializerTraits>(settings), settings, std::move(column_mapper_))
{
}

AvroRowOutputFormat::~AvroRowOutputFormat() = default;

void AvroRowOutputFormat::createFileWriter()
{
    file_writer_ptr = std::make_unique<avro::DataFileWriterBase>(
        std::make_unique<OutputStreamWriteBufferAdapter>(out),
        serializer.getSchema(),
        settings.avro.output_sync_interval,
        getCodec(settings.avro.output_codec));
}

void AvroRowOutputFormat::writePrefix()
{
    // we have to recreate avro::DataFileWriterBase object due to its interface limitations
    createFileWriter();

    file_writer_ptr->syncIfNeeded();
}

void AvroRowOutputFormat::write(const Columns & columns, size_t row_num)
{
    if (!file_writer_ptr)
        createFileWriter();
    file_writer_ptr->syncIfNeeded();
    serializer.serializeRow(columns, row_num, file_writer_ptr->encoder());
    file_writer_ptr->incr();
}

void AvroRowOutputFormat::finalizeImpl()
{
    /// If file writer weren't created, we should create it here to write file prefix/suffix
    /// even without actual data so the file will be valid Avro file
    if (!file_writer_ptr)
        createFileWriter();

    file_writer_ptr->close();
}

void AvroRowOutputFormat::resetFormatterImpl()
{
    file_writer_ptr.reset();
}

AvroConfluentRowOutputFormat::AvroConfluentRowOutputFormat(
    WriteBuffer & out_, SharedHeader header_, const FormatSettings & settings_)
    : IRowOutputFormat(header_, out_)
    , settings(settings_)
    , serializer(header_->getColumnsWithTypeAndName(), std::make_unique<AvroSerializerTraits>(settings), settings)
    , schema_registry(getConfluentSchemaRegistry(settings_))
    , output_stream(std::make_unique<OutputStreamWriteBufferAdapter>(out_))
    , encoder(avro::binaryEncoder())
{
    if (settings.avro.output_confluent_subject.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "output_format_avro_confluent_subject must be set for AvroConfluent output format");
}

AvroConfluentRowOutputFormat::~AvroConfluentRowOutputFormat() = default;

void AvroConfluentRowOutputFormat::write(const Columns & columns, size_t row_num)
{
    if (!schema_registered)
    {
        schema_id = schema_registry->registerSchema(
            settings.avro.output_confluent_subject,
            serializer.getSchema(),
            settings.avro.schema_registry_timeouts,
            settings.avro.schema_registry_retry);
        schema_registered = true;
    }

    /// Write the Confluent wire format header for each row:
    /// [magic byte 0x00] [schema_id 4 bytes big-endian]
    writeBinaryBigEndian(static_cast<uint8_t>(0x00), out);
    writeBinaryBigEndian(schema_id, out);

    /// Re-init the encoder so it picks up the current buffer position
    /// (after the 5-byte header we just wrote).
    encoder->init(*output_stream);
    serializer.serializeRow(columns, row_num, *encoder);
    encoder->flush();
}

void registerOutputFormatAvro(FormatFactory & factory);
void registerOutputFormatAvro(FormatFactory & factory)
{
    factory.registerOutputFormat("Avro", [](
        WriteBuffer & buf,
        const Block & sample,
        const FormatSettings & settings,
        FormatFilterInfoPtr format_filter_info)
    {
        ColumnMapperPtr column_mapper = format_filter_info ? format_filter_info->column_mapper : nullptr;
        return std::make_shared<AvroRowOutputFormat>(buf, std::make_shared<const Block>(sample), settings, column_mapper);
    });
    factory.markFormatHasNoAppendSupport("Avro");
    factory.markOutputFormatNotTTYFriendly("Avro");
    factory.setContentType("Avro", "application/octet-stream");

    factory.registerOutputFormat("AvroConfluent", [](
        WriteBuffer & buf,
        const Block & sample,
        const FormatSettings & settings,
        FormatFilterInfoPtr /*format_filter_info*/)
    {
        return std::make_shared<AvroConfluentRowOutputFormat>(buf, std::make_shared<const Block>(sample), settings);
    });
    factory.markOutputFormatNotTTYFriendly("AvroConfluent");
    factory.setContentType("AvroConfluent", "application/octet-stream");
}

}

#else

namespace DB
{
class FormatFactory;
void registerOutputFormatAvro(FormatFactory &);
void registerOutputFormatAvro(FormatFactory &)
{
}
}

#endif
