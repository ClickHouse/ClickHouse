#include <Analyzer/FunctionNode.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Columns/IColumn_fwd.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Core/Range.h>
#include <Core/Settings.h>
#include <Core/TypeId.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Databases/DataLake/Common.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeRefreshCursorStore.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/DateTimeTransforms.h>
#include <Functions/FunctionDateOrDateTimeToSomething.h>
#include <Functions/FunctionFactory.h>
#include <Functions/identity.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/sortBlock.h>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Processors/Transforms/SortingTransform.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/AvroSchema.h>
#include <Processors/Formats/Impl/ORC/Writer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataManifestsRewriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <base/Decimal.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/sleep.h>
#include <base/types.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <sys/stat.h>
#include <Poco/Dynamic/Var.h>
#include <Poco/JSON/Array.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/PODArray_fwd.h>
#include <Common/isValidUTF8.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>
#include <Common/thread_local_rng.h>
#include <cmath>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <sstream>

#if USE_AVRO

#include <Compiler.hh>
#include <DataFile.hh>
#include <Encoder.hh>
#include <Generic.hh>
#include <GenericDatum.hh>
#include <Schema.hh>
#include <Specific.hh>
#include <Stream.hh>
#include <Types.hh>
#include <ValidSchema.hh>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/String.h>

namespace DB
{

using namespace Iceberg;

namespace Setting
{
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 output_format_compression_zstd_window_log;
    extern const SettingsBool write_full_path_in_iceberg_metadata;
    extern const SettingsUInt64 iceberg_insert_max_rows_in_data_file;
    extern const SettingsBool iceberg_insert_single_manifest_for_all_partitions;
    extern const SettingsUInt64 iceberg_insert_max_bytes_in_data_file;
    extern const SettingsUInt64 iceberg_manifest_min_count_to_compact;
    extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
    extern const SettingsUInt64 iceberg_insert_max_data_files_in_upload;
    extern const SettingsUInt64 iceberg_insert_max_sort_buffer_bytes;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 iceberg_insert_commit_retry_initial_backoff_ms;
    extern const SettingsUInt64 iceberg_insert_commit_retry_max_backoff_ms;
}

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsString iceberg_metadata_file_path;
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int INCORRECT_DATA;
}

namespace FailPoints
{
    extern const char iceberg_writes_cleanup[];
    extern const char iceberg_writes_pause_before_commit[];
    extern const char iceberg_writes_lose_metadata_commit_response[];
    extern const char iceberg_writes_lose_metadata_commit_request[];
}

static constexpr auto MAX_TRANSACTION_RETRIES = 100;

// NOLINTBEGIN(clang-analyzer-core.uninitialized.UndefReturn)
// Clang analyzer wrongly thinks the avro GenericDatum value can be uninitialized.
namespace
{

bool canDumpIcebergStats(const Field & field, DataTypePtr type)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
        {
            if (field.isNull())
                return false;
            return canDumpIcebergStats(field, assert_cast<const DataTypeNullable *>(type.get())->getNestedType());
        }
        case TypeIndex::UInt8:
            return isBool(type);
        case TypeIndex::Int32:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::UInt32:
        case TypeIndex::Int64:
        case TypeIndex::DateTime64:
        case TypeIndex::String:
        case TypeIndex::FixedString:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
            return true;
        case TypeIndex::Float32:
        case TypeIndex::Float64:
            /// The Iceberg spec excludes NaN from bounds.
            return !isNaN(field.safeGet<Float64>());
        default:
            return false;
    }
}

/// Whether a float/double partition value is NaN, which the manifest-list partition summary records via `contains_nan` rather than as ordered lower/upper bounds.
bool isNaNPartitionValue(const Field & field, DataTypePtr type)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
            return !field.isNull()
                && isNaNPartitionValue(field, assert_cast<const DataTypeNullable *>(type.get())->getNestedType());
        case TypeIndex::Float32:
        case TypeIndex::Float64:
            return !field.isNull() && std::isnan(field.safeGet<Float64>());
        default:
            return false;
    }
}

/// The unscaled value of a decimal `Field`, whatever carrier it uses. A partition value read out of a
/// manifest is canonicalized to `Decimal256` (see `normalizePartitionValue`), so its carrier does not
/// have to be the carrier of the ClickHouse type of the column it belongs to.
Int256 getDecimalUnscaledValue(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::Decimal32:
            return Int256(field.safeGet<DecimalField<Decimal32>>().getValue().value);
        case Field::Types::Decimal64:
            return Int256(field.safeGet<DecimalField<Decimal64>>().getValue().value);
        case Field::Types::Decimal128:
            return Int256(field.safeGet<DecimalField<Decimal128>>().getValue().value);
        case Field::Types::Decimal256:
            return field.safeGet<DecimalField<Decimal256>>().getValue().value;
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Expected a decimal value of an Iceberg column, got {}", field.getTypeName());
    }
}

template <typename T>
std::vector<uint8_t> dumpValue(T value)
{
    std::vector<uint8_t> bytes(sizeof(T));
    std::memcpy(bytes.data(), &value, sizeof(T));
    return bytes;
}

template <typename DecimalType>
std::vector<uint8_t> dumpDecimalValue(const Field & field)
{
    using NativeType = typename DecimalType::NativeType;

    std::vector<uint8_t> bytes;
    if (field.getType() == Field::Types::String)
    {
        /// A decimal read back from an existing manifest during a manifest rewrite: ClickHouse parses
        /// the Avro `fixed` of a decimal as a `String`, so the value is already the unscaled value in
        /// two's-complement big-endian form; it only needs re-trimming to the minimum number of bytes.
        const auto & str = field.safeGet<String>();
        if (str.empty() || str.size() > sizeof(NativeType))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg decimal value read back from a manifest is {} bytes long, which does not fit into {} bytes of the declared type",
                str.size(),
                sizeof(NativeType));
        bytes.assign(str.begin(), str.end());
    }
    else
    {
        const Int256 unscaled_value = getDecimalUnscaledValue(field);

        bytes.resize(sizeof(NativeType));
        for (size_t i = 0; i < sizeof(NativeType); ++i)
            bytes[sizeof(NativeType) - 1 - i] = static_cast<uint8_t>(static_cast<UInt64>((unscaled_value >> (8 * i)) & Int256(0xFF)));
    }

    size_t first = 0;
    while (first + 1 < bytes.size()
           && ((bytes[first] == 0x00 && (bytes[first + 1] & 0x80) == 0) || (bytes[first] == 0xFF && (bytes[first + 1] & 0x80) != 0)))
        ++first;

    return std::vector<uint8_t>(bytes.begin() + first, bytes.end());
}

template <typename DecimalType>
avro::GenericDatum makeDecimalFixedDatum(const Field & field, const avro::NodePtr & schema)
{
    using NativeType = typename DecimalType::NativeType;

    if (schema->type() != avro::AVRO_FIXED)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg decimal partition values are written as an Avro `fixed`, but the manifest schema declares {}",
            avro::toString(schema->type()));

    const size_t size = schema->fixedSize();
    std::vector<uint8_t> bytes;
    if (field.getType() == Field::Types::String)
    {
        /// A partition value read back from an existing manifest during a manifest rewrite:
        /// ClickHouse parses an Avro `fixed` as a `String`, so the value is already the unscaled
        /// value in two's-complement big-endian form; re-pad it to this schema's width.
        const auto & str = field.safeGet<String>();
        if (str.empty() || str.size() > size)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg decimal partition value read back from a manifest is {} bytes long, which does not fit into the {}-byte `fixed` of the manifest schema",
                str.size(),
                size);
        bytes.assign(size, (str[0] & 0x80) ? 0xFF : 0x00);
        std::copy(str.begin(), str.end(), bytes.end() - str.size());
    }
    else
    {
        const Int256 unscaled_value = getDecimalUnscaledValue(field);
        bytes.assign(size, unscaled_value < 0 ? 0xFF : 0x00);
        for (size_t i = 0; i < size && i < sizeof(NativeType); ++i)
            bytes[size - 1 - i] = static_cast<uint8_t>(static_cast<UInt64>((unscaled_value >> (8 * i)) & Int256(0xFF)));
    }

    avro::GenericDatum datum(schema);
    datum.value<avro::GenericFixed>().value() = std::move(bytes);
    return datum;
}

std::vector<uint8_t> dumpFieldToBytes(const Field & field, DataTypePtr type)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Decimal32:
            return dumpDecimalValue<Decimal32>(field);
        case TypeIndex::Decimal64:
            return dumpDecimalValue<Decimal64>(field);
        case TypeIndex::Decimal128:
            return dumpDecimalValue<Decimal128>(field);
        case TypeIndex::Decimal256:
            return dumpDecimalValue<Decimal256>(field);
        case TypeIndex::Nullable:
            return dumpFieldToBytes(field, assert_cast<const DataTypeNullable *>(type.get())->getNestedType());
        case TypeIndex::Int32:
        case TypeIndex::Date:
        case TypeIndex::Date32:
            /// Iceberg writes `int` and `date` as 4 bytes, while a `Field` keeps them in its 8-byte
            /// slot; `dumpValue` takes the width from its argument type, so narrow before dumping.
            return dumpValue(static_cast<Int32>(field.safeGet<Int32>()));
        case TypeIndex::Int64:
            return dumpValue(field.safeGet<Int64>());
        case TypeIndex::UInt8:
            if (isBool(type))
                return dumpValue(static_cast<UInt8>(field.safeGet<UInt64>() != 0));
            return dumpValue(static_cast<Int32>(applyVisitor(FieldVisitorConvertToNumber<Int64>(), field)));
        case TypeIndex::Int8:
        case TypeIndex::UInt16:
        case TypeIndex::Int16:
            return dumpValue(static_cast<Int32>(applyVisitor(FieldVisitorConvertToNumber<Int64>(), field)));
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
            return dumpValue(applyVisitor(FieldVisitorConvertToNumber<Int64>(), field));
        case TypeIndex::DateTime64:
            return dumpValue(field.safeGet<Decimal64>().getValue().value);
        case TypeIndex::String:
        case TypeIndex::FixedString:
        {
            auto value = field.safeGet<String>();
            std::vector<uint8_t> bytes;
            for (auto elem : value)
                bytes.push_back(elem);
            return bytes;
        }
        case TypeIndex::Float64:
            return dumpValue(field.safeGet<Float64>());
        case TypeIndex::Float32:
            /// `Field` stores `Float32` as `Float64`: narrow it, or 8 bytes would be written instead of 4.
            return dumpValue(static_cast<Float32>(field.safeGet<Float64>()));
        default:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can not dump such stats");
        }
    }
}

/// Retains only the bounds that can be serialized. A field left out is simply absent from the
/// manifest bounds map, which readers treat as "bound unknown" for that column.
std::vector<std::pair<size_t, Field>> filterWritableStatistics(
    const std::vector<std::pair<size_t, Field>> & statistics,
    const std::unordered_map<size_t, size_t> & field_id_to_column_index,
    SharedHeader sample_block)
{
    std::vector<std::pair<size_t, Field>> writable;
    writable.reserve(statistics.size());
    for (const auto & [field_id, stat] : statistics)
    {
        auto type = sample_block->getDataTypes()[field_id_to_column_index.at(field_id)];
        if (canDumpIcebergStats(stat, type))
            writable.emplace_back(field_id, stat);
    }
    return writable;
}

}

String removeEscapedSlashes(const String & json_str)
{
    size_t pos = json_str.find("\\/");
    if (pos == String::npos)
        return json_str;

    String result;
    result.reserve(json_str.size());

    size_t start = 0;
    while (pos != String::npos)
    {
        result.append(json_str, start, pos - start);
        result.push_back('/');

        start = pos + 2;
        pos = json_str.find("\\/", start);
    }
    result.append(json_str, start, String::npos);

    return result;
}

String stringifyJSON(const Poco::Dynamic::Var & json, unsigned indent)
{
    std::ostringstream oss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    Poco::JSON::Stringifier::stringify(json, oss, indent);
    return removeEscapedSlashes(oss.str());
}

static void extendSchemaForPartitions(
    String & schema,
    const std::vector<String> & partition_columns,
    const DataTypes & partition_types,
    const Poco::JSON::Array::Ptr & partition_spec_fields)
{
    /// Iceberg projects the manifest `partition` values onto the spec by field-id, so reuse
    /// the persisted spec ids. A legacy v1 spec may omit them; there the spec assigns partition
    /// field-ids sequentially from 1000, so fall back to that default when any id is missing.
    bool spec_has_all_ids = partition_spec_fields && partition_spec_fields->size() == partition_columns.size();
    if (spec_has_all_ids)
    {
        for (size_t i = 0; i < partition_columns.size(); ++i)
        {
            if (!partition_spec_fields->getObject(static_cast<UInt32>(i))->has(Iceberg::f_field_id))
            {
                spec_has_all_ids = false;
                break;
            }
        }
    }

    Poco::JSON::Array::Ptr partition_fields = new Poco::JSON::Array;
    for (size_t i = 0; i < partition_columns.size(); ++i)
    {
        Int32 field_id = spec_has_all_ids
            ? partition_spec_fields->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_field_id)
            : static_cast<Int32>(1000 + i);

        Poco::JSON::Object::Ptr field = new Poco::JSON::Object;
        field->set(Iceberg::f_field_id, field_id);
        field->set(Iceberg::f_name, partition_columns[i]);
        field->set(Iceberg::f_type, getAvroType(partition_types[i], field_id));
        partition_fields->add(field);
    }

    std::string json_representation = stringifyJSON(partition_fields);

    std::string from = "#";
    size_t start_pos = schema.find(from);
    if (start_pos != std::string::npos)
    {
        schema.replace(start_pos, from.size(), json_representation);
    }
}

namespace
{
void setVersionedField(avro::GenericRecord & rec, const auto & value, const String & field_name)
{
    size_t field_index = rec.fieldIndex(field_name);
    const avro::NodePtr & field_schema = rec.schema()->leafAt(static_cast<UInt32>(field_index));

    if (field_schema->type() == avro::AVRO_UNION)
    {
        avro::GenericUnion field(field_schema);
        field.selectBranch(1);
        field.datum() = avro::GenericDatum(value);
        rec.fieldAt(field_index) = avro::GenericDatum(field_schema, field);
    }
    else
    {
        rec.fieldAt(field_index) = avro::GenericDatum(value);
    }
}

void setVersionedFieldNull(avro::GenericRecord & rec, const String & field_name)
{
    size_t field_index = rec.fieldIndex(field_name);
    const avro::NodePtr & field_schema = rec.schema()->leafAt(static_cast<UInt32>(field_index));

    if (field_schema->type() != avro::AVRO_UNION)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg manifest field '{}' is not optional, cannot write null into it", field_name);

    avro::GenericUnion field(field_schema);
    field.selectBranch(0);
    rec.fieldAt(field_index) = avro::GenericDatum(field_schema, field);
}

template <typename T>
void setVersionedField(avro::GenericRecord & rec, const std::optional<T> & value, const String & field_name)
{
    if (value)
        setVersionedField(rec, *value, field_name);
    else
        setVersionedFieldNull(rec, field_name);
}

}

/// The schema with id `schema_id` among the schemas of `metadata`; null if there is none.
static Poco::JSON::Object::Ptr getSchemaById(const Poco::JSON::Object::Ptr & metadata, Int64 schema_id)
{
    auto schemas = metadata->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        auto schema = schemas->getObject(static_cast<UInt32>(i));
        if (schema->getValue<Int64>(Iceberg::f_schema_id) == schema_id)
            return schema;
    }
    return nullptr;
}

/// Throws if the column `path` of type `type`, or one of its nested fields, denotes another field in `current_field_ids` than in
/// `planned_field_ids`, as a name does after a column is renamed and another one is added under its name. A name absent from the
/// current schema is left to `validateIcebergFieldIds`, which rejects it when the data file is written. The paths are the ones
/// `validateIcebergFieldIds` checks.
static void checkFieldIdsKept(
    const DataTypePtr & type, const String & path, const ColumnNameToFieldId & planned_field_ids, const ColumnNameToFieldId & current_field_ids)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
            checkFieldIdsKept(assert_cast<const DataTypeNullable &>(*type).getNestedType(), path, planned_field_ids, current_field_ids);
            return;
        case TypeIndex::LowCardinality:
            checkFieldIdsKept(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType(), path, planned_field_ids, current_field_ids);
            return;
        default:
            break;
    }

    const auto current = current_field_ids.find(path);
    if (current == current_field_ids.end())
        return;
    const auto planned = planned_field_ids.find(path);
    if (planned == planned_field_ids.end() || planned->second != current->second)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Metadata changed during write operation, try again: column '{}' of the insert denotes another field of the table "
            "than when the insert was planned",
            path);

    switch (type->getTypeId())
    {
        case TypeIndex::Tuple:
        {
            const auto & tuple = assert_cast<const DataTypeTuple &>(*type);
            for (size_t i = 0; i < tuple.getElements().size(); ++i)
                checkFieldIdsKept(tuple.getElement(i), path + "." + tuple.getNameByPosition(i + 1), planned_field_ids, current_field_ids);
            break;
        }
        case TypeIndex::Array:
            checkFieldIdsKept(assert_cast<const DataTypeArray &>(*type).getNestedType(), path + ".element", planned_field_ids, current_field_ids);
            break;
        case TypeIndex::Map:
        {
            const auto & map = assert_cast<const DataTypeMap &>(*type);
            checkFieldIdsKept(map.getKeyType(), path + ".key", planned_field_ids, current_field_ids);
            checkFieldIdsKept(map.getValueType(), path + ".value", planned_field_ids, current_field_ids);
            break;
        }
        default:
            break;
    }
}

Poco::JSON::Object::Ptr getCurrentSchema(const Poco::JSON::Object::Ptr & metadata)
{
    Int32 current_schema_id = metadata->getValue<Int32>(Iceberg::f_current_schema_id);
    auto schemas = metadata->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        auto schema = schemas->getObject(static_cast<UInt32>(i));
        if (schema->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
            return schema;
    }
    throw Exception(
        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
        "Not found schema with current-schema-id {} in the schemas list",
        current_schema_id);
}

bool canWritePartitionValue(const Field & value)
{
    /// Must agree with `make_value_datum` in `generateManifestFile`.
    switch (value.getType())
    {
        case Field::Types::Null:
        case Field::Types::Int64:
        case Field::Types::UInt64:
        case Field::Types::String:
        case Field::Types::Float64:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
            return true;
        default:
            return false;
    }
}

ManifestPartitionSummary::ManifestPartitionSummary(const DataTypes & partition_types)
{
    fields.reserve(partition_types.size());
    for (const auto & type : partition_types)
    {
        auto & field = fields.emplace_back();
        field.type = type;
    }
}

void ManifestPartitionSummary::add(const Row & partition_value)
{
    if (partition_value.size() != fields.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg partition tuple has {} values, but the manifest partition summary has {} fields",
            partition_value.size(),
            fields.size());

    for (size_t i = 0; i < fields.size(); ++i)
    {
        auto & field = fields[i];
        const Field & value = partition_value[i];
        if (value.isNull())
            field.contains_null = true;
        else if (isNaNPartitionValue(value, field.type))
            field.contains_nan = true;
        else if (!canDumpIcebergStats(value, field.type))
            field.bounds_unavailable = true;
        else
        {
            if (!field.lower_bound || icebergBoundLess(value, *field.lower_bound))
                field.lower_bound = value;
            if (!field.upper_bound || icebergBoundLess(*field.upper_bound, value))
                field.upper_bound = value;
        }
    }
}

void generateManifestFile(
    Poco::JSON::Object::Ptr metadata,
    const std::vector<String> & partition_columns,
    const std::vector<Row> & per_file_partition_values,
    const DataTypes & partition_types,
    const std::vector<IcebergPathFromMetadata> & data_file_names,
    const std::vector<UInt64> & data_file_row_counts,
    const std::vector<UInt64> & data_file_byte_counts,
    const std::optional<DataFileStatistics> & data_file_statistics,
    SharedHeader sample_block,
    Poco::JSON::Object::Ptr new_snapshot,
    const String & format,
    Poco::JSON::Object::Ptr partition_spec,
    Int64 partition_spec_id,
    WriteBuffer & buf,
    Iceberg::FileContentType content_type,
    std::optional<Int64> user_defined_sequence_number,
    std::optional<Int64> user_defined_snapshot_id,
    const std::vector<String> & data_file_formats,
    const std::vector<DataFileColumnStatistics> & per_file_statistics,
    const std::vector<std::optional<Int32>> & data_file_sort_order_ids,
    const std::vector<DataFileEntryLineage> & per_file_entry_lineage,
    Poco::JSON::Object::Ptr schema_to_serialize,
    const std::vector<const DataFileStatistics *> * per_file_fresh_statistics,
    const std::vector<DeletionVectorLocation> & per_file_deletion_vectors)
{
    /// A throw, not a `chassert`: mis-pairing statistics with data files publishes metadata that is
    /// wrong in the unsafe direction for external readers, and `chassert` compiles out of release builds.
    if (per_file_fresh_statistics && per_file_fresh_statistics->size() != data_file_names.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "per_file_fresh_statistics size does not match number of data files: {} vs {}",
            per_file_fresh_statistics->size(),
            data_file_names.size());

    chassert(
        data_file_formats.empty() || data_file_formats.size() == data_file_names.size(),
        "data_file_formats size does not match number of data files");
    chassert(
        per_file_statistics.empty() || per_file_statistics.size() == data_file_names.size(),
        "per_file_statistics size does not match number of data files");
    chassert(
        data_file_sort_order_ids.empty() || data_file_sort_order_ids.size() == data_file_names.size(),
        "data_file_sort_order_ids size does not match number of data files");
    chassert(
        per_file_entry_lineage.empty() || per_file_entry_lineage.size() == data_file_names.size(),
        "per_file_entry_lineage size does not match number of data files");

    if (!per_file_deletion_vectors.empty() && per_file_deletion_vectors.size() != data_file_names.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "per_file_deletion_vectors size does not match number of files: {} vs {}",
            per_file_deletion_vectors.size(),
            data_file_names.size());

    if (per_file_partition_values.size() != data_file_names.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg manifest needs one partition tuple per data file, got {} tuples for {} files",
            per_file_partition_values.size(),
            data_file_names.size());

    if (partition_types.size() != partition_columns.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg manifest partition arity mismatch: {} partition columns but {} types",
            partition_columns.size(),
            partition_types.size());

    for (const auto & partition_values : per_file_partition_values)
        if (partition_values.size() != partition_columns.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Iceberg manifest partition arity mismatch: {} partition columns but {} values",
                partition_columns.size(),
                partition_values.size());

    Int32 version = metadata->getValue<Int32>(Iceberg::f_format_version);
    String schema_representation;
    if (version == 1)
        schema_representation = manifest_entry_v1_schema;
    else if (version == 2)
        schema_representation = manifest_entry_v2_schema;
    else if (version == 3)
        schema_representation = manifest_entry_v3_schema;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported iceberg format-version {}", version);

    extendSchemaForPartitions(schema_representation, partition_columns, partition_types, partition_spec->getArray(Iceberg::f_fields));
    auto schema = avro::compileJsonSchemaFromString(schema_representation);

    const avro::NodePtr & root_schema = schema.root(); // NOLINT

    if (root_schema->type() != avro::AVRO_RECORD)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg manifest file schema must be record");

    Poco::JSON::Object::Ptr schema_object_to_write = schema_to_serialize ? schema_to_serialize : getCurrentSchema(metadata);
    std::string json_representation = stringifyJSON(schema_object_to_write, 4);

    auto adapter = std::make_unique<OutputStreamWriteBufferAdapter>(buf);
    avro::DataFileWriter<avro::GenericDatum> writer(std::move(adapter), schema);
    /// avro-cpp's compiled schema loses the Iceberg field-id/element-id attributes; write the
    /// original id-carrying JSON as the avro.schema header so external readers can plan a scan.
    writer.setMetadata(Iceberg::f_avro_schema, schema_representation);
    writer.setMetadata(Iceberg::f_schema, json_representation);
    writer.setMetadata(Iceberg::f_schema_id, std::to_string(schema_object_to_write->getValue<Int32>(Iceberg::f_schema_id)));
    writer.setMetadata(Iceberg::f_format_version, std::to_string(version));

    writer.setMetadata(Iceberg::f_partition_spec, stringifyJSON(partition_spec->getArray(Iceberg::f_fields)));
    writer.setMetadata(Iceberg::f_manifest_partition_spec_id, std::to_string(partition_spec_id));
    if (version >= 2)
        writer.setMetadata(Iceberg::f_content, content_type == Iceberg::FileContentType::DATA ? "data" : "deletes");
    for (size_t file_idx = 0; file_idx < data_file_names.size(); ++file_idx)
    {
        const auto & data_file_name = data_file_names[file_idx];
        avro::GenericDatum manifest_datum(root_schema);
        avro::GenericRecord & manifest = manifest_datum.value<avro::GenericRecord>();

        /// A metadata-only rewrite (non-empty per_file_entry_lineage) writes each entry as EXISTING, keeping the snapshot-id and sequence number that originally added the file rather than re-stamping it as ADDED.
        const DataFileEntryLineage * entry_lineage
            = per_file_entry_lineage.empty() ? nullptr : &per_file_entry_lineage[file_idx];

        manifest.field(Iceberg::f_status)
            = avro::GenericDatum(entry_lineage ? static_cast<Int32>(ManifestEntryStatus::EXISTING)
                                               : static_cast<Int32>(ManifestEntryStatus::ADDED));
        Int64 snapshot_id = (entry_lineage && entry_lineage->added_snapshot_id)
            ? *entry_lineage->added_snapshot_id
            : user_defined_snapshot_id.value_or(new_snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id));

        setVersionedField(manifest, snapshot_id, Iceberg::f_snapshot_id);

        if (version > 1)
        {
            /// An ADDED entry leaves the sequence numbers null and readers inherit them from the manifest list
            /// (https://iceberg.apache.org/spec/#sequence-number-inheritance), so the manifest does not depend on the
            /// committing snapshot. An EXISTING entry keeps the values of the snapshot that added the file.
            std::optional<Int64> sequence_number = (entry_lineage && entry_lineage->sequence_number)
                ? entry_lineage->sequence_number
                : user_defined_sequence_number;

            /// The file sequence number is always that of the committing snapshot, so a new file always inherits it.
            std::optional<Int64> file_sequence_number = (entry_lineage && entry_lineage->file_sequence_number)
                ? entry_lineage->file_sequence_number
                : (entry_lineage ? sequence_number : std::optional<Int64>{});

            setVersionedField(manifest, sequence_number, Iceberg::f_sequence_number);
            setVersionedField(manifest, file_sequence_number, Iceberg::f_file_sequence_number);
        }
        avro::GenericRecord & data_file = manifest.field(Iceberg::f_data_file).value<avro::GenericRecord>();
        if (version > 1)
            data_file.field(Iceberg::f_content) = avro::GenericDatum(static_cast<Int32>(content_type));
        data_file.field(Iceberg::f_file_path) = avro::GenericDatum(data_file_name.serialize());
        data_file.field(Iceberg::f_file_format)
            = avro::GenericDatum(data_file_formats.empty() ? format : data_file_formats[file_idx]);

        /// When per-file statistics were supplied, this entry describes only its own data file; the shared
        /// `data_file_statistics` accumulator covers every file of the manifest and is the fallback.
        /// Independent of `per_file_statistics` below, which carries pre-serialized bytes over verbatim.
        const DataFileStatistics * effective_statistics
            = per_file_fresh_statistics ? (*per_file_fresh_statistics)[file_idx]
                                        : (data_file_statistics ? &*data_file_statistics : nullptr);

        /// Writes (field-id, value) pairs into the union-typed `field_name` array of the data_file record.
        auto set_fields = [&]<typename K, typename T, typename U>(
                              const std::vector<std::pair<K, T>> & statistics, const std::string & field_name, U && dump_function)
        {
            auto & data_file_record = data_file.field(field_name);
            data_file_record.selectBranch(1);
            auto & record_values = data_file_record.value<avro::GenericArray>();
            auto schema_element = record_values.schema()->leafAt(0);
            for (const auto & [field_id, value] : statistics)
            {
                avro::GenericDatum record_datum(schema_element);
                auto & record = record_datum.value<avro::GenericRecord>();
                record.field(Iceberg::f_key) = static_cast<Int32>(field_id);
                record.field(Iceberg::f_value) = dump_function(field_id, value);
                record_values.value().push_back(record_datum);
            }
        };

        if (!per_file_statistics.empty())
        {
            /// Manifest-only rewrite: carry over the source file's column stats verbatim.
            const auto & stats = per_file_statistics[file_idx];
            /// Bounds are raw bytes; convert to std::vector<uint8_t> to produce an Avro `bytes` datum.
            auto to_bytes = [](Int32, const String & value)
            { return std::vector<uint8_t>(value.begin(), value.end()); };
            set_fields(stats.column_sizes, Iceberg::f_column_sizes, [](Int32, Int64 value) { return value; });
            set_fields(stats.value_counts, Iceberg::f_value_counts, [](Int32, Int64 value) { return value; });
            set_fields(stats.null_value_counts, Iceberg::f_null_value_counts, [](Int32, Int64 value) { return value; });
            set_fields(stats.nan_value_counts, Iceberg::f_nan_value_counts, [](Int32, Int64 value) { return value; });
            set_fields(stats.lower_bounds, Iceberg::f_lower_bounds, to_bytes);
            set_fields(stats.upper_bounds, Iceberg::f_upper_bounds, to_bytes);
        }
        else if (effective_statistics)
        {
            auto column_sizes = effective_statistics->getColumnSizes();
            if (!column_sizes.empty())
                set_fields(column_sizes, Iceberg::f_column_sizes, [](size_t, size_t value) { return static_cast<Int64>(value); });

            auto null_counts = effective_statistics->getNullCounts();
            set_fields(null_counts, Iceberg::f_null_value_counts, [](size_t, size_t value) { return static_cast<Int64>(value); });

            auto nan_counts = effective_statistics->getNanCounts();
            if (!nan_counts.empty())
                set_fields(nan_counts, Iceberg::f_nan_value_counts, [](size_t, size_t value) { return static_cast<Int64>(value); });

            std::unordered_map<size_t, size_t> field_id_to_column_index;
            auto field_ids = effective_statistics->getFieldIds();
            for (size_t i = 0; i < field_ids.size(); ++i)
                field_id_to_column_index[field_ids[i]] = i;

            auto dump_fields = [&](size_t field_id, Field value)
            { return dumpFieldToBytes(value, sample_block->getDataTypes()[field_id_to_column_index.at(field_id)]); };

            auto lower_statistics
                = filterWritableStatistics(effective_statistics->getLowerBounds(), field_id_to_column_index, sample_block);
            if (!lower_statistics.empty())
            {
                set_fields(lower_statistics, Iceberg::f_lower_bounds, dump_fields);
            }
            auto upper_statistics
                = filterWritableStatistics(effective_statistics->getUpperBounds(), field_id_to_column_index, sample_block);
            if (!upper_statistics.empty())
            {
                set_fields(upper_statistics, Iceberg::f_upper_bounds, dump_fields);
            }
        }
        data_file.field(Iceberg::f_record_count) = avro::GenericDatum(static_cast<Int64>(data_file_row_counts[file_idx]));
        data_file.field(Iceberg::f_file_size_in_bytes) = avro::GenericDatum(static_cast<Int64>(data_file_byte_counts[file_idx]));

        if (!per_file_statistics.empty())
        {
            /// Manifest-only rewrite: carry over the source file's split offsets verbatim.
            const auto & split_offsets = per_file_statistics[file_idx].split_offsets;
            if (split_offsets.has_value() && data_file.hasField(Iceberg::f_split_offsets))
            {
                auto & split_offsets_field = data_file.field(Iceberg::f_split_offsets);
                split_offsets_field.selectBranch(1);
                auto & split_offsets_array = split_offsets_field.value<avro::GenericArray>().value();
                for (Int64 offset : *split_offsets)
                    split_offsets_array.push_back(avro::GenericDatum(offset));
            }
        }
        else if (per_file_fresh_statistics && effective_statistics && !effective_statistics->getSplitOffsets().empty()
            && data_file.hasField(Iceberg::f_split_offsets))
        {
            auto & split_offsets_field = data_file.field(Iceberg::f_split_offsets);
            split_offsets_field.selectBranch(1);
            auto & split_offsets_array = split_offsets_field.value<avro::GenericArray>().value();
            for (UInt64 offset : effective_statistics->getSplitOffsets())
                split_offsets_array.push_back(avro::GenericDatum(static_cast<Int64>(offset)));
        }

        if (!per_file_deletion_vectors.empty())
        {
            if (version < 3)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Deletion vectors require Iceberg format-version 3, got {}", version);
            const auto & deletion_vector = per_file_deletion_vectors[file_idx];
            setVersionedField(data_file, deletion_vector.referenced_data_file.serialize(), Iceberg::f_referenced_data_file);
            setVersionedField(data_file, deletion_vector.content_offset, Iceberg::f_content_offset);
            setVersionedField(data_file, deletion_vector.content_size_in_bytes, Iceberg::f_content_size_in_bytes);
        }

        /// Preserve the source file's sort_order_id.
        if (!data_file_sort_order_ids.empty() && data_file_sort_order_ids[file_idx].has_value())
        {
            auto & sort_order_field = data_file.field(Iceberg::f_sort_order_id);
            sort_order_field.selectBranch(1);
            sort_order_field.value<Int32>() = *data_file_sort_order_ids[file_idx];
        }

        const Row & file_partition_values = per_file_partition_values[file_idx];
        avro::GenericRecord & partition_record = data_file.field("partition").value<avro::GenericRecord>();
        for (size_t i = 0; i < partition_columns.size(); ++i)
        {
            size_t field_index = 0;
            if (!partition_record.schema()->nameIndex(partition_columns[i], field_index))
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Partition field {} not found in manifest schema",
                    partition_columns[i]);

            const avro::NodePtr & field_schema = partition_record.schema()->leafAt(static_cast<UInt32>(field_index));

            /// Build the Avro datum holding the partition value; throws on an unsupported type.
            auto make_value_datum = [&](const avro::NodePtr & value_schema) -> avro::GenericDatum
            {
                /// Decimals are dispatched on the column type rather than on the `Field` type, because
                /// `DateTime64` also lives in a `DecimalField` while Iceberg writes it as a plain `long`.
                switch (removeNullable(partition_types[i])->getTypeId())
                {
                    case TypeIndex::Decimal32:
                        return makeDecimalFixedDatum<Decimal32>(file_partition_values[i], value_schema);
                    case TypeIndex::Decimal64:
                        return makeDecimalFixedDatum<Decimal64>(file_partition_values[i], value_schema);
                    case TypeIndex::Decimal128:
                        return makeDecimalFixedDatum<Decimal128>(file_partition_values[i], value_schema);
                    case TypeIndex::Decimal256:
                        return makeDecimalFixedDatum<Decimal256>(file_partition_values[i], value_schema);
                    default:
                        break;
                }

                if (isBool(removeNullable(partition_types[i])))
                    return avro::GenericDatum(applyVisitor(FieldVisitorConvertToNumber<UInt64>(), file_partition_values[i]) != 0);

                /// `Float32` values are carried in a `Float64` field, but an Avro `float` must be written as four bytes:
                /// a `double` datum would be encoded as eight and shift all the following fields.
                if (value_schema->type() == avro::AVRO_FLOAT)
                    return avro::GenericDatum(static_cast<float>(applyVisitor(FieldVisitorConvertToNumber<Float64>(), file_partition_values[i])));

                switch (file_partition_values[i].getType())
                {
                    case Field::Types::Int64:
                    case Field::Types::UInt64:
                        return avro::GenericDatum(file_partition_values[i].safeGet<Int64>());
                    case Field::Types::String:
                    {
                        const auto & value = file_partition_values[i].safeGet<String>();
                        /// Avro strings must be UTF-8.
                        if (value_schema->type() == avro::AVRO_STRING
                            && !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
                            throw Exception(
                                ErrorCodes::INCORRECT_DATA,
                                "Cannot write a partition value that is not valid UTF-8 into Iceberg partition column '{}'",
                                partition_columns[i]);
                        return avro::GenericDatum(value);
                    }
                    case Field::Types::Float64:
                        return avro::GenericDatum(file_partition_values[i].safeGet<Float64>());
                    case Field::Types::Decimal32:
                        return avro::GenericDatum(file_partition_values[i].safeGet<Decimal32>().getValue());
                    case Field::Types::Decimal64:
                        return avro::GenericDatum(file_partition_values[i].safeGet<Decimal64>().getValue());
                    default:
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unsupported type to write into avro file {}",
                            file_partition_values[i].getType());
                }
            };

            const bool is_nullable_partition = partition_types[i]->isNullable();
            const bool is_null_value = file_partition_values[i].getType() == Field::Types::Null;

            if (is_nullable_partition)
            {
                /// Nullable partition columns are Avro `["null", T]` unions: NULL is branch 0, a value is branch 1.
                const avro::NodePtr & union_schema = field_schema;

                avro::GenericUnion union_field(union_schema);
                if (is_null_value)
                {
                    union_field.selectBranch(0);
                }
                else
                {
                    union_field.selectBranch(1);
                    union_field.datum() = make_value_datum(union_schema->leafAt(1));
                }
                partition_record.field(partition_columns[i]) = avro::GenericDatum(union_schema, union_field);
            }
            else
            {
                if (is_null_value)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Got NULL partition value for non-nullable partition column {}",
                        partition_columns[i]);
                partition_record.field(partition_columns[i]) = make_value_datum(field_schema);
            }
        }

        writer.write(manifest_datum);
    }
    writer.close();
}

void generateManifestList(
    const Iceberg::IcebergPathResolver & path_resolver,
    Poco::JSON::Object::Ptr metadata,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const std::vector<Iceberg::IcebergPathFromMetadata> & manifest_entry_names,
    Poco::JSON::Object::Ptr new_snapshot,
    const std::vector<Int64> & manifest_entry_sizes,
    WriteBuffer & buf,
    Iceberg::FileContentType content_type,
    bool use_previous_snapshots,
    const std::vector<Iceberg::FileContentType> & per_entry_content_types,
    const std::vector<ManifestListEntryCounts> & entry_counts,
    const std::unordered_set<String> & carry_forward_manifest_paths,
    const std::vector<Int64> & entry_partition_spec_ids,
    const std::vector<ManifestPartitionSummary> & entry_partition_summaries,
    const std::vector<Int64> & entry_row_counts,
    const std::vector<Int64> & entry_file_counts,
    const std::vector<DeleteManifestListEntry> & delete_manifest_entries)
{
    chassert(
        per_entry_content_types.empty() || per_entry_content_types.size() == manifest_entry_names.size(),
        "per_entry_content_types size does not match number of manifest entries");
    chassert(
        entry_partition_spec_ids.empty() || entry_partition_spec_ids.size() == manifest_entry_names.size(),
        "entry_partition_spec_ids size does not match number of manifest entries");
    chassert(
        entry_partition_summaries.empty() || entry_partition_summaries.size() == manifest_entry_names.size(),
        "entry_partition_summaries size does not match number of manifest entries");
    /// When provided, entry_counts marks a manifest rewrite and supplies per-entry counts.
    chassert(
        entry_counts.empty() || entry_counts.size() == manifest_entry_names.size(),
        "entry_counts size does not match number of manifest entries");
    const bool manifest_rewrite = !entry_counts.empty();
    if (!manifest_rewrite && entry_row_counts.size() != manifest_entry_names.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg manifest list needs one row count per manifest entry, got {} counts for {} entries",
            entry_row_counts.size(),
            manifest_entry_names.size());
    if (!manifest_rewrite && entry_file_counts.size() != manifest_entry_names.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg manifest list needs one file count per manifest entry, got {} counts for {} entries",
            entry_file_counts.size(),
            manifest_entry_names.size());

    Int32 version = metadata->getValue<Int32>(Iceberg::f_format_version);
    String schema_representation;
    if (version == 1)
        schema_representation = manifest_list_v1_schema;
    else if (version == 2)
        schema_representation = manifest_list_v2_schema;
    else if (version == 3)
        schema_representation = manifest_list_v3_schema;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported iceberg format-version {}", version);

    auto schema = avro::compileJsonSchemaFromString(schema_representation); // NOLINT

    auto adapter = std::make_unique<OutputStreamWriteBufferAdapter>(buf);
    avro::DataFileWriter<avro::GenericDatum> writer(std::move(adapter), schema);
    /// See generateManifestFile: avro-cpp drops the Iceberg field-id/element-id attributes, so
    /// write the original id-carrying JSON as the avro.schema header for external readers.
    writer.setMetadata(Iceberg::f_avro_schema, schema_representation);
    writer.setMetadata(Iceberg::f_format_version, std::to_string(version));

    /// Writes the `partitions` field summary of one manifest-list entry; readers use its bounds to skip whole
    /// manifests. Left null when no summaries are supplied (unpartitioned table).
    auto write_partition_summary_fields = [&](avro::GenericRecord & entry, const std::vector<ManifestPartitionSummary::FieldSummary> & fields)
    {
        auto & partitions_field = entry.field(Iceberg::f_partitions);
        partitions_field.selectBranch(1);
        auto & summaries = partitions_field.value<avro::GenericArray>();
        auto summary_schema = summaries.schema()->leafAt(0);
        for (const auto & field_summary : fields)
        {
            avro::GenericDatum summary_datum(summary_schema);
            auto & summary_record = summary_datum.value<avro::GenericRecord>();
            summary_record.field(Iceberg::f_contains_null) = avro::GenericDatum(field_summary.contains_null);
            if (field_summary.contains_nan)
            {
                /// NaN float/double partition values are recorded via `contains_nan`, never as ordered bounds.
                auto & contains_nan = summary_record.field(Iceberg::f_contains_nan);
                contains_nan.selectBranch(1);
                contains_nan.value<bool>() = true;
            }
            /// A type whose bounds we cannot serialize (e.g. `UUID`) leaves the bounds null, matching the data-file statistics path.
            if (!field_summary.bounds_unavailable && field_summary.lower_bound && field_summary.upper_bound)
            {
                auto & lower = summary_record.field(Iceberg::f_lower_bound);
                lower.selectBranch(1);
                lower.value<std::vector<uint8_t>>() = dumpFieldToBytes(*field_summary.lower_bound, field_summary.type);
                auto & upper = summary_record.field(Iceberg::f_upper_bound);
                upper.selectBranch(1);
                upper.value<std::vector<uint8_t>>() = dumpFieldToBytes(*field_summary.upper_bound, field_summary.type);
            }
            summaries.value().push_back(summary_datum);
        }
    };

    auto write_partition_summary = [&](avro::GenericRecord & entry, size_t entry_idx)
    {
        if (entry_partition_summaries.empty())
            return;
        write_partition_summary_fields(entry, entry_partition_summaries[entry_idx].getFields());
    };

    Int64 snapshot_first_row_id = 0;
    Int64 next_first_row_id = 0;
    if (version > 2)
    {
        if (manifest_rewrite)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Rewriting an Iceberg manifest list is not supported for format-version 3: the row-lineage "
                "'first_row_id' of a rewritten manifest is not round-tripped");
        if (!new_snapshot->has(Iceberg::f_first_row_id) || new_snapshot->isNull(Iceberg::f_first_row_id))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Snapshot of a format-version 3 Iceberg table has no '{}', cannot assign row ids to the added data files",
                Iceberg::f_first_row_id);
        snapshot_first_row_id = new_snapshot->getValue<Int64>(Iceberg::f_first_row_id);
        if (snapshot_first_row_id < 0)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Snapshot of a format-version 3 Iceberg table has a negative '{}' ({}), cannot assign row ids",
                Iceberg::f_first_row_id,
                snapshot_first_row_id);
        next_first_row_id = snapshot_first_row_id;
    }
    auto reserve_row_ids = [&](Int64 rows)
    {
        const Int64 first_row_id = next_first_row_id;
        if (common::addOverflow(first_row_id, rows, next_first_row_id))
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Cannot assign row ids to {} rows starting at row id {}: the row id overflows",
                rows,
                first_row_id);
        return first_row_id;
    };
    if (use_previous_snapshots || !carry_forward_manifest_paths.empty())
    {
        auto parent_snapshot_id = new_snapshot->getValue<Int64>(Iceberg::f_parent_snapshot_id);
        auto snapshots = metadata->getArray(Iceberg::f_snapshots);
        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            if (snapshots->getObject(static_cast<UInt32>(i))->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == parent_snapshot_id)
            {
                auto manifest_list = Iceberg::IcebergPathFromMetadata::deserialize(
                    snapshots->getObject(static_cast<UInt32>(i))->getValue<String>(Iceberg::f_manifest_list));

                auto resolved_manifest_list_path = path_resolver.resolve(manifest_list);
                forEachAvroEntry(resolved_manifest_list_path, object_storage, context, "IcebergWrites",
                    [&](const avro::GenericDatum & datum)
                    {
                        if (datum.type() != avro::AVRO_RECORD)
                            throw Exception(
                                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                "Manifest list {} contains an entry with Avro type {}, but a record is required",
                                resolved_manifest_list_path,
                                static_cast<int>(datum.type()));

                        const avro::GenericRecord & old_entry = datum.value<avro::GenericRecord>();

                        auto validate_field_type = [&](const String & field_name, avro::Type expected_type) -> const avro::GenericDatum &
                        {
                            if (!old_entry.hasField(field_name))
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} entry is missing required field '{}'",
                                    resolved_manifest_list_path,
                                    field_name);

                            const avro::GenericDatum & field = old_entry.field(field_name);
                            if (field.type() != expected_type)
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} field '{}' has Avro type {}, but type {} is required",
                                    resolved_manifest_list_path,
                                    field_name,
                                    static_cast<int>(field.type()),
                                    static_cast<int>(expected_type));

                            return field;
                        };

                        const avro::GenericDatum & old_manifest_path = validate_field_type(Iceberg::f_manifest_path, avro::AVRO_STRING);

                        /// When a path filter is supplied, copy only the matching entries.
                        if (!carry_forward_manifest_paths.empty()
                            && !carry_forward_manifest_paths.contains(old_manifest_path.value<std::string>()))
                            return;
                        avro::GenericDatum new_datum(schema.root());
                        avro::GenericRecord & new_entry = new_datum.value<avro::GenericRecord>();

                        auto copy_required_field = [&](const String & field_name, avro::Type expected_type)
                        {
                            new_entry.field(field_name) = validate_field_type(field_name, expected_type);
                        };

                        new_entry.field(f_manifest_path) = old_manifest_path;
                        copy_required_field(Iceberg::f_manifest_length, avro::AVRO_LONG);
                        copy_required_field(Iceberg::f_partition_spec_id, avro::AVRO_INT);
                        /// iceberg-spark changed `f_added_snapshot_id` from 'null, long' to 'long' (apache/iceberg#11626); rewrite with the new schema in case we read the old type.
                        if (old_entry.hasField(Iceberg::f_added_snapshot_id))
                        {
                            const avro::GenericDatum & old_added_snapshot_id_entry = old_entry.field(Iceberg::f_added_snapshot_id);
                            if (old_added_snapshot_id_entry.type() != avro::AVRO_LONG)
                                throw Exception(
                                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                    "Manifest list {} field '{}' has Avro type {}, but a non-null long is required",
                                    resolved_manifest_list_path,
                                    Iceberg::f_added_snapshot_id,
                                    static_cast<int>(old_added_snapshot_id_entry.type()));

                            new_entry.field(f_added_snapshot_id) = old_added_snapshot_id_entry.value<Int64>();
                        }
                        else
                            /// This only happens when we read data written by a old version of iceberg, which violates the spec of iceberg.
                            throw Exception(
                                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                "Manifest list {} has null value for field '{}', but it is required",
                                resolved_manifest_list_path,
                                Iceberg::f_added_snapshot_id);
                        auto add_field_to_datum = [&](const String & field)
                        {
                            if (old_entry.hasField(field))
                                new_entry.field(field) = old_entry.field(field);
                        };
                        /// v1 lists hold the counts as `["null", T]` unions and avro-cpp encodes a datum by its own union-ness, so each
                        /// count is rebuilt in the new list's shape. Iceberg Java < 1.5 names the file counts `added_data_files_count` etc.
                        auto copy_count = [&](const String & field, const char * old_name, avro::Type type)
                        {
                            String source = field;
                            if (!old_entry.hasField(source) && old_name)
                                source = old_name;
                            if (!old_entry.hasField(source) || old_entry.field(source).type() == avro::AVRO_NULL)
                            {
                                if (version > 1)
                                    throw Exception(
                                        ErrorCodes::NOT_IMPLEMENTED,
                                        "Cannot carry manifest {} of manifest list {} over into a format-version {} manifest list: it has "
                                        "no '{}', and recomputing it from the manifest is not supported",
                                        old_manifest_path.value<std::string>(),
                                        resolved_manifest_list_path,
                                        version,
                                        field);
                                return;
                            }
                            const avro::GenericDatum & value = validate_field_type(source, type);
                            if (type == avro::AVRO_INT)
                                setVersionedField(new_entry, value.value<Int32>(), field);
                            else
                                setVersionedField(new_entry, value.value<Int64>(), field);
                        };
                        copy_count(Iceberg::f_added_files_count, Iceberg::f_added_data_files_count, avro::AVRO_INT);
                        copy_count(Iceberg::f_existing_files_count, Iceberg::f_existing_data_files_count, avro::AVRO_INT);
                        copy_count(Iceberg::f_deleted_files_count, Iceberg::f_deleted_data_files_count, avro::AVRO_INT);
                        copy_count(Iceberg::f_added_rows_count, nullptr, avro::AVRO_LONG);
                        copy_count(Iceberg::f_existing_rows_count, nullptr, avro::AVRO_LONG);
                        copy_count(Iceberg::f_deleted_rows_count, nullptr, avro::AVRO_LONG);
                        add_field_to_datum(Iceberg::f_partitions);
                        add_field_to_datum(Iceberg::f_key_metadata);
                        if (version > 1)
                        {
                            add_field_to_datum(Iceberg::f_content);
                            add_field_to_datum(Iceberg::f_sequence_number);
                            add_field_to_datum(Iceberg::f_min_sequence_number);
                        }
                        if (version > 2)
                        {
                            add_field_to_datum(Iceberg::f_manifest_first_row_id);

                            /// A data manifest without `first_row_id` (written before the upgrade to v3) gets one now.
                            const bool has_first_row_id = old_entry.hasField(Iceberg::f_manifest_first_row_id)
                                && old_entry.field(Iceberg::f_manifest_first_row_id).type() != avro::AVRO_NULL;
                            const bool is_data_manifest = !old_entry.hasField(Iceberg::f_content)
                                || validate_field_type(Iceberg::f_content, avro::AVRO_INT).value<Int32>()
                                    == static_cast<Int32>(Iceberg::ManifestFileContentType::DATA);
                            if (!has_first_row_id && is_data_manifest)
                            {
                                const Int64 added_rows = validate_field_type(Iceberg::f_added_rows_count, avro::AVRO_LONG).value<Int64>();
                                const Int64 existing_rows
                                    = validate_field_type(Iceberg::f_existing_rows_count, avro::AVRO_LONG).value<Int64>();
                                Int64 manifest_rows = 0;
                                if (added_rows < 0 || existing_rows < 0 || common::addOverflow(added_rows, existing_rows, manifest_rows))
                                    throw Exception(
                                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                                        "Manifest list {} entry has invalid row counts ({} added, {} existing), cannot assign row ids to it",
                                        resolved_manifest_list_path,
                                        added_rows,
                                        existing_rows);
                                setVersionedField(new_entry, reserve_row_ids(manifest_rows), Iceberg::f_manifest_first_row_id);
                            }
                        }
                        writer.write(new_datum);
                    });
                break;
            }
        }
    }

    for (size_t entry_idx = 0; entry_idx < manifest_entry_names.size(); ++entry_idx)
    {
        avro::GenericDatum entry_datum(schema.root());
        avro::GenericRecord & entry = entry_datum.value<avro::GenericRecord>();

        const Iceberg::FileContentType entry_content
            = per_entry_content_types.empty() ? content_type : per_entry_content_types[entry_idx];

        entry.field(Iceberg::f_manifest_path) = manifest_entry_names[entry_idx].serialize();
        entry.field(Iceberg::f_manifest_length) = manifest_entry_sizes[entry_idx];
        entry.field(Iceberg::f_partition_spec_id) = entry_partition_spec_ids.empty()
            ? metadata->getValue<Int64>(Iceberg::f_default_spec_id)
            : entry_partition_spec_ids[entry_idx];
        if (version > 1)
        {
            entry.field(Iceberg::f_content) = static_cast<Int32>(entry_content);
            /// For a manifest rewrite, sequence_number is the sequence number of the snapshot
            /// that first added the manifest (preserved for carried-forward manifests), and
            /// min_sequence_number is the per-manifest minimum of the preserved original
            /// sequence numbers.
            const Int64 new_sequence_number = new_snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
            entry.field(Iceberg::f_sequence_number) = manifest_rewrite
                ? entry_counts[entry_idx].added_sequence_number.value_or(new_sequence_number)
                : new_sequence_number;
            entry.field(Iceberg::f_min_sequence_number)
                = manifest_rewrite ? entry_counts[entry_idx].min_sequence_number : new_sequence_number;
        }

        /// For a manifest rewrite, preserve the id of the snapshot that first added the
        /// manifest: a carried-forward manifest must not claim it was added by a later snapshot.
        entry.field(Iceberg::f_added_snapshot_id) = manifest_rewrite && entry_counts[entry_idx].added_snapshot_id
            ? *entry_counts[entry_idx].added_snapshot_id
            : new_snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        auto summary = new_snapshot->getObject(Iceberg::f_summary);
        if (manifest_rewrite)
        {
            /// The counts must agree per entry with the manifest's entry statuses: a manifest
            /// whose entries are ADDED in this snapshot reports added_* counts, while a
            /// carried-forward manifest (or a metadata-only rewrite that preserves lineage,
            /// whose entries stay EXISTING) reports existing_* counts.
            const auto & counts = entry_counts[entry_idx];
            setVersionedField(entry, counts.counts_are_added ? counts.files_count : 0, Iceberg::f_added_files_count);
            setVersionedField(entry, counts.counts_are_added ? 0 : counts.files_count, Iceberg::f_existing_files_count);
            setVersionedField(entry, 0, Iceberg::f_deleted_files_count);
            setVersionedField(entry, counts.counts_are_added ? counts.rows_count : 0, Iceberg::f_added_rows_count);
            setVersionedField(entry, counts.counts_are_added ? 0 : counts.rows_count, Iceberg::f_existing_rows_count);
            setVersionedField(entry, 0, Iceberg::f_deleted_rows_count);

            write_partition_summary(entry, entry_idx);

            writer.write(entry_datum);
            continue;
        }

        const Int32 added_files_count = static_cast<Int32>(entry_file_counts[entry_idx]);

        if (version == 1)
        {
            setVersionedField(entry, added_files_count, Iceberg::f_added_files_count);
            setVersionedField(entry, 0, Iceberg::f_existing_files_count);
            setVersionedField(entry, 0, Iceberg::f_deleted_files_count);
            if (summary->has(Iceberg::f_added_position_deletes))
                setVersionedField(entry, summary->getValue<Int64>(Iceberg::f_added_position_deletes), Iceberg::f_deleted_rows_count);
            else
                setVersionedField(entry, 0, Iceberg::f_deleted_rows_count);
        }
        else
        {
            entry.field(Iceberg::f_added_files_count) = added_files_count;
            /// This manifest only contains newly added files; no pre-existing entries.
            entry.field(Iceberg::f_existing_files_count) = 0;
            entry.field(Iceberg::f_deleted_files_count) = 0;
            if (summary->has(Iceberg::f_added_position_deletes))
                entry.field(Iceberg::f_deleted_rows_count) = summary->getValue<Int64>(Iceberg::f_added_position_deletes);
            else
                entry.field(Iceberg::f_deleted_rows_count) = 0;
        }
        const Int64 added_rows_count = entry_row_counts[entry_idx];
        setVersionedField(entry, added_rows_count, Iceberg::f_added_rows_count);
        setVersionedField(
            entry,
            0,
            Iceberg::f_existing_rows_count);
        setVersionedField(entry, 0, Iceberg::f_deleted_rows_count);

        /// Only data files get row ids, so a delete manifest leaves the field null.
        if (version > 2 && entry_content == Iceberg::FileContentType::DATA)
            setVersionedField(entry, reserve_row_ids(added_rows_count), Iceberg::f_manifest_first_row_id);

        write_partition_summary(entry, entry_idx);

        writer.write(entry_datum);
    }

    if (!delete_manifest_entries.empty() && version < 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Delete manifests require Iceberg format-version 2 or later, got {}", version);

    for (const auto & delete_manifest : delete_manifest_entries)
    {
        avro::GenericDatum entry_datum(schema.root());
        avro::GenericRecord & entry = entry_datum.value<avro::GenericRecord>();

        const Int64 new_sequence_number = new_snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
        entry.field(Iceberg::f_manifest_path) = delete_manifest.path.serialize();
        entry.field(Iceberg::f_manifest_length) = delete_manifest.length;
        entry.field(Iceberg::f_partition_spec_id) = delete_manifest.partition_spec_id;
        entry.field(Iceberg::f_content) = static_cast<Int32>(Iceberg::ManifestFileContentType::DELETE);
        entry.field(Iceberg::f_sequence_number) = new_sequence_number;
        entry.field(Iceberg::f_min_sequence_number) = delete_manifest.min_sequence_number.value_or(new_sequence_number);
        entry.field(Iceberg::f_added_snapshot_id) = new_snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        entry.field(Iceberg::f_added_files_count) = delete_manifest.added_files_count;
        entry.field(Iceberg::f_existing_files_count) = delete_manifest.existing_files_count;
        entry.field(Iceberg::f_deleted_files_count) = delete_manifest.deleted_files_count;
        entry.field(Iceberg::f_added_rows_count) = delete_manifest.added_rows_count;
        entry.field(Iceberg::f_existing_rows_count) = delete_manifest.existing_rows_count;
        entry.field(Iceberg::f_deleted_rows_count) = delete_manifest.deleted_rows_count;

        if (delete_manifest.partition_summary)
        {
            write_partition_summary_fields(entry, delete_manifest.partition_summary->getFields());
        }
        else if (delete_manifest.serialized_partition_summary)
        {
            auto & partitions_field = entry.field(Iceberg::f_partitions);
            partitions_field.selectBranch(1);
            auto & summaries = partitions_field.value<avro::GenericArray>();
            auto summary_schema = summaries.schema()->leafAt(0);
            for (const auto & field_summary : *delete_manifest.serialized_partition_summary)
            {
                avro::GenericDatum summary_datum(summary_schema);
                auto & summary_record = summary_datum.value<avro::GenericRecord>();
                summary_record.field(Iceberg::f_contains_null) = avro::GenericDatum(field_summary.contains_null);
                if (field_summary.contains_nan)
                {
                    auto & contains_nan = summary_record.field(Iceberg::f_contains_nan);
                    contains_nan.selectBranch(1);
                    contains_nan.value<bool>() = true;
                }
                if (field_summary.lower_bound && field_summary.upper_bound)
                {
                    auto & lower = summary_record.field(Iceberg::f_lower_bound);
                    lower.selectBranch(1);
                    lower.value<std::vector<uint8_t>>().assign(field_summary.lower_bound->begin(), field_summary.lower_bound->end());
                    auto & upper = summary_record.field(Iceberg::f_upper_bound);
                    upper.selectBranch(1);
                    upper.value<std::vector<uint8_t>>().assign(field_summary.upper_bound->begin(), field_summary.upper_bound->end());
                }
                summaries.value().push_back(summary_datum);
            }
        }

        writer.write(entry_datum);
    }

    /// The snapshot and the table must cover every row id assigned in this manifest list.
    if (version > 2)
    {
        new_snapshot->set(Iceberg::f_added_rows, next_first_row_id - snapshot_first_row_id);
        metadata->set(Iceberg::f_next_row_id, next_first_row_id);
    }

    writer.close();
}

/// Drops the key columns `sortBlockByKeyDescription` appended after the first `num_columns`.
static Columns withoutSortColumns(Columns columns, size_t num_columns)
{
    columns.resize(num_columns);
    return columns;
}

/// ClickHouse orders floats and UUIDs differently from Iceberg, truncates `binary` by characters, not bytes, and
/// truncates `int` in 64 bits, where Iceberg wraps around in 32.
static bool isOrderedAsInIceberg(const String & transform, const String & type)
{
    if (transform == "icebergBucket" || transform == "icebergYear" || transform == "icebergMonth" || transform == "icebergDay"
        || transform == "icebergHour")
        return true;
    if (transform != "identity" && transform != "icebergTruncate")
        return false;
    if (type == Iceberg::f_binary || type == Iceberg::f_int)
        return transform == "identity";
    return type == Iceberg::f_boolean || type == Iceberg::f_long || type == Iceberg::f_bigint
        || type == Iceberg::f_date || type == Iceberg::f_time || type.starts_with("timestamp") || type == Iceberg::f_string
        || type.starts_with("decimal(") || type.starts_with("fixed[");
}

static bool canTagSortOrder(const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & schema)
{
    const auto types = IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(schema->getArray(Iceberg::f_fields));
    auto sort_fields = Iceberg::getDefaultSortOrderFields(metadata);
    for (UInt32 i = 0; i < sort_fields->size(); ++i)
    {
        auto field = sort_fields->getObject(i);
        auto transform = Iceberg::parseTransformAndArgument(field->getValue<String>(Iceberg::f_transform));
        auto type = types.find(field->getValue<Int64>(Iceberg::f_source_id));
        if (!transform || type == types.end() || !isOrderedAsInIceberg(transform->transform_name, type->second))
            return false;
    }
    return true;
}

IcebergWriteSession::IcebergWriteSession(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    const std::optional<FormatSettings> & format_settings_,
    SharedHeader sample_block_,
    ContextPtr context_,
    std::shared_ptr<DataLake::ICatalog> catalog_,
    const Iceberg::PersistentTableComponents & persistent_table_components_,
    const StorageID & table_id_,
    std::optional<Int32> planned_schema_id_)
    : sample_block(sample_block_)
    , object_storage(object_storage_)
    , format_settings(format_settings_)
    , planned_schema_id(planned_schema_id_)
    , context(context_)
    , catalog(catalog_)
    , table_id(table_id_)
    , persistent_table_components(persistent_table_components_)
    , path_resolver(std::make_shared<const Iceberg::IcebergPathResolver>(persistent_table_components_.path_resolver))
    , data_lake_settings(configuration_->getDataLakeSettings())
    , write_format(configuration_->format)
{
    /// Once per insert, whatever the number of its sinks is.
    readLatestMetadata();
}

void IcebergWriteSession::readLatestMetadata()
{
    /// The first read, when the session begins, sets up how the data files are written. A later one, after a commit lost
    /// to a concurrent commit, makes the newly committed metadata the base of the next attempt.
    const bool is_retry = !metadata.isNull();

    /// Resolve the latest version, not through the pointer: a pointer can name a version behind the newest committed
    /// one, and with no pointer a mixed-scheme listing must fail closed rather than let a commit build on a file the
    /// table never committed. The same holds for a table created with `iceberg_metadata_file_path` (e.g. for time-travel
    /// reads): a commit advances past the newest committed version, not past the specified one, otherwise the retries
    /// would keep regenerating the same target version and fail.
    auto [last_version, metadata_path, compression_method, catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        table_id.getTableName(),
        persistent_table_components.table_path,
        *data_lake_settings,
        persistent_table_components.metadata_cache,
        context,
        log.get(),
        persistent_table_components.table_uuid,
        persistent_table_components.metadata_compression_method,
        /* ignore_metadata_pointer_overrides */ true);
    base_catalog_metadata_location = std::move(catalog_metadata_location);

    if (is_retry)
        LOG_DEBUG(log, "Rereading metadata file {} with version {}", metadata_path, last_version);

    metadata = deepCopy(getMetadataJSONObject(
        metadata_path,
        object_storage,
        persistent_table_components.metadata_cache,
        context,
        log,
        compression_method,
        persistent_table_components.table_uuid));
    metadata_compression_method = compression_method;

    if (!is_retry)
        filename_generator = FileNamesGenerator(
            persistent_table_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr, metadata_compression_method, write_format);
    filename_generator.setBaseMetadataFile(last_version, metadata_path);

    /// A change of the schema between the attempts conflicts with this insert.
    const auto schema_id = metadata->getValue<Int64>(Iceberg::f_current_schema_id);
    if (is_retry)
    {
        if (schema_id != current_schema_id)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Metadata changed during write operation, try again");
        /// The schema, the partition spec and the sort order stay as on the first read. The data files and the manifests are already written with them.
        return;
    }
    current_schema_id = schema_id;
    current_schema = getCurrentSchema(metadata);

    /// The data files are written with the current schema, which the committed snapshot records: a reader takes
    /// the names of the columns in a file from the schema of its snapshot. The columns of the insert were matched
    /// by name in the schema it was planned with, so each name must still denote the same field. Otherwise the data
    /// of a column renamed while another one was added under its name would be written to the new field.
    if (planned_schema_id && *planned_schema_id != current_schema_id)
    {
        const auto planned_schema = getSchemaById(metadata, *planned_schema_id);
        if (!planned_schema)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Metadata changed during write operation, try again: the table metadata has no schema with id {} any more, "
                "which the insert was planned with",
                *planned_schema_id);

        const auto planned_mapper = Iceberg::createColumnMapperFromFields(planned_schema->getArray(Iceberg::f_fields));
        const auto current_mapper = Iceberg::createColumnMapperFromFields(current_schema->getArray(Iceberg::f_fields));
        for (const auto & column : *sample_block)
            checkFieldIdsKept(
                column.type, column.name, planned_mapper->getStorageColumnEncoding(), current_mapper->getStorageColumnEncoding());
    }

    if (metadata->has(Iceberg::f_properties))
    {
        auto properties = metadata->getObject(Iceberg::f_properties);
        if (properties && properties->has("write.data.path"))
            filename_generator.setDataLocation(properties->getValue<String>("write.data.path"));
    }

    partition_spec_id = metadata->getValue<Int64>(Iceberg::f_default_spec_id);
    auto partitions_specs = metadata->getArray(Iceberg::f_partition_specs);

    sort_description = Iceberg::getSortingKeyDescriptionFromMetadata(metadata, sample_block->getNamesAndTypesList(), context, &sort_order_description);
    /// Files sorted by a key ClickHouse orders differently from Iceberg are sorted but not tagged.
    if (!sort_description.column_names.empty() && canTagSortOrder(metadata, current_schema))
        data_file_sort_order_id = metadata->getValue<Int32>(Iceberg::f_default_sort_order_id);

    Block extended_block_for_sorting = *sample_block;
    if (!sort_description.column_names.empty())
        sortBlockByKeyDescription(extended_block_for_sorting, sort_description, sort_order_description, context);
    header_with_sort_columns = std::make_shared<const Block>(std::move(extended_block_for_sorting));

    for (size_t i = 0; i < partitions_specs->size(); ++i)
    {
        auto current_partition_spec = partitions_specs->getObject(static_cast<UInt32>(i));
        if (current_partition_spec->getValue<Int64>(Iceberg::f_spec_id) == partition_spec_id)
        {
            partititon_spec = current_partition_spec;
            if (current_partition_spec->getArray(Iceberg::f_fields)->size() > 0)
                partitioner = ChunkPartitioner(current_partition_spec->getArray(Iceberg::f_fields), current_schema->getArray(Iceberg::f_fields), context, header_with_sort_columns);
            break;
        }
    }

    write_column_sketches = shouldWriteIcebergTableStatisticsNdv(context, catalog);
}

IcebergWriteSession::~IcebergWriteSession()
{
    /// Covers every way an insert can stop without committing, including cancellation.
    /// Not if the snapshot which references the files may be published.
    if (!committed && !commit_outcome_unknown)
    {
        removeDataFilesAndManifests();
        return;
    }

    /// The files of the cancelled writers were not committed.
    for (auto & partition_writer : partition_writers)
    {
        if (partition_writer.writer.isCancelled())
            removeDataFiles(partition_writer);
    }
}

SinkToStoragePtr IcebergWriteSession::createSink()
{
    return std::make_shared<IcebergStorageSink>(
        shared_from_this(),
        sample_block,
        header_with_sort_columns,
        context,
        sort_description,
        sort_order_description,
        partitioner,
        object_storage->supportParallelWrite() ? context->getSettingsRef()[Setting::iceberg_insert_max_data_files_in_upload].value : 0);
}

std::unique_ptr<IcebergColumnSketches> IcebergWriteSession::createColumnSketches() const
{
    if (!write_column_sketches)
        return nullptr;
    return std::make_unique<IcebergColumnSketches>(*sample_block, current_schema->getArray(Iceberg::f_fields));
}

void IcebergWriteSession::addColumnSketches(IcebergColumnSketches & sketches)
{
    /// A failure must not fail the write, so it only stops the statistics from being written.
    IcebergColumnSketches::Finished finished;
    try
    {
        finished = sketches.finish();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot finish the column sketches, no statistics will be written");
    }

    std::lock_guard lock(column_sketches_mutex);
    column_sketches.push_back(std::move(finished));
}

MultipleFileWriter & IcebergWriteSession::addWriter(const ChunkPartitioner::PartitionKey & partition_key, DataFileUploads & data_file_uploads)
{
    MultipleFileWriter writer(
        context->getSettingsRef()[Setting::iceberg_insert_max_rows_in_data_file],
        context->getSettingsRef()[Setting::iceberg_insert_max_bytes_in_data_file],
        current_schema->getArray(Iceberg::f_fields),
        filename_generator,
        data_file_uploads,
        path_resolver,
        object_storage,
        context,
        format_settings,
        write_format,
        sample_block);

    std::lock_guard lock(writers_mutex);
    return partition_writers.emplace_back(partition_key, std::move(writer)).writer;
}

IcebergStorageSink::IcebergStorageSink(
    std::shared_ptr<IcebergWriteSession> session_,
    SharedHeader sample_block_,
    SharedHeader header_with_sort_columns_,
    ContextPtr context_,
    const KeyDescription & sort_description_,
    const SortDescription & sort_order_description_,
    std::optional<ChunkPartitioner> partitioner_,
    size_t max_data_files_in_upload)
    : SinkToStorage(sample_block_)
    , session(std::move(session_))
    , sample_block(sample_block_)
    , header_with_sort_columns(std::move(header_with_sort_columns_))
    , context(std::move(context_))
    , sort_description(sort_description_)
    , sort_order_description(sort_order_description_)
    , partitioner(std::move(partitioner_))
    , data_file_uploads(max_data_files_in_upload)
    , column_sketches(session->createColumnSketches())
{
}

IcebergStorageSink::~IcebergStorageSink()
{
    /// The session removes the data files of the cancelled writers.
    cancelBuffers();
}

void IcebergStorageSink::consume(Chunk & chunk)
{
    if (isCancelled() || !chunk.hasRows())
        return;

    if (column_sketches)
        column_sketches->update(chunk.getColumns());

    /// The partitions and the bounds must describe the stored values.
    if (Poco::toUpper(session->getWriteFormat()) == "ORC")
        ORC::replaceTimestampsStoredAsEpoch(chunk);

    size_t start_columns_size = chunk.getNumColumns();
    if (!sort_description.column_names.empty())
    {
        ColumnsWithTypeAndName columns;
        for (size_t i = 0; i < chunk.getNumColumns(); ++i)
        {
            columns.push_back(ColumnWithTypeAndName(chunk.getColumns()[i], sample_block->getDataTypes()[i], sample_block->getNames()[i]));
        }
        auto block = Block(columns);
        sortBlockByKeyDescription(block, sort_description, sort_order_description, context);

        auto new_chunk = Chunk(block.getColumns(), block.rows());
        new_chunk.setChunkInfos(chunk.getChunkInfos());
        chunk = std::move(new_chunk);
    }

    std::vector<std::pair<ChunkPartitioner::PartitionKey, Chunk>> partition_result;
    if (partitioner)
        partition_result = partitioner->partitionChunk(chunk);
    else
        partition_result.push_back({{}, chunk.clone()});

    const UInt64 max_rows_in_data_file = context->getSettingsRef()[Setting::iceberg_insert_max_rows_in_data_file];
    const UInt64 max_sort_buffer_bytes = context->getSettingsRef()[Setting::iceberg_insert_max_sort_buffer_bytes];
    for (auto & [partition_key, part_chunk] : partition_result)
    {
        if (!sort_order_description.empty())
        {
            if (!part_chunk.hasRows())
                continue;
            auto & pending_file = sorted_pending_file_per_partition_key[partition_key];
            /// Uncompressed, sort-key columns included: bounds memory only.
            const size_t chunk_bytes = part_chunk.bytes();
            if (pending_file.rows && pending_file.rows + part_chunk.getNumRows() > max_rows_in_data_file)
                writePendingFile(partition_key, pending_file);
            /// Over the cap: write the largest pending file of any partition, which frees the most memory per file.
            while (max_sort_buffer_bytes && pending_bytes && pending_bytes + chunk_bytes > max_sort_buffer_bytes)
            {
                auto largest = std::max_element(
                    sorted_pending_file_per_partition_key.begin(), sorted_pending_file_per_partition_key.end(),
                    [](const auto & lhs, const auto & rhs) { return lhs.second.bytes < rhs.second.bytes; });
                writePendingFile(largest->first, largest->second);
            }
            pending_file.rows += part_chunk.getNumRows();
            pending_file.bytes += chunk_bytes;
            pending_bytes += chunk_bytes;
            pending_file.sorted_chunks.push_back(std::move(part_chunk));
            continue;
        }

        getWriter(partition_key).consume(part_chunk);
    }

    auto new_chunk = Chunk(withoutSortColumns(chunk.getColumns(), start_columns_size), chunk.getNumRows());
    new_chunk.setChunkInfos(chunk.getChunkInfos());
    chunk = std::move(new_chunk);
}

MultipleFileWriter & IcebergStorageSink::getWriter(const ChunkPartitioner::PartitionKey & partition_key)
{
    auto it = writer_per_partition_key.find(partition_key);
    if (it == writer_per_partition_key.end())
        it = writer_per_partition_key.emplace(partition_key, &session->addWriter(partition_key, data_file_uploads)).first;
    return *it->second;
}

void IcebergStorageSink::writePendingFile(const ChunkPartitioner::PartitionKey & partition_key, SortedPendingFile & pending_file)
{
    /// A pending file becomes one data file; only the byte limit splits it, into sorted pieces.
    auto & writer = getWriter(partition_key);
    writer.startNewFile();
    auto write = [&](Chunk sorted)
    {
        const size_t num_rows = sorted.getNumRows();
        writer.consume(Chunk(withoutSortColumns(sorted.detachColumns(), sample_block->columns()), num_rows));
    };
    /// A single chunk is already sorted; merging would re-split it at `max_block_size` and the writer would cut the pieces at the row limit.
    if (pending_file.sorted_chunks.size() == 1)
        write(std::move(pending_file.sorted_chunks.front()));
    else
    {
        MergeSorter merger(
            header_with_sort_columns, std::move(pending_file.sorted_chunks), sort_order_description, context->getSettingsRef()[Setting::max_block_size], /*limit_=*/0);
        while (Chunk merged = merger.read())
            write(std::move(merged));
    }
    pending_bytes -= pending_file.bytes;
    pending_file = {};
}

void IcebergStorageSink::onFinish()
{
    if (isCancelled())
    {
        cancelBuffers();
        return;
    }

    for (auto & [partition_key, pending_file] : sorted_pending_file_per_partition_key)
        if (pending_file.rows)
            writePendingFile(partition_key, pending_file);
    finalizeBuffers();
}

void IcebergStorageSink::onException(std::exception_ptr /* exception */)
{
    cancelBuffers();
}

void IcebergStorageSink::finalizeBuffers()
{
    for (auto & [_, writer] : writer_per_partition_key)
        writer->finalize();
    /// The session commits only uploaded files.
    data_file_uploads.finalize();
    /// A sink which got an error does not get here: neither its files nor its sketches are committed.
    if (column_sketches)
        session->addColumnSketches(*column_sketches);
    releaseBuffers();
    /// The writers are finished, and stay in the session to be committed.
    writer_per_partition_key.clear();
}

void IcebergWriteSession::commit()
{
    /// A sink which got an error has cancelled its writers.
    for (const auto & partition_writer : partition_writers)
    {
        if (!partition_writer.writer.isCancelled())
            writers_to_commit.emplace_back(&partition_writer.partition_key, &partition_writer.writer);
    }

    if (writers_to_commit.empty())
        return;

    for (const auto & [_, writer] : writers_to_commit)
    {
        for (UInt64 rows : writer->getDataFileRowCounts())
            total_rows += static_cast<Int64>(rows);
        total_chunks_size += static_cast<Int64>(writer->getResultBytes());
    }

    snapshot_id = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateSnapshotId();

    const auto & settings = context->getSettingsRef();
    const UInt64 max_backoff_ms = settings[Setting::iceberg_insert_commit_retry_max_backoff_ms];
    UInt64 backoff_ms = std::min<UInt64>(settings[Setting::iceberg_insert_commit_retry_initial_backoff_ms], max_backoff_ms);

    for (size_t attempt = 0; attempt < MAX_TRANSACTION_RETRIES; ++attempt)
    {
        if (attempt > 0)
        {
            /// The writers that lost the same race would otherwise look up the new base and commit at the same moment
            /// again, and only one of them would win again. The delay is taken before the lookup, so that the base
            /// the next attempt commits on is as recent as possible.
            UInt64 delay_ms = 0;
            if (backoff_ms > 0)
            {
                delay_ms = std::uniform_int_distribution<UInt64>(0, backoff_ms)(thread_local_rng);
                backoff_ms = backoff_ms > max_backoff_ms / 2 ? max_backoff_ms : backoff_ms * 2;
            }
            waitBeforeCommitRetry(delay_ms);

            readLatestMetadata();
        }

        if (initializeMetadata())
        {
            return;
        }
    }

    /// The last conflict kept the files for a retry that will not happen.
    removeDataFilesAndManifests();
    throw Exception(ErrorCodes::DATALAKE_DATABASE_ERROR, "Write into iceberg was not successful");
}

void IcebergWriteSession::waitBeforeCommitRetry(UInt64 delay_ms)
{
    /// The delay is waited in slices, so that `KILL QUERY` and `max_execution_time` interrupt a long one.
    static constexpr UInt64 max_slice_ms = 100;
    auto process_list_element = context->getProcessListElement();
    while (true)
    {
        if (process_list_element)
            process_list_element->checkTimeLimit();

        if (delay_ms == 0)
            return;

        const UInt64 slice_ms = std::min(delay_ms, max_slice_ms);
        sleepForMilliseconds(slice_ms);
        delay_ms -= slice_ms;
    }
}

void IcebergStorageSink::releaseBuffers()
{
    for (auto & [_, writer] : writer_per_partition_key)
        writer->release();
}

void IcebergStorageSink::cancelBuffers()
{
    for (auto & [_, writer] : writer_per_partition_key)
        writer->cancel();
    data_file_uploads.cancel();
}

void IcebergWriteSession::removeDataFiles(PartitionWriter & partition_writer)
{
    if (std::exchange(partition_writer.data_files_removed, true))
        return;

    try
    {
        partition_writer.writer.clearAllDataFiles();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Best-effort cleanup of data files failed");
    }
}

void IcebergWriteSession::removeDataFilesAndManifests()
{
    for (auto & partition_writer : partition_writers)
        removeDataFiles(partition_writer);

    for (const auto & manifest_filename_in_storage : manifest_entries_in_storage)
    {
        try
        {
            object_storage->removeObjectIfExists(StoredObject(manifest_filename_in_storage));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", manifest_filename_in_storage));
        }
    }

    if (statistics_file_path)
    {
        try
        {
            object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", *statistics_file_path));
        }
    }
}

namespace
{

/// The default of the Iceberg table property `commit.manifest.target-size-bytes`.
constexpr UInt64 DEFAULT_MANIFEST_TARGET_SIZE_BYTES = 8 << 20;

/// Like the reference implementation's `MergeAppend`, an append merges the small data manifests of the parent snapshot
/// into fewer ones, so the number of manifests a query has to read at startup does not grow with the number of inserts.
/// The merged manifests list the same data files as EXISTING entries, so it is invisible to readers and needs no data reads.
///
/// The merge happens when the new manifest list would have more small data manifests than the table property
/// `commit.manifest.min-count-to-merge`, or the `iceberg_manifest_min_count_to_compact` setting when the property is not set.
/// A data manifest is small when it holds less than half of the entries that fit in `commit.manifest.target-size-bytes`.
/// Larger ones are carried forward as they are, so the output of earlier merges is rewritten again only until it grows
/// large, and the cost of a merge stays bounded. The table property `commit.manifest-merge.enabled` = `false` disables the merge.
///
/// Returns false if the manifests of the parent snapshot are to be carried forward as they are. Otherwise, the merged
/// manifests are written to `merged`, and `carried_forward_manifest_paths` holds the parent's manifests to keep.
/// The paths in `merged` are filled before the objects are created, so the caller can remove them after an exception.
bool mergeManifestsOnAppend(
    Poco::JSON::Object::Ptr metadata,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    SharedHeader sample_block,
    const String & write_format,
    FileNamesGenerator & filename_generator,
    Poco::JSON::Object::Ptr new_snapshot,
    Int64 parent_snapshot_id,
    size_t added_manifests_count,
    LoggerPtr log,
    DataManifestsRewriter::Result & merged,
    std::unordered_set<String> & carried_forward_manifest_paths)
{
    /// Format version 1 has no sequence numbers to preserve, and for format version 3 the row-lineage `first_row_id`
    /// of a rewritten manifest is not round-tripped yet.
    if (metadata->getValue<Int32>(Iceberg::f_format_version) != 2 || parent_snapshot_id < 0)
        return false;

    UInt64 min_count_to_merge = context->getSettingsRef()[Setting::iceberg_manifest_min_count_to_compact];
    UInt64 target_size_bytes = DEFAULT_MANIFEST_TARGET_SIZE_BYTES;
    if (metadata->has(Iceberg::f_properties))
    {
        auto properties = metadata->getObject(Iceberg::f_properties);
        if (properties && properties->has(Iceberg::f_manifest_merge_enabled)
            && !boost::iequals(properties->getValue<String>(Iceberg::f_manifest_merge_enabled), "true"))
            return false;
        if (properties && properties->has(Iceberg::f_manifest_min_count_to_merge))
            min_count_to_merge = parseFromString<UInt64>(properties->getValue<String>(Iceberg::f_manifest_min_count_to_merge));
        if (properties && properties->has(Iceberg::f_manifest_target_size_bytes))
            target_size_bytes = parseFromString<UInt64>(properties->getValue<String>(Iceberg::f_manifest_target_size_bytes));
    }

    String parent_manifest_list_path;
    auto snapshots = metadata->getArray(Iceberg::f_snapshots);
    for (UInt32 i = 0; i < snapshots->size(); ++i)
    {
        auto snapshot = snapshots->getObject(i);
        if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == parent_snapshot_id)
        {
            parent_manifest_list_path = snapshot->getValue<String>(Iceberg::f_manifest_list);
            break;
        }
    }
    if (parent_manifest_list_path.empty())
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg metadata does not contain the current snapshot {}", parent_snapshot_id);

    auto parent_manifests = getManifestList(
        object_storage, persistent_table_components, context, IcebergPathFromMetadata::deserialize(parent_manifest_list_path), log);

    /// The number of entries that fit in a manifest of the target size, estimated from the existing data manifests.
    UInt64 data_manifests_bytes = 0;
    UInt64 data_manifests_entries = 0;
    for (const auto & manifest : parent_manifests)
    {
        if (manifest.content_type == ManifestFileContentType::DATA && manifest.live_files_count > 0)
        {
            data_manifests_bytes += manifest.manifest_file_byte_size;
            data_manifests_entries += static_cast<UInt64>(manifest.live_files_count);
        }
    }
    const UInt64 bytes_per_entry = data_manifests_entries ? std::max<UInt64>(1, data_manifests_bytes / data_manifests_entries) : 1;
    const size_t max_entries_per_manifest = std::max<UInt64>(1, target_size_bytes / bytes_per_entry);

    ManifestFileCacheKeys small_data_manifests;
    for (const auto & manifest : parent_manifests)
    {
        /// Delete manifests are carried forward unchanged, so the deleted rows do not reappear.
        if (manifest.content_type == ManifestFileContentType::DATA
            && static_cast<UInt64>(std::max<Int64>(0, manifest.live_files_count)) * 2 < max_entries_per_manifest)
            small_data_manifests.push_back(manifest);
        else
            carried_forward_manifest_paths.insert(manifest.manifest_file_path.serialize());
    }

    if (small_data_manifests.size() + added_manifests_count <= min_count_to_merge || small_data_manifests.size() < 2)
        return false;

    DataManifestsRewriter rewriter(
        metadata,
        persistent_table_components,
        object_storage,
        context,
        sample_block,
        write_format,
        DataManifestsRewriter::Grouping::SpanPartitions);
    rewriter.collect(small_data_manifests);

    /// The merge is an optimization, so the append must not fail because of a manifest it cannot rewrite.
    if (rewriter.hasEncryptedDataFiles())
    {
        LOG_DEBUG(log, "Not merging the manifests: a rewrite cannot preserve the `key_metadata` of encrypted data files");
        return false;
    }
    if (rewriter.hasUnsupportedPartitionValues())
    {
        LOG_DEBUG(log, "Not merging the manifests: they have partition values of a type that cannot be written");
        return false;
    }

    const auto & kept_manifest_paths = rewriter.getKeptManifestPaths();
    const size_t output_manifests_count = rewriter.getOutputManifestsCount(max_entries_per_manifest);
    if (output_manifests_count >= small_data_manifests.size() - kept_manifest_paths.size())
        return false;
    carried_forward_manifest_paths.insert(kept_manifest_paths.begin(), kept_manifest_paths.end());

    rewriter.write(filename_generator, new_snapshot, max_entries_per_manifest, merged);

    LOG_DEBUG(
        log,
        "Merged {} data manifests with {} data files into {}, kept {} manifests",
        small_data_manifests.size(),
        rewriter.getDataFilesCount(),
        merged.paths.size(),
        carried_forward_manifest_paths.size());
    return true;
}

}

bool IcebergWriteSession::initializeMetadata()
{
    const auto & resolver = persistent_table_components.path_resolver;
    auto metadata_info = filename_generator.generateMetadataPathWithInfo();
    auto hint_path = filename_generator.generateVersionHint();

    Int64 parent_snapshot = -1;
    if (metadata->has(Iceberg::f_current_snapshot_id) && !metadata->isNull(Iceberg::f_current_snapshot_id))
        parent_snapshot = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);

    Int64 total_data_files = 0;
    std::unordered_set<ChunkPartitioner::PartitionKey, ChunkPartitioner::PartitionKeyHasher> partition_keys;
    for (const auto & [partition_key, writer] : writers_to_commit)
    {
        total_data_files += static_cast<Int64>(writer->getDataFiles().size());
        partition_keys.insert(*partition_key);
    }

    /// Incremental refreshable-MV write: the streaming source filled the cursor on the query context;
    /// embed it (as stored) so it commits atomically with these data files. Absent for plain inserts.
    std::optional<String> refresh_cursor;
    if (auto streaming_cursor = context->getStreamingCursor())
        refresh_cursor = refreshCursorToStorage(streaming_cursor->tree);

    auto [new_snapshot, manifest_list_path] = MetadataGenerator(metadata, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]).generateNextMetadata(
        filename_generator,
        metadata_info.path,
        parent_snapshot,
        total_data_files,
        total_rows,
        total_chunks_size,
        /* num_partitions */ static_cast<Int64>(partition_keys.size()),
        /* added_delete_files */ 0,
        /* num_deleted_rows */ 0,
        snapshot_id,
        /* user_defined_timestamp */ std::nullopt,
        MetadataGenerator::SnapshotOperation::Append,
        refresh_cursor);
    auto storage_manifest_list_name = resolver.resolve(manifest_list_path);

    /// The parent's data manifests merged by this attempt. They are built from the parent snapshot, so unlike the
    /// manifests of the new data files they are written anew on every attempt.
    DataManifestsRewriter::Result merged_manifests;

    auto prepareRetryAfterMetadataConflict = [&]
    {
        auto best_effort_remove = [&](const String & path)
        {
            try
            {
                object_storage->removeObjectIfExists(StoredObject(path));
                std::erase(manifest_entries_in_storage, path);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", path));
            }
        };

        /// A commit conflict keeps the data files and manifests for the next attempt, but removes its manifest list, statistics
        /// and the merged manifests of the parent.
        /// The caller reads the latest metadata with `readLatestMetadata` before the next attempt.
        best_effort_remove(storage_manifest_list_name);
        for (const auto & merged_manifest_path : merged_manifests.paths)
            best_effort_remove(resolver.resolve(merged_manifest_path));
        if (statistics_file_path)
            best_effort_remove(*statistics_file_path);
    };

    try
    {
        /// On a retry the manifests are reused and only the manifest list is written.
        if (manifest_entries.empty())
        {
            /// The manifest being collected; each entry carries its own partition tuple.
            std::vector<IcebergPathFromMetadata> data_file_names;
            std::vector<UInt64> data_file_row_counts;
            std::vector<UInt64> data_file_byte_counts;
            std::vector<Row> per_file_partition_values;
            /// Each manifest entry must describe only the data file it points at, so the writers' per-file statistics are
            /// passed instead of a partition-wide aggregate (which can report more nulls than the file has rows).
            std::vector<const DataFileStatistics *> per_file_fresh_statistics;
            std::vector<std::optional<Int32>> data_file_sort_order_ids;
            std::optional<ManifestPartitionSummary> partition_summary;

            auto add_partition = [&](const ChunkPartitioner::PartitionKey & partition_key, const MultipleFileWriter & writer)
            {
                const auto & files = writer.getDataFiles();
                const auto & row_counts = writer.getDataFileRowCounts();
                const auto & byte_counts = writer.getDataFileByteCounts();
                const auto & file_statistics = writer.getPerFileStatistics();
                if (row_counts.size() != files.size() || byte_counts.size() != files.size() || file_statistics.size() != files.size())
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Iceberg writer reports {} data files but {} row counts, {} byte counts and {} statistics",
                        files.size(),
                        row_counts.size(),
                        byte_counts.size(),
                        file_statistics.size());

                data_file_names.insert(data_file_names.end(), files.begin(), files.end());
                data_file_row_counts.insert(data_file_row_counts.end(), row_counts.begin(), row_counts.end());
                data_file_byte_counts.insert(data_file_byte_counts.end(), byte_counts.begin(), byte_counts.end());
                per_file_partition_values.insert(per_file_partition_values.end(), files.size(), partition_key);
                data_file_sort_order_ids.insert(data_file_sort_order_ids.end(), files.size(), data_file_sort_order_id);
                for (const auto & statistics : file_statistics)
                    per_file_fresh_statistics.push_back(statistics.get());
                if (partitioner)
                {
                    if (!partition_summary)
                        partition_summary.emplace(partitioner->getResultTypes());
                    partition_summary->add(partition_key);
                }
            };

            auto write_manifest = [&]()
            {
                auto manifest_entry_path = filename_generator.generateManifestEntryName();
                manifest_entries_in_storage.push_back(resolver.resolve(manifest_entry_path));
                manifest_entries.push_back(manifest_entry_path);
                Int64 manifest_row_count = 0;
                for (UInt64 data_file_row_count : data_file_row_counts)
                    manifest_row_count += static_cast<Int64>(data_file_row_count);
                manifest_entry_row_counts.push_back(manifest_row_count);
                manifest_entry_file_counts.push_back(static_cast<Int64>(data_file_names.size()));
                if (partition_summary)
                    entry_partition_summaries.push_back(std::move(*partition_summary));

                auto buffer_manifest_entry = object_storage->writeObject(
                    StoredObject(resolver.resolve(manifest_entry_path)), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, context->getWriteSettings());
                generateManifestFile(
                    metadata,
                    partitioner ? partitioner->getColumns() : std::vector<String>{},
                    per_file_partition_values,
                    partitioner ? partitioner->getResultTypes() : DataTypes{},
                    data_file_names,
                    data_file_row_counts,
                    data_file_byte_counts,
                    /*data_file_statistics=*/std::nullopt,
                    sample_block,
                    new_snapshot,
                    write_format,
                    partititon_spec,
                    partition_spec_id,
                    *buffer_manifest_entry,
                    Iceberg::FileContentType::DATA,
                    /*user_defined_sequence_number=*/std::nullopt,
                    /*user_defined_snapshot_id=*/std::nullopt,
                    /*data_file_formats=*/{},
                    /*per_file_statistics=*/{},
                    data_file_sort_order_ids,
                    /*per_file_entry_lineage=*/{},
                    /*schema_to_serialize=*/nullptr,
                    &per_file_fresh_statistics);
                buffer_manifest_entry->finalize();
                auto size = buffer_manifest_entry->count();
                if (size == 0)
                    size = object_storage->getObjectMetadata(resolver.resolve(manifest_entry_path), /*with_tags=*/false).size_bytes;
                manifest_entry_sizes.push_back(size);

                data_file_names.clear();
                data_file_row_counts.clear();
                data_file_byte_counts.clear();
                per_file_partition_values.clear();
                per_file_fresh_statistics.clear();
                data_file_sort_order_ids.clear();
                partition_summary.reset();
            };

            /// Several sinks may write the same partition: group their files, so the manifest of a partition holds all of them.
            std::unordered_map<ChunkPartitioner::PartitionKey, std::vector<const MultipleFileWriter *>, ChunkPartitioner::PartitionKeyHasher>
                writers_per_partition;
            for (const auto & [partition_key, writer] : writers_to_commit)
                writers_per_partition[*partition_key].push_back(writer);

            /// Either one manifest for every partition the insert touched, or one manifest per partition.
            const bool single_manifest = context->getSettingsRef()[Setting::iceberg_insert_single_manifest_for_all_partitions];
            for (const auto & [partition_key, writers] : writers_per_partition)
            {
                for (const auto * writer : writers)
                    add_partition(partition_key, *writer);
                if (!single_manifest)
                    write_manifest();
            }
            if (single_manifest)
                write_manifest();
        }
        {
            /// The merged manifests are removed with the other files of the insert if it fails, and before a retry.
            auto track_merged_manifests = [&]
            {
                for (const auto & merged_manifest_path : merged_manifests.paths)
                    manifest_entries_in_storage.push_back(resolver.resolve(merged_manifest_path));
            };
            std::unordered_set<String> carried_forward_manifest_paths;
            bool merge = false;
            try
            {
                merge = mergeManifestsOnAppend(
                    metadata,
                    persistent_table_components,
                    object_storage,
                    context,
                    sample_block,
                    write_format,
                    filename_generator,
                    new_snapshot,
                    parent_snapshot,
                    manifest_entries.size(),
                    log,
                    merged_manifests,
                    carried_forward_manifest_paths);
            }
            catch (...)
            {
                track_merged_manifests();
                throw;
            }
            track_merged_manifests();

            manifest_entries_in_storage.push_back(storage_manifest_list_name);
            auto buffer_manifest_list = object_storage->writeObject(
                StoredObject(storage_manifest_list_name), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, context->getWriteSettings());

            if (merge)
            {
                /// The manifest list consists of the kept manifests of the parent, the merged ones, which list
                /// existing files, and the manifests of the new data files, which list added files.
                auto entry_names = merged_manifests.paths;
                auto entry_sizes = merged_manifests.sizes;
                auto entry_counts = merged_manifests.counts;
                auto entry_spec_ids = merged_manifests.partition_spec_ids;
                auto entry_summaries = merged_manifests.partition_summaries;
                const Int64 sequence_number = new_snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number);
                for (size_t i = 0; i < manifest_entries.size(); ++i)
                {
                    entry_names.push_back(manifest_entries[i]);
                    entry_sizes.push_back(manifest_entry_sizes[i]);
                    ManifestListEntryCounts counts;
                    counts.files_count = manifest_entry_file_counts[i];
                    counts.rows_count = manifest_entry_row_counts[i];
                    counts.min_sequence_number = sequence_number;
                    counts.counts_are_added = true;
                    entry_counts.push_back(counts);
                    entry_spec_ids.push_back(partition_spec_id);
                    entry_summaries.push_back(entry_partition_summaries.empty() ? ManifestPartitionSummary(DataTypes{}) : entry_partition_summaries[i]);
                }
                /// Keep the `partitions` field null, as for any other manifest list of an unpartitioned table.
                if (std::ranges::all_of(entry_summaries, [](const auto & summary) { return summary.getFields().empty(); }))
                    entry_summaries.clear();

                generateManifestList(
                    persistent_table_components.path_resolver,
                    metadata, object_storage, context,
                    entry_names,
                    new_snapshot,
                    entry_sizes,
                    *buffer_manifest_list,
                    Iceberg::FileContentType::DATA,
                    /* use_previous_snapshots = */ false,
                    /* per_entry_content_types = */ {},
                    entry_counts,
                    carried_forward_manifest_paths,
                    entry_spec_ids,
                    entry_summaries);
            }
            else
            {
                generateManifestList(
                    persistent_table_components.path_resolver,
                    metadata, object_storage, context,
                    manifest_entries,
                    new_snapshot,
                    manifest_entry_sizes,
                    *buffer_manifest_list,
                    Iceberg::FileContentType::DATA,
                    /* use_previous_snapshots = */ true,
                    /* per_entry_content_types = */ {},
                    /* entry_counts = */ {},
                    /* carry_forward_manifest_paths = */ {},
                    /// Explicit, because after a conflict the default spec may differ from the one the manifests were written with.
                    std::vector<Int64>(manifest_entries.size(), partition_spec_id),
                    entry_partition_summaries,
                    manifest_entry_row_counts,
                    manifest_entry_file_counts);
            }
            buffer_manifest_list->finalize();
        }

        if (write_column_sketches)
            statistics_file_path = writeIcebergTableStatisticsNdv(
                column_sketches, /*union_with_parent=*/ true, metadata, new_snapshot, filename_generator, resolver, object_storage,
                context);

        {
            fiu_do_on(FailPoints::iceberg_writes_cleanup,
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failpoint for cleanup enabled");
            });
            FailPointInjection::pauseFailPoint(FailPoints::iceberg_writes_pause_before_commit);

            const auto read_latest_metadata = [&]
            {
                const auto latest = getLatestMetadataFileAndVersionWithCatalog(
                    object_storage,
                    catalog,
                    table_id.getTableName(),
                    persistent_table_components.table_path,
                    *data_lake_settings,
                    persistent_table_components.metadata_cache,
                    context,
                    log.get(),
                    persistent_table_components.table_uuid,
                    persistent_table_components.metadata_compression_method,
                    /* ignore_metadata_pointer_overrides */ true);
                return getMetadataJSONObject(latest.path, object_storage, nullptr, context, log, latest.compression_method, std::nullopt);
            };

            if (!commitMetadataFile(
                    resolver,
                    metadata_info,
                    hint_path,
                    metadata,
                    new_snapshot,
                    base_catalog_metadata_location,
                    catalog,
                    table_id,
                    /* create_version_hint */ (*data_lake_settings)[DataLakeStorageSetting::iceberg_use_version_hint],
                    read_latest_metadata,
                    {.lose_request = FailPoints::iceberg_writes_lose_metadata_commit_request,
                     .lose_response = FailPoints::iceberg_writes_lose_metadata_commit_response},
                    "insert",
                    commit_outcome_unknown,
                    object_storage,
                    context,
                    log))
            {
                prepareRetryAfterMetadataConflict();
                return false;
            }
            committed = true;
        }

        /// Invalidate the cache so the next reader gets the latest version, which a concurrent catalog update may have changed.
        persistent_table_components.invalidateMetadataCache();
    }
    catch (...)
    {
        /// The snapshot that references the files is published, or may be.
        if (!committed && !commit_outcome_unknown)
            removeDataFilesAndManifests();
        throw;
    }
    return true;
}

}

// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)
#endif
