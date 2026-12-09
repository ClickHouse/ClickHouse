#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroFileReader.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroFileWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Avro/AvroSchema.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFileIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Common/logger_useful.h>
#include <base/Decimal.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/isValidUTF8.h>

#include <cmath>

#include <Compiler.hh>
#include <DataFile.hh>
#include <Generic.hh>
#include <ValidSchema.hh>

#include <Poco/JSON/Array.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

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

namespace
{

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
        field->set(Iceberg::f_type, Iceberg::getAvroType(partition_types[i], field_id));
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

Iceberg::PartitionFieldSummaries ManifestPartitionSummary::serialize() const
{
    Iceberg::PartitionFieldSummaries result;
    result.reserve(fields.size());
    for (const auto & field : fields)
    {
        auto & summary = result.emplace_back();
        summary.contains_null = field.contains_null;
        summary.contains_nan = field.contains_nan;
        /// A type whose bounds we cannot serialize (e.g. `UUID`) leaves the bounds null, matching the data-file statistics path.
        if (!field.bounds_unavailable && field.lower_bound && field.upper_bound)
        {
            const auto lower = dumpFieldToBytes(*field.lower_bound, field.type);
            const auto upper = dumpFieldToBytes(*field.upper_bound, field.type);
            summary.lower_bound.emplace(lower.begin(), lower.end());
            summary.upper_bound.emplace(upper.begin(), upper.end());
        }
    }
    return result;
}

}

namespace DB::Iceberg
{

void ManifestEntry::serialize(avro::GenericRecord & record, const Manifest & manifest, Int32 version, Int64 snapshot_id) const
{
    const auto & partition_columns = manifest.getPartitioning().columns;
    const auto & partition_types = manifest.getPartitioning().types;
    const auto & sample_block = manifest.getSampleBlock();
    const auto & format = manifest.getFormat();
    const auto content_type = manifest.getContentType();
    const auto user_defined_sequence_number = manifest.getAddedEntriesSequenceNumber();

    /// A carried-over file stays EXISTING, keeping the snapshot-id and sequence number that originally added it rather than re-stamping it as ADDED.
    const DataFileEntryLineage * entry_lineage = existing_lineage ? &*existing_lineage : nullptr;

    const AvroRecord entry(record, manifest.getPath().serialize());
    entry.set(Iceberg::f_status, static_cast<Int32>(entry_lineage ? ManifestEntryStatus::EXISTING : ManifestEntryStatus::ADDED));
    Int64 entry_snapshot_id = (entry_lineage && entry_lineage->added_snapshot_id) ? *entry_lineage->added_snapshot_id : snapshot_id;

    entry.set(Iceberg::f_snapshot_id, entry_snapshot_id);

    if (version > 1)
    {
        /// An ADDED entry leaves the sequence numbers null and readers inherit them from the manifest list
        /// (https://iceberg.apache.org/spec/#sequence-number-inheritance), so the manifest does not depend on the
        /// committing snapshot. An EXISTING entry keeps the values of the snapshot that added the file.
        std::optional<Int64> sequence_number = (entry_lineage && entry_lineage->sequence_number)
            ? entry_lineage->sequence_number
            : (data_sequence_number ? data_sequence_number : user_defined_sequence_number);

        /// The file sequence number is always that of the committing snapshot, so a new file always inherits it.
        std::optional<Int64> file_sequence_number = (entry_lineage && entry_lineage->file_sequence_number)
            ? entry_lineage->file_sequence_number
            : (entry_lineage ? sequence_number : std::optional<Int64>{});

        entry.set(Iceberg::f_sequence_number, sequence_number);
        entry.set(Iceberg::f_file_sequence_number, file_sequence_number);
    }
    const auto data_file = entry.getRecord(Iceberg::f_data_file);
    if (version > 1)
        data_file.set(Iceberg::f_content, static_cast<Int32>(content_type));
    data_file.set(Iceberg::f_file_path, path.serialize());
    data_file.set(Iceberg::f_file_format, file_format.empty() ? format : file_format);

    const DataFileStatistics * const * new_file_statistics = std::get_if<const DataFileStatistics *>(&statistics);
    const DataFileStatistics * effective_statistics = new_file_statistics ? *new_file_statistics : nullptr;

    /// Writes (field-id, value) pairs into the union-typed `field_name` array of the data_file record.
    auto set_fields = [&]<typename K, typename T, typename U>(
                          const std::vector<std::pair<K, T>> & values, const std::string & field_name, U && dump_function)
    {
        auto & record_values = data_file.emplace<avro::GenericArray>(field_name);
        auto schema_element = record_values.schema()->leafAt(0);
        for (const auto & [field_id, value] : values)
        {
            avro::GenericDatum value_datum(schema_element);
            const AvroRecord value_record(value_datum.value<avro::GenericRecord>(), data_file.getFile());
            value_record.set(Iceberg::f_key, static_cast<Int32>(field_id));
            value_record.set(Iceberg::f_value, dump_function(field_id, value));
            record_values.value().push_back(value_datum);
        }
    };

    if (const auto * carried_over_statistics = std::get_if<DataFileColumnStatistics>(&statistics))
    {
        /// Manifest-only rewrite: carry over the source file's column stats verbatim.
        const auto & stats = *carried_over_statistics;
        /// Bounds are raw bytes; convert to std::vector<uint8_t> to produce an Avro `bytes` datum.
        auto to_bytes = [](Int32, const String & value)
        { return std::vector<uint8_t>(value.begin(), value.end()); };
        set_fields(stats.column_sizes, Iceberg::f_column_sizes, [](Int32, Int64 value) { return value; });
        set_fields(stats.value_counts, Iceberg::f_value_counts, [](Int32, Int64 value) { return value; });
        set_fields(stats.null_value_counts, Iceberg::f_null_value_counts, [](Int32, Int64 value) { return value; });
        set_fields(stats.nan_value_counts, Iceberg::f_nan_value_counts, [](Int32, Int64 value) { return value; });
        set_fields(stats.lower_bounds, Iceberg::f_lower_bounds, to_bytes);
        set_fields(stats.upper_bounds, Iceberg::f_upper_bounds, to_bytes);
        if (stats.split_offsets && data_file.hasField(Iceberg::f_split_offsets))
        {
            auto & split_offsets_array = data_file.emplace<avro::GenericArray>(Iceberg::f_split_offsets).value();
            for (Int64 offset : *stats.split_offsets)
                split_offsets_array.push_back(avro::GenericDatum(offset));
        }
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
    data_file.set(Iceberg::f_record_count, static_cast<Int64>(record_count));
    data_file.set(Iceberg::f_file_size_in_bytes, static_cast<Int64>(file_size_in_bytes));

    if (effective_statistics && !effective_statistics->getSplitOffsets().empty() && data_file.hasField(Iceberg::f_split_offsets))
    {
        auto & split_offsets_array = data_file.emplace<avro::GenericArray>(Iceberg::f_split_offsets).value();
        for (UInt64 offset : effective_statistics->getSplitOffsets())
            split_offsets_array.push_back(avro::GenericDatum(static_cast<Int64>(offset)));
    }

    if (deletion_vector)
    {
        if (version < 3)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Deletion vectors require Iceberg format-version 3, got {}", version);
        data_file.set(Iceberg::f_referenced_data_file, deletion_vector->referenced_data_file.serialize());
        data_file.set(Iceberg::f_content_offset, deletion_vector->content_offset);
        data_file.set(Iceberg::f_content_size_in_bytes, deletion_vector->content_size_in_bytes);
    }

    /// Preserve the source file's sort_order_id.
    if (sort_order_id)
        data_file.set(Iceberg::f_sort_order_id, *sort_order_id);

    const Row & partition_values = partition_value;
    avro::GenericRecord & partition_record = data_file.get<avro::GenericRecord>("partition");
    if (partition_record.fieldCount() != partition_columns.size())
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Manifest {} has {} partition fields, but its data file {} has {} partition values",
            manifest.getPath().serialize(),
            partition_record.fieldCount(),
            path.serialize(),
            partition_columns.size());
    for (size_t i = 0; i < partition_columns.size(); ++i)
    {
        const avro::NodePtr & field_schema = partition_record.schema()->leafAt(static_cast<UInt32>(i));

        /// Build the Avro datum holding the partition value; throws on an unsupported type.
        auto make_value_datum = [&](const avro::NodePtr & value_schema) -> avro::GenericDatum
        {
            /// Decimals are dispatched on the column type rather than on the `Field` type, because
            /// `DateTime64` also lives in a `DecimalField` while Iceberg writes it as a plain `long`.
            switch (removeNullable(partition_types[i])->getTypeId())
            {
                case TypeIndex::Decimal32:
                    return makeDecimalFixedDatum<Decimal32>(partition_values[i], value_schema);
                case TypeIndex::Decimal64:
                    return makeDecimalFixedDatum<Decimal64>(partition_values[i], value_schema);
                case TypeIndex::Decimal128:
                    return makeDecimalFixedDatum<Decimal128>(partition_values[i], value_schema);
                case TypeIndex::Decimal256:
                    return makeDecimalFixedDatum<Decimal256>(partition_values[i], value_schema);
                default:
                    break;
            }

            if (isBool(removeNullable(partition_types[i])))
                return avro::GenericDatum(applyVisitor(FieldVisitorConvertToNumber<UInt64>(), partition_values[i]) != 0);

            switch (partition_values[i].getType())
            {
                case Field::Types::Int64:
                case Field::Types::UInt64:
                {
                    const Int64 value = partition_values[i].safeGet<Int64>();
                    if (value_schema->type() != avro::AVRO_INT)
                        return avro::GenericDatum(value);
                    /// A value recorded by an older writer under a `long` field cannot be rewritten into an `int` one.
                    if (value < std::numeric_limits<Int32>::min() || value > std::numeric_limits<Int32>::max())
                        throw Exception(
                            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                            "Partition value {} of partition field {} does not fit the Iceberg `int` type",
                            value,
                            partition_columns[i]);
                    return avro::GenericDatum(static_cast<Int32>(value));
                }
                case Field::Types::String:
                {
                    const auto & value = partition_values[i].safeGet<String>();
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
                    if (value_schema->type() == avro::AVRO_FLOAT)
                        return avro::GenericDatum(static_cast<Float32>(partition_values[i].safeGet<Float64>()));
                    return avro::GenericDatum(partition_values[i].safeGet<Float64>());
                case Field::Types::Decimal32:
                    return avro::GenericDatum(partition_values[i].safeGet<Decimal32>().getValue());
                case Field::Types::Decimal64:
                    return avro::GenericDatum(partition_values[i].safeGet<Decimal64>().getValue());
                default:
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Unsupported type to write into avro file {}",
                        partition_values[i].getType());
            }
        };

        const bool is_nullable_partition = field_schema->type() == avro::AVRO_UNION;
        const bool is_null_value = partition_values[i].getType() == Field::Types::Null;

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
            partition_record.fieldAt(i) = avro::GenericDatum(union_schema, union_field);
        }
        else
        {
            if (is_null_value)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Got NULL partition value for non-nullable partition column {}",
                    partition_columns[i]);
            partition_record.fieldAt(i) = make_value_datum(field_schema);
        }
    }
}

Manifest::Manifest(
    IcebergPathFromMetadata path_,
    FileContentType content_type_,
    ManifestPartitioning partitioning_,
    String format_,
    SharedHeader sample_block_,
    bool with_partition_summary)
    : path(std::move(path_))
    , content_type(content_type_)
    , partitioning(std::move(partitioning_))
    , format(std::move(format_))
    , sample_block(std::move(sample_block_))
{
    if (with_partition_summary)
        partition_summary.emplace(partitioning.types);
}

void Manifest::addEntry(ManifestEntry entry)
{
    if (partition_summary)
        partition_summary->add(entry.partition_value);
    const auto rows = static_cast<Int64>(entry.record_count);
    if (entry.existing_lineage)
    {
        existing_files_count += 1;
        existing_rows_count += rows;
        updateMinSequenceNumber(entry.existing_lineage->sequence_number.value_or(0));
    }
    else
    {
        added_files_count += 1;
        added_rows_count += rows;
        if (entry.data_sequence_number)
            updateMinSequenceNumber(*entry.data_sequence_number);
    }
    entries.push_back(std::move(entry));
}

void Manifest::updateMinSequenceNumber(Int64 sequence_number)
{
    min_sequence_number = std::min(min_sequence_number.value_or(sequence_number), sequence_number);
}

void Manifest::setAddedEntriesSnapshotId(Int64 snapshot_id)
{
    added_entries_snapshot_id = snapshot_id;
}

SourceManifest::SourceManifest(
    const ManifestFileCacheKey & manifest,
    const ObjectStoragePtr & object_storage,
    const IcebergPathResolver & path_resolver,
    const ContextPtr & context)
    : path(manifest.manifest_file_path)
    , partition_summaries(manifest.partition_summaries)
{
    const String source_path = path.serialize();
    AvroFileReader reader(path_resolver.resolve(path), object_storage, context);
    avro_schema = reader.getSchema();
    header = reader.getHeader();
    avro_schema_with_field_ids = reader.getHeaderValue(Iceberg::f_avro_schema);

    while (reader.next())
    {
        const AvroRecord record(reader.getRecord().getRaw(), source_path);
        if (static_cast<ManifestEntryStatus>(record.get<Int32>(Iceberg::f_status)) == ManifestEntryStatus::DELETED)
            continue;

        const auto data_file = record.getRecord(Iceberg::f_data_file);
        Entry entry;
        entry.file_path = data_file.get<String>(Iceberg::f_file_path);
        entry.record_count = data_file.get<Int64>(Iceberg::f_record_count);

        if (!record.getOptional<Int64>(Iceberg::f_snapshot_id))
            record.set(Iceberg::f_snapshot_id, manifest.added_snapshot_id);
        if (record.hasField(Iceberg::f_sequence_number))
        {
            entry.sequence_number = record.getOptional<Int64>(Iceberg::f_sequence_number).value_or(manifest.added_sequence_number);
            record.set(Iceberg::f_sequence_number, *entry.sequence_number);
            if (record.hasField(Iceberg::f_file_sequence_number) && !record.getOptional<Int64>(Iceberg::f_file_sequence_number))
                record.set(Iceberg::f_file_sequence_number, manifest.added_sequence_number);
        }

        entry.datum = reader.getDatum();
        entries.push_back(std::move(entry));
    }
}

ConstAvroRecord SourceManifest::getDataFile(const Entry & entry) const
{
    return ConstAvroRecord(entry.datum.value<avro::GenericRecord>(), path.serialize()).getRecord(Iceberg::f_data_file);
}

void Manifest::setRewriteSource(std::shared_ptr<const SourceManifest> source)
{
    rewrite_source = std::move(source);
}

avro::GenericRecord & Manifest::addSourceRecord(const SourceManifest::Entry & entry, ManifestEntryStatus status)
{
    if (!rewrite_source)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest {} keeps an entry of a source manifest, but rewrites none", path.serialize());
    auto & record = source_records.emplace_back(entry.datum).value<avro::GenericRecord>();
    AvroRecord(record, rewrite_source->getPath().serialize()).set(Iceberg::f_status, static_cast<Int32>(status));
    return record;
}

void Manifest::addExistingEntry(const SourceManifest::Entry & entry, bool count_as_added)
{
    addSourceRecord(entry, ManifestEntryStatus::EXISTING);
    if (count_as_added)
    {
        ++added_files_count;
        added_rows_count += entry.record_count;
    }
    else
    {
        ++existing_files_count;
        existing_rows_count += entry.record_count;
    }
    if (entry.sequence_number)
        updateMinSequenceNumber(*entry.sequence_number);
}

void Manifest::addDeletedEntry(const SourceManifest::Entry & entry, Int64 deleting_snapshot_id)
{
    AvroRecord(addSourceRecord(entry, ManifestEntryStatus::DELETED), rewrite_source->getPath().serialize())
        .set(Iceberg::f_snapshot_id, deleting_snapshot_id);
    ++deleted_files_count;
    deleted_rows_count += entry.record_count;
}

std::optional<PartitionFieldSummaries> Manifest::getSourcePartitionSummary() const
{
    if (!rewrite_source || !entries.empty() || rewrite_source->getPartitionSummaries().empty())
        return std::nullopt;
    return rewrite_source->getPartitionSummaries();
}

Int64 Manifest::getAddedEntriesSnapshotId(const Poco::JSON::Object::Ptr & snapshot) const
{
    if (added_entries_snapshot_id)
        return *added_entries_snapshot_id;
    if (!snapshot)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest {} is written without a snapshot", path.serialize());
    return snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
}

Poco::JSON::Object::Ptr getPartitionSpecById(const Poco::JSON::Object::Ptr & metadata, Int64 spec_id)
{
    if (const auto specs = metadata->getArray(Iceberg::f_partition_specs))
        for (UInt32 i = 0; i < specs->size(); ++i)
            if (const auto spec = specs->getObject(i); spec && spec->getValue<Int64>(Iceberg::f_spec_id) == spec_id)
                return spec;
    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg table metadata has no partition spec {}", spec_id);
}

void Manifest::setAddedEntriesLineage(Int64 snapshot_id, Int64 sequence_number)
{
    added_entries_snapshot_id = snapshot_id;
    added_entries_sequence_number = sequence_number;
}

void Manifest::setSchema(const Poco::JSON::Object::Ptr & schema_)
{
    schema = schema_;
}

void Manifest::write(WriteBuffer & buf, const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & snapshot) const
{
    const auto & partition_columns = partitioning.columns;
    const auto & partition_types = partitioning.types;
    if (partition_types.size() != partition_columns.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg manifest partition arity mismatch: {} partition columns but {} types",
            partition_columns.size(),
            partition_types.size());

    for (const auto & file_entry : entries)
        if (file_entry.partition_value.size() != partition_columns.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Iceberg manifest partition arity mismatch: {} partition columns but {} values",
                partition_columns.size(),
                file_entry.partition_value.size());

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

    extendSchemaForPartitions(schema_representation, partition_columns, partition_types, partitioning.spec->getArray(Iceberg::f_fields));
    Poco::JSON::Object::Ptr schema_object_to_write = schema ? schema : getCurrentSchema(metadata);
    std::string json_representation = stringifyJSON(schema_object_to_write, 4);

    AvroFileWriter writer(buf, schema_representation);
    writer.setHeader(Iceberg::f_schema, json_representation);
    writer.setHeader(Iceberg::f_schema_id, std::to_string(schema_object_to_write->getValue<Int32>(Iceberg::f_schema_id)));
    writer.setHeader(Iceberg::f_format_version, std::to_string(version));

    writer.setHeader(Iceberg::f_partition_spec, stringifyJSON(partitioning.spec->getArray(Iceberg::f_fields)));
    writer.setHeader(Iceberg::f_manifest_partition_spec_id, std::to_string(partitioning.spec_id));
    if (version >= 2)
        writer.setHeader(Iceberg::f_content, content_type == Iceberg::FileContentType::DATA ? "data" : "deletes");
    const Int64 snapshot_id = getAddedEntriesSnapshotId(snapshot);
    for (const auto & entry : entries)
    {
        auto manifest_datum = writer.makeDatum();
        entry.serialize(manifest_datum.value<avro::GenericRecord>(), *this, version, snapshot_id);
        writer.write(manifest_datum);
    }
    writer.close();
}

void Manifest::writeToObjectStorage(
    const ObjectStoragePtr & object_storage,
    const IcebergPathResolver & path_resolver,
    const Poco::JSON::Object::Ptr & metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    const WriteSettings & write_settings)
{
    const auto storage_path = path_resolver.resolve(path);
    auto buffer = object_storage->writeObject(StoredObject(storage_path), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    if (rewrite_source)
        writeRewrite(*buffer, metadata, snapshot);
    else
        write(*buffer, metadata, snapshot);
    buffer->finalize();
    size = buffer->count();
    /// Some storages, e.g. Azure, do not count the bytes in the write buffer.
    if (size == 0)
        size = object_storage->getObjectMetadata(storage_path, /*with_tags=*/false).size_bytes;
}


void Manifest::writeRewrite(WriteBuffer & buf, const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & snapshot) const
{
    const auto & source = *rewrite_source;
    const String source_path = source.getPath().serialize();
    const auto & avro_schema_with_field_ids = source.getAvroSchemaWithFieldIds();

    /// The partition record of the source may be in another order than the partition spec.
    auto spec_fields = partitioning.spec->getArray(Iceberg::f_fields);
    std::vector<size_t> partition_value_positions;
    if (avro_schema_with_field_ids)
    {
        size_t record_fields_count = 0;
        const auto positions = getPartitionValuePositions(
            avro_schema_with_field_ids, spec_fields, source.getPath(), static_cast<Int32>(partitioning.spec_id), record_fields_count);
        if (!positions.empty())
        {
            if (positions.size() != record_fields_count || std::ranges::any_of(positions, [](const auto & position) { return !position; }))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Manifest {} has {} partition fields, but the partition spec {} has {}",
                    source_path,
                    record_fields_count,
                    partitioning.spec_id,
                    positions.size());
            for (const auto & position : positions)
                partition_value_positions.push_back(*position);
        }
    }

    Manifest manifest_in_record_order(path, content_type, partitioning, format, sample_block, /* with_partition_summary */ false);
    manifest_in_record_order.added_entries_sequence_number = added_entries_sequence_number;
    manifest_in_record_order.entries = entries;
    if (!partition_value_positions.empty())
    {
        std::vector<Poco::Dynamic::Var> fields_in_record_order(partition_value_positions.size());
        for (size_t i = 0; i < partition_value_positions.size(); ++i)
            fields_in_record_order[partition_value_positions[i]] = spec_fields->get(static_cast<UInt32>(i));
        spec_fields = new Poco::JSON::Array();
        for (const auto & field : fields_in_record_order)
            spec_fields->add(field);

        auto reorder = [&](auto & values)
        {
            if (values.empty())
                return;
            if (values.size() != partition_value_positions.size())
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Manifest {} has {} partition fields, but a file added to it has {} partition values",
                    source_path,
                    partition_value_positions.size(),
                    values.size());
            auto reordered = values;
            for (size_t i = 0; i < values.size(); ++i)
                reordered[partition_value_positions[i]] = std::move(values[i]);
            values = std::move(reordered);
        };
        reorder(manifest_in_record_order.partitioning.columns);
        reorder(manifest_in_record_order.partitioning.types);
        for (auto & entry : manifest_in_record_order.entries)
            reorder(entry.partition_value);
    }

    const Int32 version = metadata->getValue<Int32>(Iceberg::f_format_version);
    AvroFileWriter writer(buf, source.getAvroSchema(), avro_schema_with_field_ids);
    for (const auto & [key, value] : source.getHeader())
        if (!key.starts_with("avro."))
            writer.setHeader(key, String(value.begin(), value.end()));
    if (schema)
    {
        writer.setHeader(Iceberg::f_schema, stringifyJSON(schema, 4));
        writer.setHeader(Iceberg::f_schema_id, std::to_string(schema->getValue<Int32>(Iceberg::f_schema_id)));
    }
    writer.setHeader(Iceberg::f_partition_spec, stringifyJSON(spec_fields));
    writer.setHeader(Iceberg::f_manifest_partition_spec_id, std::to_string(partitioning.spec_id));
    writer.setHeader(Iceberg::f_format_version, std::to_string(version));
    if (version >= 2)
        writer.setHeader(Iceberg::f_content, content_type == Iceberg::FileContentType::DATA ? "data" : "deletes");

    for (const auto & record : source_records)
        writer.write(record);

    const Int64 snapshot_id = getAddedEntriesSnapshotId(snapshot);
    for (const auto & entry : manifest_in_record_order.entries)
    {
        auto added_datum = writer.makeDatum();
        entry.serialize(added_datum.value<avro::GenericRecord>(), manifest_in_record_order, version, snapshot_id);
        writer.write(added_datum);
    }
    writer.close();
}

}

// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)

#endif
