#include <Storages/ObjectStorage/DataLakes/Iceberg/DataManifestsRewriter.h>

#if USE_AVRO

#include <Core/Block.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ChunkPartitioner.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorDump.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <limits>

#include <Poco/String.h>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
extern const int LOGICAL_ERROR;
}

namespace DB::Iceberg
{

namespace
{

/// The Avro primitive type of the manifest `partition` field of a partition field with transform `transform` of a source
/// column of the Iceberg type `source_type`, as the Iceberg spec requires it. Empty when unknown.
String getRequiredAvroPartitionType(const String & transform_name, const String & source_type)
{
    String transform = Poco::toLower(transform_name);
    String result_type = source_type;
    if (transform.starts_with("bucket") || transform == "year" || transform == "month" || transform == "day" || transform == "hour")
        result_type = "int";
    else if (transform != "identity" && !transform.starts_with("truncate") && transform != "void")
        return {};

    if (result_type == "boolean")
        return "boolean";
    if (result_type == "int" || result_type == "date")
        return "int";
    if (result_type == "long" || result_type == "time" || result_type == "timestamp" || result_type == "timestamptz"
        || result_type == "timestamp_ns" || result_type == "timestamptz_ns")
        return "long";
    if (result_type == "float")
        return "float";
    if (result_type == "double")
        return "double";
    if (result_type == "string")
        return "string";
    if (result_type == "binary")
        return "bytes";
    if (result_type == "uuid" || result_type.starts_with("fixed") || result_type.starts_with("decimal"))
        return "fixed";
    return {};
}

/// Whether the SQL function that implements the partition transform `transform_name` accepts a source column of the
/// Iceberg type `source_type`. Reading a manifest instantiates the transform functions of its partition spec, so a
/// spec they reject, e.g. `hour` of a `date` or `truncate[W]` of a `float`, must be detected without reading the
/// manifest.
bool canInstantiatePartitionTransform(const String & transform_name, const String & source_type)
{
    String transform = Poco::toLower(transform_name);
    if (transform == "identity" || transform == "void" || transform.starts_with("bucket"))
        return true;
    if (transform == "year" || transform == "month" || transform == "day")
        return source_type == "date" || source_type.starts_with("timestamp");
    if (transform == "hour")
        return source_type.starts_with("timestamp");
    if (transform.starts_with("truncate"))
        return source_type == "int" || source_type == "long" || source_type == "string" || source_type == "binary"
            || source_type.starts_with("decimal(");
    return false;
}

/// The precision and scale of the Iceberg type `decimal(P, S)`, if `source_type` is a valid one.
std::optional<std::pair<UInt32, UInt32>> tryParseIcebergDecimal(const String & source_type)
{
    static constexpr std::string_view decimal_prefix = "decimal(";
    if (!source_type.starts_with(decimal_prefix) || !source_type.ends_with(')'))
        return {};

    ReadBufferFromString buf(std::string_view(source_type).substr(decimal_prefix.size(), source_type.size() - decimal_prefix.size() - 1));
    UInt32 precision = 0;
    UInt32 scale = 0;
    skipWhitespaceIfAny(buf);
    if (!tryReadIntText(precision, buf))
        return {};
    skipWhitespaceIfAny(buf);
    if (!checkChar(',', buf))
        return {};
    skipWhitespaceIfAny(buf);
    if (!tryReadIntText(scale, buf))
        return {};
    skipWhitespaceIfAny(buf);
    if (!buf.eof() || precision == 0 || precision > DataTypeDecimal<Decimal256>::maxPrecision() || scale > precision)
        return {};
    return std::make_pair(precision, scale);
}

/// The Avro primitive type `getAvroType` declares for `type`.
String getDeclaredAvroPartitionType(const DataTypePtr & type)
{
    auto avro_type = getAvroType(removeNullable(type), /* field_id */ 0);
    if (avro_type.type() == typeid(Poco::JSON::Object::Ptr))
        return avro_type.extract<Poco::JSON::Object::Ptr>()->getValue<String>("type");
    return avro_type.convert<String>();
}

/// The type to write the values of a partition field with, derived from the type `partitioner_type` its transform
/// returns, such that `getAvroType` declares the Avro type the Iceberg spec requires and the manifest-list partition
/// summary encodes its bounds the same way. Null when there is no such type.
DataTypePtr getManifestPartitionType(const DataTypePtr & partitioner_type, const String & transform, const String & source_type)
{
    String required = getRequiredAvroPartitionType(transform, source_type);
    if (required.empty() || !canGetAvroType(partitioner_type))
        return nullptr;

    /// The Avro `fixed` of a decimal takes its width from the precision, and the transform functions do not keep it:
    /// `icebergTruncate` of a `decimal(5, 2)` returns `Decimal(9, 2)`, the widest precision of the same carrier. The
    /// partition type of `identity` and `truncate` is the source type, so write the values with exactly its precision
    /// and scale, which `getAvroType` then declares as the Iceberg spec requires. This is only about a transform whose
    /// result is the decimal itself: `bucket` of a decimal returns an `int`, which takes the integer path below.
    if (auto precision_and_scale = required == "fixed" ? tryParseIcebergDecimal(source_type) : std::nullopt)
    {
        auto nested = removeNullable(partitioner_type);
        if (!isDecimal(nested) || getDecimalScale(*nested) != precision_and_scale->second)
            return nullptr;
        DataTypePtr result = createDecimal<DataTypeDecimal>(precision_and_scale->first, precision_and_scale->second);
        /// The values are written by the carrier of the type, so it must stay the one the transform returns.
        if (result->getTypeId() != nested->getTypeId())
            return nullptr;
        return partitioner_type->isNullable() ? makeNullable(result) : result;
    }

    String declared = getDeclaredAvroPartitionType(partitioner_type);
    if (declared == required)
        return partitioner_type;

    /// Integer partition values are written as Avro `int` or `long`, which share their encoding, but the bounds of the
    /// partition summary take their width from the type: write them as the integer type of the Iceberg partition type.
    auto nested = removeNullable(partitioner_type);
    if (!isInteger(nested) || isBool(nested) || (required != "int" && required != "long"))
        return nullptr;
    DataTypePtr result;
    if (required == "int")
        result = std::make_shared<DataTypeInt32>();
    else
        result = std::make_shared<DataTypeInt64>();
    return partitioner_type->isNullable() ? makeNullable(result) : result;
}

/// The unscaled value of a decimal partition value: of a decimal `Field`, or of the big-endian two's-complement bytes of
/// an Avro `fixed` that was left as it was read.
std::optional<Int256> tryGetDecimalUnscaledValue(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::Decimal32:
            return Int256(value.safeGet<DecimalField<Decimal32>>().getValue().value);
        case Field::Types::Decimal64:
            return Int256(value.safeGet<DecimalField<Decimal64>>().getValue().value);
        case Field::Types::Decimal128:
            return Int256(value.safeGet<DecimalField<Decimal128>>().getValue().value);
        case Field::Types::Decimal256:
            return value.safeGet<DecimalField<Decimal256>>().getValue().value;
        case Field::Types::String:
        {
            const auto & bytes = value.safeGet<String>();
            if (bytes.empty() || bytes.size() > sizeof(Int256))
                return {};
            Int256 result = (static_cast<UInt8>(bytes[0]) & 0x80) ? Int256(-1) : Int256(0);
            for (char byte : bytes)
                result = result * 256 + Int256(static_cast<UInt8>(byte));
            return result;
        }
        default:
            return {};
    }
}

/// Whether the partition value `value` can be encoded as the partition type `type` that `getManifestPartitionType`
/// resolved. The type can be narrower than the carrier of the value, because `truncate` rounds towards negative
/// infinity: older ClickHouse versions recorded `truncate[10]` of `-2147483648` of an `int` column as the `long`
/// `-2147483650`, which does not fit the Avro `int` of the Iceberg partition type; `icebergTruncate(9000000, d)` of a
/// `Decimal(5, 2)` column truncates `-0.01` to `-90000.00`, which has more digits than the `decimal(5, 2)` of the
/// partition type, and its Avro `fixed` would keep only the low bytes of the value.
bool partitionValueFitsType(const Field & value, const DataTypePtr & type)
{
    if (value.isNull())
        return true;
    auto nested = removeNullable(type);
    if (isDecimal(nested))
    {
        auto unscaled_value = tryGetDecimalUnscaledValue(value);
        if (!unscaled_value)
            return false;
        const Int256 limit = DecimalUtils::scaleMultiplier<Int256>(getDecimalPrecision(*nested));
        return *unscaled_value > -limit && *unscaled_value < limit;
    }

    Int64 min = 0;
    Int64 max = 0;
    if (WhichDataType(nested).isInt32())
    {
        min = std::numeric_limits<Int32>::min();
        max = std::numeric_limits<Int32>::max();
    }
    else if (WhichDataType(nested).isInt64())
    {
        min = std::numeric_limits<Int64>::min();
        max = std::numeric_limits<Int64>::max();
    }
    else
        return true;

    if (value.getType() == Field::Types::Int64)
        return value.safeGet<Int64>() >= min && value.safeGet<Int64>() <= max;
    if (value.getType() == Field::Types::UInt64)
        return value.safeGet<UInt64>() <= static_cast<UInt64>(max);
    return true;
}

}

DataManifestsRewriter::DataManifestsRewriter(
    Poco::JSON::Object::Ptr metadata_object_,
    const PersistentTableComponents & persistent_table_components_,
    ObjectStoragePtr object_storage_,
    ContextPtr context_,
    SharedHeader sample_block_,
    String write_format_,
    Grouping grouping_,
    UnrewritableManifests unrewritable_manifests_)
    : metadata_object(metadata_object_)
    , persistent_table_components(persistent_table_components_)
    , object_storage(std::move(object_storage_))
    , context(std::move(context_))
    , sample_block(std::move(sample_block_))
    , write_format(std::move(write_format_))
    , grouping(grouping_)
    , unrewritable_manifests(unrewritable_manifests_)
    , log(getLogger("IcebergDataManifestsRewriter"))
{
    current_schema_id = metadata_object->getValue<Int32>(f_current_schema_id);
    schemas = metadata_object->getArray(f_schemas);
    partition_specs = metadata_object->getArray(f_partition_specs);
}

void DataManifestsRewriter::collect(
    const ManifestFileCacheKeys & data_manifests, const std::function<bool(const IcebergPathFromMetadata &)> & skip_file)
{
    if (collected)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The data manifests of an Iceberg manifest rewrite are collected twice");
    collected = true;

    /// The entries of each manifest are resolved under the schema their files were written with, so every schema must be known.
    for (UInt32 i = 0; i < schemas->size(); ++i)
        persistent_table_components.schema_processor->addIcebergTableSchema(schemas->getObject(i));

    /// A data file with the key and the schema of its group.
    struct CollectedFile
    {
        String group_key;
        Int32 schema_id = 0;
        ManifestEntry entry;
    };

    ManifestFilesPrefetcher prefetcher(object_storage, persistent_table_components, context, log, data_manifests);
    while (auto fetch = prefetcher.take())
    {
        const ManifestFileCacheKey & manifest = fetch->key();
        if (manifest.content_type != ManifestFileContentType::DATA)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Iceberg manifest {} passed to a data manifest rewrite is not a data manifest",
                manifest.manifest_file_path.serialize());

        /// Reading the manifest builds the partition key of its spec, which instantiates the transform functions.
        if (!canInstantiatePartitionSpec(manifest.partition_spec_id))
        {
            /// The live files of the manifest cannot be collected, so the manifests cannot be rewritten unless the
            /// manifest is empty. The counts of the manifest list do not establish that: they are optional in v1, and a
            /// missing or null count is read as zero. Check the status of the entries, which does not need the spec.
            if (manifest.live_files_count != 0 || hasLiveEntries(fetch->get()))
            {
                has_unsupported_partition_values = true;
                if (unrewritable_manifests == UnrewritableManifests::Keep)
                    kept_manifest_paths.insert(manifest.manifest_file_path.serialize());
            }
            continue;
        }

        auto manifest_file = fetch->get();
        auto deserializer = manifest_file.getDeserializer();
        const bool manifest_has_key_metadata = deserializer->hasPath(c_data_file_key_metadata);

        auto files_handle = getManifestFileEntriesHandle(manifest_file, persistent_table_components, context, manifest, current_schema_id);
        const auto & data_files = files_handle.getFilesWithoutDeleted(FileContentType::DATA);

        if (std::ranges::any_of(
                data_files,
                [](const auto & data_file) { return IcebergSchemaProcessor::isSchemaIdWithoutExternalIdentity(data_file->resolved_schema_id); }))
        {
            LOG_INFO(
                log,
                "Manifest file {} has a schema without `schema-id` that is not a schema of the table metadata; it is kept as is",
                manifest.manifest_file_path.serialize());
            kept_manifest_paths.insert(manifest.manifest_file_path.serialize());
            continue;
        }

        /// The files of the manifest that the rewrite writes.
        std::vector<CollectedFile> files;
        bool is_rewritable = true;

        for (const auto & data_file : data_files)
        {
            const auto & entry = *data_file->parsed_entry;
            if (skip_file && skip_file(entry.file_path_key))
                continue;

            /// A rewrite cannot round-trip per-file `key_metadata` (data-file encryption keys). Only the files the
            /// rewrite keeps matter: a `DELETED` entry, a skipped file and a manifest kept as it is are not rewritten.
            if (manifest_has_key_metadata
                && !deserializer->getValueFromRowByName(static_cast<size_t>(entry.row_number), c_data_file_key_metadata).isNull())
            {
                has_encrypted_data_files = true;
                is_rewritable = false;
            }

            if (!canWritePartitionTuple(
                    entry.file_path_key, data_file->normalized_partition_key_value, manifest.partition_spec_id, data_file->resolved_schema_id))
            {
                has_unsupported_partition_values = true;
                is_rewritable = false;
            }

            /// The other files of the manifest are still checked, so that the caller knows every reason.
            if (!is_rewritable && unrewritable_manifests == UnrewritableManifests::Keep)
                continue;

            /// Files of different specs or schemas are never merged into one manifest: a manifest carries a single spec
            /// and one `schema` header. `FieldVisitorDump`'s type tag prevents UInt64/Int64 collisions.
            String group_key = std::to_string(manifest.partition_spec_id) + "|" + std::to_string(data_file->resolved_schema_id) + "|";
            if (grouping == Grouping::PerPartition)
            {
                FieldVisitorDump dump_visitor;
                for (const auto & value : data_file->normalized_partition_key_value)
                    group_key += applyVisitor(dump_visitor, value) + "|";
            }

            ManifestEntry file;
            file.path = entry.file_path_key;
            file.partition_value = data_file->normalized_partition_key_value;
            file.record_count = static_cast<UInt64>(entry.record_count);
            file.file_size_in_bytes = static_cast<UInt64>(entry.file_size_in_bytes);
            file.file_format = entry.file_format;
            file.sort_order_id = entry.sort_order_id;

            /// Resolve the inherited (null) snapshot id and sequence numbers from the manifest, since EXISTING entries require them.
            DataFileEntryLineage lineage;
            lineage.added_snapshot_id = entry.parsed_snapshot_id;
            if (!lineage.added_snapshot_id.has_value())
                lineage.added_snapshot_id = manifest.added_snapshot_id;
            lineage.sequence_number = entry.parsed_sequence_number;
            if (!lineage.sequence_number.has_value())
                lineage.sequence_number = manifest.added_sequence_number;
            /// `file_sequence_number` can differ from the data sequence number and, when null, inherits the manifest's sequence number.
            lineage.file_sequence_number = entry.parsed_file_sequence_number;
            if (!lineage.file_sequence_number.has_value())
                lineage.file_sequence_number = manifest.added_sequence_number;
            file.existing_lineage = lineage;

            /// Carry the per-column stats over verbatim, keeping bounds as the raw serialized bytes so they round-trip.
            DataFileColumnStatistics statistics;
            statistics.split_offsets = entry.split_offsets;
            for (const auto & [field_id, column_info] : entry.columns_infos)
            {
                if (column_info.bytes_size.has_value())
                    statistics.column_sizes.emplace_back(field_id, *column_info.bytes_size);
                if (column_info.rows_count.has_value())
                    statistics.value_counts.emplace_back(field_id, *column_info.rows_count);
                if (column_info.nulls_count.has_value())
                    statistics.null_value_counts.emplace_back(field_id, *column_info.nulls_count);
                if (column_info.nans_count.has_value())
                    statistics.nan_value_counts.emplace_back(field_id, *column_info.nans_count);
            }
            for (const auto & [field_id, bounds] : entry.value_bounds)
            {
                if (!bounds.first.isNull())
                    statistics.lower_bounds.emplace_back(field_id, bounds.first.safeGet<String>());
                if (!bounds.second.isNull())
                    statistics.upper_bounds.emplace_back(field_id, bounds.second.safeGet<String>());
            }
            file.statistics = std::move(statistics);

            files.push_back(CollectedFile{.group_key = std::move(group_key), .schema_id = data_file->resolved_schema_id, .entry = std::move(file)});
        }

        if (!is_rewritable && unrewritable_manifests == UnrewritableManifests::Keep)
        {
            LOG_DEBUG(
                log,
                "Manifest file {} has a data file that cannot be rewritten (an encrypted one, or one with a partition value that "
                "cannot be written); it is kept as is",
                manifest.manifest_file_path.serialize());
            kept_manifest_paths.insert(manifest.manifest_file_path.serialize());
            continue;
        }

        for (auto & file : files)
        {
            auto & group = groups[file.group_key];
            group.partition_spec_id = manifest.partition_spec_id;
            group.schema_id = file.schema_id;

            /// A manifest should not list the same data file twice.
            if (!group.file_paths.insert(file.entry.path.serialize()).second)
                continue;

            group.files.push_back(std::move(file.entry));
            ++data_files_count;
        }
    }
}

bool DataManifestsRewriter::canWritePartitionTuple(
    const IcebergPathFromMetadata & file_path, const Row & partition_value, Int32 spec_id, Int32 schema_id)
{
    /// A `Field` carrier does not establish that the partition value can be written: e.g. an identity partition of a
    /// `fixed` column of an older partition spec has `String` values, while `getAvroType` has no `FixedString`.
    const auto & resolved_spec = resolvePartitionSpec(spec_id, schema_id);
    if (!resolved_spec.is_supported || !std::ranges::all_of(resolved_spec.partition_types, canGetAvroType))
        return false;

    if (!std::ranges::all_of(partition_value, canWritePartitionValue))
        return false;

    /// A tuple of another arity is reported by `writeManifest`.
    if (partition_value.size() != resolved_spec.partition_types.size())
        return true;

    /// The values are written as they are, so each must fit the partition type the rewritten manifest declares.
    for (size_t i = 0; i < partition_value.size(); ++i)
    {
        if (!partitionValueFitsType(partition_value[i], resolved_spec.partition_types[i]))
        {
            LOG_DEBUG(
                log,
                "Iceberg data file {} has the partition value {} of partition field {}, which does not fit the partition type {}",
                file_path.serialize(),
                applyVisitor(FieldVisitorDump(), partition_value[i]),
                resolved_spec.partition_columns[i],
                resolved_spec.partition_types[i]->getName());
            return false;
        }
    }
    return true;
}

size_t DataManifestsRewriter::getOutputManifestsCount(size_t max_entries_per_manifest) const
{
    if (grouping == Grouping::PerPartition || max_entries_per_manifest == 0)
        return groups.size();

    size_t result = 0;
    for (const auto & [_, group] : groups)
        result += (group.files.size() + max_entries_per_manifest - 1) / max_entries_per_manifest;
    return result;
}

void DataManifestsRewriter::write(
    FileNamesGenerator & generator, Poco::JSON::Object::Ptr new_snapshot, size_t max_entries_per_manifest, Result & result)
{
    if (unrewritable_manifests == UnrewritableManifests::Refuse && (has_encrypted_data_files || has_unsupported_partition_values))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg data manifests with encrypted data files or with partition values that cannot be written cannot be rewritten");

    for (auto & [_, group] : groups)
    {
        if (grouping == Grouping::PerPartition || max_entries_per_manifest == 0)
        {
            writeManifest(generator, new_snapshot, group, group.files, result);
            continue;
        }

        /// Neighbouring partitions end up in the same manifest, which keeps the manifest-list partition bounds narrow.
        std::stable_sort(
            group.files.begin(),
            group.files.end(),
            [](const ManifestEntry & lhs, const ManifestEntry & rhs) { return lhs.partition_value < rhs.partition_value; });

        std::span<const ManifestEntry> files = group.files;
        for (size_t begin = 0; begin < files.size(); begin += max_entries_per_manifest)
            writeManifest(generator, new_snapshot, group, files.subspan(begin, std::min(max_entries_per_manifest, files.size() - begin)), result);
    }
}

void DataManifestsRewriter::writeManifest(
    FileNamesGenerator & generator,
    Poco::JSON::Object::Ptr new_snapshot,
    const Group & group,
    std::span<const ManifestEntry> files,
    Result & result)
{
    const auto & path_resolver = persistent_table_components.path_resolver;

    /// Rewrite the manifest under the partition spec and the schema its source files used, not the default and the current ones.
    const auto & resolved_spec = resolvePartitionSpec(group.partition_spec_id, group.schema_id);
    if (!resolved_spec.is_supported)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Iceberg data manifests of partition spec {} cannot be rewritten", group.partition_spec_id);

    auto manifest_path = generator.generateManifestEntryName();
    Manifest manifest(
        manifest_path,
        FileContentType::DATA,
        ManifestPartitioning{
            .spec_id = group.partition_spec_id,
            .spec = resolved_spec.spec,
            .columns = resolved_spec.partition_columns,
            .types = resolved_spec.partition_types},
        write_format,
        sample_block,
        /*with_partition_summary=*/ true);
    manifest.setSchema(getSchemaObjectById(group.schema_id));

    for (const auto & file : files)
    {
        /// The partition tuple must match the resolved spec; a mismatch (corrupt or inconsistently-evolved metadata)
        /// would otherwise read past the end of the partition values while writing the manifest.
        if (file.partition_value.size() != resolved_spec.partition_columns.size())
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg manifest partition tuple has {} values but partition spec {} defines {} columns",
                file.partition_value.size(),
                group.partition_spec_id,
                resolved_spec.partition_columns.size());

        manifest.addEntry(file);
    }

    LOG_DEBUG(log, "Writing manifest {} with {} data files", path_resolver.resolve(manifest_path), files.size());

    /// Track the path before the object is created, so the caller removes it even if a later step throws.
    result.paths.push_back(manifest_path);
    manifest.writeToObjectStorage(object_storage, path_resolver, metadata_object, new_snapshot, context->getWriteSettings());

    /// The files keep their original sequence numbers and stay `EXISTING`, so the manifest-list entry reports their counts
    /// as existing, with the minimum of their data sequence numbers as its `min_sequence_number`.
    result.manifests.emplace_back(manifest);
}

const DataManifestsRewriter::ResolvedPartitionSpec & DataManifestsRewriter::resolvePartitionSpec(Int32 spec_id, Int32 files_schema_id)
{
    if (auto it = resolved_specs.find({spec_id, files_schema_id}); it != resolved_specs.end())
        return it->second;

    Poco::JSON::Object::Ptr spec;
    for (UInt32 i = 0; i < partition_specs->size(); ++i)
    {
        auto candidate = partition_specs->getObject(i);
        if (candidate->getValue<Int64>(f_spec_id) == spec_id)
        {
            spec = candidate;
            break;
        }
    }
    if (!spec)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg metadata does not contain a partition spec entry matching spec-id {}", spec_id);

    ResolvedPartitionSpec resolved;
    resolved.spec = spec;
    auto spec_fields = spec->getArray(f_fields);

    /// Partition field names and the schema source-ids they transform.
    std::vector<Int32> source_ids;
    std::vector<String> transforms;
    for (UInt32 i = 0; i < spec_fields->size(); ++i)
    {
        auto spec_field = spec_fields->getObject(i);
        resolved.partition_columns.push_back(spec_field->getValue<String>(f_name));
        source_ids.push_back(spec_field->getValue<Int32>(f_source_id));
        transforms.push_back(spec_field->getValue<String>(f_transform));
    }

    /// After schema evolution (e.g. widening `decimal(P, S)`) the partition values must be encoded under the schema the
    /// source files were written with. Derive the partition value types from a schema that defines every source column
    /// the spec references, preferring the schema of the source files, then the current one, then any historical one.
    auto build_sample_block = [&](Int32 schema_id) -> std::optional<Block>
    {
        auto fields_characteristics = persistent_table_components.schema_processor->tryGetFieldsCharacteristics(schema_id, source_ids);
        /// A short result means this schema does not define every partition source column.
        if (fields_characteristics.size() != source_ids.size())
            return std::nullopt;
        Block block;
        for (const auto & name_and_type : fields_characteristics)
            block.insert(ColumnWithTypeAndName(name_and_type.type, name_and_type.name));
        return block;
    };

    Int32 schema_id_for_spec = files_schema_id;
    std::optional<Block> spec_sample_block = build_sample_block(schema_id_for_spec);
    if (!spec_sample_block && files_schema_id != current_schema_id)
    {
        schema_id_for_spec = current_schema_id;
        spec_sample_block = build_sample_block(schema_id_for_spec);
    }
    if (!spec_sample_block)
    {
        for (UInt32 i = 0; i < schemas->size(); ++i)
        {
            Int32 candidate_id = schemas->getObject(i)->getValue<Int32>(f_schema_id);
            if (candidate_id == files_schema_id || candidate_id == current_schema_id)
                continue;
            spec_sample_block = build_sample_block(candidate_id);
            if (spec_sample_block)
            {
                schema_id_for_spec = candidate_id;
                break;
            }
        }
    }
    if (!spec_sample_block)
    {
        /// A `void` partition field may reference a source column that was dropped later, its schemas may be expired
        /// from the metadata, and the later fields of the spec may reference columns added after the drop, so no schema
        /// defines all source columns of the spec: the Iceberg spec allows that. The values of such a field are always
        /// null and its manifests are readable, but the type of its partition values, which is the type of the source
        /// column, cannot be derived together with the types of the other fields, so its manifests cannot be rewritten.
        /// They are kept unchanged.
        for (size_t i = 0; i < source_ids.size(); ++i)
        {
            if (Poco::toLower(transforms[i]) != "void")
                continue;
            LOG_DEBUG(
                log,
                "Iceberg data manifests of partition spec {} are not rewritten: no schema of the metadata defines all its source "
                "columns, and its partition field {} has the void transform",
                spec_id,
                resolved.partition_columns[i]);
            resolved.is_supported = false;
            return resolved_specs.emplace(std::make_pair(spec_id, files_schema_id), std::move(resolved)).first->second;
        }
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "No Iceberg schema defines all source columns referenced by partition spec {}", spec_id);
    }

    auto schema_for_spec = persistent_table_components.schema_processor->getIcebergTableSchemaById(schema_id_for_spec);
    auto schema_fields = schema_for_spec->getArray(f_fields);

    /// The Iceberg type of each partition source column. `ChunkPartitioner` resolves the source columns among the
    /// top-level fields only, so a nested source column (or a source of a non-primitive type) is not supported.
    std::vector<String> source_types;
    for (Int32 source_id : source_ids)
    {
        Poco::JSON::Object::Ptr source_field;
        for (UInt32 j = 0; j < schema_fields->size(); ++j)
        {
            if (schema_fields->getObject(j)->getValue<Int32>(f_id) == source_id)
            {
                source_field = schema_fields->getObject(j);
                break;
            }
        }
        if (!source_field || source_field->isObject(f_type))
        {
            resolved.is_supported = false;
            return resolved_specs.emplace(std::make_pair(spec_id, files_schema_id), std::move(resolved)).first->second;
        }
        source_types.push_back(source_field->getValue<String>(f_type));
    }

    /// `ChunkPartitioner` instantiates the transform functions too.
    for (size_t i = 0; i < source_types.size(); ++i)
    {
        if (!canInstantiatePartitionTransform(transforms[i], source_types[i]))
        {
            resolved.is_supported = false;
            return resolved_specs.emplace(std::make_pair(spec_id, files_schema_id), std::move(resolved)).first->second;
        }
    }

    auto shared_sample_block = std::make_shared<const Block>(std::move(*spec_sample_block));
    ChunkPartitioner partitioner(spec_fields, schema_fields, context, shared_sample_block);
    DataTypes partitioner_types = partitioner.getResultTypes();

    /// `truncate` of a column promoted from `int` to `long` is a `long`, the type in the current schema, as in
    /// `PartitionSpecResolver`: its keys recorded by older ClickHouse versions may not fit an `int`.
    for (size_t i = 0; i < partitioner_types.size(); ++i)
    {
        if (source_types[i] != "int" || !Poco::toLower(transforms[i]).starts_with("truncate"))
            continue;
        const auto current_source
            = persistent_table_components.schema_processor->tryGetFieldCharacteristics(current_schema_id, source_ids[i]);
        if (current_source && WhichDataType(removeNullable(current_source->type)).isInt64())
        {
            partitioner_types[i] = partitioner.getTransformResultTypes()[i];
            source_types[i] = "long";
        }
    }

    /// The return types of the transform functions are not the Iceberg partition types: e.g. `icebergBucket` returns
    /// `UInt32` for the Iceberg `int`, and the identity of a `uuid` or a `binary` column is a `UUID` or a `String`,
    /// which `getAvroType` declares as `string`. The manifest schema and the bounds of the manifest-list partition
    /// summary must keep the physical types the Iceberg spec defines for the partition type, so the partition types are
    /// derived from the Iceberg types, and a spec whose partition values cannot be written that way is not rewritten.
    for (size_t i = 0; i < partitioner_types.size(); ++i)
    {
        auto partition_type = getManifestPartitionType(partitioner_types[i], transforms[i], source_types[i]);
        if (!partition_type)
        {
            LOG_DEBUG(
                log,
                "Iceberg data manifests of partition spec {} are not rewritten: partition field {} with transform {} of a source column of type {} cannot be written as {}",
                spec_id,
                resolved.partition_columns[i],
                transforms[i],
                source_types[i],
                partitioner_types[i]->getName());
            resolved.is_supported = false;
            resolved.partition_types.clear();
            break;
        }
        resolved.partition_types.push_back(std::move(partition_type));
    }

    return resolved_specs.emplace(std::make_pair(spec_id, files_schema_id), std::move(resolved)).first->second;
}

bool DataManifestsRewriter::canInstantiatePartitionSpec(Int32 spec_id) const
{
    Poco::JSON::Object::Ptr spec;
    for (UInt32 i = 0; i < partition_specs->size(); ++i)
    {
        auto candidate = partition_specs->getObject(i);
        if (candidate->getValue<Int64>(f_spec_id) == spec_id)
        {
            spec = candidate;
            break;
        }
    }
    /// An unknown spec is reported by `resolvePartitionSpec`.
    if (!spec)
        return true;

    /// A source column keeps its field id across schemas while its type can be widened (e.g. `decimal(P, S)` to
    /// `decimal(P', S)`), and the manifest may have been written under any of them: check the type in every schema.
    /// The type of the source column must be established: a source nested in a struct, or a dropped column whose
    /// schemas were expired from the metadata (its type is then known only from the manifest header), is not
    /// supported, since reading the manifest would instantiate the transform with a type that is not checked here.
    auto spec_fields = spec->getArray(f_fields);
    for (UInt32 i = 0; i < spec_fields->size(); ++i)
    {
        auto spec_field = spec_fields->getObject(i);
        Int32 source_id = spec_field->getValue<Int32>(f_source_id);
        String transform = spec_field->getValue<String>(f_transform);
        /// `void` does not read its source column.
        if (Poco::toLower(transform) == "void")
            continue;
        bool source_found = false;
        for (UInt32 j = 0; j < schemas->size(); ++j)
        {
            auto schema_fields = schemas->getObject(j)->getArray(f_fields);
            for (UInt32 k = 0; k < schema_fields->size(); ++k)
            {
                auto schema_field = schema_fields->getObject(k);
                if (schema_field->getValue<Int32>(f_id) != source_id || schema_field->isObject(f_type))
                    continue;
                source_found = true;
                if (!canInstantiatePartitionTransform(transform, schema_field->getValue<String>(f_type)))
                {
                    LOG_DEBUG(
                        log,
                        "Iceberg data manifests of partition spec {} are not rewritten: transform {} of a source column of type {} is not supported",
                        spec_id,
                        transform,
                        schema_field->getValue<String>(f_type));
                    return false;
                }
            }
        }
        if (!source_found)
        {
            LOG_DEBUG(
                log,
                "Iceberg data manifests of partition spec {} are not rewritten: the type of the source column {} of transform {} "
                "is not a top-level primitive type in the schemas of the metadata",
                spec_id,
                source_id,
                transform);
            return false;
        }
    }
    return true;
}

bool DataManifestsRewriter::hasLiveEntries(const ManifestFileCacheableInfo & manifest_file)
{
    auto deserializer = manifest_file.getDeserializer();
    if (!deserializer->hasPath(f_status))
        throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Required columns are not found in manifest file: {}", f_status);
    for (size_t row = 0; row < deserializer->rows(); ++row)
    {
        auto status = deserializer->getValueFromRowByName(row, f_status, TypeIndex::Int32).safeGet<Int32>();
        if (status != static_cast<Int32>(ManifestEntryStatus::DELETED))
            return true;
    }
    return false;
}

Poco::JSON::Object::Ptr DataManifestsRewriter::getSchemaObjectById(Int32 schema_id) const
{
    /// Used verbatim as the Avro `schema` header of a rewritten manifest, so its data-file bounds resolve under the same
    /// schema the files were written with. The copy in the metadata is authoritative.
    for (UInt32 i = 0; i < schemas->size(); ++i)
        if (schemas->getObject(i)->getValue<Int32>(f_schema_id) == schema_id)
            return schemas->getObject(i);
    /// Expiring snapshots can remove a schema from the metadata while live manifests are still written under it. The
    /// files were then resolved under the schema registered from the header of their manifest.
    return persistent_table_components.schema_processor->getIcebergTableSchemaById(schema_id);
}

}

#endif
