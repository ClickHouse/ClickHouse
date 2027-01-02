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
#include <Interpreters/StreamingCursor.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/sortBlock.h>
#include <Processors/Formats/Impl/AvroRowInputFormat.h>
#include <Processors/Formats/Impl/AvroRowOutputFormat.h>
#include <Processors/Transforms/SortingTransform.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/StreamFromMergeTreeSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/AvroSchema.h>
#include <Processors/Formats/Impl/ORC/Writer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataManifestsRewriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestMerge.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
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
    extern const SettingsBool iceberg_insert_merge_manifests;
    extern const SettingsUInt64 iceberg_manifest_min_count_to_compact;
    extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
    extern const SettingsUInt64 iceberg_insert_max_data_files_in_upload;
    extern const SettingsUInt64 iceberg_insert_max_sort_buffer_bytes;
    extern const SettingsFloat iceberg_insert_snapshot_interval_minutes;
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

/// Whether an incremental refresh of a materialized view has a cursor different from the one of the current snapshot.
/// A refresh that appends nothing (e.g. its query filters out all the new rows of the source) has still consumed these
/// rows, so its cursor is committed in a snapshot without data files: otherwise the next refresh would start from the
/// previous cursor (and fail if the source no longer keeps these rows). An unchanged cursor is not committed, so that
/// an idle refresh does not add a snapshot.
bool hasNewRefreshCursor(const Poco::JSON::Object::Ptr & metadata, const ContextPtr & context)
{
    auto streaming_cursor = context->getStreamingCursor();
    if (!streaming_cursor)
        return false;

    String cursor;
    {
        std::lock_guard lock(streaming_cursor->mutex);
        cursor = refreshCursorToStorage(streaming_cursor->tree);
    }
    if (!metadata->has(Iceberg::f_current_snapshot_id) || metadata->isNull(Iceberg::f_current_snapshot_id) || !metadata->has(Iceberg::f_snapshots))
        return true;

    const auto current_snapshot_id = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);
    auto snapshots = metadata->getArray(Iceberg::f_snapshots);
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) != current_snapshot_id)
            continue;
        if (!snapshot->has(Iceberg::f_summary))
            return true;
        const auto summary = snapshot->getObject(Iceberg::f_summary);
        return !summary->has(Iceberg::f_refresh_cursor) || summary->getValue<String>(Iceberg::f_refresh_cursor) != cursor;
    }
    return true;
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
    return removeEscapedSlashes(Poco::JSON::Stringifier::stringify(json, indent));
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

namespace
{

/// True if `input` and `expected` denote the same Iceberg field type. getIcebergType() maps
/// several ClickHouse types onto one Iceberg primitive, so compare after that round-trip
/// instead of with IDataType::equals.
bool typesMatchThroughIcebergMapping(const DataTypePtr & input, const DataTypePtr & expected)
{
    if (input->equals(*expected))
        return true;

    try
    {
        Int32 iter = 0;
        const auto [iceberg_type, required] = Iceberg::getIcebergType(input, iter);

        Poco::JSON::Object field;
        field.set(Iceberg::f_type, iceberg_type);
        field.set(Iceberg::f_required, required);
        /// Reparse so the reconstruction sees what a metadata file stores, not an in-memory Var.
        Poco::JSON::Parser parser;
        auto reparsed = parser.parse(stringifyJSON(field)).extract<Poco::JSON::Object::Ptr>();
        auto normalized = Iceberg::IcebergSchemaProcessor::getFieldTypeFromIcebergField(reparsed, /*allow_geo_parser=*/true);
        return normalized->equals(*expected);
    }
    catch (const Exception &)
    {
        /// Not writable as Iceberg: CREATE already rejected it, so do not shadow that error here.
        return false;
    }
}

}

void validateInputSchemaMatchesCurrentIcebergSchema(
    const Iceberg::IcebergSchemaProcessorPtr & schema_processor,
    Poco::JSON::Object::Ptr current_schema,
    Int32 current_schema_id,
    const NamesAndTypesList & input_columns,
    bool allow_missing_fields)
{
    /// Single choke point for the null-schema check so every call site is protected.
    if (!current_schema)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg table metadata has no schema matching current-schema-id {}",
            current_schema_id);

    /// Count alone misses a same-width RENAME/MODIFY; compare the full schema below.
    const auto schema_fields = current_schema->getArray(Iceberg::f_fields);
    const size_t schema_field_count = schema_fields ? schema_fields->size() : 0;
    if (input_columns.size() > schema_field_count || (!allow_missing_fields && input_columns.size() != schema_field_count))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot write into Iceberg table: the input has {} column(s) but the current table schema "
            "(schema-id {}) has {} field(s). The cached table structure may be stale; detach and re-attach "
            "the table to refresh it.",
            input_columns.size(),
            current_schema_id,
            schema_field_count);

    if (input_columns.empty())
        return;

    /// Compare names and types via the shared schema processor (same converter that produced the
    /// cached ClickHouse columns), avoiding converter-quirk false positives.
    schema_processor->addIcebergTableSchema(current_schema);
    const auto expected_columns = schema_processor->getClickHouseTableSchemaById(current_schema_id);
    auto expected_it = expected_columns->begin();
    for (const auto & input : input_columns)
    {
        std::optional<NameAndTypePair> expected;
        if (allow_missing_fields)
            expected = expected_columns->tryGetByName(input.name);
        else
        {
            expected = *expected_it;
            ++expected_it;
        }

        if (!expected)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot write into Iceberg table: input column '{}' of type {} has no field of that name in the current "
                "table schema (schema-id {}). The cached table structure may be stale after a RENAME COLUMN; detach and "
                "re-attach the table to refresh it.",
                input.name,
                input.type->getName(),
                current_schema_id);

        if (input.name != expected->name || !typesMatchThroughIcebergMapping(input.type, expected->type))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot write into Iceberg table: input column '{}' of type {} does not match field '{}' of type {} "
                "in the current table schema (schema-id {}). The cached table structure may be stale after a RENAME or "
                "MODIFY COLUMN; detach and re-attach the table to refresh it.",
                input.name,
                input.type->getName(),
                expected->name,
                expected->type->getName(),
                current_schema_id);
    }
}

/// Adds the entries of the data files that `writer` has written into the partition `partition_value`.
static void addInsertedFileEntries(
    Iceberg::Manifest & manifest, const Row & partition_value, const MultipleFileWriter & writer, std::optional<Int32> sort_order_id)
{
    const auto & files = writer.getDataFiles();
    const auto & row_counts = writer.getDataFileRowCounts();
    const auto & byte_counts = writer.getDataFileByteCounts();
    const auto & statistics = writer.getPerFileStatistics();
    if (row_counts.size() != files.size() || byte_counts.size() != files.size() || statistics.size() != files.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Iceberg writer reports {} data files but {} row counts, {} byte counts and {} statistics",
            files.size(),
            row_counts.size(),
            byte_counts.size(),
            statistics.size());

    for (size_t i = 0; i < files.size(); ++i)
        manifest.addEntry(Iceberg::ManifestEntry{
            .path = files[i],
            .record_count = row_counts[i],
            .file_size_in_bytes = byte_counts[i],
            .partition_value = partition_value,
            .sort_order_id = sort_order_id,
            .statistics = statistics[i].get()});
}

/// Drops the key columns `sortBlockByKeyDescription` appended after the first `num_columns`.
static Columns withoutSortColumns(Columns columns, size_t num_columns)
{
    columns.resize(num_columns);
    return columns;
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
    /// A commit can advance the version hint, so the source grant is checked for it before anything is written.
    (void)path_resolver->resolve(filename_generator.generateVersionHint());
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
        /* ignore_metadata_pointer_overrides */ true,
        [this](const String & path) { path_resolver->checkAccess(path); });
    base_catalog_metadata_location = std::move(catalog_metadata_location);

    if (is_retry)
        LOG_DEBUG(log, "Rereading metadata file {} with version {}", metadata_path, last_version);

    path_resolver->checkAccess(metadata_path);
    metadata = deepCopy(getMetadataJSONObject(
        metadata_path,
        object_storage,
        persistent_table_components.metadata_cache,
        context,
        log,
        persistent_table_components.table_uuid));
    metadata_compression_method = compression_method;

    if (is_retry)
        filename_generator.setCompressionMethod(compression_method);
    else
        filename_generator = FileNamesGenerator(
            persistent_table_components.path_resolver.getTableLocation(),
            /* use_uuid_in_metadata */ catalog != nullptr, metadata_compression_method, write_format);
    filename_generator.setVersion(last_version + 1);

    /// A change of the schema between the attempts conflicts with this insert.
    const auto schema_id = metadata->getValue<Int64>(Iceberg::f_current_schema_id);
    if (is_retry)
    {
        if (schema_id != current_schema_id)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Metadata changed during write operation, try again");

        /// The schema, the partition spec and the sort order stay as on the first read. The data files and the manifests are already written with them.
        /// So a schema or a partition spec that was redefined under the same id conflicts with this insert as well.
        validateInputSchemaMatchesCurrentIcebergSchema(
            persistent_table_components.schema_processor,
            getSchemaById(metadata, current_schema_id),
            static_cast<Int32>(current_schema_id),
            sample_block->getNamesAndTypesList(),
            /*allow_missing_fields=*/true);

        /// Reject a same-id structural rebind or a dropped entry: buffered tuples follow the original layout.
        bool found_partition_spec = false;
        auto refreshed_partition_specs = metadata->getArray(Iceberg::f_partition_specs);
        for (size_t i = 0; i < refreshed_partition_specs->size(); ++i)
        {
            auto refreshed_partition_spec = refreshed_partition_specs->getObject(static_cast<UInt32>(i));
            if (refreshed_partition_spec->getValue<Int64>(Iceberg::f_spec_id) == partition_spec_id)
            {
                found_partition_spec = true;
                if (partititon_spec && stringifyJSON(refreshed_partition_spec) != stringifyJSON(partititon_spec))
                    throw Exception(
                        ErrorCodes::NOT_IMPLEMENTED,
                        "Iceberg partition spec (spec-id {}) was rebound during write operation. The buffered "
                        "data files were partitioned under the previous spec definition; retry the write.",
                        partition_spec_id);
                break;
            }
        }

        if (!found_partition_spec)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "The partition spec (spec-id {}) the buffered data files were written with is missing from the "
                "Iceberg metadata after a refresh during write operation; retry the write.",
                partition_spec_id);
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

    validateInputSchemaMatchesCurrentIcebergSchema(
        persistent_table_components.schema_processor,
        current_schema,
        static_cast<Int32>(current_schema_id),
        sample_block->getNamesAndTypesList(),
        /*allow_missing_fields=*/true);

    if (metadata->has(Iceberg::f_properties))
    {
        auto properties = metadata->getObject(Iceberg::f_properties);
        if (properties && properties->has("write.data.path"))
            filename_generator.setDataLocation(properties->getValue<String>("write.data.path"));
    }

    partititon_spec = Iceberg::getDefaultPartitionSpec(metadata);
    partition_spec_id = partititon_spec->getValue<Int64>(Iceberg::f_spec_id);

    sort_description = Iceberg::getSortingKeyDescriptionFromMetadata(metadata, sample_block->getNamesAndTypesList(), context, &sort_order_description);
    /// Files sorted by a key ClickHouse orders differently from Iceberg are sorted but not tagged.
    if (!sort_description.column_names.empty() && Iceberg::isDefaultSortOrderOrderedAsInIceberg(metadata, current_schema))
        data_file_sort_order_id = metadata->getValue<Int32>(Iceberg::f_default_sort_order_id);

    Block extended_block_for_sorting = *sample_block;
    if (!sort_description.column_names.empty())
        sortBlockByKeyDescription(extended_block_for_sorting, sort_description, sort_order_description, context);
    header_with_sort_columns = std::make_shared<const Block>(std::move(extended_block_for_sorting));

    if (partititon_spec->getArray(Iceberg::f_fields)->size() > 0)
        partitioner = ChunkPartitioner(partititon_spec->getArray(Iceberg::f_fields), current_schema->getArray(Iceberg::f_fields), context, header_with_sort_columns);

    /// partititon_spec is written into every manifest, which dereferences it.
    if (!partititon_spec)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg table metadata has no partition spec matching default-spec-id {}",
            partition_spec_id);

    write_column_sketches
        = shouldWriteIcebergTableStatisticsNdv(context, catalog) && canWriteIcebergTableStatisticsNdvOnCurrentSnapshot(metadata);
}

IcebergWriteSession::~IcebergWriteSession()
{
    /// Covers every way an insert can stop without committing, including cancellation.
    /// Not the files of a committed snapshot, nor of the snapshot which may be published.
    for (auto & partition_writer : partition_writers)
    {
        if (!partition_writer.committed && !(partition_writer.in_commit && commit_outcome_unknown))
            removeDataFiles(partition_writer);
    }
    if (!commit_outcome_unknown)
        removeManifests();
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

IcebergColumnSketches::Finished IcebergWriteSession::finishColumnSketches(IcebergColumnSketches & sketches) const
{
    /// A failure must not fail the write, so it only stops the statistics from being written.
    try
    {
        return sketches.finish();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot finish the column sketches, no statistics will be written");
        return {};
    }
}

void IcebergWriteSession::addColumnSketches(IcebergColumnSketches & sketches)
{
    auto finished = finishColumnSketches(sketches);
    std::lock_guard lock(sinks_mutex);
    column_sketches.push_back(std::move(finished));
}

IcebergWriteSession::PartitionWriter & IcebergWriteSession::addWriter(const ChunkPartitioner::PartitionKey & partition_key, DataFileUploads & data_file_uploads)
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

    std::lock_guard lock(sinks_mutex);
    return partition_writers.emplace_back(partition_key, std::move(writer));
}

namespace
{

UInt64 snapshotIntervalNanoseconds(Float64 minutes)
{
    const Float64 nanoseconds = minutes * 60e9;
    if (!std::isfinite(nanoseconds) || nanoseconds < 0 || nanoseconds >= static_cast<Float64>(std::numeric_limits<UInt64>::max()))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The setting `iceberg_insert_snapshot_interval_minutes` must be a non-negative number of minutes, got {}",
            minutes);
    return static_cast<UInt64>(nanoseconds);
}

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
    , snapshot_interval_ns(snapshotIntervalNanoseconds(static_cast<Float64>(context->getSettingsRef()[Setting::iceberg_insert_snapshot_interval_minutes])))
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

    /// The partitions, the bounds and the sketches must describe the stored values.
    if (Poco::toUpper(session->getWriteFormat()) == "ORC")
        ORC::replaceTimestampsStoredAsEpoch(chunk);

    if (column_sketches)
        column_sketches->update(chunk.getColumns());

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

    commitEarlyIfDue();
}

void IcebergStorageSink::commitEarlyIfDue()
{
    /// The cursor of an incremental refresh commits atomically with all the data of the refresh.
    if (context->getStreamingCursor())
        return;

    if (snapshot_interval_ns == 0 || snapshot_watch.elapsedNanoseconds() < snapshot_interval_ns)
        return;

    for (auto & [partition_key, pending_file] : sorted_pending_file_per_partition_key)
        if (pending_file.rows)
            writePendingFile(partition_key, pending_file);
    sorted_pending_file_per_partition_key.clear();

    std::vector<IcebergWriteSession::PartitionWriter *> writers;
    for (auto & [_, partition_writer] : writer_per_partition_key)
    {
        partition_writer->writer.finalize();
        writers.push_back(partition_writer);
    }
    data_file_uploads.finalize();
    releaseBuffers();
    writer_per_partition_key.clear();

    auto sketches = std::exchange(column_sketches, session->createColumnSketches());
    snapshot_watch.restart();
    session->commitEarly(std::move(writers), sketches.get());
}

MultipleFileWriter & IcebergStorageSink::getWriter(const ChunkPartitioner::PartitionKey & partition_key)
{
    auto it = writer_per_partition_key.find(partition_key);
    if (it == writer_per_partition_key.end())
        it = writer_per_partition_key.emplace(partition_key, &session->addWriter(partition_key, data_file_uploads)).first;
    return it->second->writer;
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
            header_with_sort_columns,
            std::move(pending_file.sorted_chunks),
            bindSortDescription(sort_order_description, *header_with_sort_columns),
            context->getSettingsRef()[Setting::max_block_size],
            /*limit_=*/ 0);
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
    for (auto & [_, partition_writer] : writer_per_partition_key)
        partition_writer->writer.finalize();
    /// The session commits only uploaded files.
    data_file_uploads.finalize();
    /// A sink which got an error does not get here: neither its files nor its sketches are committed.
    if (column_sketches)
        session->addColumnSketches(*column_sketches);
    releaseBuffers();
    /// The writers are finished, and stay in the session to be committed.
    writer_per_partition_key.clear();
}

void IcebergWriteSession::commit(const QuerySnapshotPtr & snapshot)
{
    std::optional<String> refresh_cursor;
    if (snapshot)
    {
        refresh_cursor = refreshCursorToStorage(getStreamCursor(*snapshot));
    }
    else if (auto streaming_cursor = context->getStreamingCursor())
    {
        /// Incremental refreshable-MV write: the streaming source filled the cursor on the query context;
        /// embed it (as stored) so it commits atomically with these data files. Absent for plain inserts.
        /// A source can still be merging its cursor into the holder (see `StreamingCursor::merge`).
        std::lock_guard cursor_lock(streaming_cursor->mutex);
        refresh_cursor = refreshCursorToStorage(streaming_cursor->tree);
    }

    std::vector<PartitionWriter *> writers;
    VectorWithMemoryTracking<IcebergColumnSketches::Finished> sketches;
    {
        std::lock_guard lock(sinks_mutex);
        /// A sink which got an error has cancelled its writers.
        for (auto & partition_writer : partition_writers)
        {
            if (!partition_writer.writer.isCancelled() && !partition_writer.committed)
                writers.push_back(&partition_writer);
        }
        sketches = std::move(column_sketches);
    }

    std::lock_guard lock(commit_mutex);
    commitWriters(std::move(writers), sketches, refresh_cursor);
}

void IcebergWriteSession::commitEarly(std::vector<PartitionWriter *> writers, IcebergColumnSketches * sketches)
{
    VectorWithMemoryTracking<IcebergColumnSketches::Finished> finished_sketches;
    if (sketches)
        finished_sketches.push_back(finishColumnSketches(*sketches));

    std::lock_guard lock(commit_mutex);
    commitWriters(std::move(writers), finished_sketches, /*refresh_cursor=*/ std::nullopt);
}

void IcebergWriteSession::commitWriters(
    std::vector<PartitionWriter *> writers, const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & sketches, const std::optional<String> & refresh_cursor)
{
    /// An incremental refresh that appends nothing may still have to commit its cursor, see `hasNewRefreshCursor`.
    if (writers.empty() && !hasNewRefreshCursor(metadata, context))
        return;

    /// The files of the failed snapshot may still be published, and a later commit would reset the state that keeps them.
    if (commit_failed)
        throw Exception(
            ErrorCodes::DATALAKE_DATABASE_ERROR,
            "Cannot commit a snapshot of the insert into the Iceberg table {}: the commit of an earlier one failed",
            table_id.getNameForLogs());

    try
    {
        /// The previous snapshot of this insert advanced the table: base the next one on it, and on the catalog pointer to it.
        if (committed_any_snapshot)
        {
            readLatestMetadata();

            /// The previous snapshot of this insert has already committed the cursor, and there is nothing else to commit.
            if (writers.empty() && !hasNewRefreshCursor(metadata, context))
                return;
        }

        writers_to_commit = std::move(writers);
        commit_outcome_unknown = false;
        total_rows = 0;
        total_chunks_size = 0;
        committed = false;
        manifest_entries_in_storage.clear();
        statistics_file_path.reset();
        written_manifests.clear();

        for (auto * partition_writer : writers_to_commit)
        {
            partition_writer->in_commit = true;
            for (UInt64 rows : partition_writer->writer.getDataFileRowCounts())
                total_rows += static_cast<Int64>(rows);
            total_chunks_size += static_cast<Int64>(partition_writer->writer.getResultBytes());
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

                /// A concurrent commit has already committed the cursor, and this session has nothing else to commit.
                if (writers_to_commit.empty() && !hasNewRefreshCursor(metadata, context))
                    return;
            }

            if (initializeMetadata(sketches, refresh_cursor))
            {
                for (auto * partition_writer : writers_to_commit)
                {
                    partition_writer->in_commit = false;
                    partition_writer->committed = true;
                }
                writers_to_commit.clear();
                manifest_entries_in_storage.clear();
                statistics_file_path.reset();
                committed_any_snapshot = true;
                return;
            }
        }

        /// The last conflict kept the files for a retry that will not happen.
        removeDataFilesAndManifests();
        throw Exception(ErrorCodes::DATALAKE_DATABASE_ERROR, "Write into iceberg was not successful");
    }
    catch (...)
    {
        commit_failed = true;
        throw;
    }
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
    for (auto & [_, partition_writer] : writer_per_partition_key)
        partition_writer->writer.release();
}

void IcebergStorageSink::cancelBuffers()
{
    for (auto & [_, partition_writer] : writer_per_partition_key)
        partition_writer->writer.cancel();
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
    for (auto * partition_writer : writers_to_commit)
        removeDataFiles(*partition_writer);
    removeManifests();
}

void IcebergWriteSession::removeManifests()
{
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

Iceberg::Manifest IcebergWriteSession::createManifest()
{
    return Iceberg::Manifest(
        filename_generator.generateManifestEntryName(),
        Iceberg::FileContentType::DATA,
        Iceberg::ManifestPartitioning{
            .spec_id = partition_spec_id,
            .spec = partititon_spec,
            .columns = partitioner ? partitioner->getPartitionFieldNames() : std::vector<String>{},
            .types = partitioner ? partitioner->getResultTypes() : DataTypes{}},
        write_format,
        sample_block,
        /*with_partition_summary=*/ partitioner.has_value());
}

void IcebergWriteSession::writeManifest(Iceberg::Manifest manifest, const Poco::JSON::Object::Ptr & snapshot)
{
    const auto & resolver = persistent_table_components.path_resolver;
    manifest_entries_in_storage.push_back(resolver.resolve(manifest.getPath()));
    manifest.writeToObjectStorage(object_storage, resolver, metadata, snapshot, context->getWriteSettings());
    written_manifests.emplace_back(manifest);
}

void IcebergWriteSession::removeWrittenManifests()
{
    for (const auto & manifest : written_manifests)
    {
        const auto storage_path = persistent_table_components.path_resolver.resolve(manifest.path);
        try
        {
            object_storage->removeObjectIfExists(StoredObject(storage_path));
            std::erase(manifest_entries_in_storage, storage_path);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Best-effort cleanup failed for {}", storage_path));
        }
    }
    written_manifests.clear();
}

namespace
{

/// The default of the Iceberg table property `commit.manifest.target-size-bytes`.
constexpr UInt64 DEFAULT_MANIFEST_TARGET_SIZE_BYTES = 8 << 20;

/// Like the reference implementation's `MergeAppend`, an append merges the small data manifests of the parent snapshot
/// into fewer ones, so the number of manifests a query has to read at startup does not grow with the number of inserts.
/// The merged manifests list the same data files as EXISTING entries, so it is invisible to readers and needs no data reads.
///
/// This complements `Iceberg::mergeManifests`, which makes the new manifest of a partition take over the manifests of
/// the same partition: that one keeps the number of manifests of a partition bounded, and this one bounds the number of
/// small manifests of the table, whatever partitions, partition specs and schemas they have, e.g. when every insert writes
/// to another partition. The manifests in `manifests_taken_over` are already merged that way and are left out.
/// The `iceberg_insert_merge_manifests` setting disables both.
///
/// The merge happens when the new manifest list would have more small data manifests than the table property
/// `commit.manifest.min-count-to-merge`, or the `iceberg_manifest_min_count_to_compact` setting when the property is not set.
/// A data manifest is small when it holds less than half of the entries that fit in `commit.manifest.target-size-bytes`.
/// Larger ones are carried forward as they are, so the output of earlier merges is rewritten again only until it grows
/// large, and the cost of a merge stays bounded. The table property `commit.manifest-merge.enabled` = `false` disables the merge.
///
/// The merge is an optimization, so the append must not fail because of a manifest that cannot be rewritten (with an
/// encrypted data file, or with a partition value that cannot be written). Such a manifest is carried forward as it is
/// too, and the other small manifests are merged: otherwise one of them would keep all the small manifests of the table
/// from being merged, and every append would read them again.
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
    /// The manifest list of the parent snapshot if the caller has read it, otherwise it is read here.
    const ManifestFileCacheKeys * known_parent_manifests,
    const std::unordered_set<String> & manifests_taken_over,
    LoggerPtr log,
    DataManifestsRewriter::Result & merged,
    std::unordered_set<String> & carried_forward_manifest_paths)
{
    /// Format version 1 has no sequence numbers to preserve, and for format version 3 the row-lineage `first_row_id`
    /// of a rewritten manifest is not round-tripped yet.
    if (metadata->getValue<Int32>(Iceberg::f_format_version) != 2 || parent_snapshot_id < 0)
        return false;
    if (!context->getSettingsRef()[Setting::iceberg_insert_merge_manifests])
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

    ManifestFileCacheKeys read_parent_manifests;
    if (!known_parent_manifests)
        read_parent_manifests = getManifestList(
            object_storage, persistent_table_components, context, getManifestListPath(metadata, parent_snapshot_id), log);
    const ManifestFileCacheKeys & parent_manifests = known_parent_manifests ? *known_parent_manifests : read_parent_manifests;

    /// The number of entries that fit in a manifest of the target size, estimated from the existing data manifests.
    UInt64 data_manifests_bytes = 0;
    UInt64 data_manifests_entries = 0;
    for (const auto & manifest : parent_manifests)
    {
        if (manifest.content_type == ManifestFileContentType::DATA && manifest.live_files_count > 0
            && !manifests_taken_over.contains(manifest.manifest_file_path.serialize()))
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
        /// Its files are listed by a manifest of the insert now.
        if (manifests_taken_over.contains(manifest.manifest_file_path.serialize()))
            continue;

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
        DataManifestsRewriter::Grouping::SpanPartitions,
        DataManifestsRewriter::UnrewritableManifests::Keep);
    rewriter.collect(small_data_manifests);

    const auto & kept_manifest_paths = rewriter.getKeptManifestPaths();
    const size_t output_manifests_count = rewriter.getOutputManifestsCount(max_entries_per_manifest);
    if (output_manifests_count >= small_data_manifests.size() - kept_manifest_paths.size())
        return false;
    carried_forward_manifest_paths.insert(kept_manifest_paths.begin(), kept_manifest_paths.end());

    rewriter.write(filename_generator, new_snapshot, max_entries_per_manifest, merged);

    LOG_DEBUG(
        log,
        "Merged {} data manifests with {} data files into {}, carried forward {} manifests, {} of them because they cannot be rewritten",
        small_data_manifests.size() - kept_manifest_paths.size(),
        rewriter.getDataFilesCount(),
        merged.paths.size(),
        carried_forward_manifest_paths.size(),
        kept_manifest_paths.size());
    return true;
}

}

bool IcebergWriteSession::initializeMetadata(const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & sketches, const std::optional<String> & refresh_cursor)
{
    const auto & resolver = persistent_table_components.path_resolver;
    auto metadata_info = filename_generator.generateMetadataPathWithInfo();
    auto hint_path = filename_generator.generateVersionHint();

    Int64 parent_snapshot = -1;
    if (metadata->has(Iceberg::f_current_snapshot_id) && !metadata->isNull(Iceberg::f_current_snapshot_id))
        parent_snapshot = metadata->getValue<Int64>(Iceberg::f_current_snapshot_id);

    Int64 total_data_files = 0;
    std::unordered_set<ChunkPartitioner::PartitionKey, ChunkPartitioner::PartitionKeyHasher> partition_keys;
    for (const auto * partition_writer : writers_to_commit)
    {
        total_data_files += static_cast<Int64>(partition_writer->writer.getDataFiles().size());
        partition_keys.insert(partition_writer->partition_key);
    }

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
    bool manifests_merged_from_parent = false;

    /// The manifests this attempt has rewritten the small data manifests of the parent snapshot into. They are built from
    /// the parent snapshot, so they are written anew on every attempt.
    DataManifestsRewriter::Result rewritten_parent_manifests;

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
        /// and the manifests it has rewritten the small manifests of the parent snapshot into.
        /// Manifests merged with manifests of the parent snapshot are removed too: the next attempt merges on top of another parent.
        /// The caller reads the latest metadata with `readLatestMetadata` before the next attempt.
        best_effort_remove(storage_manifest_list_name);
        for (const auto & rewritten_manifest_path : rewritten_parent_manifests.paths)
            best_effort_remove(resolver.resolve(rewritten_manifest_path));
        if (statistics_file_path)
            best_effort_remove(*statistics_file_path);
        if (manifests_merged_from_parent)
            removeWrittenManifests();
    };

    IcebergStatisticsNdvPendingWrite pending_statistics_write;
    try
    {
        if (write_column_sketches)
            statistics_file_path = writeIcebergTableStatisticsNdv(
                sketches, /*union_with_parent=*/ true, metadata, new_snapshot, filename_generator, resolver, object_storage,
                context, &pending_statistics_write);

        ManifestFileCacheKeys parent_manifests;
        std::optional<Iceberg::ManifestCompactionSearcher> compaction_searcher;
        if (auto merge_settings = Iceberg::getManifestMergeSettings(metadata, context->getSettingsRef());
            merge_settings && parent_snapshot != -1 && written_manifests.empty())
        {
            parent_manifests = Iceberg::getManifestList(
                object_storage, persistent_table_components, context, Iceberg::getManifestListPath(metadata, parent_snapshot), log);
            compaction_searcher.emplace(
                *merge_settings, static_cast<Int32>(partition_spec_id), partitioner ? partitioner->getResultTypes() : DataTypes{});
            for (const auto & manifest : parent_manifests)
                compaction_searcher->addManifest(manifest);
        }
        /// The manifests of the parent snapshot that the manifests of the insert have taken over.
        std::unordered_set<String> merged_manifests;
        if (written_manifests.empty())
        {
            /// Several sinks may write the same partition: group their files, so the manifest of a partition holds all of them.
            std::unordered_map<ChunkPartitioner::PartitionKey, std::vector<const MultipleFileWriter *>, ChunkPartitioner::PartitionKeyHasher>
                writers_per_partition;
            for (const auto * partition_writer : writers_to_commit)
                writers_per_partition[partition_writer->partition_key].push_back(&partition_writer->writer);

            /// Either one manifest for every partition the insert touched, or one manifest per partition.
            /// A snapshot of an incremental refresh that appends nothing has no data files, see `hasNewRefreshCursor`.
            if (context->getSettingsRef()[Setting::iceberg_insert_single_manifest_for_all_partitions] && !writers_to_commit.empty())
            {
                auto manifest = createManifest();
                for (const auto & [partition_key, writers] : writers_per_partition)
                    for (const auto * writer : writers)
                        addInsertedFileEntries(manifest, partition_key, *writer, data_file_sort_order_id);
                writeManifest(std::move(manifest), new_snapshot);
            }
            else
            {
                for (const auto & [partition_key, writers] : writers_per_partition)
                {
                    auto manifest = createManifest();
                    for (const auto * writer : writers)
                        addInsertedFileEntries(manifest, partition_key, *writer, data_file_sort_order_id);
                    if (compaction_searcher)
                    {
                        const auto schema_id = static_cast<Int32>(current_schema_id);
                        const auto table_format_version = metadata->getValue<Int32>(Iceberg::f_format_version);
                        const auto table_partition_specs = Iceberg::tryGetPartitionSpecs(metadata);
                        const auto manifests_to_merge = compaction_searcher->getManifestsForMerge(
                            partition_key,
                            [&](const ManifestFileCacheKey & candidate)
                            {
                                return Iceberg::readManifestIfMergeable(
                                    candidate, partition_key, schema_id, table_format_version, table_partition_specs, write_format,
                                    persistent_table_components, object_storage, context);
                            });
                        Iceberg::mergeManifests(manifest, manifests_to_merge);
                        for (const auto & merged_manifest : manifests_to_merge)
                            merged_manifests.insert(merged_manifest.manifest.manifest_file_path.serialize());
                        manifests_merged_from_parent |= !manifests_to_merge.empty();
                    }
                    writeManifest(std::move(manifest), new_snapshot);
                }
            }
        }
        {
            /// The rewritten manifests are removed with the other files of the insert if it fails, and before a retry.
            auto track_rewritten_manifests = [&]
            {
                for (const auto & rewritten_manifest_path : rewritten_parent_manifests.paths)
                    manifest_entries_in_storage.push_back(resolver.resolve(rewritten_manifest_path));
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
                    written_manifests.size(),
                    /// On a retry that reuses the manifests of the insert, the list of the new parent has not been read.
                    compaction_searcher ? &parent_manifests : nullptr,
                    merged_manifests,
                    log,
                    rewritten_parent_manifests,
                    carried_forward_manifest_paths);
            }
            catch (...)
            {
                track_rewritten_manifests();
                throw;
            }
            track_rewritten_manifests();

            /// Each manifest keeps its partition spec, because after a conflict the default spec may differ from the one the
            /// manifests were written with.
            Iceberg::Snapshot snapshot(metadata, new_snapshot, manifest_list_path);
            if (merge)
            {
                /// The manifest list consists of the kept manifests of the parent, the rewritten ones, which list
                /// existing files, and the manifests of the insert, which list its data files and the files of the
                /// manifests of the parent they have taken over.
                auto manifests = rewritten_parent_manifests.manifests;
                manifests.insert(manifests.end(), written_manifests.begin(), written_manifests.end());

                /// Keep the `partitions` field null, as for any other manifest list of an unpartitioned table.
                const bool has_partition_fields = std::ranges::any_of(
                    manifests,
                    [](const auto & manifest) { return manifest.partition_summary && !manifest.partition_summary->getFields().empty(); });
                for (auto & manifest : manifests)
                {
                    if (!has_partition_fields)
                        manifest.partition_summary.reset();
                    else if (!manifest.partition_summary)
                        manifest.partition_summary.emplace(DataTypes{});
                    snapshot.addManifest(std::move(manifest));
                }
                snapshot.carryOverParentManifests(std::move(carried_forward_manifest_paths));
            }
            else
            {
                for (const auto & manifest : written_manifests)
                    snapshot.addManifest(manifest);
                if (compaction_searcher)
                {
                    std::unordered_set<String> carried_over;
                    for (const auto & manifest : parent_manifests)
                        if (!merged_manifests.contains(manifest.manifest_file_path.serialize()))
                            carried_over.insert(manifest.manifest_file_path.serialize());
                    snapshot.carryOverParentManifests(std::move(carried_over));
                }
                else
                    snapshot.carryOverParentManifests();
            }
            manifest_entries_in_storage.push_back(storage_manifest_list_name);
            snapshot.writeManifestListToObjectStorage(object_storage, resolver, context);
        }

        pending_statistics_write.wait();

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
                    /* ignore_metadata_pointer_overrides */ true,
                    [this](const String & path) { path_resolver->checkAccess(path); });
                path_resolver->checkAccess(latest.path);
                return getMetadataJSONObject(latest.path, object_storage, nullptr, context, log, std::nullopt);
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
        pending_statistics_write.wait();
        /// The snapshot that references the files is published, or may be.
        if (!committed && !commit_outcome_unknown)
            removeDataFilesAndManifests();
        /// The catalog may have published the new snapshot: do not serve the metadata cached before the commit.
        if (commit_outcome_unknown)
            persistent_table_components.invalidateMetadataCache();
        throw;
    }
    return true;
}

}

// NOLINTEND(clang-analyzer-core.uninitialized.UndefReturn)
#endif
