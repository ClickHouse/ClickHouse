#include <algorithm>
#include <limits>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_set>
#include <Columns/IColumn.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <Databases/DataLake/Common.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/CompressionMethod.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Processors/Formats/Impl/ORC/Writer.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Compaction.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataManifestsRewriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestMerge.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MultipleFileWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PartitionSpecResolver.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>
#include <fmt/format.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/String.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorDump.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#if USE_AVRO && !CLICKHOUSE_CLOUD

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ICEBERG_COMMIT_REJECTED;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int NOT_IMPLEMENTED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int UNSUPPORTED_METHOD;
}

namespace DB::FailPoints
{
    extern const char iceberg_compaction_pause_before_metadata_commit[];
}

namespace DB::Setting
{
    extern const SettingsUInt64 iceberg_manifest_min_count_to_compact;
    extern const SettingsBool iceberg_insert_single_manifest_for_all_partitions;
    extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace DB::DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace DB::Iceberg
{

static constexpr size_t MAX_COMPACTION_RETRIES = 100;

using namespace DB;

/// Negative when there is no current snapshot, which the metadata can also express with an absent or JSON null field.
static Int64 getCurrentSnapshotId(const Poco::JSON::Object::Ptr & metadata_object)
{
    if (!metadata_object->has(Iceberg::f_current_snapshot_id) || metadata_object->isNull(Iceberg::f_current_snapshot_id))
        return -1;
    return metadata_object->getValue<Int64>(Iceberg::f_current_snapshot_id);
}

/// The next metadata file keeps the codec of the file it replaces, `base_codec`. `None` means that the base file name carries no codec.
static CompressionMethod getCodecOfNextMetadataFile(CompressionMethod base_codec, const PersistentTableComponents & persistent_table_components)
{
    return base_codec != CompressionMethod::None ? base_codec : persistent_table_components.metadata_compression_method;
}

/// Cheap pre-check for `compactIcebergManifests`: read just the current manifest list and report whether its entry count exceeds `threshold`.
static bool isCurrentManifestListAboveThreshold(
    Poco::JSON::Object::Ptr metadata_object,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    size_t threshold)
{
    LoggerPtr log = getLogger("IcebergCompaction::isCurrentManifestListAboveThreshold");

    const Int64 current_snapshot_id = getCurrentSnapshotId(metadata_object);
    if (current_snapshot_id < 0)
        return false;

    String current_manifest_list_path;
    auto snapshots = metadata_object->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == current_snapshot_id)
        {
            current_manifest_list_path = getManifestListPathForWrite(snapshot);
            break;
        }
    }
    if (current_manifest_list_path.empty())
        return false;

    auto filename = IcebergPathFromMetadata::deserialize(current_manifest_list_path);
    RelativePathWithMetadata object_info(persistent_table_components.path_resolver.resolve(filename));
    auto manifest_list_buf = createReadBuffer(object_info, object_storage, context, log);
    AvroForIcebergDeserializer manifest_list_deserializer(
        std::move(manifest_list_buf), filename, getFormatSettings(context));
    return manifest_list_deserializer.rows() > threshold;
}

namespace
{

/// The raw metadata schema object for a schema-id, the verbatim Avro `schema` header of a rewritten manifest, so its data-file
/// bounds resolve under the same schema the files were written with.
Poco::JSON::Object::Ptr getSchemaObjectById(
    const Poco::JSON::Object::Ptr & metadata_object, const IcebergSchemaProcessor & schema_processor, Int32 schema_id)
{
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (UInt32 i = 0; i < schemas->size(); ++i)
        if (schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id) == schema_id)
            return schemas->getObject(i);
    /// Expiring snapshots can remove a schema that live manifests still carry in their header, where it was registered from.
    return schema_processor.getIcebergTableSchemaById(schema_id);
}

/// The metrics of a manifest entry are signed, and a negative one would wrap around in the totals of the new snapshot.
void checkFileMetrics(const ParsedManifestFileEntry & file)
{
    if (file.record_count < 0 || file.file_size_in_bytes < 0)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg manifest entry of file '{}' has a negative record count {} or file size {}",
            file.file_path_key.serialize(),
            file.record_count,
            file.file_size_in_bytes);
}

/// Files written into one manifest: a manifest carries a single partition spec and one `schema` header.
struct ManifestFilesGroup
{
    Int32 partition_spec_id = 0;
    Int32 schema_id = 0;
    Iceberg::FileContentType content_type = Iceberg::FileContentType::DATA;
    VectorWithMemoryTracking<Iceberg::ManifestEntry> entries;
    /// Paths already added, so a single manifest does not list the same file twice.
    UnorderedSetWithMemoryTracking<IcebergPathFromMetadata> seen_file_paths;
};

/// Keyed by spec-id, schema-id and partition value; FieldVisitorDump's type tag prevents UInt64/Int64 collisions.
using ManifestFilesGroups = UnorderedMapWithMemoryTracking<String, ManifestFilesGroup>;

ManifestFilesGroup & getManifestFilesGroup(ManifestFilesGroups & groups, Int32 partition_spec_id, Int32 schema_id, const Row & partition_values)
{
    String group_key = std::to_string(partition_spec_id) + "|" + std::to_string(schema_id) + "|";
    FieldVisitorDump dump_visitor;
    for (const auto & val : partition_values)
        group_key += applyVisitor(dump_visitor, val) + "|";

    auto & group = groups[group_key];
    group.partition_spec_id = partition_spec_id;
    group.schema_id = schema_id;
    return group;
}

/// Adds a live file as an EXISTING entry, or as one DELETED by the new snapshot, that keeps its lineage and statistics.
void addExistingFile(
    ManifestFilesGroups & groups, const ManifestFileCacheKey & manifest_file, const ProcessedManifestFileEntry & file, bool deleted = false)
{
    auto & group = getManifestFilesGroup(groups, manifest_file.partition_spec_id, file.resolved_schema_id, file.normalized_partition_key_value);
    if (!group.seen_file_paths.insert(file.parsed_entry->file_path_key).second)
        return;

    auto entry = makeExistingManifestEntry(file, manifest_file);
    entry.existing_lineage->deleted = deleted;
    group.entries.push_back(std::move(entry));
}

/// Writes `group` as one manifest of `new_snapshot`. The path is appended to `written_paths` before the object is created, so
/// the caller can remove it even if a later step throws.
ManifestListEntry writeManifestFilesGroup(
    const ManifestFilesGroup & group,
    PartitionSpecResolver & spec_resolver,
    const IcebergSchemaProcessor & schema_processor,
    Poco::JSON::Object::Ptr metadata_object,
    Poco::JSON::Object::Ptr new_snapshot,
    FileNamesGenerator & generator,
    SharedHeader sample_block,
    const String & write_format,
    const IcebergPathResolver & path_resolver,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    std::vector<IcebergPathFromMetadata> & written_paths,
    LoggerPtr log)
{
    /// Rewrite this manifest under the partition spec and the schema its files use, not the default and the current ones.
    const auto & resolved_spec = spec_resolver.resolve(group.partition_spec_id, group.schema_id);
    Manifest manifest(
        generator.generateManifestEntryName(),
        group.content_type,
        ManifestPartitioning{
            .spec_id = group.partition_spec_id,
            .spec = resolved_spec.spec,
            .columns = resolved_spec.partition_columns,
            .types = resolved_spec.partition_types},
        write_format,
        sample_block,
        /*with_partition_summary=*/ true);
    manifest.setSchema(getSchemaObjectById(metadata_object, schema_processor, group.schema_id));

    for (const auto & entry : group.entries)
    {
        /// A mismatch (corrupt or inconsistently-evolved metadata) would otherwise read past the end of the tuple.
        if (entry.partition_value.size() != resolved_spec.partition_columns.size())
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg manifest partition tuple has {} values but partition spec {} defines {} columns",
                entry.partition_value.size(),
                group.partition_spec_id,
                resolved_spec.partition_columns.size());
        manifest.addEntry(entry);
    }

    LOG_INFO(log, "Creating manifest file for partition spec {} and schema {}: {} ({} files)",
             group.partition_spec_id, group.schema_id, path_resolver.resolve(manifest.getPath()), group.entries.size());
    written_paths.push_back(manifest.getPath());
    manifest.writeToObjectStorage(object_storage, path_resolver, metadata_object, new_snapshot, context->getWriteSettings());
    return ManifestListEntry(manifest);
}

/// A manifest rewrite cannot round-trip per-file `key_metadata` (data-file encryption keys), so reject rather than silently
/// dropping it and making an encrypted table unreadable.
void checkManifestsHaveNoKeyMetadata(
    const VectorWithMemoryTracking<IcebergPathFromMetadata> & manifest_paths,
    const IcebergPathResolver & path_resolver,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    LoggerPtr log)
{
    for (const auto & manifest_path : manifest_paths)
    {
        RelativePathWithMetadata object_info(path_resolver.resolve(manifest_path));
        auto buf = createReadBuffer(object_info, object_storage, context, log);
        if (manifestHasKeyMetadata(AvroForIcebergDeserializer(std::move(buf), manifest_path, getFormatSettings(context))))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "OPTIMIZE TABLE is not supported for Iceberg tables with per-file key_metadata "
                "(encrypted data files): preserving the encryption metadata across a manifest rewrite is not implemented");
    }
}

enum class CommitOutcome : uint8_t
{
    Committed,
    /// Provably not published: the attempt's files can be removed and the operation retried.
    Conflict,
    /// The commit may or may not have been applied.
    Unknown,
};

/// The metadata file the catalog currently points at, resolved as at the start of a compaction attempt.
MetadataFileWithInfo getCatalogCurrentMetadataFile(
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const DataLakeStorageSettings & data_lake_settings,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const StorageID & table_id,
    LoggerPtr log)
{
    return getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        table_id.getTableName(),
        persistent_table_components.table_path,
        data_lake_settings,
        persistent_table_components.metadata_cache,
        context,
        log.get(),
        persistent_table_components.table_uuid,
        persistent_table_components.metadata_compression_method,
        /* ignore_metadata_pointer_overrides */ true);
}

/// Publishes `metadata_object` with `new_snapshot` as the current snapshot: through the catalog when one owns the table,
/// else as the next metadata file + version hint. Exceptions other than `ICEBERG_COMMIT_REJECTED` mean the outcome is unknown.
CommitOutcome commitCompactedMetadata(
    Poco::JSON::Object::Ptr metadata_object,
    const GeneratedMetadataFileWithInfo & metadata_info,
    FileNamesGenerator & generator,
    Poco::JSON::Object::Ptr new_snapshot,
    const IcebergPathResolver & path_resolver,
    const PersistentTableComponents & persistent_table_components,
    const String & planned_metadata_file_path,
    const String & base_catalog_metadata_location,
    ObjectStoragePtr object_storage,
    ContextPtr context,
    const DataLakeStorageSettings & data_lake_settings,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const StorageID & table_id,
    LoggerPtr log)
{
    std::string json_representation = stringifyJSON(metadata_object, 4);

    auto hint_path = generator.generateVersionHint();
    LOG_INFO(log, "Committing metadata file: {}", path_resolver.resolve(metadata_info.path));

    /// A transactional catalog is the source of truth for the current metadata; for it the storage-side
    /// version hint is irrelevant, so only write the metadata file + version hint when no such catalog owns the table.
    const bool catalog_writes_metadata_file = catalog && catalog->isTransactional();
    if (!catalog_writes_metadata_file)
    {
        /// A commit made since planning is detected before the metadata file is written for a stale base.
        if (catalog)
        {
            const auto current_metadata_file = getCatalogCurrentMetadataFile(
                persistent_table_components, object_storage, context, data_lake_settings, catalog, table_id, log);
            if (current_metadata_file.path != planned_metadata_file_path)
            {
                LOG_INFO(log, "The catalog moved past the planned metadata, retrying");
                return CommitOutcome::Conflict;
            }
        }

        switch (writeMetadataFileAndVersionHintWithOutcome(
            path_resolver,
            metadata_info,
            json_representation,
            hint_path,
            object_storage,
            context,
            data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint]))
        {
            case MetadataWriteOutcome::Written:
                break;
            case MetadataWriteOutcome::TargetExisted:
                LOG_INFO(log, "Metadata commit conflict detected");
                return CommitOutcome::Conflict;
            case MetadataWriteOutcome::WriteFailed:
                return CommitOutcome::Unknown;
        }
    }

    /// Advance the catalog pointer to the new metadata so catalog-based readers see the compacted snapshot.
    if (catalog)
    {
        auto catalog_filename = path_resolver.resolveForCatalog(metadata_info.path);
        const auto & [namespace_name, table_name] = DataLake::parseTableName(table_id.getTableName());
        bool updated = false;
        try
        {
            updated = catalog->updateMetadata(
                namespace_name, table_name, catalog_filename, base_catalog_metadata_location, new_snapshot, metadata_object);
        }
        catch (const Exception & e)
        {
            /// A definite rejection: nothing references the metadata file written for it.
            if (e.code() == ErrorCodes::ICEBERG_COMMIT_REJECTED && !catalog_writes_metadata_file)
                removeRejectedMetadataFile(path_resolver, metadata_info, object_storage);
            throw;
        }
        if (!updated)
        {
            if (!catalog_writes_metadata_file)
                removeRejectedMetadataFile(path_resolver, metadata_info, object_storage);
            LOG_INFO(log, "Metadata commit conflict detected via catalog");
            return CommitOutcome::Conflict;
        }
    }
    return CommitOutcome::Committed;
}

[[noreturn]] void throwUnknownCommitStatus(const IcebergPathResolver & path_resolver, const GeneratedMetadataFileWithInfo & metadata_info, const String & cause)
{
    throw Exception(
        ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
        "It is unknown whether the Iceberg commit of {} was applied{}{}. The files written for it are kept, "
        "`remove_orphan_files` removes them if it was not",
        path_resolver.resolve(metadata_info.path),
        cause.empty() ? "" : ": ",
        cause);
}

void removeObjectsIfExist(const std::vector<IcebergPathFromMetadata> & paths, const IcebergPathResolver & path_resolver, ObjectStoragePtr object_storage, LoggerPtr log)
{
    for (const auto & path : paths)
    {
        try
        {
            object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(path)));
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to remove {} during cleanup", path.serialize()));
        }
    }
}

}

static bool writeConsolidatedManifestFile(
    int metadata_version,
    const String & metadata_file_path,
    Poco::JSON::Object::Ptr metadata_object,
    const String & base_catalog_metadata_location,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage, ContextPtr context,
    SharedHeader sample_block_,
    const String & write_format,
    CompressionMethod compression_method,
    const DataLakeStorageSettings & data_lake_settings,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id)
{
    auto log = getLogger("IcebergManifestConsolidation");

    // Derive current snapshot info directly from the metadata file.
    const Int64 current_snapshot_id = getCurrentSnapshotId(metadata_object);
    if (current_snapshot_id < 0)
    {
        LOG_INFO(log, "No current snapshot found, skipping manifest consolidation");
        return true;
    }

    String current_manifest_list_path;

    {
        auto snapshots = metadata_object->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
            if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == current_snapshot_id)
            {
                current_manifest_list_path = getManifestListPathForWrite(snapshot);
                break;
            }
        }
    }

    if (current_manifest_list_path.empty())
    {
        LOG_INFO(log, "No current snapshot found, skipping manifest consolidation");
        return true;
    }

    LOG_INFO(log, "Writing consolidated manifest file from current snapshot {}", current_snapshot_id);

    auto current_schema_id = metadata_object->getValue<Int64>(Iceberg::f_current_schema_id);
    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(static_cast<UInt32>(i));
            break;
        }
    }

    if (!current_schema)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg metadata does not contain a schema entry matching current-schema-id {}",
            current_schema_id);

    /// Manifests that are carried forward unchanged:
    /// - delete-file manifests (only data manifests are consolidated), so deleted rows do not reappear;
    /// - data manifests the rewriter keeps as they are (see `DataManifestsRewriter::getKeptManifestPaths`).
    std::unordered_set<String> carried_forward_manifest_paths;
    /// The data manifests of the current snapshot, i.e. exactly the ones a rewrite would replace.
    ManifestFileCacheKeys data_manifests;
    for (auto & manifest_file : getManifestList(
             object_storage, persistent_table_components, context, IcebergPathFromMetadata::deserialize(current_manifest_list_path), log))
    {
        if (manifest_file.content_type == ManifestFileContentType::DELETE)
            carried_forward_manifest_paths.insert(manifest_file.manifest_file_path.serialize());
        else
            data_manifests.push_back(std::move(manifest_file));
    }

    /// Collect live data files from the current snapshot only; iterating older snapshots would resurrect deleted files.
    DataManifestsRewriter rewriter(
        metadata_object,
        persistent_table_components,
        object_storage,
        context,
        sample_block_,
        write_format,
        /// With `iceberg_insert_single_manifest_for_all_partitions`, the manifests of different partitions are merged too.
        context->getSettingsRef()[Setting::iceberg_insert_single_manifest_for_all_partitions]
            ? DataManifestsRewriter::Grouping::SpanPartitions
            : DataManifestsRewriter::Grouping::PerPartition,
        DataManifestsRewriter::UnrewritableManifests::Refuse);
    rewriter.collect(data_manifests);
    const size_t total_data_files = rewriter.getDataFilesCount();
    carried_forward_manifest_paths.insert(rewriter.getKeptManifestPaths().begin(), rewriter.getKeptManifestPaths().end());
    const size_t rewritten_data_manifests_count = data_manifests.size() - rewriter.getKeptManifestPaths().size();

    /// Not a single live data file was collected: every DATA manifest still listed by the current snapshot holds
    /// only deleted entries (e.g. every row was deleted). There is nothing to consolidate, and a rewrite would ask
    /// the Avro writer to close a manifest list that was never written to, dereferencing a null stream.
    /// This is not the "unpartitioned table" case: the grouping always carries the source spec-id and schema-id,
    /// so an unpartitioned table with live files still forms one group and is consolidated as before.
    /// Live files of a manifest whose partition spec cannot be read by the rewrite are not collected, so they do not
    /// count here: such a table is rejected below instead.
    if (total_data_files == 0 && !rewriter.hasUnsupportedPartitionValues())
    {
        LOG_INFO(log, "No live data files in the current snapshot ({} data manifests hold only deleted entries); nothing to do",
                 data_manifests.size());
        return true;
    }

    /// Data manifests already optimally consolidated (at most one per partition): rewriting cannot reduce the count, so report success.
    const size_t output_manifests_count = rewriter.getOutputManifestsCount(/* max_entries_per_manifest */ 0);
    if (output_manifests_count >= rewritten_data_manifests_count)
    {
        LOG_INFO(log, "Manifests already optimally consolidated ({} data manifests, {} groups); nothing to do",
                 rewritten_data_manifests_count, output_manifests_count);
        return true;
    }

    const auto & path_resolver = persistent_table_components.path_resolver;

    /// A manifest-only rewrite cannot round-trip per-file `key_metadata` (data-file encryption keys), so reject
    /// rather than silently dropping it and making an encrypted table unreadable. This is checked only here,
    /// past the early returns above: those leave every manifest exactly as it is, so for a table that needs no
    /// rewrite at all - in particular an emptied one, whose deleted-only manifests are never read again - there
    /// is no encryption metadata to lose and reporting success must not turn into a hard error.
    if (rewriter.hasEncryptedDataFiles())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE TABLE ... MANIFEST is not supported for Iceberg tables with per-file key_metadata "
            "(encrypted data files): preserving the encryption metadata across a manifest rewrite is not implemented");
    if (rewriter.hasUnsupportedPartitionValues())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE TABLE ... MANIFEST is not supported for Iceberg tables with partition values that cannot be written: "
            "e.g. of a nested source column");

    // Create file name generator for new metadata files
    FileNamesGenerator generator(
        path_resolver.getTableLocation(),
        /* use_uuid_in_metadata */ catalog != nullptr,
        compression_method,
        write_format);
    generator.setVersion(metadata_version + 1);

    MetadataGenerator metadata_generator(metadata_object, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);
    auto generated_metadata_info = generator.generateMetadataPathWithInfo();

    // Manifest-only rewrite: use a snapshot type that carries all total-* counters forward unchanged, since passing deltas would inflate the totals.
    auto new_snapshot = metadata_generator.generateManifestOnlySnapshot(
        generator,
        generated_metadata_info.path,
        current_snapshot_id);

    /// One manifest file per (partition spec, partition value) group.
    DataManifestsRewriter::Result rewritten;
    Iceberg::Snapshot snapshot(metadata_object, new_snapshot.snapshot, new_snapshot.manifest_list_path);

    const bool write_statistics = shouldWriteIcebergTableStatisticsNdv(context, catalog);
    std::optional<String> statistics_file_path;

    /// Cleanup for both commit conflict and exceptions; paths are tracked before writeObject so partially-created objects are removed (removeObjectIfExists tolerates missing objects).
    auto cleanup = [&]()
    {
        removeObjectsIfExist(rewritten.paths, path_resolver, object_storage, log);
        removeObjectsIfExist({new_snapshot.manifest_list_path}, path_resolver, object_storage, log);
        if (statistics_file_path)
        {
            try
            {
                object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to remove orphaned statistics file during cleanup");
            }
        }
    };

    try
    {
        rewriter.write(generator, new_snapshot.snapshot, /* max_entries_per_manifest */ 0, rewritten);
        for (const auto & manifest : rewritten.manifests)
            snapshot.addManifest(manifest);

        // Create manifest list pointing to all consolidated manifest files
        LOG_INFO(log, "Creating manifest list with {} consolidated manifest(s): {}",
                 rewritten.paths.size(), path_resolver.resolve(new_snapshot.manifest_list_path));

        snapshot.carryOverParentManifests(carried_forward_manifest_paths);
        snapshot.writeManifestListToObjectStorage(object_storage, path_resolver, context);

        /// A manifest-only rewrite keeps every row.
        if (write_statistics)
            statistics_file_path = writeIcebergTableStatisticsNdv(
                /*column_sketches=*/ nullptr, /*union_with_parent=*/ true, metadata_object, new_snapshot.snapshot, generator,
                path_resolver, object_storage, context);
    }
    catch (...)
    {
        cleanup();
        throw;
    }

    CommitOutcome outcome = CommitOutcome::Unknown;
    try
    {
        outcome = commitCompactedMetadata(
            metadata_object,
            generated_metadata_info,
            generator,
            new_snapshot.snapshot,
            path_resolver,
            persistent_table_components,
            metadata_file_path,
            base_catalog_metadata_location,
            object_storage,
            context,
            data_lake_settings,
            catalog,
            table_id,
            log);
    }
    catch (const Exception & e)
    {
        /// Thrown before anything was written, or a definite rejection.
        if (e.code() == ErrorCodes::UNSUPPORTED_METHOD || e.code() == ErrorCodes::ICEBERG_COMMIT_REJECTED)
        {
            cleanup();
            throw;
        }
        throwUnknownCommitStatus(path_resolver, generated_metadata_info, getCurrentExceptionMessage(false));
    }
    catch (...)
    {
        throwUnknownCommitStatus(path_resolver, generated_metadata_info, getCurrentExceptionMessage(false));
    }

    switch (outcome)
    {
        case CommitOutcome::Committed:
            break;
        case CommitOutcome::Conflict:
            LOG_INFO(log, "Cleaning up the files of the conflicting commit");
            cleanup();
            return false;
        case CommitOutcome::Unknown:
            throwUnknownCommitStatus(path_resolver, generated_metadata_info, "");
    }

    LOG_INFO(log, "Successfully created {} consolidated manifest file(s) covering {} data files",
             rewritten.paths.size(), total_data_files);
    return true;
}

void compactIcebergManifests(
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage_,
    const DataLakeStorageSettings & data_lake_settings,
    SharedHeader sample_block_,
    ContextPtr context_,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id)
{
    auto log = getLogger("IcebergManifestCompaction");
    LOG_INFO(log, "Starting manifest-only compaction for Iceberg table");

    const size_t min_count_to_compact = context_->getSettingsRef()[DB::Setting::iceberg_manifest_min_count_to_compact];

    for (size_t attempt = 0; attempt < MAX_COMPACTION_RETRIES; ++attempt)
    {
        if (attempt > 0)
            LOG_INFO(log, "Retrying manifest compaction (attempt {}/{})", attempt + 1, MAX_COMPACTION_RETRIES);

        const auto [metadata_version, metadata_file_path, compression_method, base_catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
            object_storage_,
            catalog,
            table_id.getTableName(),
            persistent_table_components.table_path,
            data_lake_settings,
            persistent_table_components.metadata_cache,
            context_,
            log.get(),
            persistent_table_components.table_uuid,
            persistent_table_components.metadata_compression_method,
            /* ignore_metadata_pointer_overrides */ true);

        auto metadata_object = deepCopy(getMetadataJSONObject(
            metadata_file_path,
            object_storage_,
            persistent_table_components.metadata_cache,
            context_,
            log,
            persistent_table_components.table_uuid));

        /// Validate the format version on the freshly-fetched metadata (before the threshold early-return), since the table may have been upgraded to v3 by another writer after this table object was created.
        const Int32 format_version = metadata_object->getValue<Int32>(Iceberg::f_format_version);
        if (format_version < 2)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "OPTIMIZE TABLE ... MANIFEST is supported only for Iceberg format_version 2.");
        if (format_version >= 3)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "OPTIMIZE TABLE ... MANIFEST is not yet supported for Iceberg format-version 3: "
                "row-lineage 'first_row_id' round-trip is not implemented");
        persistent_table_components.schema_processor->registerMetadata(metadata_object);

        /// Cheap pre-check: read just the current manifest list to decide whether the table is above the configured threshold.
        if (!isCurrentManifestListAboveThreshold(
                metadata_object, persistent_table_components, object_storage_, context_, min_count_to_compact))
        {
            LOG_INFO(log, "Manifest compaction is not needed (manifest list is within threshold {})",
                     min_count_to_compact);
            return;
        }

        if (writeConsolidatedManifestFile(
                metadata_version,
                metadata_file_path,
                metadata_object,
                base_catalog_metadata_location,
                persistent_table_components,
                object_storage_,
                context_,
                sample_block_,
                write_format,
                getCodecOfNextMetadataFile(compression_method, persistent_table_components),
                data_lake_settings,
                catalog,
                table_id))
        {
            // Invalidate metadata cache so the next reader picks up the new state
            if (persistent_table_components.metadata_cache)
            {
                persistent_table_components.metadata_cache->remove(persistent_table_components.table_path);
                if (persistent_table_components.table_uuid)
                    persistent_table_components.metadata_cache->remove(*persistent_table_components.table_uuid);
            }
            LOG_INFO(log, "Successfully compacted manifest list");
            return;
        }
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest compaction failed to commit after {} attempts",
                MAX_COMPACTION_RETRIES);
}

namespace
{

/// A data file rewritten with its position deletes applied; `path` is empty when no row survived.
struct RewrittenDataFile
{
    IcebergPathFromMetadata path;
    UInt64 rows = 0;
    UInt64 bytes = 0;
    DataFileStatisticsPtr statistics;
};

void applyActions(const ExpressionActions & actions, Chunk & chunk, const Block & input_header, const Block & output_header)
{
    auto block = input_header.cloneWithColumns(chunk.detachColumns());
    actions.execute(block);
    Columns columns;
    columns.reserve(output_header.columns());
    for (const auto & column : output_header)
        columns.push_back(block.getByName(column.name).column->convertToFullColumnIfConst());
    chunk.setColumns(std::move(columns), block.rows());
}

/// Reads `source` exactly as SELECT does - in the schema it was written with, identity-partition columns from the manifest, then its
/// position deletes, then the transformation to the current schema - and writes the surviving rows into one new data file.
RewrittenDataFile rewriteDataFile(
    const IcebergDataObjectInfoPtr & source,
    Int32 current_schema_id,
    Poco::JSON::Array::Ptr current_schema_fields,
    SharedHeader current_header,
    const IcebergNameMappingPtr & name_mapping,
    FileNamesGenerator & generator,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context,
    const String & write_format,
    IcebergColumnSketches * column_sketches,
    LoggerPtr log)
{
    auto & schema_processor = *persistent_table_components.schema_processor;
    const Int32 source_schema_id = source->info.underlying_format_read_schema_id;

    Block source_header;
    for (const auto & [name, type] : *schema_processor.getClickHouseTableSchemaById(source_schema_id))
        source_header.insert({type->createColumn(), type, name});
    auto shared_source_header = std::make_shared<const Block>(source_header);

    ExpressionActionsPtr identity_partition_actions;
    if (auto dag = buildIdentityPartitionColumnsDag(source_header, source->info.identity_partition_columns))
        identity_partition_actions = std::make_shared<ExpressionActions>(std::move(*dag));

    /// The Iceberg timestamps are UTC instants, also in ORC files.
    FormatSettings iceberg_format_settings = format_settings ? *format_settings : getFormatSettings(context);
    Iceberg::useUTCForORCTimestamps(iceberg_format_settings);
    const bool write_orc = Poco::toUpper(write_format) == "ORC";

    auto parser_shared_resources = std::make_shared<FormatParserSharedResources>(context->getSettingsRef(), /*num_streams_=*/1);
    auto delete_transform = std::make_shared<IcebergBitmapPositionDeleteTransform>(
        shared_source_header,
        source,
        object_storage,
        persistent_table_components.path_resolver,
        iceberg_format_settings,
        parser_shared_resources,
        context);

    ExpressionActionsPtr schema_actions;
    if (source_schema_id != current_schema_id)
    {
        /// Compaction supports only format version 2, and Iceberg allows this promotion since version 3.
        const auto source_types = IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(
            schema_processor.getIcebergTableSchemaById(source_schema_id)->getArray(f_fields));
        for (const auto & [field_id, type] : IcebergSchemaProcessor::collectIcebergPrimitiveTypesById(current_schema_fields))
        {
            const auto source_type = source_types.find(field_id);
            if (source_type != source_types.end() && source_type->second == f_date && (type == f_timestamp || type == f_timestamp_ns))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Cannot rewrite data file '{}': field {} has type {} in its schema {} and type {} in the current schema {}. "
                    "Iceberg allows this promotion since format version 3",
                    source->getPath(),
                    field_id,
                    source_type->second,
                    source_schema_id,
                    type,
                    current_schema_id);
        }

        if (auto dag = schema_processor.getSchemaTransformationDagByIds(source_schema_id, current_schema_id))
            schema_actions = std::make_shared<ExpressionActions>(dag->clone());
    }
    if (schema_actions)
    {
        /// A column that became required keeps its nullable type here, and the writer does not check the types.
        for (const auto & column : *current_header)
        {
            const auto & transformed_type = schema_actions->getSampleBlock().getByName(column.name).type;
            if (!transformed_type->equals(*column.type))
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Cannot rewrite data file '{}': column {} has type {} in its schema {}, which cannot be promoted to type {} in the current schema {}",
                    source->getPath(),
                    column.name,
                    transformed_type->getName(),
                    source_schema_id,
                    column.type->getName(),
                    current_schema_id);
        }
    }

    const String source_format = source->getFileFormat().value_or(write_format);
    RelativePathWithMetadata relative_path(source->getPath());
    auto read_settings = context->getReadSettings();
    read_settings.remote_fs_settings.random_access = FormatFactory::instance().checkIfFormatIsRandomAccessInput(source_format, context);
    auto read_buffer = createReadBuffer(relative_path, object_storage, context, log, read_settings);

    FormatSettings read_format_settings = iceberg_format_settings;
    /// The output keeps the source's row order, so it can keep its `sort_order_id`.
    read_format_settings.parquet.preserve_order = true;
    auto column_mapper = getColumnMapperOfDataFile(source->info, schema_processor);
    if (column_mapper)
        column_mapper->setIcebergNameMapping(name_mapping);
    auto input_format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, context, std::move(column_mapper), nullptr, nullptr);
    input_format_filter_info->need_row_numbers = true;
    auto input_format = FormatFactory::instance().getInput(
        source_format,
        *read_buffer,
        source_header,
        context,
        8192,
        read_format_settings,
        parser_shared_resources,
        input_format_filter_info,
        object_storage->isRemote(),
        chooseCompressionMethod(source->getPath(), "auto"),
        false);

    /// Declared before `writer`, which refers to it.
    DataFileUploads data_file_uploads(/*max_files_in_upload_=*/ 0);
    MultipleFileWriter writer(
        std::numeric_limits<UInt64>::max(),
        std::numeric_limits<UInt64>::max(),
        current_schema_fields,
        generator,
        data_file_uploads,
        std::make_shared<const IcebergPathResolver>(persistent_table_components.path_resolver),
        object_storage,
        context,
        format_settings,
        write_format,
        current_header);

    RewrittenDataFile result;
    try
    {
        while (auto chunk = input_format->read())
        {
            if (identity_partition_actions)
                applyActions(*identity_partition_actions, chunk, source_header, source_header);
            delete_transform->transform(chunk);
            if (schema_actions)
                applyActions(*schema_actions, chunk, source_header, *current_header);
            if (chunk.getNumRows() == 0)
                continue;
            /// The bounds must describe the stored values.
            if (write_orc)
                ORC::replaceTimestampsStoredAsEpoch(chunk);
            if (column_sketches)
                column_sketches->update(chunk.getColumns());
            writer.consume(chunk);
            result.rows += chunk.getNumRows();
        }

        if (writer.getDataFiles().empty())
            return result;

        writer.finalize();
        data_file_uploads.finalize();
        writer.release();

        result.path = writer.getDataFiles().front();
        result.bytes = writer.getDataFileByteCounts().front();
        /// Some storage backends (e.g. Azure) don't track bytes in the write buffer; query the object size.
        if (result.bytes == 0)
            result.bytes = object_storage->getObjectMetadata(persistent_table_components.path_resolver.resolve(result.path), /*with_tags=*/false).size_bytes;
        result.statistics = writer.getPerFileStatistics().front();
    }
    catch (...)
    {
        writer.cancel();
        data_file_uploads.cancel();
        try
        {
            writer.clearAllDataFiles();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove the partially rewritten data file");
        }
        throw;
    }
    return result;
}

}

void compactIcebergTable(
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id)
{
    auto log = getLogger("IcebergCompaction");
    const auto & path_resolver = persistent_table_components.path_resolver;
    auto & schema_processor = *persistent_table_components.schema_processor;

    /// Rewritten files are reused by later attempts; keyed by the source path, its applied deletes and the target schema.
    using RewriteKey = std::tuple<String, VectorWithMemoryTracking<String>, Int32>;
    MapWithMemoryTracking<RewriteKey, RewrittenDataFile> rewritten_files;
    /// The table property with the name mapping that `rewritten_files` were read through.
    String rewritten_files_name_mapping;
    /// The manifests and the manifest list of the current attempt.
    std::vector<IcebergPathFromMetadata> attempt_files;
    /// The statistics file of the current attempt, a storage path.
    std::optional<String> statistics_file_path;
    bool committed = false;
    bool commit_status_unknown = false;

    auto remove_statistics_file = [&]()
    {
        if (!statistics_file_path)
            return;
        try
        {
            object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove orphaned statistics file during cleanup");
        }
        statistics_file_path.reset();
    };

    auto remove_rewritten_files = [&](const SetWithMemoryTracking<RewriteKey> & keep_keys)
    {
        for (auto it = rewritten_files.begin(); it != rewritten_files.end();)
        {
            if (keep_keys.contains(it->first))
            {
                ++it;
                continue;
            }
            if (!it->second.path.empty())
                removeObjectsIfExist({it->second.path}, path_resolver, object_storage, log);
            it = rewritten_files.erase(it);
        }
    };

    try
    {
        for (size_t attempt = 0; attempt < MAX_COMPACTION_RETRIES; ++attempt)
        {
            if (attempt > 0)
                LOG_INFO(log, "Retrying data compaction (attempt {}/{})", attempt + 1, MAX_COMPACTION_RETRIES);

            const auto [metadata_version, metadata_file_path, compression_method, base_catalog_metadata_location]
                = getLatestMetadataFileAndVersionWithCatalog(
                object_storage,
                catalog,
                table_id.getTableName(),
                persistent_table_components.table_path,
                data_lake_settings,
                persistent_table_components.metadata_cache,
                context,
                log.get(),
                persistent_table_components.table_uuid,
                persistent_table_components.metadata_compression_method,
                /* ignore_metadata_pointer_overrides */ true);

            auto metadata_object = deepCopy(getMetadataJSONObject(
                metadata_file_path,
                object_storage,
                persistent_table_components.metadata_cache,
                context,
                log,
                persistent_table_components.table_uuid));

            if (metadata_object->getValue<Int32>(Iceberg::f_format_version) != 2)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Compaction is supported only for format_version 2.");

            /// Without the snapshot -> schema bindings an entry would fall back to its manifest's schema header.
            schema_processor.registerMetadata(metadata_object);

            const Int64 current_snapshot_id = getCurrentSnapshotId(metadata_object);
            Poco::JSON::Object::Ptr current_snapshot;
            if (current_snapshot_id >= 0)
            {
                auto snapshots = metadata_object->getArray(Iceberg::f_snapshots);
                for (UInt32 i = 0; snapshots && i < snapshots->size(); ++i)
                    if (snapshots->getObject(i)->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == current_snapshot_id)
                        current_snapshot = snapshots->getObject(i);
            }
            if (!current_snapshot)
            {
                LOG_INFO(log, "No current snapshot found, nothing to compact");
                remove_rewritten_files({});
                return;
            }

            const Int32 current_schema_id = metadata_object->getValue<Int32>(Iceberg::f_current_schema_id);
            auto current_manifest_list = getManifestList(
                object_storage,
                persistent_table_components,
                context,
                IcebergPathFromMetadata::deserialize(getManifestListPathForWrite(current_snapshot)),
                log);

            const auto partition_specs = Iceberg::tryGetPartitionSpecs(metadata_object);
            const auto name_mapping = Iceberg::getNameMapping(metadata_object);
            const String name_mapping_property = name_mapping
                ? metadata_object->getObject(Iceberg::f_properties)->getValue<String>(Iceberg::f_name_mapping_default)
                : String{};
            /// Another writer can change the mapping without adding a schema.
            if (name_mapping_property != rewritten_files_name_mapping)
            {
                remove_rewritten_files({});
                rewritten_files_name_mapping = name_mapping_property;
            }

            /// Totals are recomputed from the live entries: the stored ones may be inexact.
            SnapshotSummaryTotals totals;
            VectorWithMemoryTracking<std::pair<ManifestFileCacheKey, std::vector<ProcessedManifestFileEntryPtr>>> data_manifests;
            std::vector<ProcessedManifestFileEntryPtr> position_deletes;
            UnorderedSetWithMemoryTracking<String> seen_position_deletes;
            VectorWithMemoryTracking<std::pair<ManifestFileCacheKey, ProcessedManifestFileEntryPtr>> position_delete_entries;
            for (const auto & manifest_file : current_manifest_list)
            {
                auto files_handle = getManifestFileEntriesHandle(
                    object_storage,
                    persistent_table_components,
                    context,
                    log,
                    manifest_file,
                    current_schema_id,
                    metadata_object->getValue<Int32>(Iceberg::f_format_version),
                    partition_specs);
                if (manifest_file.content_type == ManifestFileContentType::DELETE)
                {
                    if (const auto & equality_deletes = files_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE);
                        !equality_deletes.empty())
                        throw Exception(
                            ErrorCodes::NOT_IMPLEMENTED,
                            "Iceberg compaction does not support equality deletes, but the table has a live equality delete file {}. "
                            "The table is left unchanged.",
                            equality_deletes.front()->parsed_entry->file_path_key.serialize());
                    for (const auto & delete_file : files_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE))
                    {
                        if (delete_file->parsed_entry->isDeletionVector())
                            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Compaction of Iceberg tables with deletion vectors is not supported");
                        position_delete_entries.emplace_back(manifest_file, delete_file);
                        if (!seen_position_deletes.insert(path_resolver.storageIdentity(delete_file->parsed_entry->file_path_key)).second)
                            continue;
                        checkFileMetrics(*delete_file->parsed_entry);
                        position_deletes.push_back(delete_file);
                        totals.delete_files += 1;
                        totals.position_deletes += static_cast<UInt64>(delete_file->parsed_entry->record_count);
                        totals.files_size += static_cast<UInt64>(delete_file->parsed_entry->file_size_in_bytes);
                    }
                    continue;
                }

                const auto & data_files = files_handle.getFilesWithoutDeleted(FileContentType::DATA);
                for (const auto & data_file : data_files)
                {
                    checkFileMetrics(*data_file->parsed_entry);
                    totals.data_files += 1;
                    totals.records += static_cast<UInt64>(data_file->parsed_entry->record_count);
                    totals.files_size += static_cast<UInt64>(data_file->parsed_entry->file_size_in_bytes);
                }
                data_manifests.emplace_back(manifest_file, data_files);
            }

            if (position_deletes.empty())
            {
                LOG_INFO(log, "The current snapshot has no position deletes, nothing to compact");
                remove_rewritten_files({});
                return;
            }

            /// "Source" = a live data file at least one position delete applies to, by the rule SELECT applies them with.
            std::sort(position_deletes.begin(), position_deletes.end());
            VectorWithMemoryTracking<std::pair<PositionDeleteMatchKey, PositionDeleteMatchKey>> position_delete_bound_keys;
            position_delete_bound_keys.reserve(position_deletes.size());
            for (const auto & position_delete : position_deletes)
            {
                const auto & lower = position_delete->parsed_entry->lower_reference_data_file_path;
                const auto & upper = position_delete->parsed_entry->upper_reference_data_file_path;
                position_delete_bound_keys.emplace_back(
                    lower ? path_resolver.positionDeleteMatchKey(*lower) : PositionDeleteMatchKey{},
                    upper ? path_resolver.positionDeleteMatchKey(*upper) : PositionDeleteMatchKey{});
            }
            UnorderedMapWithMemoryTracking<String, IcebergDataObjectInfoPtr> sources;
            UnorderedMapWithMemoryTracking<String, RewriteKey> source_reuse_keys;
            UnorderedSetWithMemoryTracking<String> changed_partitions;
            for (const auto & [manifest_file, data_files] : data_manifests)
            {
                for (const auto & data_file : data_files)
                {
                    const auto & data_file_path = data_file->parsed_entry->file_path_key;
                    if (sources.contains(data_file_path.serialize()))
                        continue;

                    IcebergDataObjectInfoPtr source;
                    VectorWithMemoryTracking<String> applied_deletes;
                    const auto data_file_key = path_resolver.positionDeleteMatchKey(data_file_path);
                    for (const auto & position_delete : defineDeletesSpan(data_file, position_deletes, /* is_equality_delete */ false, log))
                    {
                        const auto & [lower_key, upper_key] = position_delete_bound_keys[static_cast<size_t>(&position_delete - position_deletes.data())];
                        const auto scope = path_resolver.matchPositionDeleteBounds(
                            position_delete->parsed_entry->lower_reference_data_file_path,
                            lower_key,
                            position_delete->parsed_entry->upper_reference_data_file_path,
                            upper_key,
                            data_file_path,
                            data_file_key);
                        if (scope == PositionDeleteScope::None)
                            continue;
                        /// Compaction reads the data files under the current schema, which the ORC and Avro readers resolve by name, not by field id.
                        const auto & data_file_format = data_file->parsed_entry->file_format;
                        const auto & delete_file_format = position_delete->parsed_entry->file_format;
                        if (Poco::toUpper(data_file_format) != "PARQUET" || Poco::toUpper(delete_file_format) != "PARQUET")
                            throw Exception(
                                ErrorCodes::NOT_IMPLEMENTED,
                                "Compaction of Iceberg tables with position deletes is supported only for data and delete files of Parquet format, "
                                "but got a data file of format {} with a delete file of format {}",
                                data_file_format,
                                delete_file_format);
                        if (!source)
                            source = std::make_shared<IcebergDataObjectInfo>(
                                data_file,
                                path_resolver.resolve(data_file_path),
                                current_schema_id,
                                getIdentityPartitionColumnValues(*data_file, schema_processor));
                        source->addPositionDeleteFile(
                            position_delete,
                            path_resolver.resolve(position_delete->parsed_entry->file_path_key),
                            scope == PositionDeleteScope::ThisFile);
                        applied_deletes.push_back(position_delete->parsed_entry->file_path_key.serialize());
                    }
                    if (!source)
                        continue;

                    std::sort(applied_deletes.begin(), applied_deletes.end());
                    source_reuse_keys.emplace(
                        data_file_path.serialize(), RewriteKey{data_file_path.serialize(), std::move(applied_deletes), current_schema_id});
                    sources.emplace(data_file_path.serialize(), std::move(source));

                    String partition_key = std::to_string(manifest_file.partition_spec_id);
                    FieldVisitorDump dump_visitor;
                    for (const auto & value : data_file->normalized_partition_key_value)
                        partition_key += "|" + applyVisitor(dump_visitor, value);
                    changed_partitions.insert(std::move(partition_key));
                }
            }

            VectorWithMemoryTracking<IcebergPathFromMetadata> affected_manifest_paths;
            for (const auto & [manifest_file, data_files] : data_manifests)
            {
                if (std::none_of(data_files.begin(), data_files.end(),
                        [&](const auto & data_file) { return sources.contains(data_file->parsed_entry->file_path_key.serialize()); }))
                    continue;
                if (std::any_of(data_files.begin(), data_files.end(),
                        [](const auto & data_file)
                        { return IcebergSchemaProcessor::isSchemaIdWithoutExternalIdentity(data_file->resolved_schema_id); }))
                    throw Exception(
                        ErrorCodes::NOT_IMPLEMENTED,
                        "Compaction would require rewriting manifest '{}', but it has a schema without `schema-id` that is not a schema "
                        "of the table metadata, so it cannot be rewritten. The table is left unchanged.",
                        manifest_file.manifest_file_path.serialize());
                affected_manifest_paths.push_back(manifest_file.manifest_file_path);
            }
            checkManifestsHaveNoKeyMetadata(affected_manifest_paths, path_resolver, object_storage, context, log);

            SetWithMemoryTracking<RewriteKey> planned_reuse_keys;
            for (const auto & [_, reuse_key] : source_reuse_keys)
                planned_reuse_keys.insert(reuse_key);
            remove_rewritten_files(planned_reuse_keys);

            const bool write_statistics = shouldWriteIcebergTableStatisticsNdv(context, catalog);

            FileNamesGenerator generator(
                path_resolver.getTableLocation(),
                /* use_uuid_in_metadata */ catalog != nullptr,
                getCodecOfNextMetadataFile(compression_method, persistent_table_components),
                write_format);
            generator.setVersion(metadata_version + 1);
            if (metadata_object->has(Iceberg::f_properties))
            {
                auto properties = metadata_object->getObject(Iceberg::f_properties);
                if (properties && properties->has("write.data.path"))
                    generator.setDataLocation(properties->getValue<String>("write.data.path"));
            }

            Poco::JSON::Object::Ptr current_schema;
            {
                auto schemas = metadata_object->getArray(Iceberg::f_schemas);
                for (UInt32 i = 0; i < schemas->size(); ++i)
                    if (schemas->getObject(i)->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
                        current_schema = schemas->getObject(i);
            }
            if (!current_schema)
                throw Exception(
                    ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                    "Iceberg metadata does not contain a schema entry matching current-schema-id {}",
                    current_schema_id);

            /// Throws when `default-spec-id` matches no partition spec.
            Iceberg::getDefaultPartitionSpec(metadata_object);

            Block current_header_block;
            for (const auto & [name, type] : *schema_processor.getClickHouseTableSchemaById(current_schema_id))
                current_header_block.insert({type->createColumn(), type, name});
            auto current_header = std::make_shared<const Block>(std::move(current_header_block));

            SnapshotSummaryUpdateReplace update;
            update.num_partitions = changed_partitions.size();
            update.removed_delete_files = position_deletes.size();
            update.removed_position_delete_files = position_deletes.size();
            update.removed_position_deletes = totals.position_deletes;
            for (const auto & position_delete : position_deletes)
                update.removed_files_size += static_cast<UInt64>(position_delete->parsed_entry->file_size_in_bytes);

            /// Exact sketches need the rows of every live data file, so only an attempt that rewrites all of them builds them.
            std::optional<IcebergColumnSketches> column_sketches;
            if (write_statistics && sources.size() == totals.data_files)
                column_sketches.emplace(*current_header, current_schema->getArray(Iceberg::f_fields));

            for (const auto & [source_path, source] : sources)
            {
                const auto & reuse_key = source_reuse_keys.at(source_path);
                /// A file rewritten by an earlier attempt is not read again.
                if (rewritten_files.contains(reuse_key))
                    column_sketches.reset();
                else
                {
                    /// The entry is added first: once the file is written, nothing may throw before the cleanup knows its path.
                    auto & new_file = rewritten_files[reuse_key];
                    new_file = rewriteDataFile(
                        source,
                        current_schema_id,
                        current_schema->getArray(Iceberg::f_fields),
                        current_header,
                        name_mapping,
                        generator,
                        persistent_table_components,
                        object_storage,
                        format_settings,
                        context,
                        write_format,
                        column_sketches ? &*column_sketches : nullptr,
                        log);
                }
                const auto & rewritten = rewritten_files.at(reuse_key);
                update.deleted_data_files += 1;
                update.removed_records += static_cast<UInt64>(source->info.record_count.value_or(0));
                update.removed_files_size += static_cast<UInt64>(source->info.file_size_in_bytes.value_or(0));
                if (rewritten.path.empty())
                    continue;
                update.added_files += 1;
                update.added_records += rewritten.rows;
                update.added_files_size += rewritten.bytes;
            }

            /// Of the parent's extra summary fields only the refresh cursor is carried forward; the others describe the parent's own write.
            SnapshotSummaryExtraFields extra_fields;
            if (current_snapshot->has(Iceberg::f_summary))
            {
                auto parent_summary = SnapshotSummary::fromJSON(
                    *current_snapshot->getObject(Iceberg::f_summary), /*with_extra_fields=*/true, /*require_totals=*/false);
                if (!parent_summary)
                    throw Exception(
                        ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                        "Cannot use summary of parent snapshot {} for compaction: {}",
                        current_snapshot_id,
                        parent_summary.error());
                const auto & parent_extra_fields = parent_summary->getExtraFields();
                if (auto it = parent_extra_fields.find(Iceberg::f_refresh_cursor); it != parent_extra_fields.end())
                    extra_fields.insert(*it);
            }
            SnapshotSummary summary(update, totals, std::move(extra_fields));

            MetadataGenerator metadata_generator(metadata_object, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);
            auto metadata_info = generator.generateMetadataPathWithInfo();
            auto new_snapshot = metadata_generator.generateNextMetadata(
                generator,
                metadata_info.path,
                current_snapshot_id,
                update.added_files,
                update.added_records,
                update.added_files_size,
                update.num_partitions,
                /*added_delete_files=*/0,
                /*num_deleted_rows=*/0,
                /*user_defined_snapshot_id=*/std::nullopt,
                /*user_defined_timestamp=*/std::nullopt,
                MetadataGenerator::SnapshotOperation::Replace,
                /*refresh_cursor=*/std::nullopt,
                /*removals=*/{},
                summary);

            /// Every delete manifest is dropped: each live position delete is fully applied once all the data files it can
            /// apply to are rewritten. Replaced files are kept as DELETED entries: writers validate concurrent commits against them.
            std::unordered_set<String> carry_forward_manifest_paths;
            ManifestFilesGroups existing_groups;
            ManifestFilesGroups added_groups;
            ManifestFilesGroups deleted_delete_file_groups;
            for (const auto & [manifest_file, delete_file] : position_delete_entries)
                addExistingFile(deleted_delete_file_groups, manifest_file, *delete_file, /*deleted=*/true);
            for (auto & [_, group] : deleted_delete_file_groups)
                group.content_type = Iceberg::FileContentType::POSITION_DELETE;
            /// Reading in order trusts the sort order of a file by its schema, bounds and field ids, which a rewritten file gets anew.
            /// A type promotion keeps the order of every transform but `truncate` of an `int`.
            const Int32 default_sort_order_id = metadata_object->getValue<Int32>(Iceberg::f_default_sort_order_id);
            const auto truncate_over_long_source_ids = Iceberg::getSourceIdsOfTruncateOverLong(metadata_object, current_schema);
            for (const auto & [manifest_file, data_files] : data_manifests)
            {
                /// Only the snapshot that deleted the files has to list them.
                if (data_files.empty())
                    continue;
                const bool affected = std::any_of(data_files.begin(), data_files.end(),
                    [&](const auto & data_file) { return sources.contains(data_file->parsed_entry->file_path_key.serialize()); });
                if (!affected)
                {
                    carry_forward_manifest_paths.insert(manifest_file.manifest_file_path.serialize());
                    continue;
                }
                for (const auto & data_file : data_files)
                {
                    const auto source_path = data_file->parsed_entry->file_path_key.serialize();
                    if (!sources.contains(source_path))
                    {
                        addExistingFile(existing_groups, manifest_file, *data_file);
                        continue;
                    }
                    addExistingFile(existing_groups, manifest_file, *data_file, /*deleted=*/true);
                    const auto & rewritten = rewritten_files.at(source_reuse_keys.at(source_path));
                    if (rewritten.path.empty())
                        continue;
                    auto & group = getManifestFilesGroup(added_groups, manifest_file.partition_spec_id, current_schema_id, data_file->normalized_partition_key_value);
                    if (!group.seen_file_paths.insert(rewritten.path).second)
                        continue;
                    const bool keeps_sort_order = data_file->parsed_entry->sort_order_id == default_sort_order_id
                        && !data_file->matched_by_unconfirmed_names
                        && Iceberg::hasLongBounds(*data_file->parsed_entry, truncate_over_long_source_ids);
                    group.entries.push_back(Iceberg::ManifestEntry{
                        .path = rewritten.path,
                        .record_count = rewritten.rows,
                        .file_size_in_bytes = rewritten.bytes,
                        .partition_value = data_file->normalized_partition_key_value,
                        .sort_order_id = keeps_sort_order ? data_file->parsed_entry->sort_order_id : std::nullopt,
                        .statistics = rewritten.statistics.get()});
                }
            }

            PartitionSpecResolver spec_resolver(metadata_object, persistent_table_components.schema_processor, context);
            Iceberg::Snapshot snapshot(metadata_object, new_snapshot.snapshot, new_snapshot.manifest_list_path);
            for (const auto * groups : {&added_groups, &existing_groups, &deleted_delete_file_groups})
                for (const auto & [_, group] : *groups)
                    snapshot.addManifest(writeManifestFilesGroup(
                        group,
                        spec_resolver,
                        schema_processor,
                        metadata_object,
                        new_snapshot.snapshot,
                        generator,
                        current_header,
                        write_format,
                        path_resolver,
                        object_storage,
                        context,
                        attempt_files,
                        log));

            attempt_files.push_back(new_snapshot.manifest_list_path);
            snapshot.carryOverParentManifests(carry_forward_manifest_paths);
            snapshot.writeManifestListToObjectStorage(object_storage, path_resolver, context);

            /// Without the sketches of every row, the parent's sketches are kept, as for a DELETE: applying position deletes only removes rows.
            if (write_statistics)
                statistics_file_path = writeIcebergTableStatisticsNdv(
                    column_sketches ? &*column_sketches : nullptr, /*union_with_parent=*/ !column_sketches, metadata_object,
                    new_snapshot.snapshot, generator, path_resolver, object_storage, context);

            FailPointInjection::pauseFailPoint(FailPoints::iceberg_compaction_pause_before_metadata_commit);

            CommitOutcome outcome = CommitOutcome::Unknown;
            try
            {
                outcome = commitCompactedMetadata(
                    metadata_object,
                    metadata_info,
                    generator,
                    new_snapshot.snapshot,
                    path_resolver,
                    persistent_table_components,
                    metadata_file_path,
                    base_catalog_metadata_location,
                    object_storage,
                    context,
                    data_lake_settings,
                    catalog,
                    table_id,
                    log);
            }
            catch (const Exception & e)
            {
                /// Thrown before anything was written, or a definite rejection.
                if (e.code() == ErrorCodes::UNSUPPORTED_METHOD || e.code() == ErrorCodes::ICEBERG_COMMIT_REJECTED)
                    throw;
                commit_status_unknown = true;
                throwUnknownCommitStatus(path_resolver, metadata_info, getCurrentExceptionMessage(false));
            }
            catch (...)
            {
                commit_status_unknown = true;
                throwUnknownCommitStatus(path_resolver, metadata_info, getCurrentExceptionMessage(false));
            }

            switch (outcome)
            {
                case CommitOutcome::Committed:
                    committed = true;
                    persistent_table_components.invalidateMetadataCache();
                    LOG_INFO(
                        log,
                        "Compacted {} data files with {} position delete files into {} data files",
                        update.deleted_data_files,
                        update.removed_delete_files,
                        update.added_files);
                    return;
                case CommitOutcome::Conflict:
                    removeObjectsIfExist(attempt_files, path_resolver, object_storage, log);
                    attempt_files.clear();
                    remove_statistics_file();
                    continue;
                case CommitOutcome::Unknown:
                    commit_status_unknown = true;
                    throwUnknownCommitStatus(path_resolver, metadata_info, "");
            }
        }

        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Too many unsuccessful retries to commit Iceberg data compaction");
    }
    catch (...)
    {
        if (!committed && !commit_status_unknown)
        {
            removeObjectsIfExist(attempt_files, path_resolver, object_storage, log);
            remove_statistics_file();
            remove_rewritten_files({});
        }
        throw;
    }
}

}

#endif
