#include "config.h"
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
#if USE_AVRO

#include <chrono>
#include <unordered_set>

#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/SourceFromSingleChunk.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExecuteCommandArgs.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/RemoveOrphanFilesExecute.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotFilesTraversal.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace Setting
{
extern const SettingsUInt64 iceberg_orphan_files_older_than_seconds;
extern const SettingsUInt64 iceberg_orphan_files_min_retention_seconds;
}

namespace Iceberg
{

struct RemoveOrphanFilesParams
{
    std::optional<time_t> older_than;
    std::optional<String> location;
    bool dry_run = false;
};

struct RemoveOrphanFilesResult
{
    Int64 deleted_data_files_count = 0;
    Int64 deleted_position_delete_files_count = 0;
    Int64 deleted_equality_delete_files_count = 0;
    Int64 deleted_manifest_files_count = 0;
    Int64 deleted_manifest_lists_count = 0;
    Int64 deleted_metadata_files_count = 0;
    Int64 deleted_statistics_files_count = 0;
    Int64 skipped_missing_metadata_count = 0;
    Int64 failed_deletions_count = 0;
};

struct OrphanScanResult
{
    std::vector<String> orphan_paths;
    Int64 skipped_missing_metadata = 0;
};

namespace
{

// ---------------------------------------------------------------------------
// Argument parsing
// ---------------------------------------------------------------------------

ExecuteCommandArgs makeSchema()
{
    ExecuteCommandArgs schema("remove_orphan_files");
    schema.addPositional("older_than", Field::Types::String);
    schema.addNamed("location", Field::Types::String);
    schema.addNamed("dry_run", Field::Types::UInt64);
    schema.addDefault("dry_run", Field(UInt64(0)));
    return schema;
}

// ---------------------------------------------------------------------------
// Orphan file detection
// ---------------------------------------------------------------------------

String resolveScanPath(const String & table_path, const RemoveOrphanFilesParams & params)
{
    String scan_path = table_path;
    if (!scan_path.ends_with('/'))
        scan_path += '/';

    if (params.location.has_value())
    {
        String loc = *params.location;
        if (loc.contains("..") || loc.starts_with('/'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "location must be a relative path under the table root, got '{}'", loc);

        while (loc.starts_with("./"))
            loc = loc.substr(2);

        scan_path += loc;

        if (!scan_path.ends_with('/'))
            scan_path += '/';
    }
    return scan_path;
}

OrphanScanResult findOrphanFiles(
    const RelativePathsWithMetadata & actual_files,
    const std::unordered_set<String> & reachable,
    time_t older_than_threshold,
    ObjectStoragePtr object_storage,
    const ContextPtr & context,
    LoggerPtr log)
{
    OrphanScanResult scan;

    /// The listing and the metadata may name one file by different paths.
    auto identity = [&](const String & path) { return IcebergPathFromMetadata::makeStorageIdentity(object_storage, path).serialize(); };
    std::unordered_set<String> reachable_identities;
    for (const auto & reachable_path : reachable)
        reachable_identities.insert(identity(reachable_path));

    for (const auto & file_ptr : actual_files)
    {
        const String & path = file_ptr->relative_path;

        if (reachable_identities.contains(identity(path)))
            continue;

        std::optional<ObjectMetadata> fetched_metadata;
        if (!file_ptr->metadata.has_value())
        {
            throwIfQueryCancelled(context, "remove_orphan_files");
            fetched_metadata = object_storage->tryGetObjectMetadata(path, /* with_tags = */ false);
            if (!fetched_metadata)
            {
                ++scan.skipped_missing_metadata;
                LOG_DEBUG(log, "Skipping file without metadata (no last_modified): {}", path);
                continue;
            }
        }

        const auto & metadata = file_ptr->metadata.has_value() ? *file_ptr->metadata : *fetched_metadata;
        auto file_modified = metadata.last_modified.epochTime();
        if (static_cast<time_t>(file_modified) >= older_than_threshold)
            continue;

        LOG_DEBUG(log, "Orphan file: {}", path);
        scan.orphan_paths.push_back(path);
    }

    if (scan.skipped_missing_metadata > 0)
        LOG_WARNING(log, "Skipped {} unreferenced file(s) because last_modified metadata was unavailable; "
            "these files could not be age-checked and were conservatively kept", scan.skipped_missing_metadata);

    return scan;
}

// ---------------------------------------------------------------------------
// Orphan file deletion
// ---------------------------------------------------------------------------

struct DeleteOrphanResult
{
    std::vector<String> deleted_paths;
    Int64 failed_count = 0;
};

DeleteOrphanResult deleteOrphanFiles(
    const std::vector<String> & orphan_paths,
    ObjectStoragePtr object_storage,
    const ContextPtr & context,
    LoggerPtr log)
{
    DeleteOrphanResult result;

    try
    {
        for (const auto & path : orphan_paths)
        {
            throwIfQueryCancelled(context, "remove_orphan_files");
            try
            {
                object_storage->removeObjectIfExists(StoredObject(path));
                LOG_DEBUG(log, "Deleted orphan file {}", path);
                result.deleted_paths.push_back(path);
            }
            catch (...)
            {
                /// The request also fails when the query is stopped.
                throwIfQueryCancelled(context, "remove_orphan_files");
                ++result.failed_count;
                LOG_WARNING(log, "Failed to delete orphan file {}: {}", path, getCurrentExceptionMessage(false));
            }
        }
        throwIfQueryCancelled(context, "remove_orphan_files");
    }
    catch (Exception & e)
    {
        e.addMessage(
            "remove_orphan_files stopped after deleting {} of {} orphan files ({} failed)",
            result.deleted_paths.size(), orphan_paths.size(), result.failed_count);
        throw;
    }

    return result;
}

// ---------------------------------------------------------------------------
// Result aggregation
// ---------------------------------------------------------------------------

RemoveOrphanFilesResult tallyByCategory(const std::vector<String> & paths, Int64 skipped_missing_metadata)
{
    RemoveOrphanFilesResult r;
    for (const auto & path : paths)
    {
        switch (inspectFileCategory(path))
        {
            case FileCategory::DATA_FILE:                ++r.deleted_data_files_count; break;
            case FileCategory::POSITION_DELETE_FILE:      ++r.deleted_position_delete_files_count; break;
            case FileCategory::EQUALITY_DELETE_FILE:      ++r.deleted_equality_delete_files_count; break;
            case FileCategory::MANIFEST_FILE:             ++r.deleted_manifest_files_count; break;
            case FileCategory::MANIFEST_LIST:             ++r.deleted_manifest_lists_count; break;
            case FileCategory::METADATA_JSON:             ++r.deleted_metadata_files_count; break;
            case FileCategory::STATISTICS_FILE:           ++r.deleted_statistics_files_count; break;
        }
    }
    r.skipped_missing_metadata_count = skipped_missing_metadata;
    return r;
}

// ---------------------------------------------------------------------------
// Result → Pipe
// ---------------------------------------------------------------------------

Pipe resultToPipe(const RemoveOrphanFilesResult & result)
{
    Block header{
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "metric_name"),
        ColumnWithTypeAndName(make_intrusive<DataTypeInt64>(), "metric_value"),
    };

    MutableColumns columns = header.cloneEmptyColumns();

    auto add = [&](const char * name, Int64 value)
    {
        columns[0]->insert(String(name));
        columns[1]->insert(value);
    };

    add("deleted_data_files_count", result.deleted_data_files_count);
    add("deleted_position_delete_files_count", result.deleted_position_delete_files_count);
    add("deleted_equality_delete_files_count", result.deleted_equality_delete_files_count);
    add("deleted_manifest_files_count", result.deleted_manifest_files_count);
    add("deleted_manifest_lists_count", result.deleted_manifest_lists_count);
    add("deleted_metadata_files_count", result.deleted_metadata_files_count);
    add("deleted_statistics_files_count", result.deleted_statistics_files_count);
    add("skipped_missing_metadata_count", result.skipped_missing_metadata_count);
    add("failed_deletions_count", result.failed_deletions_count);

    const size_t rows = columns[0]->size();
    Chunk chunk(std::move(columns), rows);
    return Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(header)), std::move(chunk)));
}

// ---------------------------------------------------------------------------
// Core orchestration
// ---------------------------------------------------------------------------

RemoveOrphanFilesResult removeOrphanFiles(
    const RemoveOrphanFilesParams & params,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const String & table_name,
    ExternalStorageCache & external_storages)
{
    auto log = getLogger("IcebergRemoveOrphanFiles");

    auto [reachable, metadata_version, metadata_path, external_files] = collectReachableFiles(
        object_storage, persistent_table_components, data_lake_settings, context, log, "remove_orphan_files", external_storages,
        catalog, table_name, /* scan_metadata_log_history */ true, /* ignore_explicit_metadata_file_path */ true,
        /* include_deleted_entries */ false);

    if (!external_files.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "remove_orphan_files is not supported for Iceberg tables that reference files outside the "
            "table's base directory (found {} such file(s) in the metadata graph, including historical "
            "versions from metadata-log): orphan detection scans "
            "and deletes only within the base directory on the base storage, so it cannot see files on "
            "other storages or elsewhere in the bucket. Aborting to avoid reporting an incomplete cleanup "
            "as successful.",
            external_files.size());

    String scan_path = resolveScanPath(persistent_table_components.table_path, params);
    RelativePathsWithMetadata actual_files;
    throwIfQueryCancelled(context, "remove_orphan_files");
    auto files_iterator = object_storage->iterate(scan_path, /* max_keys = */ 0, /* with_tags = */ false, /* start_after = */ std::nullopt);
    files_iterator->setStopCheck([context] { throwIfQueryCancelled(context, "remove_orphan_files"); });
    while (true)
    {
        auto batch = files_iterator->getCurrentBatchAndScheduleNext();
        throwIfQueryCancelled(context, "remove_orphan_files");
        if (!batch)
            break;
        actual_files.insert(actual_files.end(), std::make_move_iterator(batch->begin()), std::make_move_iterator(batch->end()));
    }
    /// Only a local directory can exist with no file under it.
    if (actual_files.empty() && (object_storage->isRemote() || !object_storage->existsOrHasAnyChild(scan_path)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Scan path '{}' does not exist", scan_path);
    LOG_INFO(log, "Found {} actual files under scan path '{}'", actual_files.size(), scan_path);

    chassert(params.older_than.has_value());
    auto scan = findOrphanFiles(actual_files, reachable, *params.older_than, object_storage, context, log);
    LOG_INFO(log, "Found {} orphan files (dry_run={})", scan.orphan_paths.size(), params.dry_run);

    if (params.dry_run || scan.orphan_paths.empty())
        return tallyByCategory(scan.orphan_paths, scan.skipped_missing_metadata);

    auto [_recheck_files, recheck_version, recheck_path, _recheck_external_files] = collectReachableFiles(
        object_storage, persistent_table_components, data_lake_settings, context, log, "remove_orphan_files", external_storages,
        catalog, table_name, /* scan_metadata_log_history */ false, /* ignore_explicit_metadata_file_path */ true,
        /* include_deleted_entries */ false);
    if (recheck_path != metadata_path)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Current metadata file changed during orphan scan ('{}' v{} -> '{}' v{}); "
            "aborting to avoid deleting files referenced by a concurrent commit",
            metadata_path, metadata_version, recheck_path, recheck_version);

    auto delete_result = deleteOrphanFiles(scan.orphan_paths, object_storage, context, log);
    LOG_INFO(log, "Deleted {}/{} orphan files ({} failed)",
        delete_result.deleted_paths.size(), scan.orphan_paths.size(), delete_result.failed_count);

    auto result = tallyByCategory(delete_result.deleted_paths, scan.skipped_missing_metadata);
    result.failed_deletions_count = delete_result.failed_count;
    return result;
}

}


// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

Pipe executeRemoveOrphanFiles(
    const ASTPtr & args,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_components,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const String & table_name,
    ExternalStorageCache & external_storages)
{
    /// `persistent_components.format_version` is captured when the table was opened and
    /// can become stale if an external tool (e.g. Spark) upgrades the table v1 -> v2
    /// between queries. Resolve the same metadata file the scan below roots at, so the
    /// gate and the scan judge one table state.
    auto log = getLogger("IcebergRemoveOrphanFiles");
    auto [_metadata_version, latest_metadata_path, compression_method, _] = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        table_name,
        persistent_components.table_path,
        data_lake_settings,
        persistent_components.metadata_cache,
        context,
        log.get(),
        persistent_components.table_uuid,
        persistent_components.metadata_compression_method,
        /* ignore_metadata_pointer_overrides */ true);

    auto latest_metadata = getMetadataJSONObject(
        latest_metadata_path,
        object_storage,
        persistent_components.metadata_cache,
        context,
        log,
        persistent_components.table_uuid);

    Int32 current_format_version = latest_metadata->getValue<Int32>(f_format_version);
    if (current_format_version < 2)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "remove_orphan_files requires Iceberg format version >= 2, "
            "but this table uses format version {}",
            current_format_version);

    auto parsed = makeSchema().parse(args);

    RemoveOrphanFilesParams params;
    const auto now_tp = std::chrono::system_clock::now();
    const time_t now = std::chrono::system_clock::to_time_t(now_tp);
    if (parsed.has("older_than"))
    {
        String older_than_str = parsed.getAs<String>("older_than");
        ReadBufferFromString buf(older_than_str);
        time_t ts = 0;
        readDateTimeText(ts, buf);

        if (ts > now)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "older_than must not be in the future; a future value would bypass the in-progress-write safety window");

        params.older_than = ts;
    }
    else
    {
        UInt64 threshold_seconds = context->getSettingsRef()[Setting::iceberg_orphan_files_older_than_seconds].value;
        params.older_than = std::chrono::system_clock::to_time_t(now_tp - std::chrono::seconds(threshold_seconds));
    }

    /// Files of a write that has not committed yet are unreferenced by the table metadata, so only their age keeps them out of the orphan set.
    UInt64 min_retention = context->getSettingsRef()[Setting::iceberg_orphan_files_min_retention_seconds];
    if (*params.older_than > now || static_cast<UInt64>(now - *params.older_than) < min_retention)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "older_than must be at least {} seconds before now (setting iceberg_orphan_files_min_retention_seconds), got {} seconds: "
            "files of a write that has not committed yet are not referenced by the table metadata and would be deleted. "
            "Use an earlier older_than, or lower the setting if no write to the table can be in progress",
            min_retention,
            *params.older_than > now ? 0 : now - *params.older_than);
    if (parsed.has("location"))
        params.location = parsed.getAs<String>("location");
    params.dry_run = parsed.getAs<UInt64>("dry_run") != 0;

    auto result = removeOrphanFiles(
        params, context, object_storage, data_lake_settings, persistent_components,
        catalog, table_name, external_storages);

    return resultToPipe(result);
}

}
}

#endif
