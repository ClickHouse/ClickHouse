#include "config.h"
#if USE_AVRO

#include <chrono>
#include <optional>
#include <filesystem>
#include <functional>
#include <unordered_map>
#include <unordered_set>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <fmt/format.h>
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
extern const int TIMEOUT_EXCEEDED;
extern const int ABORTED;
extern const int FAULT_INJECTED;
}

namespace FailPoints
{
extern const char iceberg_remove_orphan_files_lose_delete_request[];
}

namespace Setting
{
extern const SettingsUInt64 iceberg_orphan_files_older_than_seconds;
extern const SettingsUInt64 iceberg_orphan_files_min_retention_seconds;
extern const SettingsSeconds lock_acquire_timeout;
}

namespace Iceberg
{

namespace
{

/// The markers of `OrphanCleanupLease` are in this directory under the table location.
constexpr std::string_view lease_directory = "_orphan_cleanup_leases/";
constexpr std::string_view add_files_lease_prefix = "add_files.";
constexpr std::string_view cleanup_lease_prefix = "cleanup.";
constexpr time_t lease_validity_seconds = 3600;
/// A command stops using its lease this long before the other kind can ignore it.
constexpr time_t lease_safety_margin_seconds = 600;
/// A command rewrites its marker when it is at least this old.
constexpr time_t lease_renewal_seconds = 300;

}

OrphanCleanupLease::OrphanCleanupLease(ObjectStoragePtr object_storage_, const String & table_path, Kind kind, const ContextPtr & context)
    : object_storage(std::move(object_storage_))
    , write_settings(context->getWriteSettings())
    , log(getLogger("IcebergOrphanCleanupLease"))
{
    const bool is_add_files = kind == Kind::ADD_FILES;
    const auto own_prefix = is_add_files ? add_files_lease_prefix : cleanup_lease_prefix;
    const auto other_prefix = is_add_files ? cleanup_lease_prefix : add_files_lease_prefix;

    String directory = table_path;
    if (!directory.ends_with('/'))
        directory += '/';
    directory += lease_directory;
    marker_path = fmt::format("{}{}{}", directory, own_prefix, toString(UUIDHelpers::generateV4()));

    writeMarker();

    RelativePathsWithMetadata markers;
    object_storage->listObjects(directory, markers, /* max_keys = */ 0);
    auto get_metadata = [&](const RelativePathWithMetadataPtr & marker)
    {
        return marker->metadata.has_value() ? marker->metadata
                                            : object_storage->tryGetObjectMetadata(marker->relative_path, /* with_tags = */ false);
    };

    /// The time of the storage when the own marker was written: the ages of the other markers are measured by the same clock.
    /// Matched by the file name, which has a fresh UUID: a storage may list a path in another form than it was written.
    const String own_name = std::filesystem::path(marker_path).filename().string();
    std::optional<time_t> now;
    for (const auto & marker : markers)
    {
        if (std::filesystem::path(marker->relative_path).filename().string() != own_name)
            continue;
        if (auto metadata = get_metadata(marker))
            now = static_cast<time_t>(metadata->last_modified.epochTime());
    }
    if (!now)
    {
        object_storage->removeObjectIfExists(StoredObject(marker_path));
        throw Exception(ErrorCodes::ABORTED,
            "Cannot run {} on the Iceberg table at '{}': the storage does not list the marker '{}' right after writing it, "
            "so the exclusion of `add_files` and `remove_orphan_files` cannot be guaranteed",
            is_add_files ? "`add_files`" : "`remove_orphan_files`", table_path, marker_path);
    }

    for (const auto & marker : markers)
    {
        const String & path = marker->relative_path;
        if (!std::filesystem::path(path).filename().string().starts_with(other_prefix))
            continue;

        auto metadata = get_metadata(marker);
        if (!metadata.has_value() || *now - static_cast<time_t>(metadata->last_modified.epochTime()) >= lease_validity_seconds)
            continue;

        object_storage->removeObjectIfExists(StoredObject(marker_path));
        throw Exception(ErrorCodes::ABORTED,
            "Cannot run {} on the Iceberg table at '{}': a concurrent {} holds '{}'. It can be on another server; "
            "a marker of a crashed command is ignored after {} seconds",
            is_add_files ? "`add_files`" : "`remove_orphan_files`", table_path,
            is_add_files ? "`remove_orphan_files`" : "`add_files`", path, lease_validity_seconds);
    }
}

void OrphanCleanupLease::writeMarker()
{
    watch.restart();
    auto buffer = object_storage->writeObject(
        StoredObject(marker_path), WriteMode::Rewrite, std::nullopt, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    buffer->write("1", 1);
    buffer->finalize();
}

void OrphanCleanupLease::renew()
{
    const double age = watch.elapsedSeconds();
    if (age >= static_cast<double>(lease_validity_seconds - lease_safety_margin_seconds))
        throw Exception(ErrorCodes::ABORTED,
            "The marker '{}' that excludes `add_files` and `remove_orphan_files` was not renewed for {} seconds, so a command "
            "of the other kind may have ignored it; aborting rather than continuing without the exclusion",
            marker_path, age);
    if (age >= static_cast<double>(lease_renewal_seconds))
        writeMarker();
}

OrphanCleanupLease::~OrphanCleanupLease()
{
    if (keep_marker)
    {
        LOG_WARNING(log,
            "Leaving the marker '{}' that excludes `add_files` and `remove_orphan_files` to expire by itself after {} seconds: "
            "the outcome of a step that it protects is unknown",
            marker_path, lease_validity_seconds);
        return;
    }
    try
    {
        object_storage->removeObjectIfExists(StoredObject(marker_path));
    }
    catch (...)
    {
        /// The marker expires by itself.
        tryLogCurrentException(log, "Failed to remove the marker " + marker_path);
    }
}

OrphanCleanupLock acquireOrphanCleanupLock(const String & table_path, bool exclusive, const ContextPtr & context)
{
    static std::mutex registry_mutex;
    static std::unordered_map<String, std::weak_ptr<std::shared_timed_mutex>> registry;

    OrphanCleanupLock result;
    {
        std::lock_guard lock(registry_mutex);
        std::erase_if(registry, [](const auto & entry) { return entry.second.expired(); });
        auto & weak = registry[table_path];
        result.mutex = weak.lock();
        if (!result.mutex)
        {
            result.mutex = std::make_shared<std::shared_timed_mutex>();
            weak = result.mutex;
        }
    }

    const auto timeout = std::chrono::milliseconds(context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds());
    bool locked = false;
    if (exclusive)
    {
        result.exclusive_lock = std::unique_lock(*result.mutex, std::defer_lock);
        locked = result.exclusive_lock.try_lock_for(timeout);
    }
    else
    {
        result.shared_lock = std::shared_lock(*result.mutex, std::defer_lock);
        locked = result.shared_lock.try_lock_for(timeout);
    }
    if (!locked)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "Timed out after {} ms waiting for a concurrent {} on the Iceberg table at '{}' to finish (setting lock_acquire_timeout)",
            timeout.count(), exclusive ? "`add_files` or `remove_orphan_files`" : "`remove_orphan_files`", table_path);
    return result;
}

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
    LoggerPtr log,
    const std::function<void()> & on_progress)
{
    OrphanScanResult scan;

    /// A filesystem names `a//b` and `a/./b` as `a/b`; an object key is a byte string.
    const auto storage_type = object_storage->getType();
    const bool is_filesystem = storage_type == ObjectStorageType::Local || storage_type == ObjectStorageType::HDFS;
    const String key_prefix = object_storage->getCommonKeyPrefix();
    /// The local storage opens a relative key as `resolvePathRelativelyToBase` maps it, from the current directory.
    auto normalize = [&](const String & path)
    {
        std::filesystem::path file(path);
        if (storage_type == ObjectStorageType::Local && file.is_relative())
            file = std::filesystem::absolute(resolvePathRelativelyToBase(path, key_prefix));
        return file.lexically_normal().string();
    };
    std::unordered_set<String> normalized_reachable;
    if (is_filesystem)
        for (const auto & reachable_path : reachable)
            normalized_reachable.insert(normalize(reachable_path));

    auto is_reachable = [&](const String & path)
    {
        if (is_filesystem)
            return normalized_reachable.contains(normalize(path));
        return reachable.contains(path);
    };

    for (const auto & file_ptr : actual_files)
    {
        on_progress();
        const String & path = file_ptr->relative_path;

        if (path.contains(lease_directory) || is_reachable(path))
            continue;

        std::optional<ObjectMetadata> fetched_metadata;
        if (!file_ptr->metadata.has_value())
        {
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
    OrphanCleanupLease & cleanup_lease,
    LoggerPtr log)
{
    DeleteOrphanResult result;

    for (const auto & path : orphan_paths)
    {
        /// Outside of the `try`: once `add_files` can ignore the lease, it may commit a file of this list.
        cleanup_lease.renew();
        try
        {
            fiu_do_on(FailPoints::iceberg_remove_orphan_files_lose_delete_request,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED,
                    "Injected loss of the deletion request of the orphan file '{}' (failpoint "
                    "iceberg_remove_orphan_files_lose_delete_request)", path);
            });
            object_storage->removeObjectIfExists(StoredObject(path));
            LOG_DEBUG(log, "Deleted orphan file {}", path);
            result.deleted_paths.push_back(path);
        }
        catch (...)
        {
            /// A failed request does not prove that the deletion cannot still happen: a request that timed out on the
            /// client can reach the storage later. Until it can no longer, `add_files` must not register this file, so
            /// the marker that excludes it stays until it expires.
            cleanup_lease.keepMarker();
            ++result.failed_count;
            LOG_WARNING(log, "Failed to delete orphan file {}: {}", path, getCurrentExceptionMessage(false));
        }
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
    const String & table_name)
{
    auto log = getLogger("IcebergRemoveOrphanFiles");

    /// Held from the scan to the last deletion, so that `add_files` cannot commit a file that the scan found orphaned.
    OrphanCleanupLock cleanup_lock;
    std::optional<OrphanCleanupLease> cleanup_lease;
    if (!params.dry_run)
    {
        cleanup_lock = acquireOrphanCleanupLock(persistent_table_components.table_path, /* exclusive */ true, context);
        cleanup_lease.emplace(object_storage, persistent_table_components.table_path, OrphanCleanupLease::Kind::CLEANUP, context);
    }
    /// The lease must be renewed during the scan too: on a large table or a slow storage, the scan alone can take longer
    /// than the lease is valid.
    auto renew_lease = [&]
    {
        if (cleanup_lease)
            cleanup_lease->renew();
    };

    auto [reachable, metadata_version, metadata_path] = collectReachableFiles(
        object_storage, persistent_table_components, data_lake_settings, context, log, catalog, table_name, renew_lease);

    String scan_path = resolveScanPath(persistent_table_components.table_path, params);
    if (!object_storage->existsOrHasAnyChild(scan_path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Scan path '{}' does not exist", scan_path);
    RelativePathsWithMetadata actual_files;
    for (auto it = object_storage->iterate(scan_path, /* max_keys = */ 0, /* with_tags = */ false, /* start_after = */ std::nullopt);
         it->isValid(); it->next())
    {
        actual_files.push_back(it->current());
        renew_lease();
    }
    LOG_INFO(log, "Found {} actual files under scan path '{}'", actual_files.size(), scan_path);

    chassert(params.older_than.has_value());
    auto scan = findOrphanFiles(actual_files, reachable, *params.older_than, object_storage, log, renew_lease);
    LOG_INFO(log, "Found {} orphan files (dry_run={})", scan.orphan_paths.size(), params.dry_run);

    if (params.dry_run || scan.orphan_paths.empty())
        return tallyByCategory(scan.orphan_paths, scan.skipped_missing_metadata);

    chassert(cleanup_lease.has_value());
    cleanup_lease->renew();
    auto [_recheck_files, recheck_version, recheck_path] = collectReachableFiles(
        object_storage, persistent_table_components, data_lake_settings, context, log, catalog, table_name, renew_lease);
    if (recheck_path != metadata_path)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Current metadata file changed during orphan scan ('{}' v{} -> '{}' v{}); "
            "aborting to avoid deleting files referenced by a concurrent commit",
            metadata_path, metadata_version, recheck_path, recheck_version);

    auto delete_result = deleteOrphanFiles(scan.orphan_paths, object_storage, *cleanup_lease, log);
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
    const String & table_name)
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
        compression_method,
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

    auto result = removeOrphanFiles(params, context, object_storage, data_lake_settings, persistent_components, catalog, table_name);

    return resultToPipe(result);
}

}
}

#endif
