#pragma once

#include "config.h"

#if USE_AVRO

#include <functional>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Common/Logger_fwd.h>
#include <Core/Types.h>
#include <Databases/DataLake/ICatalog.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Poco/JSON/Array.h>

#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>

namespace DB::Iceberg
{

/// Paths collected from Iceberg snapshot metadata, stored as opaque
/// IcebergPathFromMetadata values that must be resolved through
/// IcebergPathResolver before I/O operations.
struct SnapshotReferencedFiles
{
    std::unordered_set<IcebergPathFromMetadata> manifest_list_paths;
    std::unordered_set<IcebergPathFromMetadata> manifest_paths;
    std::unordered_set<IcebergPathFromMetadata> data_file_paths;
};

using VisitPathFn = std::function<void(const IcebergPathFromMetadata &)>;

/// `include_deleted_entries` also collects the files of `DELETED` manifest entries, which a catalog purge deletes too.
/// `check_before_read`, if set, is called with each manifest list and manifest before it is opened, and throws to deny reading it.
SnapshotReferencedFiles collectSnapshotReferencedFiles(
    const Poco::JSON::Array::Ptr & snapshots,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    LoggerPtr log,
    Int32 current_schema_id,
    Int32 table_format_version,
    const Poco::JSON::Array::Ptr & table_partition_specs,
    std::string_view operation,
    ExternalStorageCache & external_storages,
    bool include_deleted_entries,
    const VisitPathFn & check_before_read = {});

struct ExternalFile
{
    ObjectStoragePtr storage;
    String key;
    IcebergPathFromMetadata path;
};

struct ReachableFilesResult
{
    std::unordered_set<String> files;
    Int32 metadata_version;
    /// Resolved storage path of the metadata file the traversal was rooted at. Two distinct
    /// files can share a version number, so identity of the root is this path, not the number.
    String metadata_path;
    std::vector<ExternalFile> external_files;
};

/// Use the latest head for `remove_orphan_files`, but the configured head for `drop`.
/// `scan_metadata_log_history` adds surviving external references without making expired in-table files reachable.
/// The returned root identifies the traversed state for TOCTOU checks.
/// `check_before_read` is passed to `collectSnapshotReferencedFiles` for the snapshots of the head, and is also called with
/// each path of the head before it is resolved.
ReachableFilesResult collectReachableFiles(
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    const DataLakeStorageSettings & data_lake_settings,
    ContextPtr context,
    LoggerPtr log,
    std::string_view operation,
    ExternalStorageCache & external_storages,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const String & table_identifier,
    bool scan_metadata_log_history,
    bool ignore_explicit_metadata_file_path,
    bool include_deleted_entries,
    const VisitPathFn & check_before_read = {});

}

#endif
