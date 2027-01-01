#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotFilesTraversal.h>

#include <Poco/JSON/Object.h>

#include <filesystem>

#include <Common/logger_useful.h>

#include <Interpreters/CancellationBudget.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <base/pathToString.h>

namespace DB::Iceberg
{

SnapshotReferencedFiles collectSnapshotReferencedFiles(
    const Poco::JSON::Array::Ptr & snapshots,
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    ContextPtr context,
    LoggerPtr log,
    Int32 current_schema_id,
    Int32 table_format_version,
    const Poco::JSON::Array::Ptr & table_partition_specs,
    std::string_view operation)
{
    SnapshotReferencedFiles files;

    for (UInt32 i = 0; i < snapshots->size(); ++i)
    {
        auto snapshot = snapshots->getObject(i);
        ManifestFileCacheKeys manifest_keys;
        if (snapshot->has(Iceberg::f_manifest_list))
        {
            auto manifest_list_path = IcebergPathFromMetadata::deserialize(snapshot->getValue<String>(Iceberg::f_manifest_list));
            files.manifest_list_paths.insert(manifest_list_path);
            throwIfQueryCancelled(context, operation);
            manifest_keys = getManifestList(object_storage, persistent_table_components, context, manifest_list_path, log);
        }
        else if (snapshot->has(Iceberg::f_manifests))
            manifest_keys = getEmbeddedManifests(snapshot);
        else
            continue;

        for (const auto & manifest_entry : manifest_keys)
        {
            /// Manifest files are immutable and shared between snapshots, so each is read once.
            if (!files.manifest_paths.insert(manifest_entry.manifest_file_path).second)
                continue;

            throwIfQueryCancelled(context, operation);
            auto entries_handle = getManifestFileEntriesHandle(
                object_storage, persistent_table_components, context, log, manifest_entry, current_schema_id, table_format_version,
                table_partition_specs);

            for (const auto & entry : entries_handle.getFilesWithoutDeleted(FileContentType::DATA))
                files.data_file_paths.insert(entry->parsed_entry->file_path_key);
            for (const auto & entry : entries_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE))
                files.data_file_paths.insert(entry->parsed_entry->file_path_key);
            for (const auto & entry : entries_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE))
                files.data_file_paths.insert(entry->parsed_entry->file_path_key);
        }
    }

    return files;
}

namespace
{

void collectStatisticsPaths(
    const Poco::JSON::Object::Ptr & metadata,
    const char * field_name,
    const IcebergPathResolver & resolver,
    std::unordered_set<String> & out)
{
    if (!metadata->has(field_name))
        return;
    auto arr = metadata->get(field_name).extract<Poco::JSON::Array::Ptr>();
    if (!arr)
        return;
    for (UInt32 j = 0; j < arr->size(); ++j)
    {
        auto entry = arr->getObject(j);
        if (entry->has(f_statistics_path))
        {
            String stat_path = entry->getValue<String>(f_statistics_path);
            out.insert(resolver.resolve(IcebergPathFromMetadata::deserialize(stat_path)));
        }
    }
}

/// Collect files reachable directly from the metadata JSON root:
/// the current metadata file, historical metadata files from metadata-log,
/// statistics, partition-statistics, and version-hint files.
void collectMetadataRootFiles(
    const String & metadata_path,
    const Poco::JSON::Object::Ptr & metadata,
    const IcebergPathResolver & resolver,
    std::unordered_set<String> & out)
{
    out.insert(metadata_path);

    /// version-hint.text is not a metadata path: it is a fixed object under the storage root.
    out.insert(pathToGenericString(std::filesystem::path(resolver.getTableRoot()) / "metadata" / "version-hint.text"));

    if (metadata->has(f_metadata_log))
    {
        auto metadata_log = metadata->get(f_metadata_log).extract<Poco::JSON::Array::Ptr>();
        if (metadata_log)
        {
            for (UInt32 i = 0; i < metadata_log->size(); ++i)
            {
                auto entry = metadata_log->getObject(i);
                if (entry->has(f_metadata_file))
                {
                    String mf_path = entry->getValue<String>(f_metadata_file);
                    out.insert(resolver.resolve(IcebergPathFromMetadata::deserialize(mf_path)));
                }
            }
        }
    }

    collectStatisticsPaths(metadata, f_statistics, resolver, out);
    collectStatisticsPaths(metadata, f_partition_statistics, resolver, out);
}

}


ReachableFilesResult collectReachableFiles(
    ObjectStoragePtr object_storage,
    const PersistentTableComponents & persistent_table_components,
    const DataLakeStorageSettings & data_lake_settings,
    ContextPtr context,
    LoggerPtr log,
    std::string_view operation,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const String & table_identifier)
{
    throwIfQueryCancelled(context, operation);
    auto [version, metadata_path, compression_method, _] = getLatestMetadataFileAndVersionWithCatalog(
        object_storage,
        catalog,
        table_identifier,
        persistent_table_components.table_path,
        data_lake_settings,
        persistent_table_components.metadata_cache,
        context,
        log.get(),
        persistent_table_components.table_uuid,
        persistent_table_components.metadata_compression_method,
        /* ignore_metadata_pointer_overrides */ true);

    auto metadata = getMetadataJSONObject(
        metadata_path,
        object_storage,
        persistent_table_components.metadata_cache,
        context,
        log,
        persistent_table_components.table_uuid);

    std::unordered_set<String> reachable;
    const auto & resolver = persistent_table_components.path_resolver;

    collectMetadataRootFiles(
        metadata_path, metadata,
        resolver,
        reachable);

    if (!metadata->has(f_snapshots))
    {
        LOG_INFO(log, "No snapshots in metadata, reachable set contains only metadata-root files");
        return {std::move(reachable), version, metadata_path};
    }

    auto snapshots = metadata->get(f_snapshots).extract<Poco::JSON::Array::Ptr>();
    if (!snapshots || snapshots->size() == 0)
    {
        LOG_INFO(log, "Empty snapshots array, reachable set contains only metadata-root files");
        return {std::move(reachable), version, metadata_path};
    }

    Int32 current_schema_id = metadata->getValue<Int32>(f_current_schema_id);
    persistent_table_components.schema_processor->registerMetadata(metadata);

    auto snapshot_files = collectSnapshotReferencedFiles(
        snapshots,
        object_storage,
        persistent_table_components,
        context,
        log,
        current_schema_id,
        metadata->getValue<Int32>(f_format_version),
        tryGetPartitionSpecs(metadata),
        operation);

    for (const auto & path : snapshot_files.manifest_list_paths)
        reachable.insert(resolver.resolve(path));
    for (const auto & path : snapshot_files.manifest_paths)
        reachable.insert(resolver.resolve(path));
    for (const auto & path : snapshot_files.data_file_paths)
        reachable.insert(resolver.resolve(path));

    LOG_INFO(log, "Collected {} reachable files from metadata graph", reachable.size());
    return {std::move(reachable), version, metadata_path};
}

}

#endif
