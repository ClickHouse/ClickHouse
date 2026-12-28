#include <Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/ReadOnlyDiskWrapper.h>
#include <Disks/DiskFactory.h>
#include <Disks/IDisk.h>

#include "config.h"

#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#endif

#include <fmt/ranges.h>

namespace DB
{

void registerObjectStorages();
void registerMetadataStorages();
void registerDiskObjectStorage(DiskFactory & factory, bool global_skip_access_check);

void registerDiskObjectStorage(DiskFactory & factory, bool global_skip_access_check)
{
    registerObjectStorages();
    registerMetadataStorages();

    auto creator = [global_skip_access_check](
        const String & name,
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix,
        ContextPtr context,
        const DisksMap & /* map */,
        bool attach,
        bool custom_disk,
        bool ignore_url_user_info) -> DiskPtr
    {
        bool run_access_check = !config.getBool(config_prefix + ".skip_access_check", false) && !global_skip_access_check;
        const bool run_local_paths_check = custom_disk && !attach;
        /// Custom disk from a query: a rejection throws. Custom disk loaded from existing metadata (attach:
        /// server start, UNDROP): a rejection is reported. A user ATTACH, short or with a definition, is not attach here.
        const auto remote_host_filter_check = !custom_disk ? RemoteHostFilterCheck::None
            : attach ? RemoteHostFilterCheck::Warn : RemoteHostFilterCheck::Enforce;
        /// Only a disk defined by a query rejects user information in an S3 endpoint. Other disks ignore it, with a warning.
        const bool reject_url_user_info = remote_host_filter_check == RemoteHostFilterCheck::Enforce && !ignore_url_user_info;

        std::unordered_map<Location, ObjectStoragePtr> object_storage_registry;
        std::unordered_map<Location, LocationInfo> cluster_registry;
        if (config.has(config_prefix + ".locations"))
        {
            Locations locations;
            config.keys(config_prefix + ".locations", locations);
            LOG_DEBUG(getLogger("registerDiskObjectStorage"), "Configuring DiskObjectStorage with multiple locations: [{}]", fmt::join(locations, ", "));

            for (const auto & location : locations)
            {
                const std::string object_storage_config_prefix = config_prefix + ".locations." + location;
                const bool local = config.getBool(object_storage_config_prefix + ".local");
                const bool enabled = config.getBool(object_storage_config_prefix + ".enabled");
                const ObjectStoragePtr object_storage = ObjectStorageFactory::instance().create(
                    fmt::format("{}.{}", name, location),
                    config,
                    object_storage_config_prefix,
                    context,
                    run_access_check && enabled,
                    run_local_paths_check,
                    remote_host_filter_check,
                    reject_url_user_info);
                object_storage_registry[location] = object_storage;
                cluster_registry[location] = {enabled, local, object_storage_config_prefix};
            }
        }
        else
        {
            const ObjectStoragePtr object_storage = ObjectStorageFactory::instance().create(
                name,
                config,
                config_prefix,
                context,
                run_access_check,
                run_local_paths_check,
                remote_host_filter_check,
                reject_url_user_info);
            object_storage_registry["main"] = object_storage;
            cluster_registry["main"] = { .enabled = true, .local = true, .config_prefix = config_prefix };
        }

#if USE_AZURE_BLOB_STORAGE
        /// A custom Azure disk loaded without the server's identity is inaccessible on purpose, but its table must still load.
        for (const auto & [_, object_storage] : object_storage_registry)
            if (object_storage->getType() == ObjectStorageType::Azure
                && object_storage->getAzureBlobStorageConnectionParams()->checkOrDropServerManagedCredentials())
                run_access_check = false;
#endif

        ClusterConfigurationPtr cluster = std::make_shared<ClusterConfiguration>(name, std::move(cluster_registry));
        ObjectStorageRouterPtr object_storages = std::make_shared<ObjectStorageRouter>(std::move(object_storage_registry));

        std::string compatibility_metadata_type_hint;
        if (!config.has(config_prefix + ".metadata_type"))
        {
            auto type = config.getString(config_prefix + ".type", "");

            if (type.contains("with_keeper"))
                compatibility_metadata_type_hint = "keeper";
            else if (type.contains("plain") && type.contains("rewritable"))
                compatibility_metadata_type_hint = "plain_rewritable";
            else if (type.contains("plain"))
                compatibility_metadata_type_hint = "plain";
            else
                compatibility_metadata_type_hint = MetadataStorageFactory::getCompatibilityMetadataTypeHint(cluster, object_storages);
        }

        LOG_DEBUG(getLogger("registerDiskObjectStorage"), "Metadata type hint: {}", compatibility_metadata_type_hint);
        auto metadata_storage = MetadataStorageFactory::instance().create(name, config, config_prefix, cluster, object_storages, compatibility_metadata_type_hint, run_local_paths_check);

        DiskPtr disk = std::make_shared<DiskObjectStorage>(
            name,
            std::move(cluster),
            std::move(metadata_storage),
            std::move(object_storages),
            /*wrapped_disk=*/nullptr,
            config,
            config_prefix);

        /// If this disk was created "on the fly" in order to serve as a temporary read-only disk.
        bool is_read_only_disk = config.getBool(config_prefix + ".read_only", false);
        if (is_read_only_disk)
        {
            LOG_DEBUG(getLogger("registerDiskObjectStorage"), "Using read-only disk wrapper");
            disk = std::make_shared<ReadOnlyDiskWrapper>(disk);
        }

        disk->startup(/*skip_access_check=*/!run_access_check);
        return disk;
    };

    factory.registerDiskType("object_storage", creator, Documentation{
        .description = "A disk backed by object storage. The concrete backend (S3, Azure Blob Storage, HDFS, local, or web) is selected by the `object_storage_type` parameter.",
        .syntax = "disk(type = object_storage, object_storage_type = s3, metadata_type = local, endpoint = '...')",
        .related = {"s3", "azure_blob_storage", "hdfs", "web", "cache"}});
#if USE_AWS_S3
    factory.registerDiskType("s3", creator, Documentation{
        .description = "A disk backed by Amazon S3 (or S3-compatible) object storage. Retained for compatibility; equivalent to `object_storage` with `object_storage_type = s3`.",
        .syntax = "disk(type = s3, endpoint = '...', access_key_id = '...', secret_access_key = '...')",
        .related = {"object_storage", "s3_plain"}}); /// For compatibility
    factory.registerDiskType("s3_plain", creator, Documentation{
        .description = "An S3-backed disk that stores objects under their plain paths without separate ClickHouse metadata. Mostly read-only, used for backups. Retained for compatibility.",
        .syntax = "disk(type = s3_plain, endpoint = '...')",
        .related = {"s3", "s3_plain_rewritable"}}); /// For compatibility
    factory.registerDiskType("s3_with_keeper", creator, Documentation{
        .description = "An S3-backed disk that keeps its metadata in ClickHouse Keeper instead of on a local metadata disk. "
            "The `keeper` metadata storage is available only in ClickHouse Cloud builds; in other builds, creating a disk of this type "
            "fails with an `unknown metadata storage type: keeper` error. Retained for compatibility.",
        .syntax = "disk(type = s3_with_keeper, endpoint = '...')",
        .related = {"s3"}}); /// For compatibility
    factory.registerDiskType("s3_plain_rewritable", creator, Documentation{
        .description = "A variant of `s3_plain` that supports rewrites, storing object metadata in the object storage itself. Retained for compatibility.",
        .syntax = "disk(type = s3_plain_rewritable, endpoint = '...')",
        .related = {"s3_plain"}}); // For compatibility
#endif
#if USE_HDFS
    factory.registerDiskType("hdfs", creator, Documentation{
        .description = "A disk backed by the Apache Hadoop Distributed File System (HDFS). Retained for compatibility; equivalent to `object_storage` with `object_storage_type = hdfs`.",
        .syntax = "disk(type = hdfs, endpoint = 'hdfs://...')",
        .related = {"object_storage"}}); /// For compatibility
#endif
#if USE_AZURE_BLOB_STORAGE
    factory.registerDiskType("azure_blob_storage", creator, Documentation{
        .description = "A disk backed by Microsoft Azure Blob Storage. Retained for compatibility; equivalent to `object_storage` with `object_storage_type = azure_blob_storage`.",
        .syntax = "disk(type = azure_blob_storage, storage_account_url = '...', container_name = '...')",
        .related = {"object_storage"}}); /// For compatibility
#endif
#if USE_GOOGLE_CLOUD
    factory.registerDiskType("gcs", creator, Documentation{
        .description = "A disk backed by Google Cloud Storage using the native Google Cloud SDK. Equivalent to `object_storage` with `object_storage_type = gcs`.",
        .syntax = "disk(type = gcs, endpoint = 'https://storage.googleapis.com/<bucket>/<path>/')",
        .related = {"object_storage", "s3"}});
#endif
    factory.registerDiskType("local_blob_storage", creator, Documentation{
        .description = "A disk backed by a local directory treated as object storage. Retained for compatibility; equivalent to `object_storage` with `object_storage_type = local`.",
        .syntax = "disk(type = local_blob_storage, path = '/var/lib/clickhouse/disk_local_blob/')",
        .related = {"object_storage", "local"}}); /// For compatibility
    factory.registerDiskType("web", creator, Documentation{
        .description = "A read-only disk backed by a static website: a directory of exported table parts served over HTTP. Retained for compatibility; equivalent to `object_storage` with `object_storage_type = web`.",
        .syntax = "disk(type = web, endpoint = 'https://.../')",
        .related = {"object_storage"}}); /// For compatibility
}

}
