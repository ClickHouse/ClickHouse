#pragma once

#include <set>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/BlobKillerThread.h>
#include <Disks/DiskObjectStorage/Replication/BlobCopierThread.h>
#include <Disks/IDisk.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/FileCache/FileCache_fwd.h>

#include <base/scope_guard.h>

#include "config.h"

namespace CurrentMetrics
{
    extern const Metric DiskSpaceReservedForMerge;
}

namespace DB
{

/// Disk build on top of IObjectStorage. Use additional disk (local for example)
/// for metadata storage. Metadata is a small files with mapping from local paths to
/// objects in object storage, like:
/// "/var/lib/clickhouse/data/db/table/all_0_0_0/columns.txt" -> /xxxxxxxxxxxxxxxxxxxx
///                                                           -> /yyyyyyyyyyyyyyyyyyyy
class DiskObjectStorage : public IDisk
{

friend class DiskObjectStorageReservation;

public:
    DiskObjectStorage(
        const String & name_,
        ClusterConfigurationPtr cluster_,
        MetadataStoragePtr metadata_storage_,
        ObjectStorageRouterPtr object_storages_,
        DiskObjectStorageConstPtr wrapped_disk_,
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix);
    ~DiskObjectStorage() override;

    /// Create fake transaction
    DiskTransactionPtr createTransaction() override;

    /// A shallow copy of this disk with a fresh writable in-memory metadata storage;
    /// everything else is shared, no background threads are started.
    DiskObjectStoragePtr wrapWithMemoryMetadata();

    DataSourceDescription getDataSourceDescription() const override { return data_source_description; }

    bool supportZeroCopyReplication() const override
    {
        const auto metadata_type = metadata_storage->getType();
        /// `Keeper` metadata uses its own replication mechanism rather than zero-copy.
        /// `Memory` metadata is in-memory and ephemeral: it cannot serialize part metadata for the zero-copy
        /// path (`getSerializedMetadata` throws `NOT_IMPLEMENTED`), and for `borrow_from_cache` the data lives
        /// in node-local cache segments that other replicas cannot read. Fail closed so the zero-copy path is
        /// never selected for such disks (it is silently skipped, falling back to ordinary replication).
        return metadata_type != MetadataStorageType::Keeper && metadata_type != MetadataStorageType::Memory;
    }

    bool supportParallelWrite() const override { return object_storages->takePointingTo(cluster->getLocalLocation())->supportParallelWrite(); }

    const String & getPath() const override { return metadata_storage->getPath(); }

    StoredObjects getStorageObjects(const String & local_path) const override;

    const std::string & getCacheName() const override { return object_storages->takePointingTo(cluster->getLocalLocation())->getCacheName(); }

    std::optional<UInt64> getTotalSpace() const override { return {}; }
    std::optional<UInt64> getAvailableSpace() const override { return {}; }
    std::optional<UInt64> getUnreservedSpace() const override { return {}; }

    UInt64 getKeepingFreeSpace() const override { return 0; }

    bool existsFile(const String & path) const override;
    bool existsDirectory(const String & path) const override;
    bool existsFileOrDirectory(const String & path) const override;

    void createFile(const String & path) override;

    size_t getFileSize(const String & path) const override;

    void moveFile(const String & from_path, const String & to_path) override;

    void replaceFile(const String & from_path, const String & to_path) override;

    void renameExchange(const std::string & old_path, const std::string & new_path) override;

    bool renameExchangeIfSupported(const std::string & old_path, const std::string & new_path) override;

    void removeFile(const String & path) override { removeSharedFile(path, false); }

    void removeFileIfExists(const String & path) override { removeSharedFileIfExists(path, false); }

    void removeRecursive(const String & path) override { removeSharedRecursive(path, false, {}); }

    void removeRecursiveWithLimit(const String & path) override { removeSharedRecursiveWithLimit(path, false, {}); }

    void removeSharedFile(const String & path, bool delete_metadata_only) override;

    void removeSharedFileIfExists(const String & path, bool delete_metadata_only) override;

    void removeSharedRecursive(const String & path, bool keep_all_batch_data, const NameSet & file_names_remove_metadata_only) override;

    void removeSharedRecursiveWithLimit(const String & path, bool keep_all_batch_data, const NameSet & file_names_remove_metadata_only);

    void removeSharedFiles(const RemoveBatchRequest & files, bool keep_all_batch_data, const NameSet & file_names_remove_metadata_only) override;

    void truncateFile(const String & path, size_t size) override;

    MetadataStoragePtr getMetadataStorage() override { return metadata_storage; }

    UInt32 getRefCount(const String & path) const override;

    /// Return metadata for each file path. Also, before serialization reset
    /// ref_count for each metadata to zero. This function used only for remote
    /// fetches/sends in replicated engines. That's why we reset ref_count to zero.
    std::unordered_map<String, String> getSerializedMetadata(const std::vector<String> & file_paths) const override;

    String getUniqueId(const String & path) const override;

    bool checkUniqueId(const String & id) const override;

    void createHardLink(const String & src_path, const String & dst_path) override;

    void listFiles(const String & path, std::vector<String> & file_names) const override;

    void setReadOnly(const String & path) override;

    void createDirectory(const String & path) override;

    void createDirectories(const String & path) override;

    void moveDirectory(const String & from_path, const String & to_path) override;

    void removeDirectory(const String & path) override;

    void removeDirectoryIfExists(const String & path) override;

    DirectoryIteratorPtr iterateDirectory(const String & path) const override;

    bool isDirectoryEmpty(const String & path) const override;

    void setLastModified(const String & path, const Poco::Timestamp & timestamp) override;

    Poco::Timestamp getLastModified(const String & path) const override;

    time_t getLastChanged(const String & path) const override;

    bool isRemote() const override;

    void shutdown() override;

    void startupImpl() override;

    void refresh(UInt64 not_sooner_than_milliseconds) override
    {
        metadata_storage->refresh(not_sooner_than_milliseconds);
    }

    ReservationPtr reserve(UInt64 bytes) override;

    ReservationPtr reserve(UInt64 bytes, const ReservationConstraints & constraints) override;

    void prepareRead(
        const String & path,
        const ReadSettings & settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const override;

    std::unique_ptr<ReadBufferFromFileBase> readFileIfExists(
        const String & path,
        const ReadSettings & settings,
        std::optional<size_t> read_hint) const override;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(
        const String & path,
        size_t buf_size,
        WriteMode mode,
        const WriteSettings & settings) override;

    Strings getBlobPath(const String & path) const override;
    bool areBlobPathsRandom() const override;
    void writeFileUsingBlobWritingFunction(const String & path, WriteMode mode, WriteBlobFunction && write_blob_function) override;

    void copyFile( /// NOLINT
        const String & from_file_path,
        IDisk & to_disk,
        const String & to_file_path,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings = {},
        const std::function<void()> & cancellation_hook = {}
        ) override;

    void waitBlobsCleanup();
    int64_t getDeadBlobsQueueEstimate() const;
    int64_t getMissingBlobsQueueEstimate() const;

    void applyNewSettings(const Poco::Util::AbstractConfiguration & config, ContextPtr context, const String & config_prefix, const DisksMap & map) override;

    ObjectStoragePtr getObjectStorage() override;

    /// The object storages of every location, including the non-local ones, which `getObjectStorage` does not return.
    std::unordered_map<Location, ObjectStoragePtr> getObjectStorages() const { return object_storages->getRegistry(); }

    bool supportsCache() const override;

    /// Is object storage read only?
    /// For example: WebObjectStorage is read only as it allows to read from a web server
    /// with static files, so only read-only operations are allowed for this storage.
    bool isReadOnly() const override;

    bool isPlain() const override;

    bool isPathOnLocalFilesystem() const override { return metadata_storage->isPathOnLocalFilesystem(); }

    bool hasLocalFilesystemDirectoryNamespace() const override { return metadata_storage->hasLocalFilesystemDirectoryNamespace(); }

    bool keepsMetadataAcrossRestarts() const override { return metadata_storage->keepsMetadataAcrossRestarts(); }

    /// Is object write-once?
    /// For example: S3ObjectStorage with MetadataStorageFromPlainObjectStorage is write once, this
    /// means that it does support BACKUP to this disk, but does not support INSERT into
    /// MergeTree table on this disk.
    bool isWriteOnce() const override;

    bool prefersRecursiveRemoval() const override;

    bool supportsAtomicFileCreation() const override;

    /// Return true if the disk is "shared-compatible", i.e. does not uses local disks
    bool isSharedCompatible() const;

    bool supportsHardLinks() const override;

    /// Get structure of object storage this disk works with. Examples:
    /// DiskObjectStorage(S3ObjectStorage)
    /// DiskObjectStorage(CachedObjectStorage(S3ObjectStorage))
    /// DiskObjectStorage(CachedObjectStorage(CachedObjectStorage(S3ObjectStorage)))
    String getStructure() const { return fmt::format("DiskObjectStorage-{}({})", getName(), object_storages->takePointingTo(cluster->getLocalLocation())->getName()); }

    /// Add a cache layer.
    /// Example: DiskObjectStorage(S3ObjectStorage) -> DiskObjectStorage(CachedObjectStorage(S3ObjectStorage))
    /// There can be any number of cache layers:
    /// DiskObjectStorage(CachedObjectStorage(...CacheObjectStorage(S3ObjectStorage)...))
    /// The configuration of the cache layer is the section the cache disk is defined in, and it has
    /// to be passed here: a disk defined in a query is not present in the server configuration at all.
    DiskObjectStoragePtr wrapWithCache(
        FileCachePtr cache,
        const FileCacheSettings & cache_settings,
        const String & layer_name,
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix) const;

    /// Get names of all cache layers. Name is how cache is defined in configuration file.
    NameSet getCacheLayersNames() const override;
    DiskObjectStorageConstPtr getWrappedDisk() const;

    bool supportsStat() const override { return metadata_storage->supportsStat(); }
    struct stat stat(const String & path) const override;

#if USE_AWS_S3
    std::shared_ptr<const S3::Client> getS3StorageClient() const override;
    std::shared_ptr<const S3::Client> tryGetS3StorageClient() const override;
#endif

private:

    /// Shallow-copy constructor for `wrapWithMemoryMetadata`.
    DiskObjectStorage(const DiskObjectStorage & base, MetadataStoragePtr metadata_storage_);

    /// Create actual disk object storage transaction for operations
    /// execution.
    DiskTransactionPtr createObjectStorageTransaction();
    DiskTransactionPtr createObjectStorageTransactionToAnotherDisk(DiskObjectStorage& to_disk);

    String getReadResourceNameNoLock() const;
    String getWriteResourceNameNoLock() const;
    void propagateResourceNamesNoLock() const;

    /// Points to wrapped disk in case of cache disk.
    DiskObjectStorageConstPtr wrapped_disk = nullptr;
    LoggerPtr log;

    ClusterConfigurationPtr cluster;
    MetadataStoragePtr metadata_storage;
    ObjectStorageRouterPtr object_storages;
    DataSourceDescription data_source_description;

    BlobKillerThreadPtr blob_killer;
    BlobCopierThreadPtr blob_copier;

    /// Thread pool used to parallelize `copyObjectToAnotherObjectStorage` calls.
    std::shared_ptr<ThreadPool> copy_object_pool;

    UInt64 reserved_bytes = 0;
    UInt64 reservation_count = 0;
    std::mutex reservation_mutex;

    bool tryReserve(UInt64 bytes, const std::optional<ReservationConstraints> & constraints = std::nullopt);
    void sendMoveMetadata(const String & from_path, const String & to_path);

    mutable std::mutex resource_mutex;
    String read_resource_name_from_sql; // described by CREATE RESOURCE query with READ DISK clause
    String write_resource_name_from_sql; // described by CREATE RESOURCE query with WRITE DISK clause
    String read_resource_name_from_sql_any; // described by CREATE RESOURCE query with READ ANY DISK clause
    String write_resource_name_from_sql_any; // described by CREATE RESOURCE query with WRITE ANY DISK clause
    std::set<String> read_resource_candidates; /// All resources with READ DISK for this disk, the first one is selected
    std::set<String> write_resource_candidates;
    std::set<String> read_resource_any_candidates;
    std::set<String> write_resource_any_candidates;
    scope_guard resource_changes_subscription;
    std::atomic_bool enable_distributed_cache;

    std::atomic<bool> wait_blob_removal;
    UInt64 remove_shared_recursive_file_limit;
};

using DiskObjectStoragePtr = std::shared_ptr<DiskObjectStorage>;

class DiskObjectStorageReservation final : public IReservation
{
public:
    DiskObjectStorageReservation(const std::shared_ptr<DiskObjectStorage> & disk_, UInt64 size_)
        : disk(disk_)
        , size(size_)
        , metric_increment(CurrentMetrics::DiskSpaceReservedForMerge, size_)
    {}

    [[nodiscard]] UInt64 getSize() const override { return size; }

    [[nodiscard]] std::optional<UInt64> getUnreservedSpace() const override { return unreserved_space; }

    [[nodiscard]] DiskPtr getDisk(size_t i) const override;

    [[nodiscard]] Disks getDisks() const override { return {disk}; }

    void update(UInt64 new_size) override;

    ~DiskObjectStorageReservation() override;

private:
    DiskObjectStoragePtr disk;
    UInt64 size;
    UInt64 unreserved_space{};
    CurrentMetrics::Increment metric_increment;
};

}
