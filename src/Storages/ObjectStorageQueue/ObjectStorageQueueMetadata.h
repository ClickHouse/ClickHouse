#pragma once

#include <base/pathToString.h>
#include <optional>
#include <mutex>
#include <unordered_set>
#include <unordered_map>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Types.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueIFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueServerLockOwner.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueTableMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueFilenameParser.h>
#include <Common/HashTable/Hash.h>
#include <Common/CacheBase.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/SettingsChanges.h>

namespace Poco { class Logger; }

namespace DB
{
class StorageObjectStorageQueue;
struct ObjectStorageQueueSettings;
struct ObjectStorageQueueTableMetadata;
struct StorageInMemoryMetadata;

struct ObjectStorageQueueMetadataCacheWeightFunction
{
    size_t operator()(const ObjectStorageQueueIFileMetadata::FileStatus & cell) const
    {
        return sizeof(cell)
            + sizeof(UInt128) /// Cache key
            + cell.path.capacity()
            + cell.getException().capacity();
    }
};

/**
 * A class for managing ObjectStorageQueue metadata in zookeeper, e.g.
 * the following folders:
 * - <path_to_metadata>/processed
 * - <path_to_metadata>/processing
 * - <path_to_metadata>/failed
 *
 * In case we use buckets for processing for Ordered mode, the structure looks like:
 * - <path_to_metadata>/buckets/<bucket>/processed -- persistent node, information about last processed file.
 * - <path_to_metadata>/buckets/<bucket>/lock -- ephemeral node, used for acquiring bucket lock.
 * - <path_to_metadata>/processing
 * - <path_to_metadata>/failed
 *
 * Depending on ObjectStorageQueue processing mode (ordered or unordered)
 * we can differently store metadata in /processed node.
 *
 * Implements caching of zookeeper metadata for faster responses.
 * Cached part is located in FileStatusesCache.
 *
 * In case of Unordered mode - if files TTL is enabled or maximum tracked files limit is set
 * starts a background cleanup thread which is responsible for maintaining them.
 */
class ObjectStorageQueueMetadata
{
public:
    using FileMetadataPtr = std::shared_ptr<ObjectStorageQueueIFileMetadata>;
    using FileStatusesCache = CacheBase<
        UInt128,
        ObjectStorageQueueIFileMetadata::FileStatus,
        UInt128TrivialHash,
        ObjectStorageQueueMetadataCacheWeightFunction>;
    using Bucket = size_t;
    using Processor = std::string;

    ObjectStorageQueueMetadata(
        ObjectStorageType storage_type_,
        const std::string & zookeeper_name_,
        const std::string & zookeeper_path_,
        const ObjectStorageQueueTableMetadata & table_metadata_,
        size_t cleanup_interval_min_ms_,
        size_t cleanup_interval_max_ms_,
        bool use_persistent_processing_nodes_,
        size_t persistent_processing_nodes_ttl_seconds_,
        size_t server_lock_owner_timeout_seconds_,
        size_t processing_state_cache_ttl_seconds_,
        size_t keeper_multiread_batch_size_,
        size_t metadata_cache_size_bytes_,
        size_t metadata_cache_size_elements_);

    ~ObjectStorageQueueMetadata();

    /// Startup background threads.
    void startup();
    /// Shutdown background threads.
    void shutdown();

    /// Check if metadata in keeper by `zookeeper_path` exists.
    /// If it does not exist - create it.
    /// If it already exists:
    /// - check that passed queue settings, columns, format are consistent
    /// with existing metadata in keeper;
    /// - adjust, if needed and allowed, passed queue settings according to
    /// what is in keeper (for example, processing_threads_num is adjustable,
    /// because its default depends on the CPU cores on the server);
    /// - if not `strict` or from a named collection, a table is loaded even if its source differs from keeper;
    /// - if keeper has no `source` (metadata written by an older version), save the table's `source` there;
    static ObjectStorageQueueTableMetadata syncWithKeeper(
        const String & zookeeper_name,
        const std::string & zookeeper_path,
        const ObjectStorageQueueSettings & settings,
        const ColumnsDescription & columns,
        const std::string & format,
        const ContextPtr & context,
        const ObjectStorageQueueTableMetadata::Source & source,
        bool strict,
        LoggerPtr log);
    /// Alter settings in keeper metadata
    /// (rewrites what we write in syncWithKeeper()).
    void alterSettings(const SettingsChanges & changes, const ContextPtr & context);

    /// Get object storage type: s3, azure, local, etc.
    ObjectStorageType getType() const { return storage_type; }
    /// Get base path to keeper metadata.
    std::string getPath() const { return zookeeper_path; }
    /// Get statuses (state, processed rows, processing time)
    /// of all files stored in FileStatusesCache cache.
    const FileStatusesCache & getFileStatusesCache() const { return local_file_statuses; }

    /// Get TableMetadata, which is the exact information we store in keeper.
    const ObjectStorageQueueTableMetadata & getTableMetadata() const { return table_metadata; }
    ObjectStorageQueueTableMetadata & getTableMetadata() { return table_metadata; }

    /// Create ObjectStorageQueueIFileMetadata object
    /// for the requested file.
    /// ObjectStorageQueueIFileMetadata (either Ordered or Unordered implementation)
    /// allows to manage metadata of a concrete file.
    /// `lock_owner` is the owner of the processing node which the object creates,
    /// see `getServerLockOwner`. Empty for an object which does not take the file for processing.
    FileMetadataPtr getFileMetadata(
        const std::string & path,
        ObjectStorageQueueOrderedFileMetadata::BucketInfoPtr bucket_info = {},
        const ObjectStorageQueueServerLockOwner & lock_owner = {});

    bool tryAcquireExclusiveProcessing(const std::string & path);
    void releaseExclusiveProcessing(const std::string & path);

    /// Register table in keeper metadata.
    /// active = false:
    ///     On each CREATE TABLE query we register it persistently in keeper
    ///     under a persistent node "zookeeper_path / registry".
    ///     This is needed to be able to know when we would have to delete all metadata in keeper.
    ///     Metadata can be deleted only by the last registered table.
    ///     FIXME: actually a race condition is possible here
    ///     (when we checked that we are the last table and started deleting the metadata
    ///     while someone else registered after we checked :/ )
    ///
    /// active = true:
    ///     We also want to register nodes only for a period when they are active.
    ///     For this we create ephemeral nodes in "zookeeper_path / registry / <node_info>"
    void registerNonActive(const StorageID & storage_id, bool & created_new_metadata);
    void registerActive(const StorageID & storage_id);

    /// Unregister table.
    /// Return the number of remaining (after unregistering) registered tables.
    void unregisterActive(const StorageID & storage_id);
    void unregisterNonActive(const StorageID & storage_id, bool remove_metadata_if_no_registered);
    Strings getRegistered(bool active);

    /// According to current *active* registered tables,
    /// check using a hash ring which table would process these paths.
    /// Leave only those paths which need to be processed by current table.
    void filterOutForProcessor(Strings & paths, const StorageID & storage_id) const;

    /// Method of Ordered mode parallel processing.
    bool useBucketsForProcessing() const;
    /// Get number of buckets in case of bucket-based processing.
    size_t getBucketsNum() const { return buckets_num; }
    ObjectStorageQueueBucketingMode getBucketingMode() const { return bucketing_mode; }
    /// Get bucket by file path in case of bucket-based processing.
    Bucket getBucketForPath(const std::string & path) const;
    static Bucket getBucketForPath(
        const std::string & path,
        size_t buckets_num,
        ObjectStorageQueueBucketingMode bucketing_mode,
        ObjectStorageQueuePartitioningMode partitioning_mode,
        const ObjectStorageQueueFilenameParser * parser);
    /// Acquire (take unique ownership of) bucket for processing.
    ObjectStorageQueueOrderedFileMetadata::BucketHolderPtr tryAcquireBucket(
        const Bucket & bucket, const ObjectStorageQueueServerLockOwner & lock_owner);

    const String & getZooKeeperName() const { return zookeeper_name; }
    std::shared_ptr<ZooKeeperWithFaultInjection> getZooKeeper() const { return getZooKeeper(log, zookeeper_name); }
    static std::shared_ptr<ZooKeeperWithFaultInjection> getZooKeeper(LoggerPtr log, const String & zookeeper_name);
    static ZooKeeperRetriesControl getKeeperRetriesControl(LoggerPtr log);
    /// A client for the keeper session which holds the cleanup lock. Throws if the session expired.
    static std::shared_ptr<ZooKeeperWithFaultInjection> getCleanupZooKeeper(const zkutil::ZooKeeper::Ptr & cleanup_session, LoggerPtr log);

    /// Set local ref count for metadata.
    void setMetadataRefCount(std::atomic<size_t> & ref_count_) { chassert(!metadata_ref_count); metadata_ref_count = &ref_count_; }

    ObjectStorageQueuePartitioningMode getPartitioningMode() const { return partitioning_mode; }
    const ObjectStorageQueueFilenameParser * getFilenameParser() const { return filename_parser.get(); }

    /// Compute StartAfter for ordered S3 listing when it is safe.
    std::optional<std::string> getStartAfterForListing() const;

    void updateSettings(const SettingsChanges & changes);

    std::pair<size_t, size_t> getCleanupIntervalMS() const { return {cleanup_interval_min_ms, cleanup_interval_max_ms }; }

    bool usePersistentProcessingNode() const { return use_persistent_processing_nodes; }
    size_t getPersistentProcessingNodeTTLSeconds() const { return persistent_processing_node_ttl_seconds; }

    /// The owner of the persistent locks which this server process takes,
    /// see `ObjectStorageQueueServerLockOwnerHolder`. Creates its node if needed.
    ObjectStorageQueueServerLockOwner getServerLockOwner() { return server_lock_owner.get(); }
    /// Update the owner node and find out if the owner was lost.
    void updateServerLockOwner() { server_lock_owner.update(); }
    /// Changes when this process finds out that it lost all its locks.
    size_t getServerLockOwnerGeneration() const { return server_lock_owner.getGeneration(); }
    size_t getServerLockOwnerTimeoutSeconds() const { return server_lock_owner.getTimeoutSeconds(); }
    size_t getProcessingStateCacheTTLSeconds() const { return processing_state_cache_ttl_seconds; }

    size_t getKeeperMultireadBatchSize() const { return keeper_multiread_batch_size; }

    /// Update the "newest object seen" watermark (used together with
    /// updateNewestCommittedTimestamp() to estimate per-table pipeline lag).
    /// `timestamp` is the object's own last-modified time, as reported by object storage.
    /// Tracked per `storage_id`, because this metadata object can be shared by several
    /// tables pointing at the same Keeper path.
    void updateNewestSeenTimestamp(time_t timestamp, const StorageID & storage_id);
    /// Update the "newest object committed" watermark, see updateNewestSeenTimestamp().
    void updateNewestCommittedTimestamp(time_t timestamp, const StorageID & storage_id);
    /// Forget both watermarks of the table and remove their metrics, so that a table which was shut down
    /// does not leave stale series. A later update starts again from an empty watermark.
    void removePipelineLagMetrics(const StorageID & storage_id);

private:
    void cleanupThreadFunc();
    void cleanupThreadFuncImpl();
    /// `cleanup_session` is the keeper session which holds the cleanup lock.
    /// All requests of a cleanup pass for locks and lock owners go to this session.
    void cleanupPersistentProcessingNodes(
        const std::string & cleanup_lock_path,
        const zkutil::ZooKeeper::Ptr & cleanup_session);
    static std::shared_ptr<ZooKeeperWithFaultInjection> addFaultInjection(const zkutil::ZooKeeper::Ptr & session, LoggerPtr log);
    /// Called when this process finds out that its lock owner was removed.
    void onServerLockOwnerLost();
    void cleanupTrackedNodes(const std::string & nodes_path, std::string_view description);

    void migrateToBucketsInKeeper(size_t value);

    void updateRegistryFunc();
    void updateRegistry(const DB::Strings & registered_);

    /// Get ID for the specified table which is used for active tables.
    static std::string getProcessorID(const StorageID & storage_id);

    ObjectStorageQueueTableMetadata table_metadata;
    const ObjectStorageType storage_type;
    const ObjectStorageQueueMode mode;
    const ObjectStorageQueueBucketingMode bucketing_mode;
    const ObjectStorageQueuePartitioningMode partitioning_mode;
    const std::string zookeeper_name;
    /// A Keeper path, not a filesystem path: kept as a UTF-8 `String` end to end, so that no
    /// `std::filesystem::path` round-trip can re-encode it or swap its separators.
    const std::string zookeeper_path;
    const size_t keeper_multiread_batch_size;

    const bool cleanup_processed_files = false;
    const bool cleanup_failed_files = false;
    const bool cleanup_processing_files = false;

    std::unique_ptr<ObjectStorageQueueFilenameParser> filename_parser;

    std::atomic<size_t> cleanup_interval_min_ms;
    std::atomic<size_t> cleanup_interval_max_ms;
    std::atomic<bool> use_persistent_processing_nodes;
    std::atomic<size_t> persistent_processing_node_ttl_seconds;
    std::atomic<size_t> processing_state_cache_ttl_seconds;

    /// Watermarks for the pipeline-lag metrics, see updateNewestSeenTimestamp().
    /// Keyed by `StorageID::getFullTableName()`, because this metadata object can be
    /// shared by several tables pointing at the same Keeper path.
    struct PipelineLagWatermarks
    {
        time_t newest_seen = 0;
        time_t newest_committed = 0;
    };
    std::mutex pipeline_lag_watermarks_mutex;
    std::unordered_map<String, PipelineLagWatermarks> pipeline_lag_watermarks;

    size_t buckets_num;
    std::unique_ptr<ThreadFromGlobalPool> update_registry_thread;

    LoggerPtr log;

    std::atomic_bool shutdown_called = false;
    std::atomic_bool startup_called = false;
    BackgroundSchedulePoolTaskHolder cleanup_task;

    ObjectStorageQueueServerLockOwnerHolder server_lock_owner;

    FileStatusesCache local_file_statuses;
    std::mutex exclusive_processing_paths_mutex;
    std::unordered_set<UInt128, UInt128TrivialHash> exclusive_processing_paths TSA_GUARDED_BY(exclusive_processing_paths_mutex);

    /// A set of currently known "active" servers.
    /// The set is updated by updateRegistryFunc().
    NameSet active_servers;
    /// Hash ring implementation.
    class ServersHashRing;
    /// Hash ring object.
    /// Can be updated by updateRegistryFunc(), when `active_servers` set changes.
    std::shared_ptr<ServersHashRing> active_servers_hash_ring;
    /// Guards `active_servers` and `active_servers_hash_ring`.
    mutable SharedMutex active_servers_mutex;

    /// Number of S3(Azure)Queue tables on the same
    /// clickhouse server instance referencing the same metadata object.
    std::atomic<size_t> * metadata_ref_count = nullptr;
};

using ObjectStorageQueueMetadataPtr = std::unique_ptr<ObjectStorageQueueMetadata>;

}
