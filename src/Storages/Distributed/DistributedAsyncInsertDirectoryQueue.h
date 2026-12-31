#pragma once

#include <mutex>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <IO/ReadBufferFromFile.h>
#include <Interpreters/Cluster.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/SettingsChanges.h>


namespace CurrentMetrics { class Increment; }

namespace DB
{

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;
class ISyncGuard;
using SyncGuardPtr = std::unique_ptr<ISyncGuard>;

class StorageDistributed;
class ActionBlocker;
class BackgroundSchedulePool;
class SettingsChanges;

class IProcessor;
using ProcessorPtr = std::shared_ptr<IProcessor>;

class ConnectionPoolWithFailover;
using ConnectionPoolWithFailoverPtr = std::shared_ptr<ConnectionPoolWithFailover>;

class ISource;

/** Queue for async INSERT Into Distributed engine (distributed_foreground_insert=0).
 *
 * Files are added from two places:
 * - from filesystem at startup (StorageDistributed::startup())
 * - on INSERT via DistributedSink
 *
 * Later, in background, those files will be send to the remote nodes.
 *
 * The behaviour of this queue can be configured via the following settings:
 * - distributed_background_insert_batch
 * - distributed_background_insert_split_batch_on_failure
 * - distributed_background_insert_sleep_time_ms
 * - distributed_background_insert_max_sleep_time_ms
 */
class DistributedAsyncInsertDirectoryQueue
{
    friend class DistributedAsyncInsertBatch;

public:
    DistributedAsyncInsertDirectoryQueue(
        StorageDistributed & storage_,
        const DiskPtr & disk_,
        const std::string & relative_path_,
        const std::string & name_,
        Cluster::Addresses addresses_,
        size_t clusters_version_,
        ConnectionPoolWithFailoverPtr pool_,
        ActionBlocker & monitor_blocker_,
        const BackgroundSchedulePoolPtr & bg_pool);

    ~DistributedAsyncInsertDirectoryQueue();

    /// `cluster` is the snapshot the addresses were read from. The pool is taken from that object,
    /// not from a later `StorageDistributed::getCluster`.
    static ConnectionPoolWithFailoverPtr createPool(const Cluster::Addresses & addresses, const Cluster & cluster, const StorageDistributed & storage);

    void updatePath(const std::string & new_relative_path);

    /// Rebuilds the connection pool if the clusters changed since the pool was built and the addresses or
    /// the connection parameters of this directory (`shardN_replicaM`) changed with them, e.g. after
    /// `ALTER CLUSTER` changed a host or the inter-server secret. Called by inserts and before every send,
    /// so a background send or `SYSTEM FLUSH DISTRIBUTED` of already queued files uses the new topology too.
    /// A send in progress finishes with the pool it started with. The queue keeps its single sender, so no
    /// file is sent twice, as it could be by a second queue over the same directory.
    /// If the cluster no longer exists (`DROP CLUSTER`) or no longer has this shard or replica, there is
    /// no new topology, and the pool is kept.
    void refreshPoolIfClustersChanged();

    void flushAllData(const SettingsChanges & settings_changes);

    void shutdownAndDropAllData();

    void shutdownWithoutFlush();

    static std::shared_ptr<ISource> createSourceFromFile(const String & file_name);

    /// For scheduling via DistributedSink.
    bool addFileAndSchedule(const std::string & file_path, size_t file_size, size_t ms);

    struct InternalStatus
    {
        std::exception_ptr last_exception;
        std::chrono::system_clock::time_point last_exception_time;

        size_t error_count = 0;

        size_t files_count = 0;
        size_t bytes_count = 0;

        size_t broken_files_count = 0;
        size_t broken_bytes_count = 0;
    };
    /// system.distribution_queue interface
    struct Status : InternalStatus
    {
        std::string path;
        bool is_blocked = false;
    };
    Status getStatus();

private:
    void run();

    bool hasPendingFiles() const;

    void initializeFilesFromDisk();
    /// Counts a failed attempt to send `file_path` (alone or as a part of a batch).
    /// Returns true if the file has reached `background_insert_max_retries` and must be marked as broken.
    bool registerFailedAttempt(const std::string & file_path);
    static std::string getFailedAttemptsKey(const std::string & file_path);
    /// Set `force = true` if processing of files must be finished fully despite cancellation flag being set
    void processFiles(bool force, const SettingsChanges & settings_changes = {});
    void processFile(std::string & file_path, const SettingsChanges & settings_changes);
    void processFilesWithBatching(bool force, const SettingsChanges & settings_changes);

    void markAsBroken(const std::string & file_path);
    void markAsSend(const std::string & file_path);

    void updateSleepTime();

    SyncGuardPtr getDirectorySyncGuard(const std::string & path);

    std::string getLoggerName() const;

public:
    /// Backoff delay from error_count, saturating at max_sleep_time. Static and public for unit testing.
    static std::chrono::milliseconds calculateSleepTime(
        std::chrono::milliseconds default_sleep_time,
        std::chrono::milliseconds max_sleep_time,
        size_t error_count);

private:
    StorageDistributed & storage;
    /// Refreshes the pool (see `refreshPoolIfClustersChanged`) and returns it.
    ConnectionPoolWithFailoverPtr getPool();

    /// The name of the directory, it identifies the shard and the replica in the cluster.
    const std::string name;

    /// Serializes `refreshPoolIfClustersChanged`. Locked before `pool_mutex`.
    std::mutex refresh_mutex;
    /// The topology the current pool was built from.
    Cluster::Addresses addresses TSA_GUARDED_BY(refresh_mutex);
    size_t clusters_version TSA_GUARDED_BY(refresh_mutex);

    mutable std::mutex pool_mutex;
    ConnectionPoolWithFailoverPtr pool TSA_GUARDED_BY(pool_mutex);

    DiskPtr disk;
    std::string relative_path;
    std::string path;
    std::string broken_relative_path;
    std::string broken_path;

    const bool should_batch_inserts = false;
    const bool split_batch_on_failure = true;
    const bool dir_fsync = false;
    const size_t min_batched_block_size_rows = 0;
    const size_t min_batched_block_size_bytes = 0;

    /// This is pending data (due to some error) for should_batch_inserts==true
    std::string current_batch_file_path;
    /// This is pending data (due to some error) for should_batch_inserts==false
    std::string current_file;

    struct BatchHeader;
    struct Batch;

    std::mutex status_mutex;

    InternalStatus status;

    /// The number of failed attempts to send each pending file (by its name), protected by `status_mutex`.
    /// It is kept only in memory: it starts from zero again after server restart or reattaching the table.
    std::unordered_map<std::string, size_t> failed_attempts_per_file;

    ConcurrentBoundedQueue<std::string> pending_files;

    const std::chrono::milliseconds default_sleep_time;
    std::chrono::milliseconds sleep_time;
    const std::chrono::milliseconds max_sleep_time;
    /// 0 - unlimited.
    const size_t max_retries = 0;
    std::chrono::time_point<std::chrono::system_clock> last_decrease_time {std::chrono::system_clock::now()};
    std::mutex mutex;
    LoggerPtr log;
    ActionBlocker & monitor_blocker;

    BackgroundSchedulePoolTaskHolder task_handle;

    CurrentMetrics::Increment metric_pending_bytes;
    CurrentMetrics::Increment metric_pending_files;
    CurrentMetrics::Increment metric_broken_bytes;
    CurrentMetrics::Increment metric_broken_files;
};

}
