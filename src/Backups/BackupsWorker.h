#pragma once

#include "config.h"
#include <Backups/BackupOperationInfo.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadPool_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Core/UUID.h>
#include <Parsers/IAST_fwd.h>

#include <chrono>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <base/sanitizer_defs.h>


namespace Poco::Util { class AbstractConfiguration; }

namespace DB
{
class ASTBackupQuery;
struct BackupSettings;
struct RestoreSettings;
struct BackupInfo;
class IBackupCoordination;
class IRestoreCoordination;
class IBackup;
using BackupMutablePtr = std::shared_ptr<IBackup>;
using BackupPtr = std::shared_ptr<const IBackup>;
class IBackupEntry;
using BackupEntryPtr = std::shared_ptr<const IBackupEntry>;
using BackupEntries = std::vector<std::pair<String, BackupEntryPtr>>;
struct BackupFileInfosAndEntries;
class BackupConcurrencyCounters;
using DataRestoreTasks = std::vector<std::function<void()>>;
struct ReadSettings;
class BackupLog;
class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class ProcessList;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
class AccessRightsElements;
struct ZooKeeperRetriesInfo;


/// Manager of backups and restores: executes backups and restores' threads in the background.
/// Keeps information about backups and restores started in this session.
class BackupsWorker
{
public:
    using TimePoint = std::chrono::steady_clock::time_point;

    BackupsWorker(ContextMutablePtr global_context, size_t num_backup_threads, size_t num_restore_threads);
    ~BackupsWorker();

    /// Waits until all tasks have been completed.
    void shutdown();

    /// Makes start() refuse new operations from now on. Never reset.
    void stopAcceptingNewOperations();

    /// Starts executing a BACKUP or RESTORE query. Returns ID of the operation.
    /// For asynchronous operations the function throws no exceptions on failure usually,
    /// call getInfo() on a returned operation id to check for errors.
    std::pair<BackupOperationID, BackupStatus> start(const ASTPtr & backup_or_restore_query, ContextMutablePtr context);

    /// Waits until the specified backup or restore operation finishes or stops.
    /// The function returns immediately if the operation is already finished.
    BackupStatus wait(const BackupOperationID & backup_or_restore_id, bool rethrow_exception = true);

    /// Waits for a backup `TO Client`, which is sent through the connection of the query `query_context` while the thread
    /// of the query waits here. The thread sends an empty chunk to the client now and then: the client gets nothing
    /// else while the backup waits for a free thread or collects its files, and it must not take the silence
    /// for a server that has stopped answering.
    /// The record of such a backup is not kept after it has ended: it is one of the many transfers of data to another
    /// server (`ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`), and `system.backup_log` has it.
    /// It is kept if the server is waiting for the operations or is canceling them, which it does by their IDs.
    BackupStatus waitForBackupToClient(const BackupOperationID & backup_id, const ContextPtr & query_context);

    /// Waits until all running backup and restore operations finish or stop.
    void waitAll();

    /// Cancels the specified backup or restore operation.
    /// The function does nothing if this operation has already finished.
    BackupStatus cancel(const BackupOperationID & backup_or_restore_id, bool wait_ = true);

    /// Cancels all running backup and restore operations.
    /// Returns false if `deadline` was reached while some of them were still running.
    bool cancelAll(bool wait_ = true, std::optional<TimePoint> deadline = {});

    /// Returns true if some operation has not reached a final status yet. Never waits.
    bool hasUnfinishedOperations() const;

    BackupOperationInfo getInfo(const BackupOperationID & id) const;
    std::vector<BackupOperationInfo> getAllInfos() const;

    /// Adds the data of the table `table_name_in_backup` of a backup, which the caller has opened, to the existing
    /// table `table_name`, and returns when it is done. The definitions of the two tables do not have to be the same:
    /// the caller decides if the data fits.
    /// The backup can be one that gives its files only in order (`BackupStreamReader`): the restore tasks run one by one.
    /// It is a part of the query of the caller, such as `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`,
    /// not an operation of its own, so it does not appear in `system.backups`.
    /// `time_zone_of_table_in_backup` is the time zone of the server that the table of the backup belongs to,
    /// see `RestoreSettings::time_zone_of_another_table`.
    void restoreTableDataFromOpenedBackup(
        const BackupPtr & backup,
        const String & database_name_in_backup,
        const String & table_name_in_backup,
        const String & database_name,
        const String & table_name,
        const String & time_zone_of_table_in_backup,
        const ContextMutablePtr & context);

#if CLICKHOUSE_CLOUD
    void unlockSnapshot(ASTPtr unlock_query, ContextPtr context);
#endif

private:
    std::pair<BackupOperationID, BackupStatus> startMakingBackup(const ASTPtr & query, const ContextPtr & context);
    struct BackupStarter;

    BackupMutablePtr openBackupForWriting(
        const BackupInfo & backup_info,
        const BackupSettings & backup_settings,
        std::shared_ptr<IBackupCoordination> backup_coordination,
        const ContextPtr & context) const;

    void doBackup(
        BackupMutablePtr backup,
        const boost::intrusive_ptr<ASTBackupQuery> & backup_query,
        const BackupOperationID & backup_id,
        const BackupSettings & backup_settings,
        std::shared_ptr<IBackupCoordination> backup_coordination,
        ContextMutablePtr context,
        bool on_cluster,
        const ClusterPtr & cluster);

    enum class ThreadPoolId : uint8_t;

    /// Builds file infos for specified backup entries. They are returned rather than published to the
    /// coordination, so that the caller can inspect them before other hosts can see them. Consumes
    /// `backup_entries`: the entries come back without their names, which are now in the file infos.
    BackupFileInfosAndEntries buildFileInfosForBackupEntries(const BackupPtr & backup, BackupEntries && backup_entries, const ReadSettings & read_settings, std::shared_ptr<IBackupCoordination> backup_coordination, ThreadPoolId thread_pool_id, QueryStatusPtr process_list_element);

    /// Write backup entries to an opened backup. They are named by the file infos in the coordination.
    void writeBackupEntries(BackupMutablePtr backup, std::vector<BackupEntryPtr> && backup_entries, const BackupOperationID & backup_id, std::shared_ptr<IBackupCoordination> backup_coordination, bool is_internal_backup, ThreadPoolId thread_pool_id, QueryStatusPtr process_list_element);

    std::pair<BackupOperationID, BackupStatus> startRestoring(const ASTPtr & query, ContextMutablePtr context);
    struct RestoreStarter;

    BackupPtr openBackupForReading(const BackupInfo & backup_info, const RestoreSettings & restore_settings, const ContextPtr & context) const;

#if CLICKHOUSE_CLOUD
    BackupMutablePtr openBackupForUnlockSnapshot(const BackupInfo & backup_info, const ContextPtr & context) const;
#endif

    void doRestore(
        const boost::intrusive_ptr<ASTBackupQuery> & restore_query,
        const BackupOperationID & restore_id,
        const BackupInfo & backup_info,
        RestoreSettings restore_settings,
        std::shared_ptr<IRestoreCoordination> restore_coordination,
        ContextMutablePtr context,
        bool on_cluster,
        const ClusterPtr & cluster);

    std::shared_ptr<IBackupCoordination>
    makeBackupCoordination(bool on_cluster, const BackupSettings & backup_settings, const ContextPtr & context, bool is_stored = true) const;
    std::shared_ptr<IRestoreCoordination> makeRestoreCoordination(bool on_cluster, const RestoreSettings & restore_settings, const ContextPtr & context) const;

    /// Sends a BACKUP or RESTORE query to other hosts.
    void sendQueryToOtherHosts(const ASTBackupQuery & backup_or_restore_query, const ClusterPtr & cluster,
        size_t only_shard_num, size_t only_replica_num, ContextMutablePtr context, const AccessRightsElements & access_to_check,
        const ZooKeeperRetriesInfo & retries_info) const;

    std::pair<bool, BackupStatus> addInfo(const BackupOperationID & id, const String & name, const String & base_backup_name, const String & query_id,
                                          bool internal, QueryStatusPtr process_list_element, BackupStatus status, std::map<String, String> settings);

    /// Waits for one operation. `reached_final_status` is set to false if `deadline` was reached first.
    BackupStatus waitImpl(const BackupOperationID & backup_or_restore_id, bool rethrow_exception,
                          std::optional<TimePoint> deadline, bool & reached_final_status);

    /// `infos_mutex` must be locked.
    std::vector<BackupOperationID> getUnfinishedOperations() const;

    /// Waits for each of `operations`. Returns false and logs the stragglers if `deadline` was reached.
    bool waitForOperations(const std::vector<BackupOperationID> & operations, std::optional<TimePoint> deadline);

    /// Stores the settings effectively used by the backup engine's reader/writer for the given operation.
    void setEngineSettings(const BackupOperationID & id, std::map<String, String> engine_settings);

    NO_SANITIZE_UNSIGNED_OVERFLOW
    void setStatus(const BackupOperationID & id, BackupStatus status, bool throw_if_error = true);
    void setStatusSafe(const String & id, BackupStatus status) { setStatus(id, status, false); }
    void setNumFilesAndSize(const BackupOperationID & id, size_t num_files, UInt64 total_size, size_t num_entries,
                            UInt64 uncompressed_size, UInt64 compressed_size, size_t num_read_files, UInt64 num_read_bytes);

    ThreadPool & getThreadPool(ThreadPoolId thread_pool_id);

    /// Waits for some time if `test_inject_sleep` is true.
    void maybeSleepForTesting() const;

    class ThreadPools;
    std::unique_ptr<ThreadPools> thread_pools;

    const bool allow_concurrent_backups;
    const bool allow_concurrent_restores;
    const bool shutdown_wait_backups_and_restores;
    const bool remove_backup_files_after_failure;
    const bool test_randomize_order;
    const bool test_inject_sleep;

    LoggerPtr log;

    struct ExtendedOperationInfo
    {
        BackupOperationInfo info;
        QueryStatusPtr process_list_element; /// to cancel this operation if we want to
    };

    std::unordered_map<BackupOperationID, ExtendedOperationInfo> infos;

    /// Guarded by `infos_mutex`, so that it is read in the same critical section as the `infos`
    /// insertion it gates: once set, nothing can be added to `infos` afterwards.
    bool refuse_new_operations = false;

    /// Guarded by `infos_mutex`. The number of callers that have taken the list of the unfinished operations
    /// and are going to wait for them or to cancel them by their IDs (`waitAll`, `cancelAll`).
    /// No record is removed from `infos` meanwhile, see `waitForBackupToClient`.
    size_t num_holders_of_unfinished_operations = 0;

    std::condition_variable status_changed;
    std::atomic<size_t> num_active_backups = 0;
    std::atomic<size_t> num_active_restores = 0;
    mutable std::mutex infos_mutex;

    std::shared_ptr<BackupLog> backup_log;
    ProcessList & process_list;

    std::unique_ptr<BackupConcurrencyCounters> concurrency_counters;
};

}
