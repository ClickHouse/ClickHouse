#include <Backups/BackupsWorker.h>

#include <Backups/BackupConcurrencyCheck.h>
#include <Backups/BackupCoordinationLocal.h>
#include <Backups/BackupCoordinationOnCluster.h>
#include <Backups/BackupCoordinationStage.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupFactory.h>
#include <Backups/BackupFileInfo.h>
#include <Backups/BackupInMemory.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupSettings.h>
#include <Backups/BackupUtils.h>
#include <Backups/IBackupEntry.h>
#include <Backups/RestoreCoordinationLocal.h>
#include <Backups/RestoreCoordinationOnCluster.h>
#include <Backups/RestoreSettings.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/UUID.h>
#if CLICKHOUSE_CLOUD
#include <Backups/BackupsHelper.h>
#endif
#include <Common/FailPoint.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLWorker.h>
#include <Interpreters/BackupLog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Parsers/ASTBackupQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ASTFunction.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/CurrentMetrics.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/scope_guard_safe.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadPoolTaskTracker.h>
#include <Common/thread_local_rng.h>
#include <Common/formatReadable.h>
#include <Common/ThrottlerArray.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/iota.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <base/insertAtEnd.h>

#include <ranges>


#include <Parsers/ASTAlterQuery.h>
#include <base/sanitizer_defs.h>

namespace CurrentMetrics
{
    extern const Metric BackupsThreads;
    extern const Metric BackupsThreadsActive;
    extern const Metric BackupsThreadsScheduled;
    extern const Metric RestoreThreads;
    extern const Metric RestoreThreadsActive;
    extern const Metric RestoreThreadsScheduled;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 readonly;
    extern const SettingsBool resumable_backup_from_snapshot;
}

namespace ServerSetting
{
    extern const ServerSettingsBool shutdown_wait_backups_and_restores;
}

namespace FailPoints
{
    extern const char backup_fail_writing_file[];
    extern const char backup_pause_before_writing_file[];
    extern const char backup_pause_on_start[];
    extern const char backups_hold_registration_until_ddl_worker_stops[];
    extern const char backups_pause_before_publishing_progress[];
    extern const char restore_pause_before_publishing_final_progress[];
    extern const char restore_pause_on_start[];
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int UNFINISHED;
    extern const int WRONG_BACKUP_SETTINGS;
}

using OperationID = BackupOperationID;
namespace Stage = BackupCoordinationStage;

namespace
{
    bool isFinishedSuccessfully(BackupStatus status)
    {
        return (status == BackupStatus::BACKUP_CREATED) || (status == BackupStatus::RESTORED);
    }

    bool isFailed(BackupStatus status)
    {
        return (status == BackupStatus::BACKUP_FAILED) || (status == BackupStatus::RESTORE_FAILED);
    }

    bool isCancelled(BackupStatus status)
    {
        return (status == BackupStatus::BACKUP_CANCELLED) || (status == BackupStatus::RESTORE_CANCELLED);
    }

    bool isFailedOrCancelled(BackupStatus status)
    {
        return isFailed(status) || isCancelled(status);
    }

    bool isFinalStatus(BackupStatus status)
    {
        return isFinishedSuccessfully(status) || isFailedOrCancelled(status);
    }

    bool isBackupStatus(BackupStatus status)
    {
        return (status == BackupStatus::CREATING_BACKUP) || (status == BackupStatus::BACKUP_CREATED) || (status == BackupStatus::BACKUP_FAILED) || (status == BackupStatus::BACKUP_CANCELLED);
    }

    BackupStatus getBackupStatusFromCurrentException()
    {
        if (getCurrentExceptionCode() == ErrorCodes::QUERY_WAS_CANCELLED || getCurrentExceptionCode() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            return BackupStatus::BACKUP_CANCELLED;
        return BackupStatus::BACKUP_FAILED;
    }

    BackupStatus getRestoreStatusFromCurrentException()
    {
        if (getCurrentExceptionCode() == ErrorCodes::QUERY_WAS_CANCELLED || getCurrentExceptionCode() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
            return BackupStatus::RESTORE_CANCELLED;
        return BackupStatus::RESTORE_FAILED;
    }

    /// Used to change num_active_backups.
    size_t getNumActiveBackupsChange(BackupStatus status)
    {
        return status == BackupStatus::CREATING_BACKUP;
    }

    /// Used to change num_active_restores.
    size_t getNumActiveRestoresChange(BackupStatus status)
    {
        return status == BackupStatus::RESTORING;
    }

    /// Lets other hosts know that the current host has finished its work successfully.
    /// The initiator waits for other hosts first, and then removes the coordination info.
    void finishCoordinationOnSuccess(IBackupOrRestoreCoordination & coordination, bool is_internal)
    {
        if (!is_internal)
            coordination.waitOtherHostsFinish(/* throw_if_error = */ true);

        /// Let other hosts know that the current host has finished its work.
        coordination.finish(/* throw_if_error = */ true);

        if (!is_internal)
        {
            /// All the hosts working on this backup or restore have finished their work, so we can remove the coordination info now.
            if (!coordination.allHostsFinished())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "All hosts should have finished their work by this point");
            coordination.cleanup(/* throw_if_error = */ true);
        }
    }

    /// Lets other hosts know that the current host has encountered an error and has finished its work.
    void reportErrorAndFinish(IBackupOrRestoreCoordination & coordination, std::exception_ptr exception, bool is_internal)
    {
        /// Let other hosts know we got an error.
        coordination.setError(std::move(exception), /* throw_if_error = */ false);

        /// Let other hosts know that the current host has finished its work.
        /// We do that only if the error is set to prevent other hosts from thinking that the current host has finished successfully.
        if (coordination.isErrorSet())
        {
            if (!is_internal && coordination.isQuerySentToOtherHosts())
                coordination.waitOtherHostsFinish(/* throw_if_error = */ false);
            coordination.finish(/* throw_if_error = */ false);
        }
    }

    /// Returns true if the backup or restore has failed and the current host is the last host which was working on it,
    /// so it's fine to remove what it has left behind.
    bool mayCleanupAfterError(const IBackupOrRestoreCoordination & coordination)
    {
        return coordination.isErrorSet()
            && (coordination.isQuerySentToOtherHosts() ? coordination.allHostsFinished() : coordination.finished());
    }

    /// A host fills the unqualified names from its address's `default_database`, or else from its own
    /// default database, so without an address default they are resolved here, as `executeDDLQueryOnCluster` does.
    void setCurrentDatabaseForOtherHosts(
        ASTBackupQuery & query, const Cluster & cluster, size_t shard_num, size_t replica_num, const String & current_database)
    {
        bool with_default_database = false;
        bool without_default_database = false;
        for (const auto * address : cluster.filterAddressesByShardOrReplica(shard_num, replica_num))
            (address->default_database.empty() ? without_default_database : with_default_database) = true;

        if (!without_default_database)
            return;

        if (with_default_database
            && std::ranges::any_of(query.elements, [](const auto & element) { return element.hasEmptyDatabaseNames(); }))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mixed local default DB and shard default DB in DDL query");

        query.setCurrentDatabase(current_database);
    }

    /// A base backup is only ever opened for reading, lazily, and an internal leg's context has no user,
    /// so an explicitly requested one is authorized here: as the real user, before the query is
    /// distributed.
    void checkAccessToExplicitBaseBackup(
        const BackupInfo & backup_info,
        const std::optional<BackupInfo> & base_backup_info,
        bool use_same_s3_credentials_for_base_backup,
        bool is_internal,
        const ContextPtr & context)
    {
        if (!base_backup_info || is_internal)
            return;

        /// Authorize the locator that will actually be opened: `BackupImpl::getBaseBackupUnlocked`
        /// fills the credentials from the outer locator first, so a base missing them is not malformed.
        BackupInfo effective_base_backup_info = *base_backup_info;
        if (use_same_s3_credentials_for_base_backup && backup_info.canCopyS3CredentialsTo(effective_base_backup_info, context))
            backup_info.copyS3CredentialsTo(effective_base_backup_info, context);

        BackupFactory::instance().checkSourceAccess(effective_base_backup_info, context, IBackup::OpenMode::READ);
    }

    /// The hosts of `RESTORE ON CLUSTER` open the base backups with no user, so the initiator opens the chain, authorizing each base.
    void openBaseBackupChain(const BackupPtr & backup, const QueryStatusPtr & process_list_element)
    {
        for (auto base_backup = backup->getBaseBackup(); base_backup; base_backup = base_backup->getBaseBackup())
        {
            if (process_list_element)
                process_list_element->checkTimeLimit();
        }
    }

    /// We use slightly different read and write settings for backup/restore
    /// with a separate throttler and limited usage of filesystem cache.
    ReadSettings getReadSettingsForBackup(const ContextPtr & context, const BackupSettings & backup_settings)
    {
        auto read_settings = context->getReadSettings();
        addThrottler(read_settings.remote_throttler, context->getBackupsThrottler());
        addThrottler(read_settings.local_throttler, context->getBackupsThrottler());
        read_settings.enable_filesystem_cache = backup_settings.read_from_filesystem_cache;
        read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = backup_settings.read_from_filesystem_cache;
        return read_settings;
    }

    WriteSettings getWriteSettingsForBackup(const ContextPtr & context)
    {
        auto write_settings = context->getWriteSettings();
        write_settings.enable_filesystem_cache_on_write_operations = false;
        return write_settings;
    }

    ReadSettings getReadSettingsForRestore(const ContextPtr & context)
    {
        auto read_settings = context->getReadSettings();
        addThrottler(read_settings.remote_throttler, context->getBackupsThrottler());
        addThrottler(read_settings.local_throttler, context->getBackupsThrottler());
        read_settings.enable_filesystem_cache = false;
        read_settings.read_through_distributed_cache = false;
        read_settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = false;
        return read_settings;
    }

    WriteSettings getWriteSettingsForRestore(const ContextPtr & context)
    {
        auto write_settings = context->getWriteSettings();
        write_settings.enable_filesystem_cache_on_write_operations = false;
        return write_settings;
    }
}


/// We have to use multiple thread pools because
/// 1) there should be separate thread pools for BACKUP and RESTORE;
/// 2) a task from a thread pool can't wait another task from the same thread pool. (Because if it schedules and waits
/// while the thread pool is still occupied with the waiting task then a scheduled task can be never executed).
enum class BackupsWorker::ThreadPoolId : uint8_t
{
    /// Making a list of files to copy or copying those files.
    BACKUP,

    /// Dedicated pool for creating lightweight snapshots, so it is not starved by a concurrent heavy BACKUP sharing the BACKUP pool.
    CREATE_SNAPSHOT,

    /// Creating of tables and databases during RESTORE and filling them with data.
    RESTORE,

    /// We need background threads for ASYNC backups and restores.
    ASYNC_BACKGROUND_BACKUP,
    ASYNC_BACKGROUND_RESTORE,

    /// Dedicated async-starter pool for lightweight snapshot creation, so a snapshot's top-level operation is not starved by a concurrent heavy BACKUP occupying ASYNC_BACKGROUND_BACKUP.
    ASYNC_BACKGROUND_CREATE_SNAPSHOT,

    /// We need background threads for coordination workers (see BackgroundCoordinationStageSync).
    ON_CLUSTER_COORDINATION_BACKUP,
    ON_CLUSTER_COORDINATION_RESTORE,

    /// We need separate threads for internal backups and restores.
    /// An internal backup is a helper backup invoked on some shard and replica by a BACKUP ON CLUSTER command,
    /// (see BackupSettings.internal); and the same for restores.
    ASYNC_BACKGROUND_INTERNAL_BACKUP,
    ASYNC_BACKGROUND_INTERNAL_RESTORE,
    ON_CLUSTER_COORDINATION_INTERNAL_BACKUP,
    ON_CLUSTER_COORDINATION_INTERNAL_RESTORE,

    /// Remove locks of snapshot from keeper and unused object
    UNLOCK_SNAPSHOT,
};


/// Keeps thread pools for BackupsWorker.
class BackupsWorker::ThreadPools
{
public:
    ThreadPools(size_t num_backup_threads_, size_t num_restore_threads_)
        : num_backup_threads(num_backup_threads_), num_restore_threads(num_restore_threads_)
    {
    }

    /// Returns a thread pool, creates it if it's not created yet.
    ThreadPool & getThreadPool(ThreadPoolId thread_pool_id)
    {
        std::lock_guard lock{mutex};
        auto it = thread_pools.find(thread_pool_id);
        if (it != thread_pools.end())
            return *it->second;

        CurrentMetrics::Metric metric_threads;
        CurrentMetrics::Metric metric_active_threads;
        CurrentMetrics::Metric metric_scheduled_threads;
        size_t max_threads = 0;

        /// What to do with a new job if a corresponding thread pool is already running `max_threads` jobs:
        /// `use_queue == true` - put into the thread pool's queue,
        /// `use_queue == false` - schedule() should wait until some of the jobs finish.
        bool use_queue = false;

        switch (thread_pool_id)
        {
            case ThreadPoolId::BACKUP:
            case ThreadPoolId::CREATE_SNAPSHOT:
            case ThreadPoolId::ASYNC_BACKGROUND_BACKUP:
            case ThreadPoolId::ASYNC_BACKGROUND_CREATE_SNAPSHOT:
            case ThreadPoolId::ON_CLUSTER_COORDINATION_BACKUP:
            case ThreadPoolId::ASYNC_BACKGROUND_INTERNAL_BACKUP:
            case ThreadPoolId::ON_CLUSTER_COORDINATION_INTERNAL_BACKUP:
            {
                metric_threads = CurrentMetrics::BackupsThreads;
                metric_active_threads = CurrentMetrics::BackupsThreadsActive;
                metric_scheduled_threads = CurrentMetrics::BackupsThreadsScheduled;
                max_threads = num_backup_threads;
                /// We don't use thread pool queues for thread pools with a lot of tasks otherwise that queue could be memory-wasting.
                use_queue = (thread_pool_id != ThreadPoolId::BACKUP && thread_pool_id != ThreadPoolId::CREATE_SNAPSHOT);
                break;
            }

            case ThreadPoolId::RESTORE:
            case ThreadPoolId::UNLOCK_SNAPSHOT:
            case ThreadPoolId::ASYNC_BACKGROUND_RESTORE:
            case ThreadPoolId::ON_CLUSTER_COORDINATION_RESTORE:
            case ThreadPoolId::ASYNC_BACKGROUND_INTERNAL_RESTORE:
            case ThreadPoolId::ON_CLUSTER_COORDINATION_INTERNAL_RESTORE:
            {
                metric_threads = CurrentMetrics::RestoreThreads;
                metric_active_threads = CurrentMetrics::RestoreThreadsActive;
                metric_scheduled_threads = CurrentMetrics::RestoreThreadsScheduled;
                max_threads = num_restore_threads;
                use_queue = true;
                break;
            }
        }

        /// We set max_free_threads = 0 because we don't want to keep any threads if there is no BACKUP or RESTORE query running right now.
        chassert(max_threads != 0);
        size_t max_free_threads = 0;
        size_t queue_size = use_queue ? 0 : max_threads;
        auto thread_pool = std::make_unique<ThreadPool>(metric_threads, metric_active_threads, metric_scheduled_threads, max_threads, max_free_threads, queue_size);
        it = thread_pools.emplace(thread_pool_id, std::move(thread_pool)).first;
        return *it->second;
    }

    /// Waits for all threads to finish.
    void wait()
    {
        auto wait_sequence = {
            /// ASYNC_BACKGROUND_BACKUP must be before ASYNC_BACKGROUND_INTERNAL_BACKUP,
            /// ASYNC_BACKGROUND_RESTORE must be before ASYNC_BACKGROUND_INTERNAL_RESTORE,
            /// and everything else is after those ones.
            ThreadPoolId::ASYNC_BACKGROUND_BACKUP,
            ThreadPoolId::ASYNC_BACKGROUND_RESTORE,
            ThreadPoolId::ASYNC_BACKGROUND_CREATE_SNAPSHOT,
            ThreadPoolId::ASYNC_BACKGROUND_INTERNAL_BACKUP,
            ThreadPoolId::ASYNC_BACKGROUND_INTERNAL_RESTORE,
            /// Others:
            ThreadPoolId::BACKUP,
            ThreadPoolId::CREATE_SNAPSHOT,
            ThreadPoolId::RESTORE,
            ThreadPoolId::ON_CLUSTER_COORDINATION_BACKUP,
            ThreadPoolId::ON_CLUSTER_COORDINATION_INTERNAL_BACKUP,
            ThreadPoolId::ON_CLUSTER_COORDINATION_RESTORE,
            ThreadPoolId::ON_CLUSTER_COORDINATION_INTERNAL_RESTORE,
        };

        for (auto thread_pool_id : wait_sequence)
        {
            ThreadPool * thread_pool = nullptr;
            {
                std::lock_guard lock{mutex};
                auto it = thread_pools.find(thread_pool_id);
                if (it != thread_pools.end())
                    thread_pool = it->second.get();
            }
            if (thread_pool)
                thread_pool->wait();
        }
    }

private:
    const size_t num_backup_threads;
    const size_t num_restore_threads;
    std::map<ThreadPoolId, std::unique_ptr<ThreadPool>> thread_pools TSA_GUARDED_BY(mutex);
    std::mutex mutex;
};


BackupsWorker::BackupsWorker(ContextMutablePtr global_context, size_t num_backup_threads, size_t num_restore_threads)
    : thread_pools(std::make_unique<ThreadPools>(num_backup_threads, num_restore_threads))
    , allow_concurrent_backups(global_context->getConfigRefSlow().getBool("backups.allow_concurrent_backups", false))
    , allow_concurrent_restores(global_context->getConfigRefSlow().getBool("backups.allow_concurrent_restores", false))
    , shutdown_wait_backups_and_restores(global_context->getServerSettings()[ServerSetting::shutdown_wait_backups_and_restores])
    , remove_backup_files_after_failure(global_context->getConfigRefSlow().getBool("backups.remove_backup_files_after_failure", true))
    , test_randomize_order(global_context->getConfigRefSlow().getBool("backups.test_randomize_order", false))
    , test_inject_sleep(global_context->getConfigRefSlow().getBool("backups.test_inject_sleep", false))
    , log(getLogger("BackupsWorker"))
    , backup_log(global_context->getBackupLog())
    , process_list(global_context->getProcessList())
    , concurrency_counters(std::make_unique<BackupConcurrencyCounters>())
{
}


BackupsWorker::~BackupsWorker() = default;


ThreadPool & BackupsWorker::getThreadPool(ThreadPoolId thread_pool_id)
{
    return thread_pools->getThreadPool(thread_pool_id);
}


std::pair<OperationID, BackupStatus> BackupsWorker::start(const ASTPtr & backup_or_restore_query, ContextMutablePtr context)
{
    const ASTBackupQuery & backup_query = typeid_cast<const ASTBackupQuery &>(*backup_or_restore_query);
    if (backup_query.kind == ASTBackupQuery::Kind::BACKUP)
        return startMakingBackup(backup_or_restore_query, context);
    return startRestoring(backup_or_restore_query, context);
}


struct BackupsWorker::BackupStarter
{
    BackupsWorker & backups_worker;
    LoggerPtr log;
    boost::intrusive_ptr<ASTBackupQuery> backup_query;
    ContextPtr query_context; /// We have to keep `query_context` until the end of the operation because a pointer to it is stored inside the ThreadGroup we're using.
    ContextMutablePtr backup_context;
    BackupSettings backup_settings;
    BackupInfo backup_info;
    String backup_id;
    String backup_name_for_logging;
    bool on_cluster;
    bool is_internal_backup;
    std::shared_ptr<IBackupCoordination> backup_coordination;
    ClusterPtr cluster;
    BackupMutablePtr backup;
    std::shared_ptr<ProcessListEntry> process_list_element_holder;

    BackupStarter(BackupsWorker & backups_worker_, const ASTPtr & query_, const ContextPtr & context_)
        : backups_worker(backups_worker_)
        , log(backups_worker.log)
        , backup_query(boost::static_pointer_cast<ASTBackupQuery>(query_->clone()))
        , query_context(context_)
        , backup_context(Context::createCopy(query_context))
    {
        backup_settings = BackupSettings::fromBackupQuery(*backup_query);
        backup_context->makeQueryContext();

        /// `BACKUP ... ASYNC` works after the request has ended.
        backup_context->resetClientRequestCallbacks();

        /// A backup `TO Client` is sent through the connection of the request, which waits for the backup
        /// unless it is `ASYNC`.
        if (!backup_settings.async)
            backup_context->setClientBinaryDataCallback(query_context->getClientBinaryDataCallback());

        /// `makeQueryContext` above resets `backup_context` to a fresh, empty `QueryPrivilegesInfo`. Sharing
        /// the originating one accounts privileges checked on copies of `backup_context` to the BACKUP query,
        /// so they reach the `used_privileges`/`missing_privileges` columns of `system.query_log`.
        /// `QueryPrivilegesInfo` has its own mutex and is not a field a concurrent originating thread mutates.
        backup_context->setQueryPrivilegesInfo(query_context->getQueryPrivilegesInfoPtr());

        backup_info = BackupInfo::fromAST(*backup_query->backup_name);
        BackupFactory::instance().checkNewLocator(backup_info, backup_context);
        if (backup_settings.base_backup_info)
            BackupFactory::instance().checkNewLocator(*backup_settings.base_backup_info, backup_context);
        const bool resumable_backup_from_snapshot = backup_context->getSettingsRef()[Setting::resumable_backup_from_snapshot];
        if (resumable_backup_from_snapshot)
            throw Exception(
                ErrorCodes::WRONG_BACKUP_SETTINGS,
                "Setting `resumable_backup_from_snapshot` is only supported in ClickHouse Cloud");
        backup_name_for_logging = backup_info.toStringForLogging();
        is_internal_backup = backup_settings.internal;

        /// The "internal" option can only be used by a query that was initiated by another query (e.g., ON CLUSTER query).
        /// It should not be allowed for an initial query explicitly specified by a user.
        if (is_internal_backup && !query_context->isDDLOrOnClusterInternal())
            throw Exception(ErrorCodes::ACCESS_DENIED, "Setting 'internal' cannot be set explicitly");

        /// `backup_uuid` is how a backup proves that the lock file in the destination is its own:
        /// a user-chosen value could repeat the UUID of a backup in progress and take over its lock.
        /// Only queries initiated by another query may carry it (the initiator passes its UUID to them).
        if (backup_settings.backup_uuid && !query_context->isDDLOrOnClusterInternal())
            throw Exception(ErrorCodes::ACCESS_DENIED, "Setting 'backup_uuid' cannot be set explicitly");

        on_cluster = !backup_query->cluster.empty() || is_internal_backup;

        /// A backup `TO Client` is sent through the connection of this request while it waits for the backup.
        if (backup_info.backup_engine_name == "Client" && (on_cluster || backup_settings.async))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`BACKUP ... TO Client` cannot be `ASYNC` or `ON CLUSTER`: "
                "the backup is sent through the connection of the query while the query runs");

        if (!backup_settings.backup_part_name.empty())
        {
            const auto & elements = backup_query->elements;
            if (backup_info.backup_engine_name != "Client" || elements.size() != 1
                || elements.front().type != ASTBackupQuery::ElementType::TABLE || elements.front().partitions
                || elements.front().except_data || backup_settings.structure_only)
                throw Exception(ErrorCodes::WRONG_BACKUP_SETTINGS,
                    "`backup_part_name` requires `BACKUP TABLE ... TO Client` with a single table and no partition filter");
        }

        /// BackupCoordinationOnCluster doesn't pass the packing settings on, so packing would silently do nothing.
        if (on_cluster && backup_settings.backup_use_packed_format)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "backup_use_packed_format is not supported with ON CLUSTER yet");

        /// A lightweight snapshot stores files by object_key, which packing has no path for.
        if (backup_settings.backup_use_packed_format && backup_settings.experimental_lightweight_snapshot)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "backup_use_packed_format is not supported with experimental_lightweight_snapshot");

        /// deduplicate_files=0 has no data_file_index to pack by.
        if (backup_settings.backup_use_packed_format && !backup_settings.deduplicate_files)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "backup_use_packed_format is not supported with deduplicate_files=0");

        /// A file below backup_pack_min_size fits in one pack, which can exceed backup_pack_size by at most one index header and entry.
        if (backup_settings.backup_use_packed_format && backup_settings.backup_pack_min_size > backup_settings.backup_pack_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "backup_pack_min_size ({}) must not exceed backup_pack_size ({})",
                backup_settings.backup_pack_min_size, backup_settings.backup_pack_size);

#if CLICKHOUSE_CLOUD
        /// Covers the resumable `BACKUP FROM SNAPSHOT` too, which would write all packs again in every batch.
        if (backup_settings.backup_use_packed_format && backup_settings.base_snapshot_info)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "backup_use_packed_format is not supported with `BACKUP FROM SNAPSHOT`");
#endif

        if (!backup_settings.backup_uuid)
            backup_settings.backup_uuid = UUIDHelpers::generateV4();

        /// `backup_id` will be used as a key to the `infos` map, so it should be unique.
        if (!backup_settings.id.empty())
            backup_id = backup_settings.id;
        else
            backup_id = toString(*backup_settings.backup_uuid);

        /// We should avoid a collision if both internal and non-internal backups are on the same host.
        if (is_internal_backup)
            backup_id += "-internal-" + backup_settings.host_id;

        /// An internal backup must name data files like the initiator, which sends its generator unless it is the default.
        if (!is_internal_backup && backup_settings.data_file_name_generator == BackupDataFileNameGeneratorType::FirstFileName)
            backup_settings.data_file_name_generator = SettingFieldBackupDataFileNameGeneratorTypeTraits::fromString(
                backup_context->getConfigRefSlow().getString("backups.data_file_name_generator", ""));

        if (!backup_settings.data_file_name_prefix_length)
            backup_settings.data_file_name_prefix_length
                = backup_context->getConfigRefSlow().getUInt64("backups.data_file_name_prefix_length", 3);

        /// process_list_element_holder is used to make an element in ProcessList live while BACKUP is working asynchronously.
        auto process_list_element = backup_context->getProcessListElement();
        if (process_list_element)
            process_list_element_holder = process_list_element->getProcessListEntry();
    }

    std::pair<bool, BackupStatus> addInfo()
    {
        String base_backup_name;
        if (backup_settings.base_backup_info)
            base_backup_name = backup_settings.base_backup_info->toStringForLogging();

        auto process_list_element = backup_context->getProcessListElement();

        return backups_worker.addInfo(backup_id,
            backup_name_for_logging,
            base_backup_name,
            backup_context->getCurrentQueryId(),
            is_internal_backup,
            process_list_element,
            BackupStatus::CREATING_BACKUP,
            backup_settings.getSerializedSettings());
    }

    void doBackup()
    {
        FailPointInjection::pauseFailPoint(FailPoints::backup_pause_on_start);

        chassert(!backup_coordination);
        if (on_cluster && !is_internal_backup)
        {
            cluster = getClusterExpandingMacros(backup_query->cluster, backup_context);
            backup_settings.cluster_host_ids = cluster->getHostIDs();
            setCurrentDatabaseForOtherHosts(*backup_query, *cluster, backup_settings.shard_num, backup_settings.replica_num, backup_context->getCurrentDatabase());

            /// With `backup_named_collections` unset, a DATABASE or ALL element exports the named
            /// collections only if the user may read their values. That decision belongs to the
            /// initiating user, but with the default `distributed_ddl_use_initial_user_and_roles = false`
            /// the other hosts execute the dispatched query with full access and would always export, so
            /// it is taken here. A refusal is applied by excluding the table from the dispatched wildcard
            /// elements through `EXCEPT TABLES`, not by forwarding a resolved
            /// `backup_named_collections = false`: every host understands the long-established EXCEPT
            /// clause, while a host predating the setting would reject a query carrying it (e.g. during
            /// a rolling upgrade). The hosts executing the dispatched query trust the elements to carry
            /// this decision only when the initiator's backup coordination version shows it was taken;
            /// a query dispatched by an older initiator, which checks none of the rights the export
            /// requires, never exports the collections (see `backupNamedCollections`).
            if (!backup_settings.backup_named_collections.has_value()
                && BackupUtils::wildcardSelectionExportsSystemNamedCollections(backup_query->elements))
            {
                /// An element explicitly naming the table (without excluding its data) keeps its hard
                /// access requirement (see `getRequiredAccessToBackup`) whether or not the wildcard
                /// elements are rewritten, so the query is about to fail the access check: skip the
                /// warning and the rewrite. The element may be written unqualified, so it is checked
                /// against the effective database of every selected address, the same way the access
                /// check resolves it.
                bool explicitly_selected = false;
                for (const auto * address : cluster->filterAddressesByShardOrReplica(backup_settings.shard_num, backup_settings.replica_num))
                {
                    auto elements = backup_query->elements;
                    ASTBackupQuery::setCurrentDatabase(
                        elements, address->default_database.empty() ? backup_context->getCurrentDatabase() : address->default_database);
                    if (BackupUtils::explicitSelectionExportsSystemNamedCollections(elements))
                    {
                        explicitly_selected = true;
                        break;
                    }
                }

                if (!explicitly_selected)
                {
                    auto access = query_context->getAccess();
                    if (!access->isGranted(AccessFlags{AccessType::SHOW_NAMED_COLLECTIONS} | AccessFlags{AccessType::SHOW_NAMED_COLLECTIONS_SECRETS})
                        || !access->isGranted(AccessType::displaySecretsInShowAndSelect))
                    {
                        LOG_WARNING(
                            log,
                            "Not exporting the named collections to the backup: the initiating user has no rights to read "
                            "their values (`SHOW NAMED COLLECTIONS`, `SHOW NAMED COLLECTIONS SECRETS` and "
                            "`displaySecretsInShowAndSelect`). Set backup_named_collections = 1 to make this an error, or "
                            "backup_named_collections = 0 to silence this warning");
                        BackupUtils::excludeSystemNamedCollectionsFromWildcardSelection(backup_query->elements);
                    }
                }
            }
        }

        /// Check access rights before opening the backup destination (e.g., S3).
        /// This ensures we fail fast with a proper ACCESS_DENIED error instead of trying to connect to external storage first.
        /// For ON CLUSTER queries, access rights are checked in executeDDLQueryOnCluster() before distributing the query.
        if (!on_cluster)
        {
            backup_query->setCurrentDatabase(backup_context->getCurrentDatabase());
            auto required_access = BackupUtils::getRequiredAccessToBackup(backup_query->elements, backup_settings.backup_named_collections, backup_settings.backup_create_database_for_tables);
            query_context->checkAccess(required_access);
        }

        chassert(backup_settings.data_file_name_prefix_length);
        backup_coordination = backups_worker.makeBackupCoordination(
            on_cluster, backup_settings, backup_context, /* is_stored= */ backup_info.backup_engine_name != "Client");
        backup_coordination->startup();

        chassert(!backup);
        backup = backups_worker.openBackupForWriting(backup_info, backup_settings, backup_coordination, backup_context);

        backups_worker.doBackup(backup, backup_query, backup_id, backup_settings, backup_coordination, backup_context,
                                on_cluster, cluster);

        finishCoordinationOnSuccess(*backup_coordination, is_internal_backup);

        backup.reset();
        backup_coordination.reset();

        /// NOTE: setStatus is called after setNumFilesAndSize in order to have actual information in a backup log record
        LOG_INFO(log, "{} {} was created successfully", (is_internal_backup ? "Internal backup" : "Backup"), backup_name_for_logging);
        backups_worker.setStatus(backup_id, BackupStatus::BACKUP_CREATED);
    }

    void onException()
    {
        /// Something bad happened, the backup has not built.
        tryLogCurrentException(backups_worker.log, fmt::format("Failed to make {} {}",
                               (is_internal_backup ? "internal backup" : "backup"),
                               backup_name_for_logging));

        bool backup_is_corrupted = (backup && backup->setIsCorrupted());

        if (backup_coordination)
            reportErrorAndFinish(*backup_coordination, std::current_exception(), is_internal_backup);

        /// Remove files of the corrupted backup.
        bool can_remove_files_in_backup = backup && backup_is_corrupted
            && backup_coordination && mayCleanupAfterError(*backup_coordination);

        if (can_remove_files_in_backup && backups_worker.remove_backup_files_after_failure)
            backup->tryRemoveAllFiles();
        /// Files are kept, but a lock with nothing else to keep would fence the destination against every retry.
        else if (can_remove_files_in_backup && !on_cluster)
            backup->tryRemoveLockFileIfNothingWritten();

        backup.reset();

        /// It's fine to remove the coordination info if the current host is the last host which was working on this backup.
        bool should_cleanup_coordination = backup_coordination && mayCleanupAfterError(*backup_coordination);

        if (should_cleanup_coordination)
            backup_coordination->cleanup(/* throw_if_error = */ false);

        backup_coordination.reset();

        backups_worker.setStatusSafe(backup_id, getBackupStatusFromCurrentException());
    }
};


std::pair<BackupOperationID, BackupStatus> BackupsWorker::startMakingBackup(const ASTPtr & query, const ContextPtr & context)
{
    auto starter = std::make_shared<BackupStarter>(*this, query, context);

    auto [info_added, current_status] = starter->addInfo();
    if (!info_added)
        return {starter->backup_id, current_status};

    try
    {
        ThreadPoolId thread_pool_id = ThreadPoolId::ASYNC_BACKGROUND_BACKUP;
        ThreadName thread_name = ThreadName::BACKUP_ASYNC;
        if (starter->backup_settings.experimental_lightweight_snapshot)
        {
            /// Snapshot creation needs its own async-starter capacity: otherwise a concurrent heavy BACKUP can occupy all
            /// ASYNC_BACKGROUND_BACKUP threads and the snapshot's doBackup would never start (and so never reach CREATE_SNAPSHOT).
            thread_pool_id = ThreadPoolId::ASYNC_BACKGROUND_CREATE_SNAPSHOT;
            thread_name = ThreadName::SNAPSHOT_ASYNC;
        }
        else if (starter->is_internal_backup)
        {
            thread_pool_id = ThreadPoolId::ASYNC_BACKGROUND_INTERNAL_BACKUP;
            thread_name = ThreadName::BACKUP_ASYNC_INTERNAL;
        }
        auto schedule = threadPoolCallbackRunnerUnsafe<void>(thread_pools->getThreadPool(thread_pool_id), thread_name);

        schedule([starter]
            {
                auto component_guard = Coordination::setCurrentComponent("BackupStarter::doBackup");
                try
                {
                    starter->doBackup();
                }
                catch (const std::exception &)
                {
                    starter->onException();
                }
            },
            Priority{});

        return {starter->backup_id, current_status};
    }
    catch (...)
    {
        starter->onException();
        throw;
    }
}


BackupMutablePtr BackupsWorker::openBackupForWriting(
    const BackupInfo & backup_info,
    const BackupSettings & backup_settings,
    std::shared_ptr<IBackupCoordination> backup_coordination,
    const ContextPtr & context) const
{
    LOG_TRACE(log, "Opening backup for writing");
    BackupFactory::CreateParams backup_create_params;
    backup_create_params.open_mode = IBackup::OpenMode::WRITE;
    backup_create_params.context = context;
    backup_create_params.backup_info = backup_info;
    backup_create_params.base_backup_info = backup_settings.base_backup_info;
    checkAccessToExplicitBaseBackup(
        backup_info,
        backup_settings.base_backup_info,
        backup_settings.use_same_s3_credentials_for_base_backup,
        backup_settings.internal,
        context);
    backup_create_params.compression_method = backup_settings.compression_method;
    backup_create_params.compression_level = backup_settings.compression_level;
    backup_create_params.password = backup_settings.password;
    backup_create_params.s3_storage_class = backup_settings.s3_storage_class;
    backup_create_params.is_internal_backup = backup_settings.internal;
    backup_create_params.is_lightweight_snapshot = backup_settings.experimental_lightweight_snapshot;
    backup_create_params.backup_use_packed_format = backup_settings.backup_use_packed_format;
    backup_create_params.data_file_name_generator = backup_settings.data_file_name_generator;
    backup_create_params.backup_coordination = backup_coordination;
    backup_create_params.backup_uuid = backup_settings.backup_uuid;
    /// The logical backup id, not BackupStarter's `-internal-` suffixed infos-map key -- internal ON CLUSTER
    /// workers never write a manifest (writeBackupMetadata asserts !is_internal_backup), so this is the id readers see.
    backup_create_params.backup_id = backup_settings.id.empty() ? toString(*backup_settings.backup_uuid) : backup_settings.id;
    backup_create_params.deduplicate_files = backup_settings.deduplicate_files;
    backup_create_params.fsync_backup_files = backup_settings.fsync_backup_files;
    backup_create_params.allow_s3_native_copy = backup_settings.allow_s3_native_copy;
    backup_create_params.allow_azure_native_copy = backup_settings.allow_azure_native_copy;
    backup_create_params.use_same_s3_credentials_for_base_backup = backup_settings.use_same_s3_credentials_for_base_backup;
    backup_create_params.use_same_password_for_base_backup = backup_settings.use_same_password_for_base_backup;
    backup_create_params.azure_attempt_to_create_container = backup_settings.azure_attempt_to_create_container;
    backup_create_params.read_settings = getReadSettingsForBackup(context, backup_settings);
    backup_create_params.write_settings = getWriteSettingsForBackup(context);
    auto backup = BackupFactory::instance().createBackup(backup_create_params);
    LOG_INFO(log, "Opened backup for writing");
    return backup;
}


void BackupsWorker::doBackup(
    BackupMutablePtr backup,
    const boost::intrusive_ptr<ASTBackupQuery> & backup_query,
    const OperationID & backup_id,
    const BackupSettings & backup_settings,
    std::shared_ptr<IBackupCoordination> backup_coordination,
    ContextMutablePtr context,
    bool on_cluster,
    const ClusterPtr & cluster)
{
#if CLICKHOUSE_CLOUD
    if (backup_settings.experimental_lightweight_snapshot)
    {
        auto zookeeper = context->getGlobalContext()->getZooKeeper();
        if (zookeeper->exists(zkutil::joinZooKeeperPath(LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH, backup_id)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Backup ID {} has existed. Please unlock this backup or change another name", backup_id);
    }

    /// Fail fast, before collecting backup entries and building file infos for the whole table: a lightweight
    /// snapshot backup only references object keys in the original object storage and stores no data, so using
    /// it as the base of an incremental backup would compute diffs against data that is not present in the base.
    if (backup_settings.base_backup_info)
    {
        auto base_backup = backup->getBaseBackup();
        if (base_backup && !base_backup->getOriginalEndpoint().empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "A lightweight snapshot backup {} cannot be used as the base backup of an incremental backup",
                backup_settings.base_backup_info->toStringForLogging());
    }
#endif

    bool is_internal_backup = backup_settings.internal;

    /// Snapshot creation uses a dedicated thread pool so it is not starved by a concurrent heavy BACKUP occupying the shared BACKUP pool.
    const ThreadPoolId backup_thread_pool_id
        = backup_settings.experimental_lightweight_snapshot ? ThreadPoolId::CREATE_SNAPSHOT : ThreadPoolId::BACKUP;

    /// Record the engine's effective settings for observability (see `system.backups`).
    /// A non-internal `BACKUP ON CLUSTER` initiator only writes metadata/lock files locally; the data
    /// files are written by the per-host internal operations (which are filtered out of `system.backups`)
    /// and those hosts may use different endpoint or global settings. So the initiator's local writer does
    /// not represent the whole backup; omit the engine settings, as is done for incremental multi-engine backups.
    const bool is_on_cluster_initiator = on_cluster && !is_internal_backup;
    if (!is_on_cluster_initiator)
        setEngineSettings(backup_id, backup->getEngineSettings());

    maybeSleepForTesting();

    /// Write the backup.
    if (on_cluster && !is_internal_backup)
    {
        /// On a cluster whose addresses set `default_database`, the elements are sent to the other hosts
        /// unresolved, and each host fills empty database names in from its address's default database
        /// (see `DDLTask::setClusterInfo`), so an element written unqualified can select a different table
        /// on each host. Compute the required access per effective database, resolving the elements the
        /// way the addresses will, and authorize the union - the same way `doRestore` checks the restore
        /// rights per address. The hosts cannot be relied upon for these checks: with the default
        /// `distributed_ddl_use_initial_user_and_roles = false` they execute the query with full access.
        std::set<String> effective_databases;
        auto addresses = cluster->filterAddressesByShardOrReplica(backup_settings.shard_num, backup_settings.replica_num);
        for (const auto * address : addresses)
            effective_databases.insert(
                address->default_database.empty() ? context->getCurrentDatabase() : address->default_database);

        AccessRightsElements required_access;
        for (const auto & effective_database : effective_databases)
        {
            auto elements = backup_query->elements;
            ASTBackupQuery::setCurrentDatabase(elements, effective_database);
            insertAtEnd(required_access, BackupUtils::getRequiredAccessToBackup(elements, backup_settings.backup_named_collections, backup_settings.backup_create_database_for_tables));
        }

        /// Send the BACKUP query to other hosts.
        backup_settings.copySettingsToQuery(*backup_query);
        sendQueryToOtherHosts(*backup_query, cluster, backup_settings.shard_num, backup_settings.replica_num,
                              context, required_access, backup_coordination->getOnClusterInitializationKeeperRetriesInfo());
        context->onQueryExecutionStarted();
        backup_coordination->setQueryIsSentToOtherHosts();

        /// Wait until all the hosts have written their backup entries.
        backup_coordination->waitOtherHostsFinish(/* throw_if_error = */ true);
    }
    else
    {
        context->onQueryExecutionStarted();
        backup_query->setCurrentDatabase(context->getCurrentDatabase());

        auto read_settings = getReadSettingsForBackup(context, backup_settings);

        chassert(backup);
        chassert(backup_coordination);
        chassert(context);

        /// The entries without their names: building the file infos moves each name into the info it
        /// belongs to. Scoped so that the pairs are gone before the backup is written, and so that a
        /// reader of a name added between the two phases does not compile.
        std::vector<BackupEntryPtr> backup_entries;
        {
            /// Prepare backup entries.
            BackupEntries entries_with_names;
            {
                BackupEntriesCollector backup_entries_collector(
                    backup_query->elements,
                    backup_settings,
                    backup_id,
                    backup_coordination,
                    read_settings,
                    context,
                    getThreadPool(backup_thread_pool_id));
                entries_with_names = backup_entries_collector.run();
            }

            auto built = buildFileInfosForBackupEntries(
                backup, std::move(entries_with_names), read_settings, backup_coordination, backup_thread_pool_id,
                context->getProcessListElement());
            backup_coordination->addFileInfos(std::move(built.file_infos));
            backup_entries = std::move(built.entries);
        }

        /// Write the backup entries to the backup.
        writeBackupEntries(backup, std::move(backup_entries), backup_id, backup_coordination, is_internal_backup, backup_thread_pool_id, context->getProcessListElement());

        /// We have written our backup entries (there is no need to sync it with other hosts because it's the last stage).
        backup_coordination->setStage(Stage::COMPLETED, "", /* sync = */ false);
    }

    size_t num_files = 0;
    UInt64 total_size = 0;
    size_t num_entries = 0;
    UInt64 uncompressed_size = 0;
    UInt64 compressed_size = 0;

    /// Finalize backup (write its metadata).
    backup->finalizeWriting();
    if (!is_internal_backup)
    {
        num_files = backup->getNumFiles();
        total_size = backup->getTotalSize();
        num_entries = backup->getNumEntries();
        uncompressed_size = backup->getUncompressedSize();
        compressed_size = backup->getCompressedSize();
    }

#if CLICKHOUSE_CLOUD
    /// We need to commit the lightweight backup in keeper indicating the transaction of the backup is done.
    if (backup_settings.experimental_lightweight_snapshot && !is_internal_backup)
    {
        auto zookeeper = context->getGlobalContext()->getZooKeeper();
        zookeeper->create(zkutil::joinZooKeeperPath(LIGHTWEIGHT_SNAPSHOT_COMMIT_PATH, backup_id), "", zkutil::CreateMode::Persistent);
        LOG_INFO(log, "Snapshot {} has been created", backup_id);
    }
#endif

    /// NOTE: we need to update metadata again after backup->finalizeWriting(), because backup metadata is written there.
    setNumFilesAndSize(backup_id, num_files, total_size, num_entries, uncompressed_size, compressed_size, 0, 0);
}


BackupFileInfosAndEntries BackupsWorker::buildFileInfosForBackupEntries(const BackupPtr & backup, BackupEntries && backup_entries, const ReadSettings & read_settings, std::shared_ptr<IBackupCoordination> backup_coordination, ThreadPoolId thread_pool_id, QueryStatusPtr process_list_element)
{
    backup_coordination->setStage(Stage::BUILDING_FILE_INFOS, "", /* sync = */ true);
    return ::DB::buildFileInfosForBackupEntries(
        std::move(backup_entries), backup->getBaseBackup(), read_settings, getThreadPool(thread_pool_id), process_list_element);
}


void BackupsWorker::writeBackupEntries(
    BackupMutablePtr backup,
    std::vector<BackupEntryPtr> && backup_entries,
    const OperationID & backup_id,
    std::shared_ptr<IBackupCoordination> backup_coordination,
    bool is_internal_backup,
    ThreadPoolId thread_pool_id,
    QueryStatusPtr process_list_element)
{
    LOG_TRACE(log, "{}, num backup entries={}", Stage::WRITING_BACKUP, backup_entries.size());
    backup_coordination->setStage(Stage::WRITING_BACKUP, "", /* sync = */ true);

    const auto & file_infos = backup_coordination->getFileInfos();
    if (file_infos.size() != backup_entries.size())
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Number of file infos ({}) doesn't match the number of backup entries ({})",
            file_infos.size(),
            backup_entries.size());
    }


    std::atomic_bool failed = false;

    /// Groups the packed members by pack; the pack pass below writes them.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> member_indices_by_pack_id = selectPackMembers(file_infos);

    bool always_single_threaded = !backup->supportsWritingInMultipleThreads();
    auto & thread_pool = getThreadPool(thread_pool_id);

    std::vector<size_t> writing_order;
    if (test_randomize_order)
    {
        /// Randomize the order in which we write backup entries to the backup.
        writing_order.resize(backup_entries.size());
        iota(writing_order.data(), writing_order.size(), size_t{0});
        std::shuffle(writing_order.begin(), writing_order.end(), thread_local_rng);
    }

    /// A task per entry, so that a slow one holds up nothing, bounded so that millions of them do not keep a
    /// task each: `TaskTracker::add` admits one while fewer than this are in flight, and rethrows the first
    /// failure. The runner it replaces tracked one task - a future and its shared state - per entry until the
    /// whole phase was over, so a backup of many files spent memory proportional to their number on nothing
    /// but bookkeeping.
    const size_t max_tasks_inflight = 2 * std::max<size_t>(1, thread_pool.getMaxThreads());

    LogSeriesLimiterPtr limited_log = std::make_shared<LogSeriesLimiter>(log, 1, 5);

    /// Capturing by reference is fine: everything captured outlives the tracker, being created before it.
    TaskTracker task_tracker(threadPoolCallbackRunnerUnsafe<void>(thread_pool, ThreadName::BACKUP_WORKER), max_tasks_inflight, limited_log);

    /// `~TaskTracker` asserts that no task is left before it waits, so a failed or cancelled backup has to drain
    /// it here, as `copyS3File` does, or the assertion aborts a debug build while it unwinds. The tracker cannot
    /// take back a task the pool has already accepted, so `failed` is what keeps those from writing anything more.
    /// Declared after the tracker, so it runs before `~TaskTracker`.
    bool drained = false;
    SCOPE_EXIT({
        if (drained)
            return;
        failed = true;
        task_tracker.safeWaitAll();
    });

    for (size_t i = 0; i != backup_entries.size(); ++i)
    {
        if (failed)
            break;

        /// Writing keeps state for each file, for example the data files the coordination has started writing.
        BackupUtils::checkMemoryLimitPeriodically(i);

        size_t index = !writing_order.empty() ? writing_order[i] : i;

        auto & entry = backup_entries[index];

        if (entry->isFromRemoteFile())
        {
            backup->setOriginalEndpointAndNamespaceIfEmpty(entry->getEndpointURI(), entry->getNamespace());
            continue;
        }

        const auto & file_info = file_infos[index];

        /// The pack pass below still needs this entry to read the member's bytes, so don't move it.
        if (file_info.pack_id >= 0)
            continue;

        /// Using references here is fine as the variables reference objects either belonging to `this` or passed as references in the
        /// function. The exception is file_info, which is itself a reference to `file_infos`, created before the tracker (so it will be
        /// destroyed after)
        auto job = [&failed, &process_list_element, &backup, &file_info, &entry, this, is_internal_backup, &backup_id,
                    current_component = Coordination::getCurrentComponent()]()
        {
            auto local_component_guard = Coordination::setCurrentComponent(current_component);
            if (failed)
                return;
            try
            {
                if (process_list_element)
                    process_list_element->checkTimeLimit();

                /// Holds the first write to get here, so that a test can have one outstanding while a
                /// later one fails below. It is first so that it cannot be skipped: once a write has
                /// failed, the ones that have not started return at the top of this job instead.
                /// `pauseFailPoint` takes a `String`, which is not free once per written file, so ask
                /// the cheap global flag before building one.
                if (FailPointInjection::hasAnyFailPointBeenRegistered())
                    FailPointInjection::pauseFailPoint(FailPoints::backup_pause_before_writing_file);

                fiu_do_on(FailPoints::backup_fail_writing_file,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_writing_file is triggered");
                });

                backup->writeFile(file_info, std::move(entry));

                maybeSleepForTesting();

                // Update metadata
                if (!is_internal_backup)
                {
                    setNumFilesAndSize(
                            backup_id,
                            backup->getNumFiles(),
                            backup->getTotalSize(),
                            backup->getNumEntries(),
                            backup->getUncompressedSize(),
                            backup->getCompressedSize(),
                            0, 0);
                }
            }
            catch (...)
            {
                failed = true;
                throw;
            }
        };

        /// An entry with nothing to write - the base backup has it, it is empty, or it is a reference - only updates
        /// the counters, so it runs inline rather than costing a task and a round trip through the pool, and an
        /// incremental backup is mostly such entries.
        if (always_single_threaded || !file_info.hasDataToWrite())
        {
            job();
            continue;
        }

        task_tracker.add(std::move(job));
    }

    /// One job per pack: packs share no state and write distinct objects, so they run in parallel with each
    /// other and with the own-object writes above. Members within a pack stay serial (one writer per object).
    for (size_t pack_id = 0; pack_id != member_indices_by_pack_id.size(); ++pack_id)
    {
        if (failed)
            break;

        const auto & member_indices = member_indices_by_pack_id[pack_id];

        auto job = [&failed, &process_list_element, &backup, &file_infos, &backup_entries, this, is_internal_backup,
                    &backup_id, pack_id, member_indices, current_component = Coordination::getCurrentComponent()]()
        {
            auto local_component_guard = Coordination::setCurrentComponent(current_component);
            if (failed)
                return;
            try
            {
                if (process_list_element)
                    process_list_element->checkTimeLimit();

                IBackup::PackMembers members;
                members.reserve(member_indices.size());
                for (size_t index : member_indices)
                    members.emplace_back(&file_infos[index], backup_entries[index]);

                backup->writeFilePack(pack_id, members);

                if (!is_internal_backup)
                    setNumFilesAndSize(
                        backup_id,
                        backup->getNumFiles(),
                        backup->getTotalSize(),
                        backup->getNumEntries(),
                        backup->getUncompressedSize(),
                        backup->getCompressedSize(),
                        0, 0);
            }
            catch (...)
            {
                failed = true;
                throw;
            }
        };

        if (always_single_threaded)
        {
            job();
            continue;
        }

        task_tracker.add(std::move(job));
    }

    task_tracker.waitAll();
    drained = true;
}


struct BackupsWorker::RestoreStarter
{
    BackupsWorker & backups_worker;
    LoggerPtr log;
    boost::intrusive_ptr<ASTBackupQuery> restore_query;
    ContextPtr query_context; /// We have to keep `query_context` until the end of the operation because a pointer to it is stored inside the ThreadGroup we're using.
    ContextMutablePtr restore_context;
    RestoreSettings restore_settings;
    BackupInfo backup_info;
    String restore_id;
    String backup_name_for_logging;
    bool on_cluster;
    bool is_internal_restore;
    std::shared_ptr<IRestoreCoordination> restore_coordination;
    ClusterPtr cluster;
    std::shared_ptr<ProcessListEntry> process_list_element_holder;

    RestoreStarter(BackupsWorker & backups_worker_, const ASTPtr & query_, const ContextPtr & context_)
        : backups_worker(backups_worker_)
        , log(backups_worker.log)
        , restore_query(boost::static_pointer_cast<ASTBackupQuery>(query_->clone()))
        , query_context(context_)
        , restore_context(Context::createCopy(query_context))
    {
        restore_settings = RestoreSettings::fromRestoreQuery(*restore_query);
        restore_context->makeQueryContext();

        /// `RESTORE ... ASYNC` works after the request has ended.
        restore_context->resetClientRequestCallbacks();

        /// `makeQueryContext` above reset `restore_context` to a fresh, empty `QueryPrivilegesInfo`. Account the
        /// privileges checked while restoring (in `RestorerFromBackup::checkAccessForObjectsFoundInBackup` and
        /// when creating databases/tables from the backup, all of which run on copies of `restore_context`) to the
        /// original RESTORE query instead, so they appear in the `used_privileges`/`missing_privileges` columns of
        /// `system.query_log`. `QueryPrivilegesInfo` has its own mutex and is not one of the context fields a
        /// concurrent originating thread mutates, so sharing it does not reintroduce the data race that switching
        /// the background workers off the live query context avoids.
        restore_context->setQueryPrivilegesInfo(query_context->getQueryPrivilegesInfoPtr());

        backup_info = BackupInfo::fromAST(*restore_query->backup_name);
        BackupFactory::instance().checkNewLocator(backup_info, restore_context);
        if (restore_settings.base_backup_info)
            BackupFactory::instance().checkNewLocator(*restore_settings.base_backup_info, restore_context);
        backup_name_for_logging = backup_info.toStringForLogging();
        is_internal_restore = restore_settings.internal;

        /// The "internal" option can only be used by a query that was initiated by another query (e.g., ON CLUSTER query).
        /// It should not be allowed for an initial query explicitly specified by a user.
        if (is_internal_restore && !query_context->isDDLOrOnClusterInternal())
            throw Exception(ErrorCodes::ACCESS_DENIED, "Setting 'internal' cannot be set explicitly");

#if CLICKHOUSE_CLOUD
        /// Internal like the setting above. `doRestore` computes it for every non-internal restore,
        /// but a privilege decision should be refused here rather than left to that overwrite.
        if (restore_settings.allow_local_dictionary_source && !query_context->isDDLOrOnClusterInternal())
            throw Exception(
                ErrorCodes::ACCESS_DENIED, "Setting 'allow_local_dictionary_source' cannot be set explicitly");
#endif

        /// RESTORE is a write operation, it should be forbidden in strict readonly mode (readonly=1).
        /// Note: readonly=2 allows changing settings but still restricts writes - however it's set automatically
        /// by the HTTP interface for GET requests (to protect against accidental writes), so we only block readonly=1
        /// which is explicitly set by the user to enforce read-only mode.
        if (query_context->getSettingsRef()[Setting::readonly] == 1)
            throw Exception(ErrorCodes::ACCESS_DENIED, "Cannot execute RESTORE in readonly mode");

        on_cluster = !restore_query->cluster.empty() || is_internal_restore;

        if (!restore_settings.restore_uuid)
            restore_settings.restore_uuid = UUIDHelpers::generateV4();

        /// `restore_id` will be used as a key to the `infos` map, so it should be unique.
        if (is_internal_restore)
            restore_id = "internal-" + toString(UUIDHelpers::generateV4()); /// Always generate `restore_id` for internal restore to avoid collision if both internal and non-internal restores are on the same host
        else if (!restore_settings.id.empty())
            restore_id = restore_settings.id;
        else
            restore_id = toString(*restore_settings.restore_uuid);

        /// process_list_element_holder is used to make an element in ProcessList live while BACKUP is working asynchronously.
        auto process_list_element = restore_context->getProcessListElement();
        if (process_list_element)
            process_list_element_holder = process_list_element->getProcessListEntry();
    }

    std::pair<bool, BackupStatus> addInfo()
    {
        String base_backup_name;
        if (restore_settings.base_backup_info)
            base_backup_name = restore_settings.base_backup_info->toStringForLogging();

        auto process_list_element = restore_context->getProcessListElement();

        return backups_worker.addInfo(restore_id,
            backup_name_for_logging,
            base_backup_name,
            restore_context->getCurrentQueryId(),
            is_internal_restore,
            process_list_element,
            BackupStatus::RESTORING,
            restore_settings.getSerializedSettings());
    }

    void doRestore()
    {
        FailPointInjection::pauseFailPoint(FailPoints::restore_pause_on_start);

        chassert(!restore_coordination);
        if (on_cluster && !is_internal_restore)
        {
            cluster = getClusterExpandingMacros(restore_query->cluster, restore_context);
            restore_settings.cluster_host_ids = cluster->getHostIDs();
            setCurrentDatabaseForOtherHosts(*restore_query, *cluster, restore_settings.shard_num, restore_settings.replica_num, restore_context->getCurrentDatabase());
        }
        restore_coordination = backups_worker.makeRestoreCoordination(on_cluster, restore_settings, restore_context);
        restore_coordination->startup();

        backups_worker.doRestore(restore_query, restore_id, backup_info, restore_settings, restore_coordination, restore_context,
                                 on_cluster, cluster);

        finishCoordinationOnSuccess(*restore_coordination, is_internal_restore);

        restore_coordination.reset();

        LOG_INFO(log, "Restored from {} {} successfully", (is_internal_restore ? "internal backup" : "backup"), backup_name_for_logging);
        backups_worker.setStatus(restore_id, BackupStatus::RESTORED);
    }

    void onException()
    {
        /// Something bad happened, some data were not restored.
        tryLogCurrentException(backups_worker.log, fmt::format("Failed to restore from {} {}", (is_internal_restore ? "internal backup" : "backup"), backup_name_for_logging));

        if (restore_coordination)
            reportErrorAndFinish(*restore_coordination, std::current_exception(), is_internal_restore);

        /// It's fine to remove the coordination info if the current host is the last host which was working on this restore.
        bool should_cleanup_coordination = restore_coordination && mayCleanupAfterError(*restore_coordination);

        if (should_cleanup_coordination)
            restore_coordination->cleanup(/* throw_if_error = */ false);

        restore_coordination.reset();

        backups_worker.setStatusSafe(restore_id, getRestoreStatusFromCurrentException());
    }
};


std::pair<BackupOperationID, BackupStatus> BackupsWorker::startRestoring(const ASTPtr & query, ContextMutablePtr context)
{
    auto starter = std::make_shared<RestoreStarter>(*this, query, context);

    auto [info_added, current_status] = starter->addInfo();
    if (!info_added)
        return {starter->restore_id, current_status};

    try
    {
        auto thread_pool_id = starter->is_internal_restore ? ThreadPoolId::ASYNC_BACKGROUND_INTERNAL_RESTORE : ThreadPoolId::ASYNC_BACKGROUND_RESTORE;
        ThreadName thread_name = starter->is_internal_restore ? ThreadName::BACKUP_ASYNC_INTERNAL : ThreadName::BACKUP_ASYNC;
        auto schedule = threadPoolCallbackRunnerUnsafe<void>(thread_pools->getThreadPool(thread_pool_id), thread_name);

        schedule([starter]
            {
                try
                {
                    starter->doRestore();
                }
                catch (const std::exception &)
                {
                    starter->onException();
                }
            },
            Priority{});

        return {starter->restore_id, current_status};
    }
    catch (...)
    {
        starter->onException();
        throw;
    }
}


BackupPtr BackupsWorker::openBackupForReading(const BackupInfo & backup_info, const RestoreSettings & restore_settings, const ContextPtr & context) const
{
    LOG_TRACE(log, "Opening backup for reading");
    BackupFactory::CreateParams backup_open_params;
    backup_open_params.open_mode = IBackup::OpenMode::READ;
    backup_open_params.context = context;
    backup_open_params.backup_info = backup_info;
    backup_open_params.base_backup_info = restore_settings.base_backup_info;
    checkAccessToExplicitBaseBackup(
        backup_info,
        restore_settings.base_backup_info,
        restore_settings.use_same_s3_credentials_for_base_backup,
        restore_settings.internal,
        context);
    backup_open_params.password = restore_settings.password;
    backup_open_params.allow_s3_native_copy = restore_settings.allow_s3_native_copy;
    backup_open_params.allow_azure_native_copy = restore_settings.allow_azure_native_copy;
    backup_open_params.use_same_s3_credentials_for_base_backup = restore_settings.use_same_s3_credentials_for_base_backup;
    backup_open_params.use_same_password_for_base_backup = restore_settings.use_same_password_for_base_backup;
    backup_open_params.read_settings = getReadSettingsForRestore(context);
    backup_open_params.write_settings = getWriteSettingsForRestore(context);
    backup_open_params.is_internal_backup = restore_settings.internal;
    auto backup = BackupFactory::instance().createBackup(backup_open_params);
    LOG_TRACE(log, "Opened backup for reading");
    return backup;
}

void BackupsWorker::doRestore(
    const boost::intrusive_ptr<ASTBackupQuery> & restore_query,
    const OperationID & restore_id,
    const BackupInfo & backup_info,
    RestoreSettings restore_settings,
    std::shared_ptr<IRestoreCoordination> restore_coordination,
    ContextMutablePtr context,
    bool on_cluster,
    const ClusterPtr & cluster)
{
    bool is_internal_restore = restore_settings.internal;

#if CLICKHOUSE_CLOUD
    /// The only place the restoring user is known: on each host the restore runs in a context with
    /// no user. The verdict is taken here and travels with the query, and a user-supplied value
    /// never reaches this point.
    if (!is_internal_restore)
        restore_settings.allow_local_dictionary_source = BackupUtils::mayRestoreLocalDictionarySource(context);
#endif

    maybeSleepForTesting();

    /// Open the backup for reading.
    BackupPtr backup = openBackupForReading(backup_info, restore_settings, context);

    /// Record the engine's effective settings for observability (see `system.backups`).
    /// As on the backup path, a non-internal `RESTORE ON CLUSTER` initiator records only its own reader
    /// while the per-host internal restores do the actual work, so omit the engine settings in that case.
    const bool is_on_cluster_initiator = on_cluster && !is_internal_restore;
    if (!is_on_cluster_initiator)
        setEngineSettings(restore_id, backup->getEngineSettings());

    String current_database = context->getCurrentDatabase();

    /// Checks access rights if this is ON CLUSTER query.
    /// (If this isn't ON CLUSTER query RestorerFromBackup will check access rights later.)
    if (on_cluster && !is_internal_restore)
    {
        /// We cannot just use access checking provided by the function executeDDLQueryOnCluster(): it would be incorrect
        /// because different replicas can contain different set of tables and so the required access rights can differ too.
        /// So the right way is pass through the entire cluster and check access for each host.
        auto addresses = cluster->filterAddressesByShardOrReplica(restore_settings.shard_num, restore_settings.replica_num);
        for (const auto * address : addresses)
        {
            restore_settings.host_id = address->toString();
            auto restore_elements = restore_query->elements;
            String addr_database = address->default_database.empty() ? current_database : address->default_database;
            for (auto & element : restore_elements)
                element.setCurrentDatabase(addr_database);
            RestorerFromBackup dummy_restorer{restore_elements, restore_settings, nullptr, backup, context, getThreadPool(ThreadPoolId::RESTORE), {}};
            dummy_restorer.run(RestorerFromBackup::CHECK_ACCESS_ONLY);
        }

        openBaseBackupChain(backup, context->getProcessListElement());
    }

    /// Do RESTORE.
    if (on_cluster && !is_internal_restore)
    {
        /// Send the RESTORE query to other hosts.
        restore_settings.copySettingsToQuery(*restore_query);
        sendQueryToOtherHosts(*restore_query, cluster, restore_settings.shard_num, restore_settings.replica_num,
                              context, {}, restore_coordination->getOnClusterInitializationKeeperRetriesInfo());
        context->onQueryExecutionStarted();
        restore_coordination->setQueryIsSentToOtherHosts();

        /// Wait until all the hosts have done with their restoring work.
        restore_coordination->waitOtherHostsFinish(/* throw_if_error = */ true);
    }
    else
    {
        maybeSleepForTesting();

        restore_query->setCurrentDatabase(current_database);

        auto after_task_callback = [&]
        {
            maybeSleepForTesting();
            setNumFilesAndSize(restore_id, backup->getNumFiles(), backup->getTotalSize(), backup->getNumEntries(),
                               backup->getUncompressedSize(), backup->getCompressedSize(), backup->getNumReadFiles(), backup->getNumReadBytes());
        };

        /// Restore from the backup.
        RestorerFromBackup restorer{restore_query->elements, restore_settings, restore_coordination,
                                    backup, context, getThreadPool(ThreadPoolId::RESTORE), after_task_callback};
        restorer.run(RestorerFromBackup::RESTORE);

        /// NOTE: the callback above runs inside each restore task, so every value it publishes is a
        /// mid-flight snapshot. All the tasks have joined by now, so this publish is the authoritative one.
        FailPointInjection::pauseFailPoint(FailPoints::restore_pause_before_publishing_final_progress);
        setNumFilesAndSize(restore_id, backup->getNumFiles(), backup->getTotalSize(), backup->getNumEntries(),
                           backup->getUncompressedSize(), backup->getCompressedSize(), backup->getNumReadFiles(), backup->getNumReadBytes());
    }
}


void BackupsWorker::restoreTableDataFromOpenedBackup(
    const BackupPtr & backup,
    const String & database_name_in_backup,
    const String & table_name_in_backup,
    const String & database_name,
    const String & table_name,
    const RemoteTableData & remote_table_data,
    const ContextMutablePtr & context)
{
    ASTBackupQuery::Elements elements;
    auto & element = elements.emplace_back();
    element.type = ASTBackupQuery::ElementType::TABLE;
    element.database_name = database_name_in_backup;
    element.table_name = table_name_in_backup;
    element.new_database_name = database_name;
    element.new_table_name = table_name;

    RestoreSettings restore_settings;
    restore_settings.create_table = RestoreTableCreationMode::kMustExist;
    restore_settings.create_database = RestoreDatabaseCreationMode::kMustExist;
    restore_settings.allow_different_table_def = true;
    restore_settings.allow_different_database_def = true;
    restore_settings.allow_non_empty_tables = true;
    restore_settings.remote_table_data = remote_table_data;
    restore_settings.restore_table_data = true;
    restore_settings.restore_access_entities = false;
    restore_settings.restore_functions = false;

    auto restore_coordination
        = std::make_shared<RestoreCoordinationLocal>(allow_concurrent_restores, *concurrency_counters, /* is_restore_query_= */ false);

    /// A backup read from a stream gives its files in the order of the stream. One thread runs the tasks in the order
    /// they were added in, which is the order the backup lists its files in, so no file waits for another.
    ThreadPool thread_pool(
        CurrentMetrics::RestoreThreads,
        CurrentMetrics::RestoreThreadsActive,
        CurrentMetrics::RestoreThreadsScheduled,
        /* max_threads_= */ 1,
        /* max_free_threads_= */ 0,
        /* queue_size_= */ 0);

    try
    {
        RestorerFromBackup restorer{elements, restore_settings, restore_coordination, backup, context, thread_pool, {}};
        restorer.run(RestorerFromBackup::RESTORE);
        finishCoordinationOnSuccess(*restore_coordination, /* is_internal= */ false);
    }
    catch (...)
    {
        reportErrorAndFinish(*restore_coordination, std::current_exception(), /* is_internal= */ false);
        throw;
    }
}


void BackupsWorker::sendQueryToOtherHosts(const ASTBackupQuery & backup_or_restore_query, const ClusterPtr & cluster,
    size_t only_shard_num, size_t only_replica_num, ContextMutablePtr context, const AccessRightsElements & access_to_check,
    const ZooKeeperRetriesInfo & retries_info) const
{
    chassert(cluster);

    DDLQueryOnClusterParams params;
    params.cluster = cluster;
    params.only_shard_num = only_shard_num;
    params.only_replica_num = only_replica_num;
    params.access_to_check = access_to_check;
    params.retries_info = retries_info;

    context->setSetting("distributed_ddl_task_timeout", Field{0});
    context->setSetting("distributed_ddl_output_mode", Field{"never_throw"});

    // executeDDLQueryOnCluster() will return without waiting for completion
    executeDDLQueryOnCluster(backup_or_restore_query.clone(), context, params);

    maybeSleepForTesting();
}


std::shared_ptr<IBackupCoordination>
BackupsWorker::makeBackupCoordination(bool on_cluster, const BackupSettings & backup_settings, const ContextPtr & context, bool is_stored) const
{
    if (!on_cluster)
    {
        return std::make_shared<BackupCoordinationLocal>(backup_settings, allow_concurrent_backups, *concurrency_counters, is_stored);
    }

    bool is_internal_backup = backup_settings.internal;

    String root_zk_path = context->getConfigRefSlow().getString("backups.zookeeper_path", "/clickhouse/backups");
    auto get_zookeeper = [global_context = context->getGlobalContext()] { return global_context->getZooKeeper(); };
    auto keeper_settings = BackupKeeperSettings(context);

    auto all_hosts = BackupSettings::Util::filterHostIDs(
        backup_settings.cluster_host_ids, backup_settings.shard_num, backup_settings.replica_num);
    all_hosts.emplace_back(BackupCoordinationOnCluster::kInitiator);

    String current_host = is_internal_backup ? backup_settings.host_id : String{BackupCoordinationOnCluster::kInitiator};

    auto thread_pool_id = is_internal_backup ? ThreadPoolId::ON_CLUSTER_COORDINATION_INTERNAL_BACKUP : ThreadPoolId::ON_CLUSTER_COORDINATION_BACKUP;
    auto thread_name = is_internal_backup ? ThreadName::BACKUP_COORDINATION_INTERNAL : ThreadName::BACKUP_COORDINATION;
    auto schedule = threadPoolCallbackRunnerUnsafe<void>(thread_pools->getThreadPool(thread_pool_id), thread_name);

    chassert(backup_settings.backup_uuid);
    return std::make_shared<BackupCoordinationOnCluster>(
        backup_settings,
        root_zk_path,
        get_zookeeper,
        keeper_settings,
        current_host,
        all_hosts,
        allow_concurrent_backups,
        *concurrency_counters,
        schedule,
        context->getProcessListElement());
}

std::shared_ptr<IRestoreCoordination>
BackupsWorker::makeRestoreCoordination(bool on_cluster, const RestoreSettings & restore_settings, const ContextPtr & context) const
{
    if (!on_cluster)
    {
        return std::make_shared<RestoreCoordinationLocal>(allow_concurrent_restores, *concurrency_counters);
    }

    bool is_internal_restore = restore_settings.internal;

    String root_zk_path = context->getConfigRefSlow().getString("backups.zookeeper_path", "/clickhouse/backups");
    auto get_zookeeper = [global_context = context->getGlobalContext()] { return global_context->getZooKeeper(); };
    auto keeper_settings = BackupKeeperSettings(context);

    auto all_hosts = BackupSettings::Util::filterHostIDs(
        restore_settings.cluster_host_ids, restore_settings.shard_num, restore_settings.replica_num);
    all_hosts.emplace_back(BackupCoordinationOnCluster::kInitiator);

    String current_host = is_internal_restore ? restore_settings.host_id : String{RestoreCoordinationOnCluster::kInitiator};

    auto thread_pool_id = is_internal_restore ? ThreadPoolId::ON_CLUSTER_COORDINATION_INTERNAL_RESTORE : ThreadPoolId::ON_CLUSTER_COORDINATION_RESTORE;
    auto thread_name = is_internal_restore ? ThreadName::RESTORE_COORDINATION_INTERNAL : ThreadName::RESTORE_COORDINATION;
    auto schedule = threadPoolCallbackRunnerUnsafe<void>(thread_pools->getThreadPool(thread_pool_id), thread_name);

    return std::make_shared<RestoreCoordinationOnCluster>(
        *restore_settings.restore_uuid,
        root_zk_path,
        get_zookeeper,
        keeper_settings,
        current_host,
        all_hosts,
        allow_concurrent_restores,
        *concurrency_counters,
        schedule,
        context->getProcessListElement());
}


std::pair<bool, BackupStatus> BackupsWorker::addInfo(const OperationID & id, const String & name, const String & base_backup_name,
                                                     const String & query_id, bool internal, QueryStatusPtr process_list_element,
                                                     BackupStatus status, std::map<String, String> settings)
{
    /// Outside `infos_mutex`, so that the hold does not block the shutdown wait.
    /// During shutdown the DDL worker is stopped only after `ProcessList::killAllQueries`.
    fiu_do_on(FailPoints::backups_hold_registration_until_ddl_worker_stops,
    {
        const auto & ddl_worker = Context::getGlobalContextInstance()->getDDLWorker();
        while (fiu_fail(FailPoints::backups_hold_registration_until_ddl_worker_stops) && ddl_worker.isCurrentlyActive())
            sleepForMilliseconds(10);
    });

    ExtendedOperationInfo extended_info;
    auto & info = extended_info.info;
    info.id = id;
    info.name = name;
    info.base_backup_name = base_backup_name;
    info.query_id = query_id;
    info.internal = internal;
    info.status = status;
    info.settings = std::move(settings);
    info.start_time_us = timeInMicroseconds(std::chrono::system_clock::now());

    bool is_final_status = isFinalStatus(status);

    if (process_list_element)
    {
        info.profile_counters = process_list_element->getInfo(/* get_thread_list= */ false, /* get_profile_events= */ true, /* get_settings= */ false).profile_counters;
        if (!is_final_status)
            extended_info.process_list_element = process_list_element;
    }

    if (is_final_status)
        info.end_time_us = info.start_time_us;

    std::lock_guard lock{infos_mutex};

    auto it = infos.find(id);
    if (it != infos.end())
    {
        auto current_status = it->second.info.status;
        if (internal && it->second.info.internal && (name == it->second.info.name) && (base_backup_name == it->second.info.base_backup_name) &&
            (isBackupStatus(status) == isBackupStatus(current_status)))
        {
            /// In case of connection problems DDLWorker may enqueue multiple internal backup or restore queries
            /// causing the same internal backup or restore to be started on the same host multiple times.
            /// We need to handle that and ignore superfluous internal backups or restores.
            return {false, current_status};
        }

        /// Normally we don't allow using the same ID for another backup or restore again.
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot start {} with ID {} because there is another {} with the same ID",
            isBackupStatus(status) ? "backup" : "restore",
            quoteString(id),
            isBackupStatus(current_status) ? "backup" : "restore");
    }

    /// After the deduplication above, so that a replayed internal operation still gets the status of
    /// the operation this host already knows about instead of being refused.
    if (refuse_new_operations)
    {
        /// UNFINISHED is retriable in DDLWorker, so the task stays queued for a later retry
        /// instead of being recorded as permanently failed.
        throw Exception(internal ? ErrorCodes::UNFINISHED : ErrorCodes::QUERY_WAS_CANCELLED,
            "Cannot start {} {} because the server is shutting down",
            isBackupStatus(status) ? "backup" : "restore",
            quoteString(id));
    }

    if (backup_log)
        backup_log->add([&](BackupLogElement & element) { BackupLogElement::fromInfo(element, info); });

    infos[id] = std::move(extended_info);

    num_active_backups += getNumActiveBackupsChange(status);
    num_active_restores += getNumActiveRestoresChange(status);
    return {true, status};
}


NO_SANITIZE_UNSIGNED_OVERFLOW
void BackupsWorker::setStatus(const String & id, BackupStatus status, bool throw_if_error)
{
    std::lock_guard lock{infos_mutex};
    auto it = infos.find(id);
    if (it == infos.end())
    {
        if (throw_if_error)
           throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", id);
        return;
    }

    auto & extended_info = it->second;
    auto & info = extended_info.info;

    auto old_status = info.status;
    info.status = status;
    bool is_final_status = isFinalStatus(status);

    if (extended_info.process_list_element)
    {
        info.profile_counters = extended_info.process_list_element->getInfo(/* get_thread_list= */ false, /* get_profile_events= */ true, /* get_settings= */ false).profile_counters;
        if (is_final_status)
            extended_info.process_list_element = nullptr;
    }

    if (is_final_status)
        info.end_time_us = timeInMicroseconds(std::chrono::system_clock::now());

    if (isFailedOrCancelled(status))
    {
        info.error_message = getCurrentExceptionMessage(true /*with_stacktrace*/);
        info.exception = std::current_exception();
    }

    if (backup_log)
        backup_log->add([&](BackupLogElement & element) { BackupLogElement::fromInfo(element, info); });

    num_active_backups += getNumActiveBackupsChange(status) - getNumActiveBackupsChange(old_status);
    num_active_restores += getNumActiveRestoresChange(status) - getNumActiveRestoresChange(old_status);

    if (status != old_status)
        status_changed.notify_all();
}


void BackupsWorker::setNumFilesAndSize(const OperationID & id, size_t num_files, UInt64 total_size, size_t num_entries,
                                       UInt64 uncompressed_size, UInt64 compressed_size, size_t num_read_files, UInt64 num_read_bytes)

{
    /// The caller has already snapshotted the counters into the arguments, so a test can hold a
    /// publisher here and let a later one publish first.
    FailPointInjection::pauseFailPoint(FailPoints::backups_pause_before_publishing_progress);

    /// Current operation's info entry is updated here. The backup_log table is updated on its basis within a subsequent setStatus() call.
    std::lock_guard lock{infos_mutex};
    auto it = infos.find(id);
    if (it == infos.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", id);

    auto & info = it->second.info;
    info.num_files = num_files;
    info.total_size = total_size;
    info.num_entries = num_entries;
    info.uncompressed_size = uncompressed_size;
    info.compressed_size = compressed_size;
    /// A restore publishes these from inside each of its concurrent tasks, and a task's value is
    /// snapshotted before this call, so a later call can carry an older count. They never decrease.
    info.num_read_files = std::max(info.num_read_files, num_read_files);
    info.num_read_bytes = std::max(info.num_read_bytes, num_read_bytes);
}


void BackupsWorker::setEngineSettings(const OperationID & id, std::map<String, String> engine_settings)
{
    /// Current operation's info entry is updated here. The backup_log table is updated on its basis within a subsequent setStatus() call.
    std::lock_guard lock{infos_mutex};
    auto it = infos.find(id);
    if (it == infos.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", id);

    it->second.info.engine_settings = std::move(engine_settings);
}


void BackupsWorker::maybeSleepForTesting() const
{
    if (test_inject_sleep)
        sleepForSeconds(1);
}


BackupStatus BackupsWorker::waitImpl(const OperationID & backup_or_restore_id, bool rethrow_exception,
                                     std::optional<TimePoint> deadline, bool & reached_final_status)
{
    std::unique_lock lock{infos_mutex};
    BackupStatus current_status = {};
    auto predicate = [&]
    {
        auto it = infos.find(backup_or_restore_id);
        if (it == infos.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", backup_or_restore_id);
        const auto & info = it->second.info;
        current_status = info.status;
        if (rethrow_exception && isFailedOrCancelled(current_status))
            std::rethrow_exception(info.exception);
        if (isFinalStatus(current_status))
            return true;
        LOG_INFO(log, "Waiting {} {} to complete", isBackupStatus(current_status) ? "backup" : "restore", info.name);
        return false;
    };

    if (deadline)
        reached_final_status = status_changed.wait_until(lock, *deadline, predicate);
    else
    {
        status_changed.wait(lock, predicate);
        reached_final_status = true;
    }

    return current_status;
}

BackupStatus BackupsWorker::wait(const OperationID & backup_or_restore_id, bool rethrow_exception)
{
    bool reached_final_status = false;
    return waitImpl(backup_or_restore_id, rethrow_exception, /* deadline= */ {}, reached_final_status);
}

BackupStatus BackupsWorker::waitForBackupToClient(const OperationID & backup_id, const ContextPtr & query_context)
{
    static constexpr auto keep_alive_interval = std::chrono::seconds(10);

    /// Declared before the lock below, so that it runs after the lock is released.
    SCOPE_EXIT(
    {
        std::lock_guard infos_lock{infos_mutex};
        /// `waitAll` and `cancelAll` look for the operations by the IDs that they have taken before.
        if (!num_holders_of_unfinished_operations)
            infos.erase(backup_id);
    });

    const auto send_to_client = query_context->getClientBinaryDataCallback();
    const auto process_list_element = query_context->getProcessListElement();
    bool client_is_lost = false;

    auto send_keep_alive = [&]
    {
        if (!send_to_client || client_is_lost)
            return;

        try
        {
            send_to_client({});
        }
        catch (...)
        {
            /// The client has gone or has canceled the query. The backup uses the connection of the query, so this thread
            /// has to wait for the backup anyway. The query is canceled with this exception, which stops the backup,
            /// and the wait ends with the error of the backup.
            client_is_lost = true;
            if (process_list_element)
                process_list_element->cancelQuery(CancelReason::CANCELLED_BY_USER, std::current_exception());
        }
    };

    /// The time of the next empty chunk does not depend on how often this thread is woken up: `status_changed`
    /// is notified by every backup and restore of the server.
    auto time_of_next_keep_alive = std::chrono::steady_clock::now() + keep_alive_interval;

    std::unique_lock lock{infos_mutex};
    while (true)
    {
        auto it = infos.find(backup_id);
        if (it == infos.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", backup_id);

        const auto & info = it->second.info;
        if (isFailedOrCancelled(info.status))
            std::rethrow_exception(info.exception);
        if (isFinalStatus(info.status))
            return info.status;

        status_changed.wait_until(lock, time_of_next_keep_alive);

        if (std::chrono::steady_clock::now() >= time_of_next_keep_alive)
        {
            lock.unlock();
            send_keep_alive();
            lock.lock();
            time_of_next_keep_alive = std::chrono::steady_clock::now() + keep_alive_interval;
        }
    }
}

std::vector<BackupOperationID> BackupsWorker::getUnfinishedOperations() const
{
    std::vector<OperationID> res;
    for (const auto & [id, extended_info] : infos)
        if (!isFinalStatus(extended_info.info.status))
            res.push_back(id);
    return res;
}

bool BackupsWorker::hasUnfinishedOperations() const
{
    std::lock_guard lock{infos_mutex};
    return !getUnfinishedOperations().empty();
}

void BackupsWorker::stopAcceptingNewOperations()
{
    std::lock_guard lock{infos_mutex};
    refuse_new_operations = true;
}

bool BackupsWorker::waitForOperations(const std::vector<OperationID> & operations, std::optional<TimePoint> deadline)
{
    std::vector<OperationID> unfinished;
    for (const auto & id : operations)
    {
        bool reached_final_status = false;
        waitImpl(id, /* rethrow_exception= */ false, deadline, reached_final_status);
        if (!reached_final_status)
            unfinished.push_back(id);
    }

    if (unfinished.empty())
        return true;

    static constexpr size_t max_names_to_log = 20;
    String names;
    for (size_t i = 0; i != unfinished.size(); ++i)
    {
        if (i)
            names += ", ";
        if (i >= max_names_to_log)
        {
            names += "...";
            break;
        }
        names += unfinished[i];
    }
    LOG_ERROR(log, "{} backups or restores did not finish before the shutdown deadline: {}", unfinished.size(), names);
    return false;
}

void BackupsWorker::waitAll()
{
    std::vector<OperationID> current_operations;
    {
        std::lock_guard lock{infos_mutex};
        current_operations = getUnfinishedOperations();
        ++num_holders_of_unfinished_operations;
    }
    SCOPE_EXIT(
    {
        std::lock_guard lock{infos_mutex};
        --num_holders_of_unfinished_operations;
    });

    if (current_operations.empty())
        return;

    LOG_INFO(log, "Waiting for running backups and restores to finish");

    for (const auto & id : current_operations)
        wait(id, /* rethrow_exception= */ false);

    LOG_INFO(log, "Backups and restores finished");
}

BackupStatus BackupsWorker::cancel(const BackupOperationID & backup_or_restore_id, bool wait_)
{
    QueryStatusPtr process_list_element;
    BackupStatus current_status = {};

    {
        std::unique_lock lock{infos_mutex};
        auto it = infos.find(backup_or_restore_id);
        if (it == infos.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", backup_or_restore_id);

        const auto & extended_info = it->second;
        const auto & info = extended_info.info;
        current_status = info.status;
        if (isFinalStatus(current_status) || !extended_info.process_list_element)
            return current_status;

        LOG_INFO(log, "Cancelling {} {}", isBackupStatus(current_status) ? "backup" : "restore", info.name);
        process_list_element = extended_info.process_list_element;
    }

    process_list.sendCancelToQuery(process_list_element);

    if (!wait_)
        return current_status;

    return wait(backup_or_restore_id, /* rethrow_exception= */ false);
}


bool BackupsWorker::cancelAll(bool wait_, std::optional<TimePoint> deadline)
{
    std::vector<OperationID> current_operations;
    {
        std::lock_guard lock{infos_mutex};
        current_operations = getUnfinishedOperations();
        ++num_holders_of_unfinished_operations;
    }
    SCOPE_EXIT(
    {
        std::lock_guard lock{infos_mutex};
        --num_holders_of_unfinished_operations;
    });

    if (current_operations.empty())
        return true;

    LOG_INFO(log, "Cancelling running backups and restores");

    for (const auto & id : current_operations)
        cancel(id, /* wait= */ false);

    if (!wait_)
        return false;

    if (!waitForOperations(current_operations, deadline))
        return false;

    LOG_INFO(log, "Backups and restores finished or stopped");
    return true;
}


BackupOperationInfo BackupsWorker::getInfo(const OperationID & id) const
{
    std::lock_guard lock{infos_mutex};
    auto it = infos.find(id);
    if (it == infos.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown backup ID {}", id);
    return it->second.info;
}

std::vector<BackupOperationInfo> BackupsWorker::getAllInfos() const
{
    std::vector<BackupOperationInfo> res_infos;
    std::lock_guard lock{infos_mutex};
    for (const auto & extended_info : infos | std::views::values)
    {
        const auto & info = extended_info.info;
        if (!info.internal)
            res_infos.push_back(info);
    }
    return res_infos;
}

void BackupsWorker::shutdown()
{
    /// Wait or cancel running backups and restores.
    if (shutdown_wait_backups_and_restores)
        waitAll();
    else
        cancelAll(/* wait= */ true);

    /// Wait for our thread pools (it must be done before destroying them).
    thread_pools->wait();
}

}
