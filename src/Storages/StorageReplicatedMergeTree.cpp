#include <Common/timespanFromSeconds.h>
#include <base/pathToString.h>
#include <Core/Defines.h>
#include <Poco/Exception.h>
#include <Poco/Net/NetException.h>

#include <atomic>
#include <mutex>
#include <ranges>
#include <chrono>

#include <Common/Hex.h>
#include <base/interpolate.h>
#include <Common/DateLUTImpl.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEventsScope.h>
#include <Common/StringUtils.h>
#include <Common/ThreadFuzzer.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/escapeForFileName.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/randomDelay.h>
#include <Common/saturatedDuration.h>
#include <Common/thread_local_rng.h>
#include <Common/typeid_cast.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/ThreadStatus.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerUUID.h>
#include <Core/SettingsFields.h>
#include <Core/Settings.h>
#include <Core/UUID.h>

#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/SingleDiskVolume.h>

#include <base/sleep.h>
#include <base/sort.h>

#include <Storages/buildQueryTreeForShard.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/Freeze.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/checkProjectionContents.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/LeaderElection.h>
#include <Storages/MergeTree/MergedBlockOutputStream.h>
#include <Storages/MergeTree/MergeFromLogEntryTask.h>
#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/MergeTreeReaderCompact.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MutateFromLogEntryTask.h>
#include <Storages/MergeTree/OverlappingPartCovering.h>
#include <Storages/MergeTree/PartitionOfAdoptedParts.h>
#include <Storages/MergeTree/PinnedPartUUIDs.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/ConstructFuturePart.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/MergePredicates/ReplicatedMergeTreeMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/ReplicatedMergeTreePartsCollector.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAttachThread.h>
#include <Storages/MergeTree/ReplicatedMergeTreeMutationEntry.h>
#include <Storages/MergeTree/ReplicatedMergeTreePartHeader.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQuorumAddedParts.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQuorumEntry.h>
#include <Storages/MergeTree/ReplicatedMergeTreeSink.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/ZeroCopyLock.h>
#include <Storages/MergeTree/extractZooKeeperPathFromReplicatedTableDef.h>
#include <Storages/PartitionCommands.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/MergeTree/ReplicatedMergeTreeSinkPatch.h>
#include <Storages/MergeTree/PatchParts/PatchPartsLock.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>

#include <Access/ContextAccess.h>

#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseReplicated.h>

#include <Parsers/parseQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/Sinks/EmptySink.h>

#include <Planner/Utils.h>

#include <IO/ReadBufferFromString.h>
#include <IO/Operators.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/Expect404ResponseScope.h>

#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterserverCredentials.h>
#include <Interpreters/JoinedTables.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/SelectQueryOptions.h>


#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IBackupEntry.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>

#include <Common/CurrentThread.h>
#include <Common/scope_guard_safe.h>
#include <Storages/MergeTree/ReplicatedMergeTreeGeoReplicationController.h>
#include <IO/SharedThreadPools.h>

#include <base/types.h>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/replace.hpp>

#include <algorithm>
#include <ctime>
#include <deque>
#include <filesystem>
#include <iterator>
#include <numeric>
#include <future>
#include <span>
#include <vector>


namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event ReplicatedPartFailedFetches;
    extern const Event ReplicatedPartFetchesNoSourceReplica;
    extern const Event ReplicatedPartFetchesOfMerged;
    extern const Event ObsoleteReplicatedParts;
    extern const Event ReplicatedPartFetches;
    extern const Event CreatedLogEntryForMerge;
    extern const Event NotCreatedLogEntryForMerge;
    extern const Event CreatedLogEntryForMutation;
    extern const Event NotCreatedLogEntryForMutation;
    extern const Event ReplicaPartialShutdown;
    extern const Event ReplicatedCoveredPartsInZooKeeperOnStart;
    extern const Event ReplicatedQueueScheduleRejections;
    extern const Event MergesRejectedByMemoryLimit;
    extern const Event ZooKeeperWatchTriggeredReplicatedMergeTreeLeaderElection;
    extern const Event ZooKeeperWatchTriggeredReplicatedMergeTreeReplicaSync;
    extern const Event ZooKeeperWatchTriggeredReplicatedMergeTreeMutations;
}

namespace CurrentMetrics
{
    extern const Metric BackgroundFetchesPoolTask;
    extern const Metric ReadonlyReplica;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_nondeterministic_mutations;
    extern const SettingsBool check_query_verify_projection_deleted_rows;
    extern const SettingsBool allow_replace_partition_from_empty_source;
    extern const SettingsBool allow_suspicious_primary_key;
    extern const SettingsUInt64 alter_sync;
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsBool insert_quorum_parallel;
    extern const SettingsMilliseconds insert_quorum_timeout;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_distributed_depth;
    extern const SettingsUInt64 max_fetch_partition_retries_count;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsBool materialize_ttl_after_modify;
    extern const SettingsUInt64 mutations_sync;
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
    extern const SettingsUInt64 select_sequential_consistency;
    extern const SettingsBool update_sequential_consistency;
}


namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool always_fetch_mutated_part;
    extern const MergeTreeSettingsBool always_use_copy_instead_of_hardlinks;
    extern const MergeTreeSettingsBool assign_part_uuids;
    extern const MergeTreeSettingsBool table_readonly;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsBool detach_old_local_parts_when_cloning_replica;
    extern const MergeTreeSettingsBool disable_detach_partition_for_zero_copy_replication;
    extern const MergeTreeSettingsBool disable_fetch_partition_for_zero_copy_replication;
    extern const MergeTreeSettingsBool enable_mixed_granularity_parts;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsBool enable_the_endpoint_id_with_zookeeper_name_prefix;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsFloat fault_probability_after_part_commit;
    extern const MergeTreeSettingsFloat fault_probability_before_part_commit;
    extern const MergeTreeSettingsBool fetch_covered_part_within_region_only;
    extern const MergeTreeSettingsBool fsync_after_insert;
    extern const MergeTreeSettingsSeconds geo_replication_control_leader_wait;
    extern const MergeTreeSettingsSeconds geo_replication_control_leader_wait_timeout;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_merge_selecting_sleep_ms;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsUInt64 max_replicated_fetches_network_bandwidth;
    extern const MergeTreeSettingsUInt64 max_replicated_merges_in_queue;
    extern const MergeTreeSettingsUInt64 max_replicated_merges_with_ttl_in_queue;
    extern const MergeTreeSettingsUInt64 max_replicated_mutations_in_queue;
    extern const MergeTreeSettingsUInt64 max_replicated_sends_network_bandwidth;
    extern const MergeTreeSettingsUInt64 merge_selecting_sleep_ms;
    extern const MergeTreeSettingsFloat merge_selecting_sleep_slowdown_factor;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsUInt64 min_relative_delay_to_measure;
    extern const MergeTreeSettingsUInt64 min_unreserved_disk_space_for_merge;
    extern const MergeTreeSettingsUInt64 parts_to_delay_insert;
    extern const MergeTreeSettingsBool remote_fs_zero_copy_path_compatible_mode;
    extern const MergeTreeSettingsString remote_fs_zero_copy_zookeeper_path;
    extern const MergeTreeSettingsBool replicated_can_become_leader;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsFloat replicated_max_ratio_of_wrong_parts;
    extern const MergeTreeSettingsMilliseconds wait_for_unique_parts_send_before_shutdown_ms;
    extern const MergeTreeSettingsString auto_statistics_types;
    extern const MergeTreeSettingsNonZeroUInt64 clone_replica_zookeeper_create_get_part_batch_size;
    extern const MergeTreeSettingsMergeTreePatchPartsVersion patch_parts_version;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace FailPoints
{
    extern const char replicated_queue_fail_next_entry[];
    extern const char replicated_queue_unfail_entries[];
    extern const char finish_set_quorum_failed_parts[];
    extern const char zero_copy_lock_zk_fail_before_op[];
    extern const char zero_copy_lock_zk_fail_after_op[];
    extern const char zero_copy_unlock_zk_fail_before_op[];
    extern const char zero_copy_unlock_zk_fail_after_op[];
    extern const char rmt_lightweight_update_sleep_after_block_allocation[];
    extern const char rmt_merge_selecting_task_pause_when_scheduled[];
    extern const char rmt_merge_selecting_task_no_free_threads[];
    extern const char rmt_mutations_finalizing_task_skip[];
    extern const char rmt_merge_selecting_task_max_part_size[];
    extern const char rmt_delay_execute_drop_range[];
    extern const char replicated_table_remove_zk_before_get_children[];
    extern const char replicated_table_remove_zk_before_final_multi[];
    extern const char rmt_restore_replica_pause_before_metadata_version_raise[];
    extern const char rmt_mutation_prune_pause_before_analysis[];
    extern const char rmt_mutation_prune_pause_before_block_allocation[];
    extern const char rmt_mutation_prune_pause_before_zk_partition_list[];
    extern const char rmt_mutate_pause_before_wait[];
    extern const char check_table_inject_retryable_zk_error[];
    extern const char check_table_inject_shutdown_abort[];
    extern const char check_table_inject_no_keeper[];
}

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_ZOOKEEPER;
    extern const int INCORRECT_DATA;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int NO_REPLICA_HAS_PART;
    extern const int LOGICAL_ERROR;
    extern const int TOO_MANY_UNEXPECTED_DATA_PARTS;
    extern const int ABORTED;
    extern const int REPLICA_IS_NOT_IN_QUORUM;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int NOT_FOUND_NODE;
    extern const int BAD_DATA_PART_NAME;
    extern const int NO_ACTIVE_REPLICAS;
    extern const int NOT_A_LEADER;
    extern const int TABLE_WAS_NOT_DROPPED;
    extern const int PARTITION_ALREADY_EXISTS;
    extern const int TOO_MANY_RETRIES_TO_FETCH_PARTS;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    extern const int PARTITION_DOESNT_EXIST;
    extern const int UNFINISHED;
    extern const int RECEIVED_ERROR_TOO_MANY_REQUESTS;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int ALL_REPLICAS_LOST;
    extern const int REPLICA_STATUS_CHANGED;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int UNKNOWN_POLICY;
    extern const int NO_SUCH_DATA_PART;
    extern const int INTERSERVER_SCHEME_DOESNT_MATCH;
    extern const int DUPLICATE_DATA_PART;
    extern const int BAD_ARGUMENTS;
    extern const int CONCURRENT_ACCESS_NOT_SUPPORTED;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
    extern const int NOT_INITIALIZED;
    extern const int TABLE_IS_DROPPED;
    extern const int FAULT_INJECTED;
    extern const int CANNOT_FORGET_PARTITION;
    extern const int TIMEOUT_EXCEEDED;
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int ACCESS_DENIED;
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsFetch;
    extern const StorageActionBlockType PartsSend;
    extern const StorageActionBlockType ReplicationQueue;
    extern const StorageActionBlockType PartsTTLMerge;
    extern const StorageActionBlockType PartsMove;
    extern const StorageActionBlockType PullReplicationLog;
    extern const StorageActionBlockType Cleanup;
}


namespace
{

/// Must be called from a `catch` block. Whether the exception being handled means that the source replica could
/// not send a part: it is unreachable, refuses or drops the connection, times out, or answers with an error.
/// Such a failure is specific to the source, so `FETCH PART` and `FETCH PARTITION` may try another source.
bool isFetchSourceError()
{
    try
    {
        throw;
    }
    catch (const DB::Exception & e)
    {
        return e.code() == ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER
            || e.code() == ErrorCodes::RECEIVED_ERROR_TOO_MANY_REQUESTS
            || e.code() == ErrorCodes::CANNOT_READ_ALL_DATA
            || e.code() == ErrorCodes::NETWORK_ERROR
            || e.code() == ErrorCodes::SOCKET_TIMEOUT
            || e.code() == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF;
    }
    catch (const Poco::Net::NetException &)
    {
        return true;
    }
    catch (const Poco::TimeoutException &)
    {
        return true;
    }
    catch (...)
    {
        /// Ok: any other exception is not a failure of the source; the caller rethrows it.
        return false;
    }
}

}

static const auto QUEUE_UPDATE_ERROR_SLEEP_MS        = 1 * 1000;
static const auto MUTATIONS_FINALIZING_SLEEP_MS      = 1 * 1000;
static const auto MUTATIONS_FINALIZING_IDLE_SLEEP_MS = 5 * 1000;

void StorageReplicatedMergeTree::setZooKeeper()
{
    /// Every ReplicatedMergeTree table is using only one ZooKeeper session.
    /// But if several ReplicatedMergeTree tables are using different
    /// ZooKeeper sessions, some queries like ATTACH PARTITION FROM may have
    /// strange effects. So we always use only one session for all tables.
    /// (excluding auxiliary zookeepers)

    auto new_keeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_info.zookeeper_name);
    std::lock_guard lock(current_zookeeper_mutex);
    current_zookeeper = new_keeper;
}

void StorageReplicatedMergeTree::throwIfReplicaIsActive(const zkutil::ZooKeeperPtr & zookeeper, const String & replica_path)
{
    if (zookeeper->exists(replica_path + "/is_active"))
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "There already is an active replica with this replica path {}", replica_path);
}

zkutil::ZooKeeperPtr StorageReplicatedMergeTree::tryGetZooKeeper() const
{
    std::lock_guard lock(current_zookeeper_mutex);
    return current_zookeeper;
}

zkutil::ZooKeeperPtr StorageReplicatedMergeTree::getZooKeeper() const
{
    auto res = tryGetZooKeeper();
    if (!res)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "Cannot get ZooKeeper");
    return res;
}

zkutil::ZooKeeperPtr StorageReplicatedMergeTree::getZooKeeperAndAssertNotReadonly() const
{
    /// There's a short period of time after connection loss when new session is created,
    /// but replication queue is not reinitialized. We must ensure that table is not readonly anymore
    /// before using new ZooKeeper session to write something (except maybe GET_PART) into replication log.
    auto res = getZooKeeper();
    assertNotReadonly();
    return res;
}

zkutil::ZooKeeperPtr StorageReplicatedMergeTree::getZooKeeperAndAssertNotStaticStorage() const
{
    auto res = getZooKeeper();
    assertNotStaticStorage();
    return res;
}

CursorPromotersMap StorageReplicatedMergeTree::buildPromoters()
{
    auto zookeeper = getZooKeeper();
    return queue.buildPromoters(zookeeper);
}

String StorageReplicatedMergeTree::getEndpointName() const
{
    const MergeTreeSettings & settings = getContext()->getReplicatedMergeTreeSettings();
    if (settings[MergeTreeSetting::enable_the_endpoint_id_with_zookeeper_name_prefix])
        return zookeeper_info.zookeeper_name + ":" + replica_path;

    return replica_path;
}

static ConnectionTimeouts getHTTPTimeouts(ContextPtr context)
{
    return ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());
}

static MergeTreePartInfo makeDummyDropRangeForMovePartitionOrAttachPartitionFrom(const String & partition_id)
{
    /// NOTE We don't have special log entry type for MOVE PARTITION/ATTACH PARTITION FROM,
    /// so we use REPLACE_RANGE with dummy range of one block, which means "attach, not replace".
    /// It's safe to fill drop range for MOVE PARTITION/ATTACH PARTITION FROM with zeros,
    /// because drop range for REPLACE PARTITION must contain at least 2 blocks,
    /// so we can distinguish dummy drop range from any real or virtual part.
    /// But we should never construct such part name, even for virtual part,
    /// because it can be confused with real part <partition>_0_0_0.
    /// TODO get rid of this.

    MergeTreePartInfo drop_range;
    drop_range.setPartitionId(partition_id);
    drop_range.min_block = 0;
    drop_range.max_block = 0;
    drop_range.level = 0;
    drop_range.mutation = 0;
    return drop_range;
}

StorageReplicatedMergeTree::StorageReplicatedMergeTree(
    const TableZnodeInfo & zookeeper_info_,
    LoadingStrictnessLevel mode,
    const StorageID & table_id_,
    const String & relative_data_path_,
    const StorageInMemoryMetadata & metadata_,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> settings_,
    bool need_check_structure,
    const ZooKeeperRetriesInfo & create_query_zookeeper_retries_info_)
    : MergeTreeData(table_id_,
                    metadata_,
                    context_,
                    date_column_name,
                    merging_params_,
                    std::move(settings_),
                    true,                   /// require_part_metadata
                    mode,
                    [this] (const std::string & name, bool after_read_error) { enqueuePartForCheck(name, 0, after_read_error); })
    , zookeeper_info(zookeeper_info_)
    , zookeeper_path(zookeeper_info.path)
    , replica_name(zookeeper_info.replica_name)
    , replica_path(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica_name))
    , create_query_zookeeper_retries_info(create_query_zookeeper_retries_info_)
    , writer(*this)
    , merger_mutator(*this)
    , merge_strategy_picker(*this)
    , queue(*this, merge_strategy_picker)
    , fetcher(*this)
    , cleanup_thread(*this)
    , deduplication_hashes_cache(*this, "deduplication_hashes")
    , part_check_thread(*this)
    , restarting_thread(*this)
    , part_moves_between_shards_orchestrator(*this)
    , replicated_fetches_throttler(std::make_shared<Throttler>((*getSettings())[MergeTreeSetting::max_replicated_fetches_network_bandwidth], getContext()->getReplicatedFetchesThrottler()))
    , replicated_sends_throttler(std::make_shared<Throttler>((*getSettings())[MergeTreeSetting::max_replicated_sends_network_bandwidth], getContext()->getReplicatedSendsThrottler()))
    , geo_replication_controller(*this)
{
    auto table_disks = getDisks();
    for (const auto & disk : table_disks)
    {
        if (disk->getDataSourceDescription().metadata_type == MetadataStorageType::Keeper)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "ReplicatedMergeTree doesn't work with 's3_with_keeper' disk type");
    }

    if ((*getSettings())[MergeTreeSetting::leader_election])
    {
        /// `leader_election` is implemented only for `StorageMergeTree`. On `ReplicatedMergeTree`
        /// the active/standby semantics are already provided by ZooKeeper coordination, so a
        /// stray `leader_election = true` here would be a no-op with a misleading name. Reject
        /// it at attach/create so a misconfiguration cannot reach production.
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `leader_election` setting is only supported on the `MergeTree` engine. "
            "`ReplicatedMergeTree` already uses ZooKeeper for active/standby coordination.");
    }

    initializeDirectoriesAndFormatVersion(relative_data_path_, expectsExistingState(mode), date_column_name);

    /// We create and deactivate all tasks for consistency.
    /// They all will be scheduled and activated by the restarting thread.
    queue_updating_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (StorageReplicatedMergeTree::queueUpdatingTask)", [this]{ queueUpdatingTask(); });

    queue_updating_task->deactivate();

    mutations_updating_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (StorageReplicatedMergeTree::mutationsUpdatingTask)", [this]{ mutationsUpdatingTask(); });

    mutations_updating_task->deactivate();

    merge_selecting_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (StorageReplicatedMergeTree::mergeSelectingTask)", [this] { mergeSelectingTask(); });

    /// Will be activated if we will achieve leader state.
    merge_selecting_task->deactivate();
    merge_selecting_sleep_ms = (*getSettings())[MergeTreeSetting::merge_selecting_sleep_ms];

    mutations_finalizing_task = getContext()->getSchedulePool()->createTask(
        getStorageID(), getStorageID().getFullTableName() + " (StorageReplicatedMergeTree::mutationsFinalizingTask)", [this] { mutationsFinalizingTask(); });

    /// This task can be scheduled by different parts of code even when storage is readonly.
    /// This can lead to redundant exceptions during startup.
    /// Will be activated by restarting thread.
    mutations_finalizing_task->deactivate();

    bool has_zookeeper = getContext()->hasZooKeeper() || getContext()->hasAuxiliaryZooKeeper(zookeeper_info.zookeeper_name);
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::StorageReplicatedMergeTree");
    if (has_zookeeper)
    {
        /// It's possible for getZooKeeper() to timeout if zookeeper host(s) can't
        /// be reached. In such cases Poco::Exception is thrown after a connection
        /// timeout - refer to src/Common/ZooKeeper/ZooKeeperImpl.cpp:866 for more info.
        ///
        /// Side effect of this is that the CreateQuery gets interrupted and it exits.
        /// But the data Directories for the tables being created aren't cleaned up.
        /// This unclean state will hinder table creation on any retries and will
        /// complain that the Directory for table already exists.
        ///
        /// To achieve a clean state on failed table creations, catch this error and
        /// call dropIfEmpty() method only if the operation isn't ATTACH then proceed
        /// throwing the exception. Without this, the Directory for the tables need
        /// to be manually deleted before retrying the CreateQuery.
        try
        {
            setZooKeeper();
        }
        catch (...)
        {
            if (!expectsExistingState(mode))
            {
                dropIfEmpty();
                throw;
            }

            current_zookeeper = nullptr;
        }
    }

    std::optional<std::unordered_set<std::string>> expected_parts_on_this_replica;
    bool skip_sanity_checks = false;
    /// It does not make sense for CREATE query
    if (expectsExistingState(mode))
    {
        try
        {
            if (isAttachQuery(mode) && current_zookeeper)
                throwIfReplicaIsActive(current_zookeeper, replica_path);

            if (current_zookeeper && current_zookeeper->exists(replica_path + "/host"))
            {
                /// Check it earlier if we can (we don't want incompatible version to start).
                /// If "/host" doesn't exist, then replica is probably dropped and there's nothing to check.
                ReplicatedMergeTreeAttachThread::checkHasReplicaMetadataInZooKeeper(current_zookeeper, replica_path);
            }

            if (current_zookeeper && current_zookeeper->exists(replica_path + "/flags/force_restore_data"))
            {
                skip_sanity_checks = true;
                current_zookeeper->remove(replica_path + "/flags/force_restore_data");

                LOG_WARNING(
                    log,
                    "Skipping the limits on severity of changes to data parts and columns (flag {}/flags/force_restore_data).",
                    replica_path);
            }
            else if (mode == LoadingStrictnessLevel::FORCE_RESTORE)
            {
                skip_sanity_checks = true;

                LOG_WARNING(log, "Skipping the limits on severity of changes to data parts and columns (flag force_restore_data).");
            } /// In case of force_restore it doesn't make sense to check anything
            else if (current_zookeeper && current_zookeeper->exists(replica_path))
            {
                std::vector<std::string> parts_on_replica;
                if (current_zookeeper->tryGetChildren(zkutil::joinZooKeeperPath(replica_path, "parts"), parts_on_replica) == Coordination::Error::ZOK)
                {
                    expected_parts_on_this_replica.emplace();
                    for (const auto & part : parts_on_replica)
                        expected_parts_on_this_replica->insert(part);
                }
            }
        }
        catch (const Coordination::Exception & e)
        {
            if (!Coordination::isHardwareError(e.code))
                throw;
            LOG_ERROR(log, "Caught exception while checking table metadata in ZooKeeper, will recheck later: {}", e.displayText());
        }
    }

    loadDataParts(skip_sanity_checks, expected_parts_on_this_replica);
    prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0));

    if (expectsExistingState(mode))
    {
        /// Provide better initial value of merge_selecting_sleep_ms on server startup
        auto settings = getSettings();
        size_t max_parts_in_partition = getMaxPartsCountAndSizeForPartition().first;
        if ((*settings)[MergeTreeSetting::parts_to_delay_insert] && max_parts_in_partition < (*settings)[MergeTreeSetting::parts_to_delay_insert])
        {
            Float64 ratio = 1.0
                - static_cast<Float64>(max_parts_in_partition) / static_cast<Float64>((*settings)[MergeTreeSetting::parts_to_delay_insert]);
            merge_selecting_sleep_ms = static_cast<UInt64>(interpolateLinear(
                static_cast<double>((*settings)[MergeTreeSetting::merge_selecting_sleep_ms]),
                static_cast<double>((*settings)[MergeTreeSetting::max_merge_selecting_sleep_ms]),
                ratio));
        }
    }

    if (!current_zookeeper)
    {
        if (!expectsExistingState(mode))
        {
            dropIfEmpty();
            throw Exception(ErrorCodes::NO_ZOOKEEPER, "Can't create replicated table without ZooKeeper");
        }

        has_metadata_in_zookeeper = std::nullopt;

        if (!has_zookeeper)
        {
            /// Do not activate the replica. It will be readonly.
            LOG_ERROR(log, "No ZooKeeper defined: table will stay in readonly mode.");
            return;
        }
    }

    if (expectsExistingState(mode))
    {
        LOG_INFO(log, "Table will be in readonly mode until initialization is finished");
        attach_thread.emplace(*this);
        attach_thread->setSkipSanityChecks(skip_sanity_checks);
        return;
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    has_metadata_in_zookeeper = true;

    if (!getDataPartsForInternalUsage().empty())
        throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Data directory for table already contains data parts - probably it was unclean DROP table "
                        "or manual intervention. You must either clear directory by hand "
                        "or use ATTACH TABLE instead of CREATE TABLE if you need to use those parts");

    try
    {
        bool is_first_replica = createTableIfNotExists(metadata_snapshot, getCreateQueryZooKeeperRetriesInfo());

        try
        {
            /// NOTE If it's the first replica, these requests to ZooKeeper look redundant, we already know everything.

            /// We have to check granularity on other replicas. If it's fixed we
            /// must create our new replica with fixed granularity and store this
            /// information in /replica/metadata.
            other_replicas_fixed_granularity = checkFixedGranularityInZookeeper(getCreateQueryZooKeeperRetriesInfo());

            /// Allow structure mismatch for secondary queries from Replicated database.
            /// It may happen if the table was altered just after creation.
            /// Metadata will be updated in cloneMetadataIfNeeded(...), metadata_version will be 0 for a while.
            int32_t metadata_version = 0;
            bool same_structure = checkTableStructure(zookeeper_path, metadata_snapshot, &metadata_version, need_check_structure, getCreateQueryZooKeeperRetriesInfo());

            if (same_structure)
            {
                /** We change metadata_snapshot so that `createReplica` method will create `metadata_version` node in ZooKeeper
                  * with version of table '/metadata' node in Zookeeper.
                  *
                  * Otherwise `metadata_version` for not first replica will be initialized with 0 by default.
                  */
                /// This metadata snapshot lives for the table's lifetime, so route the clone into the
                /// dedicated MergeTree arena explicitly (rather than relying on the factory-level scope
                /// in registerStorageMergeTree), so it converges with the ALTER / restart paths.
                {
                    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
                    setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));
                }
                metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
            }
        }
        catch (Coordination::Exception & e)
        {
            if (!is_first_replica && e.code == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::ALL_REPLICAS_LOST, "Table {} was suddenly removed.", zookeeper_path);
            throw;
        }

        if (!is_first_replica)
            createReplica(metadata_snapshot, getCreateQueryZooKeeperRetriesInfo());

        createNewZooKeeperNodes(getCreateQueryZooKeeperRetriesInfo());
        syncPinnedPartUUIDs(getCreateQueryZooKeeperRetriesInfo());

        if (!has_metadata_in_zookeeper.has_value() || *has_metadata_in_zookeeper)
            createTableSharedID(getCreateQueryZooKeeperRetriesInfo());
    }
    catch (...)
    {
        /// If replica was not created, rollback creation of data directory.
        dropIfEmpty();
        throw;
    }

    initialization_done = true;
}


bool StorageReplicatedMergeTree::checkFixedGranularityInZookeeper(const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    bool fixed_granularity = false;

    auto check_fixed_granularity = [&]
    {
        auto zookeeper = getZooKeeper();
        String metadata_str = zookeeper->get(zookeeper_path + "/metadata");
        auto metadata_from_zk = ReplicatedMergeTreeTableMetadata::parseRaw(metadata_str);
        fixed_granularity = (metadata_from_zk.index_granularity_bytes == 0);
    };

    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::checkFixedGranularityInZookeeper", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            check_fixed_granularity();
        });
    }
    else
    {
        check_fixed_granularity();
    }

    return fixed_granularity;
}


void StorageReplicatedMergeTree::waitMutationToFinishOnReplicas(
    const Strings & replicas, const String & mutation_id, bool only_active) const
{
    if (replicas.empty())
        return;

    /// Error detection below relies on the local replica executing the mutation: if a mutation fails,
    /// it fails on every replica that executes it, so the local in-memory failure status is enough.
    /// A replica with `always_fetch_mutated_part` enabled does not execute mutations, and per-replica
    /// failure status is not replicated, so failures on other replicas cannot be observed here, and
    /// the wait could hang until the query is cancelled or the mutation is killed. Fail closed
    /// instead of starting a wait that cannot detect failures.
    if ((*getSettings())[MergeTreeSetting::always_fetch_mutated_part])
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot wait for mutation {} on a replica with the 'always_fetch_mutated_part' setting enabled: "
            "such a replica does not execute mutations, and mutation failures on the replicas executing them "
            "cannot be observed here, so the wait would hang if the mutation fails. The operation has been "
            "submitted and will be applied asynchronously (monitor the system.mutations table). "
            "Use mutations_sync = 0 (alter_sync = 0 for ALTER queries), or issue the query on a replica "
            "that executes mutations.",
            mutation_id);

    /// Current replica must always be present in the list as the first element because we use local mutation status
    /// to check for mutation errors. So if it is not there, just add it.
    const Strings * all_required_replicas = &replicas;
    Strings extended_list_of_replicas;
    if (replicas.front() != replica_name)
    {
        extended_list_of_replicas.push_back(replica_name);
        extended_list_of_replicas.insert(extended_list_of_replicas.end(), replicas.begin(), replicas.end());
        all_required_replicas = &extended_list_of_replicas;
    }

    /// Get the process list element to check for query cancellation while waiting.
    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
    {
        auto query_context = CurrentThread::get().tryGetQueryContext();
        if (query_context)
            process_list_element = query_context->getProcessListElement();
    }

    /// The entry of the mutation disappears from ZooKeeper when the mutation is killed (or the table is dropped),
    /// and also when the cleanup thread of any replica removes it. The cleanup thread removes only the entries
    /// that are not greater than the mutation pointers of all replicas, that is, the entries of the mutations
    /// finished everywhere, and it can do it before this query notices that the mutation is finished
    /// (it is the usual case if `finished_mutations_to_keep` is zero). So, when the entry is missing,
    /// the mutation pointer of a replica tells whether the mutation has been finished on that replica.
    ///
    /// The pointer also passes a killed mutation once a later mutation is finished, so the kill is taken
    /// from this replica first: its queue remembers the mutations whose entries were removed before
    /// the mutations were finished here. The only case that cannot be told apart is a mutation that was finished
    /// on this replica and then killed before another replica finished it, if that replica has finished
    /// a later mutation by the time this query looks at its pointer.
    auto check_mutation_without_entry_is_finished = [&](const String & replica)
    {
        String mutation_pointer_value;
        bool is_finished = !queue.isMutationKilled(mutation_id)
            && getZooKeeper()->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "mutation_pointer"), mutation_pointer_value)
            && mutation_pointer_value >= mutation_id;

        if (!is_finished)
            throw Exception(ErrorCodes::UNFINISHED, "Mutation {} was killed, manually removed or table was dropped", mutation_id);

        LOG_TRACE(log, "Mutation {} is done on replica {}: its entry is already removed and the mutation pointer is {}",
            mutation_id, replica, mutation_pointer_value);
    };

    std::set<String> inactive_replicas;
    for (const String & replica : *all_required_replicas)
    {
        LOG_DEBUG(log, "Waiting for {} to apply mutation {}", replica, mutation_id);
        Coordination::EventPtr wait_event = std::make_shared<Poco::Event>();

        constexpr size_t MAX_RETRIES_ON_FAILED_MUTATION = 30;
        size_t retries_on_failed_mutation = 0;

        /// The mutation is finished on the replica and its entry is already removed.
        bool is_finished_without_entry = false;

        while (!partial_shutdown_called)
        {
            /// Mutation maybe killed or whole replica was deleted.
            /// Wait event will unblock at this moment.
            Coordination::Stat exists_stat;
            if (!getZooKeeper()->existsWatch(
                    zkutil::joinZooKeeperPath(zookeeper_path, "mutations", mutation_id),
                    &exists_stat,
                    Coordination::WatchCallbackPtrOrEventPtr{wait_event, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeMutations}))
            {
                check_mutation_without_entry_is_finished(replica);
                is_finished_without_entry = true;
                break;
            }

            auto zookeeper = getZooKeeper();
            /// Replica could be inactive.
            if (!zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active")))
            {
                LOG_WARNING(log, "Replica {} is not active during mutation. Mutation will be done asynchronously when replica becomes active.", replica);

                inactive_replicas.emplace(replica);
                break;
            }

            /// Here we check mutation for errors on local replica. If they happen on this replica
            /// they will happen on each replica, so we can check only in-memory info.
            auto mutation_status = queue.getIncompleteMutationsStatus(mutation_id);

            String mutation_pointer = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "mutation_pointer");

            std::string mutation_pointer_value;
            /// Replica could be removed
            if (!zookeeper->tryGetWatch(
                    mutation_pointer,
                    mutation_pointer_value,
                    nullptr,
                    Coordination::WatchCallbackPtrOrEventPtr{wait_event, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeMutations}))
            {
                LOG_WARNING(log, "Replica {} was removed during mutation. "
                    "Mutation will be done asynchronously when replica is restored.", replica);
                inactive_replicas.emplace(replica);
                break;
            }
            if (mutation_pointer_value >= mutation_id) /// Maybe we already processed more fresh mutation
            {
                bool mutation_killed_or_done_locally = !mutation_status || mutation_status->is_done;
                if (mutation_killed_or_done_locally)
                {
                    LOG_TRACE(log, "Mutation {} is done because mutation pointer is {}", mutation_id, mutation_pointer_value);
                    break; /// (numbers like 0000000000 and 0000000001)
                }

                LOG_TRACE(
                    log,
                    "Mutation {} is done because mutation pointer is {}, but state is not updated in memory, will wait",
                    mutation_id,
                    mutation_pointer_value);
            }

            /// Replica can become inactive, so wait with timeout, if nothing happened -> recheck it
            if (!wait_event->tryWait(1000))
            {
                LOG_TRACE(log, "Failed to wait for mutation '{}', will recheck", mutation_id);
            }

            /// Throws on `max_execution_time` with `timeout_overflow_mode = 'break'` too: the wait has no partial result.
            if (process_list_element)
                process_list_element->checkTimeLimit(OverflowMode::THROW);

            /// If mutation status is empty, than local replica may just not loaded it into memory.
            if (mutation_status && !mutation_status->latest_fail_reason.empty())
            {
                LOG_DEBUG(log, "Mutation {} is done {} or failed {} (status: '{}')", mutation_id, mutation_status->is_done, !mutation_status->latest_fail_reason.empty(), mutation_status->latest_fail_reason);

                /// In some cases latest_fail_reason may be retryable and there's a chance it will be cleared after the next attempt
                ++retries_on_failed_mutation;
                if (retries_on_failed_mutation <= MAX_RETRIES_ON_FAILED_MUTATION)
                    continue;

                if (mutation_status->is_done)
                {
                    LOG_DEBUG(log, "Looks like mutation {} is done, rechecking", mutation_id);
                    continue;
                }

                /// It's still possible that latest_fail_reason will be cleared just before queue.getIncompleteMutationsStatus(...) below,
                /// but it's unlikely. Anyway, rethrow the exception here to avoid exiting with is_done=false
                checkMutationStatus(mutation_status, {mutation_id});
                throw Exception(ErrorCodes::LOGICAL_ERROR, "checkMutationStatus didn't throw when checking status of {}: {}", mutation_id, mutation_status->latest_fail_reason);
            }
        }

        /// This replica inactive, don't check anything
        if (!inactive_replicas.empty() && inactive_replicas.contains(replica))
        {
            /// The other replicas still have to be waited for when only the active ones are required.
            if (only_active)
                continue;
            break;
        }

        /// It maybe already removed from zk, but local in-memory mutations
        /// state was not updated.
        if (!is_finished_without_entry && !getZooKeeper()->exists(zkutil::joinZooKeeperPath(zookeeper_path, "mutations", mutation_id)))
        {
            check_mutation_without_entry_is_finished(replica);
            is_finished_without_entry = true;
        }

        /// Nothing else to check: the local in-memory state of the mutation is removed along with the entry.
        if (is_finished_without_entry)
            continue;

        if (partial_shutdown_called)
            throw Exception(ErrorCodes::UNFINISHED,
                            "Mutation is not finished because table shutdown was called. "
                            "It will be done after table restart.");

        /// At least we have our current mutation
        std::set<String> mutation_ids;
        mutation_ids.insert(mutation_id);

        /// Here we check mutation for errors or kill on local replica. If they happen on this replica
        /// they will happen on each replica, so we can check only in-memory info.
        auto mutation_status = queue.getIncompleteMutationsStatus(mutation_id, &mutation_ids);
        if (!mutation_status)
        {
            /// The entry was removed, and the local state has followed it, right after the check above.
            check_mutation_without_entry_is_finished(replica);
            continue;
        }

        checkMutationStatus(mutation_status, mutation_ids);
        /// Mutation should be done or we should throw exception
        chassert(mutation_status->is_done);
    }

    if (!inactive_replicas.empty())
    {
        if (only_active)
        {
            LOG_INFO(log, "Mutation {} is finished on all active replicas, will not wait for the inactive ones: {}. "
                     "They will apply it when they become active", mutation_id, boost::algorithm::join(inactive_replicas, ", "));
            return;
        }

        throw Exception(ErrorCodes::UNFINISHED,
                        "Mutation is not finished because some replicas are inactive right now: {}. Mutation will be done asynchronously",
                        boost::algorithm::join(inactive_replicas, ", "));
    }
}

namespace
{

std::vector<String> getAncestors(const String & path)
{
    /// Walked as a string, because `path` is a znode path rather than a filesystem one: every
    /// prefix of it that ends just before a `/` is an ancestor, and so is the path itself. A
    /// trailing `/` is not part of the path a caller means, and a run of separators does not
    /// introduce an extra ancestor. Neither the root `/` of an absolute path nor the first
    /// component of a relative one is reported - there is nothing above them to create.
    std::vector<String> result;

    size_t end = path.size();
    while (end > 0 && path[end - 1] == '/')
        --end;

    const size_t first = path.starts_with('/') ? 1 : path.find('/') + 1;
    for (size_t pos = first; pos < end; ++pos)
        if (path[pos] == '/' && path[pos - 1] != '/')
            result.push_back(path.substr(0, pos));

    if (end > 1)
        result.push_back(path.substr(0, end));

    return result;
}

/// Device and inode of every file under `dir` (recursively, projections included), by path relative to `dir`.
using FileIds = std::map<String, std::pair<UInt64, UInt64>>;

void collectFileIds(const IDisk & disk, const fs::path & dir, const fs::path & relative, FileIds & ids)
{
    for (auto it = disk.iterateDirectory(pathToString(dir / relative)); it->isValid(); it->next())
    {
        const fs::path file = relative / pathFromString(it->name());
        if (disk.existsDirectory(pathToString(dir / file)))
            collectFileIds(disk, dir, file, ids);
        else
        {
            const auto st = disk.stat(pathToString(dir / file));
            ids.emplace(pathToGenericString(file), std::pair<UInt64, UInt64>{st.st_dev, st.st_ino});
        }
    }
}

}

void StorageReplicatedMergeTree::createNewZooKeeperNodes(const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::createNewZooKeeperNodes", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            createNewZooKeeperNodesAttempt();
        });
    }
    else
    {
        createNewZooKeeperNodesAttempt();
    }
}

void StorageReplicatedMergeTree::createNewZooKeeperNodesAttempt() const
{
    auto zookeeper = getZooKeeper();

    std::vector<zkutil::ZooKeeper::FutureCreate> futures;

    /// These 4 nodes used to be created in createNewZookeeperNodes() and they were moved to createTable()
    /// This means that if the first replica creating the table metadata has an older version of CH (22.3 or previous)
    /// there will be a time between its calls to `createTable` and `createNewZookeeperNodes` where the nodes won't exists
    /// and that will cause issues in newer replicas
    /// See https://github.com/ClickHouse/ClickHouse/issues/38600 for example
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/quorum", String(), zkutil::CreateMode::Persistent));
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/quorum/last_part", String(), zkutil::CreateMode::Persistent));
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/quorum/failed_parts", String(), zkutil::CreateMode::Persistent));
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/mutations", String(), zkutil::CreateMode::Persistent));


    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/quorum/parallel", String(), zkutil::CreateMode::Persistent));
    /// Nodes for remote fs zero-copy replication
    const auto settings = getSettings();
    if ((*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        for (const auto & zero_copy_locks_root : getZookeeperZeroCopyLockPaths())
        {
            for (const auto & ancestor : getAncestors(zero_copy_locks_root))
            {
                futures.push_back(zookeeper->asyncTryCreateNoThrow(ancestor, String(), zkutil::CreateMode::Persistent));
            }
        }

        futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/zero_copy_s3", String(), zkutil::CreateMode::Persistent));
        futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/zero_copy_s3/shared", String(), zkutil::CreateMode::Persistent));
        futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/zero_copy_hdfs", String(), zkutil::CreateMode::Persistent));
        futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/zero_copy_hdfs/shared", String(), zkutil::CreateMode::Persistent));
    }

    /// Part movement.
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/part_moves_shard", String(), zkutil::CreateMode::Persistent));
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/pinned_part_uuids", getPinnedPartUUIDs()->toString(), zkutil::CreateMode::Persistent));
    /// For ALTER PARTITION with multi-leaders
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/alter_partition_version", String(), zkutil::CreateMode::Persistent));
    /// For deduplication of async inserts
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/async_blocks", String(), zkutil::CreateMode::Persistent));
    /// For deduplication inserts
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/deduplication_hashes", String(), zkutil::CreateMode::Persistent));
    /// To track "lost forever" parts count, just for `system.replicas` table
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/lost_part_count", String(), zkutil::CreateMode::Persistent));

    /// As for now, "/temp" node must exist, but we want to be able to remove it in future
    if (zookeeper->exists(zookeeper_path + "/temp"))
    {
        /// For block numbers allocation (since 22.11)
        futures.push_back(zookeeper->asyncTryCreateNoThrow(
            zookeeper_path + "/temp/" + EphemeralLockInZooKeeper::LEGACY_LOCK_INSERT, String(), zkutil::CreateMode::Persistent));
        futures.push_back(zookeeper->asyncTryCreateNoThrow(
            zookeeper_path + "/temp/" + EphemeralLockInZooKeeper::LEGACY_LOCK_OTHER, String(), zkutil::CreateMode::Persistent));
    }

    /// For synchronization of lightweight updates (see PatchPartsLock.h)
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/lightweight_updates", String(), zkutil::CreateMode::Persistent));
    futures.push_back(zookeeper->asyncTryCreateNoThrow(zookeeper_path + "/lightweight_updates/in_progress", String(), zkutil::CreateMode::Persistent));

    for (auto & future : futures)
    {
        auto res = future.get();
        if (res.error != Coordination::Error::ZOK && res.error != Coordination::Error::ZNODEEXISTS)
            throw Coordination::Exception(res.error, "Failed to create new nodes {} at {} with error {}",
                res.path_created, zookeeper_path, Coordination::errorMessage(res.error));
    }
}

bool StorageReplicatedMergeTree::createTableIfNotExists(const StorageMetadataPtr & metadata_snapshot, const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    bool table_created = false;
    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::createTableIfNotExists", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            table_created = createTableIfNotExistsAttempt(metadata_snapshot, zookeeper_retries_info.query_status);
        });
    }
    else
    {
        table_created = createTableIfNotExistsAttempt(metadata_snapshot, zookeeper_retries_info.query_status);
    }
    return table_created;
}

bool StorageReplicatedMergeTree::createTableIfNotExistsAttempt(const StorageMetadataPtr & metadata_snapshot, QueryStatusPtr process_list_element) const
{
    auto zookeeper = getZooKeeper();
    zookeeper->createAncestors(zookeeper_path);

    for (size_t i = 0; i < 1000; ++i)
    {
        /// Check if the query was cancelled.
        if (process_list_element)
            process_list_element->checkTimeLimit();

        /// Invariant: "replicas" does not exist if there is no table or if there are leftovers from incompletely dropped table.
        if (zookeeper->exists(zookeeper_path + "/replicas"))
        {
            LOG_DEBUG(log, "This table {} is already created, will add new replica", zookeeper_path);
            return false;
        }

        /// There are leftovers from incompletely dropped table.
        if (zookeeper->exists(zookeeper_path + "/dropped"))
        {
            /// This condition may happen when the previous drop attempt was not completed
            ///  or when table is dropped by another replica right now.
            /// This is Ok because another replica is definitely going to drop the table.

            LOG_WARNING(log, "Removing leftovers from table {} (this might take several minutes)", zookeeper_path);
            String drop_lock_path = zookeeper_path + "/dropped/lock";
            Coordination::Error code = zookeeper->tryCreate(drop_lock_path, "", zkutil::CreateMode::Ephemeral);

            if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
            {
                LOG_WARNING(log, "The leftovers from table {} were removed by another replica", zookeeper_path);
            }
            else if (code != Coordination::Error::ZOK)
            {
                throw Coordination::Exception::fromPath(code, drop_lock_path);
            }
            else
            {
                auto metadata_drop_lock = zkutil::EphemeralNodeHolder::existing(drop_lock_path, *zookeeper);
                if (!removeTableNodesFromZooKeeper(zookeeper, zookeeper_info, metadata_drop_lock, log.load()))
                {
                    /// Someone is recursively removing table right now, we cannot create new table until old one is removed
                    continue;
                }
            }
        }

        LOG_DEBUG(log, "Creating table {}", zookeeper_path);

        /// We write metadata of table so that the replicas can check table parameters with them.
        String metadata_str = ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString();

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path, "", zkutil::CreateMode::Persistent));

        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/metadata", metadata_str,
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/columns", metadata_snapshot->getColumns().toString(true),
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/log", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/blocks", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/async_blocks", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/deduplication_hashes", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/block_numbers", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/nonincrement_block_numbers", "",
            zkutil::CreateMode::Persistent)); /// /nonincrement_block_numbers dir is unused, but is created nonetheless for backwards compatibility.
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/leader_election", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/temp", "",
            zkutil::CreateMode::Persistent));

        /// The following 2 nodes were added in 22.11
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/temp/" + EphemeralLockInZooKeeper::LEGACY_LOCK_INSERT, "",
                                                   zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/temp/" + EphemeralLockInZooKeeper::LEGACY_LOCK_OTHER, "",
                                                   zkutil::CreateMode::Persistent));

        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/replicas", "last added replica: " + replica_name,
            zkutil::CreateMode::Persistent));

        /// The following 4 nodes were added in version 1.1.xxx, so we create them here, not in createNewZooKeeperNodes()
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/quorum", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/quorum/last_part", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/quorum/failed_parts", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/mutations", "",
            zkutil::CreateMode::Persistent));

        /// And create first replica atomically. See also "createReplica" method that is used to create not the first replicas.

        ops.emplace_back(zkutil::makeCreateRequest(replica_path, "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/host", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/log_pointer", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/queue", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/parts", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/flags", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/is_lost", "0",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/metadata", metadata_str,
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/columns", metadata_snapshot->getColumns().toString(true),
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/metadata_version", toString(metadata_snapshot->getMetadataVersion()),
            zkutil::CreateMode::Persistent));

        /// The following 3 nodes were added in version 1.1.xxx, so we create them here, not in createNewZooKeeperNodes()
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/min_unprocessed_insert_time", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/max_processed_insert_time", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/mutation_pointer", "",
            zkutil::CreateMode::Persistent));

        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/creator_info", toString(getStorageID().uuid) + "|" + toString(ServerUUID::get()),
            zkutil::CreateMode::Persistent));

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZNODEEXISTS)
        {
            LOG_INFO(log, "It looks like the table {} was created by another server at the same moment, will retry", zookeeper_path);
            continue;
        }
        if (code != Coordination::Error::ZOK)
        {
            zkutil::KeeperMultiException::check(code, ops, responses);
        }

        return true;
    }

    /// Do not use LOGICAL_ERROR code, because it may happen if user has specified wrong zookeeper_path
    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                    "Cannot create table, because it is created concurrently every time or because "
                    "of wrong zookeeper_path or because of logical error");
}

void StorageReplicatedMergeTree::createReplica(const StorageMetadataPtr & metadata_snapshot, const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::createReplica", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            createReplicaAttempt(metadata_snapshot, zookeeper_retries_info.query_status);
        });
    }
    else
    {
        createReplicaAttempt(metadata_snapshot, zookeeper_retries_info.query_status);
    }
}

void StorageReplicatedMergeTree::createReplicaAttempt(const StorageMetadataPtr & metadata_snapshot, QueryStatusPtr process_list_element) const
{
    auto zookeeper = getZooKeeper();

    LOG_DEBUG(log, "Creating replica {}", replica_path);

    const String local_metadata = ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString();
    const String local_columns = metadata_snapshot->getColumns().toString(true);
    const String local_metadata_version = toString(metadata_snapshot->getMetadataVersion());
    const String creator_info = toString(getStorageID().uuid) + "|" + toString(ServerUUID::get());

    /// It is possible for the replica to fail after creating ZK nodes without saving local metadata.
    /// Because of that we need to check whether the replica exists and is newly created.
    /// For this we check that all nodes exist, the metadata of the table is the same, and other nodes are not modified.

    std::vector<String> paths_exists = {
        replica_path + "/host",
        replica_path + "/log_pointer",
        replica_path + "/queue",
        replica_path + "/parts",
        replica_path + "/flags",
        replica_path + "/is_lost",
        replica_path + "/metadata",
        replica_path + "/columns",
        replica_path + "/metadata_version",
        replica_path + "/min_unprocessed_insert_time",
        replica_path + "/max_processed_insert_time",
        replica_path + "/mutation_pointer",
        replica_path + "/creator_info"
    };

    auto response_exists = zookeeper->tryGet(paths_exists);
    bool all_nodes_exist = true;

    for (size_t i = 0; i < response_exists.size(); ++i)
    {
        if (response_exists[i].error != Coordination::Error::ZOK)
        {
            all_nodes_exist = false;
            break;
        }
    }

    if (all_nodes_exist)
    {
        size_t response_num = 0;

        const auto & zk_host                        = response_exists[response_num].data;
        ++response_num;
        const auto & zk_log_pointer                 = response_exists[response_num].data;
        ++response_num;
        const auto & zk_queue                       = response_exists[response_num].data;
        ++response_num;
        const auto & zk_parts                       = response_exists[response_num].data;
        ++response_num;
        const auto & zk_flags                       = response_exists[response_num].data;
        ++response_num;
        const auto & zk_is_lost                     = response_exists[response_num].data;
        ++response_num;
        const auto & zk_metadata                    = response_exists[response_num].data;
        ++response_num;
        const auto & zk_columns                     = response_exists[response_num].data;
        ++response_num;
        const auto & zk_metadata_version            = response_exists[response_num].data;
        ++response_num;
        const auto & zk_min_unprocessed_insert_time = response_exists[response_num].data;
        ++response_num;
        const auto & zk_max_processed_insert_time   = response_exists[response_num].data;
        ++response_num;
        const auto & zk_mutation_pointer            = response_exists[response_num].data;
        ++response_num;
        const auto & zk_creator_info                = response_exists[response_num].data;
        ++response_num;

        /// The `metadata` and `columns` nodes could have been written by a server version that
        /// serialized the same table definition to a different text: the redundant parentheses
        /// the user has written around key or column expressions were kept by some versions and
        /// are suppressed now (`IAST::FormatSettings::ignore_redundant_parentheses`). When the
        /// texts differ, compare structurally, so that a retry of a partially created replica
        /// after an upgrade still recognizes its own nodes. These lambdas are only reached for
        /// an empty, never-active replica at our own path; a structural mismatch or unparseable
        /// node throws (e.g. `METADATA_MISMATCH`), which describes the problem better than the
        /// `REPLICA_ALREADY_EXISTS` the fall-through create attempt would produce.
        auto is_same_metadata = [&](const String & zk_metadata_str)
        {
            if (zk_metadata_str == local_metadata)
                return true;
            auto zk_metadata_parsed = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
                zk_metadata_str,
                metadata_snapshot->getColumns(),
                metadata_snapshot->add_minmax_index_for_numeric_columns,
                metadata_snapshot->add_minmax_index_for_string_columns,
                getContext());
            return ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).checkEquals(
                zk_metadata_parsed,
                metadata_snapshot->columns,
                metadata_snapshot->virtuals,
                getStorageID().getNameForLogs(),
                getContext());
        };

        auto is_same_columns = [&](const String & zk_columns_str)
        {
            if (zk_columns_str == local_columns)
                return true;
            return ColumnsDescription::parse(zk_columns_str) == metadata_snapshot->getColumns();
        };

        if (zk_host.empty() &&
            zk_log_pointer.empty() &&
            zk_queue.empty() &&
            zk_parts.empty() &&
            zk_flags.empty() &&
            (zk_is_lost == "0" || zk_is_lost == "1") &&
            is_same_metadata(zk_metadata) &&
            is_same_columns(zk_columns) &&
            zk_metadata_version == local_metadata_version &&
            zk_min_unprocessed_insert_time.empty() &&
            zk_max_processed_insert_time.empty() &&
            zk_mutation_pointer.empty() &&
            zk_creator_info == creator_info)
        {
            LOG_DEBUG(log, "Empty replica {} exists, will use it", replica_path);
            return;
        }
    }

    Coordination::Error code{};

    do
    {
        /// Check if the query was cancelled.
        if (process_list_element)
            process_list_element->checkTimeLimit();

        Coordination::Stat replicas_stat;
        String replicas_value;

        if (!zookeeper->tryGet(zookeeper_path + "/replicas", replicas_value, &replicas_stat))
            throw Exception(ErrorCodes::ALL_REPLICAS_LOST,
                "Cannot create a replica of the table {}, because the last replica of the table was dropped right now",
                zookeeper_path);

        /// It is not the first replica, we will mark it as "lost", to immediately repair (clone) from existing replica.
        /// By the way, it's possible that the replica will be first, if all previous replicas were removed concurrently.
        const String is_lost_value = replicas_stat.numChildren ? "1" : "0";

        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(replica_path, "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/host", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/log_pointer", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/queue", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/parts", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/flags", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/is_lost", is_lost_value,
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/metadata", local_metadata,
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/columns", local_columns,
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/metadata_version", local_metadata_version,
            zkutil::CreateMode::Persistent));

        /// The following 3 nodes were added in version 1.1.xxx, so we create them here, not in createNewZooKeeperNodes()
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/min_unprocessed_insert_time", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/max_processed_insert_time", "",
            zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/mutation_pointer", "",
            zkutil::CreateMode::Persistent));

        ops.emplace_back(zkutil::makeCreateRequest(replica_path + "/creator_info", creator_info,
            zkutil::CreateMode::Persistent));

        /// Check version of /replicas to see if there are any replicas created at the same moment of time.
        ops.emplace_back(zkutil::makeSetRequest(zookeeper_path + "/replicas", "last added replica: " + replica_name, replicas_stat.version));

        Coordination::Responses responses;
        code = zookeeper->tryMulti(ops, responses);

        switch (code)
        {
            case Coordination::Error::ZNODEEXISTS:
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} already exists", replica_path);
            case Coordination::Error::ZBADVERSION:
                LOG_INFO(log, "Retrying createReplica(), because some other replicas were created at the same time");
                break;
            case Coordination::Error::ZNONODE:
                throw Exception(ErrorCodes::ALL_REPLICAS_LOST, "Table {} was suddenly removed", zookeeper_path);
            default:
                zkutil::KeeperMultiException::check(code, ops, responses);
        }
    } while (code == Coordination::Error::ZBADVERSION);
}

ZooKeeperRetriesInfo StorageReplicatedMergeTree::getCreateQueryZooKeeperRetriesInfo() const
{
    std::lock_guard lock{create_query_zookeeper_retries_info_mutex};
    return create_query_zookeeper_retries_info;
}

void StorageReplicatedMergeTree::clearCreateQueryZooKeeperRetriesInfo()
{
    std::lock_guard lock{create_query_zookeeper_retries_info_mutex};
    create_query_zookeeper_retries_info = {};
}


zkutil::ZooKeeperPtr StorageReplicatedMergeTree::getZooKeeperIfTableShutDown() const
{
    zkutil::ZooKeeperPtr maybe_new_zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_info.zookeeper_name);
    maybe_new_zookeeper->sync(zookeeper_path);
    return maybe_new_zookeeper;
}

std::vector<String> StorageReplicatedMergeTree::getZookeeperZeroCopyLockPaths() const
{
    const auto settings = getSettings();
    if (!(*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        return {};
    }

    const auto & disks = getStoragePolicy()->getDisks();
    std::set<String> disk_types_with_zero_copy;
    for (const auto & disk : disks)
    {
        if (!disk->supportZeroCopyReplication())
            continue;

        disk_types_with_zero_copy.insert(disk->getDataSourceDescription().name());
    }

    const auto actual_table_shared_id = getTableSharedID();

    std::vector<String> result;
    result.reserve(disk_types_with_zero_copy.size());

    for (const auto & disk_type: disk_types_with_zero_copy)
    {
        auto zero_copy = fmt::format("zero_copy_{}", disk_type);
        auto zero_copy_path = zkutil::joinZooKeeperPath(
            getContext()->getMacros()->expand((*settings)[MergeTreeSetting::remote_fs_zero_copy_zookeeper_path].toString()), zero_copy);

        result.push_back(zkutil::joinZooKeeperPath(zero_copy_path, actual_table_shared_id));
    }

    return result;
}

void StorageReplicatedMergeTree::dropZookeeperZeroCopyLockPaths(zkutil::ZooKeeperPtr zookeeper, const std::vector<String> & zero_copy_locks_paths,
                                                                LoggerPtr logger)
{
    for (const auto & zero_copy_locks_root : zero_copy_locks_paths)
    {
        auto code = zookeeper->tryRemove(zero_copy_locks_root);
        if (code == Coordination::Error::ZNOTEMPTY)
        {
            LOG_WARNING(logger, "Zero copy locks are not empty for {}. There are some lost locks inside. "
                              "Removing them all.", zero_copy_locks_root);
            zookeeper->tryRemoveRecursive(zero_copy_locks_root);
        }
        else if (code == Coordination::Error::ZNONODE)
        {
            LOG_INFO(logger, "Zero copy locks directory {} is absent on ZooKeeper.", zero_copy_locks_root);
        }
        else
        {
            chassert(code == Coordination::Error::ZOK);
        }
    }
}

void StorageReplicatedMergeTree::drop()
{
    /// There is also the case when user has configured ClickHouse to wrong ZooKeeper cluster
    /// or metadata of staled replica were removed manually,
    /// in this case, has_metadata_in_zookeeper = false, and we also permit to drop the table.

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::drop");
    bool maybe_has_metadata_in_zookeeper = !has_metadata_in_zookeeper.has_value() || *has_metadata_in_zookeeper;
    zkutil::ZooKeeperPtr zookeeper;
    if (maybe_has_metadata_in_zookeeper)
    {
        /// Table can be shut down, restarting thread is not active
        /// and calling StorageReplicatedMergeTree::getZooKeeper()/getAuxiliaryZooKeeper() won't suffice.
        zookeeper = getZooKeeperIfTableShutDown();
        /// Update zookeeper client, since existing may be expired, while ZooKeeper is required inside dropAllData().
        {
            std::lock_guard lock(current_zookeeper_mutex);
            current_zookeeper = zookeeper;
        }

        /// If probably there is metadata in ZooKeeper, we don't allow to drop the table.
        if (!zookeeper)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Can't drop readonly replicated table (need to drop data in ZooKeeper as well)");
    }

    /// Wait for loading of all outdated parts because
    /// in case of zero copy recursive removal of directory
    /// is not supported and table cannot be dropped.
    if (canUseZeroCopyReplication())
    {
        /// Load remaining parts synchronously because task
        /// for loading is already cancelled in shutdown().
        loadOutdatedDataParts(/*is_async=*/ false);
    }


    /// getZookeeperZeroCopyLockPaths has to be called before dropAllData
    /// otherwise table_shared_id is unknown
    auto zero_copy_locks_paths = getZookeeperZeroCopyLockPaths();

    dropAllData();

    if (maybe_has_metadata_in_zookeeper)
    {
        /// Session could expire, get it again
        zookeeper = getZooKeeperIfTableShutDown();

        auto lost_part_count_path = zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count");
        Coordination::Stat lost_part_count_stat;
        String lost_part_count_str;
        if (zookeeper->tryGet(lost_part_count_path, lost_part_count_str, &lost_part_count_stat))
        {
            UInt64 lost_part_count = lost_part_count_str.empty() ? 0 : parse<UInt64>(lost_part_count_str);
            if (lost_part_count > 0)
                LOG_INFO(log, "Dropping table with non-zero lost_part_count equal to {}", lost_part_count);
        }

        bool last_replica_dropped = dropReplica(zookeeper, zookeeper_info, log.load(), &has_metadata_in_zookeeper);
        if (last_replica_dropped)
        {
            dropZookeeperZeroCopyLockPaths(zookeeper, zero_copy_locks_paths, log.load());
        }
    }
}


bool StorageReplicatedMergeTree::dropReplica(
    zkutil::ZooKeeperPtr zookeeper, const TableZnodeInfo & zookeeper_info, LoggerPtr logger,
    std::optional<bool> * has_metadata_out)
{
    if (zookeeper->expired())
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Table was not dropped because ZooKeeper session has expired.");

    const String & zookeeper_path = zookeeper_info.path;
    auto remote_replica_path = zookeeper_path + "/replicas/" + zookeeper_info.replica_name;

    LOG_INFO(logger, "Removing replica {}, marking it as lost", remote_replica_path);
    /// Mark itself lost before removing, because the following recursive removal may fail
    /// and partially dropped replica may be considered as alive one (until someone will mark it lost)
    zookeeper->trySet(remote_replica_path + "/is_lost", "1");

    /// NOTE: we should check for remote_replica_path existence,
    /// since otherwise DROP REPLICA will fail if the replica had been already removed.
    if (!zookeeper->exists(remote_replica_path))
    {
        LOG_INFO(logger, "Removing replica {} does not exist", remote_replica_path);
        return false;
    }

    {
        /// Remove "host" node first to mark replica as dropped (the choice is arbitrary,
        /// it could be any node without children that exists since ancient server versions and not re-created on startup)
        [[maybe_unused]] auto code = zookeeper->tryRemove(zkutil::joinZooKeeperPath(remote_replica_path, "host"));
        chassert(code == Coordination::Error::ZOK || code == Coordination::Error::ZNONODE);

        /// Then try to remove paths that are known to be flat (all children are leafs)
        Strings flat_nodes = {"flags", "queue", "parts"};
        for (const auto & node : flat_nodes)
        {
            bool removed_quickly = zookeeper->tryRemoveChildrenRecursive(zkutil::joinZooKeeperPath(remote_replica_path, node), /* probably flat */ true);
            if (!removed_quickly)
                LOG_WARNING(logger, "Failed to quickly remove node '{}' and its children, fell back to recursive removal (replica: {})",
                            node, remote_replica_path);
        }

        /// Then try to remove nodes that are known to have no children (and should always exist)
        Coordination::Requests ops;
        for (const auto & node : flat_nodes)
            ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/" + node, -1));

        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/columns", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/is_lost", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/log_pointer", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/max_processed_insert_time", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/min_unprocessed_insert_time", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/metadata", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/metadata_version", -1));
        ops.emplace_back(zkutil::makeRemoveRequest(remote_replica_path + "/mutation_pointer", -1));
        Coordination::Responses res;
        code = zookeeper->tryMulti(ops, res);
        if (code != Coordination::Error::ZOK)
            LOG_WARNING(logger, "Cannot quickly remove nodes without children: {} (replica: {}). Will remove recursively.",
                        code, remote_replica_path);

        /// And finally remove everything else recursively
        /// It may left some garbage if replica_path subtree is concurrently modified
        zookeeper->tryRemoveChildrenRecursive(remote_replica_path);

        /// Update has_metadata_in_zookeeper to avoid retries. Otherwise we can accidentally remove metadata of a new table on retries
        if (has_metadata_out)
            *has_metadata_out = false;

        if (zookeeper->tryRemove(remote_replica_path) != Coordination::Error::ZOK)
            LOG_ERROR(logger, "Replica was not completely removed from ZooKeeper, {} still exists and may contain some garbage.", remote_replica_path);
    }

    /// Check that `zookeeper_path` exists: it could have been deleted by another replica after execution of previous line.
    Strings replicas;
    if (Coordination::Error::ZOK != zookeeper->tryGetChildren(zookeeper_path + "/replicas", replicas) || !replicas.empty())
        return false;

    LOG_INFO(logger, "{} is the last replica, will remove table", remote_replica_path);

    /** At this moment, another replica can be created and we cannot remove the table.
      * Try to remove /replicas node first. If we successfully removed it,
      * it guarantees that we are the only replica that proceed to remove the table
      * and no new replicas can be created after that moment (it requires the existence of /replicas node).
      * and table cannot be recreated with new /replicas node on another servers while we are removing data,
      * because table creation is executed in single transaction that will conflict with remaining nodes.
      */

    /// Node /dropped works like a lock that protects from concurrent removal of old table and creation of new table.
    /// But recursive removal may fail in the middle of operation leaving some garbage in zookeeper_path, so
    /// we remove it on table creation if there is /dropped node. Creating thread may remove /dropped node created by
    /// removing thread, and it causes race condition if removing thread is not finished yet.
    /// To avoid this we also create ephemeral child before starting recursive removal.
    /// (The existence of child node does not allow to remove parent node).
    Coordination::Requests ops;
    Coordination::Responses responses;
    String drop_lock_path = zookeeper_path + "/dropped/lock";
    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/replicas", -1));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/dropped", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(drop_lock_path, "", zkutil::CreateMode::Ephemeral));
    Coordination::Error code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
    {
        LOG_WARNING(logger, "Table {} is already started to be removing by another replica right now", remote_replica_path);
        return false;
    }
    if (code == Coordination::Error::ZNOTEMPTY)
    {
        LOG_WARNING(logger, "Another replica was suddenly created, will keep the table {}", remote_replica_path);
        return false;
    }
    if (code != Coordination::Error::ZOK)
    {
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
    else
    {
        auto metadata_drop_lock = zkutil::EphemeralNodeHolder::existing(drop_lock_path, *zookeeper);
        LOG_INFO(logger, "Removing table {} (this might take several minutes)", zookeeper_path);
        removeTableNodesFromZooKeeper(zookeeper, zookeeper_info, metadata_drop_lock, logger);
    }

    return true;
}


bool StorageReplicatedMergeTree::dropReplica(const String & drop_replica, LoggerPtr logger)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::dropReplica");
    zkutil::ZooKeeperPtr zookeeper = getZooKeeperIfTableShutDown();

    /// NOTE it's not atomic: replica may become active after this check, but before dropReplica(...)
    /// However, the main use case is to drop dead replica, which cannot become active.
    /// This check prevents only from accidental drop of some other replica.
    if (zookeeper->exists(zookeeper_info.path + "/replicas/" + drop_replica + "/is_active"))
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Can't drop replica: {}, because it's active", drop_replica);

    TableZnodeInfo info = zookeeper_info;
    info.replica_name = drop_replica;
    return dropReplica(zookeeper, info, logger);
}


bool StorageReplicatedMergeTree::removeTableNodesFromZooKeeper(zkutil::ZooKeeperPtr zookeeper,
        const TableZnodeInfo & zookeeper_info2, const zkutil::EphemeralNodeHolder::Ptr & metadata_drop_lock, LoggerPtr logger)
{
    const String & zookeeper_path = zookeeper_info2.path;
    bool completely_removed = false;

    /// NOTE /block_numbers/ actually is not flat, because /block_numbers/<partition_id>/ may have ephemeral children,
    /// but we assume that all ephemeral block locks are already removed when table is being dropped.
    static constexpr std::array flat_nodes = {"block_numbers", "blocks", "async_blocks", "deduplication_hashes", "leader_election", "log", "mutations", "pinned_part_uuids"};

    /// First try to remove paths that are known to be flat
    for (const auto * node : flat_nodes)
    {
        bool removed_quickly = zookeeper->tryRemoveChildrenRecursive(zkutil::joinZooKeeperPath(zookeeper_path, node), /* probably flat */ true);
        if (!removed_quickly)
            LOG_WARNING(logger, "Failed to quickly remove node '{}' and its children, fell back to recursive removal (table: {})",
                        node, zookeeper_path);
    }

    /// Then try to remove nodes that are known to have no children (and should always exist)
    Coordination::Requests ops;
    for (const auto * node : flat_nodes)
        ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/" + node, -1));

    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/alter_partition_version", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/columns", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/metadata", -1));
    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/table_shared_id", -1));
    Coordination::Responses res;
    auto code = zookeeper->tryMulti(ops, res);
    if (code != Coordination::Error::ZOK)
        LOG_WARNING(logger, "Cannot quickly remove nodes without children: {} (table: {}). Will remove recursively.",
                    code, zookeeper_path);

    FailPointInjection::pauseFailPoint(FailPoints::replicated_table_remove_zk_before_get_children);

    Strings children;
    code = zookeeper->tryGetChildren(zookeeper_path, children);
    if (code == Coordination::Error::ZNONODE)
    {
        /// It is possible if ZooKeeper session expired and ephemeral drop lock was deleted,
        /// allowing another process to complete the removal. The table is completely gone.
        LOG_WARNING(logger, "Table {} was already removed from ZooKeeper, looks like a concurrent operation removed it", zookeeper_path);
        return true;
    }

    for (const auto & child : children)
    {
        if (child != "dropped")
            zookeeper->tryRemoveRecursive(zkutil::joinZooKeeperPath(zookeeper_path, child));
    }

    FailPointInjection::pauseFailPoint(FailPoints::replicated_table_remove_zk_before_final_multi);

    ops.clear();
    Coordination::Responses responses;
    ops.emplace_back(zkutil::makeRemoveRequest(metadata_drop_lock->getPath(), -1));
    ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(zookeeper_path, "dropped"), -1));
    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path, -1));
    code = zookeeper->tryMulti(ops, responses, /* check_session_valid */ true);

    if (code == Coordination::Error::ZNONODE)
    {
        /// It is possible if ZooKeeper session expired and the ephemeral drop lock was deleted,
        /// allowing another process to complete the removal or create a new table.
        LOG_WARNING(logger, "Table {} was not completely removed from ZooKeeper, some nodes were already removed by a concurrent operation", zookeeper_path);
    }
    else if (code == Coordination::Error::ZNOTEMPTY)
    {
        LOG_ERROR(
            logger,
            "Table was not completely removed from ZooKeeper, {} still exists and may contain some garbage, "
            "but someone is removing it right now.",
            zookeeper_path);
    }
    else if (code != Coordination::Error::ZOK)
    {
        /// It is still possible that ZooKeeper session is expired or server is killed in the middle of the delete operation.
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
    else
    {
        metadata_drop_lock->setAlreadyRemoved();
        completely_removed = true;
        LOG_INFO(logger, "Table {} was successfully removed from ZooKeeper", zookeeper_path);

        try
        {
            zookeeper_info2.dropAncestorZnodesIfNeeded(zookeeper);
        }
        catch (...)
        {
            LOG_WARNING(logger, "Failed to drop ancestor znodes {} - {} after dropping table: {}", zookeeper_info2.path_prefix_for_drop, zookeeper_info2.path, getCurrentExceptionMessage(false));
        }
    }

    return completely_removed;
}


/** Verify that list of columns and table storage_settings_ptr match those specified in ZK (/metadata).
  * If not, throw an exception.
  */
bool StorageReplicatedMergeTree::checkTableStructure(
    const String & zookeeper_prefix, const StorageMetadataPtr & metadata_snapshot, int32_t * metadata_version, bool strict_check,
    const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    bool same_structure = false;
    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::checkTableStructure", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            same_structure = checkTableStructureAttempt(zookeeper_prefix, metadata_snapshot, metadata_version, strict_check);
        });
    }
    else
    {
        same_structure = checkTableStructureAttempt(zookeeper_prefix, metadata_snapshot, metadata_version, strict_check);
    }
    return same_structure;
}


bool StorageReplicatedMergeTree::checkTableStructureAttempt(
    const String & zookeeper_prefix, const StorageMetadataPtr & metadata_snapshot, int32_t * metadata_version, bool strict_check) const
{
    auto zookeeper = getZooKeeper();

    ReplicatedMergeTreeTableMetadata old_metadata(*this, metadata_snapshot);

    Coordination::Stat metadata_stat;
    String metadata_str = zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_prefix, "metadata"), &metadata_stat);
    auto metadata_from_zk = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        metadata_str, metadata_snapshot->getColumns(),
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());
    bool is_metadata_equal = old_metadata.checkEquals(metadata_from_zk, metadata_snapshot->columns, metadata_snapshot->virtuals, getStorageID().getNameForLogs(), getContext(), /*check_index_granularity*/ true, strict_check, log.load());

    if (metadata_version)
        *metadata_version = metadata_stat.version;

    Coordination::Stat columns_stat;
    auto columns_from_zk = ColumnsDescription::parse(zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_prefix, "columns"), &columns_stat));

    const ColumnsDescription & old_columns = metadata_snapshot->getColumns();
    if (columns_from_zk == old_columns && is_metadata_equal)
        return true;

    if (!strict_check && metadata_stat.version != 0)
    {
        LOG_WARNING(log, "Table columns structure in ZooKeeper is different from local table structure. "
                    "Assuming it's because the table was altered concurrently. Metadata version: {}. Local columns:\n"
                    "{}\nZookeeper columns:\n{}", metadata_stat.version, old_columns.toString(true), columns_from_zk.toString(true));
        return false;
    }

    throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
        "Table columns structure in ZooKeeper is different from local table structure. Local columns:\n"
        "{}\nZookeeper columns:\n{}", old_columns.toString(true), columns_from_zk.toString(true));
}

void StorageReplicatedMergeTree::setTableStructure(const StorageID & table_id, const ContextPtr & local_context,
    ColumnsDescription new_columns, const ReplicatedMergeTreeTableMetadata::Diff & metadata_diff, int32_t new_metadata_version)
{
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    const StorageInMemoryMetadata & old_metadata = *metadata_snapshot;

    StorageInMemoryMetadata new_metadata = metadata_diff.getNewMetadata(new_columns, old_metadata.virtuals, local_context, old_metadata);
    new_metadata.setMetadataVersion(new_metadata_version);

    /// Implicit statistics (auto_statistics_types) are not serialized to ZooKeeper,
    /// so we need to re-add them after loading metadata from ZK.
    auto settings = getSettings();
    auto [auto_stats_types, _] = getNewImplicitStatisticsTypes(new_metadata, *settings);
    addImplicitStatistics(new_metadata.columns, auto_stats_types);

    /// Even if the primary/sorting/partition keys didn't change we must reinitialize it
    /// because primary/partition key column types might have changed.
    checkTTLExpressions(new_metadata, old_metadata);
    setPropertiesAndResetSerializationHints(new_metadata, old_metadata);

    try
    {
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/false);
    }
    catch (...)
    {
        LOG_ERROR(log, "Failed to set table structure, reverting changes");
        /// Hints too, otherwise the revert pairs old column types with the new-typed hints the
        /// publish above built. Safe here because this function never calls `changeSettings`.
        setPropertiesAndResetSerializationHints(old_metadata, new_metadata);
        throw;
    }
}


/** If necessary, restore a part, replica itself adds a record for its receipt.
  * What time should I put for this entry in the queue? Time is taken into account when calculating lag of replica.
  * For these purposes, it makes sense to use creation time of missing part
  *  (that is, in calculating lag, it will be taken into account how old is the part we need to recover).
  */
static time_t tryGetPartCreateTime(zkutil::ZooKeeperPtr & zookeeper, const String & replica_path, const String & part_name)
{
    time_t res = 0;

    /// We get creation time of part, if it still exists (was not merged, for example).
    Coordination::Stat stat;
    String unused;
    if (zookeeper->tryGet(zkutil::joinZooKeeperPath(replica_path, "parts", part_name), unused, &stat))
        res = stat.ctime / 1000;

    return res;
}

void StorageReplicatedMergeTree::paranoidCheckForCoveredPartsInZooKeeperOnStart(const Strings & parts_in_zk, const Strings & parts_to_fetch) const
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    constexpr bool paranoid_check_for_covered_parts_default = true;
#else
    constexpr bool paranoid_check_for_covered_parts_default = false;
#endif

    bool paranoid_check_for_covered_parts = Context::getGlobalContextInstance()->getConfigRefSlow().getBool(
        "replicated_merge_tree_paranoid_check_on_startup", paranoid_check_for_covered_parts_default);
    if (!paranoid_check_for_covered_parts)
        return;

    ActiveDataPartSet active_set(format_version);
    for (const auto & part_name : parts_in_zk)
        active_set.add(part_name);

    const auto disks = getStoragePolicy()->getDisks();
    auto path = getRelativeDataPath();

    for (const auto & part_name : parts_in_zk)
    {
        String covering_part = active_set.getContainingPart(part_name);
        if (part_name == covering_part)
            continue;

        bool found = false;
        for (const DiskPtr & disk : disks)
            if (disk->existsDirectory(pathToGenericString(fs::path(path) / part_name)))
                found = true;

        /// It is OK if the exact covered part is absent locally when an active
        /// local part already covers it.
        if (!found && getActiveContainingPart(part_name))
            found = true;

        if (!found)
            found = std::find(parts_to_fetch.begin(), parts_to_fetch.end(), part_name) != parts_to_fetch.end();

        /// A covered `ZooKeeper` part can be missing from disk after a local `Active`
        /// part has superseded it. This does not need a fetch and should not trigger
        /// the false-positive `part is lost forever` path.
        if (!found)
        {
            auto local_covering_part = getActiveContainingPart(part_name);
            if (local_covering_part && local_covering_part->name != part_name)
                found = true;
        }

        if (!found)
        {
            LOG_WARNING(
                log,
                "Part {} of table {} exists in ZooKeeper and covered by another part in ZooKeeper ({}), but doesn't exist on any disk. "
                "It may cause false-positive 'part is lost forever' messages",
                part_name,
                getStorageID().getNameForLogs(),
                covering_part);
            ProfileEvents::increment(ProfileEvents::ReplicatedCoveredPartsInZooKeeperOnStart);
            chassert(false);
        }
    }
}

void StorageReplicatedMergeTree::checkParts(bool skip_sanity_checks)
{
    if (checkPartsImpl(skip_sanity_checks))
        return;

    /// We failed to check parts in an optimistic way, and now we need all the parts including Outdated parts to check them correctly.
    waitForOutdatedPartsToBeLoaded();

    if (checkPartsImpl(skip_sanity_checks))
        return;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "checkPartsImpl returned false after loading Outdated parts");
}

bool StorageReplicatedMergeTree::checkPartsImpl(bool skip_sanity_checks)
{
    auto zookeeper = getZooKeeper();

    Strings expected_parts_vec = zookeeper->getChildren(zkutil::joinZooKeeperPath(replica_path, "parts"));

    /// Parts in ZK.
    NameSet expected_parts(expected_parts_vec.begin(), expected_parts_vec.end());

    /// There are no PreActive parts at startup.
    bool incomplete_list_of_outdated_parts = !outdated_data_parts_loading_finished;
    auto parts = getDataParts({MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated}, {MergeTreePartInfo::Kind::Regular});

    /** Local parts that are not in ZK.
      * In very rare cases they may cover missing parts
      * and someone may think that pushing them to zookeeper is good idea.
      * But actually we can't precisely determine that ALL missing parts
      * covered by this unexpected part. So missing parts will be downloaded.
      */
    /// Intersection of local parts and expected parts
    ActiveDataPartSet local_expected_parts_set(format_version);

    for (const auto & part : parts)
    {
        local_expected_parts_set.add(part->name);
    }

    /// Which parts should be taken from other replicas.
    Strings parts_to_fetch;

    for (const String & missing_name : expected_parts)
        if (!getActiveContainingPart(missing_name))
            parts_to_fetch.push_back(missing_name);

    /// The paranoid check looks for parts that exist in ZooKeeper and are covered by another ZK part,
    /// but don't exist in the in-memory data_parts set. When outdated parts are still being loaded
    /// asynchronously, a covered part may exist on disk but not yet be in the data_parts set,
    /// causing a false positive. Skip the check on the first (optimistic) call; it will run on the
    /// second call after `waitForOutdatedPartsToBeLoaded` in `checkParts`.
    if (!incomplete_list_of_outdated_parts)
        paranoidCheckForCoveredPartsInZooKeeperOnStart(expected_parts_vec, parts_to_fetch);

    waitForUnexpectedPartsToBeLoaded();

    /// Two empty unexpected parts on disk can have block ranges that intersect without one fully
    /// containing the other (for example, `all_0_5_2` and `all_2_11_3`). The `uncovered` flag is
    /// computed in `MergeTreeData::loadDataParts` as "no other unexpected part contains me", but
    /// containment is strict — two parts can both be uncovered and still share blocks. Adding the
    /// second one to a plain `ActiveDataPartSet` aborts startup with `LOGICAL_ERROR` (STID
    /// `2352-49be`).
    ///
    /// Use `OverlappingPartCovering`: it stores the non-overlapping markers in a fast lookup
    /// structure and keeps the rest in an auxiliary list, but `getContainingPart` consults both,
    /// so an unexpected part that is covered only by an overlapping marker is still classified as
    /// covered downstream. This avoids the related `TOO_MANY_UNEXPECTED_DATA_PARTS` regression
    /// that a naive "skip the second marker" fix would introduce.
    OverlappingPartCovering set_of_empty_unexpected_parts(format_version);
    for (const auto & load_state : unexpected_data_parts)
    {
        if (load_state.is_broken || load_state.part->rows_count || !load_state.uncovered)
            continue;

        String overlapping_reason;
        set_of_empty_unexpected_parts.add(load_state.part->info, load_state.part->name, &overlapping_reason);
        if (!overlapping_reason.empty())
            LOG_WARNING(
                log,
                "Empty unexpected part {} overlaps another empty unexpected part without containment: {}; "
                "keeping it as a covering candidate via the auxiliary index",
                load_state.part->name,
                overlapping_reason);
    }
    if (auto empty_count = set_of_empty_unexpected_parts.size())
    {
        LOG_WARNING(log, "Found {} empty unexpected parts (probably some dropped parts were not cleaned up before restart): [{}]",
                 empty_count, fmt::join(set_of_empty_unexpected_parts.getParts(), ", "));
        if (auto overlapping_parts = set_of_empty_unexpected_parts.getOverlappingParts(); !overlapping_parts.empty())
            LOG_WARNING(log, "Of those, {} have block ranges that intersect another empty unexpected part without containment: [{}]",
                     overlapping_parts.size(), fmt::join(overlapping_parts, ", "));
    }

    /** To check the adequacy, for the parts that are in the FS, but not in ZK, we will only consider not the most recent parts.
      * Because unexpected new parts usually arise only because they did not have time to enroll in ZK with a rough restart of the server.
      * It also occurs from deduplicated parts that did not have time to retire.
      */
    size_t unexpected_parts_nonnew = 0;
    UInt64 unexpected_parts_nonnew_rows = 0;
    UInt64 unexpected_parts_rows = 0;

    Strings covered_unexpected_parts;
    std::unordered_set<String> uncovered_unexpected_parts;
    std::unordered_set<String> restorable_unexpected_parts;
    UInt64 uncovered_unexpected_parts_rows = 0;

    /// `makeCloneInDetached` hard-links a part into detached/<reason>_<name>[_tryN] and outdates it in memory only, so a
    /// restart before cleanup loads it again; such a part has exactly the files of its copy, each the same inode.
    [[maybe_unused]] static constexpr std::array<std::string_view, 4> clone_reasons = {"broken", "covered-by-broken", "unexpected", "clone"};
    std::map<std::pair<String, MergeTreePartInfo>, std::vector<String>> detached_copies;
    /// Not on Windows: `IDisk::stat` gives the CRT's `struct stat` there, whose `st_ino` is zero for every file and
    /// whose `st_dev` is the drive, so two independent parts with the same file names would look like hard links of
    /// each other, and the unexpected one would be removed instead of being kept as `detached/ignored_*`.
#if !defined(OS_WINDOWS)
    if (!unexpected_data_parts.empty())
        for (const auto & detached : getDetachedParts())
            if (detached.valid_name && detached.disk->supportsStat()
                && std::ranges::find(clone_reasons, detached.prefix) != clone_reasons.end())
                detached_copies[{detached.disk->getName(), static_cast<const MergeTreePartInfo &>(detached)}].push_back(detached.dir_name);
#endif
    std::unordered_set<const IMergeTreeDataPart *> parts_already_detached;

    for (const auto & load_state : unexpected_data_parts)
    {
        if (load_state.is_broken)
            continue;
        unexpected_parts_rows += load_state.part->rows_count;

        const auto & disk = load_state.loading_info->disk;
        if (auto copies = detached_copies.find({disk->getName(), load_state.part->info}); copies != detached_copies.end())
        {
            const fs::path data_path = relative_data_path;
            FileIds part_files;
            collectFileIds(*disk, data_path / load_state.part->name, "", part_files);
            auto copy = std::ranges::find_if(copies->second, [&](const String & dir_name)
            {
                FileIds copy_files;
                collectFileIds(*disk, data_path / DETACHED_DIR_NAME / dir_name, "", copy_files);
                return !part_files.empty() && copy_files == part_files;
            });
            if (copy != copies->second.end())
            {
                LOG_INFO(log, "Unexpected part {} has the same files as detached part {}, assuming it was detached just before restart",
                         load_state.part->name, *copy);
                covered_unexpected_parts.push_back(load_state.part->name);
                parts_already_detached.insert(load_state.part.get());
                continue;
            }
        }

        /// This part may be covered by some expected part that is active and present locally
        /// Probably we just did not remove this part from disk before restart (but removed from ZooKeeper)
        String covering_local_part = local_expected_parts_set.getContainingPart(load_state.part->name);
        if (!covering_local_part.empty())
        {
            covered_unexpected_parts.push_back(load_state.part->name);
            continue;
        }

        String covering_empty_part = set_of_empty_unexpected_parts.getContainingPart(load_state.part->info);
        if (!covering_empty_part.empty())
        {
            LOG_INFO(log, "Unexpected part {} is covered by empty part {}, assuming it has been dropped just before restart",
                        load_state.part->name, covering_empty_part);
            covered_unexpected_parts.push_back(load_state.part->name);
            continue;
        }

        auto covered_parts = local_expected_parts_set.getPartInfosCoveredBy(load_state.part->info);

        if (MergeTreePartInfo::areAllBlockNumbersCovered(load_state.part->info, covered_parts))
        {
            restorable_unexpected_parts.insert(load_state.part->name);
            continue;
        }

        /// We have uncovered unexpected parts, and we are not sure if we can restore them or not.
        /// So we have to exit, load all Outdated parts, and check again.
        if (incomplete_list_of_outdated_parts)
        {
            LOG_INFO(log, "Outdated parts are not loaded yet, but we may need them to check if unexpected parts can be recovered. "
                          "Need retry.");
            return false;
        }

        /// Part is unexpected and we don't have covering part: it's suspicious
        uncovered_unexpected_parts.insert(load_state.part->name);
        uncovered_unexpected_parts_rows += load_state.part->rows_count;

        if (load_state.part->info.level > 0)
        {
            ++unexpected_parts_nonnew;
            unexpected_parts_nonnew_rows += load_state.part->rows_count;
        }
    }

    const UInt64 parts_to_fetch_blocks = std::accumulate(parts_to_fetch.cbegin(), parts_to_fetch.cend(), 0,
        [&](UInt64 acc, const String & part_name)
        {
            if (const auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version))
                return acc + part_info->getBlocksCount();

            LOG_ERROR(log, "Unexpected part name: {}", part_name);
            return acc;
        });

    /** We can automatically synchronize data,
      *  if the ratio of the total number of errors to the total number of parts (minimum - on the local filesystem or in ZK)
      *  is no more than some threshold (for example 50%).
      *
      * A large ratio of mismatches in the data on the filesystem and the expected data
      *  may indicate a configuration error (the server accidentally connected as a replica not from right shard).
      * In this case, the protection mechanism does not allow the server to start.
      */

    UInt64 total_rows_on_filesystem = 0;
    for (const auto & part : parts)
        total_rows_on_filesystem += part->rows_count;
    /// We need to sum the rows count of all unexpected data parts;
    for (const auto & part : unexpected_data_parts)
        total_rows_on_filesystem += part.part->rows_count;

    const auto storage_settings_ptr = getSettings();
    bool insane = static_cast<double>(uncovered_unexpected_parts_rows) > static_cast<double>(total_rows_on_filesystem) * static_cast<double>((*storage_settings_ptr)[MergeTreeSetting::replicated_max_ratio_of_wrong_parts]);

    constexpr auto sanity_report_fmt = "The local set of parts of table {} doesn't look like the set of parts in ZooKeeper: "
        "{} rows of {} total rows in filesystem are suspicious. "
        "There are {} uncovered unexpected parts with {} rows ({} of them is not just-written with {} rows), "
        "{} missing parts (with {} blocks), {} covered unexpected parts (with {} rows).";

    constexpr auto sanity_report_debug_fmt = "Uncovered unexpected parts: {}. Restorable unexpected parts: {}. Missing parts: {}. Covered unexpected parts: {}. Expected parts: {}.";

    if (insane && !skip_sanity_checks)
    {
        LOG_DEBUG(log, sanity_report_debug_fmt, fmt::join(uncovered_unexpected_parts, ", "), fmt::join(restorable_unexpected_parts, ", "), fmt::join(parts_to_fetch, ", "),
                  fmt::join(covered_unexpected_parts, ", "), fmt::join(expected_parts, ", "));
        throw Exception(ErrorCodes::TOO_MANY_UNEXPECTED_DATA_PARTS, sanity_report_fmt, getStorageID().getNameForLogs(),
                        formatReadableQuantity(uncovered_unexpected_parts_rows),
                        formatReadableQuantity(total_rows_on_filesystem),
                        uncovered_unexpected_parts.size(), uncovered_unexpected_parts_rows, unexpected_parts_nonnew, unexpected_parts_nonnew_rows,
                        parts_to_fetch.size(), parts_to_fetch_blocks, covered_unexpected_parts.size(),
                        unexpected_parts_rows - uncovered_unexpected_parts_rows);
    }

    if (unexpected_parts_nonnew_rows > 0 || uncovered_unexpected_parts_rows > 0 || !restorable_unexpected_parts.empty())
    {
        LOG_DEBUG(log, sanity_report_debug_fmt, fmt::join(uncovered_unexpected_parts, ", "), fmt::join(restorable_unexpected_parts, ", "), fmt::join(parts_to_fetch, ", "),
                  fmt::join(covered_unexpected_parts, ", "), fmt::join(expected_parts, ", "));
        LOG_WARNING(log, sanity_report_fmt, getStorageID().getNameForLogs(),
                    formatReadableQuantity(uncovered_unexpected_parts_rows), formatReadableQuantity(total_rows_on_filesystem),
                    uncovered_unexpected_parts.size(), uncovered_unexpected_parts_rows, unexpected_parts_nonnew, unexpected_parts_nonnew_rows,
                    parts_to_fetch.size(), parts_to_fetch_blocks, covered_unexpected_parts.size(), unexpected_parts_rows - uncovered_unexpected_parts_rows);
    }
    else
    {
        if (!parts_to_fetch.empty())
            LOG_DEBUG(log, "Found parts to fetch (exist in zookeeper, but not locally): [{}]", fmt::join(parts_to_fetch, ", "));
    }

    /// Add to the queue jobs to pick up the missing parts from other replicas and remove from ZK the information that we have them.
    queue.setBrokenPartsToEnqueueFetchesOnLoading(std::move(parts_to_fetch));

    /// detached all unexpected data parts after sanity check.
    for (auto & part_state : unexpected_data_parts)
    {
        /// Detached as `broken-on-start` when it was loaded.
        if (part_state.is_broken)
            continue;

        if (!parts_already_detached.contains(part_state.part.get()))
        {
            part_state.part->renameToDetached("ignored", /* ignore_error= */ true);
            continue;
        }
        try
        {
            part_state.part->remove();
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("while removing unexpected part {}", part_state.part->name));
        }
    }
    unexpected_data_parts.clear();

    return true;
}


void StorageReplicatedMergeTree::syncPinnedPartUUIDs(const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    String new_pinned_part_uuids_str;
    Coordination::Stat new_stat;

    auto read_pinned_part_uuids = [&]
    {
        auto zookeeper = getZooKeeper();
        new_pinned_part_uuids_str = zookeeper->get(zookeeper_path + "/pinned_part_uuids", &new_stat);
    };

    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::syncPinnedPartUUIDs", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            read_pinned_part_uuids();
        });
    }
    else
    {
        read_pinned_part_uuids();
    }

    std::lock_guard lock(pinned_part_uuids_mutex);

    /// Unsure whether or not this can be called concurrently.
    if (pinned_part_uuids->stat.version < new_stat.version)
    {
        auto new_pinned_part_uuids = std::make_shared<PinnedPartUUIDs>();
        new_pinned_part_uuids->fromString(new_pinned_part_uuids_str);
        new_pinned_part_uuids->stat = new_stat;

        pinned_part_uuids = new_pinned_part_uuids;
    }
}

bool StorageReplicatedMergeTree::checkPartChecksumsAndAddCommitOps(
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const DataPartPtr & part,
    Coordination::Requests & ops,
    String part_name,
    NameSet & absent_replicas_paths)
{
    if (part_name.empty())
        part_name = part->name;

    auto local_part_header = ReplicatedMergeTreePartHeader::fromPart(*part);

    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
    std::shuffle(replicas.begin(), replicas.end(), thread_local_rng);
    bool part_found = false;
    bool part_exists_on_our_replica = false;

    for (const String & replica : replicas)
    {
        String current_part_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "parts", part_name);
        String part_zk_str;
        if (!zookeeper->tryGet(current_part_path, part_zk_str))
        {
            absent_replicas_paths.emplace(current_part_path);
            continue;
        }

        part_found = true;
        if (replica == replica_name)
            part_exists_on_our_replica = true;


        ReplicatedMergeTreePartHeader replica_part_header;
        if (part_zk_str.empty())
        {
            String columns_str;
            String checksums_str;

            if (zookeeper->tryGet(zkutil::joinZooKeeperPath(current_part_path, "columns"), columns_str) &&
                zookeeper->tryGet(zkutil::joinZooKeeperPath(current_part_path, "checksums"), checksums_str))
            {
                replica_part_header = ReplicatedMergeTreePartHeader::fromColumnsAndChecksumsZNodes(columns_str, checksums_str);
            }
            else
            {
                if (zookeeper->exists(current_part_path))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} has empty header and does not have columns and checksums. "
                                                               "Looks like a bug.", current_part_path);
                LOG_INFO(log, "Not checking checksums of part {} with replica {} because part was removed from ZooKeeper", part_name, replica);
                continue;
            }
        }
        else
        {
            replica_part_header = ReplicatedMergeTreePartHeader::fromString(part_zk_str);
        }

        if (replica_part_header.getColumnsHash() != local_part_header.getColumnsHash()
            && replica_part_header.getColumnsHash() != ReplicatedMergeTreePartHeader::getStoredColumnsHash(*part))
        {
            /// Currently there are only one (known) cases when it may happen:
            ///  - KILL MUTATION query had removed mutation before all replicas have executed assigned MUTATE_PART entries.
            ///    Some replicas may skip this mutation and update part version without actually applying any changes.
            ///    It leads to mismatching checksum if changes were applied on other replicas.
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "Part {} from {} has different columns hash "
                            "(it may rarely happen on race condition with KILL MUTATION).", part_name, replica);
        }

        replica_part_header.getChecksums().checkEqual(local_part_header.getChecksums(), true, part_name);
        break;
    }

    if (part_found)
        absent_replicas_paths.clear();

    if (!part_exists_on_our_replica)
    {
        String part_path = zkutil::joinZooKeeperPath(replica_path, "parts", part_name);
        ops.emplace_back(zkutil::makeCreateRequest(part_path, local_part_header.toString(), zkutil::CreateMode::Persistent));
    }
    else
    {
        LOG_WARNING(log, "checkPartAndAddToZooKeeper: node {} already exists. Will not commit any nodes.",
                    zkutil::joinZooKeeperPath(replica_path, "parts", part_name));
    }
    return part_found;
}

bool StorageReplicatedMergeTree::getOpsToCheckPartChecksumsAndCommit(const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const MutableDataPartPtr & part, std::optional<HardlinkedFiles> hardlinked_files, bool replace_zero_copy_lock,
    Coordination::Requests & ops, size_t & num_check_ops)
{
    LOG_DEBUG(log, "Committing part {} to zookeeper", part->name);

    NameSet absent_part_paths_on_replicas;

    size_t prev_ops_size = ops.size();
    getLockSharedDataOps(*part, zookeeper, replace_zero_copy_lock, std::move(hardlinked_files), ops);

    /// Checksums are checked here and `ops` is filled. In fact, the part is added to ZK just below, when executing `multi`.
    bool part_found = checkPartChecksumsAndAddCommitOps(zookeeper, part, ops, part->name, absent_part_paths_on_replicas);

    num_check_ops = 2 * absent_part_paths_on_replicas.size() + (ops.size() - prev_ops_size);

    /// Will check that the part did not suddenly appear on skipped replicas
    if (part_found)
    {
        chassert(absent_part_paths_on_replicas.empty());
        return true;
    }

    Coordination::Requests new_ops;
    for (const String & part_path : absent_part_paths_on_replicas)
    {
        /// NOTE Create request may fail with ZNONODE if replica is being dropped, we will throw an exception
        new_ops.emplace_back(zkutil::makeCreateRequest(part_path, "", zkutil::CreateMode::Persistent));
        new_ops.emplace_back(zkutil::makeRemoveRequest(part_path, -1));
    }

    /// Add check ops at the beginning
    new_ops.insert(new_ops.end(), ops.begin(), ops.end());
    ops = std::move(new_ops);

    return false;
}


MergeTreeData::DataPartsVector StorageReplicatedMergeTree::checkPartChecksumsAndCommit(Transaction & transaction,
    const MutableDataPartPtr & part, const std::optional<HardlinkedFiles> & hardlinked_files, bool replace_zero_copy_lock)
{
    auto zookeeper = std::make_shared<ZooKeeperWithFaultInjection>(getZooKeeper());

    if (transaction.isEmpty())
    {
        /// Do not commit if the part is obsolete, but check it's checksums just in case. It may throw if checksums mismatch
        Coordination::Requests ops;
        size_t num_check_ops = 0;
        getOpsToCheckPartChecksumsAndCommit(zookeeper, part, hardlinked_files, replace_zero_copy_lock, ops, num_check_ops);
        return {};
    }

    size_t retries_count = 0;
    constexpr size_t MAX_RETRIES_ON_SHUTDOWN = 3;
    while (true)
    {
        /// It still makes sense to make a few attempts on shutdown because we already did some job to create a part
        /// and also we want to reduce the probability of issues with unexpected parts on restart
        ++retries_count;
        if (retries_count > MAX_RETRIES_ON_SHUTDOWN && (shutdown_called || partial_shutdown_called))
            throw Exception(ErrorCodes::ABORTED, "Cannot commit part because shutdown called");

        Coordination::Requests ops;
        size_t num_check_ops = 0;
        getOpsToCheckPartChecksumsAndCommit(zookeeper, part, hardlinked_files, replace_zero_copy_lock, ops, num_check_ops);

        Coordination::Responses responses;
        Coordination::Error e{};
        {

            Coordination::SimpleFaultInjection fault(static_cast<double>((*getSettings())[MergeTreeSetting::fault_probability_before_part_commit]),
                                                     static_cast<double>((*getSettings())[MergeTreeSetting::fault_probability_after_part_commit]), "part commit");
            ThreadFuzzer::maybeInjectSleep();
            e = zookeeper->tryMulti(ops, responses, /* check_session_valid */ true);
        }
        if (e == Coordination::Error::ZOK)
        {
            LOG_DEBUG(log, "Part {} committed to zookeeper", part->name);
            return transaction.commit();
        }

        if (e == Coordination::Error::ZNODEEXISTS)
        {
            size_t failed_op_index = zkutil::getFailedOpIndex(e, responses);
            if (failed_op_index < num_check_ops)
            {
                LOG_DEBUG(log, "The part {} on a replica suddenly appeared, will recheck checksums", ops[failed_op_index]->getPath());
                continue;
            }
        }

        throw zkutil::KeeperMultiException(e, ops, responses);
    }
}

MergeTreeData::MutableDataPartPtr StorageReplicatedMergeTree::attachPartHelperFoundValidPart(const LogEntry & entry, PartsTemporaryRename & rename_parts) const
{
    if (format_version != MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        return {};

    auto detached_parts = getDetachedParts();

    const MergeTreePartInfo actual_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);
    auto partition_id = actual_part_info.getPartitionId();
    std::erase_if(detached_parts, [&partition_id](const DetachedPartInfo & detached_part_info)
    {
        /// Parts with a "_tryN" suffix are leftover copies of failed detach renames. Their on-disk name
        /// is not a parsable part name, so they must not be considered as ATTACH candidates here either
        /// (otherwise such a leftover could pass the checksum comparison below and get committed under
        /// `entry.new_part_name`). They can still be listed and dropped.
        return !detached_part_info.valid_name || !detached_part_info.prefix.empty() || detached_part_info.has_try_suffix
            || (!partition_id.empty() && detached_part_info.getPartitionId() != partition_id);
    });

    std::erase_if(detached_parts, [&](const DetachedPartInfo & detached_part_info)
    {
        const auto volume = std::make_shared<SingleDiskVolume>("volume_" + detached_part_info.dir_name, detached_part_info.disk);
        auto part = getDataPartBuilder(entry.new_part_name, volume, pathToGenericString(fs::path(DETACHED_DIR_NAME) / detached_part_info.dir_name), getReadSettings(), PartDirIntent::OpenExisting)
                    .withPartFormatFromDisk()
                    .build();

        try
        {
            Expect404ResponseScope scope; // 404 is not an error
            part->loadChecksums(true);
        }
        catch (...)
        {
            tryLogCurrentException(log,
                fmt::format("data race is possible when reading checksums.txt from detached part or part does not have a file checksums.txt, part {} is ignored", detached_part_info.dir_name));
            return true;
        }

        return entry.part_checksum != part->checksums.getTotalChecksumHex();
    });

    if (detached_parts.empty())
        return {};

    for (auto & detached_part_info : detached_parts)
    {
        chassert(rename_parts.old_and_new_names.empty());
        rename_parts.addPart(detached_part_info.getPartNameV1(), detached_part_info.dir_name, "attaching_" + detached_part_info.dir_name, detached_part_info.disk);

        try
        {
            rename_parts.tryRenameAll();
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("data race is possible when moving detached part, part {} is ignored", detached_part_info.dir_name));
            rename_parts.rollBackAll();
            continue;
        }

        /// Same rationale as `MergeTreeData::loadDataPart`: the per-part `SingleDiskVolume` lives for
        /// the part's lifetime, so create it in the dedicated arena; `build()` and the metadata load
        /// below run outside it (the load's transient scratch stays on the default per-CPU arenas).
        VolumePtr volume;
        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            volume = std::make_shared<SingleDiskVolume>("volume_" + detached_part_info.dir_name, detached_part_info.disk);
        }
        auto part = getDataPartBuilder(entry.new_part_name, volume, pathToGenericString(fs::path(rename_parts.source_dir) / rename_parts.old_and_new_names.front().new_dir), getReadSettings(), PartDirIntent::OpenExisting)
            .withPartFormatFromDisk()
            .build();

        try
        {
            loadPartAndFixMetadataImpl(part, getContext());
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("part is broken, part {} is ignored", detached_part_info.dir_name));

            if (isRetryableException(std::current_exception()))
            {
                tryLogCurrentException(log, fmt::format("unable to load part {}, however it does not look as broken, ignore it", detached_part_info.dir_name));
            }
            else
            {
                tryLogCurrentException(log, fmt::format("part {} is broken, try to rename it as broken and ignore", detached_part_info.dir_name));
                try
                {
                    /// `part_dir` here is `detached/`-qualified, so the target name is composed locally
                    /// instead of derived from it. The rename refuses an occupied target instead of
                    /// removing it, so a directory an earlier quarantine took survives.
                    auto & rename_info = rename_parts.old_and_new_names.front();
                    const String broken_dir = "broken_" + detached_part_info.dir_name;

                    for (int try_no = 0; try_no < 10 && !rename_info.old_dir.empty(); ++try_no)
                    {
                        const String target = try_no ? broken_dir + DetachedPartInfo::TRY_N_SUFFIX + toString(try_no) : broken_dir;
                        try
                        {
                            part->renameTo(pathToGenericString(fs::path(DETACHED_DIR_NAME) / target), /* remove_new_dir_if_exists */ false);
                            rename_info.old_dir.clear();
                        }
                        catch (const Exception & e)
                        {
                            if (e.code() != ErrorCodes::DIRECTORY_ALREADY_EXISTS || try_no + 1 == 10)
                                throw;
                            LOG_WARNING(log, "Directory {} (to detach to) already exists. Will detach to directory with '_tryN' suffix.", target);
                        }
                    }
                }
                catch (...)
                {
                    tryLogCurrentException(log, fmt::format("fail to rename part {} with broken prefix", detached_part_info.dir_name));
                }
            }

            // if isRetryableException(std::current_exception()) = true then we move part just back to previous place
            // if isRetryableException(std::current_exception()) = false then we move part with prefix broken_ to exclude it from next attempts
            // if part is moved with prefix broken_ successfully than rollBackAll is no op
            // otherwise try to move it back, more likely the same exception would be thrown, that exception would be propagated
            rename_parts.rollBackAll();
            continue;
        }

        return part;
    }

    return {};
}

bool StorageReplicatedMergeTree::executeLogEntry(LogEntry & entry)
{
    fiu_do_on(FailPoints::replicated_queue_fail_next_entry,
    {
        entry.fault_injected = true;
    });
    fiu_do_on(FailPoints::replicated_queue_unfail_entries,
    {
        entry.fault_injected = false;
    });
    if (entry.fault_injected)
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault for log entry {}", entry.getDescriptionForLogs(format_version));

    if (entry.type == LogEntry::DROP_RANGE || entry.type == LogEntry::DROP_PART)
    {
        executeDropRange(entry);
        return true;
    }

    if (entry.type == LogEntry::REPLACE_RANGE)
    {
        executeReplaceRange(entry);
        return true;
    }

    const bool is_get_or_attach = entry.type == LogEntry::GET_PART || entry.type == LogEntry::ATTACH_PART;

    if (is_get_or_attach || entry.type == LogEntry::MERGE_PARTS || entry.type == LogEntry::MUTATE_PART)
    {
        /// If we already have this part or a part covering it, we do not need to do anything.
        /// The part may be still in the PreActive -> Active transition so we first search
        /// among PreActive parts to definitely find the desired part if it exists.
        DataPartPtr existing_part = getPartIfExists(entry.new_part_name, {MergeTreeDataPartState::PreActive});

        if (!existing_part)
            existing_part = getActiveContainingPart(entry.new_part_name);

        /// Even if the part is local, it (in exceptional cases) may not be in ZooKeeper. Let's check that it is there.
        if (existing_part)
        {
            if (getZooKeeper()->exists(zkutil::joinZooKeeperPath(replica_path, "parts", existing_part->name)))
            {
                if (!is_get_or_attach || entry.source_replica != replica_name)
                    LOG_DEBUG(log, "Skipping action for part {} because part {} already exists.",
                        entry.new_part_name, existing_part->name);

                return true;
            }

            /** The part is in the working set but has no node in ZooKeeper, a state crash recovery can
              * leave behind. Executing the entry cannot get out of it: a fetch downloads the whole
              * part from a peer and then `renameTempPartAndReplaceImpl` throws `DUPLICATE_DATA_PART`
              * for the part that is already there, and nothing in the retry path reconciles the two,
              * so the entry is retried forever - the queue never drains and every round downloads the
              * part again. The part check thread is what reconciles it: it adds the missing node when
              * the local part is intact, and detaches the part when it is not, after which this entry
              * is either skipped above or has nothing in its way. The entry stays in the queue
              * meanwhile: the exponential backoff of a failed entry keeps its retries apart, and a
              * retry costs nothing now that it fetches nothing.
              */
            enqueuePartForCheck(existing_part->name);

            throw Exception(
                ErrorCodes::PART_IS_TEMPORARILY_LOCKED,
                "Part {} exists locally but has no node in ZooKeeper. Enqueued it for check; the log entry {} for part {} will be retried",
                existing_part->name,
                entry.znode_name,
                entry.new_part_name);
        }
    }

    if (entry.type == LogEntry::ATTACH_PART)
    {
        ProfileEventsScope profile_events_scope;

        PartsTemporaryRename renamed_parts(*this, DETACHED_DIR_NAME);
        if (MutableDataPartPtr part = attachPartHelperFoundValidPart(entry, renamed_parts))
        {
            LOG_TRACE(log, "Found valid local part for {}, preparing the transaction", part->name);

            Transaction transaction(*this, NO_TRANSACTION_RAW);

            part->version->setAndStoreCreationTID(Tx::NonTransactionalTID, nullptr);
            /// The table size limits are not checked when executing a replication log entry:
            /// the data has been already accepted by another replica.
            renameTempPartAndReplace(part, transaction, /*rename_in_transaction=*/ true, /*check_table_size_limits=*/ false);
            transaction.renameParts();
            checkPartChecksumsAndCommit(transaction, part, /*hardlinked_files*/ {}, /*replace_zero_copy_lock*/ true);

            chassert(renamed_parts.renamed && renamed_parts.old_and_new_names.size() == 1);
            renamed_parts.old_and_new_names.front().old_dir.clear();

            writePartLog(PartLogElement::Type::NEW_PART, {}, 0 /** log entry is fake so we don't measure the time */,
                part->name, part, {} /** log entry is fake so there are no initial parts */, nullptr,
                profile_events_scope.getSnapshot(), {}, {});

            return true;
        }

        LOG_TRACE(log, "Didn't find valid local part for {} ({}), will fetch it from other replica",
            entry.new_part_name,
            entry.actual_new_part_name);
    }

    if (is_get_or_attach && entry.source_replica == replica_name)
        LOG_WARNING(log, "Part {} from own log doesn't exist.", entry.new_part_name);

    /// Perhaps we don't need this part, because during write with quorum, the quorum has failed
    /// (see below about `/quorum/failed_parts`).
    if (entry.quorum && getZooKeeper()->exists(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "failed_parts", entry.new_part_name)))
    {
        LOG_DEBUG(log, "Skipping action for part {} because quorum for that part was failed.", entry.new_part_name);
        return true;    /// NOTE Deletion from `virtual_parts` is not done, but it is only necessary for merge.
    }

    switch (entry.type)
    {
        case LogEntry::ATTACH_PART:
            /// We surely don't have this part locally as we've checked it before, so download it.
            [[fallthrough]];
        case LogEntry::GET_PART:
            return executeFetch(entry, true, !geo_replication_controller.isLeader() && entry.wait_for_fetching_from_same_region >= 0);
        case LogEntry::MERGE_PARTS:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Merge has to be executed by another function");
        case LogEntry::MUTATE_PART:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Mutation has to be executed by another function");
        case LogEntry::ALTER_METADATA:
            return executeMetadataAlter(entry);
        case LogEntry::SYNC_PINNED_PART_UUIDS:
            syncPinnedPartUUIDs(/* zookeeper_retries_info = */ {});
            return true;
        case LogEntry::CLONE_PART_FROM_SHARD:
            executeClonePartFromShard(entry);
            return true;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected log entry type: {}", static_cast<int>(entry.type));
    }
}


bool StorageReplicatedMergeTree::executeFetch(LogEntry & entry, bool need_to_check_missing_part, bool only_fetch_within_region)
{
    /// Only enforce region constraints if geo replication control is configured for this table (some callers
    /// may not be aware of this) and while the entry has not exhausted its same-region wait:
    /// `wait_for_fetching_from_same_region == -1` marks an entry whose wait for an in-region source timed out
    /// and which may be fetched from anywhere from now on. The timeout gate lives here so that it also covers
    /// merge / mutation fetches, whose callers pass the raw `fetch_merged_part_within_region_only` policy.
    const bool prefer_same_region = shouldPreferSameRegionSource(entry);
    only_fetch_within_region = only_fetch_within_region && prefer_same_region;
    auto zookeeper = getZooKeeper();
    const auto & storage_settings_ptr = getSettings();
    bool fetch_cover_part_from_same_region
        = geo_replication_controller.isConfigured() && (*storage_settings_ptr)[MergeTreeSetting::fetch_covered_part_within_region_only];

    /// Once the same-region wait of the entry has expired (no in-region source had the part, or the in-region sources
    /// kept failing, for `geo_replication_control_leader_wait_timeout`), the region is no longer preferred: the source is
    /// chosen among all replicas in random order. Otherwise an in-region replica that advertises the part but cannot
    /// send it (e.g. `SYSTEM STOP REPLICATED SENDS`, unreachable interserver endpoint) would be selected forever.
    auto get_result = getAllReplicasInPath(getZooKeeperPath(), prefer_same_region);

    /// First, looking for the largest covered part in current region
    String replica = findReplicaHavingCoveringPart(get_result.replicas_same_region, entry, true);
    if (replica.empty() && !only_fetch_within_region)
    {
        /// Cannot find a part from current region but we're able to fetch from anywhere,
        /// so looking for the exact part or covered part from replicas_not_same_region
        if (fetch_cover_part_from_same_region)
            replica = findReplicaHavingPart(get_result.replicas_not_same_region, entry, true);

        /// Either fetch_cover_part_from_same_region is false or we cannot find the exact part anywhere
        if (replica.empty())
            replica = findReplicaHavingCoveringPart(get_result.replicas_not_same_region, entry, true);
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    try
    {
        if (replica.empty())
        {
            /** If a part is to be written with a quorum and the quorum is not reached yet,
              *  then (due to the fact that a part is impossible to download right now),
              *  the quorum entry should be considered unsuccessful.
              * TODO Complex code, extract separately.
              */
            if (entry.quorum)
            {
                if (entry.type != LogEntry::GET_PART)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Log entry with quorum but type is not GET_PART");

                LOG_DEBUG(log, "No active replica has part {} which needs to be written with quorum. Will try to mark that quorum as failed.", entry.new_part_name);

                /** Atomically:
                  * - if replicas do not become active;
                  * - if there is a `quorum` node with this part;
                  * - delete `quorum` node;
                  * - add a part to the list `quorum/failed_parts`;
                  * - if the part is not already removed from the list for deduplication `blocks/block_num`, then delete it;
                  *
                  * If something changes, then we will nothing - we'll get here again next time.
                  */

                /** We collect the `host` node versions from the replicas.
                  * When the replica becomes active, it changes the value of host in the same transaction (with the creation of `is_active`).
                  * This will ensure that the replicas do not become active.
                  */


                Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

                Coordination::Requests ops;

                for (const auto & path_part : replicas)
                {
                    Coordination::Stat stat;
                    String path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", path_part, "host");
                    zookeeper->get(path, &stat);
                    ops.emplace_back(zkutil::makeCheckRequest(path, stat.version));
                }

                /// We verify that while we were collecting versions, the replica with the necessary part did not come alive.
                replica = findReplicaHavingPart(entry.new_part_name, true);

                /// Also during this time a completely new replica could be created.
                /// But if a part does not appear on the old, then it can not be on the new one either.

                /// The check above deliberately spans all replicas: the quorum must not be marked as failed
                /// while any replica has the part. But it must not turn into a fetch-source selector that
                /// bypasses the region constraint: if the part exists only on an out-of-region replica, clear
                /// the found replica and defer the fetch (below) instead of pulling the part cross-region.
                bool part_exists_only_out_of_region = false;
                if (!replica.empty() && only_fetch_within_region
                    && std::find(get_result.replicas_same_region.begin(), get_result.replicas_same_region.end(), replica)
                        == get_result.replicas_same_region.end())
                {
                    LOG_DEBUG(
                        log,
                        "Part {} needed for quorum exists only on out-of-region replica {}, will not fetch it cross-region",
                        entry.new_part_name,
                        replica);
                    part_exists_only_out_of_region = true;
                    replica.clear();
                }

                /// When the fetch is region-constrained, the covering-part lookup above only looked at the
                /// in-region replicas. A part covering the quorum part (e.g. the result of a merge) may still
                /// exist out of region, and it satisfies the quorum entry like the exact part does (see
                /// `updateQuorumIfWeHavePart`), so the quorum must not be marked as failed: defer instead.
                if (replica.empty() && !part_exists_only_out_of_region && only_fetch_within_region
                    && findReplicaHavingCoveringPart(entry.new_part_name, true))
                {
                    LOG_DEBUG(
                        log,
                        "A part covering {} needed for quorum exists only out of region, will not fetch it cross-region",
                        entry.new_part_name);
                    part_exists_only_out_of_region = true;
                }

                /// A part covering this one, even on an inactive replica, keeps its rows, and fetching it completes a parallel quorum.
                String covering_replica;
                if (replica.empty() && !part_exists_only_out_of_region && zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "parallel", entry.new_part_name)))
                    covering_replica = findReplicaHavingStrictlyCoveringPart(entry.new_part_name, zookeeper);
                if (!covering_replica.empty())
                    LOG_DEBUG(log, "Replica {} has a part covering {}, will not mark its quorum as failed", covering_replica, entry.new_part_name);

                if (replica.empty() && !part_exists_only_out_of_region && covering_replica.empty())
                {
                    Coordination::Stat quorum_stat;
                    const String quorum_unparallel_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "status");
                    const String quorum_parallel_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "parallel", entry.new_part_name);
                    String quorum_str;
                    String quorum_path;
                    ReplicatedMergeTreeQuorumEntry quorum_entry;

                    /// /quorum/status may belong to another (sequential) insert while this part has a parallel quorum.
                    if (zookeeper->tryGet(quorum_parallel_path, quorum_str, &quorum_stat))
                        quorum_path = quorum_parallel_path;
                    else if (zookeeper->tryGet(quorum_unparallel_path, quorum_str, &quorum_stat))
                        quorum_path = quorum_unparallel_path;

                    if (!quorum_path.empty())
                        quorum_entry.fromString(quorum_str);

                    if (!quorum_path.empty() && quorum_entry.part_name == entry.new_part_name)
                    {
                        ops.emplace_back(zkutil::makeRemoveRequest(quorum_path, quorum_stat.version));
                        auto part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);

                        if (part_info.min_block != part_info.max_block)
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "Log entry with quorum for part covering more than one block number");

                        ops.emplace_back(zkutil::makeCreateRequest(
                            zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "failed_parts", entry.new_part_name),
                            "",
                            zkutil::CreateMode::Persistent));

                        /// Deleting from `blocks`.
                        for (const auto & block_hash : entry.deduplication_block_ids)
                        {
                            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "blocks", block_hash)))
                                ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(zookeeper_path, "blocks", block_hash), -1));
                            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "async_blocks", block_hash)))
                                ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(zookeeper_path, "async_blocks", block_hash), -1));
                            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "deduplication_hashes", block_hash)))
                                ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(zookeeper_path, "deduplication_hashes", block_hash), -1));
                        }

                        Coordination::Responses responses;
                        auto code = zookeeper->tryMulti(ops, responses);

                        if (code == Coordination::Error::ZOK)
                        {
                            LOG_DEBUG(log, "Marked quorum for part {} as failed.", entry.new_part_name);
                            FailPointInjection::disableFailPoint(FailPoints::finish_set_quorum_failed_parts);
                            queue.removeFailedQuorumPart(part_info);
                            return true;
                        }
                        if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE
                            || code == Coordination::Error::ZNODEEXISTS)
                        {
                            LOG_DEBUG(
                                log,
                                "State was changed or isn't expected when trying to mark quorum for part {} as failed. Code: {}",
                                entry.new_part_name,
                                code);
                        }
                        else
                            throw Coordination::Exception(code);
                    }
                    else
                    {
                        LOG_WARNING(log, "No active replica has part {}, but that part needs quorum and there is no quorum node for it. "
                                         "It means that part was successfully written to {} replicas, but then all of them goes offline. "
                                         "Or it is a bug.", entry.new_part_name, entry.quorum);
                    }
                }
            }


            if (replica.empty())
            {
                ProfileEvents::increment(ProfileEvents::ReplicatedPartFetchesNoSourceReplica);

                if (only_fetch_within_region)
                {
                    /// No in-region replica has the part - it may well exist in another region, so this is not
                    /// the "no replica has part" situation: defer the entry instead of checking the part or
                    /// giving up. Installing the wait state below makes the queue postpone the entry by
                    /// `geo_replication_control_leader_wait` per attempt (see `shouldExecuteLogEntry`). This
                    /// applies to merge / mutation fetches as well as to `GET_PART` / `ATTACH_PART`: without the
                    /// wait state a region-constrained merged-part fetch would be reselected immediately in a
                    /// tight loop, starving the rest of the queue until an in-region replica produces the part.
                    ///
                    /// The wait is measured and limited in `deferEntryForSameRegionSource`.
                    if (deferEntryForSameRegionSource(entry))
                        LOG_TRACE(
                            log,
                            "Region {} doesn't have part {} or covering part yet, will defer executing {} : {}",
                            geo_replication_controller.getRegion(),
                            entry.new_part_name,
                            entry.znode_name,
                            entry.getDescriptionForLogs(format_version));
                    return false;
                }

                if (!need_to_check_missing_part)
                    return false;

                throw Exception(
                    ErrorCodes::NO_REPLICA_HAS_PART,
                    "No active replica has part {} or covering part (cannot execute {}: {})",
                    entry.new_part_name,
                    entry.znode_name,
                    entry.getDescriptionForLogs(format_version));
            }
        }

        try
        {
            String part_name = entry.actual_new_part_name.empty() ? entry.new_part_name : entry.actual_new_part_name;

            if (!entry.actual_new_part_name.empty())
                LOG_DEBUG(log, "Will fetch part {} instead of {}", entry.actual_new_part_name, entry.new_part_name);

            /// A failed transfer from a replica of this region counts towards the same-region wait of the entry,
            /// so that an in-region source that cannot serve the part does not block the entry indefinitely.
            const bool fetching_from_same_region = prefer_same_region
                && std::find(get_result.replicas_same_region.begin(), get_result.replicas_same_region.end(), replica)
                    != get_result.replicas_same_region.end();

            String source_replica_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica);
            const bool fetched = fetchCountingSameRegionFailure(entry, fetching_from_same_region, [&]
            {
                return fetchPart(part_name,
                    metadata_snapshot,
                    zookeeper_info.zookeeper_name,
                    source_replica_path,
                    /* to_detached= */ false,
                    entry.quorum,
                    /* zookeeper_ */ nullptr,
                    /* try_fetch_shared= */ true);
            });

            if (!fetched)
                return false;
        }
        catch (Exception & e)
        {
            /// No stacktrace, just log message
            if (e.code() == ErrorCodes::RECEIVED_ERROR_TOO_MANY_REQUESTS)
                e.addMessage("Too busy replica. Will try later.");
            throw;
        }

        if (entry.type == LogEntry::MERGE_PARTS)
            ProfileEvents::increment(ProfileEvents::ReplicatedPartFetchesOfMerged);
    }
    catch (...)
    {
        /** If we can not download the part we need for some merge, it's better not to try to get other parts for this merge,
          * but try to get already merged part. To do this, move the action to get the remaining parts
          * for this merge at the end of the queue.
          */
        try
        {
            auto parts_for_merge = queue.moveSiblingPartsForMergeToEndOfQueue(entry.new_part_name);

            if (!parts_for_merge.empty() && replica.empty())
            {
                LOG_INFO(log, "No active replica has part {}. Will fetch merged part instead.", entry.new_part_name);
                /// We should enqueue it for check, because merged part may never appear if source part is lost
                enqueuePartForCheck(entry.new_part_name);
                return false;
            }

            /** If no active replica has a part, and there is no merge in the queue with its participation,
              * check to see if any (active or inactive) replica has such a part or covering it.
              */
            if (replica.empty())
                enqueuePartForCheck(entry.new_part_name);
        }
        catch (...)
        {
            tryLogCurrentException(log, __PRETTY_FUNCTION__);
        }

        throw;
    }

    return true;
}


bool StorageReplicatedMergeTree::fetchCountingSameRegionFailure(
    LogEntry & entry, bool source_in_same_region, const std::function<bool()> & fetch)
{
    bool fetched = false;
    try
    {
        fetched = fetch();
    }
    catch (...)
    {
        if (source_in_same_region)
            deferEntryForSameRegionSource(entry);
        throw;
    }

    if (!fetched && source_in_same_region)
        deferEntryForSameRegionSource(entry);
    return fetched;
}


bool StorageReplicatedMergeTree::shouldPreferSameRegionSource(const LogEntry & entry) const
{
    if (!geo_replication_controller.isConfigured())
        return false;
    /// The wait state is modified only by the thread executing the entry (under `state_mutex`, because
    /// `ReplicatedMergeTreeQueue::getEntries` copies it concurrently), which is also the caller, so it can be read without the lock.
    return entry.wait_for_fetching_from_same_region >= 0;
}


bool StorageReplicatedMergeTree::isReplicaInSameRegion(const String & zk_path, const String & replica) const
{
    if (!geo_replication_controller.isConfigured())
        return false;
    String region;
    getZooKeeper()->tryGet(zkutil::joinZooKeeperPath(zk_path, "replicas", replica, "region"), region);
    return region == geo_replication_controller.getRegion();
}


bool StorageReplicatedMergeTree::deferEntryForSameRegionSource(LogEntry & entry)
{
    /// Measure how long *this replica* has actually been waiting for a usable source in its region for this entry,
    /// from the time of its first defer. We deliberately do not use `entry.create_time`: a replica recovering from a
    /// backlog can pick up an entry whose creation time is already older than the timeout and would then immediately
    /// fetch from any region, recreating the cross-region fan-out this feature is meant to avoid. Nor do we derive it
    /// from the number of defers multiplied by `geo_replication_control_leader_wait`: with a zero retry interval that
    /// product never grows, and the timeout would never fire.
    const time_t now = time(nullptr);
    const Int64 timeout_seconds = (*getSettings())[MergeTreeSetting::geo_replication_control_leader_wait_timeout].totalSeconds();
    Int64 waited_seconds = 0;
    {
        std::lock_guard lock(queue.state_mutex);
        if (entry.wait_for_fetching_from_same_region < 0)
            return false;

        if (entry.wait_for_fetching_from_same_region == 0)
            entry.same_region_wait_start_time = now;

        waited_seconds = static_cast<Int64>(now - entry.same_region_wait_start_time);
        if (waited_seconds < timeout_seconds)
        {
            ++entry.wait_for_fetching_from_same_region;
            return true;
        }

        entry.wait_for_fetching_from_same_region = -1;
    }

    LOG_INFO(
        log,
        "Entry {} waited for too long ({} seconds) for a usable source in region {}, stop waiting and fetch from any replica",
        entry.getDescriptionForLogs(format_version),
        waited_seconds,
        geo_replication_controller.getRegion());
    return false;
}


MergeTreeData::MutableDataPartPtr StorageReplicatedMergeTree::executeFetchShared(
    const String & source_replica,
    const String & new_part_name,
    const DiskPtr & disk,
    const String & path)
{
    if (source_replica.empty())
    {
        LOG_INFO(log, "No active replica has part {} on shared storage.", new_part_name);
        return nullptr;
    }

    const auto storage_settings_ptr = getSettings();
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    try
    {
        return fetchExistsPart(new_part_name, metadata_snapshot, zkutil::joinZooKeeperPath(zookeeper_path, "replicas", source_replica), disk, path);
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::RECEIVED_ERROR_TOO_MANY_REQUESTS)
            e.addMessage("Too busy replica. Will try later.");
        tryLogCurrentException(log, __PRETTY_FUNCTION__);
        throw;
    }
}

static void paranoidCheckForCoveredPartsInZooKeeper(
    const ZooKeeperPtr & zookeeper,
    const String & replica_path,
    MergeTreeDataFormatVersion format_version,
    const String & covering_part_name,
    const StorageReplicatedMergeTree & storage)
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    constexpr bool paranoid_check_for_covered_parts_default = true;
#else
    constexpr bool paranoid_check_for_covered_parts_default = false;
#endif

    bool paranoid_check_for_covered_parts = Context::getGlobalContextInstance()->getConfigRefSlow().getBool(
        "replicated_merge_tree_paranoid_check_on_drop_range", paranoid_check_for_covered_parts_default);
    if (!paranoid_check_for_covered_parts)
        return;

    auto dominated_info = MergeTreePartInfo::fromPartName(covering_part_name, format_version);

    Strings parts_remain = zookeeper->getChildren(replica_path + "/parts");
    Strings orphaned_parts;
    for (const auto & part_name : parts_remain)
    {
        auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
        if (part_info && dominated_info.contains(*part_info))
            orphaned_parts.push_back(part_name);
    }

    if (orphaned_parts.empty())
        return;

    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Part(s) [{}] in ZooKeeper of table {} are covered by DROP_RANGE {}",
        fmt::join(orphaned_parts, ", "),
        storage.getStorageID().getNameForLogs(),
        covering_part_name);
}

void StorageReplicatedMergeTree::waitForPreActivePartsInRange(const MergeTreePartInfo & drop_range) const
{
    /// An INSERT on the originating replica commits a part to ZooKeeper (via the ZK multi-op
    /// in `commitPart`) before making it Active locally (via `transaction.commit`). Between these
    /// two points the part is in PreActive state locally but already has a ZooKeeper node.
    /// `removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper` only queries
    /// Active/Outdated/Deleting parts, so it would miss the PreActive part and leave its
    /// ZooKeeper node behind.
    ///
    /// We wait here for any such parts to finish committing. Since `clearLockedBlockNumbersInPartition`
    /// was called before the DROP_RANGE log entry was created, no new INSERTs can commit parts
    /// in this range, so the wait is guaranteed to terminate.

    auto has_preactive_in_range = [&]()
    {
        DataPartStateAndPartitionID state_with_partition{MergeTreeDataPartState::PreActive, drop_range.getPartitionId()};
        auto begin = data_parts_by_state_and_info.lower_bound(state_with_partition);
        auto end = data_parts_by_state_and_info.upper_bound(state_with_partition);

        for (auto it = begin; it != end; ++it)
        {
            if (drop_range.contains((*it)->info))
            {
                LOG_TRACE(log, "Waiting for PreActive part {} to finish committing before DROP_RANGE",
                          (*it)->name);
                return true;
            }
        }
        return false;
    };

    std::unique_lock lock(data_parts_mutex);
    preactive_parts_cv.wait(lock, [&] { return !has_preactive_in_range(); });
}

void StorageReplicatedMergeTree::executeDropRange(const LogEntry & entry)
{
    LOG_TRACE(log, "Executing DROP_RANGE {}", entry.new_part_name);

    fiu_do_on(FailPoints::rmt_delay_execute_drop_range, { sleepForSeconds(10); });

    auto drop_range_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);

    /// Wait for loading of outdated parts because DROP_RANGE
    /// command must be applied to all parts on disk.
    waitForOutdatedPartsToBeLoaded();

    getContext()->getMergeList().cancelInPartition(getStorageID(), drop_range_info.getPartitionId(), drop_range_info.max_block);
    {
        auto pause_checking_parts = part_check_thread.temporaryPause();
        queue.removePartProducingOpsInRange(getZooKeeper(), drop_range_info, entry);
        part_check_thread.cancelRemovedPartsCheck(drop_range_info);
    }

    waitForPreActivePartsInRange(drop_range_info);

    /// Delete the parts contained in the range to be deleted.
    /// It's important that no old parts remain (after the merge), because otherwise,
    ///  after adding a new replica, this new replica downloads them, but does not delete them.
    /// And, if you do not, the parts will come to life after the server is restarted.
    /// Therefore, we use all data parts.

    PartsToRemoveFromZooKeeper parts_to_remove;
    {
        auto data_parts_lock = lockParts();
        bool clone_to_detached = entry.detach;

        if (clone_to_detached)
            LOG_DEBUG(log, "Detaching parts.");
        else
            LOG_DEBUG(log, "Removing parts.");

        parts_to_remove = removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(NO_TRANSACTION_RAW, drop_range_info, data_parts_lock, /*create_empty_part=*/ true, clone_to_detached);

        if (parts_to_remove.empty())
        {
            if (!drop_range_info.isFakeDropRangePart())
                LOG_INFO(log, "Log entry {} tried to drop single part {}, but part does not exist", entry.znode_name, entry.new_part_name);
            return;
        }
    }

    /// Forcibly remove parts from ZooKeeper
    removePartsFromZooKeeperWithRetries(parts_to_remove);
    paranoidCheckForCoveredPartsInZooKeeper(getZooKeeper(), replica_path, format_version, entry.new_part_name, *this);

    if (entry.detach)
        LOG_DEBUG(log, "Detached {} parts inside {}.", parts_to_remove.size(), entry.new_part_name);
    else
        LOG_DEBUG(log, "Removed {} parts inside {}.", parts_to_remove.size(), entry.new_part_name);

    /// We want to remove dropped parts from disk as soon as possible
    /// To be removed a partition should have zero refcount, therefore call the cleanup thread at exit
    parts_to_remove.clear();
    cleanup_thread.wakeup();
}


bool StorageReplicatedMergeTree::executeReplaceRange(LogEntry & entry)
{
    Stopwatch watch;
    ProfileEventsScope profile_events_scope;

    auto & entry_replace = *entry.replace_range_entry;
    LOG_DEBUG(log, "Executing log entry {} to replace parts range {} with {} parts from {}.{}",
              entry.znode_name, entry_replace.drop_range_part_name, entry_replace.new_part_names.size(),
              entry_replace.from_database, entry_replace.from_table);

    MergeTreePartInfo drop_range = MergeTreePartInfo::fromPartName(entry_replace.drop_range_part_name, format_version);

    /// Wait for loading of outdated parts because REPLACE_RANGE
    /// command must be applied to all parts on disk.
    waitForOutdatedPartsToBeLoaded();

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto storage_settings_ptr = getSettings();

    /// Range with only one block has special meaning: it's ATTACH PARTITION or MOVE PARTITION, so there is no drop range
    bool replace = !LogEntry::ReplaceRangeEntry::isMovePartitionOrAttachFrom(drop_range);

    if (replace)
    {
        getContext()->getMergeList().cancelInPartition(getStorageID(), drop_range.getPartitionId(), drop_range.max_block);
        auto pause_checking_parts = part_check_thread.temporaryPause();
        queue.removePartProducingOpsInRange(getZooKeeper(), drop_range, entry);
        part_check_thread.cancelRemovedPartsCheck(drop_range);
    }
    else
    {
        drop_range = {};
    }

    struct PartDescription
    {
        PartDescription(
            size_t index_,
            const String & src_part_name_,
            const String & new_part_name_,
            const String & checksum_hex_,
            MergeTreeDataFormatVersion format_version)
            : index(index_)
            , src_part_name(src_part_name_)
            , src_part_info(MergeTreePartInfo::fromPartName(src_part_name_, format_version))
            , new_part_name(new_part_name_)
            , new_part_info(MergeTreePartInfo::fromPartName(new_part_name_, format_version))
            , checksum_hex(checksum_hex_)
        {
        }

        size_t index; // in log entry arrays
        String src_part_name;
        MergeTreePartInfo src_part_info;
        String new_part_name;
        MergeTreePartInfo new_part_info;
        String checksum_hex;

        /// Part which will be committed
        MutableDataPartPtr res_part;

        /// We could find a covering part
        MergeTreePartInfo found_new_part_info;
        String found_new_part_name;

        /// Hold pointer to part in source table if will clone it from local table
        DataPartPtr src_table_part;

        /// The partition of this table for a part of a source table with a different partition key.
        std::optional<MergeTreePartition> adopted_partition;

        /// A replica that will be used to fetch part
        String replica;

        HardlinkedFiles hardlinked_files;

        scope_guard temporary_part_lock;
    };

    using PartDescriptionPtr = std::shared_ptr<PartDescription>;
    using PartDescriptions = std::vector<PartDescriptionPtr>;

    StoragePtr source_table; // must outlive parts_to_add (`src_table_part` points into this table)
    PartDescriptions all_parts;
    PartDescriptions parts_to_add;
    PartsToRemoveFromZooKeeper parts_to_remove;

    auto table_lock_holder_dst_table = lockForShare(
            RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
    auto dst_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    for (size_t i = 0; i < entry_replace.new_part_names.size(); ++i)
    {
        all_parts.emplace_back(std::make_shared<PartDescription>(i,
            entry_replace.src_part_names.at(i),
            entry_replace.new_part_names.at(i),
            entry_replace.part_names_checksums.at(i),
            format_version));
    }

    if (replace)
        waitForPreActivePartsInRange(drop_range);

    /// What parts we should add? Or we have already added all required parts (we an replica-initializer)
    {
        auto data_parts_lock = lockParts();

        for (const PartDescriptionPtr & part_desc : all_parts)
        {
            if (!getActiveContainingPart(part_desc->new_part_info, MergeTreeDataPartState::Active, data_parts_lock))
                parts_to_add.emplace_back(part_desc);
        }

        if (parts_to_add.empty() && replace)
        {
            parts_to_remove = removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(NO_TRANSACTION_RAW, drop_range, data_parts_lock);
            String parts_to_remove_str;
            for (const auto & part : parts_to_remove)
            {
                parts_to_remove_str += part.getPartName();
                parts_to_remove_str += " ";
            }
            LOG_TRACE(log, "Replacing {} parts {}with empty set", parts_to_remove.size(), parts_to_remove_str);
        }
    }

    if (parts_to_add.empty())
    {
        LOG_INFO(log, "All parts from REPLACE PARTITION command have been already attached");
        removePartsFromZooKeeperWithRetries(parts_to_remove);
        if (replace)
            paranoidCheckForCoveredPartsInZooKeeper(
                getZooKeeper(), replica_path, format_version, entry_replace.drop_range_part_name, *this);
        return true;
    }

    if (parts_to_add.size() < all_parts.size())
    {
        LOG_WARNING(log, "Some (but not all) parts from REPLACE PARTITION command already exist. REPLACE PARTITION will not be atomic.");
    }

    TableLockHolder table_lock_holder_src_table;
    StorageID source_table_id{entry_replace.from_database, entry_replace.from_table};

    auto clone_data_parts_from_source_table = [&] () -> size_t
    {
        /// Leaving this proxied would make the checks below read the source as not replicated.
        source_table = resolveStorageProxyLoading(DatabaseCatalog::instance().tryGetTable(source_table_id, getContext()));
        if (!source_table)
        {
            LOG_DEBUG(log, "Can't use {} as source table for REPLACE PARTITION command. It does not exist.", source_table_id.getNameForLogs());
            return 0;
        }

        auto src_metadata_snapshot = source_table->getInMemoryMetadataPtr(getContext(), false);
        MergeTreeData * src_data = nullptr;
        try
        {
            src_data = &checkStructureAndGetMergeTreeData(
                source_table, src_metadata_snapshot, dst_metadata_snapshot, /*allow_different_partition_key=*/ true);
        }
        catch (Exception &)
        {
            LOG_INFO(log, "Can't use {} as source table for REPLACE PARTITION command. Will fetch all parts. Reason: {}", source_table_id.getNameForLogs(), getCurrentExceptionMessage(false));
            return 0;
        }

        table_lock_holder_src_table = source_table->lockForShare(
                RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

        const bool different_partition_key = !hasSamePartitionKey(*src_metadata_snapshot, *dst_metadata_snapshot);

        DataPartStates valid_states{
            MergeTreeDataPartState::PreActive, MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated};

        size_t num_clonable_parts = 0;
        for (PartDescriptionPtr & part_desc : parts_to_add)
        {
            auto src_part = src_data->getPartIfExists(part_desc->src_part_info, valid_states);
            if (!src_part)
            {
                LOG_DEBUG(log, "There is no part {} in {}", part_desc->src_part_name, source_table_id.getNameForLogs());
                continue;
            }

            bool avoid_copy_local_part = (*storage_settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication] && src_part->isStoredOnRemoteDiskWithZeroCopySupport();

            if (avoid_copy_local_part)
            {
                LOG_DEBUG(log, "Avoid copy local part {} from table {} because of zero-copy replication", part_desc->src_part_name, source_table_id.getNameForLogs());
                continue;
            }

            String checksum_hex  = src_part->checksums.getTotalChecksumHex();

            if (checksum_hex != part_desc->checksum_hex)
            {
                LOG_DEBUG(log, "Part {} of {} has inappropriate checksum", part_desc->src_part_name, source_table_id.getNameForLogs());
                /// TODO: check version
                continue;
            }

            if (different_partition_key)
            {
                /// The replica that created the entry has found the partition of this table for the part.
                /// Find it for the local part in the same way, and fetch the part if the result is different.
                String reason;
                if (src_part->isEmpty())
                    reason = "the part is empty";
                else
                    part_desc->adopted_partition = tryGetPartitionOfAdoptedParts(
                        {src_part}, *src_data, src_metadata_snapshot, dst_metadata_snapshot, getContext(), reason);

                if (part_desc->adopted_partition
                    && part_desc->adopted_partition->getID(dst_metadata_snapshot->getPartitionKey().sample_block) != part_desc->new_part_info.getPartitionId())
                {
                    reason = "it belongs to another partition";
                    part_desc->adopted_partition.reset();
                }

                if (!part_desc->adopted_partition)
                {
                    LOG_INFO(log, "Cannot clone part {} of {} with a different partition key as {}: {}",
                        part_desc->src_part_name, source_table_id.getNameForLogs(), part_desc->new_part_name, reason);
                    continue;
                }
            }

            part_desc->found_new_part_name = part_desc->new_part_name;
            part_desc->found_new_part_info = part_desc->new_part_info;
            chassert(!part_desc->src_table_part);
            part_desc->src_table_part = src_part;

            ++num_clonable_parts;
        }

        return num_clonable_parts;
    };

    size_t num_clonable_parts = clone_data_parts_from_source_table();
    LOG_DEBUG(log, "Found {} parts that could be cloned (of {} required parts)", num_clonable_parts, parts_to_add.size());

    ActiveDataPartSet adding_parts_active_set(format_version);
    std::unordered_map<String, PartDescriptionPtr> part_name_to_desc;

    for (PartDescriptionPtr & part_desc : parts_to_add)
    {
        if (part_desc->src_table_part)
        {
            /// It is clonable part
            adding_parts_active_set.add(part_desc->new_part_name);
            part_name_to_desc.emplace(part_desc->new_part_name, part_desc);
            continue;
        }

        /// Firstly, try find exact part to produce more accurate part set
        String replica = findReplicaHavingPart(part_desc->new_part_name, true, shouldPreferSameRegionSource(entry));
        String found_part_name;
        /// TODO: check version

        if (replica.empty())
        {
            LOG_DEBUG(log, "Part {} is not found on remote replicas", part_desc->new_part_name);

            /// Fallback to covering part
            auto replicas = getAllReplicasInPath(getZooKeeperPath(), shouldPreferSameRegionSource(entry)).all_replicas;
            replica = findReplicaHavingCoveringPartImplLowLevel(replicas, &entry, part_desc->new_part_name, found_part_name, true);

            if (replica.empty())
            {
                /// It is not fail, since adjacent parts could cover current part
                LOG_DEBUG(log, "Parts covering {} are not found on remote replicas", part_desc->new_part_name);
                continue;
            }

            LOG_TRACE(log, "Found part {} covering {} on replica {}", found_part_name, part_desc->new_part_name, replica);
        }
        else
        {
            found_part_name = part_desc->new_part_name;
        }

        part_desc->found_new_part_name = found_part_name;
        part_desc->found_new_part_info = MergeTreePartInfo::fromPartName(found_part_name, format_version);
        part_desc->replica = replica;

        adding_parts_active_set.add(part_desc->found_new_part_name);
        part_name_to_desc.emplace(part_desc->found_new_part_name, part_desc);
    }

    /// Check that we could cover whole range
    for (PartDescriptionPtr & part_desc : parts_to_add)
    {
        if (!adding_parts_active_set.getContainingPart(part_desc->new_part_info).empty())
            continue;

        MergeTreePartInfo covering_drop_range;
        if (queue.isGoingToBeDropped(part_desc->new_part_info, &covering_drop_range))
        {
            LOG_WARNING(log, "Will not add part {} (while replacing {}) because it's going to be dropped (DROP_RANGE: {})",
                        part_desc->new_part_name, entry_replace.drop_range_part_name, covering_drop_range.getPartNameForLogs());
            continue;
        }

        /// We should enqueue missing part for check, so it will be replaced with empty one (if needed)
        /// and we will be able to execute this REPLACE_RANGE.
        /// However, it's quite dangerous, because part may appear in source table.
        /// So we enqueue it for check only if no replicas of source table have part either.
        bool need_check = true;
        if (auto * replicated_src_table = castStorage<StorageReplicatedMergeTree>(source_table, DeferredTable::Load).get())
        {
            String src_replica = replicated_src_table->findReplicaHavingPart(part_desc->src_part_name, false);
            if (!src_replica.empty())
            {
                LOG_DEBUG(log, "Found part {} on replica {} of source table, will not check part {} required for {}",
                          part_desc->src_part_name, src_replica, part_desc->new_part_name, entry.znode_name);
                need_check = false;
            }
        }

        if (need_check)
        {
            LOG_DEBUG(log, "Will check part {} required for {}, because no replicas have it (including replicas of source table)",
                      part_desc->new_part_name, entry.znode_name);
            enqueuePartForCheck(part_desc->new_part_name);
        }

        throw Exception(ErrorCodes::NO_REPLICA_HAS_PART,
                        "Not found part {} (or part covering it) neither source table neither remote replicas",
                        part_desc->new_part_name);
    }

    /// Filter covered parts
    PartDescriptions final_parts;
    Strings final_part_names;
    {
        final_part_names = adding_parts_active_set.getParts();

        for (const String & final_part_name : final_part_names)
        {
            auto part_desc = part_name_to_desc[final_part_name];
            if (!part_desc)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no final part {}. This is a bug", final_part_name);

            final_parts.emplace_back(part_desc);

            if (final_parts.size() > 1)
            {
                auto & prev = *final_parts[final_parts.size() - 2];
                auto & curr = *final_parts[final_parts.size() - 1];

                if (!prev.found_new_part_info.isDisjoint(curr.found_new_part_info))
                {
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Intersected final parts detected: {} and {}. It should be investigated.",
                        prev.found_new_part_name, curr.found_new_part_name);
                }
            }
        }
    }

    auto obtain_part = [&] (PartDescriptionPtr & part_desc)
    {
        /// Fetches with zero-copy-replication are cheap, but cloneAndLoadDataPart(must_on_same_disk=true) will do full copy.
        /// It's okay to check the setting for current table and disk for the source table, because src and dst part are on the same disk.
        bool prefer_fetch_from_other_replica = !part_desc->replica.empty() && (*storage_settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication]
            && part_desc->src_table_part && part_desc->src_table_part->isStoredOnRemoteDiskWithZeroCopySupport();

        if (part_desc->src_table_part && !prefer_fetch_from_other_replica)
        {
            if (part_desc->checksum_hex != part_desc->src_table_part->checksums.getTotalChecksumHex())
                throw Exception(ErrorCodes::UNFINISHED, "Checksums of {} is suddenly changed", part_desc->src_table_part->name);

            /// Don't do hardlinks in case of zero-copy at any side (defensive programming)
            bool source_zero_copy_enabled = (*castStorage<MergeTreeData>(source_table, DeferredTable::Load)->getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication];
            bool our_zero_copy_enabled = (*storage_settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication];

            IDataPartStorage::ClonePartParams clone_params
            {
                .copy_instead_of_hardlink = (*storage_settings_ptr)[MergeTreeSetting::always_use_copy_instead_of_hardlinks] || ((our_zero_copy_enabled || source_zero_copy_enabled) && part_desc->src_table_part->isStoredOnRemoteDiskWithZeroCopySupport()),
                .metadata_version_to_write = metadata_snapshot->getMetadataVersion(),
                .invalidated_columns_to_write = IMergeTreeDataPart::getSystemColumnsToInvalidate(part_desc->src_table_part->info),
                .temporary_data = getContext()->getTempDataOnDisk(),
            };
            auto [res_part, temporary_part_lock] = cloneAndLoadDataPart(
                part_desc->src_table_part,
                TMP_PREFIX_REPLACE_PARTITION_FROM + "clone_",
                part_desc->new_part_info,
                metadata_snapshot,
                clone_params,
                getContext()->getReadSettings(),
                getContext()->getWriteSettings(),
                true/*must_on_same_disk*/,
                part_desc->adopted_partition ? &*part_desc->adopted_partition : nullptr);
            part_desc->res_part = std::move(res_part);
            part_desc->temporary_part_lock = std::move(temporary_part_lock);
        }
        else if (!part_desc->replica.empty())
        {
            String source_replica_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", part_desc->replica);
            ReplicatedMergeTreeAddress address(getZooKeeper()->get(zkutil::joinZooKeeperPath(source_replica_path, "host")));
            auto timeouts = ConnectionTimeouts::getFetchPartHTTPTimeouts(getContext()->getServerSettings(), getContext()->getSettingsRef());

            auto credentials = getContext()->getInterserverCredentials();
            String interserver_scheme = getContext()->getInterserverScheme();

            if (interserver_scheme != address.scheme)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Interserver schemas are different '{}' != '{}', can't fetch part from {}",
                                interserver_scheme, address.scheme, address.host);

            /// A failed transfer from a replica of this region counts towards the same-region wait of the entry
            /// (see `deferEntryForSameRegionSource`), so that after it expires the source is chosen among all replicas.
            const bool fetching_from_same_region
                = shouldPreferSameRegionSource(entry) && isReplicaInSameRegion(zookeeper_path, part_desc->replica);
            try
            {
                fetchCountingSameRegionFailure(entry, fetching_from_same_region, [&]
                {
                    auto [fetched_part, temporary_part_lock] = fetcher.fetchSelectedPart(
                        metadata_snapshot, getContext(), part_desc->found_new_part_name, zookeeper_info.zookeeper_name, source_replica_path,
                        address.host, address.replication_port, timeouts, credentials->getUser(), credentials->getPassword(),
                        interserver_scheme, replicated_fetches_throttler, false, TMP_PREFIX_REPLACE_PARTITION_FROM + "fetch_");
                    part_desc->res_part = fetched_part;
                    part_desc->temporary_part_lock = std::move(temporary_part_lock);
                    return true;
                });
            }
            catch (...)
            {
                /// This download does not go through `fetchPart`, so it is counted here.
                ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);
                throw;
            }

            /// TODO: check columns_version of fetched part

            ProfileEvents::increment(ProfileEvents::ReplicatedPartFetches);
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no receipt to produce part {}. This is bug", part_desc->new_part_name);
    };

    /// Download or clone parts
    /// TODO: make it in parallel
    for (PartDescriptionPtr & part_desc : final_parts)
        obtain_part(part_desc);

    MutableDataPartsVector res_parts;
    for (PartDescriptionPtr & part_desc : final_parts)
        res_parts.emplace_back(part_desc->res_part);

    try
    {
        /// Commit parts
        auto zookeeper = getZooKeeper();
        Transaction transaction(*this, NO_TRANSACTION_RAW);

        Coordination::Requests ops;
        {
            auto lock = lockParts();
            for (PartDescriptionPtr & part_desc : final_parts)
            {
                /// The table size limits are not checked when executing a replication log entry:
                /// the data has been already accepted by another replica.
                renameTempPartAndReplaceUnlocked(part_desc->res_part, lock, transaction, /*rename_in_transaction=*/ true, /*check_table_size_limits=*/ false);
                getCommitPartOps(ops, part_desc->res_part);
                lockSharedData(*part_desc->res_part, /*replace_existing_lock=*/ true, part_desc->hardlinked_files);
            }
        }
        transaction.renameParts();


        if (!ops.empty())
            zookeeper->multi(ops);

        if (replace)
            waitForPreActivePartsInRange(drop_range);

        {
            auto data_parts_lock = lockParts();

            transaction.commit(data_parts_lock);
            if (replace)
            {
                parts_to_remove = removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(NO_TRANSACTION_RAW, drop_range, data_parts_lock);
                String parts_to_remove_str;
                for (const auto & part : parts_to_remove)
                {
                    parts_to_remove_str += part.getPartName();
                    parts_to_remove_str += " ";
                }
                LOG_TRACE(log, "Replacing {} parts {}with {} parts {}", parts_to_remove.size(), parts_to_remove_str,
                          final_parts.size(), boost::algorithm::join(final_part_names, ", "));
            }
        }

        PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(res_parts, watch.elapsed(), profile_events_scope.getSnapshot()));
    }
    catch (...)
    {
        PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(res_parts, watch.elapsed()), ExecutionStatus::fromCurrentException("", true));

        for (const auto & res_part : res_parts)
            unlockSharedData(*res_part);

        throw;
    }

    removePartsFromZooKeeperWithRetries(parts_to_remove);
    if (replace)
        paranoidCheckForCoveredPartsInZooKeeper(getZooKeeper(), replica_path, format_version, entry_replace.drop_range_part_name, *this);
    res_parts.clear();
    parts_to_remove.clear();
    cleanup_thread.wakeup();

    return true;
}

void StorageReplicatedMergeTree::executeClonePartFromShard(LogEntry & entry)
{
    auto zookeeper = getZooKeeper();
    /// With geo replication control the candidates are ordered so that the replicas of the same region come first,
    /// until the same-region wait of the entry expires (see `deferEntryForSameRegionSource`).
    const bool prefer_same_region = shouldPreferSameRegionSource(entry);
    auto replicas = getAllReplicasInPath(entry.source_shard, prefer_same_region).all_replicas;
    String replica;

    /// Prefer an active replica that already has the part: the source shard does not guarantee that every active
    /// replica has replicated it yet, so a lagging replica (in particular the closest one) must not be selected
    /// while another replica of the shard can serve the part right away.
    for (const String & candidate : replicas)
    {
        const String candidate_path = entry.source_shard + "/replicas/" + candidate;
        if (zookeeper->exists(candidate_path + "/is_active") && zookeeper->exists(candidate_path + "/parts/" + entry.new_part_name))
        {
            replica = candidate;
            break;
        }
    }

    if (replica.empty())
    {
        /// None of the active replicas announces the part (it could have been merged away right after the entry was
        /// created, for instance). Fall back to any active replica, as it was before.
        for (const String & candidate : replicas)
        {
            if (zookeeper->exists(entry.source_shard + "/replicas/" + candidate + "/is_active"))
            {
                replica = candidate;
                break;
            }
        }
    }

    if (replica.empty())
        throw Exception(ErrorCodes::NO_REPLICA_HAS_PART, "Not found active replica on shard {} to clone part {}",
                        entry.source_shard, entry.new_part_name);

    LOG_INFO(log, "Will clone part from shard {} and replica {}", entry.source_shard, replica);

    MutableDataPartPtr part;

    {
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        String source_replica_path = entry.source_shard + "/replicas/" + replica;
        ReplicatedMergeTreeAddress address(getZooKeeper()->get(source_replica_path + "/host"));
        auto timeouts = getHTTPTimeouts(getContext());
        auto credentials = getContext()->getInterserverCredentials();
        String interserver_scheme = getContext()->getInterserverScheme();
        scope_guard part_temp_directory_lock;

        auto get_part = [&, address, timeouts, credentials, interserver_scheme]()
        {
            if (interserver_scheme != address.scheme)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Interserver schemes are different: '{}' != '{}', can't fetch part from {}",
                                interserver_scheme, address.scheme, address.host);

            try
            {
                /// Zero-copy locks are kept under the table shared id, and the source shard's table may have another one.
                auto [fetched_part, lock] = fetcher.fetchSelectedPart(
                    metadata_snapshot, getContext(), entry.new_part_name, zookeeper_info.zookeeper_name, source_replica_path,
                    address.host, address.replication_port,
                    timeouts, credentials->getUser(), credentials->getPassword(), interserver_scheme,
                    replicated_fetches_throttler, /*to_detached=*/ true, /*tmp_prefix_=*/ "", /*tagger_ptr=*/ nullptr,
                    /*try_zero_copy=*/ false);
                part_temp_directory_lock = std::move(lock);
                return fetched_part;
            }
            catch (...)
            {
                /// This download does not go through `fetchPart`, so it is counted here.
                ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);
                throw;
            }
        };

        /// A failed transfer from a replica of this region counts towards the same-region wait of the entry,
        /// so that after it expires the source is chosen among all replicas of the shard.
        const bool fetching_from_same_region = prefer_same_region && isReplicaInSameRegion(entry.source_shard, replica);
        fetchCountingSameRegionFailure(entry, fetching_from_same_region, [&]
        {
            part = get_part();
            return true;
        });
        // The fetched part is valuable and should not be cleaned like a temp part.
        part->is_temp = false;
        part->renameTo(pathToGenericString(fs::path(DETACHED_DIR_NAME) / entry.new_part_name), true);

        LOG_INFO(log, "Cloned part {} to detached directory", part->name);
    }
}


void StorageReplicatedMergeTree::cloneReplica(const String & source_replica, Coordination::Stat source_is_lost_stat, zkutil::ZooKeeperPtr & zookeeper)
{
    String source_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", source_replica);

    /// The order of the following three actions is important.

    Strings source_queue_names;
    /// We are trying to get consistent /log_pointer and /queue state. Otherwise
    /// we can possibly duplicate entries in queue of cloned replica.
    while (true)
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot clone replica because shutdown called");

        Coordination::Stat log_pointer_stat;
        String raw_log_pointer = zookeeper->get(zkutil::joinZooKeeperPath(source_path, "log_pointer"), &log_pointer_stat);

        Coordination::Requests ops;
        ops.push_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replica_path, "log_pointer"), raw_log_pointer, -1));

        /// For support old versions CH.
        if (source_is_lost_stat.version == -1)
        {
            /// We check that it was not suddenly upgraded to new version.
            /// Otherwise it can be upgraded and instantly become lost, but we cannot notice that.
            zkutil::addCheckNotExistsRequest(ops, *zookeeper, zkutil::joinZooKeeperPath(source_path, "is_lost"));
        }
        else /// The replica we clone should not suddenly become lost.
            ops.push_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(source_path, "is_lost"), source_is_lost_stat.version));

        Coordination::Responses responses;

        /// Let's remember the queue of the reference/master replica.
        source_queue_names = zookeeper->getChildren(zkutil::joinZooKeeperPath(source_path, "queue"));

        /// Check that log pointer of source replica didn't changed while we read queue entries
        ops.push_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(source_path, "log_pointer"), log_pointer_stat.version));

        auto rc = zookeeper->tryMulti(ops, responses, /* check_session_valid */ true);

        if (rc == Coordination::Error::ZOK)
        {
            break;
        }
        if (rc == Coordination::Error::ZNODEEXISTS)
        {
            throw Exception(
                ErrorCodes::REPLICA_STATUS_CHANGED,
                "Can not clone replica, because the {} updated to new ClickHouse version",
                source_replica);
        }
        if (responses[1]->error == Coordination::Error::ZBADVERSION)
        {
            /// If is_lost node version changed than source replica also lost,
            /// so we cannot clone from it.
            throw Exception(ErrorCodes::REPLICA_STATUS_CHANGED, "Can not clone replica, because the {} became lost", source_replica);
        }
        if (responses.back()->error == Coordination::Error::ZBADVERSION)
        {
            /// If source replica's log_pointer changed than we probably read
            /// stale state of /queue and have to try one more time.
            LOG_WARNING(log, "Log pointer of source replica {} changed while we loading queue nodes. Will retry.", source_replica);
            continue;
        }

        zkutil::KeeperMultiException::check(rc, ops, responses);
    }

    ::sort(source_queue_names.begin(), source_queue_names.end());

    struct QueueEntryInfo
    {
        String data = {};
        Coordination::Stat stat = {};
        LogEntryPtr parsed_entry = {};
    };

    /// We got log pointer and list of queue entries of source replica.
    /// At first we will get queue entries and then we will get list of active parts of source replica
    /// to enqueue fetches for missing parts. If source replica executes and removes some entry concurrently
    /// we will see produced part (or covering part) in replicas/source/parts and will enqueue fetch.
    /// We will try to parse queue entries before copying them
    /// to avoid creation of excessive and duplicating entries in our queue.
    /// See also removePartAndEnqueueFetch(...)
    std::vector<QueueEntryInfo> source_queue;
    ActiveDataPartSet get_part_set{format_version};
    ActiveDataPartSet drop_range_set{format_version};
    std::unordered_set<String> exact_part_names;

    {
        std::vector<String> queue_get_paths;
        queue_get_paths.reserve(source_queue_names.size());

        for (const String & entry_name : source_queue_names)
            queue_get_paths.push_back(zkutil::joinZooKeeperPath(source_path, "queue", entry_name));

        auto queue_get_result = zookeeper->tryGet(queue_get_paths);

        source_queue.reserve(source_queue_names.size());
        for (size_t i = 0; i < source_queue_names.size(); ++i)
        {
            auto & res = queue_get_result[i];
            /// It's ok if entry is already executed and removed: we also will get source parts set.
            if (res.error == Coordination::Error::ZNONODE)
                continue;

            chassert(res.error == Coordination::Error::ZOK);
            source_queue.emplace_back();
            auto & info = source_queue.back();
            info.data = std::move(res.data);
            info.stat = std::move(res.stat);
            try
            {
                info.parsed_entry = LogEntry::parse(info.data, info.stat, format_version);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot parse source queue entry " + source_queue_names[i]);
            }

            /// It may be ok if source replica has newer version. We will copy entry as is.
            if (!info.parsed_entry)
                continue;

            info.parsed_entry->znode_name = source_queue_names[i];

            if (info.parsed_entry->type == LogEntry::DROP_RANGE || info.parsed_entry->type == LogEntry::DROP_PART)
            {
                drop_range_set.add(info.parsed_entry->new_part_name);
            }
            else if (info.parsed_entry->type == LogEntry::GET_PART)
            {
                String maybe_covering_drop_range = drop_range_set.getContainingPart(info.parsed_entry->new_part_name);
                if (maybe_covering_drop_range.empty())
                    get_part_set.add(info.parsed_entry->new_part_name);
            }
            else
            {
                /// We should keep local parts if they present in the queue of source replica.
                /// There's a chance that we are the only replica that has these parts.
                Strings entry_virtual_parts = info.parsed_entry->getVirtualPartNames(format_version);
                std::move(entry_virtual_parts.begin(), entry_virtual_parts.end(), std::inserter(exact_part_names, exact_part_names.end()));
            }
        }
    }

    /// We should do it after copying queue, because some ALTER_METADATA entries can be lost otherwise.
    cloneMetadataIfNeeded(source_replica, source_path, zookeeper);

    /// Add to the queue jobs to receive all the active parts that the reference/master replica has.
    Strings source_replica_parts = zookeeper->getChildren(zkutil::joinZooKeeperPath(source_path, "parts"));
    for (const auto & active_part : source_replica_parts)
        get_part_set.add(active_part);

    Strings active_parts = get_part_set.getParts();

    /// Remove local parts if source replica does not have them, because such parts will never be fetched by other replicas.
    static const auto test_delay = getContext()->getConfigRefSlow().getUInt64("test.clone_replica.delay_before_removing_local_parts_ms", 0);
    if (test_delay)
        randomDelayForMaxMilliseconds(test_delay, log.load(), "cloneReplica: Before removing local parts");

    Strings local_parts_in_zk = zookeeper->getChildren(zkutil::joinZooKeeperPath(replica_path, "parts"));
    Strings parts_to_remove_from_zk;

    for (const auto & part : local_parts_in_zk)
    {
        /// We look for exact match (and not for any covering part)
        /// because our part might be dropped and covering part might be merged though gap.
        /// (avoid resurrection of data that was removed a long time ago)
        if (get_part_set.getContainingPart(part) == part)
            continue;

        if (exact_part_names.contains(part))
            continue;

        parts_to_remove_from_zk.emplace_back(part);
        LOG_WARNING(log, "Source replica does not have part {}. Removing it from ZooKeeper.", part);
    }

    {
        /// Check "is_lost" version after retrieving queue and parts.
        /// If version has changed, then replica most likely has been dropped and parts set is inconsistent,
        /// so throw exception and retry cloning.
        Coordination::Stat is_lost_stat_new;
        zookeeper->get(zkutil::joinZooKeeperPath(source_path, "is_lost"), &is_lost_stat_new);
        if (is_lost_stat_new.version != source_is_lost_stat.version)
            throw Exception(ErrorCodes::REPLICA_STATUS_CHANGED, "Cannot clone {}, because it suddenly become lost "
                                                                "or removed broken part from ZooKeeper", source_replica);
    }

    removePartsFromZooKeeperWithRetries(parts_to_remove_from_zk);

    auto local_active_parts = getDataPartsForInternalUsage();

    DataPartsVector parts_to_remove_from_working_set;

    for (const auto & part : local_active_parts)
    {
        if (get_part_set.getContainingPart(part->name) == part->name)
            continue;

        if (exact_part_names.contains(part->name))
            continue;

        parts_to_remove_from_working_set.emplace_back(part);
        LOG_WARNING(log, "Source replica does not have part {}. Removing it from working set.", part->name);
    }

    if ((*getSettings())[MergeTreeSetting::detach_old_local_parts_when_cloning_replica])
    {
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

        for (const auto & part : parts_to_remove_from_working_set)
        {
            LOG_INFO(log, "Detaching {}", part->getDataPartStorage().getPartDirectory());
            part->makeCloneInDetached("clone", metadata_snapshot, /*disk_transaction*/ {});
        }
    }

    removePartsFromWorkingSet(NO_TRANSACTION_RAW, parts_to_remove_from_working_set, true);

    std::unordered_set<String> created_get_parts;

    /// Avoid creation of GET_PART entries which covered by another GET_PART or DROP_RANGE
    /// and creation of multiple entries with the same new_part_name.
    auto should_ignore_log_entry = [&drop_range_set, &get_part_set, this] (std::unordered_set<String> & created_gets,
                                                                    const String & part_name, const String & log_msg_context) -> bool
    {
        /// We should not create entries covered by DROP_RANGE, because we will remove them anyway (kind of optimization).
        String covering_drop_range = drop_range_set.getContainingPart(part_name);
        if (!covering_drop_range.empty())
        {
            LOG_TRACE(log, "{} {}: it's covered by drop range {}", log_msg_context, part_name, covering_drop_range);
            return true;
        }

        /// We should not create entries covered by GET_PART,
        /// because GET_PART entry has no source parts and we can execute it only by fetching.
        /// Parts covered by GET_PART are useless and may cause replication to stuck if covered part is lost.
        String covering_get_part_entry = get_part_set.getContainingPart(part_name);

        if (covering_get_part_entry.empty())
            return false;

        if (covering_get_part_entry != part_name)
        {
            LOG_TRACE(log, "{} {}: it's covered by GET_PART {}", log_msg_context, part_name, covering_get_part_entry);
            return true;
        }

        /// NOTE: It does not completely avoids duplication of GET_PART entries,
        /// because it's possible that source replica has executed some GET_PART after we copied it's queue,
        /// but before we copied its active parts set. In this case we will GET_PART entry in our queue
        /// and later will pull the original GET_PART from replication log.
        /// It should not cause any issues, but it does not allow to get rid of duplicated entries and add an assertion.
        if (created_gets.contains(part_name))
        {
            /// NOTE It would be better to copy log entry instead of creating GET_PART
            /// if there are GET_PART and log entry of other type with the same new_part_name.
            /// But it's a bit harder to implement, because it requires full-fledged virtual_parts set.
            LOG_TRACE(log, "{} {}: GET_PART for it is already created", log_msg_context, part_name);
            return true;
        }

        return false;
    };

    /// Batch ZooKeeper create requests for better performance with many parts.
    const auto batch_size = (*getSettings())[MergeTreeSetting::clone_replica_zookeeper_create_get_part_batch_size];
    Coordination::Requests create_requests;
    std::vector<String> create_request_part_names;
    const String queue_path = zkutil::joinZooKeeperPath(replica_path, "queue/queue-");
    AtomicStopwatch queue_creation_watch;
    constexpr size_t print_message_each_n_seconds = 10;

    auto flush_create_requests = [&]()
    {
        if (create_requests.empty())
            return;

        zookeeper->multi(create_requests);
        for (const auto & part_name : create_request_part_names)
            created_get_parts.insert(part_name);
        create_requests.clear();
        create_request_part_names.clear();

        if (queue_creation_watch.compareAndRestart(print_message_each_n_seconds))
            LOG_INFO(log, "Queued {}/{} parts", created_get_parts.size(), active_parts.size());
    };

    for (const String & name : active_parts)
    {
        if (should_ignore_log_entry(created_get_parts, name, "Not fetching"))
            continue;

        LogEntry log_entry;

        if (are_restoring_replica)
        {
            LOG_DEBUG(log, "Obtaining checksum for path {}", name);

            // The part we want to fetch is probably present in detached/ folder.
            // However, we need to get part's checksum to check if it's not corrupt.
            log_entry.type = LogEntry::ATTACH_PART;

            MinimalisticDataPartChecksums desired_checksums;

            const String part_path = zkutil::joinZooKeeperPath(source_path, "parts", name);

            const String part_znode = zookeeper->get(part_path);

            if (!part_znode.empty())
                desired_checksums = ReplicatedMergeTreePartHeader::fromString(part_znode).getChecksums();
            else
            {
                String desired_checksums_str = zookeeper->get(zkutil::joinZooKeeperPath(part_path, "checksums"));
                desired_checksums = MinimalisticDataPartChecksums::deserializeFrom(desired_checksums_str);
            }

            log_entry.part_checksum = getHexUIntUppercase(desired_checksums.hash_of_all_files);
        }
        else
        {
            log_entry.type = LogEntry::GET_PART;
        }

        log_entry.source_replica = "";
        log_entry.new_part_name = name;
        log_entry.create_time = tryGetPartCreateTime(zookeeper, source_path, name);

        LOG_TEST(log, "Enqueueing {} for fetch", name);
        create_requests.push_back(zkutil::makeCreateRequest(queue_path, log_entry.toString(), zkutil::CreateMode::PersistentSequential));
        create_request_part_names.push_back(name);
        if (create_requests.size() >= batch_size)
            flush_create_requests();
    }
    flush_create_requests();

    size_t total_parts_to_fetch = created_get_parts.size();
    LOG_DEBUG(log, "Queued {} parts to be fetched, {} parts ignored", total_parts_to_fetch, active_parts.size() - total_parts_to_fetch);

    /// Add content of the reference/master replica queue to the queue.
    size_t total_entries_to_copy = 0;
    for (const auto & entry_info : source_queue)
    {
        chassert(!entry_info.data.empty());
        if (entry_info.parsed_entry && !entry_info.parsed_entry->new_part_name.empty())
        {
            const String & part_name = entry_info.parsed_entry->new_part_name;
            const String & entry_name = entry_info.parsed_entry->znode_name;
            const auto & entry_type = entry_info.parsed_entry->type;

            if (should_ignore_log_entry(created_get_parts, part_name, fmt::format("Not copying {} {}", entry_name, entry_type)))
                continue;

            if (entry_info.parsed_entry->type == LogEntry::GET_PART)
                created_get_parts.insert(part_name);
        }

        LOG_TEST(log, "Copying entry {}", entry_info.data);
        zookeeper->create(zkutil::joinZooKeeperPath(replica_path, "queue/queue-"), entry_info.data, zkutil::CreateMode::PersistentSequential);
        ++total_entries_to_copy;
    }

    LOG_DEBUG(log, "Copied {} queue entries, {} entries ignored", total_entries_to_copy, source_queue.size() - total_entries_to_copy);
    LOG_TRACE(log, "Parts in ZooKeeper after mimic: {}", fmt::join(zookeeper->getChildren(replica_path + "/parts"), ", "));
    LOG_TRACE(log, "Enqueued fetches after mimic: {}", fmt::join(created_get_parts, ", "));
}


void StorageReplicatedMergeTree::cloneMetadataIfNeeded(const String & source_replica, const String & source_path, zkutil::ZooKeeperPtr & zookeeper)
{
    String source_metadata_version_str;
    bool metadata_version_exists = zookeeper->tryGet(source_path + "/metadata_version", source_metadata_version_str);
    if (!metadata_version_exists)
    {
        /// For compatibility with version older than 20.3
        /// TODO fix tests and delete it
        LOG_WARNING(log, "Node {} does not exist. "
                         "Most likely it's because too old version of ClickHouse is running on replica {}. "
                         "Will not check metadata consistency",
                         source_path + "/metadata_version", source_replica);
        return;
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    Int32 source_metadata_version = parse<Int32>(source_metadata_version_str);
    if (metadata_snapshot->getMetadataVersion() == source_metadata_version)
        return;

    /// Our metadata it not up to date with source replica metadata.
    /// Metadata is updated by ALTER_METADATA entries, but some entries are probably cleaned up from the log.
    /// It's also possible that some newer ALTER_METADATA entries are present in source_queue list,
    /// and source replica are executing such entry right now (or had executed recently).
    /// More than that, /metadata_version update is not atomic with /columns and /metadata update...

    /// Fortunately, ALTER_METADATA seems to be idempotent,
    /// and older entries of such type can be replaced with newer entries.
    /// Let's try to get consistent values of source replica's /columns and /metadata
    /// and prepend dummy ALTER_METADATA to our replication queue.
    /// It should not break anything if source_queue already contains ALTER_METADATA entry
    /// with greater or equal metadata_version, but it will update our metadata
    /// if all such entries were cleaned up from the log and source_queue.

    LOG_WARNING(log, "Metadata version ({}) on replica is not up to date with metadata ({}) on source replica {}",
                metadata_snapshot->getMetadataVersion(), source_metadata_version, source_replica);

    String source_metadata;
    String source_columns;
    while (true)
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot clone metadata because shutdown called");

        Coordination::Stat metadata_stat;
        Coordination::Stat columns_stat;
        source_metadata = zookeeper->get(source_path + "/metadata", &metadata_stat);
        source_columns = zookeeper->get(source_path + "/columns", &columns_stat);

        Coordination::Requests ops;
        Coordination::Responses responses;
        ops.emplace_back(zkutil::makeCheckRequest(source_path + "/metadata", metadata_stat.version));
        ops.emplace_back(zkutil::makeCheckRequest(source_path + "/columns", columns_stat.version));

        Coordination::Error code = zookeeper->tryMulti(ops, responses, /* check_session_valid */ true);
        if (code == Coordination::Error::ZOK)
            break;
        if (code == Coordination::Error::ZBADVERSION)
            LOG_WARNING(log, "Metadata of replica {} was changed", source_path);
        else
            zkutil::KeeperMultiException::check(code, ops, responses);
    }

    ReplicatedMergeTreeLogEntryData dummy_alter;
    dummy_alter.type = LogEntry::ALTER_METADATA;
    dummy_alter.source_replica = source_replica;
    dummy_alter.metadata_str = source_metadata;
    dummy_alter.columns_str = source_columns;
    dummy_alter.alter_version = source_metadata_version;
    dummy_alter.create_time = time(nullptr);

    String path_created = zookeeper->create(replica_path + "/queue/queue-", dummy_alter.toString(), zkutil::CreateMode::PersistentSequential);
    LOG_INFO(log, "Created an ALTER_METADATA entry {} to force metadata update after cloning replica from {}. Entry: {}",
             path_created, source_replica, dummy_alter.toString());

    /// We don't need to do anything with mutation_pointer, because mutation log cleanup process is different from
    /// replication log cleanup. A mutation is removed from ZooKeeper only if all replicas had executed the mutation,
    /// so all mutations which are greater or equal to our mutation pointer are still present in ZooKeeper.
}


void StorageReplicatedMergeTree::cloneReplicaIfNeeded(zkutil::ZooKeeperPtr zookeeper)
{
    Coordination::Stat is_lost_stat;
    bool is_new_replica = true;
    String res;

    if (zookeeper->tryGet(zkutil::joinZooKeeperPath(replica_path, "is_lost"), res, &is_lost_stat))
    {
        if (res == "0")
            return;
        if (is_lost_stat.version)
            is_new_replica = false;
    }
    else
    {
        /// Replica was created by old version of CH, so me must create "/is_lost".
        /// Note that in old version of CH there was no "lost" replicas possible.
        /// TODO is_lost node should always exist since v18.12, maybe we can replace `tryGet` with `get` and remove old code?
        zookeeper->create(zkutil::joinZooKeeperPath(replica_path, "is_lost"), "0", zkutil::CreateMode::Persistent);
        return;
    }

    /// is_lost is "1": it means that we are in repair mode.
    /// Try choose source replica to clone.
    /// Source replica must not be lost and should have minimal queue size and maximal log pointer.
    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
    Strings replicas_paths;

    for (const String & source_replica_name : replicas)
    {
        /// Do not clone from myself.
        if (source_replica_name == replica_name)
            continue;

        String source_replica_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", source_replica_name);

        /// Obviously the following get operations are not atomic, but it's ok to choose good enough replica, not the best one.
        /// NOTE: We may count some entries twice if log_pointer is moved.
        replicas_paths.emplace_back(zkutil::joinZooKeeperPath(source_replica_path, "is_lost"));
        replicas_paths.emplace_back(zkutil::joinZooKeeperPath(source_replica_path, "log_pointer"));
        replicas_paths.emplace_back(zkutil::joinZooKeeperPath(source_replica_path, "queue"));
    }

    auto replicas_info = zookeeper->tryGet(replicas_paths);

    Strings log_entries = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "log"));
    size_t max_log_entry = 0;
    if (!log_entries.empty())
    {
        String last_entry = *std::max_element(log_entries.begin(), log_entries.end());
        max_log_entry = parse<UInt64>(last_entry.substr(strlen("log-")));
    }
    /// log_pointer can point to future entry, which was not created yet
    ++max_log_entry;

    size_t min_replication_lag = std::numeric_limits<size_t>::max();
    String source_replica;
    Coordination::Stat source_is_lost_stat;
    size_t replicas_info_num = 0;

    for (const String & source_replica_name : replicas)
    {
        if (source_replica_name == replica_name)
            continue;

        auto get_is_lost     = replicas_info[replicas_info_num];
        ++replicas_info_num;
        auto get_log_pointer = replicas_info[replicas_info_num];
        ++replicas_info_num;
        auto get_queue       = replicas_info[replicas_info_num];
        ++replicas_info_num;

        if (get_is_lost.error != Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Not cloning {}, cannot get '/is_lost': {}", source_replica_name, get_is_lost.error);
            continue;
        }
        if (get_is_lost.data != "0")
        {
            LOG_INFO(log, "Not cloning {}, it's lost", source_replica_name);
            continue;
        }

        if (get_log_pointer.error != Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Not cloning {}, cannot get '/log_pointer': {}", source_replica_name, get_log_pointer.error);
            continue;
        }
        if (get_queue.error != Coordination::Error::ZOK)
        {
            LOG_INFO(log, "Not cloning {}, cannot get '/queue': {}", source_replica_name, get_queue.error);
            continue;
        }

        /// Replica is not lost and we can clone it. Let's calculate approx replication lag.
        size_t source_log_pointer = get_log_pointer.data.empty() ? 0 : parse<UInt64>(get_log_pointer.data);
        chassert(source_log_pointer <= max_log_entry);
        size_t replica_queue_lag = max_log_entry - source_log_pointer;
        size_t replica_queue_size = get_queue.stat.numChildren;
        size_t replication_lag = replica_queue_lag + replica_queue_size;
        LOG_INFO(log, "Replica {} has log pointer '{}', approximate {} queue lag and {} queue size",
                 source_replica_name, get_log_pointer.data, replica_queue_lag, replica_queue_size);
        if (replication_lag < min_replication_lag)
        {
            source_replica = source_replica_name;
            source_is_lost_stat = get_is_lost.stat;
            min_replication_lag = replication_lag;
        }
    }

    if (source_replica.empty())
        throw Exception(ErrorCodes::ALL_REPLICAS_LOST, "All replicas are lost. "
                        "See SYSTEM DROP REPLICA and SYSTEM RESTORE REPLICA queries, they may help");

    if (is_new_replica)
        LOG_INFO(log, "Will mimic {}", source_replica);
    else
        LOG_WARNING(log, "Will mimic {}", source_replica);

    /// Clear obsolete queue that we no longer need.
    zookeeper->removeChildren(zkutil::joinZooKeeperPath(replica_path, "queue"));
    queue.clear();

    /// Will do repair from the selected replica.
    cloneReplica(source_replica, source_is_lost_stat, zookeeper);
    /// If repair fails to whatever reason, the exception is thrown, is_lost will remain "1" and the replica will be repaired later.

    /// If replica is repaired successfully, we remove is_lost flag.
    zookeeper->set(zkutil::joinZooKeeperPath(replica_path, "is_lost"), "0");
}

String StorageReplicatedMergeTree::getLastQueueUpdateException() const
{
    std::lock_guard lock(last_queue_update_exception_lock);
    return last_queue_update_exception;
}


void StorageReplicatedMergeTree::queueUpdatingTask()
{
    if (!queue_update_in_progress)
    {
        last_queue_update_start_time.store(time(nullptr));
        queue_update_in_progress = true;
    }

    try
    {
        auto zookeeper = getZooKeeperAndAssertNotStaticStorage();
        auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::queueUpdatingTask");
        if (is_readonly)
        {
            /// Note that we need to check shutdown_prepared_called, not shutdown_called, since the table will be marked as readonly
            /// after calling StorageReplicatedMergeTree::flushAndPrepareForShutdown().
            if (shutdown_prepared_called)
                return;
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (replica path: {}), cannot update queue", replica_path);
        }

        queue.pullLogsToQueue(zookeeper, queue_updating_task->getWatchCallback(), ReplicatedMergeTreeQueue::UPDATE);
        last_queue_update_finish_time.store(time(nullptr));
        queue_update_in_progress = false;
    }
    catch (const Coordination::Exception & e)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);

        std::lock_guard lock(last_queue_update_exception_lock);
        last_queue_update_exception = getCurrentExceptionMessage(false);

        if (e.code == Coordination::Error::ZSESSIONEXPIRED)
        {
            restarting_thread.wakeup();
            return;
        }

        queue_updating_task->scheduleAfter(QUEUE_UPDATE_ERROR_SLEEP_MS);
    }
    catch (...)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);

        std::lock_guard lock(last_queue_update_exception_lock);
        last_queue_update_exception = getCurrentExceptionMessage(false);

        queue_updating_task->scheduleAfter(QUEUE_UPDATE_ERROR_SLEEP_MS);
    }
}


void StorageReplicatedMergeTree::mutationsUpdatingTask()
{
    try
    {
        auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::mutationsUpdatingTask");
        queue.updateMutations(getZooKeeper(), mutations_updating_task->getWatchCallback());
    }
    catch (const Coordination::Exception & e)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);

        if (e.code == Coordination::Error::ZSESSIONEXPIRED)
            return;

        mutations_updating_task->scheduleAfter(QUEUE_UPDATE_ERROR_SLEEP_MS);
    }
    catch (...)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);
        mutations_updating_task->scheduleAfter(QUEUE_UPDATE_ERROR_SLEEP_MS);
    }
}

ReplicatedMergeTreeQueue::SelectedEntryPtr StorageReplicatedMergeTree::selectQueueEntry()
{
    /// This object will mark the element of the queue as running.
    ReplicatedMergeTreeQueue::SelectedEntryPtr selected;

    try
    {
        selected = queue.selectEntryToProcess(merger_mutator, *this);
    }
    catch (...)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);
    }

    return selected;
}


bool StorageReplicatedMergeTree::processQueueEntry(ReplicatedMergeTreeQueue::SelectedEntryPtr selected_entry)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::processQueueEntry");
    LogEntryPtr & entry = selected_entry->log_entry;
    return queue.processEntry([this]{ return getZooKeeper(); }, entry, [&](LogEntryPtr & entry_to_process)
    {
        try
        {
            return executeLogEntry(*entry_to_process);
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::NO_REPLICA_HAS_PART)
            {
                /// If no one has the right part, probably not all replicas work; We will not write to log with Error level.
                LOG_INFO(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
            }
            else if (e.code() == ErrorCodes::ABORTED)
            {
                /// Interrupted merge or downloading a part is not an error.
                LOG_INFO(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
            }
            else if (e.code() == ErrorCodes::PART_IS_TEMPORARILY_LOCKED)
            {
                /// Part cannot be added temporarily
                LOG_INFO(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
                cleanup_thread.wakeup();
            }
            else
                tryLogCurrentException(log, __PRETTY_FUNCTION__);

            /** This exception will be written to the queue element, and it can be looked up using `system.replication_queue` table.
              * The thread that performs this action will sleep a few seconds after the exception.
              * See `queue.processEntry` function.
              */
            throw;
        }
        catch (...)
        {
            tryLogCurrentException(log, __PRETTY_FUNCTION__);
            throw;
        }
    });
}

bool StorageReplicatedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    cleanup_thread.wakeupEarlierIfNeeded();

    /// If replication queue is stopped exit immediately as we successfully executed the task
    if (queue.actions_blocker.isCancelled())
        return false;

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::scheduleDataProcessingJob");
    /// This object will mark the element of the queue as running.
    ReplicatedMergeTreeQueue::SelectedEntryPtr selected_entry = selectQueueEntry();

    if (!selected_entry)
        return false;

    auto job_type = selected_entry->log_entry->type;

    auto schedule = [&]() -> bool
    {
        /// Depending on entry type execute in fetches (small) pool or big merge_mutate pool
        if (job_type == LogEntry::GET_PART || job_type == LogEntry::ATTACH_PART)
            return assignee.scheduleFetchTask(std::make_shared<ExecutableLambdaAdapter>(
                [this, selected_entry] () mutable
                {
                    return processQueueEntry(selected_entry);
                }, common_assignee_trigger, getStorageID()));

        if (job_type == LogEntry::MERGE_PARTS)
            return assignee.scheduleMergeMutateTask(
                std::make_shared<MergeFromLogEntryTask>(selected_entry, *this, common_assignee_trigger));

        if (job_type == LogEntry::MUTATE_PART)
            return assignee.scheduleMergeMutateTask(
                std::make_shared<MutateFromLogEntryTask>(selected_entry, *this, common_assignee_trigger));

        return assignee.scheduleCommonTask(
            std::make_shared<ExecutableLambdaAdapter>(
                [this, selected_entry]() mutable { return processQueueEntry(selected_entry); }, common_assignee_trigger, getStorageID()),
            /* need_trigger */ true);
    };

    if (!schedule())
    {
        /// Roll back before publishing the event, so an observed increment implies the release is visible.
        queue.rollbackAttemptForRejectedEntry(selected_entry);
        ProfileEvents::increment(ProfileEvents::ReplicatedQueueScheduleRejections);
    }

    /// A refused task has already postponed the assignee, so `false` would postpone it a second time.
    return true;
}


bool StorageReplicatedMergeTree::canExecuteFetch(const ReplicatedMergeTreeLogEntry & entry, String & disable_reason) const
{
    if (fetcher.blocker.isCancelled())
    {
        disable_reason = fmt::format("Not executing fetch of part {} because replicated fetches are cancelled now.", entry.new_part_name);
        return false;
    }

    auto replicated_fetches_pool_size = getContext()->getFetchesExecutor()->getMaxTasksCount();
    size_t busy_threads_in_pool = CurrentMetrics::values[CurrentMetrics::BackgroundFetchesPoolTask].load(std::memory_order_relaxed);
    if (busy_threads_in_pool >= replicated_fetches_pool_size)
    {
        disable_reason = fmt::format("Not executing fetch of part {} because {} fetches already executing, max {}.", entry.new_part_name, busy_threads_in_pool, replicated_fetches_pool_size);
        return false;
    }

    if (replicated_fetches_throttler->isThrottling())
    {
        disable_reason = fmt::format("Not executing fetch of part {} because fetches have already throttled by network settings "
                                     "<max_replicated_fetches_network_bandwidth> or <max_replicated_fetches_network_bandwidth_for_server>.", entry.new_part_name);
        return false;
    }

    if (entry.source_replica.empty())
    {
        auto part = getPartIfExists(entry.new_part_name, {MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated, MergeTreeDataPartState::Deleting});
        if (part && part->was_removed_as_broken)
        {
            disable_reason = fmt::format("Not executing fetch of part {} because we still have broken part with that name. "
                                         "Waiting for the broken part to be removed first.", entry.new_part_name);

            constexpr time_t min_interval_to_wakeup_cleanup_s = 30;
            if (entry.last_postpone_time + min_interval_to_wakeup_cleanup_s < time(nullptr))
                const_cast<StorageReplicatedMergeTree *>(this)->cleanup_thread.wakeup();
            return false;
        }
    }

    return true;
}

bool StorageReplicatedMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr & part) const
{
    return queue.isVirtualPart(part);
}

static bool hasUncommittedUpdate(const CommittingBlocksSet & committing_blocks, Int64 min_block, Int64 max_block)
{
    for (auto it = committing_blocks.upper_bound(min_block); it != committing_blocks.end() && it->number < max_block; ++it)
    {
        if (it->op == CommittingBlock::Op::Update || it->op == CommittingBlock::Op::Unknown)
            return true;
    }
    return false;
}

void StorageReplicatedMergeTree::mergeSelectingTask()
{
    if (!is_leader)
        return;

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::mergeSelectingTask");
    FailPointInjection::pauseFailPoint(FailPoints::rmt_merge_selecting_task_pause_when_scheduled);

    const auto storage_settings_ptr = getSettings();
    const bool deduplicate = false; /// TODO: read deduplicate option from table config
    const Names deduplicate_by_columns = {};
    CreateMergeEntryResult create_result = CreateMergeEntryResult::Other;

    enum class AttemptStatus : uint8_t
    {
        EntryCreated,
        NeedRetry,
        Limited,
        CannotSelect,
    };

    queue.clearPartsPostponeReasons();

    auto try_assign_merge = [&]() -> AttemptStatus
    {
        /// We must select parts for merge under merge_selecting_mutex because other threads
        /// (OPTIMIZE queries) can assign new merges.
        std::lock_guard merge_selecting_lock(merge_selecting_mutex);

        auto zookeeper = getZooKeeperAndAssertNotStaticStorage();
        if (is_readonly)
        {
            /// Note that we need to check shutdown_prepared_called, not shutdown_called, since the table will be marked as readonly
            /// after calling StorageReplicatedMergeTree::flushAndPrepareForShutdown().
            if (shutdown_prepared_called)
                return AttemptStatus::CannotSelect;
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (replica path: {}), cannot assign new merges", replica_path);
        }

        std::shared_ptr<ReplicatedMergeTreeZooKeeperMergePredicate> merge_predicate;

        /// If many merges is already queued, then will queue only small enough merges.
        /// Otherwise merge queue could be filled with only large merges,
        /// and in the same time, many small parts could be created and won't be merged.

        auto merges_and_mutations_queued = queue.countMergesAndPartMutations();
        size_t merges_and_mutations_sum = merges_and_mutations_queued.merges + merges_and_mutations_queued.mutations;
        if (!canEnqueueBackgroundTask())
        {
            ProfileEvents::increment(ProfileEvents::MergesRejectedByMemoryLimit);
            LOG_TRACE(log, "Reached memory limit for the background tasks ({}), so won't select new parts to merge or mutate. "
                "Current background tasks memory usage: {}.",
                formatReadableSizeWithBinarySuffix(background_memory_tracker.getSoftLimit()),
                formatReadableSizeWithBinarySuffix(background_memory_tracker.get()));
            queue.addPartsPostponeReasons(PostponeReasons::ALL_PARTS_KEY, PostponeReasons::REACH_MEMORY_LIMIT);
            return AttemptStatus::Limited;
        }

        if (merges_and_mutations_sum >= (*storage_settings_ptr)[MergeTreeSetting::max_replicated_merges_in_queue])
        {
            LOG_TRACE(log, "Number of queued merges ({}) and part mutations ({})"
                " is greater than max_replicated_merges_in_queue ({}), so won't select new parts to merge or mutate.",
                merges_and_mutations_queued.merges,
                merges_and_mutations_queued.mutations,
                (*storage_settings_ptr)[MergeTreeSetting::max_replicated_merges_in_queue].value);
            queue.addPartsPostponeReasons(PostponeReasons::ALL_PARTS_KEY, PostponeReasons::EXCEED_MAX_QUEUED_MERGES);
            return AttemptStatus::Limited;
        }

        UInt64 max_source_parts_bytes_for_merge = CompactionStatistics::getMaxSourcePartsBytesForMerge(
            *this, (*storage_settings_ptr)[MergeTreeSetting::max_replicated_merges_in_queue], merges_and_mutations_sum);
        String max_source_part_bytes_for_mutation_log_comment;
        UInt64 max_source_part_bytes_for_mutation = CompactionStatistics::getMaxSourcePartBytesForMutation(*this, &max_source_part_bytes_for_mutation_log_comment);
        UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(*this);
        size_t max_parts_to_merge_for_memory = CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(*this);

        bool merge_with_ttl_allowed = merges_and_mutations_queued.merges_with_ttl < (*storage_settings_ptr)[MergeTreeSetting::max_replicated_merges_with_ttl_in_queue] &&
            getTotalMergesWithTTLInMergeList() < (*storage_settings_ptr)[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool];

        auto future_merged_part = std::make_shared<FutureMergedMutatedPart>();
        if ((*storage_settings.get())[MergeTreeSetting::assign_part_uuids])
            future_merged_part->uuid = UUIDHelpers::generateV4();

        bool can_assign_merge = max_source_parts_bytes_for_merge > 0;
        PartitionIdsHint partitions_to_merge_in;
        if (can_assign_merge)
        {
            auto local_merge_pred = std::make_shared<ReplicatedMergeTreeLocalMergePredicate>(queue);
            partitions_to_merge_in = merger_mutator.getPartitionsThatMayBeMerged(
                std::make_shared<ReplicatedMergeTreePartsCollector>(*this, local_merge_pred),
                local_merge_pred,
                MergeSelectorApplier(
                    /*merge_constraints=*/{{max_source_parts_bytes_for_merge, max_result_part_rows, max_parts_to_merge_for_memory}},
                    /*merge_with_ttl_allowed=*/merge_with_ttl_allowed,
                    /*aggressive_=*/false,
                    /*range_filter_=*/nullptr,
                    /*storage_id_=*/getStorageID()
                ));

            if (partitions_to_merge_in.empty())
                can_assign_merge = false;
            else
                merge_predicate = queue.getMergePredicate(zookeeper, partitions_to_merge_in);
        }

        PreformattedMessage out_reason;
        if (can_assign_merge)
        {
            auto select_merge_result = merger_mutator.selectPartsToMerge(
                std::make_shared<ReplicatedMergeTreePartsCollector>(*this, merge_predicate),
                merge_predicate,
                MergeSelectorApplier(
                    /*merge_constraints=*/{{max_source_parts_bytes_for_merge, max_result_part_rows, max_parts_to_merge_for_memory}},
                    /*merge_with_ttl_allowed=*/merge_with_ttl_allowed,
                    /*aggressive_=*/false,
                    /*range_filter_=*/nullptr,
                    /*storage_id_=*/getStorageID()
                ),
                partitions_to_merge_in);

            if (select_merge_result.has_value())
            {
                chassert(select_merge_result.value().size() == 1);
                auto constructed_part = constructFuturePart(*this, select_merge_result.value()[0], {MergeTreeDataPartState::Active});
                if (!constructed_part)
                {
                    LOG_DEBUG(log,
                        "Can't construct future part from source parts ({}). "
                        "Probably there was a drop part/partition user query or another replica has already executed merge.",
                        constructed_part.error().text);

                    return AttemptStatus::NeedRetry;
                }

                future_merged_part = std::move(*constructed_part);

                bool cleanup = future_merged_part->final
                    && (*storage_settings_ptr)[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
                    && (*storage_settings_ptr)[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
                    && (*storage_settings_ptr)[MergeTreeSetting::min_age_to_force_merge_seconds]
                    && (*storage_settings_ptr)[MergeTreeSetting::min_age_to_force_merge_on_partition_only];

                create_result = createLogEntryToMergeParts(
                    zookeeper,
                    future_merged_part->parts,
                    future_merged_part->patch_parts,
                    future_merged_part->name,
                    future_merged_part->uuid,
                    future_merged_part->part_format,
                    deduplicate,
                    deduplicate_by_columns,
                    cleanup,
                    /*bypass_min_unreserved_space=*/false,
                    nullptr,
                    merge_predicate->getVersion(),
                    future_merged_part->merge_type);

                if (create_result == CreateMergeEntryResult::Ok)
                    return AttemptStatus::EntryCreated;
                if (create_result == CreateMergeEntryResult::LogUpdated)
                    return AttemptStatus::NeedRetry;
            }
            else
            {
                LOG_TRACE(LogFrequencyLimiter(log.load(), 300), "Didn't select merge: {}", select_merge_result.error().explanation.text);
            }
        }

        fiu_do_on(FailPoints::rmt_merge_selecting_task_no_free_threads, { max_source_part_bytes_for_mutation = 0; });
        /// If there are many mutations in queue, it may happen, that we cannot enqueue enough merges to merge all new parts
        if (max_source_part_bytes_for_mutation == 0 || merges_and_mutations_queued.mutations >= (*storage_settings_ptr)[MergeTreeSetting::max_replicated_mutations_in_queue])
        {
            if (max_source_part_bytes_for_mutation == 0)
                max_source_part_bytes_for_mutation_log_comment = " (" + max_source_part_bytes_for_mutation_log_comment + ")";

            LOG_TRACE(log, "Number of queued mutations ({}) is greater than max_replicated_mutations_in_queue ({})"
                " or there are not enough free threads for mutations{}, so won't select new parts to merge or mutate.",
                merges_and_mutations_queued.mutations,
                (*storage_settings_ptr)[MergeTreeSetting::max_replicated_mutations_in_queue].value,
                max_source_part_bytes_for_mutation_log_comment);
            queue.addPartsPostponeReasons(PostponeReasons::ALL_PARTS_KEY, PostponeReasons::NO_FREE_THREADS);
            return AttemptStatus::Limited;
        }

        if (queue.countMutations() > 0)
        {
            /// We don't need the list of committing blocks to choose a part to mutate
            if (!merge_predicate)
                merge_predicate = queue.getMergePredicate(zookeeper, PartitionIdsHint{});

            const bool supports_lightweight_update = supportsLightweightUpdate().has_value();

            /// Committing blocks of a partition, read after a mutation with version `valid_up_to` was loaded.
            struct PartitionCommittingBlocks
            {
                Int64 valid_up_to = -1;
                CommittingBlocksSet blocks;
            };
            std::unordered_map<String, PartitionCommittingBlocks> committing_blocks_by_partition;

            /// Choose a part to mutate.
            DataPartsVector data_parts = getDataPartsVectorForInternalUsage();
            for (const auto & part : data_parts)
            {
                fiu_do_on(FailPoints::rmt_merge_selecting_task_max_part_size, { max_source_part_bytes_for_mutation = 1; });
                if (part->getBytesOnDisk() > max_source_part_bytes_for_mutation)
                {
                    queue.addPartsPostponeReasons(part->name, PostponeReasons::EXCEED_MAX_PART_SIZE);
                    continue;
                }

                auto expected = merge_predicate->getExpectedMutationVersion(part);
                if (!expected)
                    continue;

                if (supports_lightweight_update)
                {
                    const auto & partition_id = part->info.getPartitionId();
                    auto & cached = committing_blocks_by_partition[partition_id];
                    if (cached.valid_up_to < expected->first)
                    {
                        std::optional<PartitionIdsHint> partition_ids_hint = PartitionIdsHint{partition_id};
                        auto committing_blocks = getCommittingBlocks(zookeeper, zookeeper_path, partition_ids_hint, /*with_data=*/ true);
                        auto it = committing_blocks.find(partition_id);
                        cached = {expected->first, it != committing_blocks.end() ? std::move(it->second) : CommittingBlocksSet{}};
                    }

                    /// The patch of an uncommitted update below the version is not in the log yet: a replica could mutate without it.
                    if (hasUncommittedUpdate(cached.blocks, part->info.min_block, expected->first))
                    {
                        LOG_DEBUG(log, "Will not mutate part {} to version {} yet because a lightweight update with a lower block number "
                            "is not committed yet", part->name, expected->first);
                        queue.addPartsPostponeReasons(part->name, PostponeReasons::PENDING_LIGHTWEIGHT_UPDATE);
                        continue;
                    }
                }

                create_result = createLogEntryToMutatePart(
                    *part,
                    future_merged_part->uuid,
                    expected->first,
                    expected->second,
                    merge_predicate->getVersion());

                if (create_result == CreateMergeEntryResult::Ok)
                    return AttemptStatus::EntryCreated;
                if (create_result == CreateMergeEntryResult::LogUpdated)
                    return AttemptStatus::NeedRetry;
            }
        }

        return AttemptStatus::CannotSelect;
    };

    AttemptStatus result = AttemptStatus::CannotSelect;
    try
    {
        result = try_assign_merge();
    }
    catch (...)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);
    }


    Float32 new_sleep_ms = static_cast<Float32>(merge_selecting_sleep_ms);
    if (result == AttemptStatus::EntryCreated || result == AttemptStatus::NeedRetry)
        new_sleep_ms /= (*storage_settings_ptr)[MergeTreeSetting::merge_selecting_sleep_slowdown_factor];
    else if (result == AttemptStatus::CannotSelect)
        new_sleep_ms *= (*storage_settings_ptr)[MergeTreeSetting::merge_selecting_sleep_slowdown_factor];
    new_sleep_ms *= std::uniform_real_distribution<Float32>(1.f, 1.1f)(thread_local_rng);
    merge_selecting_sleep_ms = std::clamp<UInt64>(static_cast<UInt64>(new_sleep_ms),
        (*storage_settings_ptr)[MergeTreeSetting::merge_selecting_sleep_ms],
        (*storage_settings_ptr)[MergeTreeSetting::max_merge_selecting_sleep_ms]);

    if (result == AttemptStatus::EntryCreated)
        merge_selecting_task->schedule();
    else
    {
        LOG_TRACE(log, "Scheduling next merge selecting task after {}ms, current attempt status: {}", merge_selecting_sleep_ms, result);
        merge_selecting_task->scheduleAfter(merge_selecting_sleep_ms);
    }
}


void StorageReplicatedMergeTree::mutationsFinalizingTask()
{
    bool needs_reschedule = false;

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::mutationsFinalizingTask");
    try
    {
        auto zookeeper = getZooKeeperAndAssertNotStaticStorage();
        if (is_readonly)
        {
            /// Note that we need to check shutdown_prepared_called, not shutdown_called, since the table will be marked as readonly
            /// after calling StorageReplicatedMergeTree::flushAndPrepareForShutdown().
            if (shutdown_prepared_called)
                return;
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (replica path: {}), cannot finalize mutations", replica_path);
        }

        bool skip = false;
        fiu_do_on(FailPoints::rmt_mutations_finalizing_task_skip, { skip = true; });
        if (skip)
            needs_reschedule = true;
        else
            needs_reschedule = queue.tryFinalizeMutations(zookeeper);
    }
    catch (...)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);
        needs_reschedule = true;
    }

    if (needs_reschedule)
    {
        mutations_finalizing_task->scheduleAfter(MUTATIONS_FINALIZING_SLEEP_MS);
    }
    else
    {
        /// Even if no mutations seems to be done or appeared we are trying to
        /// finalize them in background because manual control the launch of
        /// this function is error prone. This can lead to mutations that
        /// processed all the parts but have is_done=0 state for a long time. Or
        /// killed mutations, which are also considered as undone.
        mutations_finalizing_task->scheduleAfter(MUTATIONS_FINALIZING_IDLE_SLEEP_MS);
    }
}


StorageReplicatedMergeTree::CreateMergeEntryResult StorageReplicatedMergeTree::createLogEntryToMergeParts(
    zkutil::ZooKeeperPtr & zookeeper,
    const DataPartsVector & parts,
    const DataPartsVector & patch_parts,
    const String & merged_name,
    const UUID & merged_part_uuid,
    const MergeTreeDataPartFormat & merged_part_format,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    bool bypass_min_unreserved_space,
    ReplicatedMergeTreeLogEntryData * out_log_entry,
    int32_t log_version,
    MergeType merge_type)
{
    Strings exists_paths;
    exists_paths.reserve(parts.size());
    for (const auto & part : parts)
        exists_paths.emplace_back(zkutil::joinZooKeeperPath(replica_path, "parts", part->name));

    auto exists_results = zookeeper->exists(exists_paths);
    bool all_in_zk = true;
    for (size_t i = 0; i < parts.size(); ++i)
    {
        /// If there is no information about part in ZK, we will not merge it.
        if (exists_results[i].error == Coordination::Error::ZNONODE)
        {
            all_in_zk = false;

            const auto & part = parts[i];
            if (part->modification_time + MAX_AGE_OF_LOCAL_PART_THAT_WASNT_ADDED_TO_ZOOKEEPER < time(nullptr))
            {
                LOG_WARNING(log, "Part {} (that was selected for merge) with age {} seconds exists locally but not in ZooKeeper. Won't do merge with that part and will check it.", part->name, (time(nullptr) - part->modification_time));
                enqueuePartForCheck(part->name);
            }
        }
    }

    if (!all_in_zk)
        return CreateMergeEntryResult::MissingPart;

    ReplicatedMergeTreeLogEntryData entry;
    entry.type = LogEntry::MERGE_PARTS;
    entry.source_replica = replica_name;
    entry.new_part_name = merged_name;
    entry.new_part_uuid = merged_part_uuid;
    entry.new_part_format = merged_part_format;
    entry.merge_type = merge_type;
    entry.deduplicate = deduplicate;
    entry.deduplicate_by_columns = deduplicate_by_columns;
    entry.cleanup = cleanup;
    entry.bypass_min_unreserved_space = bypass_min_unreserved_space;
    entry.create_time = time(nullptr);

    for (const auto & part : parts)
        entry.source_parts.push_back(part->name);

    for (const auto & patch : patch_parts)
        entry.patch_parts.push_back(patch->name);

    Coordination::Requests ops;
    Coordination::Responses responses;

    ops.emplace_back(zkutil::makeCreateRequest(
        zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), entry.toString(),
        zkutil::CreateMode::PersistentSequential));

    ops.emplace_back(zkutil::makeSetRequest(
        zkutil::joinZooKeeperPath(zookeeper_path, "log"), "", log_version)); /// Check and update version.

    Coordination::Error code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZOK)
    {
        String path_created = dynamic_cast<const Coordination::CreateResponse &>(*responses.front()).path_created;
        entry.znode_name = path_created.substr(path_created.find_last_of('/') + 1);

        ProfileEvents::increment(ProfileEvents::CreatedLogEntryForMerge);
        LOG_TRACE(log, "Created log entry {} for merge {}", path_created, merged_name);
    }
    else if (code == Coordination::Error::ZBADVERSION)
    {
        ProfileEvents::increment(ProfileEvents::NotCreatedLogEntryForMerge);
        LOG_TRACE(log, "Log entry is not created for merge {} because log was updated", merged_name);
        return CreateMergeEntryResult::LogUpdated;
    }
    else
    {
        zkutil::KeeperMultiException::check(code, ops, responses);
    }

    if (out_log_entry)
        *out_log_entry = entry;

    return CreateMergeEntryResult::Ok;
}


StorageReplicatedMergeTree::CreateMergeEntryResult StorageReplicatedMergeTree::createLogEntryToMutatePart(
    const IMergeTreeDataPart & part, const UUID & new_part_uuid, Int64 mutation_version, int32_t alter_version, int32_t log_version)
{
    auto zookeeper = getZooKeeper();

    /// If there is no information about part in ZK, we will not mutate it.
    if (!zookeeper->exists(zkutil::joinZooKeeperPath(replica_path, "parts", part.name)))
    {
        if (part.modification_time + MAX_AGE_OF_LOCAL_PART_THAT_WASNT_ADDED_TO_ZOOKEEPER < time(nullptr))
        {
            LOG_WARNING(log, "Part {} (that was selected for mutation) with age {} seconds exists locally but not in ZooKeeper."
                " Won't mutate that part and will check it.", part.name, (time(nullptr) - part.modification_time));
            enqueuePartForCheck(part.name);
        }

        return CreateMergeEntryResult::MissingPart;
    }

    MergeTreePartInfo new_part_info = part.info;
    new_part_info.mutation = mutation_version;

    String new_part_name = part.getNewName(new_part_info);

    ReplicatedMergeTreeLogEntryData entry;
    entry.type = LogEntry::MUTATE_PART;
    entry.source_replica = replica_name;
    entry.source_parts.push_back(part.name);
    entry.new_part_name = new_part_name;
    entry.new_part_uuid = new_part_uuid;
    entry.create_time = time(nullptr);
    entry.alter_version = alter_version;

    Coordination::Requests ops;
    Coordination::Responses responses;

    ops.emplace_back(zkutil::makeCreateRequest(
        zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), entry.toString(),
        zkutil::CreateMode::PersistentSequential));

    ops.emplace_back(zkutil::makeSetRequest(
        zkutil::joinZooKeeperPath(zookeeper_path, "log"), "", log_version)); /// Check and update version.

    Coordination::Error code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZBADVERSION)
    {
        ProfileEvents::increment(ProfileEvents::NotCreatedLogEntryForMutation);
        LOG_TRACE(log, "Log entry is not created for mutation {} because log was updated", new_part_name);
        return CreateMergeEntryResult::LogUpdated;
    }

    zkutil::KeeperMultiException::check(code, ops, responses);

    ProfileEvents::increment(ProfileEvents::CreatedLogEntryForMutation);
    LOG_TRACE(log, "Created log entry for mutation {}", new_part_name);
    return CreateMergeEntryResult::Ok;
}


void StorageReplicatedMergeTree::getRemovePartFromZooKeeperOps(const String & part_name, Coordination::Requests & ops, bool has_children)
{
    String part_path = zkutil::joinZooKeeperPath(replica_path, "parts", part_name);

    if (has_children)
    {
        ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(part_path, "checksums"), -1));
        ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(part_path, "columns"), -1));
    }
    ops.emplace_back(zkutil::makeRemoveRequest(part_path, -1));
}

void StorageReplicatedMergeTree::removePartAndEnqueueFetch(const String & part_name, bool storage_init)
{
    auto zookeeper = getZooKeeper();

    if (!storage_init && is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Table is in readonly mode (replica path: {}), cannot remove part and enqueue fetch."
            " This can happen when CHECK TABLE is run before the replica is fully initialized",
            replica_path);

    DataPartPtr broken_part;
    auto outdate_broken_part = [this, &broken_part]()
    {
        if (!broken_part)
            return;
        auto lock = lockParts();
        if (broken_part->getState() == DataPartState::Active)
            removePartsFromWorkingSet(NO_TRANSACTION_RAW, {broken_part}, true, lock);
        broken_part.reset();
        cleanup_thread.wakeup();
    };

    /// We don't know exactly what happened to broken part
    /// and we are going to remove all covered log entries.
    /// It's quite dangerous, so clone covered parts to detached.
    auto broken_part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    DataPartsVector partition_range;
    {
        auto parts_lock = readLockParts();
        partition_range = getDataPartsVectorInPartitionForInternalUsage({MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated},
                                                                        broken_part_info.getPartitionId(),
                                                                        parts_lock);
    }

    Strings detached_parts;
    for (const auto & part : partition_range)
    {
        if (!broken_part_info.contains(part->info))
            continue;

        const auto storage_metadata = getInMemoryMetadataPtr(getContext(), false);
        DataPartStoragePtr cloned_part_storage;
        if (broken_part_info == part->info)
        {
            chassert(!broken_part);
            chassert(!storage_init);
            part->was_removed_as_broken = true;
            cloned_part_storage = part->makeCloneInDetached("broken", storage_metadata, /*disk_transaction*/ {});
            broken_part = part;
        }
        else
        {
            cloned_part_storage = part->makeCloneInDetached("covered-by-broken", storage_metadata, /*disk_transaction*/ {});
        }

        /// Nothing is cloned if the directory of the part does not exist (for example, the disk was lost)
        /// or if the same broken part is already in the detached directory.
        if (cloned_part_storage)
            detached_parts.push_back(part->name);
    }
    LOG_WARNING(log, "Detached {} parts covered by broken part {}: {}", detached_parts.size(), part_name, fmt::join(detached_parts, ", "));

    ThreadFuzzer::maybeInjectSleep();
    ThreadFuzzer::maybeInjectMemoryLimitException();

    /// It's possible that queue contains entries covered by part_name.
    /// For example, we had GET_PART all_1_42_5 and MUTATE_PART all_1_42_5_63,
    /// then all_1_42_5_63 was executed by fetching, but part was written to disk incorrectly.
    /// In this case we have to remove it as broken and create GET_PART all_1_42_5_63 to fetch it again,
    /// but GET_PART all_1_42_5 may be still in the queue.
    /// We should remove all covered entries before creating GET_PART entry, because:
    ///    1. In the situation described above, we do not know how to merge/mutate all_1_42_5_63 from all_1_42_5,
    ///       so GET_PART all_1_42_5 (and all source parts) is useless. The only thing we can do is to fetch all_1_42_5_63.
    ///    2. If all_1_42_5_63 is lost, then replication may stuck waiting for all_1_42_5_63 to appear,
    ///       because we may have some covered parts (more precisely, parts with the same min and max blocks)
    queue.removePartProducingOpsInRange(zookeeper, broken_part_info, /* covering_entry= */ {});

    ThreadFuzzer::maybeInjectSleep();
    ThreadFuzzer::maybeInjectMemoryLimitException();

    String part_path = zkutil::joinZooKeeperPath(replica_path, "parts", part_name);

    while (true)
    {
        if (shutdown_called || partial_shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot remove part because shutdown called");

        Coordination::Requests ops;

        time_t part_create_time = 0;
        Coordination::Stat stat;
        bool exists_in_zookeeper = zookeeper->exists(part_path, &stat);
        if (exists_in_zookeeper)
        {
            /// Update version of /is_lost node to avoid race condition with cloneReplica(...).
            /// cloneReplica(...) expects that if some entry was executed, then its new_part_name is added to /parts,
            /// but we are going to remove it from /parts and add to queue again.
            Coordination::Stat is_lost_stat;
            String is_lost_value = zookeeper->get(replica_path + "/is_lost", &is_lost_stat);
            chassert(is_lost_value == "0");
            ops.emplace_back(zkutil::makeSetRequest(replica_path + "/is_lost", is_lost_value, is_lost_stat.version));

            part_create_time = stat.ctime / 1000;
            getRemovePartFromZooKeeperOps(part_name, ops, stat.numChildren > 0);
        }

        if (!storage_init)
        {
            /// We use merge predicate + version check here, because DROP RANGE update log version and we are trying to avoid race with it. We must be sure, that our part
            /// was not dropped, otherwise we will have fetch entry, but no virtual part for it (DROP RANGE will remove it). So bad sequence is the following:
            /// 1) Create DROP PART in log for broken_part (for example because it's not only broken, but also empty)
            /// 1.5) Pull to log and start execution (removePartProducingOpsInRange)
            /// 2) Execute this method (create GET PART for broken part)
            /// 3) Finish DROP PART execution (remove part from virtual parts)
            /// 4) Now we get GET PART for broken part which is absent in virtual parts == bug
            ///
            /// Because of version check this method will never create FETCH if drop part exists

            /// FIXME: We can simply pull queue here instead of full predicate.
            auto merge_predicate = queue.getMergePredicate(zookeeper, PartitionIdsHint{broken_part_info.getPartitionId()});
            if (merge_predicate->isGoingToBeDropped(broken_part_info))
            {
                LOG_INFO(log, "Broken part {} is covered by drop range, don't need to fetch it", part_name);
                outdate_broken_part();
                return;
            }

            /// Check that our version of log (and queue) is the most fresh. Otherwise don't create new entry fetch entry.
            ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log"), merge_predicate->getVersion()));
        }

        LogEntryPtr log_entry = std::make_shared<LogEntry>();
        log_entry->type = LogEntry::GET_PART;
        log_entry->create_time = part_create_time;
        log_entry->source_replica = "";
        log_entry->new_part_name = part_name;

        ops.emplace_back(zkutil::makeCreateRequest(
            zkutil::joinZooKeeperPath(replica_path, "queue/queue-"), log_entry->toString(),
            zkutil::CreateMode::PersistentSequential));

        Coordination::Responses results;
        auto rc = zookeeper->tryMulti(ops, results, /* check_session_valid */ true);

        if (rc == Coordination::Error::ZBADVERSION)
        {
            LOG_TRACE(log, "Log updated, cannot create fetch entry for part {}, will retry.", part_name);
            continue;
        }

        zkutil::KeeperMultiException::check(rc, ops, results);

        String path_created = dynamic_cast<const Coordination::CreateResponse &>(*results.back()).path_created;
        log_entry->znode_name = path_created.substr(path_created.find_last_of('/') + 1);
        LOG_DEBUG(log, "Created entry {} to fetch missing part {}", log_entry->znode_name, part_name);
        queue.insert(zookeeper, log_entry);

        /// Make the part outdated after creating the log entry.
        /// Otherwise, if we failed to create the entry, cleanup thread could remove the part from ZooKeeper (leading to diverged replicas)
        outdate_broken_part();
        return;
    }
}


void StorageReplicatedMergeTree::startBeingLeader(const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    if (!(*getSettings())[MergeTreeSetting::replicated_can_become_leader])
    {
        LOG_INFO(log, "Will not enter leader election because replicated_can_become_leader=0");
        return;
    }

    auto start_being_leader = [&]
    {
        auto zookeeper = getZooKeeper();
        zkutil::checkNoOldLeaders(log.load(), *zookeeper, zkutil::joinZooKeeperPath(zookeeper_path, "leader_election"));
    };

    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::startBeingLeader", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            start_being_leader();
        });
    }
    else
    {
        start_being_leader();
    }

    LOG_INFO(log, "Became leader");
    is_leader = true;
}

void StorageReplicatedMergeTree::stopBeingLeader()
{
    if (!is_leader)
    {
        LOG_TRACE(log, "stopBeingLeader called but we are not a leader already");
        return;
    }

    LOG_INFO(log, "Stopped being leader");
    is_leader = false;
}

bool StorageReplicatedMergeTree::checkReplicaHavePart(const String & replica, const String & part_name)
{
    auto zookeeper = getZooKeeper();
    return zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "parts", part_name));
}


String StorageReplicatedMergeTree::findReplicaHavingPart(const std::span<String> & replicas, LogEntry & entry, bool active)
{
    LOG_TRACE(log, "Candidate replicas: {}", fmt::join(replicas, ","));

    auto zookeeper = getZooKeeper();
    for (const String & replica : replicas)
    {
        /// We aren't interested in ourself.
        if (replica == replica_name)
            continue;

        LOG_TRACE(log, "Candidate replica: {}", replica);

        if (checkReplicaHavePart(replica, entry.new_part_name) &&
            (!active || zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"))))
            return replica;

        /// Obviously, replica could become inactive or even vanish after return from this method.
    }

    return {};
}

String StorageReplicatedMergeTree::findReplicaHavingPart(const String & part_name, bool active, bool prefer_same_region)
{
    auto zookeeper = getZooKeeper();
    /// With geo replication control and `prefer_same_region`, the replicas of the same region go first.
    Strings replicas = getAllReplicasInPath(zookeeper_path, prefer_same_region).all_replicas;

    for (const String & replica : replicas)
    {
        /// We aren't interested in ourself.
        if (replica == replica_name)
            continue;

        if (checkReplicaHavePart(replica, part_name) &&
            (!active || zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"))))
            return replica;

        /// Obviously, replica could become inactive or even vanish after return from this method.
    }

    return {};
}

void StorageReplicatedMergeTree::addLastSentPart(const MergeTreePartInfo & info)
{
    {
        std::lock_guard lock(last_sent_parts_mutex);
        last_sent_parts.emplace_back(info);
        static constexpr size_t LAST_SENT_PARS_WINDOW_SIZE = 1000;
        while (last_sent_parts.size() > LAST_SENT_PARS_WINDOW_SIZE)
            last_sent_parts.pop_front();
    }

    last_sent_parts_cv.notify_all();
}

void StorageReplicatedMergeTree::waitForUniquePartsToBeFetchedByOtherReplicas(StorageReplicatedMergeTree::ShutdownDeadline shutdown_deadline_)
{
    /// Will be true in case in case of query
    if (CurrentThread::isInitialized() && CurrentThread::get().tryGetQueryContext() != nullptr)
    {
        LOG_TRACE(log, "Will not wait for unique parts to be fetched by other replicas because shutdown called from DROP/DETACH query");
        return;
    }

    if (!shutdown_called.load())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Called waitForUniquePartsToBeFetchedByOtherReplicas before shutdown, it's a bug");

    auto settings_ptr = getSettings();

    auto wait_ms = (*settings_ptr)[MergeTreeSetting::wait_for_unique_parts_send_before_shutdown_ms].totalMilliseconds();
    if (wait_ms == 0)
    {
        LOG_INFO(log, "Will not wait for unique parts to be fetched by other replicas because wait time is zero");
        return;
    }

    if (shutdown_deadline_ <= std::chrono::system_clock::now())
    {
        LOG_INFO(log, "Will not wait for unique parts to be fetched by other replicas because shutdown_deadline already passed");
        return;
    }

    auto zookeeper = getZooKeeperIfTableShutDown();

    auto unique_parts_set = findReplicaUniqueParts(replica_name, zookeeper_path, format_version, zookeeper, log.load());
    if (unique_parts_set.empty())
    {
        LOG_INFO(log, "Will not wait for unique parts to be fetched because we don't have any unique parts");
        return;
    }

    LOG_INFO(log, "Will wait for {} unique parts to be fetched", unique_parts_set.size());


    auto wait_predicate = [&] () -> bool
    {
        for (auto it = unique_parts_set.begin(); it != unique_parts_set.end();)
        {
            const auto & part = *it;

            bool found = false;
            for (const auto & sent_part : last_sent_parts | std::views::reverse)
            {
                if (sent_part.contains(part))
                {
                    LOG_TRACE(log, "Part {} was fetched by some replica", part.getPartNameForLogs());
                    found = true;
                    it = unique_parts_set.erase(it);
                    break;
                }
            }
            if (!found)
                break;
        }
        return unique_parts_set.empty();
    };

    std::unique_lock lock(last_sent_parts_mutex);
    if (!last_sent_parts_cv.wait_until(lock, shutdown_deadline_, wait_predicate))
        LOG_INFO(log, "Failed to wait for unique parts to be fetched in {} ms, {} parts can be left on this replica", wait_ms, unique_parts_set.size());
    else
        LOG_INFO(log, "Successfully waited all the parts");
}

std::set<MergeTreePartInfo> StorageReplicatedMergeTree::findReplicaUniqueParts(const String & replica_name_, const String & zookeeper_path_, MergeTreeDataFormatVersion format_version_, zkutil::ZooKeeper::Ptr zookeeper_, LoggerPtr log_)
{
    if (!zookeeper_->exists(zkutil::joinZooKeeperPath(zookeeper_path_, "replicas", replica_name_, "is_active")))
    {
        LOG_INFO(log_, "Our replica is not active, nobody will try to fetch anything");
        return {};
    }

    Strings replicas = zookeeper_->getChildren(zkutil::joinZooKeeperPath(zookeeper_path_, "replicas"));
    Strings our_parts;
    std::vector<ActiveDataPartSet> data_parts_on_replicas;
    for (const String & replica : replicas)
    {
        if (!zookeeper_->exists(zkutil::joinZooKeeperPath(zookeeper_path_, "replicas", replica, "is_active")))
        {
            LOG_TRACE(log_, "Replica {} is not active, skipping", replica);
            continue;
        }

        Strings parts = zookeeper_->getChildren(zkutil::joinZooKeeperPath(zookeeper_path_, "replicas", replica, "parts"));
        if (replica == replica_name_)
        {
            LOG_TRACE(log_, "Our replica parts collected {}", replica);
            our_parts = parts;
        }
        else
        {
            LOG_TRACE(log_, "Fetching parts for replica {}: [{}]", replica, fmt::join(parts, ", "));
            data_parts_on_replicas.emplace_back(format_version_, parts);
        }
    }

    if (data_parts_on_replicas.empty())
    {
        LOG_TRACE(log_, "Has no active replicas, will no try to wait for fetch");
        return {};
    }

    std::set<MergeTreePartInfo> our_unique_parts;
    for (const auto & part : our_parts)
    {
        bool found = false;
        for (const auto & active_parts_set : data_parts_on_replicas)
        {
            if (!active_parts_set.getContainingPart(part).empty())
            {
                found = true;
                break;
            }
        }

        if (!found)
        {
            LOG_TRACE(log_, "Part not {} found on other replicas", part);
            our_unique_parts.emplace(MergeTreePartInfo::fromPartName(part, format_version_));
        }
    }

    if (!our_parts.empty() && our_unique_parts.empty())
        LOG_TRACE(log_, "All parts found on replicas");

    return our_unique_parts;
}

String StorageReplicatedMergeTree::findReplicaHavingCoveringPart(const std::span<String> & replicas, LogEntry & entry, bool active)
{
    String dummy;
    return findReplicaHavingCoveringPartImplLowLevel(replicas, &entry, entry.new_part_name, dummy, active);
}

String StorageReplicatedMergeTree::findReplicaHavingCoveringPartImplLowLevel(const std::span<String> & replicas, LogEntry * entry, const String & part_name, String & found_part_name, bool active)
{
    auto zookeeper = getZooKeeper();

    LOG_TRACE(log, "Candidate replicas: {}", fmt::join(replicas, ","));

    for (const String & replica : replicas)
    {
        if (replica == replica_name)
            continue;

        LOG_TRACE(log, "Candidate replica: {}", replica);

        if (active && !zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active")))
            continue;

        String largest_part_found;
        Strings parts = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "parts"));
        for (const String & part_on_replica : parts)
        {
            if (part_on_replica == part_name
                || MergeTreePartInfo::contains(part_on_replica, part_name, format_version))
            {
                if (largest_part_found.empty()
                    || MergeTreePartInfo::contains(part_on_replica, largest_part_found, format_version))
                {
                    largest_part_found = part_on_replica;
                }
            }
        }

        if (!largest_part_found.empty())
        {
            found_part_name = largest_part_found;
            bool the_same_part = largest_part_found == part_name;

            /// Make a check in case if selected part differs from source part
            if (!the_same_part && entry)
            {
                String reject_reason;
                if (!queue.addFuturePartIfNotCoveredByThem(largest_part_found, *entry, reject_reason))
                {
                    LOG_INFO(log, "Will not fetch part {} covering {}. {}", largest_part_found, part_name, reject_reason);
                    return {};
                }
            }

            return replica;
        }
    }

    return {};
}


bool StorageReplicatedMergeTree::findReplicaHavingCoveringPart(
    const String & part_name, bool active)
{
    String dummy;
    auto replicas = getAllReplicasInPath(getZooKeeperPath()).all_replicas;
    return !findReplicaHavingCoveringPartImplLowLevel(replicas, /* entry */ nullptr, part_name, dummy, active).empty();
}

String StorageReplicatedMergeTree::findReplicaHavingStrictlyCoveringPart(const String & part_name, const zkutil::ZooKeeperPtr & zookeeper)
{
    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
    for (const String & replica : replicas)
    {
        if (replica == replica_name)
            continue;

        Strings parts = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "parts"));
        for (const String & part_on_replica : parts)
        {
            if (part_on_replica != part_name && MergeTreePartInfo::contains(part_on_replica, part_name, format_version))
                return replica;
        }
    }

    return {};
}


/** If a quorum is tracked for a part, update information about it in ZK.
  */
void StorageReplicatedMergeTree::updateQuorum(const String & part_name, bool is_parallel)
{
    if (is_parallel && format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Parallel quorum inserts are not compatible with the deprecated syntax of *MergeTree engines");

    auto zookeeper = getZooKeeper();

    /// Information on which replicas a part has been added, if the quorum has not yet been reached.
    String quorum_status_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "status");
    if (is_parallel)
        quorum_status_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "parallel", part_name);
    /// The name of the previous part for which the quorum was reached.
    const String quorum_last_part_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "last_part");

    String value;
    Coordination::Stat stat;

    /// If there is no node, then all quorum INSERTs have already reached the quorum, and nothing is needed.
    while (zookeeper->tryGet(quorum_status_path, value, &stat))
    {
        ReplicatedMergeTreeQuorumEntry quorum_entry(value);
        if (quorum_entry.part_name != part_name)
        {
            LOG_TRACE(log, "Quorum {}, already achieved for part {} current part {}",
                      quorum_status_path, part_name, quorum_entry.part_name);
            /// The quorum has already been achieved. Moreover, another INSERT with a quorum has already started.
            break;
        }

        quorum_entry.replicas.insert(replica_name);

        if (quorum_entry.replicas.size() >= quorum_entry.required_number_of_replicas)
        {
            /// The quorum is reached. Delete the node, and update information about the last part that was successfully written with quorum.
            LOG_TRACE(log, "Got {} (of {} required) replicas confirmed quorum {}, going to remove node",
                      quorum_entry.replicas.size(), quorum_entry.required_number_of_replicas, quorum_status_path);

            Coordination::Requests ops;
            Coordination::Responses responses;

            if (!is_parallel)
            {
                Coordination::Stat added_parts_stat;
                String old_added_parts = zookeeper->get(quorum_last_part_path, &added_parts_stat);

                ReplicatedMergeTreeQuorumAddedParts parts_with_quorum(format_version);

                if (!old_added_parts.empty())
                    parts_with_quorum.fromString(old_added_parts);

                auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
                /// We store one last part which reached quorum for each partition.
                parts_with_quorum.added_parts[part_info.getPartitionId()] = part_name;

                String new_added_parts = parts_with_quorum.toString();

                ops.emplace_back(zkutil::makeRemoveRequest(quorum_status_path, stat.version));
                ops.emplace_back(zkutil::makeSetRequest(quorum_last_part_path, new_added_parts, added_parts_stat.version));
            }
            else
                ops.emplace_back(zkutil::makeRemoveRequest(quorum_status_path, stat.version));

            auto code = zookeeper->tryMulti(ops, responses);

            if (code == Coordination::Error::ZOK)
            {
                break;
            }
            if (code == Coordination::Error::ZNONODE)
            {
                /// The quorum has already been achieved.
                break;
            }
            if (code == Coordination::Error::ZBADVERSION)
            {
                /// Node was updated meanwhile. We must re-read it and repeat all the actions.
                continue;
            }
            throw Coordination::Exception::fromPath(code, quorum_status_path);
        }

        LOG_TRACE(
            log,
            "Quorum {} still not satisfied (have only {} of {} replicas), updating node",
            quorum_status_path,
            quorum_entry.replicas.size(),
            quorum_entry.required_number_of_replicas);
        /// We update the node, registering there one more replica.
        auto code = zookeeper->trySet(quorum_status_path, quorum_entry.toString(), stat.version);

        if (code == Coordination::Error::ZOK)
        {
            break;
        }
        if (code == Coordination::Error::ZNONODE)
        {
            /// The quorum has already been achieved.
            break;
        }
        if (code == Coordination::Error::ZBADVERSION)
        {
            /// Node was updated meanwhile. We must re-read it and repeat all the actions.
            continue;
        }
        throw Coordination::Exception::fromPath(code, quorum_status_path);
    }
}


void StorageReplicatedMergeTree::cleanLastPartNode(const MergeTreePartInfo & drop_range)
{
    auto zookeeper = getZooKeeper();
    const String & partition_id = drop_range.getPartitionId();

    LOG_DEBUG(log, "Cleaning up last part node for partition {}", partition_id);

    /// The name of the previous part for which the quorum was reached.
    const String quorum_last_part_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "last_part");

    /// Delete information from "last_part" node.

    while (true)
    {
        if (shutdown_called || partial_shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot clean last part node because shutdown called");

        Coordination::Stat added_parts_stat;
        String old_added_parts = zookeeper->get(quorum_last_part_path, &added_parts_stat);

        ReplicatedMergeTreeQuorumAddedParts parts_with_quorum(format_version);

        if (!old_added_parts.empty())
            parts_with_quorum.fromString(old_added_parts);

        /// Delete information about particular partition.
        if (!parts_with_quorum.added_parts.contains(partition_id))
        {
            /// There is no information about interested part.
            LOG_TEST(log, "There is no information about the partition");
            break;
        }

        /// A part inserted with quorum after the drop range was allocated is not dropped.
        if (!drop_range.contains(MergeTreePartInfo::fromPartName(parts_with_quorum.added_parts.at(partition_id), format_version)))
        {
            LOG_TEST(log, "The last part of the partition is not in the drop range");
            break;
        }

        parts_with_quorum.added_parts.erase(partition_id);

        String new_added_parts = parts_with_quorum.toString();

        auto code = zookeeper->trySet(quorum_last_part_path, new_added_parts, added_parts_stat.version);

        if (code == Coordination::Error::ZOK)
        {
            LOG_DEBUG(log, "Last parent node for partition {} is cleaned up", partition_id);
            break;
        }
        if (code == Coordination::Error::ZNONODE)
        {
            /// Node is deleted. It is impossible, but it is Ok.
            LOG_WARNING(log, "The last part node {} was deleted", quorum_last_part_path);
            break;
        }
        if (code == Coordination::Error::ZBADVERSION)
        {
            /// Node was updated meanwhile. We must re-read it and repeat all the actions.
            continue;
        }
        throw Coordination::Exception::fromPath(code, quorum_last_part_path);
    }
}


bool StorageReplicatedMergeTree::partIsInsertingWithParallelQuorum(const MergeTreePartInfo & part_info) const
{
    auto zookeeper = getZooKeeper();
    return zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "parallel", part_info.getPartNameV1()));
}


bool StorageReplicatedMergeTree::partIsLastQuorumPart(const MergeTreePartInfo & part_info) const
{
    auto zookeeper = getZooKeeper();

    const String parts_with_quorum_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "last_part");

    String parts_with_quorum_str = zookeeper->get(parts_with_quorum_path);

    if (parts_with_quorum_str.empty())
        return false;

    ReplicatedMergeTreeQuorumAddedParts parts_with_quorum(format_version);
    parts_with_quorum.fromString(parts_with_quorum_str);

    auto partition_it = parts_with_quorum.added_parts.find(part_info.getPartitionId());
    if (partition_it == parts_with_quorum.added_parts.end())
        return false;

    return partition_it->second == part_info.getPartNameAndCheckFormat(format_version);
}


bool StorageReplicatedMergeTree::fetchPart(
    const String & part_name,
    const StorageMetadataPtr & metadata_snapshot,
    const String & source_zookeeper_name,
    const String & source_replica_path,
    bool to_detached,
    size_t quorum,
    zkutil::ZooKeeper::Ptr zookeeper_,
    bool try_fetch_shared)
{
    if (isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode due to static storage");

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::fetchPart");
    auto zookeeper = zookeeper_ ? zookeeper_ : getZooKeeper();
    const auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    if (!to_detached)
    {
        if (auto part = getPartIfExists(part_info, {MergeTreeDataPartState::Outdated, MergeTreeDataPartState::Deleting}))
        {
            LOG_DEBUG(log, "Part {} should be deleted after previous attempt before fetch", part->name);
            /// Force immediate parts cleanup to delete the part that was left from the previous fetch attempt.
            cleanup_thread.wakeup();
            return false;
        }
    }

    {
        std::lock_guard lock(currently_fetching_parts_mutex);
        if (!currently_fetching_parts.insert(part_name).second)
        {
            LOG_DEBUG(log, "Part {} is already fetching right now", part_name);
            return false;
        }
    }

    SCOPE_EXIT_MEMORY
    ({
        std::lock_guard lock(currently_fetching_parts_mutex);
        currently_fetching_parts.erase(part_name);
    });

    LOG_DEBUG(log, "Fetching part {} from {}:{}", part_name, source_zookeeper_name, source_replica_path);

    auto settings_ptr = getSettings();
    TableLockHolder table_lock_holder;
    if (!to_detached)
        table_lock_holder = lockForShare(RWLockImpl::NO_QUERY, (*settings_ptr)[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    /// Logging
    Stopwatch stopwatch;
    MutableDataPartPtr part;
    DataPartsVector replaced_parts;
    ProfileEventsScope profile_events_scope;

    auto write_part_log = [&] (const ExecutionStatus & execution_status)
    {
        writePartLog(
            PartLogElement::DOWNLOAD_PART, execution_status, stopwatch.elapsed(),
            part_name, part, replaced_parts, nullptr,
            profile_events_scope.getSnapshot(), {}, {});
    };

    auto is_zero_copy_part = [&settings_ptr](const auto & data_part)
    {
        return (*settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication] && data_part->isStoredOnRemoteDiskWithZeroCopySupport();
    };

    DataPartPtr part_to_clone;
    {
        /// If the desired part is a result of a part mutation, try to find the source part and compare
        /// its checksums to the checksums of the desired part. If they match, we can just clone the local part.

        /// If we have the source part, its part_info will contain covered_part_info.
        auto covered_part_info = part_info;
        covered_part_info.mutation = 0;
        auto source_part = getActiveContainingPart(covered_part_info);

        /// Fetch for zero-copy replication is cheap and straightforward, so we don't use local clone here
        if (source_part && !is_zero_copy_part(source_part))
        {
            auto source_part_header = ReplicatedMergeTreePartHeader::fromPart(*source_part);

            String part_path = zkutil::joinZooKeeperPath(source_replica_path, "parts", part_name);
            String part_znode = zookeeper->get(part_path);

            std::optional<ReplicatedMergeTreePartHeader> desired_part_header;
            if (!part_znode.empty())
            {
                desired_part_header = ReplicatedMergeTreePartHeader::fromString(part_znode);
            }
            else
            {
                String columns_str;
                String checksums_str;

                if (zookeeper->tryGet(zkutil::joinZooKeeperPath(part_path, "columns"), columns_str) &&
                    zookeeper->tryGet(zkutil::joinZooKeeperPath(part_path, "checksums"), checksums_str))
                {
                    desired_part_header = ReplicatedMergeTreePartHeader::fromColumnsAndChecksumsZNodes(columns_str, checksums_str);
                }
                else
                {
                    LOG_INFO(log, "Not checking checksums of part {} with replica {}:{} because part was removed from ZooKeeper",
                        part_name, source_zookeeper_name, source_replica_path);
                }
            }

            /// Checking both checksums and columns hash. For example we can have empty part
            /// with same checksums but different columns. And we attaching it exception will
            /// be thrown.
            if (desired_part_header
                && source_part_header.getColumnsHash() == desired_part_header->getColumnsHash()
                && source_part_header.getChecksums() == desired_part_header->getChecksums())
            {
                LOG_TRACE(log, "Found local part {} with the same checksums and columns hash as {}", source_part->name, part_name);
                part_to_clone = source_part;
            }
        }
    }

    ReplicatedMergeTreeAddress address;
    ConnectionTimeouts timeouts;
    String interserver_scheme;
    InterserverCredentialsPtr credentials;
    std::optional<CurrentlySubmergingEmergingTagger> tagger_ptr;
    std::function<MutableDataPartPtr()> get_part;
    scope_guard part_directory_lock;

    if (part_to_clone)
    {
        get_part = [&, part_to_clone]()
        {
            chassert(!is_zero_copy_part(part_to_clone));
            IDataPartStorage::ClonePartParams clone_params
            {
                .copy_instead_of_hardlink = (*getSettings())[MergeTreeSetting::always_use_copy_instead_of_hardlinks],
                .keep_metadata_version = true,
                .temporary_data = getContext()->getTempDataOnDisk(),
            };

            auto [cloned_part, lock] = cloneAndLoadDataPart(
                part_to_clone,
                "tmp_clone_",
                part_info,
                metadata_snapshot,
                clone_params,
                getContext()->getReadSettings(),
                getContext()->getWriteSettings(),
                true/*must_on_same_disk*/);

            part_directory_lock = std::move(lock);
            return cloned_part;
        };
    }
    else
    {
        address.fromString(zookeeper->get(zkutil::joinZooKeeperPath(source_replica_path, "host")));
        timeouts = ConnectionTimeouts::getFetchPartHTTPTimeouts(getContext()->getServerSettings(), getContext()->getSettingsRef());

        credentials = getContext()->getInterserverCredentials();
        interserver_scheme = getContext()->getInterserverScheme();

        get_part = [&, address, timeouts, credentials, interserver_scheme]()
        {
            if (interserver_scheme != address.scheme)
                throw Exception(ErrorCodes::INTERSERVER_SCHEME_DOESNT_MATCH, "Interserver schemes are different: "
                    "'{}' != '{}', can't fetch part from {}", interserver_scheme, address.scheme, address.host);

            auto [fetched_part, lock] =  fetcher.fetchSelectedPart(
                metadata_snapshot,
                getContext(),
                part_name,
                source_zookeeper_name,
                source_replica_path,
                address.host,
                address.replication_port,
                timeouts,
                credentials->getUser(),
                credentials->getPassword(),
                interserver_scheme,
                replicated_fetches_throttler,
                to_detached,
                "",
                &tagger_ptr,
                try_fetch_shared);
            part_directory_lock = std::move(lock);
            return fetched_part;
        };
    }

    try
    {
        part = get_part();

        if (!to_detached)
        {
            Transaction transaction(*this, NO_TRANSACTION_RAW);
            /// The table size limits are not checked on replicated fetches: the data has been already
            /// accepted by another replica. This permits a race condition when parallel inserts into
            /// multiple replicas overdraft the limits.
            renameTempPartAndReplace(part, transaction, /*rename_in_transaction=*/ true, /*check_table_size_limits=*/ false);
            transaction.renameParts();

            chassert(!part_to_clone || !is_zero_copy_part(part));
            replaced_parts = checkPartChecksumsAndCommit(transaction, part, /*hardlinked_files*/ {}, /*replace_zero_copy_lock*/ true);

            /** If a quorum is tracked for this part, you must update it.
              * If you do not have time, in case of losing the session, when you restart the server - see the `ReplicatedMergeTreeRestartingThread::updateQuorumIfWeHavePart` method.
              */
            if (quorum)
            {
                /// Check if this quorum insert is parallel or not
                if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "parallel", part_name)))
                    updateQuorum(part_name, true);
                else if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "status")))
                    updateQuorum(part_name, false);
            }

            /// merged parts that are still inserted with quorum. if it only contains one block, it hasn't been merged before
            if (part_info.level != 0 || part_info.mutation != 0)
            {
                Strings quorum_parts = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "parallel"));
                for (const String & quorum_part : quorum_parts)
                {
                    auto quorum_part_info = MergeTreePartInfo::fromPartName(quorum_part, format_version);
                    if (part_info.contains(quorum_part_info))
                        updateQuorum(quorum_part, true);
                }
            }

            merge_selecting_task->schedule();

            for (const auto & replaced_part : replaced_parts)
            {
                LOG_DEBUG(log, "Part {} is rendered obsolete by fetching part {}", replaced_part->name, part_name);
                ProfileEvents::increment(ProfileEvents::ObsoleteReplicatedParts);
            }

            auto prewarm_caches = getCachesToPrewarm(part->getBytesUncompressedOnDisk());

            if (prewarm_caches.mark_cache)
            {
                auto column_names = getColumnsToPrewarmMarks(*getSettings(), part->getColumns());
                part->loadMarksToCache(column_names, prewarm_caches.mark_cache.get());
            }

            if (prewarm_caches.index_mark_cache)
                part->loadIndexMarksToCache(prewarm_caches.index_mark_cache.get());

            if (prewarm_caches.primary_index_cache)
                part->loadIndexToCache(*prewarm_caches.primary_index_cache);

            if (prewarm_caches.statistics_cache)
                part->loadStatisticsToCache(*prewarm_caches.statistics_cache);

            write_part_log({});
        }
        else
        {
            // The fetched part is valuable and should not be cleaned like a temp part.
            part->is_temp = false;
            part->renameTo(pathToGenericString(fs::path(DETACHED_DIR_NAME) / part_name), true);
        }
    }
    catch (const Exception & e)
    {
        /// The same part is being written right now (but probably it's not committed yet).
        /// We will check the need for fetch later.
        if (e.code() == ErrorCodes::DIRECTORY_ALREADY_EXISTS)
        {
            LOG_TRACE(log, "Not fetching part: {}", e.message());
            return false;
        }

        ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);
        throw;
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);

        if (!to_detached)
            write_part_log(ExecutionStatus::fromCurrentException("", true));

        throw;
    }

    ProfileEvents::increment(ProfileEvents::ReplicatedPartFetches);

    if (part_to_clone)
        LOG_DEBUG(log, "Cloned part {} from {}{}", part_name, part_to_clone->name, to_detached ? " (to 'detached' directory)" : "");
    else
        LOG_DEBUG(log, "Fetched part {} from {}:{}{}", part_name, source_zookeeper_name, source_replica_path, to_detached ? " (to 'detached' directory)" : "");

    return true;
}


MergeTreeData::MutableDataPartPtr StorageReplicatedMergeTree::fetchExistsPart(
    const String & part_name,
    const StorageMetadataPtr & metadata_snapshot,
    const String & source_replica_path,
    DiskPtr replaced_disk,
    const String & replaced_part_path)
{
    auto zookeeper = getZooKeeper();
    const auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    if (auto part = getPartIfExists(part_info, {MergeTreeDataPartState::Outdated, MergeTreeDataPartState::Deleting}))
    {
        LOG_DEBUG(log, "Part {} should be deleted after previous attempt before fetch", part->name);
        /// Force immediate parts cleanup to delete the part that was left from the previous fetch attempt.
        cleanup_thread.wakeup();
        return nullptr;
    }

    {
        std::lock_guard lock(currently_fetching_parts_mutex);
        if (!currently_fetching_parts.insert(part_name).second)
        {
            LOG_DEBUG(log, "Part {} is already fetching right now", part_name);
            return nullptr;
        }
    }

    SCOPE_EXIT_MEMORY
    ({
        std::lock_guard lock(currently_fetching_parts_mutex);
        currently_fetching_parts.erase(part_name);
    });

    LOG_DEBUG(log, "Fetching already known part {} from {}:{}", part_name, zookeeper_info.zookeeper_name, source_replica_path);

    TableLockHolder table_lock_holder = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    /// Logging
    Stopwatch stopwatch;
    MutableDataPartPtr part;
    DataPartsVector replaced_parts;
    ProfileEventsScope profile_events_scope;

    auto write_part_log = [&] (const ExecutionStatus & execution_status)
    {
        writePartLog(
            PartLogElement::DOWNLOAD_PART, execution_status, stopwatch.elapsed(),
            part_name, part, replaced_parts, nullptr,
            profile_events_scope.getSnapshot(), {}, {});
    };

    std::function<MutableDataPartPtr()> get_part;

    ReplicatedMergeTreeAddress address(zookeeper->get(zkutil::joinZooKeeperPath(source_replica_path, "host")));
    auto timeouts = getHTTPTimeouts(getContext());
    auto credentials = getContext()->getInterserverCredentials();
    String interserver_scheme = getContext()->getInterserverScheme();
    scope_guard part_temp_directory_lock;

    get_part = [&, address, timeouts, interserver_scheme, credentials]()
    {
        if (interserver_scheme != address.scheme)
            throw Exception(ErrorCodes::INTERSERVER_SCHEME_DOESNT_MATCH, "Interserver schemes are different: "
                "'{}' != '{}', can't fetch part from {}", interserver_scheme, address.scheme, address.host);

        auto [fetched_part, lock] = fetcher.fetchSelectedPart(
            metadata_snapshot, getContext(), part_name, zookeeper_info.zookeeper_name, source_replica_path,
            address.host, address.replication_port,
            timeouts, credentials->getUser(), credentials->getPassword(),
            interserver_scheme, replicated_fetches_throttler, false, "", nullptr, true,
            replaced_disk);
        part_temp_directory_lock = std::move(lock);
        return fetched_part;
    };

    try
    {
        part = get_part();

        if (part->getDataPartStorage().getDiskName() != replaced_disk->getName())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} fetched on wrong disk {}", part->name, part->getDataPartStorage().getDiskName());

        auto replaced_path = fs::path(replaced_part_path);
        part->getDataPartStorage().rename(pathToGenericString(replaced_path.parent_path()), pathToGenericString(replaced_path.filename()), nullptr, true, false);
    }
    catch (const Exception & e)
    {
        /// The same part is being written right now (but probably it's not committed yet).
        /// We will check the need for fetch later.
        if (e.code() == ErrorCodes::DIRECTORY_ALREADY_EXISTS)
        {
            LOG_TRACE(log, "Not fetching part: {}", e.message());
            return nullptr;
        }

        ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);
        throw;
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);
        write_part_log(ExecutionStatus::fromCurrentException("", true));
        throw;
    }

    ProfileEvents::increment(ProfileEvents::ReplicatedPartFetches);

    LOG_DEBUG(log, "Fetched part {} from {}:{}", part_name, zookeeper_info.zookeeper_name, source_replica_path);
    return part;
}

void StorageReplicatedMergeTree::startup()
{
    LOG_TRACE(log, "Starting up table");
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::startup");
    startOutdatedAndUnexpectedDataPartsLoadingTask();

    /// A concurrent `shutdown()` (e.g. a `DETACH` racing with this async startup) may have already set
    /// `shutdown_called`. `shutdown()` publishes that flag before deactivating the periodic tasks, so if
    /// we observe it here — after arming — we must deactivate the tasks we just re-armed; otherwise a
    /// logically shut-down table would keep doing periodic work until some later `shutdown()` stops it.
    /// Also stop right here: continuing into `attach_thread->start()` / `startupImpl` would pointlessly
    /// re-arm the attach/restarting threads that `flushAndPrepareForShutdown()` has already shut down.
    /// The same applies when only `flushAndPrepareForShutdown()` has run so far (server or database
    /// shutdown calls it for all tables before `shutdown()`): it has already stopped the attach and
    /// restarting threads, and a late startup must not restart background work after that.
    /// Neither `shutdown_called` nor `shutdown_prepared_called` is ever reset, so this storage object is
    /// only going to be shut down and destroyed — there is nothing to start up. This check is best-effort
    /// (the flags can flip right after it); whatever a startup that slipped past it re-arms is torn down
    /// again by the `already_called` branch of `shutdown`, either via the cleanup path of `startupImpl` or
    /// at the latest by the destructor.
    if (shutdown_called.load() || shutdown_prepared_called.load())
    {
        if (refresh_parts_task)
            refresh_parts_task->deactivate();
        stopOutdatedAndUnexpectedDataPartsLoadingTask();
        return;
    }

    delayMergesAfterStartup();

    if (attach_thread)
    {
        attach_thread->start();
        attach_thread->waitFirstTry();
        return;
    }

    startupImpl(/* from_attach_thread */ false, getCreateQueryZooKeeperRetriesInfo());
}

void StorageReplicatedMergeTree::startupImpl(bool from_attach_thread, const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    /// Do not start replication if ZooKeeper is not configured or there is no metadata in zookeeper
    if (!has_metadata_in_zookeeper.has_value() || !*has_metadata_in_zookeeper)
    {
        if (!std::exchange(is_readonly_metric_set, true))
            CurrentMetrics::add(CurrentMetrics::ReadonlyReplica);

        LOG_TRACE(log, "No connection to ZooKeeper or no metadata in ZooKeeper, will not startup");
        return;
    }

    try
    {
        auto zookeeper = getZooKeeper();

        /// A failed previous attempt of the attach thread leaves the endpoint registered (see the cleanup below),
        /// so a retry reuses it. The endpoint is published only after it has been registered successfully.
        if (!std::atomic_load(&data_parts_exchange_endpoint))
        {
            InterserverIOEndpointPtr data_parts_exchange_ptr = std::make_shared<DataPartsExchange::Service>(*this);

            /// The endpoint id:
            ///     old format: DataPartsExchange:/clickhouse/tables/default/t1/{shard}/{replica}
            ///     new format: DataPartsExchange:{zookeeper_name}:/clickhouse/tables/default/t1/{shard}/{replica}
            /// Notice:
            ///     They are incompatible and the default is the old format.
            ///     If you want to use the new format, please ensure that 'enable_the_endpoint_id_with_zookeeper_name_prefix' of all nodes is true .
            ///
            getContext()->getInterserverIOHandler().addEndpoint(
                data_parts_exchange_ptr->getId(getEndpointName()), data_parts_exchange_ptr);

            [[maybe_unused]] auto prev_ptr = std::atomic_exchange(&data_parts_exchange_endpoint, data_parts_exchange_ptr);
            chassert(prev_ptr == nullptr);
        }

        startBeingLeader(zookeeper_retries_info);

        if (from_attach_thread)
        {
            LOG_TRACE(log, "Trying to startup table from right now");
            /// Try activating replica in the current thread.
            restarting_thread.run();
            /// The restarting thread task can be deactivated (i.e. due to shutdown()), and then run() will not schedule task, so force scheduling as well
            restarting_thread.start(/*schedule=*/ true);
        }
        else
        {
            restarting_thread.start(true);
            /// Wait while restarting_thread finishing initialization.
            /// NOTE It does not mean that replication is actually started after receiving this event.
            /// It only means that an attempt to startup replication was made.
            /// Table may be still in readonly mode if this attempt failed for any reason.
            while (!startup_event.tryWait(10 * 1000))
                LOG_TRACE(log, "Waiting for RestartingThread to startup table");
        }

        auto lock = std::unique_lock<std::mutex>(flush_and_shutdown_mutex, std::defer_lock);
        do
        {
            if (shutdown_prepared_called.load() || shutdown_called.load())
                throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Cannot startup table because it is dropped");
        }
        while (!lock.try_lock());

        /// And this is just a callback
        session_expired_callback_handler = EventNotifier::instance().subscribe(Coordination::Error::ZSESSIONEXPIRED, [this]()
        {
            LOG_TEST(log, "Received event for expired session. Waking up restarting thread");
            restarting_thread.start(true);
        });

        startBackgroundMovesIfNeeded();

        part_moves_between_shards_orchestrator.start();

        /// After finishing startup() create_query_zk_retries_info won't be used anymore.
        clearCreateQueryZooKeeperRetriesInfo();
    }
    catch (...)
    {
        /// Exception safety: failed "startup" does not require a call to "shutdown" from the caller.
        /// And it should be able to safely destroy table after exception in "startup" method.
        /// It means that failed "startup" must not create any background tasks that we will have to wait.
        try
        {
            /// it's important to avoid full shutdown here, because it even tries to shutdown attach thread which was
            /// designed exactly for this: try to start table if no zookeeper connection available.
            if (from_attach_thread)
            {
                restarting_thread.shutdown(/* part_of_full_shutdown */false);

                /// Leave the interserver parts exchange endpoint registered: its teardown belongs to `shutdown` only.
                /// Removing it here would race with a concurrent full `shutdown`, which may already be waiting for this
                /// thread in `flushAndPrepareForShutdown` and then still needs the endpoint to serve fetches from other
                /// replicas in `waitForUniquePartsToBeFetchedByOtherReplicas`. A retry of the attach thread reuses it.
            }
            else
            {
                shutdown(false);
            }
        }
        catch (...)
        {
            std::terminate();
        }

        /// Note: after failed "startup", the table will be in a state that only allows to destroy the object.
        throw;
    }
}


void StorageReplicatedMergeTree::flushAndPrepareForShutdown()
{
    std::lock_guard lock{flush_and_shutdown_mutex};
    if (shutdown_prepared_called.exchange(true))
        return;

    LOG_TRACE(log, "Start preparing for shutdown");

    try
    {
        auto settings_ptr = getSettings();
        /// Cancel fetches, merges and mutations to force the queue_task to finish ASAP.
        fetcher.blocker.cancelForever();
        merger_mutator.merges_blocker.cancelForever();
        parts_mover.moves_blocker.cancelForever();
        stopBeingLeader();

        if (attach_thread)
        {
            attach_thread->shutdown();
            LOG_TRACE(log, "The attach thread is shutdown");
        }

        restarting_thread.shutdown(/* part_of_full_shutdown */true);
        /// Explicitly set the event, because the restarting thread will not set it again
        startup_event.set();
        shutdown_deadline.emplace(std::chrono::system_clock::now() + saturatedMilliseconds((*settings_ptr)[MergeTreeSetting::wait_for_unique_parts_send_before_shutdown_ms].totalMilliseconds()));
    }
    catch (...)
    {
        /// Don't wait anything in case of improper prepare for shutdown
        shutdown_deadline.emplace(std::chrono::system_clock::now());
        throw;
    }

    LOG_TRACE(log, "Finished preparing for shutdown");
}

void StorageReplicatedMergeTree::partialShutdown()
{
    ProfileEvents::increment(ProfileEvents::ReplicaPartialShutdown);

    partial_shutdown_called = true;
    partial_shutdown_event.set();
    queue.notifySubscribersOnPartialShutdown();
    geo_replication_controller.stop();
    /// Remove the `region` node while this session still holds `is_active`: only then it is guaranteed to be ours.
    replica_region_node = nullptr;
    replica_is_active_node = nullptr;

    LOG_TRACE(log, "Waiting for threads to finish");
    merge_selecting_task->deactivate();
    queue_updating_task->deactivate();
    mutations_updating_task->deactivate();
    mutations_finalizing_task->deactivate();

    cleanup_thread.stop();
    deduplication_hashes_cache.stop();
    part_check_thread.stop();

    /// Stop queue processing
    {
        auto fetch_lock = fetcher.blocker.cancel();
        auto merge_lock = merger_mutator.merges_blocker.cancel();
        auto move_lock = parts_mover.moves_blocker.cancel();
        background_operations_assignee.finish();
        background_streaming_assignee.finish();
    }

    LOG_TRACE(log, "Threads finished");
}

void StorageReplicatedMergeTree::shutdown(bool)
{
    /// Serialize concurrent calls entirely, including the choice of the branch below. The lock must be
    /// taken *before* consulting `shutdown_called`: otherwise two first-time callers would split into the
    /// full-shutdown and `already_called` paths before either takes the lock, and the `already_called`
    /// cleanup could then win the lock and tear down the interserver parts exchange endpoint (via
    /// `partialShutdown` and the endpoint reset below) while the full shutdown still relies on it for
    /// `waitForUniquePartsToBeFetchedByOtherReplicas`. The lock also protects the non-atomic members both
    /// branches touch (`session_expired_callback_handler`, `replica_is_active_node`) from the failure path
    /// of `startupImpl` racing with the first shutdown. Holding it across the full shutdown is safe: the
    /// threads the full shutdown joins (the attach and restarting threads) never call `shutdown` themselves.
    std::lock_guard shutdown_guard{shutdown_mutex};

    /// Publish the shutdown intent *before* deactivating the periodic tasks below. This, together with
    /// the matching re-check at the end of `startup()`, closes a `startup()`/`shutdown()` race (e.g. when a
    /// table is detached while its async startup is still in flight): whatever the interleaving, the tasks
    /// end up deactivated. If `startup()` arms them before this deactivate runs, this deactivate stops them;
    /// if it arms them afterwards, it observes `shutdown_called == true` here and stops them itself.
    const bool already_called = shutdown_called.exchange(true);

    /// Deactivate the periodic refresh task unconditionally on every call. Without this, the destructor's
    /// `shutdown(false)` would take the `already_called` branch and could leave the task running
    /// concurrently with `~MergeTreeData`. Deactivation is idempotent.
    if (refresh_parts_task)
        refresh_parts_task->deactivate();

    if (already_called)
    {
        /// A racing `startup()` can pass its `shutdown_called` check just before the first (full) shutdown
        /// runs, and then re-arm what that shutdown has already stopped. The late `shutdown_called` check in
        /// `startupImpl` routes its cleanup into `shutdown(false)` — this branch — and the destructor's
        /// `shutdown(false)` takes this branch too. So stop everything a second startup could have armed
        /// after the first shutdown:
        ///   - the outdated/unexpected data parts loading tasks (their holders are destroyed after
        ///     `outdated_unloaded_data_parts` and `unexpected_data_parts`, so an armed task could fire while
        ///     `~MergeTreeData` destroys the state its callback touches),
        ///   - the attach and restarting threads, leader election, and everything the restarting thread
        ///     activates (via `partialShutdown`),
        ///   - the session-expired callback, the part moves orchestrator and background moves,
        ///   - the interserver parts exchange endpoint.
        /// All of these stops are idempotent, so this is safe after a complete first shutdown as well.
        stopOutdatedAndUnexpectedDataPartsLoadingTask();

        if (attach_thread)
            attach_thread->shutdown();

        restarting_thread.shutdown(/* part_of_full_shutdown */ true);
        stopBeingLeader();
        session_expired_callback_handler.reset();

        /// Needed only if a second startup's restarting thread actually re-activated the replica —
        /// that is the only path that resets `partial_shutdown_called` (and it does so before arming
        /// the queue tasks, so the flag still set means nothing is armed). The restarting thread is
        /// already stopped above, so the flag is stable here. The check also keeps the
        /// `ReplicaPartialShutdown` profile event meaningful for the common destructor call after a
        /// complete first shutdown.
        if (!partial_shutdown_called)
            partialShutdown();

        part_moves_between_shards_orchestrator.shutdown();
        background_moves_assignee.finish();

        auto data_parts_exchange_ptr = std::atomic_exchange(&data_parts_exchange_endpoint, InterserverIOEndpointPtr{});
        if (data_parts_exchange_ptr)
        {
            getContext()->getInterserverIOHandler().removeEndpointIfExists(data_parts_exchange_ptr->getId(getEndpointName()));
            /// Ask all parts exchange handlers to finish asap. New ones will fail to start
            data_parts_exchange_ptr->blocker.cancelForever();
            /// Wait for all of them
            std::lock_guard lock(data_parts_exchange_ptr->rwlock);
        }
        return;
    }

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::shutdown");

    LOG_TRACE(log, "Shutdown started");

    flushAndPrepareForShutdown();

    if (!shutdown_deadline.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Shutdown deadline is not set in shutdown");

    try
    {
        waitForUniquePartsToBeFetchedByOtherReplicas(*shutdown_deadline);
    }
    catch (const Exception & ex)
    {
        if (ex.code() == ErrorCodes::LOGICAL_ERROR)
            throw;

        tryLogCurrentException(log, __PRETTY_FUNCTION__);
    }

    session_expired_callback_handler.reset();
    stopOutdatedAndUnexpectedDataPartsLoadingTask();

    partialShutdown();

    part_moves_between_shards_orchestrator.shutdown();

    {
        auto lock = queue.lockQueue();
        /// Cancel logs pulling after background task were cancelled. It's still
        /// required because we can trigger pullLogsToQueue during manual OPTIMIZE,
        /// MUTATE, etc. query.
        queue.pull_log_blocker.cancelForever();
    }
    background_moves_assignee.finish();

    auto data_parts_exchange_ptr = std::atomic_exchange(&data_parts_exchange_endpoint, InterserverIOEndpointPtr{});
    if (data_parts_exchange_ptr)
    {
        getContext()->getInterserverIOHandler().removeEndpointIfExists(data_parts_exchange_ptr->getId(getEndpointName()));
        /// Ask all parts exchange handlers to finish asap. New ones will fail to start
        data_parts_exchange_ptr->blocker.cancelForever();
        /// Wait for all of them
        std::lock_guard lock(data_parts_exchange_ptr->rwlock);
    }
    LOG_TRACE(log, "Shutdown finished");
}


StorageReplicatedMergeTree::~StorageReplicatedMergeTree()
{
    try
    {
        shutdown(false);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    /// Stop assignees before derived member destruction in case shutdown threw
    /// before doing it. finish is idempotent.
    background_operations_assignee.finish();
    background_streaming_assignee.finish();
    background_moves_assignee.finish();
}


PartitionIdToMaxBlock StorageReplicatedMergeTree::getMaxAddedBlocks() const
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::getMaxAddedBlocks");
    PartitionIdToMaxBlock max_added_blocks;

    for (const auto & data_part : getDataPartsForInternalUsage())
    {
        max_added_blocks[data_part->info.getPartitionId()]
            = std::max(max_added_blocks[data_part->info.getPartitionId()], data_part->info.max_block);
    }

    auto zookeeper = getZooKeeper();

    const String quorum_status_path = zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "status");

    String value;
    Coordination::Stat stat;

    if (zookeeper->tryGet(quorum_status_path, value, &stat))
    {
        ReplicatedMergeTreeQuorumEntry quorum_entry;
        quorum_entry.fromString(value);

        auto part_info = MergeTreePartInfo::fromPartName(quorum_entry.part_name, format_version);

        max_added_blocks[part_info.getPartitionId()] = part_info.max_block - 1;
    }

    String added_parts_str;
    if (zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "quorum", "last_part"), added_parts_str))
    {
        if (!added_parts_str.empty())
        {
            ReplicatedMergeTreeQuorumAddedParts part_with_quorum(format_version);
            part_with_quorum.fromString(added_parts_str);

            auto added_parts = part_with_quorum.added_parts;

            for (const auto & added_part : added_parts)
            {
                if (!getActiveContainingPart(added_part.second))
                    throw Exception(ErrorCodes::REPLICA_IS_NOT_IN_QUORUM,
                        "Replica doesn't have part '{}' which was successfully written to quorum of other replicas. "
                        "Send query to another replica or disable 'select_sequential_consistency' setting", added_part.second);
            }

            for (const auto & max_block : part_with_quorum.getMaxInsertedBlocks())
                max_added_blocks[max_block.first] = max_block.second;
        }
    }
    return max_added_blocks;
}


void StorageReplicatedMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    const size_t max_block_size,
    const size_t num_streams)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::read");
    const auto & settings = local_context->getSettingsRef();

    /// The `select_sequential_consistency` setting has two meanings:
    /// 1. To throw an exception if on a replica there are not all parts which have been written down on quorum of remaining replicas.
    /// 2. Do not read parts that have not yet been written to the quorum of the replicas.
    /// For this you have to synchronously go to ZooKeeper.
    if (settings[Setting::select_sequential_consistency])
    {
        readLocalSequentialConsistencyImpl(query_plan, column_names, storage_snapshot, query_info, local_context, max_block_size, num_streams);
        return;
    }
    /// The reading step for parallel replicas is built in the Planner, so don't do it here.
    readLocalImpl(query_plan, column_names, storage_snapshot, query_info, local_context, max_block_size, num_streams);
}

PartitionIdToMaxBlock StorageReplicatedMergeTree::getMaxBlocksToReadWithSequentialConsistency(ContextPtr local_context) const
{
    auto max_added_blocks = getMaxAddedBlocks();

    /// The block numbers allocated by a lightweight update only clamp the partitions they name.
    /// A partition absent from them stays readable up to the quorum boundary.
    if (auto additional_blocks = local_context->getPartitionIdToMaxBlock(getStorageID().uuid))
    {
        for (const auto & [partition_id, max_block] : *additional_blocks)
        {
            auto [it, inserted] = max_added_blocks.emplace(partition_id, max_block);
            if (!inserted)
                it->second = std::min(it->second, max_block);
        }
    }

    return max_added_blocks;
}

void StorageReplicatedMergeTree::readLocalSequentialConsistencyImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    size_t max_block_size,
    size_t num_streams)
{
    auto max_added_blocks = std::make_shared<PartitionIdToMaxBlock>(getMaxBlocksToReadWithSequentialConsistency(local_context));

    /// A boundary that binds comes from ZooKeeper and is identical on every replica, so the clamped read can be coordinated.
    const bool enable_parallel_reading = local_context->canUseParallelReplicasOnFollower();
    auto plan = MergeTreeDataSelectExecutor(*this).read(
        column_names,
        storage_snapshot,
        query_info,
        local_context,
        max_block_size,
        num_streams,
        std::move(max_added_blocks),
        enable_parallel_reading);

    if (plan)
        query_plan = std::move(*plan);
}

void StorageReplicatedMergeTree::readLocalImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    const size_t max_block_size,
    const size_t num_streams)
{
    const bool enable_parallel_reading = local_context->canUseParallelReplicasOnFollower();
    auto plan = MergeTreeDataSelectExecutor(*this).read(
        column_names,
        storage_snapshot,
        query_info,
        local_context,
        max_block_size,
        num_streams,
        local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        enable_parallel_reading);

    if (plan)
        query_plan = std::move(*plan);
}

template <class Func>
void StorageReplicatedMergeTree::foreachActiveParts(Func && func, bool select_sequential_consistency) const
{
    std::optional<PartitionIdToMaxBlock> max_added_blocks = {};

    /**
     * Synchronously go to ZooKeeper when select_sequential_consistency enabled
     */
    if (select_sequential_consistency)
        max_added_blocks = getMaxAddedBlocks();

    auto lock = readLockParts();
    /// TODO Transactions: should we count visible parts only?
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
    {
        if (part->isEmpty())
            continue;

        if (max_added_blocks)
        {
            auto blocks_iterator = max_added_blocks->find(part->info.getPartitionId());
            if (blocks_iterator == max_added_blocks->end() || part->info.max_block > blocks_iterator->second)
                continue;
        }

        func(part);
    }
}

std::optional<UInt64> StorageReplicatedMergeTree::totalRows(ContextPtr query_context) const
{
    chassert(query_context);

    /// Transactions are not supported for ReplicatedMergeTree.
    if (unlikely(query_context->getCurrentTransaction()))
        return {};

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::totalRows");
    const auto & settings = query_context->getSettingsRef();
    UInt64 res = 0;
    foreachActiveParts([&res](auto & part) { res += part->rows_count; }, settings[Setting::select_sequential_consistency]);
    return res;
}

std::optional<UInt64> StorageReplicatedMergeTree::totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr local_context) const
{
    chassert(local_context);

    /// Transactions are not supported for ReplicatedMergeTree.
    if (unlikely(local_context->getCurrentTransaction()))
        return {};

    DataPartsVector parts;
    foreachActiveParts([&](auto & part) { parts.push_back(part); }, local_context->getSettingsRef()[Setting::select_sequential_consistency]);
    return totalRowsByPartitionPredicateImpl(filter_actions_dag, local_context, RangesInDataParts(parts));
}

MergeTreeData::DataPartsVector
StorageReplicatedMergeTree::filterPartsForColumnDefaultnessStats(DataPartsVector parts, ContextPtr query_context) const
{
    /// Without `select_sequential_consistency` the row scan reads the parts up to the block numbers allocated
    /// by a lightweight update, if the query is a part of one (see `readLocalImpl`), the same as the base does.
    if (!query_context->getSettingsRef()[Setting::select_sequential_consistency])
        return MergeTreeData::filterPartsForColumnDefaultnessStats(std::move(parts), query_context);

    /// With it, the row scan uses the quorum boundary clamped by those block numbers, which is not the same
    /// as applying both filters one after another: a partition that the lightweight update did not allocate
    /// a block number in is still read. Use exactly the cutoff of `readLocalSequentialConsistencyImpl`.
    const auto max_blocks_to_read = getMaxBlocksToReadWithSequentialConsistency(query_context);
    std::erase_if(parts, [&](const DataPartPtr & part)
    {
        auto blocks_iterator = max_blocks_to_read.find(part->info.getPartitionId());
        return blocks_iterator == max_blocks_to_read.end() || part->info.max_block > blocks_iterator->second;
    });
    return parts;
}

std::optional<UInt64> StorageReplicatedMergeTree::totalBytes(ContextPtr query_context) const
{
    const auto & settings = query_context->getSettingsRef();
    UInt64 res = 0;
    foreachActiveParts([&res](auto & part) { res += part->getBytesOnDisk(); }, settings[Setting::select_sequential_consistency]);
    return res;
}

std::optional<UInt64> StorageReplicatedMergeTree::totalBytesUncompressed(const Settings & settings) const
{
    UInt64 res = 0;
    foreachActiveParts([&res](auto & part) { res += part->getBytesUncompressedOnDisk(); }, settings[Setting::select_sequential_consistency]);
    return res;
}

void StorageReplicatedMergeTree::assertNotReadonly() const
{
    /// Check static storage first: an `ATTACH` on a static disk (e.g. `s3_plain`) makes both
    /// `is_readonly` and `isStaticStorage` true. Reporting the permanent state lets the caller
    /// distinguish from a transient ZooKeeper disconnect, which is retriable in `DDLWorker`.
    assertNotStaticStorage();
    if (is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (replica path: {})", replica_path);
}

void StorageReplicatedMergeTree::assertNotStaticStorage() const
{
    if (isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode due to static storage");
}


SinkToStoragePtr StorageReplicatedMergeTree::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool async_insert)
{
    /// We need to check it explicitly since someone may write to table explicitly (bypassing InterpreterInsertQuery, which has this check)
    if (local_context->getCurrentTransaction())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} (table {}) does not support transactions", getName(), getStorageID().getNameForLogs());

    if (!initialization_done)
        throw Exception(ErrorCodes::NOT_INITIALIZED, "Table is not initialized yet");

    if (isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode due to static storage");
    /// If table is read-only because it doesn't have metadata in zk yet, then it's not possible to insert into it
    /// Without this check, we'll write data parts on disk, and afterwards will remove them since we'll fail to commit them into zk
    /// In case of remote storage like s3, it'll generate unnecessary PUT requests
    if (is_readonly && (!has_metadata_in_zookeeper.has_value() || false == has_metadata_in_zookeeper.value()))
        throw Exception(
            ErrorCodes::TABLE_IS_READ_ONLY,
            "Table is in readonly mode since table metadata was not found in zookeeper: replica_path={}",
            replica_path);

    stopDelayingMergesAfterStartup();

    const auto storage_settings_ptr = getSettings();
    const Settings & query_settings = local_context->getSettingsRef();

    return std::make_shared<ReplicatedMergeTreeSink>(
        /* async_insert */ async_insert,
        *this,
        metadata_snapshot,
        query_settings[Setting::insert_quorum].valueOr(0),
        query_settings[Setting::insert_quorum_timeout].totalMilliseconds(),
        query_settings[Setting::max_partitions_per_insert_block],
        query_settings[Setting::insert_quorum_parallel],
        query_settings[Setting::insert_quorum].is_auto,
        local_context);
}


bool StorageReplicatedMergeTree::optimize(
    const ASTPtr &,
    const StorageMetadataPtr &,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::optimize");
    /// NOTE: exclusive lock cannot be used here, since this may lead to deadlock (see comments below),
    /// but it should be safe to use non-exclusive to avoid dropping parts that may be required for processing queue.
    auto table_lock = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    assertNotReadonly();
    stopDelayingMergesAfterStartup();

    if (!is_leader)
        throw Exception(ErrorCodes::NOT_A_LEADER, "OPTIMIZE cannot be done on this replica because it is not a leader");

    const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
    auto projections_metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    if (deduplicate && projections_metadata_snapshot->hasProjections()
        && (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
                    "Please drop all projections manually before running the query, "
                    "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
                    getStorageID().getTableName());

    if (cleanup)
    {
        if (!(*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");
        LOG_DEBUG(log, "Cleanup the ReplicatedMergeTree.");
    }

    auto handle_noop = [&]<typename... Args>(FormatStringHelper<Args...> fmt_string, Args && ...args)
    {
        PreformattedMessage message = fmt_string.format(std::forward<Args>(args)...);
        LOG_DEBUG(log, message);
        if (query_context->getSettingsRef()[Setting::optimize_throw_if_noop])
            throw Exception(std::move(message), ErrorCodes::CANNOT_ASSIGN_OPTIMIZE);
        return false;
    };

    auto zookeeper = getZooKeeperAndAssertNotReadonly();
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    std::vector<ReplicatedMergeTreeLogEntryData> merge_entries;

    auto try_assign_merge = [&](const String & partition_id) -> bool
    {
        constexpr size_t max_retries = 10;
        size_t try_no = 0;
        for (; try_no < max_retries; ++try_no)
        {
            /// We must select parts for merge under merge_selecting_mutex because other threads
            /// (merge_selecting_thread or OPTIMIZE queries) could assign new merges.
            std::lock_guard merge_selecting_lock(merge_selecting_mutex);
            PartitionIdsHint partition_ids_hint;
            if (partition_id.empty())
            {
                partition_ids_hint = getAllPartitionIds();
            }
            else
            {
                auto parts_lock = readLockParts();
                if (!getAnyPartInPartition(partition_id, parts_lock))
                    handle_noop("Cannot select parts for optimization: there are no parts in partition {}", partition_id);
                partition_ids_hint.insert(partition_id);
            }

            auto merge_predicate = queue.getMergePredicate(zookeeper, std::move(partition_ids_hint));
            auto parts_collector = std::make_shared<ReplicatedMergeTreePartsCollector>(*this, merge_predicate);

            const auto select_merge = [&]() -> std::expected<MergeSelectorChoices, SelectMergeFailure>
            {
                if (partition_id.empty())
                {
                    /// Same limit the queue re-derives in shouldExecuteLogEntry: seeding the selector
                    /// from the raw setting would enqueue an entry that is then postponed forever.
                    UInt64 max_source_parts_bytes_for_merge = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);

                    /// Zero means that no merge can be executed right now (same check as in StorageMergeTree):
                    /// selecting parts anyway would enqueue an entry that the queue postpones forever.
                    if (max_source_parts_bytes_for_merge == 0)
                        return std::unexpected(SelectMergeFailure{
                            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                            .explanation = PreformattedMessage::create("Current value of max_source_parts_bytes is zero"),
                        });

                    UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(*this);
                    size_t max_parts_to_merge_for_memory = CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(*this);

                    return merger_mutator.selectPartsToMerge(
                        parts_collector,
                        merge_predicate,
                        MergeSelectorApplier(
                            /*merge_constraints=*/{{max_source_parts_bytes_for_merge, max_result_part_rows, max_parts_to_merge_for_memory}},
                            /*merge_with_ttl_allowed=*/false,
                            /*aggressive=*/true,
                            /*range_filter_=*/nullptr,
                            /*storage_id_=*/getStorageID()
                        ),
                        /*partitions_hint=*/std::nullopt);
                }
                else
                {
                    return merger_mutator.selectAllPartsToMergeWithinPartition(
                        metadata_snapshot,
                        parts_collector,
                        merge_predicate,
                        partition_id,
                        final,
                        query_context->getSettingsRef()[Setting::optimize_skip_merged_partitions]);
                }
            };

            const auto construct_future_part = [&](MergeSelectorChoices choices) -> std::expected<FutureMergedMutatedPartPtr, SelectMergeFailure>
            {
                chassert(choices.size() == 1);
                MergeSelectorChoice choice = std::move(choices[0]);

                auto constructed_part = constructFuturePart(*this, choice, {MergeTreeDataPartState::Active});
                if (!constructed_part)
                    return std::unexpected(SelectMergeFailure{
                        .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                        .explanation = PreformattedMessage::create("Can't construct future part from source parts ({}). Probably there was a drop part/partition user query.", constructed_part.error().text),
                    });

                auto future_part = std::move(*constructed_part);
                if ((*storage_settings.get())[MergeTreeSetting::assign_part_uuids])
                    future_part->uuid = UUIDHelpers::generateV4();

                return future_part;
            };

            auto select_merge_result = select_merge().and_then(construct_future_part);

            if (!select_merge_result.has_value())
            {
                auto error = std::move(select_merge_result.error());

                /// If there is nothing to merge then we treat this merge as successful (needed for optimize final optimization)
                if (error.reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
                    return false;

                if (try_no + 1 < max_retries)
                {
                    /// Here we trying to have a similar behaviour to ordinary MergeTree: if some merges are already in progress - let's wait for them to finish.
                    /// This way `optimize final` won't just silently be a noop (if also `optimize_throw_if_noop=false`), but will wait for the active merges and repeat an attempt to schedule final merge.
                    /// This guarantees are enough for tests, because there we have full control over insertions.
                    const auto wait_timeout = query_context->getSettingsRef()[Setting::receive_timeout].totalMilliseconds() / max_retries;
                    /// DEFAULT (and not LIGHTWEIGHT) because merges are not condidered lightweight; empty `source_replicas` means "all replicas"
                    waitForProcessingQueue(wait_timeout, SyncReplicaMode::DEFAULT, {});
                    continue;
                }

                if (!partition_id.empty())
                    error.explanation.text += fmt::format(" (in partition {})", partition_id);

                return handle_noop("Cannot select parts for optimization: {}", error.explanation.text);
            }

            ReplicatedMergeTreeLogEntryData merge_entry;
            /// A non-empty partition_id means the parts came from selectAllPartsToMergeWithinPartition,
            /// i.e. this is an OPTIMIZE ... FINAL / OPTIMIZE ... PARTITION entry: those bypass
            /// min_unreserved_disk_space_for_merge when selecting parts, so the queue must not re-apply
            /// the headroom, or the entry is postponed forever (see #80006). The empty-partition
            /// (plain OPTIMIZE) path selected parts under the headroom-respecting limit instead.
            /// With the setting disabled there is no headroom to bypass, and the bit stays off the
            /// wire so mixed-version rolling upgrades keep parsing OPTIMIZE entries.
            const bool bypass_min_unreserved_space = !partition_id.empty()
                && (*getSettings())[MergeTreeSetting::min_unreserved_disk_space_for_merge] > 0;
            CreateMergeEntryResult create_result = createLogEntryToMergeParts(
                zookeeper,
                select_merge_result.value()->parts,
                select_merge_result.value()->patch_parts,
                select_merge_result.value()->name,
                select_merge_result.value()->uuid,
                select_merge_result.value()->part_format,
                deduplicate,
                deduplicate_by_columns,
                cleanup,
                bypass_min_unreserved_space,
                &merge_entry,
                merge_predicate->getVersion(),
                select_merge_result.value()->merge_type);

            if (create_result == CreateMergeEntryResult::MissingPart)
            {
                static constexpr const char * message_fmt = "Can't create merge queue node in ZooKeeper, because some parts are missing";
                return handle_noop(message_fmt);
            }

            if (create_result == CreateMergeEntryResult::LogUpdated)
                continue;

            merge_entries.push_back(std::move(merge_entry));
            return true;
        }

        chassert(try_no == max_retries);
        static constexpr const char * message_fmt = "Can't create merge queue node in ZooKeeper, because log was updated in every of {} tries";
        return handle_noop(message_fmt, try_no);
    };

    bool assigned = false;
    if (!partition && final)
    {
        if (cleanup && this->merging_params.mode != MergingParams::Mode::Replacing)
        {
            constexpr const char * message = "Cannot OPTIMIZE with CLEANUP table: {}";
            String disable_reason = "only ReplacingMergeTree can be CLEANUP";
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, disable_reason);
        }

        DataPartsVector data_parts = getVisibleDataPartsVector(query_context);
        std::unordered_set<String> partition_ids;

        for (const DataPartPtr & part : data_parts)
            partition_ids.emplace(part->info.getPartitionId());

        for (const String & partition_id : partition_ids)
        {
            assigned = try_assign_merge(partition_id);
            if (!assigned)
                break;
        }
    }
    else
    {
        String partition_id;
        if (partition)
            partition_id = getPartitionIDFromQuery(partition, query_context);
        assigned = try_assign_merge(partition_id);
    }

    table_lock.reset();

    WatchEventByPath watch_events;
    for (auto & merge_entry : merge_entries)
        waitForLogEntryToBeProcessedIfNecessary(merge_entry, query_context, watch_events);

    return assigned;
}

bool StorageReplicatedMergeTree::executeMetadataAlter(const StorageReplicatedMergeTree::LogEntry & entry)
{
    auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
    if (entry.alter_version < current_metadata->getMetadataVersion())
    {
        /// TODO Can we replace it with LOGICAL_ERROR?
        /// As for now, it may rarely happen due to reordering of ALTER_METADATA entries in the queue of
        /// non-initial replica and also may happen after stale replica recovery.
        LOG_WARNING(log, "Attempt to update metadata of version {} "
                         "to older version {} when processing log entry {}: {}",
                         current_metadata->getMetadataVersion(), entry.alter_version, entry.znode_name, entry.toString());
        return true;
    }

    auto zookeeper = getZooKeeper();

    auto columns_from_entry = ColumnsDescription::parse(entry.columns_str);
    auto metadata_from_entry = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        entry.metadata_str, columns_from_entry,
        current_metadata->add_minmax_index_for_numeric_columns,
        current_metadata->add_minmax_index_for_string_columns,
        getContext());

    MergeTreeData::DataParts parts;

    /// If metadata nodes have changed, we will update table structure locally.
    Coordination::Requests requests;
    requests.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replica_path, "columns"), entry.columns_str, -1));
    requests.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replica_path, "metadata"), entry.metadata_str, -1));
    requests.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replica_path, "metadata_version"), std::to_string(entry.alter_version), -1));

    {
        /// Acquire the DDLGuard and locks before writing to ZooKeeper so the per-replica metadata nodes
        /// and setTableStructure apply together. On contention, shutdown or timeout return without
        /// touching ZooKeeper: the entry stays in the queue and is retried without recording an exception.
        auto background_ddl_guard = DatabaseCatalog::instance().tryGetDDLGuardForStorage(
            shared_from_this(),
            (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations],
            [this] { return !shutdown_called && !partial_shutdown_called; });
        if (!background_ddl_guard)
        {
            LOG_INFO(log, "Cannot acquire the DDL guard to apply metadata alter version {}, will retry", entry.alter_version);
            return false;
        }
        auto table_lock_holder = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
        auto alter_lock_holder = lockForAlter((*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

        /// Refresh table_id: a rename could have slipped in while we were waiting for the guard.
        auto table_id = getStorageID();
        auto alter_context = getContext();

        auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
        bool is_in_replicated_database = database->getEngineName() == "Replicated";

        if (is_in_replicated_database)
        {
            auto mutable_alter_context = Context::createCopy(getContext());
            const auto * replicated = dynamic_cast<const DatabaseReplicated *>(database.get());
            mutable_alter_context->makeQueryContext();
            auto alter_txn = std::make_shared<ZooKeeperMetadataTransaction>(zookeeper, replicated->getZooKeeperPath(),
                                                                           /* is_initial_query */ false, /* task_zk_path */ "");
            mutable_alter_context->initZooKeeperMetadataTransaction(alter_txn);
            alter_context = mutable_alter_context;

            for (auto & op : requests)
                alter_txn->addOp(std::move(op));
            requests.clear();
            /// Requests will be executed by database in setTableStructure
        }
        else
        {
            zookeeper->multi(requests, /* check_session_valid */ true);
        }

        LOG_INFO(log, "Metadata changed in ZooKeeper. Applying changes locally.");

        const auto table_metadata = ReplicatedMergeTreeTableMetadata(*this, current_metadata);
        auto metadata_diff = table_metadata.checkAndFindDiff(metadata_from_entry, current_metadata->columns, current_metadata->virtuals, getStorageID().getNameForLogs(), getContext());
        setTableStructure(table_id, alter_context, std::move(columns_from_entry), metadata_diff, entry.alter_version);

        auto applied_metadata_snapshot = getInMemoryMetadataPtr(getContext(), true);
        LOG_INFO(log, "Applied changes to the metadata of the table. Current metadata version: {}", applied_metadata_snapshot->getMetadataVersion());
    }

    return true;
}


PartitionBlockNumbersHolder StorageReplicatedMergeTree::allocateBlockNumbersInAffectedPartitions(
    const MutationCommands & commands,
    CommittingBlock::Op op,
    ContextPtr query_context,
    const zkutil::ZooKeeperPtr & zookeeper) const
{
    auto block_data = serializeCommittingBlockOpToString(op);

    /// Widening with ZK-only partitions is needed when any command uses
    /// predicate pruning (no explicit IN PARTITION). The pruner only sees local
    /// parts and may miss partitions that exist in ZK but haven't been fetched
    /// to this replica yet. For explicit IN PARTITION the target set is exact.
    bool has_pruned_commands = std::any_of(commands.begin(), commands.end(),
        [](const MutationCommand & cmd)
        {
            auto alter = cmd.ast();
            return alter && !alter->partition && !alter->partitions && alter->predicate;
        });

    /// An ALTER mutation is interpreted asynchronously in a context derived from the background
    /// context, while a lightweight update interprets its commands in the foreground with the
    /// submitting context. The pruning analysis must run in the matching context.
    const bool commands_run_in_background = (op == CommittingBlock::Op::Mutation);

    /// The pruned set must be recomputed on every retry: a `ZBADVERSION` means the partition
    /// list changed concurrently, and only re-running the pruning lets the new partition be
    /// analyzed properly (the widening below would include it wholesale, even when the
    /// predicate does not match it).
    while (true)
    {
        /// Test-only pause before the pruning analysis, to let a test create a new partition
        /// that the analysis must then observe.
        FailPointInjection::pauseFailPoint(FailPoints::rmt_mutation_prune_pause_before_analysis);

        /// The set of partitions the pruning analysis has actually seen, from the very parts
        /// snapshot it iterated. The ZK widening below must compare against this set and not
        /// against a separately read local partition list: any other snapshot is taken at a
        /// different time, and a partition created by a same-replica insert in between would
        /// either be re-added after the pruner already analyzed and ruled it out (snapshot too
        /// old), or be skipped although the pruner never saw it (snapshot too new; such a
        /// partition is already local and already visible to `getChildren`, so neither the
        /// widening nor the version check would catch it).
        std::unordered_set<String> analyzed_partition_ids;

        const auto mutation_affected_partition_ids = getPartitionIdsAffectedByCommands(
            commands, query_context, commands_run_in_background, has_pruned_commands ? &analyzed_partition_ids : nullptr);
        if (!mutation_affected_partition_ids.has_value())
            break;

        /// Test-only pause between the pruning analysis and reading the partition list from
        /// ZooKeeper, to let a test create a new matching partition concurrently.
        FailPointInjection::pauseFailPoint(FailPoints::rmt_mutation_prune_pause_before_zk_partition_list);

        Coordination::Stat block_numbers_stat;
        Strings zk_partitions = zookeeper->getChildren(
            zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"), &block_numbers_stat);

        auto affected = *mutation_affected_partition_ids;

        if (has_pruned_commands)
        {
            for (const auto & zk_partition : zk_partitions)
            {
                if (zk_partition.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
                    continue;

                if (!analyzed_partition_ids.contains(zk_partition))
                    affected.insert(zk_partition);
            }
        }

        /// An empty affected set does not let us skip the work for predicate-pruned commands.
        /// The set was derived from the partition list observed at `block_numbers_stat.version`,
        /// and the predicate may match a partition that does not exist yet. A concurrent insert
        /// can create such a partition after `getChildren` but before the mutation entry is
        /// written; if we returned here, the mutation would be stored with an empty
        /// `block_numbers` map and that partition would escape it entirely. Instead, still run
        /// the version-checked (empty) lock/`check` path below: if a new partition appeared, the
        /// `check` fails with `ZBADVERSION`, we retry, recompute the set, and pick it up. This
        /// matches the behavior of the all-partitions path, which also runs the `check` for an
        /// empty partition list. For explicit `IN PARTITION` (no version check) an empty target
        /// set genuinely affects nothing, so we can return early.
        if (affected.empty() && !has_pruned_commands)
            return {};

        /// Test-only pause between computing the pruned partition set and locking it,
        /// to let a test create a new matching partition concurrently.
        FailPointInjection::pauseFailPoint(FailPoints::rmt_mutation_prune_pause_before_block_allocation);

        try
        {
            /// Lock only the specific affected partitions instead of all partitions.
            /// For predicate-pruned commands pass the block_numbers version to detect new
            /// partitions appearing concurrently (the pruned set was derived from the observed
            /// partition list). For explicit IN PARTITION the target set is exact and does not
            /// depend on the partition list, so no version check is needed.
            EphemeralLocksInPartitions lock_holder(
                zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"),
                "block-",
                zkutil::joinZooKeeperPath(zookeeper_path, "temp"),
                block_data,
                *zookeeper,
                affected,
                zkutil::joinZooKeeperPath(replica_path, "host"),
                has_pruned_commands ? std::optional<int32_t>(block_numbers_stat.version) : std::nullopt);

            PartitionBlockNumbersHolder::BlockNumbersType block_numbers;
            for (const auto & lock : lock_holder.getLocks())
            {
                block_numbers[lock.partition_id] = lock.number;
                LOG_TRACE(log, "Allocated block number {} in partition {}", lock.number, lock.partition_id);
            }

            return {std::move(block_numbers), std::move(lock_holder)};
        }
        catch (const Coordination::Exception & e)
        {
            if (e.code == Coordination::Error::ZBADVERSION)
            {
                LOG_TRACE(log, "A new partition appeared while allocating block numbers for pruned mutation. Retry.");
                continue;
            }
            throw;
        }
    }

    /// All partitions affected - lock everything.
    EphemeralLocksInPartitions lock_holder(
        zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"),
        "block-",
        zkutil::joinZooKeeperPath(zookeeper_path, "temp"),
        block_data,
        *zookeeper);

    PartitionBlockNumbersHolder::BlockNumbersType block_numbers;
    for (const auto & lock : lock_holder.getLocks())
    {
        if (lock.partition_id.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
            continue;

        block_numbers[lock.partition_id] = lock.number;
        LOG_TRACE(log, "Allocated block number {} in partition {}", lock.number, lock.partition_id);
    }

    return {std::move(block_numbers), std::move(lock_holder)};
}


void StorageReplicatedMergeTree::alter(
    const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::alter");
    assertNotReadonly();

    auto table_id = getStorageID();
    const auto & query_settings = query_context->getSettingsRef();

    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    StorageInMemoryMetadata future_metadata = *metadata_snapshot;
    /// Snapshot the sorting key before applying commands, to compare with the resolved future one.
    KeyDescription old_sorting_key = future_metadata.sorting_key;

    removeImplicitStatistics(future_metadata.columns);
    auto old_settings = getSettings();
    auto settings_defaults = getDefaultSettings();
    commands.apply(
        future_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets], settings_defaults.get());

    auto [auto_statistics_types, statistics_changed] = getNewImplicitStatisticsTypes(future_metadata, *old_settings);
    addImplicitStatistics(future_metadata.columns, auto_statistics_types);

    /** Reject turning `table_readonly` on in any incoming `ALTER`, not only in a pure settings alter:
      * a mixed `ALTER TABLE ... MODIFY COLUMN ..., MODIFY SETTING table_readonly = 1` would otherwise
      * bypass the `isSettingsAlter()` branch and apply the unsupported setting via the metadata path.
      * Turning it off is what the setting's documentation promises can always be done, and it is the
      * way out for a table whose metadata carries it - refusing that left such a table stuck.
      * A reset (`RESET SETTING table_readonly`, or its `MODIFY SETTING table_readonly = DEFAULT` spelling)
      * falls back to the server default, which the `merge_tree` / `replicated_merge_tree` config sections
      * can set, so it is judged by the value it resets to.
      */
    for (const auto & command : commands)
    {
        bool turns_readonly_on = false;
        if (command.type == AlterCommand::MODIFY_SETTING)
        {
            const Field * readonly_setting = command.settings_changes.tryGet("table_readonly");
            turns_readonly_on = readonly_setting && SettingFieldBool{*readonly_setting}.value;
        }
        else if (command.type == AlterCommand::RESET_SETTING && command.settings_resets.contains("table_readonly"))
        {
            turns_readonly_on = (*settings_defaults)[MergeTreeSetting::table_readonly];
        }

        if (turns_readonly_on)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The `table_readonly` setting is not supported for ReplicatedMergeTree");
    }

    /// Check that the resulting metadata does not exceed max_query_size before mutating any in-memory state.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, future_metadata, query_context);

    if (commands.isSettingsAlter())
    {
        /// We don't replicate storage_settings_ptr ALTER. It's local operation.
        /// Also we don't upgrade alter lock to table structure lock.
        merge_strategy_picker.refreshState();
        auto old_metadata = getInMemoryMetadataPtr(query_context, true);
        changeSettings(future_metadata.getSettingsChanges(), table_lock_holder);

        if (statistics_changed)
        {
            /// Route the long-lived metadata snapshot clone into the dedicated MergeTree arena.
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(future_metadata);
        }

        try
        {
            /// Safe because the early max_query_size check already passed.
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/true);
        }
        catch (...)
        {
            /// Revert in-memory so system.* doesn't diverge from SHOW CREATE TABLE.
            changeSettings(old_metadata->getSettingsChanges(), table_lock_holder);
            if (statistics_changed)
                setInMemoryMetadata(*old_metadata);
            throw;
        }
        return;
    }

    if (commands.isCommentAlter())
    {
        auto old_metadata = getInMemoryMetadataPtr(query_context, true);
        {
            /// Route the long-lived metadata snapshot clone into the dedicated MergeTree arena.
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(future_metadata);
        }

        try
        {
            /// Safe because the early max_query_size check already passed.
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/true);
        }
        catch (...)
        {
            setInMemoryMetadata(*old_metadata);
            throw;
        }
        return;
    }

    /// A batch that mixes settings and comments (e.g. MODIFY SETTING ..., MODIFY COMMENT ...)
    /// matches neither single-type predicate above. Apply it locally like both of them combined
    /// instead of writing a replicated log entry, so it stays consistent with the DDLWorker
    /// routing (ASTAlterQuery::isSettingsOrCommentAlter) that sends it to every replica.
    if (commands.areNonReplicatedAlterCommands())
    {
        merge_strategy_picker.refreshState();
        auto old_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/true);
        changeSettings(future_metadata.getSettingsChanges(), table_lock_holder);

        /// changeSettings is the sole writer of the setting-derived escape fields and has
        /// already committed them; carry them into future_metadata so the comment commit
        /// below does not revert the index filename policy (commands.apply never sets them).
        auto committed_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/true);
        future_metadata.escape_index_filenames = committed_metadata->escape_index_filenames;
        for (auto & index : future_metadata.secondary_indices)
            index.escape_filenames = committed_metadata->escape_index_filenames;

        {
            /// Route the long-lived metadata snapshot clone into the dedicated MergeTree arena.
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(future_metadata);
        }

        try
        {
            /// Safe because the early max_query_size check already passed.
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, future_metadata, /*validate_new_create_query=*/true);
        }
        catch (...)
        {
            /// Revert in-memory so system.* doesn't diverge from SHOW CREATE TABLE.
            changeSettings(old_metadata->getSettingsChanges(), table_lock_holder);
            setInMemoryMetadata(*old_metadata);
            throw;
        }
        return;
    }

    /// Only re-verify the sorting key on ALTERs that can actually change it (see StorageMergeTree::alter).
    if (!query_settings[Setting::allow_suspicious_primary_key]
        && MergeTreeData::sortingKeyChanged(old_sorting_key, future_metadata.sorting_key))
    {
        MergeTreeData::verifySortingKey(future_metadata.sorting_key);
    }

    /// The definitions below are written into Keeper and compared with what the other replicas have
    /// written, so their text must not depend on the parentheses the user has written around them.
    auto ast_to_str = [](ASTPtr query) -> String
    {
        if (!query)
            return "";
        return query->formatIgnoringRedundantParentheses();
    };

    const auto zookeeper = getZooKeeperAndAssertNotReadonly();

    std::optional<ReplicatedMergeTreeLogEntryData> alter_entry;
    std::optional<String> mutation_znode;

    while (true)
    {
        if (shutdown_called || partial_shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot assign alter because shutdown called");

        bool pulled_queue = false;
        std::optional<int32_t> maybe_mutations_version_after_logs_pull;
        std::map<std::string, MutationCommands> unfinished_mutations;
        for (const auto & command : commands)
        {
            const bool can_change_mutation_reads = command.type == AlterCommand::ADD_COLUMN
                || command.type == AlterCommand::MODIFY_COLUMN || command.type == AlterCommand::MODIFY_TTL
                || command.type == AlterCommand::ADD_INDEX || command.type == AlterCommand::ADD_PROJECTION;
            if (command.isDropOrRename() || can_change_mutation_reads)
            {
                if (shutdown_called || partial_shutdown_called)
                    throw Exception(ErrorCodes::ABORTED, "Cannot assign alter because shutdown called");

                if (!pulled_queue)
                {
                    auto [_, mutations_version] = queue.pullLogsToQueue(zookeeper, {}, ReplicatedMergeTreeQueue::SYNC);
                    maybe_mutations_version_after_logs_pull.emplace(mutations_version);
                    unfinished_mutations = getUnfinishedMutationCommands();
                    pulled_queue = true;
                }

                if (command.isDropOrRename())
                    checkDropOrRenameCommandDoesntAffectInProgressMutations(command, unfinished_mutations, query_context);
            }
        }

        if (pulled_queue)
            checkAlterDoesntReorderInProgressMutationReads(commands, unfinished_mutations, *metadata_snapshot, future_metadata, query_context);

        /// Clear nodes from previous iteration
        alter_entry.emplace();
        mutation_znode.reset();

        auto current_metadata = getInMemoryMetadataPtr(query_context, false);

        ReplicatedMergeTreeTableMetadata future_metadata_in_zk(*this, current_metadata);
        if (ast_to_str(future_metadata.sorting_key.definition_ast) != ast_to_str(current_metadata->sorting_key.definition_ast))
        {
            /// We serialize definition_ast as list, because code which apply ALTER (setTableStructure) expect serialized non empty expression
            /// list here and we cannot change this representation for compatibility. Also we have preparsed AST `sorting_key.expression_list_ast`
            /// in KeyDescription, but it contain version column for VersionedCollapsingMergeTree, which shouldn't be defined as a part of key definition AST.
            /// So the best compatible way is just to convert definition_ast to list and serialize it. In all other places key.expression_list_ast should be used.
            future_metadata_in_zk.sorting_key = ast_to_str(extractKeyExpressionList(future_metadata.sorting_key.definition_ast));
        }

        if (ast_to_str(future_metadata.sampling_key.definition_ast) != ast_to_str(current_metadata->sampling_key.definition_ast))
            future_metadata_in_zk.sampling_expression = ast_to_str(extractKeyExpressionList(future_metadata.sampling_key.definition_ast));

        if (ast_to_str(future_metadata.partition_key.definition_ast) != ast_to_str(current_metadata->partition_key.definition_ast))
            future_metadata_in_zk.partition_key = ast_to_str(extractKeyExpressionList(future_metadata.partition_key.definition_ast));

        if (ast_to_str(future_metadata.table_ttl.definition_ast) != ast_to_str(current_metadata->table_ttl.definition_ast))
        {
            if (future_metadata.table_ttl.definition_ast)
                future_metadata_in_zk.ttl_table = ast_to_str(future_metadata.table_ttl.definition_ast);
            else /// TTL was removed
                future_metadata_in_zk.ttl_table = "";
        }

        String new_indices_str = future_metadata.secondary_indices.explicitToString();
        if (new_indices_str != current_metadata->secondary_indices.explicitToString())
            future_metadata_in_zk.skip_indices = new_indices_str;

        String new_projections_str = future_metadata.projections.toString();
        if (new_projections_str != current_metadata->projections.toString())
            future_metadata_in_zk.projections = new_projections_str;

        String new_constraints_str = future_metadata.constraints.toString();
        if (new_constraints_str != current_metadata->constraints.toString())
            future_metadata_in_zk.constraints = new_constraints_str;

        Coordination::Requests ops;
        size_t alter_path_idx = std::numeric_limits<size_t>::max();
        size_t mutation_path_idx = std::numeric_limits<size_t>::max();

        String new_metadata_str = future_metadata_in_zk.toString();
        ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), new_metadata_str, current_metadata->getMetadataVersion()));

        String new_columns_str = future_metadata.columns.toString(true);
        ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "columns"), new_columns_str, -1));

        auto maybe_mutation_commands
            = commands.getMutationCommands(*current_metadata, query_settings[Setting::materialize_ttl_after_modify], query_context, /*with_alters*/ false, (*old_settings)[MergeTreeSetting::share_nested_offsets]);

        /// A mutation generated by the schema change (e.g. `MODIFY COLUMN` changing the type of a column a projection
        /// is sorted by) may rebuild projections, so it must not rebuild a projection that reads a virtual column
        /// whose value may differ between replicas. Checked before any local state is changed, against the metadata
        /// the mutation will be executed with: it includes the projections added by the same `ALTER` and excludes
        /// the dropped ones.
        if (!maybe_mutation_commands.empty() && !query_settings[Setting::allow_nondeterministic_mutations])
        {
            if (auto virtual_column_name = MutationsInterpreter::findNonDeterministicVirtualColumn(
                    shared_from_this(), maybe_mutation_commands, query_context, std::make_shared<StorageInMemoryMetadata>(future_metadata)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The source storage is replicated so ALTER statements that rebuild data must use only deterministic expressions. "
                    "Virtual column '{}', read by a projection the ALTER may rebuild, is non-deterministic: "
                    "its value may differ between replicas, see allow_nondeterministic_mutations setting", *virtual_column_name);
        }

        bool settings_are_changed = (ast_to_str(current_metadata->getSettingsChanges()) != ast_to_str(future_metadata.getSettingsChanges()));
        bool comment_is_changed = (current_metadata->comment != future_metadata.comment);

        if (settings_are_changed || comment_is_changed)
        {
            StorageInMemoryMetadata metadata_copy = *current_metadata;

            if (settings_are_changed)
                metadata_copy.setSettingsChanges(future_metadata.getSettingsChanges());
            if (comment_is_changed)
                metadata_copy.setComment(future_metadata.comment);

            /// metadata_copy keeps the current columns and only applies the local setting/comment change,
            /// so it can be larger than future_metadata (e.g. a mixed DROP COLUMN + MODIFY COMMENT shrinks
            /// future_metadata while metadata_copy grows). Check its size before mutating any in-memory state.
            checkMetadataDoesNotExceedMaxQuerySize(table_id, metadata_copy, query_context);

            /// Just change settings
            if (settings_are_changed)
                changeSettings(metadata_copy.getSettingsChanges(), table_lock_holder);

            /// The comment is not replicated as of today, but we can implement it later.
            if (comment_is_changed)
            {
                /// Route the long-lived metadata snapshot clone into the dedicated MergeTree arena.
                ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
                setInMemoryMetadata(metadata_copy);
            }

            try
            {
                DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(query_context, table_id, metadata_copy, /*validate_new_create_query=*/true);
            }
            catch (...)
            {
                /// Revert in-memory so system.* doesn't diverge from SHOW CREATE TABLE.
                if (settings_are_changed)
                    changeSettings(current_metadata->getSettingsChanges(), table_lock_holder);
                if (comment_is_changed)
                    setInMemoryMetadata(*current_metadata);
                throw;
            }
        }

        /// We can be sure, that in case of successful commit in zookeeper our
        /// version will increments by 1. Because we update with version check.
        int new_metadata_version = current_metadata->getMetadataVersion() + 1;

        alter_entry->type = LogEntry::ALTER_METADATA;
        alter_entry->source_replica = replica_name;
        alter_entry->metadata_str = new_metadata_str;
        alter_entry->columns_str = new_columns_str;
        alter_entry->alter_version = new_metadata_version;
        alter_entry->create_time = time(nullptr);

        bool have_mutation = !maybe_mutation_commands.empty();
        alter_entry->have_mutation = have_mutation;

        alter_path_idx = ops.size();
        ops.emplace_back(zkutil::makeCreateRequest(
            zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), alter_entry->toString(), zkutil::CreateMode::PersistentSequential));

        PartitionBlockNumbersHolder partition_block_numbers_holder;
        ReplicatedMergeTreeMutationEntry mutation_entry;
        if (have_mutation)
        {
            stopDelayingMergesAfterStartup();
            delayMutationOrThrowIfNeeded(&partial_shutdown_event, query_context);
            const String mutations_path(zkutil::joinZooKeeperPath(zookeeper_path, "mutations"));

            mutation_entry.alter_version = new_metadata_version;
            mutation_entry.source_replica = replica_name;
            mutation_entry.commands = std::move(maybe_mutation_commands);
            /// Pin the partitions of the scoped commands as `ID '...'` before the entry is written, see `mutate`.
            resolvePartitionIdsOfScopedCommands(mutation_entry.commands, query_context);

            int32_t mutations_version = 0;
            if (maybe_mutations_version_after_logs_pull.has_value())
            {
                mutations_version = *maybe_mutations_version_after_logs_pull;
            }
            else
            {
                Coordination::Stat mutations_stat;
                zookeeper->get(mutations_path, &mutations_stat);
                mutations_version = mutations_stat.version;
            }


            partition_block_numbers_holder =
                allocateBlockNumbersInAffectedPartitions(mutation_entry.commands, CommittingBlock::Op::Mutation, query_context, zookeeper);

            mutation_entry.block_numbers = partition_block_numbers_holder.getBlockNumbers();
            mutation_entry.create_time = time(nullptr);

            ops.emplace_back(zkutil::makeSetRequest(mutations_path, String(), mutations_version));
            mutation_path_idx = ops.size();
            ops.emplace_back(
                zkutil::makeCreateRequest(mutations_path + "/", mutation_entry.toString(), zkutil::CreateMode::PersistentSequential));
        }

        if (auto txn = query_context->getZooKeeperMetadataTransaction())
        {
            /// It would be better to clone ops instead of moving, so we could retry on ZBADVERSION,
            /// but clone is not implemented for Coordination::Request.
            txn->moveOpsTo(ops);
            /// NOTE: IDatabase::alterTable(...) is called when executing ALTER_METADATA queue entry without query context,
            /// so we have to update metadata of DatabaseReplicated here.
            String metadata_zk_path = zkutil::joinZooKeeperPath(txn->getDatabaseZooKeeperPath(), "metadata", escapeForFileName(table_id.table_name));
            auto ast = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, query_context);
            applyMetadataChangesToCreateQuery(ast, future_metadata, query_context);
            ops.emplace_back(zkutil::makeSetRequest(metadata_zk_path, getObjectDefinitionFromCreateQuery(ast), -1));
        }

        Coordination::Responses results;
        Coordination::Error rc = zookeeper->tryMulti(ops, results);

        /// For the sake of consistency with mechanics of concurrent background process of assigning parts merge tasks
        /// this placeholder must be held up until the moment of committing into ZK of the mutation entry
        /// See ReplicatedMergeTreeMergePredicate::canMergeTwoParts() method
        partition_block_numbers_holder.reset();

        if (rc == Coordination::Error::ZOK)
        {
            if (have_mutation)
            {
                /// ALTER_METADATA record in replication /log
                String alter_path = dynamic_cast<const Coordination::CreateResponse &>(*results[alter_path_idx]).path_created;
                alter_entry->znode_name = alter_path.substr(alter_path.find_last_of('/') + 1);

                /// ReplicatedMergeTreeMutationEntry record in /mutations
                String mutation_path = dynamic_cast<const Coordination::CreateResponse &>(*results[mutation_path_idx]).path_created;
                mutation_znode = mutation_path.substr(mutation_path.find_last_of('/') + 1);
                LOG_DEBUG(log, "Created log entry {} to update table metadata to version {}, created a mutation {} (data versions: {})",
                          alter_entry->znode_name, alter_entry->alter_version, *mutation_znode, mutation_entry.getBlockNumbersForLogs());
            }
            else
            {
                /// ALTER_METADATA record in replication /log
                String alter_path = dynamic_cast<const Coordination::CreateResponse &>(*results[alter_path_idx]).path_created;
                alter_entry->znode_name = alter_path.substr(alter_path.find_last_of('/') + 1);
                LOG_DEBUG(log, "Created log entry {} to update table metadata to version {}",
                          alter_entry->znode_name, alter_entry->alter_version);
            }
            break;
        }
        if (rc == Coordination::Error::ZBADVERSION)
        {
            if (results[0]->error != Coordination::Error::ZOK)
                throw Exception(
                    ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Metadata on replica is not up to date with common metadata in Zookeeper. "
                    "It means that this replica still not applied some of previous alters."
                    " Probably too many alters executing concurrently (highly not recommended). "
                    "You can retry this error");

            /// Cannot retry automatically, because some zookeeper ops were lost on the first attempt. Will retry on DDLWorker-level.
            if (query_context->getZooKeeperMetadataTransaction())
                throw Exception(
                    ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Cannot execute alter, because mutations version was suddenly changed due "
                    "to concurrent alter");

            continue;
        }

        throw Coordination::Exception::fromMessage(rc, "Alter cannot be assigned because of Zookeeper error");
    }

    table_lock_holder.unlock();

    /// ALTER is durable in ZK; further DDL serializes through ZK, so drop the local guard.
    ddl_guard.reset();

    LOG_DEBUG(log, "Updated shared metadata nodes in ZooKeeper. Waiting for replicas to apply changes.");

    WatchEventByPath watch_events;
    waitForLogEntryToBeProcessedIfNecessary(*alter_entry, query_context, watch_events, "Some replicas doesn't finish metadata alter: ");

    if (mutation_znode)
    {
        LOG_DEBUG(log, "Metadata changes applied. Will wait for data changes.");
        merge_selecting_task->schedule();
        waitMutation(*mutation_znode, query_settings[Setting::alter_sync]);
        LOG_DEBUG(log, "Data changes applied.");
    }
}

/// If new version returns ordinary name, else returns part name containing the first and last month of the month
/// NOTE: use it in pair with getFakePartCoveringAllPartsInPartition(...)
String getPartNamePossiblyFake(MergeTreeDataFormatVersion format_version, const MergeTreePartInfo & part_info)
{
    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        /// The date range is all month long.
        const auto & lut = DateLUT::serverTimezoneInstance();
        time_t start_time = lut.YYYYMMDDToDate(parse<UInt32>(part_info.getPartitionId() + "01"));
        DayNum left_date = DayNum(static_cast<DayNum::UnderlyingType>(lut.toDayNum(start_time)));
        DayNum right_date = DayNum(left_date.toUnderType() + lut.daysInMonth(start_time) - 1);
        return part_info.getPartNameV0(left_date, right_date);
    }

    return part_info.getPartNameV1();
}

bool StorageReplicatedMergeTree::getFakePartCoveringAllPartsInPartition(
    const String & partition_id, MergeTreePartInfo & part_info,
    std::optional<EphemeralLockInZooKeeper> & delimiting_block_lock, bool for_replace_range)
{
    delimiting_block_lock = allocateBlockNumber(
        partition_id,
        getZooKeeper(),
        {});
    return getFakePartCoveringAllPartsInPartition(partition_id, part_info, delimiting_block_lock->getNumber(), for_replace_range);
}

bool StorageReplicatedMergeTree::getFakePartCoveringAllPartsInPartition(
    const String & partition_id, MergeTreePartInfo & part_info, Int64 delimiting_block_number, bool for_replace_range)
{
    /// Even if there is no data in the partition, you still need to mark the range for deletion.
    /// - Because before executing DETACH, tasks for downloading parts to this partition can be executed.
    Int64 left = 0;

    /** Let's skip one number in `block_numbers` for the partition being deleted, and we will only delete parts until this number.
      * This prohibits merges of deleted parts with the new inserted
      * Invariant: merges of deleted parts with other parts do not appear in the log.
      * NOTE: If you need to similarly support a `DROP PART` request, you will have to think of some new mechanism for it,
      *     to guarantee this invariant.
      */
    Int64 right = delimiting_block_number;
    /// Make sure we cover all parts in drop range.
    /// There might be parts with mutation version greater than current block number
    /// if some part mutation has been assigned after block number allocation, but before creation of DROP_RANGE entry.
    Int64 mutation_version = MergeTreePartInfo::MAX_BLOCK_NUMBER;

    if (for_replace_range)
    {
        /// NOTE Do not decrement max block number for REPLACE_RANGE, because there are invariants:
        /// - drop range for REPLACE PARTITION must contain at least 2 blocks (1 skipped block and at least 1 real block)
        /// - drop range for MOVE PARTITION/ATTACH PARTITION FROM always contains 1 block

        /// NOTE UINT_MAX was previously used as max level for REPLACE/MOVE PARTITION (it was incorrect)
        part_info = MergeTreePartInfo(partition_id, left, right, MergeTreePartInfo::MAX_LEVEL, mutation_version);
        return right != 0;
    }

    /// Empty partition.
    if (right == 0)
        return false;

    --right;

    /// Artificial high level is chosen, to make this part "covering" all parts inside.
    part_info = MergeTreePartInfo(partition_id, left, right, MergeTreePartInfo::MAX_LEVEL, mutation_version);
    return true;
}

void StorageReplicatedMergeTree::restoreMetadataInZooKeeper(
    const ZooKeeperRetriesInfo & zookeeper_retries_info, bool is_called_during_attach)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::restoreMetadataInZooKeeper");
    LOG_INFO(log, "Restoring replica metadata");

    if (!is_called_during_attach && !initialization_done)
        throw Exception(ErrorCodes::NOT_INITIALIZED, "Table is not initialized yet");

    if (!is_readonly)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replica must be readonly");

    if (getZooKeeper()->exists(replica_path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Replica path is present at {} - nothing to restore. "
                        "If you are sure that metadata is lost and that replica path contains some garbage, "
                        "then use SYSTEM DROP REPLICA query first.", replica_path);

    if (has_metadata_in_zookeeper.has_value() && *has_metadata_in_zookeeper)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Replica has metadata in ZooKeeper: "
                                                   "it's either a bug or it's a result of manual intervention to ZooKeeper");

    if (are_restoring_replica.exchange(true))
        throw Exception(ErrorCodes::CONCURRENT_ACCESS_NOT_SUPPORTED, "Replica restoration in progress");
    SCOPE_EXIT({ are_restoring_replica.store(false); });

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    waitForOutdatedPartsToBeLoaded();
    const DataPartsVector all_parts = getAllDataPartsVector();
    Strings active_parts_names;

    /// Find the max metadata_version across all active parts.
    /// Parts preserve their metadata_version.txt which records the table schema version
    /// at the time they were written. After restoring ZK from scratch, the /metadata
    /// ZNode version starts at 0, but parts may have higher versions from prior ALTERs.
    /// We need to bump the ZK version to match so parts don't appear "from the future".
    int32_t max_parts_metadata_version = 0;

    /// Why all parts (not only Active) are moved to detached/:
    /// After ZK metadata restoration ZK resets sequential counters (including block number counters), so one may
    /// potentially encounter a situation that a part we want to attach already exists.
    for (const auto & part : all_parts)
    {
        if (part->getState() == DataPartState::Active)
        {
            active_parts_names.push_back(part->name);
            max_parts_metadata_version = std::max(max_parts_metadata_version, part->getMetadataVersion());
            forcefullyMovePartToDetachedAndRemoveFromMemory(part);
        }
        else
        {
            /// Non-active (outdated) parts are renamed with the "ignored_" prefix so they
            /// won't be picked up by a subsequent ATTACH PARTITION ALL. These parts are
            /// intermediate merge results that can intersect with each other and with active parts.
            forcefullyMovePartToDetachedAndRemoveFromMemory(part, "ignored");
        }
    }

    LOG_INFO(log, "Moved all parts to detached/");

    /// The parts get new names from the reset block number counters, possibly the names and paths of other parts,
    /// so the caches keyed by them must not serve the data of those parts.
    getContext()->clearCaches();

    const bool is_first_replica = createTableIfNotExists(metadata_snapshot, zookeeper_retries_info);

    LOG_INFO(log, "Created initial ZK nodes, replica is first: {}", is_first_replica);

    if (!is_first_replica)
        createReplica(metadata_snapshot, zookeeper_retries_info);

    createNewZooKeeperNodes(zookeeper_retries_info);
    FailPointInjection::pauseFailPoint(FailPoints::rmt_restore_replica_pause_before_metadata_version_raise);

    /// Bump the /metadata ZNode version to match the max parts metadata version.
    /// The table's in-memory metadata_version is derived from the /metadata ZNode stat.version
    /// during startup. Each SET increments the ZNode version by 1.
    if (max_parts_metadata_version > 0)
    {
        auto zookeeper = getZooKeeper();
        /// Each batch logs an ALTER_METADATA entry of the version it reaches, so a replica that cloned an earlier one catches up.
        Coordination::Stat metadata_stat;
        Coordination::Stat columns_stat;
        String metadata_str = zookeeper->get(zookeeper_path + "/metadata", &metadata_stat);
        String columns_str = zookeeper->get(zookeeper_path + "/columns", &columns_stat);
        while (metadata_stat.version < max_parts_metadata_version)
        {
            const auto target = static_cast<int32_t>(std::min<Int64>(
                max_parts_metadata_version, Int64{metadata_stat.version} + static_cast<Int64>(zkutil::MULTI_BATCH_SIZE)));

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCheckRequest(zookeeper_path + "/columns", columns_stat.version));
            for (int32_t version = metadata_stat.version; version < target; ++version)
                ops.emplace_back(zkutil::makeSetRequest(zookeeper_path + "/metadata", version + 1 == target ? metadata_str : "", version));

            ReplicatedMergeTreeLogEntryData entry;
            entry.type = LogEntry::ALTER_METADATA;
            entry.source_replica = replica_name;
            entry.metadata_str = metadata_str;
            entry.columns_str = columns_str;
            entry.alter_version = target;
            entry.create_time = time(nullptr);
            entry.have_mutation = false;
            ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/log/log-", entry.toString(), zkutil::CreateMode::PersistentSequential));

            Coordination::Responses responses;
            const Coordination::Error code = zookeeper->tryMulti(ops, responses);
            if (code != Coordination::Error::ZOK && code != Coordination::Error::ZBADVERSION)
                zkutil::KeeperMultiException::check(code, ops, responses);

            metadata_str = zookeeper->get(zookeeper_path + "/metadata", &metadata_stat);
            columns_str = zookeeper->get(zookeeper_path + "/columns", &columns_stat);
        }

        LOG_INFO(log, "Raised metadata version to {} to match parts", metadata_stat.version);
    }

    LOG_INFO(log, "Created ZK nodes for table");

    has_metadata_in_zookeeper = true;

    PartitionCommand command;
    command.part = true;
    command.type = PartitionCommand::ATTACH_PARTITION;

    if (is_first_replica)
    {
        for (const auto & part_name : active_parts_names)
        {
            command.partition = make_intrusive<ASTLiteral>(part_name);
            /// These are the table's own active parts, which may keep the function their column had
            /// before an `ALTER` changed it through a plain type.
            attachPartitionImpl(
                command,
                metadata_snapshot,
                getContext(),
                /* allow_attach_while_readonly */ true,
                /* deduplicate_part */ false,
                /* check_simple_aggregate_functions */ false);
        }
    }

    if (!is_called_during_attach)
    {
        /// Attach will continue with its own startup call, so we don't need to call it here
        LOG_INFO(log, "Attached all partitions, starting table");
        startupImpl(/* from_attach_thread */ false, zookeeper_retries_info);
    }
}

void StorageReplicatedMergeTree::dropPartsNoWaitNoThrow(const Strings & part_names)
{
    for (const auto & part_name : part_names)
    {
        assertNotReadonly();
        if (!is_leader)
            throw Exception(ErrorCodes::NOT_A_LEADER, "DROP PART cannot be done on this replica because it is not a leader");

        zkutil::ZooKeeperPtr zookeeper = getZooKeeperAndAssertNotReadonly();
        LogEntry entry;

        dropPartImpl(zookeeper, part_name, entry, /*detach=*/ false, /*throw_if_noop=*/ false);
    }
}

std::vector<MergeTreePartInfo> StorageReplicatedMergeTree::getQueuedPartInfos() const
{
    return queue.getCurrentAndQueuedPartInfos();
}

void StorageReplicatedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::dropPart");
    assertNotReadonly();
    if (!is_leader)
        throw Exception(ErrorCodes::NOT_A_LEADER, "DROP PART cannot be done on this replica because it is not a leader");

    zkutil::ZooKeeperPtr zookeeper = getZooKeeperAndAssertNotReadonly();
    LogEntry entry;

    dropPartImpl(zookeeper, part_name, entry, detach, /*throw_if_noop=*/ true);

    WatchEventByPath watch_events;
    waitForLogEntryToBeProcessedIfNecessary(entry, query_context, watch_events);
}

void StorageReplicatedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::dropPartition");
    assertNotReadonly();
    if (!is_leader)
        throw Exception(ErrorCodes::NOT_A_LEADER, "DROP PARTITION cannot be done on this replica because it is not a leader");

    auto settings = getSettings();

    if (detach
        && (*settings)[MergeTreeSetting::disable_detach_partition_for_zero_copy_replication]
        && (*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        for (const auto & disk : getDisks())
        {
            if (disk->supportZeroCopyReplication())
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "DETACH PARTITION queries are disabled.");
        }
    }

    zkutil::ZooKeeperPtr zookeeper = getZooKeeperAndAssertNotReadonly();
    const auto * partition_ast = partition->as<ASTPartition>();

    std::vector<std::string> partitions;
    if (partition_ast && partition_ast->all)
        partitions = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"));
    else
        partitions = {getPartitionIDFromQuery(partition, query_context)};

    dropPartitions(zookeeper, partitions, detach, query_context);
}

void StorageReplicatedMergeTree::dropPartitions(const zkutil::ZooKeeperPtr & zookeeper, const Strings & partition_ids, bool detach, ContextPtr query_context)
{
    std::vector<LogEntryPtr> entries;
    dropAllPartsInPartitions(*zookeeper, partition_ids, entries, query_context, detach);

    /// A wait below can throw after the drop; the cleanup after each wait covers a quorum reached during the wait.
    for (const auto & entry : entries)
        cleanLastPartNode(MergeTreePartInfo::fromPartName(entry->new_part_name, format_version));

    WatchEventByPath watch_events;
    for (const auto & entry : entries)
    {
        waitForLogEntryToBeProcessedIfNecessary(*entry, query_context, watch_events);
        auto drop_range_info = MergeTreePartInfo::fromPartName(entry->new_part_name, format_version);
        cleanLastPartNode(drop_range_info);
    }
}

void StorageReplicatedMergeTree::truncate(
    const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder & table_lock)
{
    table_lock.release();   /// Truncate is done asynchronously.

    assertNotReadonly();
    if (!is_leader)
        throw Exception(ErrorCodes::NOT_A_LEADER, "TRUNCATE cannot be done on this replica because it is not a leader");

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::truncate");
    waitForOutdatedPartsToBeLoaded();
    zkutil::ZooKeeperPtr zookeeper = getZooKeeperAndAssertNotReadonly();
    auto partitions = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"));
    dropPartitions(zookeeper, partitions, /*detach=*/ false, query_context);
}


PartitionCommandsResultInfo StorageReplicatedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context)
{
    return attachPartitionImpl(
        command,
        metadata_snapshot,
        query_context,
        /* allow_attach_while_readonly */ false,
        /* deduplicate_part */ true,
        /* check_simple_aggregate_functions */ true);
}

PartitionCommandsResultInfo StorageReplicatedMergeTree::attachPartitionImpl(
    const PartitionCommand & command,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr query_context,
    bool allow_attach_while_readonly,
    bool deduplicate_part,
    bool check_simple_aggregate_functions)
{
    if (!allow_attach_while_readonly)
        assertNotReadonly();

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::attachPartition");
    PartitionCommandsResultInfo results;
    PartsTemporaryRename renamed_parts(*this, DETACHED_DIR_NAME);
    /// An attached part keeps its metadata version, so the newer `RENAME COLUMN` and `DROP COLUMN` apply to it.
    MutableDataPartsVector loaded_parts = tryLoadPartsToAttach(
        command, query_context, renamed_parts, check_simple_aggregate_functions, /* pending_metadata_mutations_apply */ true);

    /// TODO Allow to use quorum here.
    ReplicatedMergeTreeSink output(
        /* async_insert */ false,
        *this,
        metadata_snapshot,
        /* quorum */ 0,
        /* quorum_timeout_ms */ 0,
        /* max_parts_per_block */ 0,
        /* quorum_parallel */ false,
        /* majority_quorum */ false,
        query_context,
        /* is_attach */ true,
        /* allow_attach_while_readonly */ allow_attach_while_readonly);

    results.reserve(loaded_parts.size());

    for (size_t i = 0; i < loaded_parts.size(); ++i)
    {
        const String old_name = loaded_parts[i]->name;

        /// A part adopted from detached/ may have been merged under other semantics, so a non-zero
        /// level would wrongly mark its ORDER BY keys as collapsed and let FINAL skip collapsing them.
        loaded_parts[i]->info.level = 0;
        loaded_parts[i]->info.use_legacy_max_level = false;

        output.writeExistingPart(loaded_parts[i], deduplicate_part);

        renamed_parts.old_and_new_names[i].old_dir.clear();

        LOG_DEBUG(log, "Attached part {} as {}", old_name, loaded_parts[i]->name);

        results.push_back(PartitionCommandResultInfo{
            .command_type = "ATTACH PART",
            .partition_id = loaded_parts[i]->info.getPartitionId(),
            .part_name = loaded_parts[i]->name,
            .old_part_name = old_name,
        });
    }
    return results;
}

void StorageReplicatedMergeTree::checkTableCanBeRenamed(const StorageID & new_name) const
{
    if (zookeeper_info.renaming_restrictions == RenamingRestrictions::ALLOW_ANY)
        return;

    if (zookeeper_info.renaming_restrictions == RenamingRestrictions::DO_NOT_ALLOW)
    {
        auto old_name = getStorageID();
        bool is_server_startup = Context::getGlobalContextInstance()->getApplicationType() == Context::ApplicationType::SERVER
            && !Context::getGlobalContextInstance()->isServerCompletelyStarted();
        bool move_to_atomic = old_name.uuid == UUIDHelpers::Nil && new_name.uuid != UUIDHelpers::Nil;

        bool likely_converting_ordinary_to_atomic = is_server_startup && move_to_atomic;
        if (likely_converting_ordinary_to_atomic)
        {
            LOG_INFO(log, "Table {} should not be renamed, because zookeeper_path contains implicit 'database' or 'table' macro. "
                          "We cannot rename path in ZooKeeper, so path may become inconsistent with table name. "
                          "However, we allow renaming while converting Ordinary database to Atomic, because all tables will be renamed back",
                          old_name.getNameForLogs());
            return;
        }

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot rename Replicated table, because zookeeper_path contains implicit 'database' "
                        "or 'table' macro. We cannot rename path "
                        "in ZooKeeper, so path may become inconsistent with table name. "
                        "If you really want to rename table, you should edit metadata file first and restart server or reattach the table.");
    }

    chassert(zookeeper_info.renaming_restrictions == RenamingRestrictions::ALLOW_PRESERVING_UUID);
    if (!new_name.hasUUID() && getStorageID().hasUUID())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot move Replicated table to Ordinary database, because zookeeper_path contains implicit "
                        "'uuid' macro. If you really want to rename table, you should edit metadata file first "
                        "and restart server or reattach the table.");
}

void StorageReplicatedMergeTree::checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const
{
    /// The name is in use only in `EXCHANGE DATABASES`. A table of the other database may own the path this table would get.
    if (zookeeper_info.depends_on_database_name && DatabaseCatalog::instance().isDatabaseExist(new_database_name))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot exchange the database of Replicated table {} with {}, because zookeeper_path or replica name of the table "
            "contains implicit 'database' macro. The table would use another path in ZooKeeper after it is loaded again",
            getStorageID().getNameForLogs(), backQuoteIfNeed(new_database_name));
}

void StorageReplicatedMergeTree::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::rename");
    checkTableCanBeRenamed(new_table_id);
    MergeTreeData::rename(new_path_to_table_data, new_table_id);

    /// Update table name in zookeeper
    if (!is_readonly)
    {
        /// We don't do it for readonly tables, because it will be updated on next table startup.
        /// It is also Ok to skip ZK error for the same reason.
        try
        {
            auto zookeeper = getZooKeeper();
            zookeeper->set(zkutil::joinZooKeeperPath(replica_path, "host"), getReplicatedMergeTreeAddress().toString());
        }
        catch (Coordination::Exception & e)
        {
            LOG_WARNING(log, "Cannot update the value of 'host' node (replica address) in ZooKeeper: {}", e.displayText());
        }
    }

    /// TODO: You can update names of loggers.
}


bool StorageReplicatedMergeTree::existsNodeCached(const ZooKeeperWithFaultInjectionPtr & zookeeper, const std::string & path) const
{
    {
        std::lock_guard lock(existing_nodes_cache_mutex);
        if (existing_nodes_cache.contains(path))
            return true;
    }

    bool res = zookeeper->exists(path);

    if (res)
    {
        std::lock_guard lock(existing_nodes_cache_mutex);
        existing_nodes_cache.insert(path);
    }

    return res;
}

void StorageReplicatedMergeTree::tryRemoveNodeCache(const std::string & path) const
{
    std::lock_guard lock(existing_nodes_cache_mutex);
    existing_nodes_cache.erase(path);
}

EphemeralLockInZooKeeper StorageReplicatedMergeTree::allocateBlockNumber(
    const String & partition_id,
    const zkutil::ZooKeeperPtr & zookeeper,
    const std::vector<std::string> & zookeeper_block_id_paths,
    const String & zookeeper_path_prefix,
    const std::optional<String> & znode_data) const
{
    return allocateBlockNumber(
        partition_id, std::make_shared<ZooKeeperWithFaultInjection>(zookeeper), zookeeper_block_id_paths, zookeeper_path_prefix, znode_data);
}

EphemeralLockInZooKeeper StorageReplicatedMergeTree::allocateBlockNumber(
    const String & partition_id,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    const std::vector<std::string> & zookeeper_block_id_paths,
    const String & zookeeper_path_prefix,
    const std::optional<String> & znode_data) const
{
    String zookeeper_table_path;
    if (zookeeper_path_prefix.empty())
        zookeeper_table_path = zookeeper_path;
    else
        zookeeper_table_path = zookeeper_path_prefix;

    String block_numbers_path = zkutil::joinZooKeeperPath(zookeeper_table_path, "block_numbers");
    String partition_path = zkutil::joinZooKeeperPath(block_numbers_path, partition_id);

    if (!existsNodeCached(zookeeper, partition_path))
    {
        Coordination::Requests ops;
        /// Check that table is not being dropped ("host" is the first node that is removed on replica drop)
        ops.push_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(replica_path, "host"), -1));
        ops.push_back(zkutil::makeCreateRequest(partition_path, "", zkutil::CreateMode::Persistent));
        /// We increment data version of the block_numbers node so that it becomes possible
        /// to check in a ZK transaction that the set of partitions didn't change
        /// (unfortunately there is no CheckChildren op).
        ops.push_back(zkutil::makeSetRequest(block_numbers_path, "", -1));

        Coordination::Responses responses;
        Coordination::Error code = zookeeper->tryMulti(ops, responses);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }

    const String block_prefix_path = zkutil::joinZooKeeperPath(partition_path, "block-");
    LOG_TRACE(log, "Allocating block number at {}", block_prefix_path);

    auto lock = createEphemeralLockInZooKeeper(
        block_prefix_path, zkutil::joinZooKeeperPath(zookeeper_table_path, "temp"), zookeeper, zookeeper_block_id_paths, znode_data);

    if (lock.isLocked())
        LOG_TRACE(log, "Allocated block number {} in partition {}", lock.getNumber(), partition_id);

    return lock;
}

Strings StorageReplicatedMergeTree::tryWaitForAllReplicasToProcessLogEntry(
    const String & table_zookeeper_path, const ReplicatedMergeTreeLogEntryData & entry,
    Int64 wait_for_inactive_timeout, WatchEventByPath & watch_events, bool only_active)
{
    LOG_DEBUG(log, "Waiting for {} replicas to process {}", only_active ? "active" : "all", entry.znode_name);

    /// Waiting only for the active replicas means never waiting for an inactive one, and waiting for
    /// an active one until it processes the entry or stops being active.
    if (only_active)
        wait_for_inactive_timeout = 0;

    auto zookeeper = getZooKeeper();
    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas"));
    Strings unwaited;
    Strings not_active;
    bool wait_for_inactive = wait_for_inactive_timeout != 0;
    for (const String & replica : replicas)
    {
        const String is_active_path = zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "is_active");
        if (wait_for_inactive || zookeeper->exists(is_active_path))
        {
            auto & watch_event = watch_events.emplace(replica, std::make_shared<Poco::Event>()).first->second;
            if (!tryWaitForReplicaToProcessLogEntry(table_zookeeper_path, replica, entry, wait_for_inactive_timeout, watch_event))
            {
                /// The replica could have stopped being active while we were waiting for it.
                if (only_active && !getZooKeeper()->exists(is_active_path))
                    not_active.push_back(replica);
                else
                    unwaited.push_back(replica);
            }
        }
        else if (only_active)
        {
            not_active.push_back(replica);
        }
        else
        {
            unwaited.push_back(replica);
        }
    }

    if (!not_active.empty())
        LOG_INFO(log, "Will not wait for replicas {} to process {} because they are not active. "
                 "They will process it when they become active", fmt::join(not_active, ", "), entry.znode_name);

    LOG_DEBUG(log, "Finished waiting for {} replicas to process {}", only_active ? "active" : "all", entry.znode_name);
    return unwaited;
}

void StorageReplicatedMergeTree::waitForAllReplicasToProcessLogEntry(
    const String & table_zookeeper_path, const ReplicatedMergeTreeLogEntryData & entry,
    Int64 wait_for_inactive_timeout, WatchEventByPath & watch_events,
    const String & error_context, bool only_active)
{
    Strings unfinished_replicas = tryWaitForAllReplicasToProcessLogEntry(table_zookeeper_path, entry, wait_for_inactive_timeout, watch_events, only_active);
    if (unfinished_replicas.empty())
        return;

    throw Exception(ErrorCodes::UNFINISHED, "{}Timeout exceeded while waiting for replicas {} to process entry {}. "
                    "Probably some replicas are inactive", error_context, fmt::join(unfinished_replicas, ", "), entry.znode_name);
}

void StorageReplicatedMergeTree::waitForLogEntryToBeProcessedIfNecessary(const ReplicatedMergeTreeLogEntryData & entry, ContextPtr query_context, WatchEventByPath & watch_events, const String & error_context)
{
    /// If necessary, wait until the operation is performed on itself, on all replicas or on the active ones.
    Int64 wait_for_inactive_timeout = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];
    const UInt64 alter_sync = query_context->getSettingsRef()[Setting::alter_sync];
    if (alter_sync == 1)
    {
        auto & watch_event = watch_events.emplace(replica_name, std::make_shared<Poco::Event>()).first->second;
        bool finished = tryWaitForReplicaToProcessLogEntry(zookeeper_path, replica_name, entry, wait_for_inactive_timeout, watch_event);
        if (!finished)
        {
            throw Exception(ErrorCodes::UNFINISHED, "{}Log entry {} is not precessed on local replica, "
                            "most likely because the replica was shut down.", error_context, entry.znode_name);
        }
    }
    else if (alter_sync == 2 || alter_sync == 3)
    {
        waitForAllReplicasToProcessLogEntry(
            zookeeper_path, entry, wait_for_inactive_timeout, watch_events, error_context, /*only_active=*/ alter_sync == 3);
    }
}

bool StorageReplicatedMergeTree::tryWaitForReplicaToProcessLogEntry(
    const String & table_zookeeper_path, const String & replica,
    const ReplicatedMergeTreeLogEntryData & entry, Int64 wait_for_inactive_timeout,
    Coordination::EventPtr & watch_event)
{
    String entry_str = entry.toString();
    String log_node_name;

    /** Wait for entries from `log` directory (a common log, from where replicas copy entries to their queue) to be processed.
      *
      * The problem is that the numbers (`sequential` node) of the queue elements in `log` and in `queue` do not match.
      * (And the numbers of the same log element for different replicas do not match in the `queue`.)
      */

    /** First, you need to wait until replica takes `queue` element from the `log` to its queue,
      *  if it has not been done already (see the `pullLogsToQueue` function).
      *
      * To do this, check its node `log_pointer` - the maximum number of the element taken from `log` + 1.
      */

    bool waiting_itself = replica == replica_name;
    /// Do not wait if timeout is zero
    bool wait_for_inactive = wait_for_inactive_timeout != 0;
    /// Wait for unlimited time if timeout is negative
    bool check_timeout = wait_for_inactive_timeout > 0;
    Stopwatch time_waiting;

    /// Get the process list element to check for query cancellation while waiting.
    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
    {
        auto query_context = CurrentThread::get().tryGetQueryContext();
        if (query_context)
            process_list_element = query_context->getProcessListElement();
    }

    const auto & stop_waiting = [&]()
    {
        /// The two terminal latches stop the wait for any replica. `partial_shutdown_called` is
        /// local-only because it is reset when the ZooKeeper session is restored.
        bool stop_waiting_itself = (waiting_itself && partial_shutdown_called) || shutdown_prepared_called || shutdown_called;
        bool timeout_exceeded = check_timeout && static_cast<double>(wait_for_inactive_timeout) < time_waiting.elapsedSeconds();
        bool stop_waiting_inactive = (!wait_for_inactive || timeout_exceeded)
            && !getZooKeeper()->exists(zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "is_active"));
        /// Throws TIMEOUT_EXCEEDED or QUERY_WAS_CANCELLED; returns false only for OverflowMode::BREAK.
        bool query_cancelled = process_list_element && !process_list_element->checkTimeLimit();
        return is_dropped || stop_waiting_itself || stop_waiting_inactive || query_cancelled;
    };

    /// Don't recheck ZooKeeper too often
    constexpr auto event_wait_timeout_ms = 3000;

    LOG_DEBUG(log, "Waiting for {} to process log entry", replica);

    if (startsWith(entry.znode_name, "log-"))
    {
        /// Take the number from the node name `log-xxxxxxxxxx`.
        UInt64 log_index = parse<UInt64>(entry.znode_name.substr(entry.znode_name.size() - 10));
        log_node_name = entry.znode_name;

        LOG_DEBUG(log, "Waiting for {} to pull {} to queue", replica, log_node_name);

        /// Let's wait until entry gets into the replica queue.
        bool pulled_to_queue = false;
        do
        {
            String log_pointer;
            /// The replica can be removed while we are waiting for it, and then it never processes
            /// the entry. Report it as unfinished instead of failing with a Keeper error.
            if (!getZooKeeper()->tryGetWatch(
                    zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "log_pointer"),
                    log_pointer,
                    nullptr,
                    Coordination::WatchCallbackPtrOrEventPtr{watch_event, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeReplicaSync}))
                break;

            if (!log_pointer.empty() && parse<UInt64>(log_pointer) > log_index)
            {
                pulled_to_queue = true;
                break;
            }

            if (stop_waiting())
                break;

            /// Wait with timeout because we can be already shut down, but not dropped.
            /// So log_pointer node will exist, but we will never update it because all background threads already stopped.
            /// It can lead to query hung because table drop query can wait for some query (alter, optimize, etc) which called this method,
            /// but the query will never finish because the drop already shut down the table.
            watch_event->tryWait(event_wait_timeout_ms);
            /// Reset the event state
            (*watch_event).reset();
        } while (true);

        if (!pulled_to_queue)
            return false;

        LOG_DEBUG(log, "Looking for node corresponding to {} in {} queue", log_node_name, replica);
    }
    else if (!entry.log_entry_id.empty())
    {
        /// First pass, check the table log.
        /// If found in the log, wait for replica to fetch it to the queue.
        /// If not found in the log, it is already in the queue.
        LOG_DEBUG(log, "Looking for log entry with id `{}` in the log", entry.log_entry_id);

        String log_pointer;
        if (!getZooKeeper()->tryGet(zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "log_pointer"), log_pointer))
            return false;

        Strings log_entries = getZooKeeper()->getChildren(zkutil::joinZooKeeperPath(table_zookeeper_path, "log"));
        UInt64 log_index = 0;
        bool found = false;

        for (const String & log_entry_name : log_entries)
        {
            log_index = parse<UInt64>(log_entry_name.substr(log_entry_name.size() - 10));

            if (!log_pointer.empty() && log_index < parse<UInt64>(log_pointer))
                continue;

            String log_entry_str;
            Coordination::Stat log_entry_stat;
            bool exists = getZooKeeper()->tryGet(zkutil::joinZooKeeperPath(table_zookeeper_path, "log", log_entry_name), log_entry_str, &log_entry_stat);
            /// The log is cleaned up concurrently, so the node may have been removed after we listed it.
            if (!exists)
                continue;

            ReplicatedMergeTreeLogEntryData log_entry = *ReplicatedMergeTreeLogEntry::parse(log_entry_str, log_entry_stat, format_version);
            if (entry.log_entry_id == log_entry.log_entry_id)
            {
                LOG_DEBUG(log, "Found log entry with id `{}` in the log", entry.log_entry_id);

                found = true;
                log_node_name = log_entry_name;
                break;
            }
        }

        if (found)
        {
            LOG_DEBUG(log, "Waiting for {} to pull {} to queue", replica, log_node_name);

            /// Let's wait until entry gets into the replica queue.
            bool pulled_to_queue = false;
            do
            {
                Coordination::EventPtr event = std::make_shared<Poco::Event>();

                if (!getZooKeeper()->tryGetWatch(
                        zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "log_pointer"),
                        log_pointer,
                        nullptr,
                        Coordination::WatchCallbackPtrOrEventPtr{event, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeReplicaSync}))
                    break;

                if (!log_pointer.empty() && parse<UInt64>(log_pointer) > log_index)
                {
                    pulled_to_queue = true;
                    break;
                }

                /// Wait with timeout because we can be already shut down, but not dropped.
                /// So log_pointer node will exist, but we will never update it because all background threads already stopped.
                /// It can lead to query hung because table drop query can wait for some query (alter, optimize, etc) which called this method,
                /// but the query will never finish because the drop already shut down the table.
                if (!stop_waiting())
                    event->tryWait(event_wait_timeout_ms);
            } while (!stop_waiting());

            if (!pulled_to_queue)
                return false;
        }
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected name of log node: {}", entry.znode_name);
    }

    /** Second - find the corresponding entry in the queue of the specified replica.
      * Its number may not match the `log` node. Therefore, we search by comparing the content.
      */

    Strings queue_entries;
    if (getZooKeeper()->tryGetChildren(zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "queue"), queue_entries)
        != Coordination::Error::ZOK)
        return false;

    String queue_entry_to_wait_for;

    for (const String & entry_name : queue_entries)
    {
        String queue_entry_str;
        Coordination::Stat queue_entry_stat;
        bool exists = getZooKeeper()->tryGet(zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "queue", entry_name), queue_entry_str, &queue_entry_stat);
        /// The replica executes and removes its queue entries concurrently, so the node may have been removed after we listed it.
        /// It cannot be parsed then; if it was the entry we are looking for, it has been already processed.
        if (!exists)
            continue;

        if (queue_entry_str == entry_str)
        {
            queue_entry_to_wait_for = entry_name;
            break;
        }
        if (!entry.log_entry_id.empty())
        {
            /// Check if the id matches rather than just contents. This entry
            /// might have been written by different ClickHouse versions and
            /// it is hard to guarantee same text representation.
            ReplicatedMergeTreeLogEntryData queue_entry
                = *ReplicatedMergeTreeLogEntry::parse(queue_entry_str, queue_entry_stat, format_version);
            if (entry.log_entry_id == queue_entry.log_entry_id)
            {
                queue_entry_to_wait_for = entry_name;
                break;
            }
        }
    }

    /// While looking for the record, it has already been executed and deleted.
    if (queue_entry_to_wait_for.empty())
    {
        LOG_DEBUG(log, "No corresponding node found. Assuming it has been already processed. Found {} nodes", queue_entries.size());
        return true;
    }

    LOG_DEBUG(log, "Waiting for {} to disappear from {} queue", queue_entry_to_wait_for, replica);

    /// Third - wait until the entry disappears from the replica queue or replica become inactive.
    String path_to_wait_on = zkutil::joinZooKeeperPath(table_zookeeper_path, "replicas", replica, "queue", queue_entry_to_wait_for);

    return getZooKeeper()->waitForDisappear(
        path_to_wait_on, stop_waiting, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeReplicaSync);
}


void StorageReplicatedMergeTree::getStatus(ReplicatedStatus & res, bool with_zk_fields)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::getStatus");
    auto zookeeper = tryGetZooKeeper();
    const auto storage_settings_ptr = getSettings();

    res.is_leader = is_leader;
    res.can_become_leader = (*storage_settings_ptr)[MergeTreeSetting::replicated_can_become_leader];
    res.is_readonly = is_readonly;
    res.is_session_expired = !zookeeper || zookeeper->expired();

    res.queue = queue.getStatus();
    res.absolute_delay = getAbsoluteDelay(); /// NOTE: may be slightly inconsistent with queue status.

    /// NOTE: consider convert to UInt64
    res.parts_to_check = static_cast<UInt32>(part_check_thread.size());

    res.zookeeper_info = zookeeper_info;
    res.replica_path = replica_path;
    res.columns_version = -1;

    res.log_max_index = 0;
    res.log_pointer = 0;
    res.total_replicas = 0;
    res.active_replicas = 0;
    res.lost_part_count = 0;
    res.last_queue_update_exception = getLastQueueUpdateException();
    res.readonly_start_time = readonly_start_time.load(std::memory_order_relaxed);

    if (with_zk_fields && !res.is_session_expired)
    {
        try
        {
            std::vector<std::string> paths;
            paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "log"));
            paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

            auto children_result = zookeeper->getChildren(paths);
            const auto & log_entries = children_result[0].names;
            const auto & all_replicas = children_result[1].names;

            paths.clear();
            paths.push_back(zkutil::joinZooKeeperPath(replica_path, "log_pointer"));
            paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count"));
            for (const String & replica : all_replicas)
                paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"));

            auto get_result = zookeeper->tryGet(paths);
            const auto & log_pointer_str = get_result[0].data;

            if (get_result[0].error == Coordination::Error::ZNONODE)
                throw zkutil::KeeperException(get_result[0].error);

            if (!log_entries.empty())
            {
                const String & last_log_entry = *std::max_element(log_entries.begin(), log_entries.end());
                res.log_max_index = parse<UInt64>(last_log_entry.substr(strlen("log-")));
            }

            res.log_pointer = log_pointer_str.empty() ? 0 : parse<UInt64>(log_pointer_str);
            res.total_replicas = UInt32(all_replicas.size());
            if (get_result[1].error == Coordination::Error::ZNONODE)
                res.lost_part_count = 0;
            else
                res.lost_part_count = get_result[1].data.empty() ? 0 : parse<UInt64>(get_result[1].data);

            for (size_t i = 0, size = all_replicas.size(); i < size; ++i)
            {
                bool is_replica_active = get_result[i + 2].error != Coordination::Error::ZNONODE;
                res.active_replicas += static_cast<UInt8>(is_replica_active);
                res.replica_is_active.emplace(all_replicas[i], is_replica_active);
            }
        }
        catch (const Coordination::Exception &)
        {
            res.zookeeper_exception = getCurrentExceptionMessage(false);
        }
    }
}


void StorageReplicatedMergeTree::getQueue(LogEntriesData & res, String & replica_name_)
{
    replica_name_ = replica_name;
    queue.getEntries(res);
}

std::vector<PartMovesBetweenShardsOrchestrator::Entry> StorageReplicatedMergeTree::getPartMovesBetweenShardsEntries()
{
    return part_moves_between_shards_orchestrator.getEntries();
}

time_t StorageReplicatedMergeTree::getAbsoluteDelay() const
{
    time_t min_unprocessed_insert_time = 0;
    time_t max_processed_insert_time = 0;
    queue.getInsertTimes(min_unprocessed_insert_time, max_processed_insert_time);

    /// Load start time, then finish time to avoid reporting false delay when start time is updated
    /// between loading of two variables.
    time_t queue_update_start_time = last_queue_update_start_time.load();
    time_t queue_update_finish_time = last_queue_update_finish_time.load();

    time_t current_time = time(nullptr);

    if (!queue_update_finish_time)
    {
        /// We have not updated queue even once yet (perhaps replica is readonly).
        /// As we have no info about the current state of replication log, return effectively infinite delay.
        return current_time;
    }
    if (min_unprocessed_insert_time)
    {
        /// There are some unprocessed insert entries in queue.
        return (current_time > min_unprocessed_insert_time) ? (current_time - min_unprocessed_insert_time) : 0;
    }
    if (queue_update_start_time > queue_update_finish_time)
    {
        /// Queue is empty, but there are some in-flight or failed queue update attempts
        /// (likely because of problems with connecting to ZooKeeper).
        /// Return the time passed since last attempt.
        return (current_time > queue_update_start_time) ? (current_time - queue_update_start_time) : 0;
    }

    /// Everything is up-to-date.
    return 0;
}

void StorageReplicatedMergeTree::getReplicaDelays(time_t & out_absolute_delay, time_t & out_relative_delay)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::getReplicaDelays");
    assertNotReadonly();

    time_t current_time = time(nullptr);

    out_absolute_delay = getAbsoluteDelay();
    out_relative_delay = 0;
    const auto storage_settings_ptr = getSettings();

    /** Relative delay is the maximum difference of absolute delay from any other replica,
      *  (if this replica lags behind any other live replica, or zero, otherwise).
      * Calculated only if the absolute delay is large enough.
      */

    if (out_absolute_delay < static_cast<time_t>((*storage_settings_ptr)[MergeTreeSetting::min_relative_delay_to_measure]))
        return;

    auto zookeeper = getZooKeeper();

    time_t max_replicas_unprocessed_insert_time = 0;
    bool have_replica_with_nothing_unprocessed = false;

    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
    Strings replica_paths;
    replica_paths.reserve(replicas.size() * 2);

    for (const auto & replica : replicas)
    {
        if (replica == replica_name)
            continue;

        replica_paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"));
        replica_paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "min_unprocessed_insert_time"));
    }

    auto replica_result = zookeeper->tryGet(replica_paths);
    auto replica_num = 0;

    for (const auto & replica : replicas)
    {
        if (replica == replica_name)
            continue;

        const auto & is_active_path              = replica_paths[replica_num];

        const auto & is_active                   = replica_result[replica_num];
        ++replica_num;
        const auto & min_unprocessed_insert_time = replica_result[replica_num];
        ++replica_num;

        /// Skip dead replicas.
        if (is_active.error == Coordination::Error::ZNONODE)
            continue;
        else if (is_active.error != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(is_active.error, is_active_path);

        if (min_unprocessed_insert_time.error != Coordination::Error::ZOK)
            continue;

        const auto & value = min_unprocessed_insert_time.data;
        time_t replica_time = value.empty() ? 0 : parse<time_t>(value);

        if (replica_time == 0)
        {
            /** Note
              * The conclusion that the replica does not lag may be incorrect,
              *  because the information about `min_unprocessed_insert_time` is taken
              *  only from that part of the log that has been moved to the queue.
              * If the replica for some reason has stalled `queueUpdatingTask`,
              *  then `min_unprocessed_insert_time` will be incorrect.
              */

            have_replica_with_nothing_unprocessed = true;
            break;
        }

        max_replicas_unprocessed_insert_time = std::max(replica_time, max_replicas_unprocessed_insert_time);
    }

    if (have_replica_with_nothing_unprocessed)
        out_relative_delay = out_absolute_delay;
    else
    {
        max_replicas_unprocessed_insert_time = std::min(current_time, max_replicas_unprocessed_insert_time);
        time_t min_replicas_delay = current_time - max_replicas_unprocessed_insert_time;
        if (out_absolute_delay > min_replicas_delay)
            out_relative_delay = out_absolute_delay - min_replicas_delay;
    }
}


/** The patch parts a replica holds that a set of base parts does not carry yet: they hold the
  * acknowledged lightweight updates of those parts. A fetch copies base parts only - a patch part
  * lives in a partition of its own (`patch-<hash>-<partition_id>`), which no filter by the requested
  * partition can match - so the copy would silently serve pre-update values. Every other
  * part-relocation command refuses that situation through `assertNoPatchesForParts`; this is the same
  * refusal for the one boundary where only the source's part names are known.
  *
  * A patch is compared by its data version, as it is there: the mutation component of a patch part's
  * name is the highest data version it patches, so a patch that the base parts have already been
  * mutated past - what `APPLY PATCHES` does - is no reason to refuse anything. The bound has to be the
  * *lowest* data version among the base parts, exactly as in `assertNoPatchesForParts`: a part inserted
  * after an update carries a higher version than the update's patch, so a bound taken from it would
  * let that patch - still pending for the older parts - pass unnoticed.
  */
static Strings findPatchPartsAboveDataVersion(
    const Strings & part_names, MergeTreeDataFormatVersion format_version, const String & partition_id, Int64 data_version)
{
    Strings patch_parts;
    for (const auto & part_name : part_names)
    {
        auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
        if (!part_info)
            continue;

        if (isPatchForPartition(*part_info, partition_id) && part_info->getDataVersion() > data_version)
            patch_parts.push_back(part_name);
    }
    return patch_parts;
}

static Int64 getMinDataVersion(const Strings & part_names, MergeTreeDataFormatVersion format_version, const String & partition_id)
{
    Int64 min_data_version = std::numeric_limits<Int64>::max();
    for (const auto & part_name : part_names)
    {
        auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
        if (part_info && part_info->getPartitionId() == partition_id)
            min_data_version = std::min(min_data_version, part_info->getDataVersion());
    }
    return min_data_version;
}

/** The parts of every replica of the source table, not only of the one a fetch copies from.
  * A lightweight update commits its patch part on one replica, and the others learn about it through
  * a `GET_PART` log entry: until a replica executes that entry, its `parts` lists the patched base part
  * but not the patch. Neither the random replica `FETCH PART` picks nor the log-pointer heuristic of
  * `FETCH PARTITION` proves that the chosen one has executed it, while the union over all replicas
  * holds every patch committed anywhere. The patch is still compared against the base parts of the
  * chosen replica, so a patch that replica has already applied is no reason to refuse.
  */
struct SourceReplicaParts
{
    String replica;
    Strings parts;
};

static std::vector<SourceReplicaParts> getPartsOfAllReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, const String & zookeeper_path, MergeTreeDataFormatVersion format_version)
{
    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
    Strings paths;
    paths.reserve(replicas.size());
    for (const auto & replica : replicas)
        paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "parts"));

    /// One batched read of the `parts` of all replicas instead of a round trip per replica.
    auto responses = zookeeper->tryGetChildren(paths);

    std::vector<SourceReplicaParts> result;
    result.reserve(replicas.size());
    for (size_t i = 0; i < replicas.size(); ++i)
    {
        /// A replica is skipped only when it was dropped concurrently - never because its parts could not be read.
        if (responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (responses[i].error != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(responses[i].error, paths[i]);

        /// `parts` of a replica also lists the parts it has already merged or otherwise replaced, until
        /// their cleanup removes them: only the active ones are the rows the replica holds now.
        result.push_back({replicas[i], ActiveDataPartSet(format_version, responses[i].names).getParts()});
    }
    return result;
}

static Strings getPatchParts(const std::vector<SourceReplicaParts> & replicas_parts)
{
    Strings patch_parts;
    for (const auto & replica_parts : replicas_parts)
        for (const auto & part_name : replica_parts.parts)
            if (part_name.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
                patch_parts.push_back(part_name);

    std::sort(patch_parts.begin(), patch_parts.end());
    patch_parts.erase(std::unique(patch_parts.begin(), patch_parts.end()), patch_parts.end());
    return patch_parts;
}

/** The patch check above is blind once a replica has materialized the update - `APPLY PATCHES`
  * mutates its base parts past the patch - and `clearUnusedPatchParts` has removed the patch: that
  * happens per replica, without waiting for the others. A replica that has not executed the
  * `GET_PART` of the patch then still holds the old base part, and no patch is left anywhere to
  * reveal that the part is stale.
  *
  * The materialized update is still visible as a higher data version of the same rows on another
  * replica. A mutation with version `V` changes the rows of blocks below `V`, so a part of another
  * replica that intersects a chosen part proves that the chosen part lacks some mutation when its
  * data version is above both the chosen part's data version and the lowest block they share. A part
  * that merely covers a different block range - inserted later, or merged differently - never
  * satisfies that, because the data version of a part that was not mutated is its lowest block.
  */
static void assertNoReplicaHasNewerVersionOfParts(
    const std::vector<SourceReplicaParts> & replicas_parts,
    const Strings & chosen_parts,
    MergeTreeDataFormatVersion format_version,
    const String & partition_id,
    const String & source_path,
    std::string_view command)
{
    std::vector<MergeTreePartInfo> chosen_infos;
    for (const auto & part_name : chosen_parts)
    {
        auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
        if (part_info && part_info->getPartitionId() == partition_id)
            chosen_infos.push_back(std::move(*part_info));
    }

    /// The chosen parts are the active parts of one replica, so they do not intersect each other:
    /// sorted by `min_block`, they are sorted by `max_block` as well, and the ones intersecting a given
    /// block range are found by a binary search instead of a scan of all of them.
    std::sort(chosen_infos.begin(), chosen_infos.end(),
        [](const MergeTreePartInfo & lhs, const MergeTreePartInfo & rhs) { return lhs.min_block < rhs.min_block; });

    for (const auto & replica_parts : replicas_parts)
    {
        for (const auto & part_name : replica_parts.parts)
        {
            auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
            if (!part_info || part_info->getPartitionId() != partition_id)
                continue;

            auto it = std::partition_point(chosen_infos.begin(), chosen_infos.end(),
                [&](const MergeTreePartInfo & chosen) { return chosen.max_block < part_info->min_block; });

            for (; it != chosen_infos.end() && it->min_block <= part_info->max_block; ++it)
            {
                const auto & chosen_info = *it;
                Int64 lowest_shared_block = std::max(chosen_info.min_block, part_info->min_block);
                if (part_info->getDataVersion() > std::max(chosen_info.getDataVersion(), lowest_shared_block))
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "Cannot execute command \"{}\" because replica {} of the source {} has part {}, "
                        "a newer version of the rows of part {} that would be fetched: "
                        "the replica chosen to fetch from has not caught up with all updates and mutations of partition {}.\n"
                        "To execute it you need to:\n"
                        "1. Wait until all replicas of the source table are synchronized, "
                        "e.g. with query \"SYSTEM SYNC REPLICA <source table>\" on each of them.\n"
                        "2. Retry command \"{}\"",
                        command, replica_parts.replica, source_path, part_name, chosen_info.getPartNameForLogs(), partition_id, command);
            }
        }
    }
}

static void assertSourceHasNoPatchesForPartition(
    const Strings & source_patch_parts,
    MergeTreeDataFormatVersion format_version,
    const String & partition_id,
    Int64 min_data_version,
    const String & source_path,
    std::string_view command)
{
    auto patch_parts = findPatchPartsAboveDataVersion(source_patch_parts, format_version, partition_id, min_data_version);
    if (patch_parts.empty())
        return;

    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Cannot execute command \"{}\" because the source {} has {} unapplied patch part(s) for partition {}, "
        "which hold updates that its base parts do not.\n"
        "To execute it you need to:\n"
        "1. Stop UPDATE queries that affect partition {} of the source table.\n"
        "2. Run query \"ALTER TABLE <source table> APPLY PATCHES IN PARTITION ID '{}'\" on it.\n"
        "3. Retry command \"{}\"",
        command, source_path, patch_parts.size(), partition_id, partition_id, partition_id, command);
}

/// FETCH names its source by a ZooKeeper path, so it is authorized as every table of this server that uses the path.
/// A source on another server has no table here to check, so it requires `SELECT` on all tables.
static void checkAccessToFetchSource(const String & zookeeper_name, const String & zookeeper_path, const ContextPtr & context)
{
    const auto access = context->getAccess();
    if (access->isGranted(AccessType::SELECT))
        return;

    const String path = zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(zookeeper_path, /*check_starts_with_slash=*/ false);
    const String display_path = zookeeper_name == zkutil::DEFAULT_ZOOKEEPER_NAME ? path : zookeeper_name + ":" + path;
    auto throw_access_denied = [&]
    {
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "{}: Not enough privileges. To fetch from ZooKeeper path {}, it's necessary to have the grant SELECT on the tables "
            "of this server that use this path, or SELECT ON *.* if no table of this server uses it",
            context->getUserName(), display_path);
    };

    bool has_local_table = false;
    for (const auto & [_, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database->isExternal())
            continue;
        for (auto it = database->getTablesIterator(context, {}, /*skip_not_loaded=*/ false); it->isValid(); it->next())
        {
            /// The loaded storage if there is one, otherwise the lazy stand-in.
            const StoragePtr table = resolveStorageProxy(it->table());
            const auto * lazy_stand_in = dynamic_cast<const StorageProxy *>(table.get());
            String table_zookeeper_name;
            String table_zookeeper_path;
            if (lazy_stand_in && lazy_stand_in->isLazyStandIn())
            {
                /// Resolved from the stored `CREATE TABLE` without loading the table.
                ASTPtr create_ast = database->tryGetCreateTableQuery(it->name(), context);
                if (!create_ast)
                    continue; /// Dropped meanwhile.
                create_ast = create_ast->clone();
                auto & create_query = create_ast->as<ASTCreateQuery &>();
                create_query.attach = true;
                auto znode_info = extractZnodeInfoFromReplicatedTableDef(
                    create_query, table->getStorageID(), LoadingStrictnessLevel::ATTACH, context);
                if (!znode_info)
                    continue;
                table_zookeeper_name = znode_info->zookeeper_name;
                table_zookeeper_path = znode_info->path;
            }
            else if (auto replicated = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Skip))
            {
                table_zookeeper_name = replicated->getZooKeeperName();
                table_zookeeper_path = replicated->getZooKeeperPath();
            }
            else
                continue;

            if (table_zookeeper_name != zookeeper_name
                || zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(table_zookeeper_path, /*check_starts_with_slash=*/ false) != path)
                continue;

            const StorageID table_id = table->getStorageID();
            /// A table the user cannot see is not named.
            if (!access->isGranted(AccessType::SHOW_TABLES, table_id.database_name, table_id.table_name))
                throw_access_denied();
            context->checkAccess(AccessType::SELECT, table_id);
            has_local_table = true;
        }
    }

    if (!has_local_table)
        throw_access_denied();
}

void StorageReplicatedMergeTree::fetchPartition(
    const ASTPtr & partition,
    const StorageMetadataPtr & metadata_snapshot,
    const String & from_,
    bool fetch_part,
    ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::fetchPartition");
    auto settings = getSettings();

    Macros::MacroExpansionInfo info;
    info.expand_special_macros_only = false;
    info.table_id = getStorageID();
    info.table_id.uuid = UUIDHelpers::Nil;
    auto expand_from = query_context->getMacros()->expand(from_, info);
    String from_zookeeper_name = zkutil::extractZooKeeperName(expand_from);
    String from = zkutil::extractZooKeeperPath(expand_from, /* check_starts_with_slash */ true);
    if (from.empty())
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "ZooKeeper path should not be empty");

    checkAccessToFetchSource(from_zookeeper_name, from, query_context);

    if ((*settings)[MergeTreeSetting::disable_fetch_partition_for_zero_copy_replication]
        && (*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        for (const auto & disk : getDisks())
        {
            if (disk->supportZeroCopyReplication())
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "FETCH PARTITION queries are disabled.");
        }
    }

    zkutil::ZooKeeperPtr zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(from_zookeeper_name);

    if (from.back() == '/')
        from.resize(from.size() - 1);

    if (fetch_part)
    {
        const auto * literal = partition->as<ASTLiteral>();
        if (!literal)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a string literal for part name, got: {}", partition->formatForErrorMessage());
        String part_name = literal->value.safeGet<String>();
        Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(from, "replicas"));
        std::shuffle(replicas.begin(), replicas.end(), thread_local_rng);

        if (geo_replication_controller.isConfigured() && from_zookeeper_name == getZooKeeperName())
        {
            /// We're attaching from the same ZooKeeper as the current table, so we can leverage the region information to reduce
            /// fetching cost if possible by favoring replicas in the same region.
            /// This logic belongs to a user query, so we can only do the best effort, we cannot force fetching from the leader.
            std::partition(replicas.begin(), replicas.end(), [&](const auto & replica)
            {
                String region;
                /// `replicas` were enumerated from `from`, so read their region metadata from `from` as well.
                zookeeper->tryGet(zkutil::joinZooKeeperPath(from, "replicas", replica, "region"), region);
                return region == geo_replication_controller.getRegion();
            });
        }

        /// All active replicas having the part, in the order of preference. They are tried one by one: if the preferred
        /// replica is active but cannot send the part, the part is fetched from the next one.
        Strings part_paths;
        for (const String & replica : replicas)
        {
            if (zookeeper->exists(zkutil::joinZooKeeperPath(from, "replicas", replica, "parts", part_name))
                && zookeeper->exists(zkutil::joinZooKeeperPath(from, "replicas", replica, "is_active")))
            {
                part_paths.push_back(zkutil::joinZooKeeperPath(from, "replicas", replica));
            }
        }

        if (part_paths.empty())
            throw Exception(ErrorCodes::NO_REPLICA_HAS_PART, "Part {} does not exist on any replica", part_name);

        auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
        auto source_replicas_parts = getPartsOfAllReplicas(zookeeper, from, format_version);
        String command = "FETCH PART " + part_name + " FROM " + from_;
        assertSourceHasNoPatchesForPartition(
            getPatchParts(source_replicas_parts),
            format_version,
            part_info.getPartitionId(),
            part_info.getDataVersion(),
            from,
            command);
        assertNoReplicaHasNewerVersionOfParts(
            source_replicas_parts, {part_name}, format_version, part_info.getPartitionId(), from, command);
        /** Let's check that there is no such part in the `detached` directory (where we will write the downloaded parts).
          * Unreliable (there is a race condition) - such a part may appear a little later.
          */
        if (checkIfDetachedPartExists(part_name))
            throw Exception(ErrorCodes::DUPLICATE_DATA_PART, "Detached part {} already exists.", part_name);
        LOG_INFO(log, "Will fetch part {} from shard {}", part_name, from_);

        for (size_t i = 0; i < part_paths.size(); ++i)
        {
            const String & part_path = part_paths[i];
            try
            {
                /// part name, metadata, part_path, true, 0, zookeeper
                if (!fetchPart(part_name, metadata_snapshot, from_zookeeper_name, part_path, true, 0, zookeeper, /* try_fetch_shared = */ false))
                    throw Exception(ErrorCodes::UNFINISHED, "Failed to fetch part {} from {}", part_name, from_);
                return;
            }
            catch (...)
            {
                /// The error of the last source is the error of the query.
                if (i + 1 == part_paths.size() || !isFetchSourceError())
                    throw;

                LOG_INFO(log, "Cannot fetch part {} from {}: {}", part_name, part_path, getCurrentExceptionMessage(/* with_stacktrace */ false));
            }
        }
        return;
    }

    String partition_id = getPartitionIDFromQuery(partition, query_context);
    LOG_INFO(log, "Will fetch partition {} from shard {}", partition_id, from_);

    /** Let's check that there is no such partition in the `detached` directory (where we will write the downloaded parts).
      * Unreliable (there is a race condition) - such a partition may appear a little later.
      */
    if (checkIfDetachedPartitionExists(partition_id))
        throw Exception(ErrorCodes::PARTITION_ALREADY_EXISTS, "Detached partition {} already exists.", partition_id);

    zkutil::Strings replicas;
    zkutil::Strings active_replicas;
    /// Active replicas to fetch from, the best one first.
    zkutil::Strings source_replicas;

    {
        /// List of replicas of source shard.
        replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(from, "replicas"));

        /// Leave only active replicas.
        active_replicas.reserve(replicas.size());

        for (const String & replica : replicas)
            if (zookeeper->exists(zkutil::joinZooKeeperPath(from, "replicas", replica, "is_active")))
                active_replicas.push_back(replica);

        if (active_replicas.empty())
            throw Exception(ErrorCodes::NO_ACTIVE_REPLICAS, "No active replicas for shard {}", from_);

        /// The replicas that the best one is chosen among. Normally all active replicas, but with geo replication
        /// control it is narrowed down to the replicas of the same region that can serve the whole partition, if there are any.
        zkutil::Strings same_region_replicas;
        std::span<const String> candidate_replicas{active_replicas};

        if (geo_replication_controller.isConfigured() && from_zookeeper_name == getZooKeeperName())
        {
            /// We're attaching from the same ZooKeeper as the current table, so we can leverage the region information to reduce
            /// fetching cost if possible by favoring replicas in the same region.
            /// This logic belongs to a user query, so we can only do the best effort, we cannot force fetching from the leader.

            /// The parts of the requested partition that every active replica has committed, and the union of them:
            /// the current state of the partition across the shard. A replica of the same region is a candidate only when
            /// its own parts cover this whole state. Otherwise a lagging replica of the region (having a stale subset of the
            /// partition, or nothing at all) would be chosen just because it is close, and the query would fetch an
            /// incomplete partition or be rejected with `PARTITION_DOESNT_EXIST` below, while an active replica outside
            /// of the region already has the data.
            std::unordered_map<String, Strings> partition_parts_by_replica;
            Strings all_partition_parts;
            for (const String & replica : active_replicas)
            {
                Strings replica_parts;
                if (zookeeper->tryGetChildren(zkutil::joinZooKeeperPath(from, "replicas", replica, "parts"), replica_parts) != Coordination::Error::ZOK)
                    continue;

                Strings & partition_parts = partition_parts_by_replica[replica];
                for (const String & part : replica_parts)
                {
                    auto part_info = MergeTreePartInfo::tryParsePartName(part, format_version);
                    if (part_info && part_info->getPartitionId() == partition_id)
                    {
                        partition_parts.push_back(part);
                        all_partition_parts.push_back(part);
                    }
                }
            }

            const ActiveDataPartSet current_partition_state(format_version, all_partition_parts);
            const Strings current_partition_parts = current_partition_state.getParts();

            for (const String & replica : active_replicas)
            {
                String region;
                /// `active_replicas` were enumerated from `from`, so read their region metadata from `from` as well.
                zookeeper->tryGet(zkutil::joinZooKeeperPath(from, "replicas", replica, "region"), region);
                if (region != geo_replication_controller.getRegion())
                    continue;

                auto it = partition_parts_by_replica.find(replica);
                if (it == partition_parts_by_replica.end() || it->second.empty())
                    continue;

                /// The replica covers the current state only if it has, for every part of that state, a part containing it
                /// (as the state is the union of the active replicas' parts, it is that very part). Smaller parts spanning the
                /// same block range (e.g. not merged yet) are deliberately not accepted: a merge can change the rows
                /// (`OPTIMIZE ... DEDUPLICATE`, `ReplacingMergeTree`, `CollapsingMergeTree`, TTL, ...) without changing the
                /// data version, so the unmerged parts are not logically equivalent to the merged one, and copying them would
                /// restore rows that the merge removed. Such a replica only makes us miss the preference of the region.
                const ActiveDataPartSet replica_partition_state(format_version, it->second);
                const bool covers_whole_partition = std::all_of(
                    current_partition_parts.begin(), current_partition_parts.end(), [&](const String & part)
                    {
                        return !replica_partition_state.getContainingPart(part).empty();
                    });

                if (covers_whole_partition)
                    same_region_replicas.push_back(replica);
                else
                    LOG_DEBUG(log, "Replica {} of the same region has only a part of partition {}, it is not preferred as the fetch source", replica, partition_id);
            }

            /// Only consider the out-of-region replicas when no replica of the region can serve the whole partition:
            /// otherwise the best replica could be chosen across the ocean just because it is slightly more up to date.
            if (!same_region_replicas.empty())
                candidate_replicas = std::span<const String>{same_region_replicas};
        }

        /** You must select the best (most relevant) replica.
        * This is a replica with the maximum `log_pointer`, then with the minimum `queue` size.
        * NOTE This is not exactly the best criteria. It does not make sense to download old partitions,
        *  and it would be nice to be able to choose the replica closest by network.
        * NOTE Of course, there are data races here. You can solve it by retrying.
        *
        * The other active replicas are kept, ordered by the same criteria, as fallback sources: if a part cannot be
        * fetched from the selected replica because of a network error (e.g. the replica is active but cannot send parts),
        * the fetch switches to the next source. The candidates of the same region come first.
        */
        struct SourceCandidate
        {
            String replica;
            Int64 log_pointer;
            UInt64 queue_size;
        };

        auto order_by_relevance = [&](std::span<const String> replicas_to_order)
        {
            std::vector<SourceCandidate> ordered;
            ordered.reserve(replicas_to_order.size());
            for (const String & replica : replicas_to_order)
            {
                String current_replica_path = zkutil::joinZooKeeperPath(from, "replicas", replica);

                String log_pointer_str = zookeeper->get(zkutil::joinZooKeeperPath(current_replica_path, "log_pointer"));
                Int64 log_pointer = log_pointer_str.empty() ? 0 : parse<UInt64>(log_pointer_str);

                Coordination::Stat stat;
                zookeeper->get(zkutil::joinZooKeeperPath(current_replica_path, "queue"), &stat);
                ordered.push_back({replica, log_pointer, static_cast<UInt64>(stat.numChildren)});
            }

            std::stable_sort(ordered.begin(), ordered.end(), [](const SourceCandidate & lhs, const SourceCandidate & rhs)
            {
                return lhs.log_pointer > rhs.log_pointer || (lhs.log_pointer == rhs.log_pointer && lhs.queue_size < rhs.queue_size);
            });

            Strings result;
            result.reserve(ordered.size());
            for (auto & candidate : ordered)
                result.push_back(std::move(candidate.replica));
            return result;
        };

        source_replicas = order_by_relevance(candidate_replicas);
        if (candidate_replicas.size() != active_replicas.size())
        {
            Strings other_replicas;
            for (const String & replica : active_replicas)
                if (std::find(same_region_replicas.begin(), same_region_replicas.end(), replica) == same_region_replicas.end())
                    other_replicas.push_back(replica);

            for (auto & replica : order_by_relevance(other_replicas))
                source_replicas.push_back(std::move(replica));
        }
    }

    if (source_replicas.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot choose best replica.");

    size_t source_replica_index = 0;
    String best_replica = source_replicas[source_replica_index];

    LOG_INFO(log, "Found {} replicas, {} of them are active. Selected {} to fetch from.", replicas.size(), active_replicas.size(), best_replica);

    String best_replica_path = zkutil::joinZooKeeperPath(from, "replicas", best_replica);

    /// Let's find out which parts are on the best replica.

    /** Trying to download these parts.
      * Some of them could be deleted due to the merge.
      * In this case, update the information about the available parts and try again.
      */

    Stopwatch watch;

    /// A part that has to be fetched again on the next try, with the replica from which it was listed.
    struct MissingPart
    {
        String name;
        String source_replica;
    };

    unsigned try_no = 0;
    std::vector<MissingPart> missing_parts;
    do
    {
        if (try_no)
            LOG_INFO(log, "Some of parts ({}) are missing. Will try to fetch covering parts.", missing_parts.size());

        if (try_no >= query_context->getSettingsRef()[Setting::max_fetch_partition_retries_count])
            throw Exception(ErrorCodes::TOO_MANY_RETRIES_TO_FETCH_PARTS,
                "Too many retries to fetch parts from {}:{}", from_zookeeper_name, best_replica_path);

        /// The parts of the best replica come from the same batched read as the parts of the other replicas,
        /// so the checks below cost one extra request to Keeper per attempt, whatever the number of replicas.
        auto source_replicas_parts = getPartsOfAllReplicas(zookeeper, from, format_version);
        auto best_replica_parts = std::find_if(source_replicas_parts.begin(), source_replicas_parts.end(),
            [&](const SourceReplicaParts & replica_parts) { return replica_parts.replica == best_replica; });
        if (best_replica_parts == source_replicas_parts.end())
            throw Coordination::Exception::fromPath(Coordination::Error::ZNONODE, zkutil::joinZooKeeperPath(best_replica_path, "parts"));

        ActiveDataPartSet active_parts_set(format_version, best_replica_parts->parts);
        Strings parts_to_fetch;
        /// Missing parts that are absent on the current source, but still exist on the replica from which they were listed.
        /// It happens after switching to a source that lags behind: they are fetched later from another source.
        std::vector<MissingPart> unavailable_parts;

        String command = "FETCH PARTITION " + partition_id + " FROM " + from_;
        assertSourceHasNoPatchesForPartition(
            getPatchParts(source_replicas_parts),
            format_version,
            partition_id,
            getMinDataVersion(active_parts_set.getParts(), format_version, partition_id),
            from,
            command);
        assertNoReplicaHasNewerVersionOfParts(
            source_replicas_parts, active_parts_set.getParts(), format_version, partition_id, from, command);

        if (missing_parts.empty())
        {
            parts_to_fetch = active_parts_set.getParts();

            /// Leaving only the parts of the desired partition.
            Strings parts_to_fetch_partition;
            for (const String & part : parts_to_fetch)
            {
                if (MergeTreePartInfo::fromPartName(part, format_version).getPartitionId() == partition_id)
                    parts_to_fetch_partition.push_back(part);
            }

            parts_to_fetch = std::move(parts_to_fetch_partition);

            if (parts_to_fetch.empty())
                throw Exception(ErrorCodes::PARTITION_DOESNT_EXIST,
                    "Partition {} on {}:{} doesn't exist", partition_id, from_zookeeper_name, best_replica_path);
        }
        else
        {
            ActiveDataPartSet containing_parts(format_version);
            for (const MissingPart & missing_part : missing_parts)
            {
                String containing_part = active_parts_set.getContainingPart(missing_part.name);
                if (!containing_part.empty())
                {
                    containing_parts.add(containing_part);
                    continue;
                }

                /// The part was listed on another source. The current source may simply not have received it yet,
                /// so the part has vanished only if its original source does not have it (or a covering part) anymore.
                if (missing_part.source_replica != best_replica)
                {
                    auto source_parts = std::find_if(source_replicas_parts.begin(), source_replicas_parts.end(),
                        [&](const SourceReplicaParts & replica_parts) { return replica_parts.replica == missing_part.source_replica; });
                    if (source_parts != source_replicas_parts.end()
                        && !ActiveDataPartSet(format_version, source_parts->parts).getContainingPart(missing_part.name).empty())
                    {
                        LOG_INFO(log, "Part {} does not exist on replica {}:{} yet, but exists on replica {}, will fetch it from another source.",
                            missing_part.name, from_zookeeper_name, best_replica_path, missing_part.source_replica);
                        unavailable_parts.push_back(missing_part);
                        continue;
                    }
                }

                LOG_WARNING(log, "Part {} on replica {}:{} has been vanished.", missing_part.name, from_zookeeper_name, best_replica_path);
            }
            parts_to_fetch = containing_parts.getParts();
        }

        LOG_INFO(log, "Parts to fetch: {}", parts_to_fetch.size());

        Strings failed_parts;
        std::mutex missing_parts_mutex; /// Must be created before runner, so it outlives it
        bool source_failed = false; /// Protected by `missing_parts_mutex`.
        ThreadPoolCallbackRunnerLocal<void> fetch_partition_runner(getFetchPartitionThreadPool().get(), ThreadName::MERGETREE_FETCH_PARTITION);

        for (const String & part : parts_to_fetch)
        {
            /// Passing by reference here is ok. All passed variables are created before the runner, so they will outlive it
            fetch_partition_runner.enqueueAndKeepTrack([this, &part, &metadata_snapshot, &from_zookeeper_name, &best_replica_path, &zookeeper, &missing_parts_mutex, &failed_parts, &source_failed]()
            {
                bool fetched = false;
                bool failed = false;

                try
                {
                    fetched = fetchPart(
                        part,
                        metadata_snapshot,
                        from_zookeeper_name,
                        best_replica_path,
                        /*to_detached=*/ true,
                        /*quorum=*/ 0,
                        zookeeper,
                        /*try_fetch_shared=*/ false);
                }
                catch (...)
                {
                    if (!isFetchSourceError())
                        throw;

                    LOG_INFO(log, "Cannot fetch part {} from {}: {}", part, best_replica_path, getCurrentExceptionMessage(/* with_stacktrace */ false));
                    failed = true;
                }

                if (!fetched)
                {
                    std::lock_guard lock(missing_parts_mutex);
                    failed_parts.push_back(part);
                    source_failed |= failed;
                }
            });
        }
        fetch_partition_runner.waitForAllToFinishAndRethrowFirstError();

        /// The source could not send some parts, or does not have some of them yet: retry them from the next source
        /// instead of insisting on the same one. The missing parts are then looked up among the parts of the new source
        /// on the next try. If no source can provide them, the fetch fails with `TOO_MANY_RETRIES_TO_FETCH_PARTS`.
        bool switch_source = (source_failed || !unavailable_parts.empty()) && source_replicas.size() > 1;

        missing_parts = std::move(unavailable_parts);
        for (String & part : failed_parts)
            missing_parts.push_back({std::move(part), best_replica});

        if (switch_source)
        {
            source_replica_index = (source_replica_index + 1) % source_replicas.size();
            best_replica = source_replicas[source_replica_index];
            best_replica_path = zkutil::joinZooKeeperPath(from, "replicas", best_replica);
            LOG_INFO(log, "Failed to fetch {} parts from the current source, will fetch them from {}", missing_parts.size(), best_replica);
        }

        ++try_no;
    } while (!missing_parts.empty());

    LOG_TRACE(log, "Fetch took {:.3f} sec. ({} tries)", watch.elapsedSeconds(), try_no);
}


void StorageReplicatedMergeTree::forgetPartition(const ASTPtr & partition, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::forgetPartition");
    zkutil::ZooKeeperPtr zookeeper = getZooKeeperAndAssertNotReadonly();

    String partition_id = getPartitionIDFromQuery(partition, query_context);
    String block_numbers_path = zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers");
    String partition_path = zkutil::joinZooKeeperPath(block_numbers_path, partition_id);

    auto error_code = zookeeper->tryRemove(partition_path);
    if (error_code == Coordination::Error::ZOK)
        LOG_INFO(log, "Forget partition {}", partition_id);
    else if (error_code == Coordination::Error::ZNONODE)
        throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} is unknown", partition_id);
    else
        throw zkutil::KeeperException::fromPath(error_code, partition_path);

    tryRemoveNodeCache(partition_path);
}


void StorageReplicatedMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    /// Overview of the mutation algorithm.
    ///
    /// When the client executes a mutation, this method is called. It acquires block numbers in all
    /// partitions, saves them in the mutation entry and writes the mutation entry to a new ZK node in
    /// the /mutations folder. This block numbers are needed to determine which parts should be mutated and
    /// which shouldn't (parts inserted after the mutation will have the block number higher than the
    /// block number acquired by the mutation in that partition and so will not be mutated).
    /// This block number is called "mutation version" in that partition.
    ///
    /// Mutation versions are acquired atomically in all partitions, so the case when an insert in some
    /// partition has the block number higher than the mutation version but the following insert into another
    /// partition acquires the block number lower than the mutation version in that partition is impossible.
    /// Another important invariant: mutation entries appear in /mutations in the order of their mutation
    /// versions (in any partition). This means that mutations form a sequence and we can execute them in
    /// the order of their mutation versions and not worry that some mutation with the smaller version
    /// will suddenly appear.
    ///
    /// During mutations individual parts are immutable - when we want to change the contents of a part
    /// we prepare the new part and add it to MergeTreeData (the original part gets replaced). The fact that
    /// we have mutated the part is recorded in the part->info.mutation field of MergeTreePartInfo.
    /// The relation with the original part is preserved because the new part covers the same block range
    /// as the original one.
    ///
    /// We then can for each part determine its "mutation version": the version of the last mutation in
    /// the mutation sequence that we regard as already applied to that part. All mutations with the greater
    /// version number will still need to be applied to that part.
    ///
    /// Execution of mutations is done asynchronously. All replicas watch the /mutations directory and
    /// load new mutation entries as they appear (see mutationsUpdatingTask()). Next we need to determine
    /// how to mutate individual parts consistently with part merges. This is done by the leader replica
    /// (see mergeSelectingTask() and class ReplicatedMergeTreeMergePredicate for details). Important
    /// invariants here are that a) all source parts for a single merge must have the same mutation version
    /// and b) any part can be mutated only once or merged only once (e.g. once we have decided to mutate
    /// a part then we need to execute that mutation and can assign merges only to the new part and not to the
    /// original part). Multiple consecutive mutations can be executed at once (without writing the
    /// intermediate result to a part).
    ///
    /// Leader replica records its decisions to the replication log (/log directory in ZK) in the form of
    /// MUTATE_PART entries and all replicas then execute them in the background pool
    /// (see MutateTask class). When a replica encounters a MUTATE_PART command, it is
    /// guaranteed that the corresponding mutation entry is already loaded (when we pull entries from
    /// replication log into the replica queue, we also load mutation entries). Note that just as with merges
    /// the replica can decide not to do the mutation locally and fetch the mutated part from another replica
    /// instead.
    ///
    /// Mutations of individual parts are in fact pretty similar to merges, e.g. their assignment and execution
    /// is governed by the same storage_settings. TODO: support a single "merge-mutation" operation when the data
    /// read from the the source parts is first mutated on the fly to some uniform mutation version and then
    /// merged to a resulting part.
    ///
    /// After all needed parts are mutated (i.e. all active parts have the mutation version greater than
    /// the version of this mutation), the mutation is considered done and can be deleted.

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::mutate");
    stopDelayingMergesAfterStartup();
    delayMutationOrThrowIfNeeded(&partial_shutdown_event, query_context);

    /// Fail closed before creating the mutation entry: this replica does not execute mutations,
    /// so a synchronous wait cannot observe mutation failures on the replicas that execute them
    /// and would hang if the mutation fails (see waitMutationToFinishOnReplicas).
    if (query_context->getSettingsRef()[Setting::mutations_sync] > 0
        && (*getSettings())[MergeTreeSetting::always_fetch_mutated_part])
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Synchronous mutation (mutations_sync = {}) is not supported on a replica with the "
            "'always_fetch_mutated_part' setting enabled: such a replica does not execute mutations, and "
            "mutation failures on the replicas executing them cannot be observed here, so the wait would "
            "hang if the mutation fails. Use mutations_sync = 0, or issue the mutation on a replica "
            "that executes mutations.",
            query_context->getSettingsRef()[Setting::mutations_sync].value);

    ReplicatedMergeTreeMutationEntry mutation_entry;
    mutation_entry.source_replica = replica_name;
    mutation_entry.commands = commands;

    /// Resolve the partitions of the scoped commands (`... IN PARTITION p`) once, with the submitting
    /// query's context, and replace each partition expression in the command text with the `ID '...'`
    /// it resolved to. The entry written to `/mutations` then names exactly these partitions: every
    /// replica, the block numbers allocated below, and every later reload agree on them, and none of
    /// them evaluates the user's partition expression again.
    resolvePartitionIdsOfScopedCommands(mutation_entry.commands, query_context);

    const String mutations_path = zkutil::joinZooKeeperPath(zookeeper_path, "mutations");
    const auto zookeeper = getZooKeeper();

    /// Update the mutations_path node when creating the mutation and check its version to ensure that
    /// nodes for mutations are created in the same order as the corresponding block numbers.
    /// Should work well if the number of concurrent mutation requests is small.
    while (true)
    {
        if (shutdown_called || partial_shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot assign mutation because shutdown called");

        Coordination::Stat mutations_stat;
        zookeeper->get(mutations_path, &mutations_stat);

        PartitionBlockNumbersHolder partition_block_numbers_holder =
                allocateBlockNumbersInAffectedPartitions(mutation_entry.commands, CommittingBlock::Op::Mutation, query_context, zookeeper);

        mutation_entry.block_numbers = partition_block_numbers_holder.getBlockNumbers();
        mutation_entry.create_time = time(nullptr);

        /// The following version check guarantees the linearizability property for any pair of mutations:
        /// mutation with higher sequence number is guaranteed to have higher block numbers in every partition
        /// (and thus will be applied strictly according to sequence numbers of mutations)
        Coordination::Requests requests;
        requests.emplace_back(zkutil::makeSetRequest(mutations_path, String(), mutations_stat.version));
        requests.emplace_back(zkutil::makeCreateRequest(
            mutations_path + "/", mutation_entry.toString(), zkutil::CreateMode::PersistentSequential));

        if (auto txn = query_context->getZooKeeperMetadataTransaction())
            txn->moveOpsTo(requests);

        Coordination::Responses responses;
        Coordination::Error rc = zookeeper->tryMulti(requests, responses);

        partition_block_numbers_holder.reset();

        if (rc == Coordination::Error::ZOK)
        {
            const String & path_created =
                dynamic_cast<const Coordination::CreateResponse *>(responses[1].get())->path_created;
            mutation_entry.znode_name = path_created.substr(path_created.find_last_of('/') + 1);
            LOG_TRACE(log, "Created mutation with ID {} (data versions: {})",
                      mutation_entry.znode_name, mutation_entry.getBlockNumbersForLogs());
            break;
        }
        if (rc == Coordination::Error::ZBADVERSION)
        {
            /// Cannot retry automatically, because some zookeeper ops were lost on the first attempt. Will retry on DDLWorker-level.
            if (query_context->getZooKeeperMetadataTransaction())
                throw Exception(
                    ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Cannot execute alter, because mutations version was suddenly changed due "
                    "to concurrent alter");
            LOG_TRACE(log, "Version conflict when trying to create a mutation node, retrying...");
            continue;
        }
        throw Coordination::Exception::fromMessage(rc, "Unable to create a mutation znode");
    }

    merge_selecting_task->schedule();

    const UInt64 mutations_sync = query_context->getSettingsRef()[Setting::mutations_sync];
    if (mutations_sync > 0)
        FailPointInjection::pauseFailPoint(FailPoints::rmt_mutate_pause_before_wait);

    waitMutation(mutation_entry.znode_name, mutations_sync);
}

void StorageReplicatedMergeTree::waitMutation(const String & znode_name, size_t mutations_sync) const
{
    if (!mutations_sync)
        return;

    /// we have to wait
    auto zookeeper = getZooKeeper();
    Strings replicas;
    if (mutations_sync == 2 || mutations_sync == 3) /// wait for all replicas or only for the active ones
    {
        replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
        /// This replica should be first, to ensure that the mutation will be loaded into memory
        for (auto it = replicas.begin(); it != replicas.end(); ++it)
        {
            if (*it == replica_name)
            {
                std::iter_swap(it, replicas.begin());
                break;
            }
        }
    }
    else if (mutations_sync == 1) /// just wait for ourself
        replicas.push_back(replica_name);

    waitMutationToFinishOnReplicas(replicas, znode_name, /*only_active=*/ mutations_sync == 3);
}

std::vector<MergeTreeMutationStatus> StorageReplicatedMergeTree::getMutationsStatus() const
{
    return queue.getMutationsStatus();
}

CancellationCode StorageReplicatedMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::killMutation");
    assertNotReadonly();

    zkutil::ZooKeeperPtr zookeeper = getZooKeeperAndAssertNotReadonly();

    LOG_INFO(log, "Killing mutation {}", mutation_id);

    auto mutation_entry = queue.removeMutation(zookeeper, mutation_id);
    if (!mutation_entry)
        return CancellationCode::NotFound;

    /// After this point no new part mutations will start and part mutations that still exist
    /// in the queue will be skipped.

    /// Cancel already running part mutations.
    for (const auto & pair : mutation_entry->block_numbers)
    {
        const String & partition_id = pair.first;
        Int64 block_number = pair.second;
        getContext()->getMergeList().cancelPartMutations(getStorageID(), partition_id, block_number);
    }
    return CancellationCode::CancelSent;
}

bool StorageReplicatedMergeTree::haveCommittingOps(const CommittingBlocks & committing_blocks, PartitionIdToMaxBlockPtr partitions, const std::set<CommittingBlock::Op> & ops) const
{
    {
        std::lock_guard lock(queue.state_mutex);

        for (const auto & [partition_id, _] : *partitions)
        {
            /// It is the case when block numbers for committing operatrion is allocated
            /// but node for virtual parts in partition is not created. It may happen on
            /// the first insert into partition.
            if (!committing_blocks.contains(partition_id) && !queue.current_parts.hasPartitionId(partition_id))
                return true;
        }
    }

    for (const auto & [partition_id, blocks] : committing_blocks)
    {
        auto it = partitions->find(partition_id);
        if (it == partitions->end())
            continue;

        Int64 max_block_number = it->second;

        for (const auto block : blocks)
        {
            if (block.number >= max_block_number)
                break;

            if (block.op == CommittingBlock::Op::Unknown || ops.contains(block.op))
                return true;
        }
    }

    NameSet currently_loading_part_names;
    bool need_wait_updates = ops.contains(CommittingBlock::Op::Update);

    {
        std::lock_guard lock(currently_fetching_parts_mutex);
        currently_loading_part_names = currently_fetching_parts;
    }

    /// Part may be loading by concurrent update of virtual parts.
    /// In that case it will be neither in virtual parts nor in committing blocks.
    /// So check also currently loading parts.
    for (const auto & part_name : currently_loading_part_names)
    {
        auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
        auto it = partitions->find(info.getPartitionId());

        if (it != partitions->end() && info.getDataVersion() < it->second)
            return true;

        if (need_wait_updates && partitions->contains(info.getOriginalPartitionId()))
            return true;
    }

    return false;
}

void StorageReplicatedMergeTree::waitForCommittingOpsToFinish(zkutil::ZooKeeperPtr zookeeper, PartitionIdToMaxBlockPtr partitions, const std::set<CommittingBlock::Op> & ops, size_t backoff_ms, size_t sync_timeout_ms)
{
    /// Nothing sets an event on cancellation and the wait is not driven by the pipeline, so `KILL QUERY`
    /// and `max_execution_time` are noticed only if the query status is asked explicitly, once per poll.
    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
    {
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElementSafe();
    }

    while (true)
    {
        /// Throws with `timeout_overflow_mode = 'break'` too: an update has no partial result to return,
        /// and the rows that arrived during the wait would stay unpatched. The trailing
        /// `waitForProcessingQueue` throws in the same query as well.
        if (process_list_element)
            process_list_element->checkTimeLimit(OverflowMode::THROW);

        std::optional<PartitionIdsHint> partition_ids_hint;
        auto committing_blocks = getCommittingBlocks(zookeeper, zookeeper_path, partition_ids_hint, /*with_data=*/ true);

        if (haveCommittingOps(committing_blocks, partitions, ops))
        {
            LOG_DEBUG(log, "Have uncommitted operations with allocated block number. Will retry updating committing blocks in {} ms", backoff_ms);
            std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
            continue;
        }

        break;
    }

    if (!waitForProcessingQueue(sync_timeout_ms, SyncReplicaMode::LIGHTWEIGHT, {}))
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Failed to sync replica with timeout {}", sync_timeout_ms);
}

QueryPipeline StorageReplicatedMergeTree::updateLightweight(const MutationCommands & original_commands, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::updateLightweight");
    auto context_copy = Context::createCopy(query_context);
    const auto zookeeper = getZooKeeperAndAssertNotReadonly();
    stopDelayingMergesAfterStartup();

    /// Resolve the partitions of the scoped commands once, as in `mutate`: the block numbers are
    /// allocated in the partitions they name, and the patch is produced from the same commands, so
    /// both steps agree on the partitions without evaluating the partition expression twice.
    MutationCommands commands = original_commands;
    resolvePartitionIdsOfScopedCommands(commands, query_context);

    LightweightUpdateHolderInKeeper update_holder;
    update_holder.zookeeper = zookeeper;
    update_holder.lock = getLockForLightweightUpdateInKeeper(commands, query_context, zookeeper, zookeeper_path);
    update_holder.partition_block_numbers = allocateBlockNumbersInAffectedPartitions(commands, CommittingBlock::Op::Update, query_context, zookeeper);

    fiu_do_on(FailPoints::rmt_lightweight_update_sleep_after_block_allocation,
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(3000));
    });

    const auto & block_numbers = update_holder.partition_block_numbers.getBlockNumbers();
    auto partitions = std::make_shared<PartitionIdToMaxBlock>(block_numbers.begin(), block_numbers.end());
    context_copy->setPartitionIdToMaxBlock(getStorageID().uuid, std::move(partitions));

    /// Updates currently don't work with parallel replicas.
    context_copy->setSetting("max_parallel_replicas", Field(1));

    if (query_context->getSettingsRef()[Setting::update_sequential_consistency])
    {
        static constexpr size_t backoff_ms = 50;
        auto sync_timeout = query_context->getSettingsRef()[Setting::receive_timeout].totalMilliseconds();

        std::set<CommittingBlock::Op> ops{CommittingBlock::Op::NewPart, CommittingBlock::Op::Mutation};
        waitForCommittingOpsToFinish(zookeeper, context_copy->getPartitionIdToMaxBlock(getStorageID().uuid), ops, backoff_ms, sync_timeout);
    }
    else
    {
        /// The wait above pulls the mutations into the queue. Without it, a mutation that has a block number but is not
        /// created in Keeper yet is not seen below, like the other committing operations this setting does not wait for.
        queue.updateMutations(zookeeper);
    }

    /// The patch of the update would store the values of `_block_number` and `_block_offset` of the parts the mutation has
    /// not rewritten yet, and it would be applied to the rewritten parts, which have other values: to other rows or to none.
    auto metadata_snapshot_handle = getInMemoryMetadataPtr(context_copy, false);
    StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;
    if (auto mutations = queue.getUnfinishedClearsOfBlockColumns(*context_copy->getPartitionIdToMaxBlock(getStorageID().uuid), *metadata_snapshot);
        !mutations.empty())
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot execute a lightweight update, because mutation {} that clears columns `_block_number` and `_block_offset` "
            "is not finished. Wait until it finishes, or kill it", fmt::join(mutations, ", "));
    }

    /// With `enable_shared_storage_snapshot_in_query` the update reads with the snapshot of this table
    /// cached for the whole query. Anything analyzed before this point may have cached one: the pruning
    /// analysis in `allocateBlockNumbersInAffectedPartitions`, or the validation of `IN` operands in
    /// `InterpreterUpdateQuery`. Such a snapshot predates the wait for committing inserts above, so the
    /// parts that arrived during the wait would be invisible to the update and their rows would stay
    /// unchanged. Discard it, so that the update and its subqueries share a snapshot taken now.
    discardSharedStorageSnapshot(context_copy);

    auto [pipeline, patch_metadata] = updateLightweightImpl(commands, context_copy);

    auto sink = std::make_shared<ReplicatedMergeTreeSinkPatch>(
        *this,
        std::move(patch_metadata),
        std::move(update_holder),
        context_copy);

    chassert(!pipeline.completed());
    pipeline.complete(std::move(sink));
    return std::move(pipeline);
}

size_t StorageReplicatedMergeTree::clearOldPartsAndRemoveFromZK()
{
    auto table_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
    auto zookeeper = getZooKeeper();

    /// Now these parts are in Deleting state. If we fail to remove some of them we must roll them back to Outdated state.
    /// Otherwise they will not be deleted.
    DataPartsVector parts = grabOldParts();
    size_t total_parts_to_remove = parts.size();
    if (parts.empty())
        return total_parts_to_remove;

    NOEXCEPT_SCOPE({ clearOldPartsAndRemoveFromZKImpl(zookeeper, std::move(parts)); });
    return total_parts_to_remove;
}

void StorageReplicatedMergeTree::clearOldPartsAndRemoveFromZKImpl(zkutil::ZooKeeperPtr zookeeper, DataPartsVector && parts)
{
    DataPartsVector parts_to_delete_only_from_filesystem;    // Only duplicates
    DataPartsVector parts_to_delete_completely;              // All parts except duplicates
    DataPartsVector parts_to_retry_deletion;                 // Parts that should be retried due to network problems
    DataPartsVector parts_to_remove_from_filesystem;         // Parts removed from ZK

    for (const auto & part : parts)
    {
        /// Broken part can be removed from zk by removePartAndEnqueueFetch(...) only.
        /// Removal without enqueueing a fetch leads to intersecting parts.
        if (part->is_duplicate || part->is_unexpected_local_part)
        {
            LOG_WARNING(log, "Will not remove part {} from ZooKeeper (is_duplicate: {}, is_unexpected_local_part: {})",
                        part->name, part->is_duplicate, part->is_unexpected_local_part);
            parts_to_delete_only_from_filesystem.emplace_back(part);
        }
        else
            parts_to_delete_completely.emplace_back(part);
    }
    parts.clear();

    /// Delete duplicate parts from filesystem
    if (!parts_to_delete_only_from_filesystem.empty())
    {
        /// It can happen that some error appear during part removal from FS.
        /// In case of such exception we have to change state of failed parts from Deleting to Outdated.
        /// Otherwise nobody will try to remove them again (see grabOldParts).
        clearPartsFromFilesystemAndRollbackIfError(parts_to_delete_only_from_filesystem, "old duplicate");
    }

    /// Delete normal parts from ZooKeeper
    NameSet part_names_to_retry_deletion;
    try
    {
        Strings part_names_to_delete_completely;
        for (const auto & part : parts_to_delete_completely)
            part_names_to_delete_completely.emplace_back(part->name);

        LOG_DEBUG(log, "Removing {} old parts from ZooKeeper", parts_to_delete_completely.size());
        removePartsFromZooKeeper(zookeeper, part_names_to_delete_completely, &part_names_to_retry_deletion);
    }
    catch (...)
    {
        LOG_ERROR(log, "There is a problem with deleting parts from ZooKeeper: {}", getCurrentExceptionMessage(true));
    }

    /// Part names that were reliably deleted from ZooKeeper should be deleted from filesystem
    auto num_reliably_deleted_parts = parts_to_delete_completely.size() - part_names_to_retry_deletion.size();
    LOG_DEBUG(log, "Removed {} old parts from ZooKeeper. Removing them from filesystem.", num_reliably_deleted_parts);

    /// Delete normal parts on two sets
    for (auto & part : parts_to_delete_completely)
    {
        if (!part_names_to_retry_deletion.contains(part->name))
            parts_to_remove_from_filesystem.emplace_back(part);
        else
            parts_to_retry_deletion.emplace_back(part);
    }

    /// Will retry deletion
    if (!parts_to_retry_deletion.empty())
    {
        rollbackDeletingParts(parts_to_retry_deletion);
        LOG_DEBUG(log, "Will retry deletion of {} parts in the next time", parts_to_retry_deletion.size());
    }


    /// Remove parts from filesystem and finally from data_parts
    if (!parts_to_remove_from_filesystem.empty())
    {
        /// It can happen that some error appear during part removal from FS.
        /// In case of such exception we have to change state of failed parts from Deleting to Outdated.
        /// Otherwise nobody will try to remove them again (see grabOldParts).
        clearPartsFromFilesystemAndRollbackIfError(parts_to_remove_from_filesystem, "old");
    }
}


void StorageReplicatedMergeTree::forcefullyRemoveBrokenOutdatedPartFromZooKeeperBeforeDetaching(const String & part_name)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::forcefullyRemoveBrokenOutdatedPartFromZooKeeperBeforeDetaching");
    /// An outdated part is broken and we are going to move it do detached/
    /// But we need to remove it from ZooKeeper as well. Otherwise it will be considered as "lost forever".

    /// Since the part is Outdated, it should be safe to remove it, but it's still dangerous.
    /// It could became Outdated because it was merged/mutated (so we have a covering part) or because it was dropped.
    /// But DROP [PART]ITION waits for all Outdated parts to be loaded, so it's not the case.

    bool exists = false;
    String part_path = replica_path + "/parts/" + part_name;
    const auto & settings = getContext()->getSettingsRef();
    ZooKeeperRetriesInfo retries_info{
        settings[Setting::keeper_max_retries], settings[Setting::keeper_retry_initial_backoff_ms], settings[Setting::keeper_retry_max_backoff_ms], nullptr};
    ZooKeeperRetriesControl retries_ctl("outdatedPartExists", log.load(), retries_info);

    retries_ctl.retryLoop([&]() { exists = getZooKeeper()->exists(part_path); });
    if (!exists)
        return;

    auto part = getActiveContainingPart(part_name);
    if (!part)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Outdated part {} is broken and going to be detached, "
                        "but there's no active covering part, so we are not sure that it can be safely removed from ZooKeeper "
                        "(path: {})", part_name, part_path);

    LOG_WARNING(log, "Outdated part {} is broken and going to be detached, removing it from ZooKeeper. The part is covered by {}",
                part_name, part->name);
    removePartsFromZooKeeperWithRetries({part_name}, /* infinite retries */ 0);
}

void StorageReplicatedMergeTree::removePartsFromZooKeeperWithRetries(PartsToRemoveFromZooKeeper & parts, size_t max_retries)
{
    Strings part_names_to_remove;
    for (const auto & part : parts)
        part_names_to_remove.emplace_back(part.getPartName());

    removePartsFromZooKeeperWithRetries(part_names_to_remove, max_retries);
}

void StorageReplicatedMergeTree::removePartsFromZooKeeperWithRetries(const Strings & part_names, size_t max_retries)
{
    auto zookeeper = getZooKeeper();
    NameSet parts_to_retry_set;
    removePartsFromZooKeeper(zookeeper, part_names, &parts_to_retry_set);

    size_t num_tries = 0;
    while (!parts_to_retry_set.empty() && (max_retries == 0 || num_tries < max_retries))
    {
        zookeeper = getZooKeeper();
        Strings parts_to_retry;
        std::move(parts_to_retry_set.begin(), parts_to_retry_set.end(), std::back_inserter(parts_to_retry));
        parts_to_retry_set.clear();
        removePartsFromZooKeeper(zookeeper, parts_to_retry, &parts_to_retry_set);
        ++num_tries;
    }

    if (!parts_to_retry_set.empty())
        throw Exception(ErrorCodes::UNFINISHED, "Failed to remove {} parts from ZooKeeper after {} retries", parts_to_retry_set.size(), num_tries);
}

void StorageReplicatedMergeTree::removePartsFromZooKeeper(
    zkutil::ZooKeeperPtr & zookeeper, const Strings & part_names, NameSet * parts_should_be_retried)
try
{
    Strings exists_paths;
    std::vector<std::future<Coordination::MultiResponse>> remove_futures;
    exists_paths.reserve(part_names.size());
    remove_futures.reserve(part_names.size());
    /// Exception can be thrown from loop
    /// if zk session will be dropped
    for (const String & part_name : part_names)
    {
        exists_paths.emplace_back(zkutil::joinZooKeeperPath(replica_path, "parts", part_name));
    }

    auto exists_results = zookeeper->exists(exists_paths);

    for (size_t i = 0; i < part_names.size(); ++i)
    {
        auto exists_resp = exists_results[i];
        if (exists_resp.error == Coordination::Error::ZOK)
        {
            Coordination::Requests ops;
            getRemovePartFromZooKeeperOps(part_names[i], ops, exists_resp.stat.numChildren > 0);
            remove_futures.emplace_back(zookeeper->asyncTryMultiNoThrow(ops));
        }
        else
        {
            LOG_DEBUG(log, "There is no part {} in ZooKeeper, it was only in filesystem", part_names[i]);
            // emplace invalid future so that the total number of futures is the same as part_names.size();
            remove_futures.emplace_back();
        }
    }

    for (size_t i = 0; i < remove_futures.size(); ++i)
    {
        auto & future = remove_futures[i];

        if (!future.valid())
            continue;

        auto response = future.get();
        if (response.error == Coordination::Error::ZOK)
            continue;

        if (response.error == Coordination::Error::ZNONODE)
        {
            LOG_DEBUG(log, "There is no part {} in ZooKeeper, it was only in filesystem", part_names[i]);
        }
        else
        {
            if (parts_should_be_retried)
                parts_should_be_retried->insert(part_names[i]);

            if (!Coordination::isHardwareError(response.error))
                LOG_WARNING(log, "Cannot remove part {} from ZooKeeper: {}", part_names[i], Coordination::errorMessage(response.error));
        }
    }
}
catch (...)
{
    if (parts_should_be_retried)
        parts_should_be_retried->insert(part_names.begin(), part_names.end());
    throw;
}

void StorageReplicatedMergeTree::clearLockedBlockNumbersInPartition(
    zkutil::ZooKeeper & zookeeper, const String & partition_id, Int64 min_block_num, Int64 max_block_num)
{
    /// Imagine that some INSERT query has allocated block number 42, but it's still in progress.
    /// Some DROP PARTITION query gets block number 43 and commits DROP_RANGE all_0_42_999_999.
    /// And after that INSERT commits GET_PART all_42_42_0. Oops, intersecting parts.
    /// So we have to either wait for unfinished INSERTs or cancel them.
    /// It's totally fine to cancel since we are going to remove data anyway.
    /// We can safely cancel INSERT query by removing its ephemeral block number.
    /// Usually it's bad idea to remove ephemeral nodes owned by someone else,
    /// but INSERTs remove such nodes atomically with part commit, so INSERT will fail if node does not exist.

    String partition_path = zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers", partition_id);
    Strings queries_in_progress = zookeeper.getChildren(partition_path);
    if (queries_in_progress.empty())
        return;

    Strings paths_to_get;
    for (const auto & block : queries_in_progress)
    {
        if (!startsWith(block, "block-"))
            continue;
        Int64 block_number = parse<Int64>(block.substr(strlen("block-")));
        if (min_block_num <= block_number && block_number <= max_block_num)
            paths_to_get.push_back(zkutil::joinZooKeeperPath(partition_path, block));
    }

    auto results = zookeeper.tryGet(paths_to_get);
    for (size_t i = 0; i < paths_to_get.size(); ++i)
    {
        auto & result = results[i];

        /// The query already finished
        if (result.error == Coordination::Error::ZNONODE)
            continue;

        /// The query is not an insert (it does not have block_id)
        if (result.data.ends_with(EphemeralLockInZooKeeper::LEGACY_LOCK_OTHER))
            continue;

        if (result.data.ends_with(EphemeralLockInZooKeeper::LEGACY_LOCK_INSERT))
        {
            /// Remove block number, so insert will fail to commit (it will try to remove this node too)
            LOG_WARNING(log, "Some query is trying to concurrently insert block {}, will cancel it", paths_to_get[i]);
            zookeeper.tryRemove(paths_to_get[i]);
        }
        else
        {
            constexpr const char * old_version_warning = "Ephemeral lock {} (referencing {}) is created by a replica "
                "that running old version of ClickHouse (< 22.11). Cannot remove it, will wait for this lock to disappear. "
                "Upgrade remaining hosts in the cluster to address this warning.";
            constexpr const char * new_version_warning = "Ephemeral lock {} has unexpected content ({}), "
                "probably it is created by a replica that running newer version of ClickHouse. "
                "Cannot remove it, will wait for this lock to disappear. Upgrade remaining hosts in the cluster to address this warning.";

            if (auto op = deserializeCommittingBlockOpFromString(result.data); op != CommittingBlock::Op::Unknown)
                LOG_INFO(log, "Block {} is locked by a concurrent {} operation, will wait for it to finish", paths_to_get[i], op);
            else if (result.data.starts_with(zookeeper_path + EphemeralLockInZooKeeper::LEGACY_LOCK_PREFIX))
                LOG_WARNING(log, old_version_warning, paths_to_get[i], result.data);
            else
                LOG_WARNING(log, new_version_warning, paths_to_get[i], result.data);

            Stopwatch time_waiting;
            const Int64 timeout = getContext()->getSettingsRef()[Setting::lock_acquire_timeout].totalSeconds();
            const auto & stop_waiting
                = [this, &time_waiting, &timeout]() { return partial_shutdown_called || (timeout < Int64(time_waiting.elapsedSeconds())); };

            if (!zookeeper.waitForDisappear(paths_to_get[i], stop_waiting))
                throw Exception(
                    ErrorCodes::TIMEOUT_EXCEEDED, "Path {} does not disappear, timed out after {} seconds", paths_to_get[i], timeout);
        }
    }
}

void StorageReplicatedMergeTree::getClearBlocksInPartitionOps(
    Coordination::Requests & ops, zkutil::ZooKeeper & zookeeper, const String & partition_id, Int64 min_block_num, Int64 max_block_num)
{
    getClearBlocksInPartitionOpsImpl(ops, zookeeper, partition_id, min_block_num, max_block_num, "blocks");
    getClearBlocksInPartitionOpsImpl(ops, zookeeper, partition_id, min_block_num, max_block_num, "async_blocks");
    getClearBlocksInPartitionOpsImpl(ops, zookeeper, partition_id, min_block_num, max_block_num, "deduplication_hashes");
}

/// A deduplication node belongs to the blocks range if it stores no part name or the name of a part inside the range.
static bool isDeduplicationNodeInRange(const String & data, MergeTreeDataFormatVersion format_version, Int64 min_block_num, Int64 max_block_num)
{
    const auto part_info = MergeTreePartInfo::tryParsePartName(data, format_version);
    return !part_info || (min_block_num <= part_info->min_block && part_info->max_block <= max_block_num);
}

void StorageReplicatedMergeTree::getClearBlocksInPartitionOpsImpl(
    Coordination::Requests & ops, zkutil::ZooKeeper & zookeeper, const String & partition_id, Int64 min_block_num, Int64 max_block_num, const String & blocks_dir_name)
{
    Strings blocks;
    if (Coordination::Error::ZOK != zookeeper.tryGetChildren(zkutil::joinZooKeeperPath(zookeeper_path, blocks_dir_name), blocks))
        throw Exception(ErrorCodes::NOT_FOUND_NODE, "Node {}/{} doesn't exist", zookeeper_path, blocks_dir_name);

    String partition_prefix = partition_id + "_";
    Strings paths_to_get;

    for (const String & block_id : blocks)
        if (startsWith(block_id, partition_prefix))
            paths_to_get.push_back(zkutil::joinZooKeeperPath(zookeeper_path, blocks_dir_name, block_id));

    LOG_DEBUG(
        log,
        "getClearBlocksInPartitionOpsImpl found {} blocks in partition {}, parts range: {} - {}",
        paths_to_get.size(),
        partition_id,
        min_block_num,
        max_block_num);

    auto results = zookeeper.tryGet(paths_to_get);

    for (size_t i = 0; i < paths_to_get.size(); ++i)
    {
        const String & path = paths_to_get[i];
        auto & result = results[i];

        if (result.error == Coordination::Error::ZNONODE)
            continue;

        ReadBufferFromString buf(result.data);

        if (isDeduplicationNodeInRange(result.data, format_version, min_block_num, max_block_num))
            ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
    }
}

void StorageReplicatedMergeTree::clearBlocksInPartition(
    zkutil::ZooKeeper & zookeeper, const String & partition_id, Int64 min_block_num, Int64 max_block_num)
{
    Coordination::Requests delete_requests;
    getClearBlocksInPartitionOps(delete_requests, zookeeper, partition_id, min_block_num, max_block_num);

    /// Send removals in batches to avoid exceeding ZooKeeper's maximum message size.
    static constexpr size_t max_batches_in_flight = 16;

    struct BatchInFlight
    {
        std::span<const Coordination::RequestPtr> ops;
        std::future<Coordination::MultiResponse> future;
    };

    std::deque<BatchInFlight> in_flight;
    size_t num_deleted = 0;
    size_t num_failed = 0;

    auto wait_oldest = [&]
    {
        auto batch = std::move(in_flight.front());
        auto response = batch.future.get();
        in_flight.pop_front();

        if (response.error == Coordination::Error::ZOK)
        {
            num_deleted += batch.ops.size();
            return;
        }

        if (!Coordination::isUserError(response.error))
            throw zkutil::KeeperException(response.error);

        /// One concurrently removed node fails the whole `Multi`, and an insert outside of the range can create a removed node again.
        Strings paths;
        paths.reserve(batch.ops.size());
        for (const auto & op : batch.ops)
            paths.push_back(op->getPath());

        auto nodes = zookeeper.tryGet(paths);

        /// A node created again by an insert has another `czxid`, so with `CheckStat` only the node that was read is removed.
        const bool check_stat = zookeeper.isFeatureEnabled(DB::KeeperFeatureFlag::CHECK_STAT);
        auto make_remove_ops = [&](size_t i)
        {
            Coordination::Requests ops;
            if (check_stat)
                ops.emplace_back(zkutil::makeCheckRequest(paths[i], /*version=*/ -1, /*not_exists=*/ false, Coordination::Stat{
                    .czxid = nodes[i].stat.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = -1,
                    .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1}));
            ops.emplace_back(zkutil::makeRemoveRequest(paths[i], -1));
            return ops;
        };

        std::vector<std::pair<size_t, zkutil::ZooKeeper::FutureMulti>> futures;
        futures.reserve(paths.size());
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (nodes[i].error == Coordination::Error::ZNONODE)
                continue;
            if (isDeduplicationNodeInRange(nodes[i].data, format_version, min_block_num, max_block_num))
                futures.emplace_back(i, zookeeper.asyncTryMultiNoThrow(make_remove_ops(i)));
        }

        for (auto & [i, future] : futures)
        {
            auto error = future.get().error;
            if (error == Coordination::Error::ZNOTEMPTY)
            {
                zookeeper.tryRemoveChildrenRecursive(paths[i]);
                Coordination::Responses responses;
                error = zookeeper.tryMulti(make_remove_ops(i), responses);
            }

            if (error == Coordination::Error::ZOK)
                ++num_deleted;
            else if (!Coordination::isUserError(error))
                throw zkutil::KeeperException::fromPath(error, paths[i]);
            else if (error != Coordination::Error::ZNONODE && error != Coordination::Error::ZBADVERSION)
            {
                LOG_WARNING(log, "Error while deleting ZooKeeper path `{}`: {}, ignoring.", paths[i], error);
                ++num_failed;
            }
        }
    };

    for (size_t batch_start = 0; batch_start < delete_requests.size(); batch_start += zkutil::MULTI_BATCH_SIZE)
    {
        if (in_flight.size() >= max_batches_in_flight)
            wait_oldest();

        size_t batch_end = std::min(batch_start + zkutil::MULTI_BATCH_SIZE, delete_requests.size());
        std::span batch_ops(delete_requests.begin() + batch_start, delete_requests.begin() + batch_end);
        in_flight.push_back({batch_ops, zookeeper.asyncTryMultiNoThrow(batch_ops)});
    }

    while (!in_flight.empty())
        wait_oldest();

    deduplication_hashes_cache.truncate();

    LOG_TRACE(log, "Deleted {} deduplication block IDs in partition ID {} in range [{}, {}], {} deletions failed",
              num_deleted, partition_id, min_block_num, max_block_num, num_failed);
}

void StorageReplicatedMergeTree::replacePartitionFrom(
    const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::replacePartitionFrom");
    assertNotReadonly();
    /// First argument is true, because we possibly will add new data to current table.
    auto lock1 = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    auto lock2 = source_table->lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    const auto storage_settings_ptr = getSettings();
    const auto source_metadata_snapshot = source_table->getInMemoryMetadataPtr(query_context, false);
    const auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);

    /// `ATTACH PARTITION ... FROM` accepts a source table with a different partition key if it is more granular,
    /// see `getPartitionOfAdoptedParts`. `REPLACE PARTITION` does not: it would replace a partition of this table
    /// with a part of it.
    const MergeTreeData & src_data = checkStructureAndGetMergeTreeData(
        source_table, source_metadata_snapshot, metadata_snapshot, /*allow_different_partition_key=*/ !replace);
    const bool different_partition_key = !hasSamePartitionKey(*source_metadata_snapshot, *metadata_snapshot);

    /// The partition IDs of the source table.
    std::unordered_set<String> partitions;
    if (partition->as<ASTPartition>()->all)
    {
        if (replace)
            throw DB::Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support DROP/DETACH/ATTACH PARTITION ALL currently");

        /// Patch parts cannot be copied to another table. Partitions with unapplied patches are rejected by `replacePartitionFromImpl`.
        partitions = src_data.getAllPartitionIds();
        std::erase_if(partitions, isPatchPartitionId);
    }
    else
    {
        partitions = std::unordered_set<String>();
        /// The partition is a partition of the source table, which matters if the partition keys are different.
        partitions.emplace((different_partition_key ? src_data : *this).getPartitionIDFromQuery(partition, query_context));
    }
    LOG_INFO(log, "Will try to attach {} partitions", partitions.size());

    if (partitions.empty())
        return;

    /// With a different partition key, the partition of this table may be not found for a partition of the source table.
    /// The partitions are attached one by one, so the parts of all partitions are taken and checked here, before anything
    /// is attached, and exactly these parts are attached: an `INSERT` into the source table after that changes nothing.
    std::unordered_map<String, AdoptedSourcePartition> adopted_source_partitions;
    if (different_partition_key)
    {
        for (const auto & partition_id : partitions)
        {
            DataPartsVector src_parts;
            DataPartsVector src_patch_parts;
            {
                auto parts_lock = src_data.readLockParts();
                src_parts = src_data.getVisibleDataPartsVectorInPartition(query_context, partition_id, parts_lock);
                src_patch_parts = src_data.getPatchPartsVectorForPartition(partition_id, parts_lock);
            }

            auto command_name = fmt::format("ATTACH PARTITION {} FROM", partition_id);
            assertNoPatchesForParts(src_parts, src_patch_parts, command_name);
            src_data.assertNoUnappliedMetadataMutationsForParts(src_parts, source_metadata_snapshot, command_name);

            /// An empty part has no rows to attach, and no min-max index to find the partition with.
            std::erase_if(src_parts, [](const DataPartPtr & part) { return part->isEmpty(); });
            if (src_parts.empty())
                continue;

            auto adopted_partition = getPartitionOfAdoptedParts(src_parts, src_data, source_metadata_snapshot, *this, metadata_snapshot, query_context);
            adopted_source_partitions.emplace(partition_id, AdoptedSourcePartition{std::move(src_parts), std::move(adopted_partition)});
        }
    }

    const Stopwatch watch;
    ProfileEventsScope profile_events_scope;
    const auto zookeeper = getZooKeeperAndAssertNotReadonly();

    const bool zero_copy_enabled = (*storage_settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication]
                || (*src_data.getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication];

    using Entry = std::unique_ptr<ReplicatedMergeTreeLogEntryData>;
    std::vector<Entry> entries(partitions.size());
    size_t idx = 0;
    for (const auto & partition_id : partitions)
    {
        const AdoptedSourcePartition * adopted_source_partition = nullptr;
        if (different_partition_key)
        {
            auto it = adopted_source_partitions.find(partition_id);
            /// The partition has no rows.
            if (it == adopted_source_partitions.end())
            {
                ++idx;
                continue;
            }
            adopted_source_partition = &it->second;
        }

        entries[idx] = replacePartitionFromImpl(watch,
                profile_events_scope,
                metadata_snapshot,
                source_metadata_snapshot,
                src_data,
                partition_id,
                adopted_source_partition,
                zookeeper,
                replace,
                zero_copy_enabled,
                (*storage_settings_ptr)[MergeTreeSetting::always_use_copy_instead_of_hardlinks],
                query_context);
        ++idx;
    }

    /// Force execution of inserted log entries, because it could be delayed at BackgroundPool.
    background_operations_assignee.trigger();

    WatchEventByPath watch_events;
    for (const auto & entry : entries)
        if (entry)
            waitForLogEntryToBeProcessedIfNecessary(*entry, query_context, watch_events);
}

std::unique_ptr<ReplicatedMergeTreeLogEntryData> StorageReplicatedMergeTree::replacePartitionFromImpl(
    const Stopwatch & watch,
    ProfileEventsScope & profile_events_scope,
    const StorageMetadataPtr & metadata_snapshot,
    const StorageMetadataPtr & source_metadata_snapshot,
    const MergeTreeData & src_data,
    const String & src_partition_id,
    const AdoptedSourcePartition * adopted_source_partition,
    const ZooKeeperPtr & zookeeper,
    bool replace,
    const bool & zero_copy_enabled,
    const bool & always_use_copy_instead_of_hardlinks,
    const ContextPtr & query_context)
{
    DataPartsVector src_all_parts;

    /// The partition ID of this table. With a different partition key, the partition of the source table
    /// goes to one partition of this table, which is not the partition with the same ID.
    String partition_id = src_partition_id;
    const MergeTreePartition * adopted_partition = nullptr;

    if (adopted_source_partition)
    {
        /// The caller has taken and checked the parts.
        chassert(!replace);
        src_all_parts = adopted_source_partition->parts;
        adopted_partition = &adopted_source_partition->partition;
        partition_id = adopted_partition->getID(metadata_snapshot->getPartitionKey().sample_block);
    }
    else
    {
        DataPartsVector src_patch_parts;
        {
            /// NOTE: Some covered parts may be missing in src_all_parts if corresponding log entries are not executed yet.
            auto parts_lock = src_data.readLockParts();
            src_all_parts = src_data.getVisibleDataPartsVectorInPartition(query_context, src_partition_id, parts_lock);
            src_patch_parts = src_data.getPatchPartsVectorForPartition(src_partition_id, parts_lock);
        }

        auto command_name = fmt::format("{} PARTITION {} FROM", replace ? "REPLACE" : "ATTACH", src_partition_id);
        assertNoPatchesForParts(src_all_parts, src_patch_parts, command_name);
        src_data.assertNoUnappliedMetadataMutationsForParts(src_all_parts, source_metadata_snapshot, command_name);
    }

    LOG_DEBUG(log, "Cloning {} parts", src_all_parts.size());

    /// REPLACE PARTITION FROM a source that has no parts in the requested partition would
    /// silently drop the destination partition's data without writing anything in its place
    /// (see #23727). Reject by default; users who actually want this behavior must opt in via
    /// the `allow_replace_partition_from_empty_source` setting, or use `DROP PARTITION` instead.
    if (replace && src_all_parts.empty()
        && !query_context->getSettingsRef()[Setting::allow_replace_partition_from_empty_source])
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Source table {} has no parts in partition {}: refusing `REPLACE PARTITION` because it would "
            "silently drop the destination partition's data. "
            "Set `allow_replace_partition_from_empty_source = 1` to restore the previous behavior, "
            "or use `ALTER TABLE ... DROP PARTITION` if you intend to drop the destination data.",
            src_data.getStorageID().getNameForLogs(), src_partition_id);
    }

    std::optional<ZooKeeperMetadataTransaction> txn;
    if (auto query_txn = query_context->getZooKeeperMetadataTransaction())
        txn.emplace(query_txn->getZooKeeper(),
            query_txn->getDatabaseZooKeeperPath(),
            query_txn->isInitialQuery(),
            query_txn->getTaskZooKeeperPath());

    /// Retry if alter_partition_version changes
    for (size_t retry = 0; retry < 1000; ++retry)
    {
        DataPartsVector src_parts;
        MutableDataPartsVector dst_parts;
        std::vector<scope_guard> dst_parts_locks;
        std::vector<std::vector<std::string>> block_id_paths;
        Strings part_checksums;
        std::vector<EphemeralLockInZooKeeper> ephemeral_locks;
        String alter_partition_version_path = zookeeper_path + "/alter_partition_version";
        Coordination::Stat alter_partition_version_stat;
        zookeeper->get(alter_partition_version_path, &alter_partition_version_stat);

        /// Firstly, generate last block number and compute drop_range
        /// NOTE: Even if we make ATTACH PARTITION instead of REPLACE PARTITION drop_range will not be empty, it will contain a block.
        /// So, such case has special meaning, if drop_range contains only one block it means that nothing to drop.
        /// TODO why not to add normal DROP_RANGE entry to replication queue if `replace` is true?
        MergeTreePartInfo drop_range;
        std::optional<EphemeralLockInZooKeeper> delimiting_block_lock;
        bool partition_was_empty = !getFakePartCoveringAllPartsInPartition(partition_id, drop_range, delimiting_block_lock, true);
        if (replace && partition_was_empty)
        {
            /// Nothing to drop, will just attach new parts
            LOG_INFO(log, "Partition {} was empty, REPLACE PARTITION will work as ATTACH PARTITION FROM", drop_range.getPartitionId());
            replace = false;
        }

        if (!replace)
        {
            /// It's ATTACH PARTITION FROM, not REPLACE PARTITION. We have to reset drop range
            drop_range = makeDummyDropRangeForMovePartitionOrAttachPartitionFrom(partition_id);
        }

        chassert(replace == !LogEntry::ReplaceRangeEntry::isMovePartitionOrAttachFrom(drop_range));

        scope_guard intent_guard;
        if (replace)
        {
            queue.addDropReplaceIntent(drop_range);
            intent_guard = scope_guard{[this, my_drop_range = drop_range]() { queue.removeDropReplaceIntent(my_drop_range); }};

            getContext()->getMergeList().cancelInPartition(getStorageID(), drop_range.getPartitionId(), drop_range.max_block);
            queue.waitForCurrentlyExecutingOpsInRange(drop_range);
            {
                auto pause_checking_parts = part_check_thread.temporaryPause();
                part_check_thread.cancelRemovedPartsCheck(drop_range);
            }
        }

        String drop_range_fake_part_name = getPartNamePossiblyFake(format_version, drop_range);

        std::set<String> replaced_parts;
        for (const auto & src_part : src_all_parts)
        {
            /// We also make some kind of deduplication to avoid duplicated parts in case of ATTACH PARTITION
            /// Assume that merges in the partition are quite rare
            /// Save deduplication block ids with special prefix replace_partition

            if (!canReplacePartition(src_part))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Cannot replace partition '{}' because part '{}"
                                "' has inconsistent granularity with table", partition_id, src_part->name);

            String hash_hex = src_part->checksums.getTotalChecksumHex();
            const bool is_duplicated_part = replaced_parts.contains(hash_hex);
            replaced_parts.insert(hash_hex);

            if (replace)
                LOG_INFO(log, "Trying to replace {} with hash_hex {}", src_part->name, hash_hex);
            else
                LOG_INFO(log, "Trying to attach {} with hash_hex {}", src_part->name, hash_hex);

            std::vector<std::string> block_id_path = (replace || is_duplicated_part) ? std::vector<std::string>() : std::vector<std::string>{zkutil::joinZooKeeperPath(zookeeper_path, "blocks", partition_id + "_replace_from_" + hash_hex)};

            auto lock = allocateBlockNumber(
                partition_id,
                zookeeper,
                block_id_path);

            if (!lock.isLocked())
            {
                LOG_INFO(log, "Part {} (hash {}) has been already attached", src_part->name, hash_hex);
                continue;
            }

            UInt64 index = lock.getNumber();
            MergeTreePartInfo dst_part_info(partition_id, index, index, getLevelForAdoptedPart(src_data, src_part->info.level));

            IDataPartStorage::ClonePartParams clone_params
            {
                .copy_instead_of_hardlink = always_use_copy_instead_of_hardlinks || (zero_copy_enabled && src_part->isStoredOnRemoteDiskWithZeroCopySupport()),
                .metadata_version_to_write = metadata_snapshot->getMetadataVersion(),
                .invalidated_columns_to_write = IMergeTreeDataPart::getSystemColumnsToInvalidate(src_part->info),
                .temporary_data = query_context->getTempDataOnDisk(),
            };
            if (replace)
            {
                /// Replace can only work on the same disk
                auto [dst_part, part_lock] = cloneAndLoadDataPart(
                    src_part,
                    TMP_PREFIX_REPLACE_PARTITION_FROM,
                    dst_part_info,
                    metadata_snapshot,
                    clone_params,
                    query_context->getReadSettings(),
                    query_context->getWriteSettings(),
                    true/*must_on_same_disk*/);
                dst_parts.emplace_back(std::move(dst_part));
                dst_parts_locks.emplace_back(std::move(part_lock));
            }
            else
            {
                /// Attach can work on another disk
                auto [dst_part, part_lock] = cloneAndLoadDataPart(
                    src_part,
                    TMP_PREFIX_REPLACE_PARTITION_FROM,
                    dst_part_info,
                    metadata_snapshot,
                    clone_params,
                    query_context->getReadSettings(),
                    query_context->getWriteSettings(),
                    false/*must_on_same_disk*/,
                    adopted_partition);
                dst_parts.emplace_back(std::move(dst_part));
                dst_parts_locks.emplace_back(std::move(part_lock));
            }
            src_parts.emplace_back(src_part);
            ephemeral_locks.emplace_back(std::move(lock));
            block_id_paths.emplace_back(block_id_path);
            part_checksums.emplace_back(hash_hex);
        }

        auto entry = std::make_unique<ReplicatedMergeTreeLogEntryData>();
        {
            auto src_table_id = src_data.getStorageID();
            entry->type = ReplicatedMergeTreeLogEntryData::REPLACE_RANGE;
            entry->source_replica = replica_name;
            entry->create_time = time(nullptr);
            entry->replace_range_entry = std::make_shared<ReplicatedMergeTreeLogEntryData::ReplaceRangeEntry>();

            auto & entry_replace = *entry->replace_range_entry;
            entry_replace.drop_range_part_name = drop_range_fake_part_name;
            entry_replace.from_database = src_table_id.database_name;
            entry_replace.from_table = src_table_id.table_name;
            for (const auto & part : src_parts)
                entry_replace.src_part_names.emplace_back(part->name);
            for (const auto & part : dst_parts)
                entry_replace.new_part_names.emplace_back(part->name);
            for (const String & checksum : part_checksums)
                entry_replace.part_names_checksums.emplace_back(checksum);
            entry_replace.columns_version = -1;
        }

        if (replace)
        {
            /// Cancel concurrent inserts in range
            clearLockedBlockNumbersInPartition(*zookeeper, drop_range.getPartitionId(), drop_range.min_block, drop_range.max_block);
        }

        Coordination::Responses op_results;
        DataPartsVector parts_holder;

        try
        {
            Coordination::Requests ops;
            for (size_t i = 0; i < dst_parts.size(); ++i)
            {
                getCommitPartOps(ops, dst_parts[i], block_id_paths[i]);
                ephemeral_locks[i].getUnlockOp(ops);
            }

            if (txn)
                txn->moveOpsTo(ops);

            delimiting_block_lock->getUnlockOp(ops);
            /// Check and update version to avoid race with DROP_RANGE
            ops.emplace_back(zkutil::makeSetRequest(alter_partition_version_path, "", alter_partition_version_stat.version));
            /// Just update version, because merges assignment relies on it
            ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log"), "", -1));
            ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), entry->toString(), zkutil::CreateMode::PersistentSequential));

            Transaction transaction(*this, NO_TRANSACTION_RAW);
            {
                auto data_parts_lock = lockParts();

                /// The new parts are committed first and the destination partition is removed only afterwards,
                /// through `removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper`, so the parts being
                /// replaced are not covered by any of the new parts and the per-part check of the
                /// 'max_table_size_*' limits cannot see them. Check the limits for the operation as a whole instead.
                throwIfTableSizeLimitsExceededForReplacement(
                    data_parts_lock, dst_parts, replace ? std::optional<MergeTreePartInfo>(drop_range) : std::nullopt);

                for (auto & part : dst_parts)
                    renameTempPartAndReplaceUnlocked(
                        part, transaction, data_parts_lock, /*rename_in_transaction=*/ true, /*check_table_size_limits=*/ false);
            }
            transaction.renameParts();

            for (const auto & dst_part : dst_parts)
                lockSharedData(*dst_part, false, /*hardlinked_files*/ {});

            /// Only after the checks above, so that a rejected query keeps the deduplication blocks of the partition.
            if (replace)
                clearBlocksInPartition(*zookeeper, drop_range.getPartitionId(), drop_range.min_block, drop_range.max_block);

            Coordination::Error code = zookeeper->tryMulti(ops, op_results);
            if (code == Coordination::Error::ZOK)
                delimiting_block_lock->assumeUnlocked();
            else if (code == Coordination::Error::ZBADVERSION)
            {
                /// Cannot retry automatically, because some zookeeper ops were lost on the first attempt. Will retry on DDLWorker-level.
                if (query_context->getZooKeeperMetadataTransaction())
                    throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                                    "Cannot execute alter, because alter partition version was suddenly changed due "
                                    "to concurrent alter");
                continue;
            }
            else
                zkutil::KeeperMultiException::check(code, ops, op_results);

            {
                auto data_parts_lock = lockParts();
                transaction.commit(data_parts_lock);
                if (replace)
                {
                    parts_holder = getDataPartsVectorInPartitionForInternalUsage(MergeTreeDataPartState::Active, drop_range.getPartitionId(), data_parts_lock);
                    /// We ignore the list of parts returned from the function below. We will remove them from zk when executing REPLACE_RANGE
                    removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(NO_TRANSACTION_RAW, drop_range, data_parts_lock);
                }
            }

            PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed(), profile_events_scope.getSnapshot()));
        }
        catch (...)
        {
            PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed()), ExecutionStatus::fromCurrentException("", true));
            for (const auto & dst_part : dst_parts)
                unlockSharedData(*dst_part);

            throw;
        }

        String log_znode_path = dynamic_cast<const Coordination::CreateResponse &>(*op_results.back()).path_created;
        entry->znode_name = log_znode_path.substr(log_znode_path.find_last_of('/') + 1);

        for (auto & lock : ephemeral_locks)
            lock.assumeUnlocked();

        /// We need to pull the REPLACE_RANGE before cleaning the replaced parts (otherwise CHeckThread may decide that parts are lost)
        queue.pullLogsToQueue(getZooKeeperAndAssertNotReadonly(), {}, ReplicatedMergeTreeQueue::SYNC);
        // No need to block operations further, especially that in case we have to wait for mutation to finish, the intent would block
        // the execution of REPLACE_RANGE
        intent_guard.reset();
        parts_holder.clear();
        cleanup_thread.wakeup();

        /// The replaced parts may include the last part inserted with quorum.
        if (replace)
            cleanLastPartNode(drop_range);

        return entry;
    }

    throw Exception(
        ErrorCodes::CANNOT_ASSIGN_ALTER, "Cannot assign ALTER PARTITION, because another ALTER PARTITION query was concurrently executed");
}

void StorageReplicatedMergeTree::movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::movePartitionToTable");
    auto dest_table_storage = castStorage<StorageReplicatedMergeTree>(dest_table, DeferredTable::Load);
    if (!dest_table_storage)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Table {} supports movePartitionToTable only for ReplicatedMergeTree family of table engines. "
                        "Got {}", getStorageID().getNameForLogs(), dest_table->getName());
    if (dest_table_storage->getStoragePolicy() != this->getStoragePolicy())
        throw Exception(ErrorCodes::UNKNOWN_POLICY,
                        "Destination table {} should have the same storage policy of source table {}. {}: {}, {}: {}",
                        dest_table_storage->getStorageID().getNameForLogs(),
                        getStorageID().getNameForLogs(), getStorageID().getNameForLogs(),
                        this->getStoragePolicy()->getName(), getStorageID().getNameForLogs(),
                        dest_table_storage->getStoragePolicy()->getName());

    // Use the same back-pressure (delay/throw) logic as for INSERTs to be consistent and avoid possibility of exceeding part limits using MOVE PARTITION queries
    dest_table_storage->delayInsertOrThrowIfNeeded(nullptr, query_context, true);

    auto lock1 = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    auto lock2 = dest_table->lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    auto storage_settings_ptr = getSettings();

    auto dest_metadata_snapshot = dest_table->getInMemoryMetadataPtr(query_context, false);
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);

    Stopwatch watch;
    ProfileEventsScope profile_events_scope;

    /// The destination table can have a different partition key if the one of this table is more granular,
    /// see `getPartitionOfAdoptedParts`.
    MergeTreeData & src_data = dest_table_storage->checkStructureAndGetMergeTreeData(
        *this, metadata_snapshot, dest_metadata_snapshot, /*allow_different_partition_key=*/ true);
    const bool different_partition_key = !hasSamePartitionKey(*metadata_snapshot, *dest_metadata_snapshot);
    auto src_data_id = src_data.getStorageID();
    String partition_id = getPartitionIDFromQuery(partition, query_context);

    /// A range for log entry to remove parts from the source table (myself).
    auto zookeeper = getZooKeeperAndAssertNotReadonly();
    /// The destination may use another (auxiliary) ZooKeeper.
    auto dest_zookeeper = dest_table_storage->getZooKeeperAndAssertNotReadonly();
    /// Retry if alter_partition_version changes
    for (size_t retry = 0; retry < 1000; ++retry)
    {
        String alter_partition_version_path = zookeeper_path + "/alter_partition_version";
        Coordination::Stat alter_partition_version_stat;
        zookeeper->get(alter_partition_version_path, &alter_partition_version_stat);

        std::optional<EphemeralLockInZooKeeper> delimiting_block_lock;
        MergeTreePartInfo drop_range;
        getFakePartCoveringAllPartsInPartition(partition_id, drop_range, delimiting_block_lock, true);
        String drop_range_fake_part_name = getPartNamePossiblyFake(format_version, drop_range);

        queue.addDropReplaceIntent(drop_range);
        // Let's copy drop_range to make sure it doesn't get modified, otherwise we might run into issue on removal
        scope_guard intent_guard{[this, my_drop_range = drop_range]() { queue.removeDropReplaceIntent(my_drop_range); }};

        getContext()->getMergeList().cancelInPartition(getStorageID(), drop_range.getPartitionId(), drop_range.max_block);

        queue.waitForCurrentlyExecutingOpsInRange(drop_range);
        {
            auto pause_checking_parts = part_check_thread.temporaryPause();
            part_check_thread.cancelRemovedPartsCheck(drop_range);
        }

        DataPartPtr covering_part;
        DataPartsVector src_all_parts;
        DataPartsVector src_patch_parts;

        {
            /// NOTE: Some covered parts may be missing in src_all_parts if corresponding log entries are not executed yet.
            auto parts_lock = src_data.readLockParts();
            src_all_parts = src_data.getActivePartsToReplace(drop_range, drop_range_fake_part_name, covering_part, parts_lock);
            src_patch_parts = src_data.getPatchPartsVectorForPartition(partition_id, parts_lock);
        }

        assertNoPatchesForParts(src_all_parts, src_patch_parts, "MOVE PARTITION " + partition_id);
        src_data.assertNoUnappliedMetadataMutationsForParts(src_all_parts, metadata_snapshot, "MOVE PARTITION " + partition_id);

        if (covering_part)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got part {} covering drop range {}, it's a bug",
                            covering_part->name, drop_range_fake_part_name);

        /// The partition ID of the destination table. With a different partition key, the partition
        /// goes to one partition of the destination table, which is not the partition with the same ID.
        String dest_partition_id = partition_id;
        std::optional<MergeTreePartition> adopted_partition;
        if (different_partition_key)
        {
            /// An empty part has no rows to move, and no min-max index to find the partition with.
            DataPartsVector src_parts_with_rows;
            for (const auto & src_part : src_all_parts)
                if (!src_part->isEmpty())
                    src_parts_with_rows.push_back(src_part);

            if (src_parts_with_rows.empty())
                return;

            adopted_partition = getPartitionOfAdoptedParts(
                src_parts_with_rows, src_data, metadata_snapshot, *dest_table_storage, dest_metadata_snapshot, query_context);
            dest_partition_id = adopted_partition->getID(dest_metadata_snapshot->getPartitionKey().sample_block);
        }

        /// After allocating block number for drop_range we must ensure that it does not intersect block numbers
        /// allocated by concurrent REPLACE query.
        /// We could check it in multi-request atomically with creation of DROP_RANGE entry in source table log,
        /// but it's better to check it here and fail as early as possible (before we have done something to destination table).
        Coordination::Error version_check_code = zookeeper->trySet(alter_partition_version_path, "", alter_partition_version_stat.version);
        if (version_check_code != Coordination::Error::ZOK)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER, "Cannot DROP PARTITION in {} after copying partition to {}, "
                            "because another ALTER PARTITION query was concurrently executed",
                            getStorageID().getFullTableName(), dest_table_storage->getStorageID().getFullTableName());

        DataPartsVector src_parts;
        MutableDataPartsVector dst_parts;
        std::vector<std::vector<std::string>> block_id_paths;
        Strings part_checksums;
        std::vector<EphemeralLockInZooKeeper> ephemeral_locks;

        LOG_DEBUG(log, "Cloning {} parts", src_all_parts.size());

        static const String TMP_PREFIX = "tmp_move_from_";

        /// Clone parts into destination table.
        String dest_alter_partition_version_path = dest_table_storage->zookeeper_path + "/alter_partition_version";
        Coordination::Stat dest_alter_partition_version_stat;
        dest_zookeeper->get(dest_alter_partition_version_path, &dest_alter_partition_version_stat);
        std::vector<scope_guard> temporary_parts_locks;

        for (const auto & src_part : src_all_parts)
        {
            if (different_partition_key && src_part->isEmpty())
                continue;

            if (!dest_table_storage->canReplacePartition(src_part))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Cannot move partition '{}' because part '{}"
                                "' has inconsistent granularity with table", partition_id, src_part->name);

            String hash_hex = src_part->checksums.getTotalChecksumHex();
            std::vector<std::string> block_id_path;

            auto lock = dest_table_storage->allocateBlockNumber(
                dest_partition_id,
                dest_zookeeper,
                block_id_path);

            if (!lock.isLocked())
            {
                LOG_INFO(log, "Part {} (hash {}) has been already attached", src_part->name, hash_hex);
                continue;
            }

            UInt64 index = lock.getNumber();
            MergeTreePartInfo dst_part_info(dest_partition_id, index, index, dest_table_storage->getLevelForAdoptedPart(src_data, src_part->info.level));

            /// Don't do hardlinks in case of zero-copy at any side (defensive programming)
            bool zero_copy_enabled = (*storage_settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication]
                || (*dest_table_storage->getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication];

            IDataPartStorage::ClonePartParams clone_params
            {
                .copy_instead_of_hardlink = (*storage_settings_ptr)[MergeTreeSetting::always_use_copy_instead_of_hardlinks] || (zero_copy_enabled && src_part->isStoredOnRemoteDiskWithZeroCopySupport()),
                .metadata_version_to_write = dest_metadata_snapshot->getMetadataVersion(),
                .invalidated_columns_to_write = IMergeTreeDataPart::getSystemColumnsToInvalidate(src_part->info),
                .temporary_data = query_context->getTempDataOnDisk(),
            };
            auto [dst_part, dst_part_lock] = dest_table_storage->cloneAndLoadDataPart(
                src_part,
                TMP_PREFIX,
                dst_part_info,
                dest_metadata_snapshot,
                clone_params,
                query_context->getReadSettings(),
                query_context->getWriteSettings(),
                true/*must_on_same_disk*/,
                adopted_partition ? &*adopted_partition : nullptr);

            src_parts.emplace_back(src_part);
            dst_parts.emplace_back(dst_part);
            temporary_parts_locks.emplace_back(std::move(dst_part_lock));
            ephemeral_locks.emplace_back(std::move(lock));
            block_id_paths.emplace_back(std::move(block_id_path));
            part_checksums.emplace_back(hash_hex);
        }

        ReplicatedMergeTreeLogEntryData entry_delete;
        {
            entry_delete.type = LogEntry::DROP_RANGE;
            entry_delete.source_replica = replica_name;
            entry_delete.new_part_name = drop_range_fake_part_name;
            entry_delete.detach = false;
            entry_delete.create_time = time(nullptr);
        }

        ReplicatedMergeTreeLogEntryData entry;
        {
            MergeTreePartInfo drop_range_dest = makeDummyDropRangeForMovePartitionOrAttachPartitionFrom(dest_partition_id);

            entry.type = ReplicatedMergeTreeLogEntryData::REPLACE_RANGE;
            entry.source_replica = dest_table_storage->replica_name;
            entry.create_time = time(nullptr);
            entry.replace_range_entry = std::make_shared<ReplicatedMergeTreeLogEntryData::ReplaceRangeEntry>();

            auto & entry_replace = *entry.replace_range_entry;
            entry_replace.drop_range_part_name = getPartNamePossiblyFake(format_version, drop_range_dest);
            entry_replace.from_database = src_data_id.database_name;
            entry_replace.from_table = src_data_id.table_name;
            for (const auto & part : src_parts)
                entry_replace.src_part_names.emplace_back(part->name);
            for (const auto & part : dst_parts)
                entry_replace.new_part_names.emplace_back(part->name);
            for (const String & checksum : part_checksums)
                entry_replace.part_names_checksums.emplace_back(checksum);
            entry_replace.columns_version = -1;
        }

        /// Cancel concurrent inserts in range
        clearLockedBlockNumbersInPartition(*zookeeper, drop_range.getPartitionId(), drop_range.min_block, drop_range.max_block);

        Coordination::Responses op_results;

        /// We should hold replaced parts until we actually create DROP_RANGE in ZooKeeper
        DataPartsVector parts_holder;
        try
        {
            Coordination::Requests ops;
            for (size_t i = 0; i < dst_parts.size(); ++i)
            {
                dest_table_storage->getCommitPartOps(ops, dst_parts[i], block_id_paths[i]);
                ephemeral_locks[i].getUnlockOp(ops);
            }

            /// Check and update version to avoid race with DROP_RANGE
            ops.emplace_back(zkutil::makeSetRequest(dest_alter_partition_version_path, "", dest_alter_partition_version_stat.version));
            /// Just update version, because merges assignment relies on it
            ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(dest_table_storage->zookeeper_path, "log"), "", -1));
            ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(dest_table_storage->zookeeper_path, "log/log-"),
                                                       entry.toString(), zkutil::CreateMode::PersistentSequential));

            {
                Transaction transaction(*dest_table_storage, NO_TRANSACTION_RAW);

                /// Lock the parts of both tables in a fixed (address) order, so moves in opposite directions cannot deadlock.
                const bool lock_src_first = std::less<>()(this, dest_table_storage.get());
                auto first_data_parts_lock = lock_src_first ? lockParts() : dest_table_storage->lockParts();
                auto second_data_parts_lock = lock_src_first ? dest_table_storage->lockParts() : lockParts();
                auto & src_data_parts_lock = lock_src_first ? first_data_parts_lock : second_data_parts_lock;
                auto & dest_data_parts_lock = lock_src_first ? second_data_parts_lock : first_data_parts_lock;

                for (auto & part : dst_parts)
                    dest_table_storage->renameTempPartAndReplaceUnlocked(part, transaction, dest_data_parts_lock, /*rename_in_transaction=*/ false);

                for (const auto & dst_part : dst_parts)
                    dest_table_storage->lockSharedData(*dst_part, false, /*hardlinked_files*/ {});

                /// Only after the destination's size checks above, so that a rejected query keeps the partition's deduplication blocks.
                clearBlocksInPartition(*zookeeper, drop_range.getPartitionId(), drop_range.min_block, drop_range.max_block);

                Coordination::Error code = dest_zookeeper->tryMulti(ops, op_results);
                if (code == Coordination::Error::ZBADVERSION)
                    continue;
                zkutil::KeeperMultiException::check(code, ops, op_results);

                parts_holder = getDataPartsVectorInPartitionForInternalUsage(MergeTreeDataPartState::Active, drop_range.getPartitionId(), src_data_parts_lock);
                /// We ignore the list of parts returned from the function below because we cannot remove them from zk
                /// because we have not created the DROP_RANGE yet. Yes, MOVE PARTITION is trash.
                removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(NO_TRANSACTION_RAW, drop_range, src_data_parts_lock);
                transaction.commit(dest_data_parts_lock);
            }

            PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed(), profile_events_scope.getSnapshot()));
        }
        catch (...)
        {
            PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed()), ExecutionStatus::fromCurrentException("", true));

            for (const auto & dst_part : dst_parts)
                dest_table_storage->unlockSharedData(*dst_part);

            throw;
        }

        String log_znode_path = dynamic_cast<const Coordination::CreateResponse &>(*op_results.back()).path_created;
        entry.znode_name = log_znode_path.substr(log_znode_path.find_last_of('/') + 1);

        for (auto & lock : ephemeral_locks)
            lock.assumeUnlocked();

        lock2.reset();

        WatchEventByPath dest_watch_events;
        dest_table_storage->waitForLogEntryToBeProcessedIfNecessary(entry, query_context, dest_watch_events);

        /// Create DROP_RANGE for the source table
        Coordination::Requests ops_src;
        ops_src.emplace_back(zkutil::makeCreateRequest(
            zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), entry_delete.toString(), zkutil::CreateMode::PersistentSequential));
        /// Just update version, because merges assignment relies on it
        ops_src.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log"), "", -1));
        delimiting_block_lock->getUnlockOp(ops_src);

        op_results = zookeeper->multi(ops_src);

        log_znode_path = dynamic_cast<const Coordination::CreateResponse &>(*op_results.front()).path_created;
        entry_delete.znode_name = log_znode_path.substr(log_znode_path.find_last_of('/') + 1);

        lock1.reset();

        /// We need to pull the DROP_RANGE before cleaning the replaced parts (otherwise CHeckThread may decide that parts are lost)
        queue.pullLogsToQueue(getZooKeeperAndAssertNotReadonly(), {}, ReplicatedMergeTreeQueue::SYNC);
        // No need to block operations further, especially that in case we have to wait for mutation to finish, the intent would block
        // the execution of DROP_RANGE
        intent_guard.reset();
        parts_holder.clear();
        cleanup_thread.wakeup();

        /// Force execution of inserted log entries, because it could be delayed at BackgroundPool.
        background_operations_assignee.trigger();

        /// The partition is already dropped and the wait below can throw.
        cleanLastPartNode(drop_range);

        WatchEventByPath watch_events;
        waitForLogEntryToBeProcessedIfNecessary(entry_delete, query_context, watch_events);

        /// Cleaning possibly stored information about parts from /quorum/last_part node in ZooKeeper.
        cleanLastPartNode(drop_range);

        return;
    }

    throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Cannot assign ALTER PARTITION, because another ALTER PARTITION query was concurrently executed");
}

void StorageReplicatedMergeTree::movePartitionToShard(
    const ASTPtr & partition, bool move_part, const String & to, ContextPtr /*query_context*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::movePartitionToShard");

    /// This is a lightweight operation that only optimistically checks if it could succeed and queues tasks.

    if (!move_part)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MOVE PARTITION TO SHARD is not supported, use MOVE PART instead");

    if (zkutil::normalizeZooKeeperPath(zookeeper_path, /* check_starts_with_slash */ true) == zkutil::normalizeZooKeeperPath(to, /* check_starts_with_slash */ true))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Source and destination are the same");

    auto zookeeper = getZooKeeperAndAssertNotReadonly();

    const auto * literal = partition->as<ASTLiteral>();
    if (!literal)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a string literal for part name, got: {}", partition->formatForErrorMessage());
    String part_name = literal->value.safeGet<String>();
    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    auto part = getPartIfExists(part_info, {MergeTreeDataPartState::Active});
    if (!part)
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} not found locally", part_name);

    if (part->uuid == UUIDHelpers::Nil)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Part {} does not have an uuid assigned and it can't be moved between shards", part_name);

    /// Ensure that the merge predicate will use the most recent state of the queue
    /// (in particular the list of virtual parts).
    queue.pullLogsToQueue(zookeeper, {}, ReplicatedMergeTreeQueue::MERGE_PREDICATE);

    auto merge_predicate = queue.getMergePredicate(zookeeper, PartitionIdsHint{part_info.getPartitionId()});

    /// The following block is pretty much copy & paste from StorageReplicatedMergeTree::dropPart to avoid conflicts while this is WIP.
    /// Extract it to a common method and re-use it before merging.
    {
        if (partIsLastQuorumPart(part->info))
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "Part {} is last inserted part with quorum in partition. Would not be able to drop",
                            part_name);
        }

        /// canUsePartInMerges is overlapping with dropPart, let's try to use the same code.
        if (auto result = merge_predicate->canUsePartInMerges(part); !result.has_value())
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Part is busy, reason: {}", result.error().text);
    }

    {
        /// Optimistic check that for compatible destination table structure.
        const auto storage_metadata = getInMemoryMetadataPtr(getContext(), false);
        checkTableStructure(to, storage_metadata, /* metadata_version = */ nullptr, /* strict_check = */ true, /* zookeeper_retries_info = */ {});
    }

    PinnedPartUUIDs src_pins;
    PinnedPartUUIDs dst_pins;

    {
        String s = zookeeper->get(zookeeper_path + "/pinned_part_uuids", &src_pins.stat);
        src_pins.fromString(s);
    }

    {
        String s = zookeeper->get(to + "/pinned_part_uuids", &dst_pins.stat);
        dst_pins.fromString(s);
    }

    if (src_pins.part_uuids.contains(part->uuid) || dst_pins.part_uuids.contains(part->uuid))
        throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Part {} has it's uuid ({}) already pinned.", part_name, part->uuid);

    src_pins.part_uuids.insert(part->uuid);
    dst_pins.part_uuids.insert(part->uuid);

    PartMovesBetweenShardsOrchestrator::Entry part_move_entry;
    part_move_entry.state = PartMovesBetweenShardsOrchestrator::EntryState::SYNC_SOURCE;
    part_move_entry.create_time = std::time(nullptr);
    part_move_entry.update_time = part_move_entry.create_time;
    part_move_entry.task_uuid = UUIDHelpers::generateV4();
    part_move_entry.part_name = part->name;
    part_move_entry.part_uuid = part->uuid;
    part_move_entry.to_shard = to;

    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCheckRequest(zookeeper_path + "/log", merge_predicate->getVersion())); /// Make sure no new events were added to the log.
    ops.emplace_back(zkutil::makeSetRequest(zookeeper_path + "/pinned_part_uuids", src_pins.toString(), src_pins.stat.version));
    ops.emplace_back(zkutil::makeSetRequest(to + "/pinned_part_uuids", dst_pins.toString(), dst_pins.stat.version));
    ops.emplace_back(zkutil::makeCreateRequest(
        part_moves_between_shards_orchestrator.entries_znode_path + "/task-",
        part_move_entry.toString(),
        zkutil::CreateMode::PersistentSequential));

    Coordination::Responses responses;
    Coordination::Error rc = zookeeper->tryMulti(ops, responses);
    zkutil::KeeperMultiException::check(rc, ops, responses);

    String task_znode_path = dynamic_cast<const Coordination::CreateResponse &>(*responses.back()).path_created;
    LOG_DEBUG(log, "Created task for part movement between shards at {}", task_znode_path);

    /// TODO(nv): Nice to have support for `alter_sync`.
    ///     For now use the system.part_moves_between_shards table for status.
}

CancellationCode StorageReplicatedMergeTree::killPartMoveToShard(const UUID & task_uuid)
{
    return part_moves_between_shards_orchestrator.killPartMoveToShard(task_uuid);
}

void StorageReplicatedMergeTree::getCommitPartOps(
    Coordination::Requests & ops,
    const DataPartPtr & part,
    const String & block_id_path) const
{
    if (block_id_path.empty())
        getCommitPartOps(ops, part, std::vector<String>());
    else
        getCommitPartOps(ops, part, std::vector<String>({block_id_path}));
}

void StorageReplicatedMergeTree::getCommitPartOps(
    Coordination::Requests & ops,
    const DataPartPtr & part,
    const std::vector<String> & block_id_paths) const
{
    const String & part_name = part->name;
    for (const String & block_id_path : block_id_paths)
    {
        /// Make final duplicate check and commit block_id
        ops.emplace_back(
            zkutil::makeCreateRequest(
                block_id_path,
                part_name,  /// We will be able to know original part number for duplicate blocks, if we want.
                zkutil::CreateMode::Persistent));
    }

    /// Information about the part, in the replica
    ops.emplace_back(zkutil::makeCreateRequest(
        zkutil::joinZooKeeperPath(replica_path, "parts", part->name),
        ReplicatedMergeTreePartHeader::fromPart(*part).toString(),
        zkutil::CreateMode::Persistent));
}

ReplicatedMergeTreeAddress StorageReplicatedMergeTree::getReplicatedMergeTreeAddress() const
{
    auto host_port = getContext()->getInterserverIOAddress();
    auto table_id = getStorageID();

    ReplicatedMergeTreeAddress res;
    res.host = host_port.first;
    res.replication_port = host_port.second;
    res.queries_port = getContext()->getTCPPort();
    res.database = table_id.database_name;
    res.table = table_id.table_name;
    res.scheme = getContext()->getInterserverScheme();
    return res;
}

ActionLock StorageReplicatedMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();

    if (action_type == ActionLocks::PartsTTLMerge)
        return merger_mutator.ttl_merges_blocker.cancel();

    if (action_type == ActionLocks::PartsFetch)
        return fetcher.blocker.cancel();

    if (action_type == ActionLocks::PartsSend)
    {
        auto data_parts_exchange_ptr = std::atomic_load(&data_parts_exchange_endpoint);
        return data_parts_exchange_ptr ? data_parts_exchange_ptr->blocker.cancel() : ActionLock();
    }

    if (action_type == ActionLocks::ReplicationQueue)
        return queue.actions_blocker.cancel();

    if (action_type == ActionLocks::PartsMove)
        return parts_mover.moves_blocker.cancel();

    if (action_type == ActionLocks::PullReplicationLog)
        return queue.pull_log_blocker.cancel();

    if (action_type == ActionLocks::Cleanup)
        return cleanup_thread.getCleanupLock();

    return {};
}

void StorageReplicatedMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge || action_type == ActionLocks::PartsTTLMerge
        || action_type == ActionLocks::PartsFetch || action_type == ActionLocks::PartsSend
        || action_type == ActionLocks::ReplicationQueue)
        background_operations_assignee.trigger();
    else if (action_type == ActionLocks::PartsMove)
        background_moves_assignee.trigger();
    else if (action_type == ActionLocks::Cleanup)
        cleanup_thread.wakeup();
}

bool StorageReplicatedMergeTree::waitForProcessingQueue(UInt64 max_wait_milliseconds, SyncReplicaMode sync_mode, std::unordered_set<String> source_replicas)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::waitForProcessingQueue");
    auto zookeeper = getZooKeeperAndAssertNotStaticStorage();
    if (is_readonly)
    {
        /// Note that we need to check shutdown_prepared_called, not shutdown_called, since the table will be marked as readonly
        /// after calling StorageReplicatedMergeTree::flushAndPrepareForShutdown().
        if (shutdown_prepared_called)
            throw Exception(ErrorCodes::ABORTED, "Shutdown is called for table");
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (replica path: {})", replica_path);
    }

    /// Let's fetch new log entries firstly
    queue.pullLogsToQueue(zookeeper, {}, ReplicatedMergeTreeQueue::SYNC);

    if (sync_mode == SyncReplicaMode::PULL)
        return true;

    /// This is significant, because the execution of this task could be delayed at BackgroundPool.
    /// And we force it to be executed.
    background_operations_assignee.trigger();

    std::unordered_set<String> wait_for_ids;
    std::atomic_bool was_interrupted = false;

    Poco::Event target_entry_event;
    auto callback = [this, &target_entry_event, &wait_for_ids, &was_interrupted, sync_mode]
        (size_t new_queue_size, const String * removed_log_entry_id)
    {
        if (partial_shutdown_called)
        {
            was_interrupted = true;
            target_entry_event.set();
            return;
        }

        if (sync_mode == SyncReplicaMode::STRICT)
        {
            /// Wait for queue to become empty
            if (new_queue_size == 0)
                target_entry_event.set();
            return;
        }

        if (removed_log_entry_id)
            wait_for_ids.erase(*removed_log_entry_id);

        if (wait_for_ids.empty())
            target_entry_event.set();
    };

    const auto handler = queue.addSubscriber(std::move(callback), wait_for_ids, sync_mode, source_replicas);

    QueryStatusPtr process_list_element;
    if (CurrentThread::isInitialized())
    {
        if (auto query_context = CurrentThread::get().tryGetQueryContext())
            process_list_element = query_context->getProcessListElementSafe();
    }

    /// Nothing sets the event on cancellation, so wait in slices to notice `KILL QUERY` and `max_execution_time`.
    constexpr UInt64 cancellation_check_period_ms = 1000;
    Stopwatch watch;
    while (true)
    {
        /// Throws with `timeout_overflow_mode = 'break'` too: returning false means `max_wait_milliseconds` elapsed.
        if (process_list_element)
            process_list_element->checkTimeLimit(OverflowMode::THROW);

        const UInt64 elapsed_ms = watch.elapsedMilliseconds();
        const UInt64 remaining_ms = max_wait_milliseconds > elapsed_ms ? max_wait_milliseconds - elapsed_ms : 0;
        if (target_entry_event.tryWait(toPocoMilliseconds(std::min(remaining_ms, cancellation_check_period_ms))))
            break;
        if (remaining_ms <= cancellation_check_period_ms)
            return false;
    }

    if (was_interrupted)
        throw Exception(ErrorCodes::ABORTED, "Shutdown is called for table");

    return true;
}

bool StorageReplicatedMergeTree::dropPartImpl(
    zkutil::ZooKeeperPtr & zookeeper, String part_name, LogEntry & entry, bool detach, bool throw_if_noop)
{
    LOG_TRACE(log, "Will try to insert a log entry to DROP_PART for part {}", part_name);

    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    while (true)
    {
        if (shutdown_called || partial_shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Cannot drop part because shutdown called");

        /// Ensure that the merge predicate will use the most recent state of the queue
        /// (in particular the list of virtual parts).
        queue.pullLogsToQueue(zookeeper, {}, ReplicatedMergeTreeQueue::MERGE_PREDICATE);

        auto merge_predicate = queue.getMergePredicate(zookeeper, PartitionIdsHint{part_info.getPartitionId()});

        auto part = getPartIfExists(part_info, {MergeTreeDataPartState::Active});

        if (!part)
        {
            if (throw_if_noop)
                throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} not found locally, won't try to drop it.", part_name);
            return false;
        }

        if (merge_predicate->isGoingToBeDropped(part->info))
        {
            if (throw_if_noop)
                throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Already has DROP RANGE for part {} in queue.", part_name);

            return false;
        }

        /// There isn't a lot we can do otherwise. Can't cancel merges because it is possible that a replica already finished the merge.
        PreformattedMessage out_reason;
        if (auto result = merge_predicate->canUsePartInMerges(part); !result.has_value())
        {
            if (throw_if_noop)
                throw Exception(result.error(), ErrorCodes::PART_IS_TEMPORARILY_LOCKED);
            else
                LOG_DEBUG(log, "Cannot drop part: '{}'", result.error().text);

            return false;
        }

        if (merge_predicate->partParticipatesInReplaceRange(part, out_reason))
        {
            if (throw_if_noop)
                throw Exception(out_reason, ErrorCodes::PART_IS_TEMPORARILY_LOCKED);
            return false;
        }

        if (partIsLastQuorumPart(part->info))
        {
            if (throw_if_noop)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Part {} is last inserted part with quorum in partition. Cannot drop", part_name);
            return false;
        }

        if (partIsInsertingWithParallelQuorum(part->info))
        {
            if (throw_if_noop)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Part {} is inserting with parallel quorum. Cannot drop", part_name);
            return false;
        }

        if (detach && supportsPatchParts())
        {
            auto patch_parts = getPatchPartsVectorForPartition(part_info.getPartitionId());
            if (!assertNoPatchesForParts({part}, patch_parts, "DETACH PART " + part_name, throw_if_noop))
                return false;
        }

        Coordination::Requests ops;
        /// NOTE Don't need to remove block numbers too, because no in-progress inserts in the range are possible
        getClearBlocksInPartitionOps(ops, *zookeeper, part_info.getPartitionId(), part_info.min_block, part_info.max_block);
        size_t clear_block_ops_size = ops.size();

        /// If `part_name` is result of a recent merge and source parts are still available then
        /// DROP_PART with detach will move this part together with source parts to `detached/` dir.
        entry.type = LogEntry::DROP_PART;
        entry.source_replica = replica_name;
        /// We don't set fake drop level (999999999) for the single part drop range.
        /// First of all we don't guarantee anything other than the part will not be
        /// active after DROP_PART, but covering part (without data of dropped part) can exist.
        /// If we add part with 9999999 level than we can break invariant in virtual_parts of
        /// the queue.
        entry.new_part_name = getPartNamePossiblyFake(format_version, part->info);
        entry.detach = detach;
        entry.create_time = time(nullptr);

        ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log"), merge_predicate->getVersion())); /// Make sure no new events were added to the log.
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), entry.toString(), zkutil::CreateMode::PersistentSequential));
        /// Just update version, because merges assignment relies on it
        ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log"), "", -1));
        Coordination::Responses responses;
        Coordination::Error rc = zookeeper->tryMulti(ops, responses);

        if (rc == Coordination::Error::ZBADVERSION)
        {
            LOG_TRACE(log, "A new log entry appeared while trying to commit DROP RANGE. Retry.");
            continue;
        }
        if (rc == Coordination::Error::ZNONODE)
        {
            LOG_TRACE(
                log,
                "Other replica already removing same part {} or part deduplication node was removed by background thread. Retry.",
                part_name);
            continue;
        }
        zkutil::KeeperMultiException::check(rc, ops, responses);

        String log_znode_path = dynamic_cast<const Coordination::CreateResponse &>(*responses[clear_block_ops_size + 1]).path_created;
        entry.znode_name = log_znode_path.substr(log_znode_path.find_last_of('/') + 1);

        LOG_TRACE(log, "DROP RANGE for part {} inserted with znode name {}", part_name, entry.znode_name);
        return true;
    }
}

bool StorageReplicatedMergeTree::addOpsToDropAllPartsInPartition(
    zkutil::ZooKeeper & zookeeper,
    const String & partition_id,
    Int64 delimiting_block_number,
    bool detach,
    Coordination::Requests & ops,
    std::vector<LogEntryPtr> & entries,
    std::vector<size_t> & log_entry_ops_idx)
{
    MergeTreePartInfo drop_range_info;

    if (!getFakePartCoveringAllPartsInPartition(partition_id, drop_range_info, delimiting_block_number))
    {
        LOG_INFO(log, "Will not drop partition {}, it is empty.", partition_id);
        return false;
    }

    /// Cancel concurrent inserts in range
    clearLockedBlockNumbersInPartition(zookeeper, partition_id, drop_range_info.min_block, drop_range_info.max_block);

    if (detach && supportsPatchParts())
    {
        /// The wait in clearLockedBlockNumbersInPartition above makes the patches of in-flight updates in the range visible here.
        auto sync_timeout_ms = getContext()->getSettingsRef()[Setting::receive_timeout].totalMilliseconds();
        if (!waitForProcessingQueue(sync_timeout_ms, SyncReplicaMode::LIGHTWEIGHT, {}))
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Failed to sync replica with timeout {} to satisfy update_sequential_consistency", sync_timeout_ms);

        DataPartsVector parts_to_detach;
        DataPartsVector patches_in_partition;

        {
            auto parts_lock = readLockParts();
            parts_to_detach = grabActivePartsToRemoveForDropRange(NO_TRANSACTION_RAW, drop_range_info, parts_lock);
            patches_in_partition = getPatchPartsVectorForPartition(partition_id, parts_lock);
        }

        assertNoPatchesForParts(parts_to_detach, patches_in_partition, "DETACH PARTITION " + partition_id);
    }

    String drop_range_fake_part_name = getPartNamePossiblyFake(format_version, drop_range_info);

    LOG_DEBUG(log, "Disabled merges covered by range {}", drop_range_fake_part_name);

    /// Finally, having achieved the necessary invariants, you can put an entry in the log.
    auto entry = std::make_shared<LogEntry>();
    entry->type = LogEntry::DROP_RANGE;
    entry->source_replica = replica_name;
    entry->new_part_name = drop_range_fake_part_name;
    entry->detach = detach;
    entry->create_time = time(nullptr);

    log_entry_ops_idx.push_back(ops.size());
    ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log/log-"), entry->toString(),
                                               zkutil::CreateMode::PersistentSequential));
    entries.push_back(std::move(entry));
    return true;
}

void StorageReplicatedMergeTree::dropAllPartsInPartitions(
    zkutil::ZooKeeper & zookeeper, const Strings & partition_ids, std::vector<LogEntryPtr> & entries, ContextPtr query_context, bool detach)
{
    entries.reserve(partition_ids.size());

    /// Retry if alter_partition_version changes
    for (size_t retry = 0; retry < 1000; ++retry)
    {
        entries.clear();
        String alter_partition_version_path = zookeeper_path + "/alter_partition_version";
        Coordination::Stat alter_partition_version_stat;
        zookeeper.get(alter_partition_version_path, &alter_partition_version_stat);

        Coordination::Requests ops;
        std::vector<size_t> log_entry_ops_idx;
        ops.reserve(partition_ids.size() * 2);
        log_entry_ops_idx.reserve(partition_ids.size());

        /// Delimiting block numbers prevent merges that intersect the drop ranges. Allocating them for all partitions in one request
        /// orders this query the same way in every partition relative to other multi-partition holders, e.g. lightweight updates.
        EphemeralLocksInPartitions delimiting_block_locks(
            zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"), "block-", zkutil::joinZooKeeperPath(zookeeper_path, "temp"),
            /*znode_data=*/ std::nullopt, zookeeper, std::set<String>(partition_ids.begin(), partition_ids.end()),
            zkutil::joinZooKeeperPath(replica_path, "host"));

        for (const auto & lock : delimiting_block_locks.getLocks())
            addOpsToDropAllPartsInPartition(zookeeper, lock.partition_id, lock.number, detach, ops, entries, log_entry_ops_idx);

        delimiting_block_locks.getUnlockOps(ops);

        /// Check and update version to avoid race with REPLACE_RANGE.
        /// Otherwise new parts covered by drop_range_info may appear after execution of current DROP_RANGE entry
        /// as a result of execution of concurrently created REPLACE_RANGE entry.
        ops.emplace_back(zkutil::makeSetRequest(alter_partition_version_path, "", alter_partition_version_stat.version));

        /// Just update version, because merges assignment relies on it
        ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(zookeeper_path, "log"), "", -1));

        /// Only after every partition passed the checks, so a rejected query keeps its deduplication blocks.
        for (const auto & entry : entries)
        {
            auto drop_range_info = MergeTreePartInfo::fromPartName(entry->new_part_name, format_version);
            clearBlocksInPartition(zookeeper, drop_range_info.getPartitionId(), drop_range_info.min_block, drop_range_info.max_block);
        }

        if (auto txn = query_context->getZooKeeperMetadataTransaction())
            txn->moveOpsTo(ops);

        Coordination::Responses responses;
        Coordination::Error code = zookeeper.tryMulti(ops, responses);

        if (code == Coordination::Error::ZOK)
        {
            delimiting_block_locks.assumeUnlocked();
        }
        else if (code == Coordination::Error::ZBADVERSION)
        {
            /// Cannot retry automatically, because some zookeeper ops were lost on the first attempt. Will retry on DDLWorker-level.
            if (query_context->getZooKeeperMetadataTransaction())
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                                    "Cannot execute alter, because alter partition version was suddenly changed due "
                                    "to concurrent alter");
            continue;
        }
        else
            zkutil::KeeperMultiException::check(code, ops, responses);

        chassert(entries.size() == log_entry_ops_idx.size());
        for (size_t i = 0; i < entries.size(); ++i)
        {
            String log_znode_path = dynamic_cast<const Coordination::CreateResponse &>(*responses[log_entry_ops_idx[i]]).path_created;
            entries[i]->znode_name = log_znode_path.substr(log_znode_path.find_last_of('/') + 1);

            auto drop_range_info = MergeTreePartInfo::fromPartName(entries[i]->new_part_name, format_version);
            getContext()->getMergeList().cancelInPartition(getStorageID(), drop_range_info.getPartitionId(), drop_range_info.max_block);
        }

        return;
    }
    throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "Cannot assign ALTER PARTITION because another ALTER PARTITION query was concurrently executed");
}

void StorageReplicatedMergeTree::enqueuePartForCheck(const String & part_name, time_t delay_to_check_seconds, bool after_read_error)
{
    MergeTreePartInfo covering_drop_range;
    /// NOTE This check is just an optimization, it's not reliable because drop entry could be removed concurrently.
    /// See also ReplicatedMergeTreePartCheckThread::cancelRemovedPartsCheck
    if (queue.isGoingToBeDropped(MergeTreePartInfo::fromPartName(part_name, format_version), &covering_drop_range))
    {
        LOG_WARNING(log, "Do not enqueue part {} for check because it's covered by drop range {} and going to be removed",
                    part_name, covering_drop_range.getPartNameForLogs());
        return;
    }
    part_check_thread.enqueuePart(part_name, delay_to_check_seconds, after_read_error);
}

IStorage::DataValidationTasksPtr StorageReplicatedMergeTree::getCheckTaskList(
    const std::variant<std::monostate, ASTPtr, String> & check_task_filter, ContextPtr local_context)
{
    DataPartsVector data_parts;
    if (const auto * partition_opt = std::get_if<ASTPtr>(&check_task_filter))
    {
        const auto & partition = *partition_opt;
        if (!partition->as<ASTPartition>())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected partition, got {}", partition->formatForErrorMessage());

        String partition_id = getPartitionIDFromQuery(partition, local_context);
        data_parts = getVisibleDataPartsVectorInPartition(local_context, partition_id);
    }
    else if (const auto * part_name = std::get_if<String>(&check_task_filter))
    {
        auto part = getPartIfExists(*part_name, {MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});
        if (!part)
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No such data part '{}' to check in table '{}'",
                            *part_name, getStorageID().getFullTableName());
        data_parts.emplace_back(std::move(part));
    }
    else
        data_parts = getVisibleDataPartsVector(local_context);

    auto pause = part_check_thread.temporaryPause();
    return std::make_unique<DataValidationTasks>(std::move(data_parts), std::move(pause), local_context);
}

std::optional<CheckResult> StorageReplicatedMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::checkDataNext");
    auto * data_validation_tasks = assert_cast<DataValidationTasks *>(check_task_list.get());
    if (auto part = data_validation_tasks->next())
    {
        /// We want to throw and exit as soon as possible to allow part_check_thread to shutdown.
        /// Only when there is a part left to check: once every part has been checked, the final call that
        /// reports the end of the list must not turn a completed check into a failure.
        bool aborted_by_shutdown = shutdown_called || partial_shutdown_called;
        fiu_do_on(FailPoints::check_table_inject_shutdown_abort, { aborted_by_shutdown = true; });
        if (aborted_by_shutdown)
            throw Exception(ErrorCodes::ABORTED, "Table shutdown was called");

        /// A replica that started while Keeper was unavailable has no Keeper session. Without this
        /// guard, part validation would fail with a non-retryable error that gets recorded as a
        /// per-part check failure, causing `CHECK TABLE` to return 0 (false corruption alarm)
        /// instead of failing the query. Throw `ABORTED` so the query fails and can be retried
        /// once Keeper is back.
        bool no_keeper = !tryGetZooKeeper();
        fiu_do_on(FailPoints::check_table_inject_no_keeper, { no_keeper = true; });
        if (no_keeper)
            throw Exception(ErrorCodes::ABORTED, "Cannot check table without Keeper session");

        try
        {
            fiu_do_on(FailPoints::check_table_inject_retryable_zk_error,
            {
                throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected retryable ZooKeeper error for the check_table_inject_retryable_zk_error failpoint");
            });
            auto result = part_check_thread.checkPartAndFix(
                part->name, /* recheck_after */nullptr, /* throw_on_broken_projection */true, /* throw_if_cancelled */true);

            /// A part which failed the check can be removed by it, see `ReplicatedCheckResult::TryFetchMissing`.
            const auto & local_context = data_validation_tasks->context;
            if (local_context->getSettingsRef()[Setting::check_query_verify_projection_deleted_rows]
                && part->getState() == MergeTreeDataPartState::Active)
                result = addProjectionContentsCheck(part, local_context, std::move(result));
            return result;
        }
        catch (const Exception & ex)
        {
            /// A transient error does not prove the part is broken; rethrow so the CHECK query fails and can be retried.
            if (isRetryableException(std::current_exception()))
                throw;

            tryLogCurrentException(log, __PRETTY_FUNCTION__);
            return CheckResult(part->name, false, "Check of part finished with error: '" + ex.message() + "'");
        }
    }

    return {};
}


bool StorageReplicatedMergeTree::canUseZeroCopyReplication() const
{
    auto settings_ptr = getSettings();
    if (!(*settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        return false;

    auto disks = getStoragePolicy()->getDisks();
    for (const auto & disk : disks)
    {
        if (disk->supportZeroCopyReplication())
            return true;
    }
    return false;
}

void StorageReplicatedMergeTree::checkBrokenDisks()
{
    auto disks = getStoragePolicy()->getDisks();
    std::unique_ptr<DataPartsVector> parts;

    for (auto disk_it = disks.rbegin(); disk_it != disks.rend(); ++disk_it)
    {
        const auto & disk_ptr = *disk_it;
        if (disk_ptr->isBroken())
        {
            {
                std::lock_guard lock(last_broken_disks_mutex);
                if (!last_broken_disks.insert(disk_ptr->getName()).second)
                    continue;
            }

            LOG_INFO(log, "Scanning parts to recover on broken disk {} with path {}", disk_ptr->getName(), disk_ptr->getPath());

            if (!parts)
                parts = std::make_unique<DataPartsVector>(getDataPartsVectorForInternalUsage());

            for (auto & part : *parts)
            {
                if (part->getDataPartStorage().getDiskName() == disk_ptr->getName())
                    broken_part_callback(part->name, /* after_read_error */ false);
            }
            continue;
        }

        {
            std::lock_guard lock(last_broken_disks_mutex);
            if (last_broken_disks.erase(disk_ptr->getName()) > 0)
                LOG_INFO(
                    log, "Disk {} with path {} is recovered. Exclude it from last_broken_disks", disk_ptr->getName(), disk_ptr->getPath());
        }
    }
}


bool StorageReplicatedMergeTree::canUseAdaptiveGranularity() const
{
    const auto storage_settings_ptr = getSettings();
    return (*storage_settings_ptr)[MergeTreeSetting::index_granularity_bytes] != 0 &&
        ((*storage_settings_ptr)[MergeTreeSetting::enable_mixed_granularity_parts] ||
            (!has_non_adaptive_index_granularity_parts && !other_replicas_fixed_granularity));
}

MergeTreeData::MutationsSnapshotPtr StorageReplicatedMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    return queue.getMutationsSnapshot(params);
}

MutationCounters StorageReplicatedMergeTree::getMutationCounters() const
{
    return queue.getMutationCounters();
}

void StorageReplicatedMergeTree::startBackgroundMovesIfNeeded()
{
    if (areBackgroundMovesNeeded())
        background_moves_assignee.start();
}


std::unique_ptr<MergeTreeSettings> StorageReplicatedMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getReplicatedMergeTreeSettings());
}

String StorageReplicatedMergeTree::getTableSharedID() const
{
    std::lock_guard lock(table_shared_id_mutex);

    /// If we has metadata or, we don't know about metadata -- try to create shared ID
    /// Otherwise table is already dropped, doesn't make sense to do anything with shared ID
    if (has_metadata_in_zookeeper.value_or(true))
    {
        /// Can happen if table was partially initialized before drop by DatabaseCatalog
        if (table_shared_id == UUIDHelpers::Nil)
            createTableSharedIDAttempt();
    }
    else
    {
        return toString(UUIDHelpers::Nil);
    }

    return toString(table_shared_id);
}

std::map<std::string, MutationCommands> StorageReplicatedMergeTree::getUnfinishedMutationCommands() const
{
    return queue.getUnfinishedMutations();
}

void StorageReplicatedMergeTree::createTableSharedID(const ZooKeeperRetriesInfo & zookeeper_retries_info)
{
    if (zookeeper_retries_info.max_retries > 0)
    {
        ZooKeeperRetriesControl retries_ctl{"StorageReplicatedMergeTree::createTableSharedID", log.load(), zookeeper_retries_info};
        retries_ctl.retryLoop([&]
        {
            /// Refresh current_zookeeper on retry since it's not auto-updated during creation (RestartingThread not yet running).
            if (retries_ctl.isRetry())
                setZooKeeper();
            createTableSharedIDAttempt();
        });
    }
    else
    {
        createTableSharedIDAttempt();
    }
}

void StorageReplicatedMergeTree::createTableSharedIDAttempt() const
{
    LOG_DEBUG(log, "Creating shared ID for table {}", getStorageID().getNameForLogs());
    // can be set by the call to getTableSharedID
    if (table_shared_id != UUIDHelpers::Nil)
    {
        LOG_INFO(log, "Shared ID already set to {}", table_shared_id);
        return;
    }

    /// We may call getTableSharedID when table is shut down. If exception happen, restarting thread will be already turned
    /// off and nobody will reconnect our zookeeper connection. In this case we use zookeeper connection from
    /// context.
    ZooKeeperPtr zookeeper;
    if (shutdown_called.load())
        zookeeper = getZooKeeperIfTableShutDown();
    else
        zookeeper = getZooKeeper();

    String zookeeper_table_id_path = zkutil::joinZooKeeperPath(zookeeper_path, "table_shared_id");
    String id;
    if (!zookeeper->tryGet(zookeeper_table_id_path, id))
    {
        LOG_DEBUG(log, "Shared ID for table {} doesn't exist in ZooKeeper on path {}", getStorageID().getNameForLogs(), zookeeper_table_id_path);
        UUID table_id_candidate;
        auto local_storage_id = getStorageID();
        if (local_storage_id.uuid != UUIDHelpers::Nil)
            table_id_candidate = local_storage_id.uuid;
        else
            table_id_candidate = UUIDHelpers::generateV4();

        id = toString(table_id_candidate);
        LOG_DEBUG(log, "Got candidate ID {}, will try to create it in ZooKeeper on path {}", id, zookeeper_table_id_path);

        auto code = zookeeper->tryCreate(zookeeper_table_id_path, id, zkutil::CreateMode::Persistent);
        if (code == Coordination::Error::ZNODEEXISTS)
        { /// Other replica create node early
            id = zookeeper->get(zookeeper_table_id_path);
            LOG_DEBUG(log, "Shared ID on path {} concurrently created, will set ID {}", zookeeper_table_id_path, id);
        }
        else if (code == Coordination::Error::ZNONODE) /// table completely dropped, we can choose any id we want
        {
            id = toString(UUIDHelpers::Nil);
            LOG_DEBUG(log, "Table was completely dropped, and we can use anything as ID (will use {})", id);
        }
        else if (code != Coordination::Error::ZOK)
        {
            throw zkutil::KeeperException::fromPath(code, zookeeper_table_id_path);
        }
    }

    LOG_DEBUG(log, "Initializing table shared ID with {}", id);
    table_shared_id = parseFromString<UUID>(id);
}


zkutil::EphemeralNodeHolderPtr StorageReplicatedMergeTree::lockSharedDataTemporary(const String & part_name, const String & part_id, const DiskPtr & disk) const
{
    auto settings = getSettings();

    if (!disk || !disk->supportZeroCopyReplication() || !(*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        return {};

    zkutil::ZooKeeperPtr zookeeper = tryGetZooKeeper();
    if (!zookeeper)
        return {};

    String id = part_id;
    boost::replace_all(id, "/", "_");

    String zc_zookeeper_path = getZeroCopyPartPath(*getSettings(), disk->getDataSourceDescription().name(), getTableSharedID(),
        part_name, zookeeper_path, getContext())[0];

    String zookeeper_node = zkutil::joinZooKeeperPath(zc_zookeeper_path, id, replica_name);

    LOG_TRACE(log, "Set zookeeper temporary ephemeral lock {}", zookeeper_node);
    createZeroCopyLockNode(
        std::make_shared<ZooKeeperWithFaultInjection>(zookeeper), zookeeper_node, zkutil::CreateMode::Ephemeral, false);

    LOG_TRACE(log, "Zookeeper temporary ephemeral lock {} created", zookeeper_node);
    return zkutil::EphemeralNodeHolder::existing(zookeeper_node, *zookeeper);
}

void StorageReplicatedMergeTree::lockSharedData(
    const IMergeTreeDataPart & part,
    bool replace_existing_lock,
    std::optional<HardlinkedFiles> hardlinked_files) const
{
    LOG_DEBUG(log, "Trying to create zero-copy lock for part {}", part.name);
    auto zookeeper = tryGetZooKeeper();
    if (zookeeper)
        lockSharedData(part, std::make_shared<ZooKeeperWithFaultInjection>(zookeeper), replace_existing_lock, hardlinked_files);
}

void StorageReplicatedMergeTree::getLockSharedDataOps(
    const IMergeTreeDataPart & part,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    bool replace_existing_lock,
    std::optional<HardlinkedFiles> hardlinked_files,
    Coordination::Requests & requests) const
{
    auto settings = getSettings();

    if (!(*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        return;

    if (!part.getDataPartStorage().supportZeroCopyReplication())
        return;

    if (zookeeper->isNull())
        return;

    String id = part.getUniqueId();
    boost::replace_all(id, "/", "_");

    Strings zc_zookeeper_paths = getZeroCopyPartPath(
        *getSettings(), part.getDataPartStorage().getDiskType(), getTableSharedID(),
        part.name, zookeeper_path, getContext());

    String path_to_set_hardlinked_files;
    NameSet hardlinks;

    if (hardlinked_files.has_value() && !hardlinked_files->hardlinks_from_source_part.empty())
    {
        path_to_set_hardlinked_files = getZeroCopyPartPath(
            *getSettings(), part.getDataPartStorage().getDiskType(), hardlinked_files->source_table_shared_id,
            hardlinked_files->source_part_name, zookeeper_path, getContext())[0];

        hardlinks = hardlinked_files->hardlinks_from_source_part;
    }

    for (const auto & zc_zookeeper_path : zc_zookeeper_paths)
    {
        String zookeeper_node = zkutil::joinZooKeeperPath(zc_zookeeper_path, id, replica_name);

        if (!path_to_set_hardlinked_files.empty() && !hardlinks.empty())
        {
            LOG_DEBUG(log, "Locking shared node {} with hardlinks from the other shared node {}, "
                           "hardlinks: [{}]",
                      zookeeper_node, path_to_set_hardlinked_files,
                      boost::algorithm::join(hardlinks, ","));
        }

        getZeroCopyLockNodeCreateOps(
            zookeeper, zookeeper_node, requests, zkutil::CreateMode::Persistent,
            replace_existing_lock, path_to_set_hardlinked_files, hardlinks);
    }
}


void StorageReplicatedMergeTree::lockSharedData(
    const IMergeTreeDataPart & part,
    const ZooKeeperWithFaultInjectionPtr & zookeeper,
    bool replace_existing_lock,
    std::optional<HardlinkedFiles> hardlinked_files) const
{
    auto settings = getSettings();

    if (!(*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        return;

    if (!part.getDataPartStorage().supportZeroCopyReplication())
        return;

    if (zookeeper->isNull())
        return;

    String id = part.getUniqueId();
    boost::replace_all(id, "/", "_");

    Strings zc_zookeeper_paths = getZeroCopyPartPath(
        *getSettings(), part.getDataPartStorage().getDiskType(), getTableSharedID(),
        part.name, zookeeper_path, getContext());

    String path_to_set_hardlinked_files;
    NameSet hardlinks;

    if (hardlinked_files.has_value() && !hardlinked_files->hardlinks_from_source_part.empty())
    {
        path_to_set_hardlinked_files = getZeroCopyPartPath(
            *getSettings(), part.getDataPartStorage().getDiskType(), hardlinked_files->source_table_shared_id,
            hardlinked_files->source_part_name, zookeeper_path, getContext())[0];

        hardlinks = hardlinked_files->hardlinks_from_source_part;
    }

    for (const auto & zc_zookeeper_path : zc_zookeeper_paths)
    {
        String zookeeper_node = zkutil::joinZooKeeperPath(zc_zookeeper_path, id, replica_name);

        LOG_TRACE(log, "Trying to create zookeeper persistent lock {} with hardlinks [{}]", zookeeper_node, fmt::join(hardlinks, ", "));

        createZeroCopyLockNode(
            zookeeper, zookeeper_node, zkutil::CreateMode::Persistent,
            replace_existing_lock, path_to_set_hardlinked_files, hardlinks);

        LOG_TRACE(log, "Zookeeper persistent lock {} created", zookeeper_node);
    }
}

std::pair<bool, NameSet>
StorageReplicatedMergeTree::unlockSharedData(const IMergeTreeDataPart & part) const
{
    return unlockSharedData(part, std::make_shared<ZooKeeperWithFaultInjection>(nullptr));
}

std::pair<bool, NameSet>
StorageReplicatedMergeTree::unlockSharedData(const IMergeTreeDataPart & part, const ZooKeeperWithFaultInjectionPtr & zookeeper) const
{
    auto settings = getSettings();
    if (!(*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        return std::make_pair(true, NameSet{});

    if (!part.getDataPartStorage().supportZeroCopyReplication())
    {
        LOG_TRACE(log, "Part {} is not stored on zero-copy replicated disk, blobs can be removed", part.name);
        return std::make_pair(true, NameSet{});
    }

    auto shared_id = getTableSharedID();
    if (shared_id == toString(UUIDHelpers::Nil))
    {
        if (zookeeper->exists(zookeeper_path))
        {
            LOG_WARNING(log, "Not removing shared data for part {} because replica does not have metadata in ZooKeeper, "
                             "but table path exist and other replicas may exist. It may leave some garbage on S3", part.name);
            return std::make_pair(false, NameSet{});
        }
        LOG_TRACE(log, "Part {} blobs can be removed, because table {} completely dropped", part.name, getStorageID().getNameForLogs());
        return std::make_pair(true, NameSet{});
    }

    /// If part is temporary refcount file may be absent
    if (part.getDataPartStorage().existsFile(IMergeTreeDataPart::FILE_FOR_REFERENCES_CHECK))
    {
        auto ref_count = part.getDataPartStorage().getRefCount(IMergeTreeDataPart::FILE_FOR_REFERENCES_CHECK);
        if (ref_count > 0) /// Keep part shard info for frozen backups
        {
            LOG_TRACE(log, "Part {} has more than zero local references ({}), blobs cannot be removed", part.name, ref_count);
            return std::make_pair(false, NameSet{});
        }

        LOG_TRACE(log, "Part {} local references is zero, will check blobs can be removed in zookeeper", part.name);
    }
    else
    {
        LOG_TRACE(log, "Part {} looks temporary, because {} file doesn't exists, blobs can be removed", part.name, IMergeTreeDataPart::FILE_FOR_REFERENCES_CHECK);
        /// Temporary part with some absent file cannot be locked in shared mode
        return std::make_pair(true, NameSet{});
    }

    if (part.getState() == MergeTreeDataPartState::Temporary && part.is_temp)
    {
        /// Part {} is in temporary state and has it_temp flag. it means that it is under construction.
        /// That path hasn't been added to active set, no commit procedure has begun.
        /// The metadata files is about to delete now. Clichouse has to make a decision remove or preserve blobs on remote FS.
        /// In general remote data might be shared and has to be unlocked in the keeper before removing.
        /// However there are some cases when decision is clear without asking keeper:
        /// When the part has been fetched then remote data has to be preserved, part doesn't own it.
        /// When the part has been merged then remote data can be removed, part owns it.
        /// In opposition, when the part has been mutated in generally it hardlinks the files from source part.
        /// Therefore remote data could be shared, it has to be unlocked in the keeper.
        /// In order to track all that cases remove_tmp_policy is used.
        /// ClickHouse set that field as REMOVE_BLOBS or PRESERVE_BLOBS when it sure about the decision without asking keeper.

        if (part.remove_tmp_policy == IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS
            || part.remove_tmp_policy == IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::PRESERVE_BLOBS)
        {
            bool can_remove_blobs = part.remove_tmp_policy == IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS;
            LOG_INFO(log, "Looks like CH knows the origin of that part. "
                          "Part {} can be deleted without unlocking shared data in zookeeper. "
                          "Part blobs {}.",
                     part.name,
                     can_remove_blobs ? "will be removed" : "have to be preserved");
            return std::make_pair(can_remove_blobs, NameSet{});
        }
    }

    if (part.rows_count == 0 && part.remove_tmp_policy == IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS_OF_NOT_TEMPORARY)
    {
        /// It's a non-replicated empty part that was created to avoid unexpected parts after DROP_RANGE
        LOG_INFO(log, "Looks like {} is a non-replicated empty part that was created to avoid unexpected parts after DROP_RANGE, "
                      "blobs can be removed", part.name);
        return std::make_pair(true, NameSet{});
    }

    if (has_metadata_in_zookeeper.has_value() && !has_metadata_in_zookeeper)
    {
        if (zookeeper->exists(zookeeper_path))
        {
            LOG_WARNING(log, "Not removing shared data for part {} because replica does not have metadata in ZooKeeper, "
                             "but table path exist and other replicas may exist. It may leave some garbage on S3", part.name);
            return std::make_pair(false, NameSet{});
        }

        /// If table was completely dropped (no meta in zookeeper) we can safely remove parts
        return std::make_pair(true, NameSet{});
    }

    /// We remove parts during table shutdown. If exception happen, restarting thread will be already turned
    /// off and nobody will reconnect our zookeeper connection. In this case we use zookeeper connection from
    /// context.
    if (shutdown_called.load())
        zookeeper->setKeeper(getZooKeeperIfTableShutDown());
    else
        zookeeper->setKeeper(getZooKeeper());

    /// It can happen that we didn't had the connection to zookeeper during table creation, but actually
    /// table is completely dropped, so we can drop it without any additional checks.
    if (!has_metadata_in_zookeeper.has_value() && !zookeeper->exists(zookeeper_path))
        return std::make_pair(true, NameSet{});

    return unlockSharedDataByID(
        part.getUniqueId(),
        shared_id,
        part.info,
        replica_name,
        part.getDataPartStorage().getDiskType(),
        zookeeper,
        *getSettings(),
        log.load(),
        zookeeper_path,
        format_version,
        getContext());
}

namespace
{

/// What is going on here?
/// Actually we need this code because of flaws in hardlinks tracking. When we create child part during mutation we can hardlink some files from parent part, like
/// all_0_0_0:
///                     a.bin a.mrk2 columns.txt ...
/// all_0_0_0_1:          ^     ^
///                     a.bin a.mrk2 columns.txt
/// So when we deleting all_0_0_0 it doesn't remove blobs for a.bin and a.mrk2 because all_0_0_0_1 use them.
/// But sometimes we need an opposite. When we deleting all_0_0_0_1 it can be non replicated to other replicas, so we are the only owner of this part.
/// In this case when we will drop all_0_0_0_1 we will drop blobs for all_0_0_0. But it will lead to dataloss. For such case we need to check that other replicas
/// still need parent part.
std::pair<bool, NameSet> getParentLockedBlobs(const ZooKeeperWithFaultInjectionPtr & zookeeper_ptr, const std::string & zero_copy_part_path_prefix, const MergeTreePartInfo & part_info, MergeTreeDataFormatVersion format_version, LoggerPtr log)
{
    NameSet files_not_to_remove;

    /// No mutations -- no hardlinks -- no issues
    if (part_info.mutation == 0)
        return {false, files_not_to_remove};

    /// Getting all zero copy parts
    Strings parts_str;
    zookeeper_ptr->tryGetChildren(zero_copy_part_path_prefix, parts_str);

    /// Parsing infos. It's hard to convert info -> string for old-format merge tree
    /// so storing string as is.
    std::vector<std::pair<MergeTreePartInfo, std::string>> parts_infos;
    for (const auto & part_str : parts_str)
    {
        MergeTreePartInfo parent_candidate_info = MergeTreePartInfo::fromPartName(part_str, format_version);
        parts_infos.emplace_back(parent_candidate_info, part_str);
    }

    /// Sort is important. We need to find our closest parent, like:
    /// for part all_0_0_0_64 we can have parents
    /// all_0_0_0_6 < we need the closest parent, not others
    /// all_0_0_0_1
    /// all_0_0_0
    std::sort(parts_infos.begin(), parts_infos.end());
    std::string part_info_str = part_info.getPartNameV1();

    /// In reverse order to process from bigger to smaller
    for (const auto & [parent_candidate_info, part_candidate_info_str] : parts_infos | std::views::reverse)
    {
        if (parent_candidate_info == part_info)
            continue;

        /// We are mutation child of this parent
        if (part_info.isMutationChildOf(parent_candidate_info))
        {
            LOG_TRACE(log, "Found mutation parent {} for part {}", part_candidate_info_str, part_info_str);
            /// Get hardlinked files
            String files_not_to_remove_str;
            Coordination::Error code{};
            zookeeper_ptr->tryGet(zkutil::joinZooKeeperPath(zero_copy_part_path_prefix, part_candidate_info_str), files_not_to_remove_str, nullptr, nullptr, &code);
            if (code != Coordination::Error::ZOK)
            {
                LOG_INFO(log, "Cannot get parent files from ZooKeeper on path ({}), error {}, assuming the parent was removed concurrently",
                            zkutil::joinZooKeeperPath(zero_copy_part_path_prefix, part_candidate_info_str), code);
                continue;
            }

            if (!files_not_to_remove_str.empty())
            {
                boost::split(files_not_to_remove, files_not_to_remove_str, boost::is_any_of("\n "));
                LOG_TRACE(log, "Found files not to remove from parent part {}: [{}]", part_candidate_info_str, fmt::join(files_not_to_remove, ", "));
            }
            else
            {
                std::vector<std::string> children;
                code = zookeeper_ptr->tryGetChildren(zkutil::joinZooKeeperPath(zero_copy_part_path_prefix, part_candidate_info_str), children);
                if (code != Coordination::Error::ZOK)
                {
                    LOG_INFO(log, "Cannot get parent locks in ZooKeeper on path ({}), error {}, assuming the parent was removed concurrently",
                              zkutil::joinZooKeeperPath(zero_copy_part_path_prefix, part_candidate_info_str), errorMessage(code));
                    continue;
                }

                if (children.size() > 1 || (children.size() == 1 && children[0] != ZeroCopyLock::ZERO_COPY_LOCK_NAME))
                {
                    LOG_TRACE(log, "No files not to remove found for part {} from parent {}", part_info_str, part_candidate_info_str);
                }
                else
                {
                    /// The case when part is actually removed, but some stale replica trying to execute merge/mutation.
                    /// We shouldn't use the part to check hardlinked blobs, it just doesn't exist.
                    LOG_TRACE(log, "Part {} is not parent (only merge/mutation locks exist), refusing to use as parent", part_candidate_info_str);
                    continue;
                }
            }

            return {true, files_not_to_remove};
        }
    }
    LOG_TRACE(log, "No mutation parent found for part {}", part_info_str);
    return {false, files_not_to_remove};
}

}

std::pair<bool, NameSet> StorageReplicatedMergeTree::unlockSharedDataByID(
        String part_id, const String & table_uuid, const MergeTreePartInfo & part_info,
        const String & replica_name_, const std::string & disk_type, const ZooKeeperWithFaultInjectionPtr & zookeeper_ptr, const MergeTreeSettings & settings,
        LoggerPtr logger, const String & zookeeper_path_old, MergeTreeDataFormatVersion data_format_version, const ContextPtr & local_context)
{
    boost::replace_all(part_id, "/", "_");

    auto part_name = part_info.getPartNameV1();

    Strings zc_zookeeper_paths = getZeroCopyPartPath(settings, disk_type, table_uuid, part_name, zookeeper_path_old, local_context);

    bool part_has_no_more_locks = true;
    NameSet files_not_to_remove;

    for (const auto & zc_zookeeper_path : zc_zookeeper_paths)
    {
        String files_not_to_remove_str;
        zookeeper_ptr->tryGet(zc_zookeeper_path, files_not_to_remove_str);

        /// The hardlinked files are recorded only under the first path, so the files of all the paths must be kept.
        if (!files_not_to_remove_str.empty())
        {
            NameSet path_files_not_to_remove;
            boost::split(path_files_not_to_remove, files_not_to_remove_str, boost::is_any_of("\n "));
            files_not_to_remove.insert(path_files_not_to_remove.begin(), path_files_not_to_remove.end());
        }

        String zookeeper_part_uniq_node = zkutil::joinZooKeeperPath(zc_zookeeper_path, part_id);

        /// Delete our replica node for part from zookeeper (we are not interested in it anymore)
        String zookeeper_part_replica_node = zkutil::joinZooKeeperPath(zookeeper_part_uniq_node, replica_name_);

        auto [has_parent, parent_not_to_remove] = getParentLockedBlobs(
            zookeeper_ptr, zkutil::parentZooKeeperPath(zc_zookeeper_path), part_info, data_format_version, logger);

        files_not_to_remove.insert(parent_not_to_remove.begin(), parent_not_to_remove.end());

        LOG_TRACE(logger, "Removing zookeeper lock {} for part {} (files to keep: [{}])", zookeeper_part_replica_node, part_name, fmt::join(files_not_to_remove, ", "));

        fiu_do_on(FailPoints::zero_copy_unlock_zk_fail_before_op, { zookeeper_ptr->forceFailureBeforeOperation(); });
        fiu_do_on(FailPoints::zero_copy_unlock_zk_fail_after_op, { zookeeper_ptr->forceFailureAfterOperation(); });

        if (auto ec = zookeeper_ptr->tryRemove(zookeeper_part_replica_node); ec != Coordination::Error::ZOK)
        {
            /// Very complex case. It means that lock already doesn't exist when we tried to remove it.
            /// So we don't know are we owner of this part or not. Maybe we just mutated it, renamed on disk and failed to lock in ZK.
            /// But during mutation we can have hardlinks to another part. So it's not Ok to remove blobs of this part if it was mutated.
            if (ec == Coordination::Error::ZNONODE)
            {
                LOG_INFO(
                    logger,
                    "Lock on path {} for part {}, which {} a parent, doesn't exist, refuse to remove blobs",
                    zookeeper_part_replica_node,
                    part_name,
                    (has_parent ? "has" : "doesn't have"));
                return {false, {}};
            }
            else
            {
                throw zkutil::KeeperException::fromPath(ec, zookeeper_part_replica_node);
            }
        }

        /// Check, maybe we were the last replica and can remove part forever
        Strings children;
        zookeeper_ptr->tryGetChildren(zookeeper_part_uniq_node, children);

        if (!children.empty())
        {
            LOG_TRACE(logger, "Found {} ({}) zookeeper locks for {}", children.size(), fmt::join(children, ", "), zookeeper_part_uniq_node);
            part_has_no_more_locks = false;
            continue;
        }

        LOG_TRACE(logger, "No more children left for {}, will try to remove the whole node", zookeeper_part_uniq_node);


        auto error_code = zookeeper_ptr->tryRemove(zookeeper_part_uniq_node);

        if (error_code == Coordination::Error::ZOK)
        {
            LOG_TRACE(logger, "Removed last parent zookeeper lock {} for part {} with id {}", zookeeper_part_uniq_node, part_name, part_id);
        }
        else if (error_code == Coordination::Error::ZNOTEMPTY)
        {
            LOG_TRACE(
                logger,
                "Cannot remove last parent zookeeper lock {} for part {} with id {}, another replica locked part concurrently",
                zookeeper_part_uniq_node,
                part_name,
                part_id);
            part_has_no_more_locks = false;
            continue;
        }
        else if (error_code == Coordination::Error::ZNONODE)
        {
            LOG_TRACE(logger, "Node with parent zookeeper lock {} for part {} with id {} doesn't exist", zookeeper_part_uniq_node, part_name, part_id);
        }
        else
        {
            throw zkutil::KeeperException::fromPath(error_code, zookeeper_part_uniq_node);
        }


        /// Even when we have lock with same part name, but with different uniq, we can remove files on S3
        children.clear();
        String zookeeper_part_node = zkutil::parentZooKeeperPath(zookeeper_part_uniq_node);
        zookeeper_ptr->tryGetChildren(zookeeper_part_node, children);

        if (children.empty())
        {
            /// Cleanup after last uniq removing
            error_code = zookeeper_ptr->tryRemove(zookeeper_part_node);

            if (error_code == Coordination::Error::ZOK)
            {
                LOG_TRACE(logger, "Removed last parent zookeeper lock {} for part {} (part is finally unlocked)", zookeeper_part_node, part_name);
            }
            else if (error_code == Coordination::Error::ZNOTEMPTY)
            {
                LOG_TRACE(logger, "Cannot remove last parent zookeeper lock {} for part {}, another replica locked part concurrently", zookeeper_part_uniq_node, part_name);
            }
            else if (error_code == Coordination::Error::ZNONODE)
            {
                /// We don't know what to do, because this part can be mutation part
                /// with hardlinked columns. Since we don't have this information (about blobs not to remove)
                /// we refuse to remove blobs.
                LOG_WARNING(logger, "Node with parent zookeeper lock {} for part {} doesn't exist (part was unlocked before), refuse to remove blobs", zookeeper_part_uniq_node, part_name);
                return {false, {}};
            }
            else
            {
                throw zkutil::KeeperException::fromPath(error_code, zookeeper_part_uniq_node);
            }
        }
        else
        {
            /// It's possible that we have two instances of the same part with different blob names of
            /// FILE_FOR_REFERENCES_CHECK aka checksums.txt aka part_unique_id,
            /// and other files in both parts are hardlinks (the same blobs are shared between part instances).
            /// It's possible after unsuccessful attempts to commit a mutated part to zk.
            /// It's not a problem if we have found the mutation parent (so we have files_not_to_remove).
            /// But in rare cases mutations parents could have been already removed (so we don't have the list of hardlinks).

            /// I'm not 100% sure that parent_not_to_remove list cannot be incomplete (when we've found a parent)
            if (part_info.mutation && !has_parent)
                part_has_no_more_locks = false;

            LOG_TRACE(logger, "Can't remove parent zookeeper lock {} for part {}, because children {} ({}) exists (can remove blobs: {})",
                zookeeper_part_node, part_name, children.size(), fmt::join(children, ", "), part_has_no_more_locks);
        }
    }

    return std::make_pair(part_has_no_more_locks, files_not_to_remove);
}


MergeTreeData::MutableDataPartPtr StorageReplicatedMergeTree::tryToFetchIfShared(
    const IMergeTreeDataPart & part,
    const DiskPtr & disk,
    const String & path)
{
    const auto settings = getSettings();
    auto data_source_description = disk->getDataSourceDescription();
    if (!(disk->supportZeroCopyReplication() && (*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication]))
        return nullptr;

    String replica = getSharedDataReplica(part, data_source_description);

    /// We can't fetch part when none replicas have this part on a same type remote disk
    if (replica.empty())
        return nullptr;

    return executeFetchShared(replica, part.name, disk, path);
}

String StorageReplicatedMergeTree::getSharedDataReplica(
    const IMergeTreeDataPart & part, const DataSourceDescription & data_source_description) const
{
    String best_replica;

    zkutil::ZooKeeperPtr zookeeper = tryGetZooKeeper();
    if (!zookeeper)
        return "";

    Strings zc_zookeeper_paths = getZeroCopyPartPath(*getSettings(), data_source_description.name(), getTableSharedID(), part.name,
            zookeeper_path, getContext());

    std::set<String> replicas;

    for (const auto & zc_zookeeper_path : zc_zookeeper_paths)
    {
        Strings ids;
        zookeeper->tryGetChildren(zc_zookeeper_path, ids);

        for (const auto & id : ids)
        {
            String zookeeper_part_uniq_node = zkutil::joinZooKeeperPath(zc_zookeeper_path, id);
            Strings id_replicas;
            zookeeper->tryGetChildren(zookeeper_part_uniq_node, id_replicas);
            LOG_TRACE(log, "Found zookeeper replicas for {}: {}", zookeeper_part_uniq_node, id_replicas.size());
            replicas.insert(id_replicas.begin(), id_replicas.end());
        }
    }

    LOG_TRACE(log, "Found zookeeper replicas for part {}: {}", part.name, replicas.size());

    Strings active_replicas;

    /// TODO: Move best replica choose in common method (here is the same code as in StorageReplicatedMergeTree::fetchPartition)

    /// Leave only active replicas.
    active_replicas.reserve(replicas.size());

    for (const String & replica : replicas)
        if ((replica != replica_name) && (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"))))
            active_replicas.push_back(replica);

    LOG_TRACE(log, "Found zookeeper active replicas for part {}: {}", part.name, active_replicas.size());

    if (active_replicas.empty())
        return "";

    /** You must select the best (most relevant) replica.
    * This is a replica with the maximum `log_pointer`, then with the minimum `queue` size.
    * NOTE This is not exactly the best criteria. It does not make sense to download old partitions,
    *  and it would be nice to be able to choose the replica closest by network.
    * NOTE Of course, there are data races here. You can solve it by retrying.
    */
    Int64 max_log_pointer = -1;
    UInt64 min_queue_size = std::numeric_limits<UInt64>::max();

    for (const String & replica : active_replicas)
    {
        String current_replica_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica);

        String log_pointer_str = zookeeper->get(zkutil::joinZooKeeperPath(current_replica_path, "log_pointer"));
        Int64 log_pointer = log_pointer_str.empty() ? 0 : parse<UInt64>(log_pointer_str);

        Coordination::Stat stat;
        zookeeper->get(zkutil::joinZooKeeperPath(current_replica_path, "queue"), &stat);
        size_t queue_size = stat.numChildren;

        if (log_pointer > max_log_pointer
            || (log_pointer == max_log_pointer && queue_size < min_queue_size))
        {
            max_log_pointer = log_pointer;
            min_queue_size = queue_size;
            best_replica = replica;
        }
    }

    return best_replica;
}

Strings StorageReplicatedMergeTree::getZeroCopyPartPath(
    const MergeTreeSettings & settings, const std::string & disk_type, const String & table_uuid,
    const String & part_name, const String & zookeeper_path_old, const ContextPtr & local_context)
{
    Strings res;

    String zero_copy = fmt::format("zero_copy_{}", disk_type);

    String new_path
        = zkutil::joinZooKeeperPath(local_context->getMacros()->expand(settings[MergeTreeSetting::remote_fs_zero_copy_zookeeper_path].toString()), zero_copy, table_uuid, part_name);
    res.push_back(std::move(new_path));
    if (settings[MergeTreeSetting::remote_fs_zero_copy_path_compatible_mode] && !zookeeper_path_old.empty())
    { /// Compatibility mode for cluster with old and new versions
        String old_path = zkutil::joinZooKeeperPath(zookeeper_path_old, zero_copy, "shared", part_name);
        res.push_back(std::move(old_path));
    }

    return res;
}

void StorageReplicatedMergeTree::watchZeroCopyLock(const String & part_name, const DiskPtr & disk)
{
    auto path = getZeroCopyPartPath(part_name, disk);
    if (path)
    {
        auto zookeeper = getZooKeeper();
        auto lock_path = zkutil::joinZooKeeperPath(*path, "part_exclusive_lock");
        LOG_TEST(log, "Adding zero-copy lock on {}", lock_path);
        /// Looks ugly, but we cannot touch any storage fields inside Watch callback
        /// because it could lead to use-after-free (storage dropped and watch triggered)
        std::shared_ptr<std::atomic<bool>> flag = std::make_shared<std::atomic<bool>>(true);
        std::string replica;

        /// The id is a cache key of the watch callback, so it must be unique for every registration.
        static std::atomic<UInt64> watch_counter{0};
        auto watch = zookeeper->createWatchFromRawCallback(fmt::format("watchZeroCopyLock::{}", watch_counter.fetch_add(1)), [flag]() -> Coordination::WatchCallback
        {
            return [flag](const auto &)
            {
                *flag = false;
            };
        });
        watch.setTriggeredEvent(ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeLeaderElection);
        bool exists = zookeeper->tryGetWatch(lock_path, replica, nullptr, watch);

        if (exists)
        {
            std::lock_guard lock(existing_zero_copy_locks_mutex);
            existing_zero_copy_locks[lock_path] = ZeroCopyLockDescription{replica, flag};
        }
    }
}

bool StorageReplicatedMergeTree::checkZeroCopyLockExists(const String & part_name, const DiskPtr & disk, String & lock_replica)
{
    auto path = getZeroCopyPartPath(part_name, disk);

    std::lock_guard lock(existing_zero_copy_locks_mutex);
    /// Cleanup abandoned locks during each check. The set of locks is small and this is quite fast loop.
    /// Also it's hard to properly remove locks because we can execute replication queue
    /// in arbitrary order and some parts can be replaced by covering parts without merges.
    for (auto it = existing_zero_copy_locks.begin(); it != existing_zero_copy_locks.end();)
    {
        if (*it->second.exists)
            ++it;
        else
        {
            LOG_TEST(log, "Removing zero-copy lock on {}", it->first);
            it = existing_zero_copy_locks.erase(it);
        }
    }

    if (path)
    {
        auto lock_path = zkutil::joinZooKeeperPath(*path, "part_exclusive_lock");
        if (auto it = existing_zero_copy_locks.find(lock_path); it != existing_zero_copy_locks.end())
        {
            lock_replica = it->second.replica;
            if (*it->second.exists)
            {
                LOG_TEST(log, "Zero-copy lock on path {} exists", it->first);
                return true;
            }
        }

        LOG_TEST(log, "Zero-copy lock on path {} doesn't exist", lock_path);
    }

    return false;
}

std::optional<String> StorageReplicatedMergeTree::getZeroCopyPartPath(const String & part_name, const DiskPtr & disk)
{
    if (!disk || !disk->supportZeroCopyReplication())
        return std::nullopt;

    return getZeroCopyPartPath(*getSettings(), disk->getDataSourceDescription().name(), getTableSharedID(), part_name, zookeeper_path, getContext())[0];
}

bool StorageReplicatedMergeTree::waitZeroCopyLockToDisappear(const ZeroCopyLock & lock, size_t milliseconds_to_wait)
{
    if (lock.isLocked())
        return true;

    if (partial_shutdown_called.load(std::memory_order_relaxed))
        return true;

    auto lock_path = lock.lock->getLockPath();
    zkutil::ZooKeeperPtr zookeeper = tryGetZooKeeper();
    if (!zookeeper)
        return true;

    Stopwatch time_waiting;
    const auto & stop_waiting = [&]()
    {
        bool timeout_exceeded = milliseconds_to_wait < time_waiting.elapsedMilliseconds();
        return partial_shutdown_called.load(std::memory_order_relaxed) || is_readonly.load(std::memory_order_relaxed) || timeout_exceeded;
    };

    return zookeeper->waitForDisappear(lock_path, stop_waiting);
}

std::optional<ZeroCopyLock> StorageReplicatedMergeTree::tryCreateZeroCopyExclusiveLock(const String & part_name, const DiskPtr & disk)
{
    if (!disk || !disk->supportZeroCopyReplication())
        return std::nullopt;

    if (partial_shutdown_called.load(std::memory_order_relaxed) || is_readonly.load(std::memory_order_relaxed))
        return std::nullopt;

    zkutil::ZooKeeperPtr zookeeper = tryGetZooKeeper();
    if (!zookeeper)
        return std::nullopt;

    String zc_zookeeper_path = *getZeroCopyPartPath(part_name, disk);

    /// Just recursively create ancestors for lock
    zookeeper->createAncestors(zc_zookeeper_path + "/");

    /// Create actual lock
    ZeroCopyLock lock(zookeeper, zc_zookeeper_path, replica_name);
    lock.lock->tryLock();
    return lock;
}

bool StorageReplicatedMergeTree::checkIfDetachedPartExists(const String & part_name)
{
    for (const auto & disk : getStoragePolicy()->getDisks())
    {
        for (auto it = disk->iterateDirectory(pathToGenericString(fs::path(getRelativeDataPath()) / DETACHED_DIR_NAME)); it->isValid(); it->next())
        {
            if (it->name() == part_name)
                return true;
        }
    }
    return false;
}


bool StorageReplicatedMergeTree::checkIfDetachedPartitionExists(const String & partition_name)
{
    for (const auto & disk : getStoragePolicy()->getDisks())
    {
        for (auto it = disk->iterateDirectory(pathToGenericString(fs::path(getRelativeDataPath()) / DETACHED_DIR_NAME)); it->isValid(); it->next())
        {
            const String file_name = it->name();
            auto part_info = MergeTreePartInfo::tryParsePartName(file_name, format_version);

            if (part_info && part_info->getPartitionId() == partition_name)
                return true;
        }
    }
    return false;
}


bool StorageReplicatedMergeTree::createEmptyPartInsteadOfLost(zkutil::ZooKeeperPtr zookeeper, const String & lost_part_name)
{
    if (is_readonly)
    {
        LOG_WARNING(log, "Cannot replace lost part {} with empty part because replica is readonly", lost_part_name);
        return false;
    }

    LOG_INFO(log, "Going to replace lost part {} with empty part", lost_part_name);

    auto new_part_info = MergeTreePartInfo::fromPartName(lost_part_name, format_version);
    auto table_metadata = getInMemoryMetadataPtr(getContext(), false);

    MergeTreePartition partition;
    /// Use a sibling part's metadata when possible so patch parts get patch-part metadata.
    StorageMetadataPtr metadata_snapshot = table_metadata;
    std::optional<PatchPartIndex> patch_part_index;
    {
        auto lock = readLockParts();

        auto parts_in_partition = getDataPartsPartitionRange(new_part_info.getPartitionId());
        if (!parts_in_partition.empty())
        {
            const auto & source_part = *parts_in_partition.begin();
            partition = source_part->partition;
            metadata_snapshot = getMetadataSnapshotForEmptyPart(*source_part);

            if (source_part->info.isPatch())
                patch_part_index = source_part->getPatchPartIndex().cloneEmpty();
        }
        else if (new_part_info.isPatch())
        {
            /// Metadata of a patch part (its columns and patch part index) can be taken only from a sibling
            /// patch part. The partition id stores only a hash of the patch column names, so it cannot be
            /// used to reconstruct them.
            LOG_WARNING(log, "Empty part {} is not created instead of lost patch part because there are no active parts "
                             "in patch partition {}, resolve this manually using DROP/DETACH PARTITION.",
                        lost_part_name, new_part_info.getPartitionId());
            return false;
        }
        else if (auto parsed_partition = MergeTreePartition::tryParseValueFromID(
                     new_part_info.getPartitionId(),
                     MergeTreePartition::adjustPartitionKey(table_metadata, getContext()).sample_block))
        {
            partition = MergeTreePartition(*parsed_partition);
        }
        else
        {
            LOG_WARNING(log, "Empty part {} is not created instead of lost part because there are no parts in partition {} (it's empty), "
                             "resolve this manually using DROP/DETACH PARTITION.", lost_part_name, new_part_info.getPartitionId());
            return false;
        }
    }

    auto [new_data_part, tmp_dir_holder] = createEmptyPart(new_part_info, partition, lost_part_name, metadata_snapshot, NO_TRANSACTION_PTR, std::move(patch_part_index));
    new_data_part->setName(lost_part_name);

    try
    {
        MergeTreeData::Transaction transaction(*this, NO_TRANSACTION_RAW);
        auto replaced_parts = renameTempPartAndReplace(new_data_part, transaction, /*rename_in_transaction=*/ true);
        new_data_part->getDataPartStorage().commitTransaction();
        transaction.renameParts();

        if (!replaced_parts.empty())
        {
            Strings part_names;
            for (const auto & part : replaced_parts)
                part_names.emplace_back(part->name);

            /// Why this exception is not a LOGICAL_ERROR? Because it's possible
            /// to have some source parts for the lost part if replica currently
            /// cloning from another replica, but source replica lost covering
            /// part and finished MERGE_PARTS before clone. It's an extremely
            /// rare case and it's unclear how to resolve it better. Eventually
            /// source replica will replace lost part with empty part and we
            /// will fetch this empty part instead of our source parts. This
            /// will make replicas consistent, but some data will be lost.
            throw Exception(ErrorCodes::INCORRECT_DATA,
                            "Tried to create empty part {}, but it replaces existing parts {}.",
                            lost_part_name, fmt::join(part_names, ", "));
        }

        lockSharedData(*new_data_part, false, {});

        while (true)
        {
            if (shutdown_called || partial_shutdown_called)
                throw Exception(ErrorCodes::ABORTED, "Cannot create an empty part because shutdown called");

            /// Replica may become readonly during the operation due to ZooKeeper issues.
            /// In this case, we should not try to create an empty part.
            if (is_readonly)
            {
                LOG_WARNING(log, "Cannot replace lost part {} with empty part because replica became readonly", lost_part_name);
                return false;
            }

            /// We should be careful when creating an empty part, because we are not sure that this part is still needed.
            /// For example, it's possible that part (or partition) was dropped (or replaced) concurrently.
            /// We can enqueue part for check from DataPartExchange or SelectProcessor
            /// and it's hard to synchronize it with ReplicatedMergeTreeQueue and PartCheckThread...
            /// But at least we can ignore parts that are definitely not needed according to virtual parts and drop ranges.
            auto merge_predicate = queue.getMergePredicate(zookeeper, PartitionIdsHint{new_part_info.getPartitionId()});
            String covering_virtual = merge_predicate->getCoveringVirtualPart(lost_part_name);
            if (covering_virtual.empty())
            {
                LOG_WARNING(log, "Will not create empty part instead of lost {}, because there's no covering part in replication queue", lost_part_name);
                return false;
            }
            MergeTreePartInfo drop_info;
            if (merge_predicate->isGoingToBeDropped(MergeTreePartInfo::fromPartName(lost_part_name, format_version), &drop_info))
            {
                LOG_WARNING(log, "Will not create empty part instead of lost {}, "
                                 "because it's going to be removed (by range {})",
                            lost_part_name, drop_info.getPartNameForLogs());
                return false;
            }

            Coordination::Requests ops;
            Coordination::Stat replicas_stat;
            auto replicas_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas");
            Strings replicas = zookeeper->getChildren(replicas_path, &replicas_stat);

            ops.emplace_back(zkutil::makeCheckRequest(zookeeper_path + "/log", merge_predicate->getVersion()));

            /// In rare cases new replica can appear during check
            ops.emplace_back(zkutil::makeCheckRequest(replicas_path, replicas_stat.version));

            for (const String & replica : replicas)
            {
                String current_part_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "parts", lost_part_name);

                /// We must be sure that this part doesn't exist on other replicas
                if (!zookeeper->exists(current_part_path))
                {
                    zkutil::addCheckNotExistsRequest(ops, *zookeeper, current_part_path);
                }
                else
                {
                    throw Exception(ErrorCodes::DUPLICATE_DATA_PART,
                                    "Part {} already exists on replica {} on path {}",
                                    lost_part_name, replica, current_part_path);
                }
            }

            /// Two replicas may try to commit an empty part simultaneously, so some lost part may be counted twice in lost_part_count.
            /// Ensure that we are the first replica who commits that part.
            size_t num_check_ops_unused = 0;
            bool part_found = getOpsToCheckPartChecksumsAndCommit(std::make_shared<ZooKeeperWithFaultInjection>(zookeeper),
                new_data_part, /*hardlinked_files*/ {}, /*replace_zero_copy_lock*/ true, ops, num_check_ops_unused);
            if (part_found)
                throw Exception(ErrorCodes::DUPLICATE_DATA_PART, "Found part on another replica, probably it was already replaced");

            /// Increment lost_part_count
            auto lost_part_count_path = zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count");
            Coordination::Stat lost_part_count_stat;
            String lost_part_count_str;
            if (zookeeper->tryGet(lost_part_count_path, lost_part_count_str, &lost_part_count_stat))
            {
                UInt64 lost_part_count = lost_part_count_str.empty() ? 0 : parse<UInt64>(lost_part_count_str);
                ops.emplace_back(zkutil::makeSetRequest(lost_part_count_path, toString(lost_part_count + 1), lost_part_count_stat.version));
            }
            else
            {
                ops.emplace_back(zkutil::makeCreateRequest(lost_part_count_path, "1", zkutil::CreateMode::Persistent));
            }

            ThreadFuzzer::maybeInjectSleep();

            Coordination::Responses responses;
            auto code = zookeeper->tryMulti(ops, responses, /* check_session_valid */ true);
            if (code == Coordination::Error::ZOK)
            {
                transaction.commit();
                break;
            }
            if (code == Coordination::Error::ZBADVERSION)
            {
                LOG_INFO(log, "Looks like log was updated or new replica appeared while creating new empty part, will retry");
            }
            else
            {
                zkutil::KeeperMultiException::check(code, ops, responses);
            }
        }
    }
    catch (const Exception & ex)
    {
        LOG_WARNING(log, "Cannot commit empty part {} with error {}", lost_part_name, ex.displayText());
        return false;
    }

    LOG_INFO(log, "Created empty part {} instead of lost part", lost_part_name);

    return true;
}

void StorageReplicatedMergeTree::getZeroCopyLockNodeCreateOps(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const String & zookeeper_node, Coordination::Requests & requests,
    int32_t mode, bool replace_existing_lock,
    const String & path_to_set_hardlinked_files, const NameSet & hardlinked_files)
{

    /// Ephemeral locks can be created only when we fetch shared data.
    /// So it never require to create ancestors. If we create them
    /// race condition with source replica drop is possible.
    if (mode == zkutil::CreateMode::Persistent)
        zookeeper->checkExistsAndGetCreateAncestorsOps(zookeeper_node, requests);

    if (replace_existing_lock && zookeeper->exists(zookeeper_node))
    {
        requests.emplace_back(zkutil::makeRemoveRequest(zookeeper_node, -1));
        requests.emplace_back(zkutil::makeCreateRequest(zookeeper_node, "", mode));
        if (!path_to_set_hardlinked_files.empty() && !hardlinked_files.empty())
        {
            std::string data = boost::algorithm::join(hardlinked_files, "\n");
            /// List of files used to detect hardlinks. path_to_set_hardlinked_files --
            /// is a path to source part zero copy node. During part removal hardlinked
            /// files will be left for source part.
            requests.emplace_back(zkutil::makeSetRequest(path_to_set_hardlinked_files, data, -1));
        }
    }
    else
    {
        Coordination::Requests ops;
        if (!path_to_set_hardlinked_files.empty() && !hardlinked_files.empty())
        {
            std::string data = boost::algorithm::join(hardlinked_files, "\n");
            /// List of files used to detect hardlinks. path_to_set_hardlinked_files --
            /// is a path to source part zero copy node. During part removal hardlinked
            /// files will be left for source part.
            requests.emplace_back(zkutil::makeSetRequest(path_to_set_hardlinked_files, data, -1));
        }
        requests.emplace_back(zkutil::makeCreateRequest(zookeeper_node, "", mode));
    }
}


void StorageReplicatedMergeTree::createZeroCopyLockNode(
    const ZooKeeperWithFaultInjectionPtr & zookeeper, const String & zookeeper_node, int32_t mode,
    bool replace_existing_lock, const String & path_to_set_hardlinked_files, const NameSet & hardlinked_files)
{
    /// In rare case other replica can remove path between createAncestors and createIfNotExists
    /// So we make up to 5 attempts

    auto is_ephemeral = [&](const String & node_path) -> bool
    {
        String dummy_res;
        Coordination::Stat node_stat;
        if (zookeeper->tryGet(node_path, dummy_res, &node_stat))
            return node_stat.ephemeralOwner;
        return false;
    };

    bool created = false;
    for (int attempts = 5; attempts > 0; --attempts)
    {
        Coordination::Requests ops;
        Coordination::Responses responses;
        getZeroCopyLockNodeCreateOps(zookeeper, zookeeper_node, ops, mode, replace_existing_lock, path_to_set_hardlinked_files, hardlinked_files);

        fiu_do_on(FailPoints::zero_copy_lock_zk_fail_before_op, { zookeeper->forceFailureBeforeOperation(); });
        fiu_do_on(FailPoints::zero_copy_lock_zk_fail_after_op, { zookeeper->forceFailureAfterOperation(); });

        auto error = zookeeper->tryMulti(ops, responses);
        if (error == Coordination::Error::ZOK)
        {
            created = true;
            break;
        }
        if (mode == zkutil::CreateMode::Persistent)
        {
            if (error == Coordination::Error::ZNONODE)
                continue;

            if (error == Coordination::Error::ZNODEEXISTS)
            {
                if (is_ephemeral(zookeeper_node))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Node {} already exists, but it is ephemeral", zookeeper_node);

                size_t failed_op = zkutil::getFailedOpIndex(error, responses);
                /// Part was locked before, unfortunately it's possible during moves
                if (ops[failed_op]->getPath() == zookeeper_node)
                {
                    created = true;
                    break;
                }
                continue;
            }
        }
        else if (mode == zkutil::CreateMode::Ephemeral)
        {
            /// It is super rare case when we had part, but it was lost and we were unable to unlock it from keeper.
            /// Now we are trying to fetch it from other replica and unlocking.
            if (error == Coordination::Error::ZNODEEXISTS)
            {
                size_t failed_op = zkutil::getFailedOpIndex(error, responses);
                if (ops[failed_op]->getPath() == zookeeper_node)
                {
                    LOG_WARNING(
                        getLogger("ZeroCopyLocks"),
                        "Replacing persistent lock with ephemeral for path {}. It can happen only in case of local part loss",
                        zookeeper_node);
                    replace_existing_lock = true;
                    continue;
                }
            }
        }

        zkutil::KeeperMultiException::check(error, ops, responses);
    }

    if (!created)
    {
        String mode_str = mode == zkutil::CreateMode::Persistent ? "persistent" : "ephemeral";
        throw Exception(ErrorCodes::NOT_FOUND_NODE,
                        "Cannot create {} zero copy lock {} because part was unlocked from zookeeper",
                        mode_str, zookeeper_node);
    }
}

bool StorageReplicatedMergeTree::removeDetachedPart(DiskPtr disk, const String & path, const String & part_name)
{
    auto settings_ptr = getSettings();
    if (disk->supportZeroCopyReplication() && (*settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        String table_id = getTableSharedID();
        return removeSharedDetachedPart(disk, path, part_name, table_id, replica_name, zookeeper_path, getContext(), current_zookeeper);
    }

    disk->removeRecursive(path);

    return false;
}


bool StorageReplicatedMergeTree::removeSharedDetachedPart(DiskPtr disk, const String & path, const String & part_name, const String & table_uuid,
    const String & detached_replica_name, const String & detached_zookeeper_path, const ContextPtr & local_context, const zkutil::ZooKeeperPtr & zookeeper)
{
    bool keep_shared = false;

    NameSet files_not_to_remove;

    // zero copy replication is only available since format version 1 so we can safely use it here
    auto part_info = DetachedPartInfo::parseDetachedPartName(disk, part_name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    if (!part_info.valid_name)
        throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Invalid detached part name {} on disk {}", path, disk->getName());

    fs::path checksums = fs::path(path) / IMergeTreeDataPart::FILE_FOR_REFERENCES_CHECK;
    if (disk->existsFile(pathToGenericString(checksums)))
    {
        if (disk->getRefCount(pathToGenericString(checksums)) == 0)
        {
            String id = disk->getUniqueId(pathToGenericString(checksums));
            bool can_remove = false;
            std::tie(can_remove, files_not_to_remove) = StorageReplicatedMergeTree::unlockSharedDataByID(
                id, table_uuid, part_info,
                detached_replica_name,
                disk->getDataSourceDescription().name(),
                std::make_shared<ZooKeeperWithFaultInjection>(zookeeper), local_context->getReplicatedMergeTreeSettings(),
                getLogger("StorageReplicatedMergeTree"),
                detached_zookeeper_path,
                MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING,
                local_context);

            keep_shared = !can_remove;
        }
        else
            keep_shared = true;
    }

    disk->removeSharedRecursive(path, keep_shared, files_not_to_remove);

    return keep_shared;
}


void StorageReplicatedMergeTree::createAndStoreFreezeMetadata(DiskPtr disk, DataPartPtr, String backup_part_path) const
{
    if (disk->supportZeroCopyReplication())
    {
        FreezeMetaData meta;
        meta.fill(*this);
        meta.save(disk, backup_part_path);
    }
}


void StorageReplicatedMergeTree::applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::applyMetadataChangesToCreateQueryForBackup");
    try
    {
        /// Try to adjust the create query using values from ZooKeeper.
        auto zookeeper = getZooKeeper();
        auto columns_from_entry = ColumnsDescription::parse(zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "columns")));
        auto current_metadata = getInMemoryMetadataPtr(getContext(), false);

        /// Comment ALTERs are not replicated through ZooKeeper, so the backup keeps the comments this replica has
        /// applied, except for columns it does not have yet or has with another type than the snapshot.
        for (const auto & column : current_metadata->columns)
        {
            const auto * entry_column = columns_from_entry.tryGet(column.name);
            if (entry_column && entry_column->comment != column.comment && entry_column->type->equals(*column.type))
                columns_from_entry.modify(column.name, [&](ColumnDescription & c) { c.comment = column.comment; });
        }

        auto metadata_from_entry = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
            zookeeper->get(zkutil::joinZooKeeperPath(zookeeper_path, "metadata")), columns_from_entry,
            current_metadata->add_minmax_index_for_numeric_columns,
            current_metadata->add_minmax_index_for_string_columns,
            getContext());
        const auto table_metadata = ReplicatedMergeTreeTableMetadata(*this, current_metadata);
        auto metadata_diff = table_metadata.checkAndFindDiff(metadata_from_entry, current_metadata->columns, current_metadata->virtuals, getStorageID().getNameForLogs(), getContext());
        auto adjusted_metadata = metadata_diff.getNewMetadata(columns_from_entry, current_metadata->virtuals, getContext(), *current_metadata);
        applyMetadataChangesToCreateQuery(create_query, adjusted_metadata, getContext(), false);
    }
    catch (...)
    {
        /// We can continue making a backup with non-adjusted query.
        tryLogCurrentException(log, fmt::format("Failed to apply metadata changes to the create query of table {}", getStorageID().getNameForLogs()));
    }
}

void StorageReplicatedMergeTree::backupData(
    BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    /// First we generate backup entries in the same way as an ordinary MergeTree does.
    /// But then we don't add them to the BackupEntriesCollector right away,
    /// because we need to coordinate them with other replicas (other replicas can have better parts).

    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::backupData");
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    auto local_context = backup_entries_collector.getContext();
    auto zookeeper_retries_info = backup_entries_collector.getZooKeeperRetriesInfo();

    DataPartsVector data_parts;
    if (partitions)
        data_parts = getVisibleDataPartsVectorInPartitions(local_context, getPartitionIDsFromQuery(*partitions, local_context));
    else
        data_parts = getVisibleDataPartsVector(local_context);

    auto parts_backup_entries = backupParts(data_parts, /* data_path_in_backup */ "", backup_settings, local_context);

    /// The post task below keeps these entries until all tables are collected.
    size_t num_backup_entries = 0;
    for (const auto & part_backup_entries : parts_backup_entries)
        num_backup_entries += part_backup_entries.backup_entries.size();
    backup_entries_collector.countBackupEntriesHeldByPostTask(num_backup_entries);

    auto coordination = backup_entries_collector.getBackupCoordination();

    coordination->addReplicatedDataPath(zookeeper_info.full_path, data_path_in_backup);

    using PartNameAndChecksum = IBackupCoordination::PartNameAndChecksum;
    std::vector<PartNameAndChecksum> part_names_with_hashes;
    part_names_with_hashes.reserve(parts_backup_entries.size());
    for (const auto & part_backup_entries : parts_backup_entries)
        part_names_with_hashes.emplace_back(PartNameAndChecksum{part_backup_entries.part_name, part_backup_entries.part_checksum});

    /// Send our list of part names to the coordination (to compare with other replicas).
    coordination->addReplicatedPartNames(zookeeper_info.full_path, getStorageID().getFullTableName(), getReplicaName(), part_names_with_hashes);

    /// Send a list of mutations to the coordination too (we need to find the mutations which are not finished for added part names).
    {
        const String mutations_node_path = zkutil::joinZooKeeperPath(zookeeper_path, "mutations");
        zkutil::ZooKeeperPtr zookeeper;

        bool exists = false;
        Strings mutation_ids;
        {
            ZooKeeperRetriesControl retries_ctl("getMutations", log.load(), zookeeper_retries_info);
            retries_ctl.retryLoop([&]()
            {
                if (!zookeeper || zookeeper->expired())
                    zookeeper = local_context->getDefaultOrAuxiliaryZooKeeper(zookeeper_info.zookeeper_name);
                exists = (zookeeper->tryGetChildren(mutations_node_path, mutation_ids) == Coordination::Error::ZOK);
            });
        }

        if (exists)
        {
            std::vector<IBackupCoordination::MutationInfo> mutation_infos;
            mutation_infos.reserve(mutation_ids.size());

            for (const auto & mutation_id : mutation_ids)
            {
                bool mutation_id_exists = false;
                String mutation;

                ZooKeeperRetriesControl retries_ctl("getMutation", log.load(), zookeeper_retries_info);
                retries_ctl.retryLoop([&]()
                {
                    if (!zookeeper || zookeeper->expired())
                        zookeeper = local_context->getDefaultOrAuxiliaryZooKeeper(zookeeper_info.zookeeper_name);
                    mutation_id_exists = zookeeper->tryGet(zkutil::joinZooKeeperPath(mutations_node_path, mutation_id), mutation);
                });

                if (mutation_id_exists)
                    mutation_infos.emplace_back(IBackupCoordination::MutationInfo{mutation_id, mutation});
            }

            if (!mutation_infos.empty())
                coordination->addReplicatedMutations(zookeeper_info.full_path, getStorageID().getFullTableName(), getReplicaName(), mutation_infos);
        }
    }

    /// This task will be executed after all replicas have collected their parts and the coordination is ready to
    /// give us the final list of parts to add to the BackupEntriesCollector.
    auto post_collecting_task = [my_full_zookeeper_path = zookeeper_info.full_path,
                                 my_replica_name = getReplicaName(),
                                 coordination,
                                 my_parts_backup_entries = std::move(parts_backup_entries),
                                 &backup_entries_collector]() mutable
    {
        auto local_component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::post_collecting_task");
        /// Paths inside a backup are logical entry names, so they are joined as strings with
        /// `joinBackupPath` rather than through `std::filesystem::path`.
        Strings data_paths = coordination->getReplicatedDataPaths(my_full_zookeeper_path);

        Strings part_names = coordination->getReplicatedPartNames(my_full_zookeeper_path, my_replica_name);
        std::unordered_set<std::string_view> part_names_set{part_names.begin(), part_names.end()};

        for (auto & part_backup_entries : my_parts_backup_entries)
        {
            /// Released after this iteration instead of at the end of the task: the collector keeps the full path and a pointer
            /// to each entry it adds. Taken out before the check, so that the entries of parts backed up by another replica are
            /// released too.
            const auto part_entries = std::exchange(part_backup_entries.backup_entries, {});
            if (!part_names_set.contains(part_backup_entries.part_name))
                continue;

            for (const auto & [relative_path, backup_entry] : part_entries)
                for (const auto & data_path : data_paths)
                    backup_entries_collector.addBackupEntry(joinBackupPath(data_path, relative_path), backup_entry);
        }

        auto mutation_infos = coordination->getReplicatedMutations(my_full_zookeeper_path, my_replica_name);
        for (const auto & mutation_info : mutation_infos)
        {
            auto backup_entry = ReplicatedMergeTreeMutationEntry::parse(mutation_info.entry, mutation_info.id).backup();
            for (const auto & data_path : data_paths)
                backup_entries_collector.addBackupEntry(joinBackupPath(data_path, "mutations", mutation_info.id + ".txt"), backup_entry);
        }
    };

    backup_entries_collector.addPostTask(std::move(post_collecting_task));
}

void StorageReplicatedMergeTree::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::restoreDataFromBackup");
    if (!restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(zookeeper_info.full_path))
    {
        /// Other replica is already restoring the data of this table.
        /// We'll get them later due to replication, it's not necessary to read it from the backup.
        return;
    }

    if (!restorer.isNonEmptyTableAllowed())
    {
        bool empty = !getTotalActiveSizeInBytes();
        if (empty)
        {
            /// New parts could be in the replication queue but not fetched yet.
            /// In that case we consider the table as not empty.
            StorageReplicatedMergeTree::ReplicatedStatus status;
            getStatus(status, /* with_zk_fields = */ false);
            if (status.queue.inserts_in_queue)
                empty = false;
        }
        auto backup = restorer.getBackup();
        if (!empty && backup->hasFiles(data_path_in_backup))
            RestorerFromBackup::throwTableIsNotEmpty(getStorageID());
    }

    restorePartsFromBackup(restorer, data_path_in_backup, partitions);
}

void StorageReplicatedMergeTree::attachRestoredParts(
    MutableDataPartsVector && parts, const ContextPtr & /* query_context */, const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info)
{
    auto component_guard = Coordination::setCurrentComponent("StorageReplicatedMergeTree::attachRestoredParts");
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    auto sink = std::make_shared<ReplicatedMergeTreeSink>(
        /* async_insert */ false, *this, metadata_snapshot, /* quorum */ 0, /* quorum_timeout_ms */ 0, /* max_parts_per_block */ 0, /* quorum_parallel */ false,
        /* majority_quorum */ false, getContext(), /* is_attach */ true, /* allow_attach_while_readonly */ false, zookeeper_retries_info);

    for (auto & part : parts)
        sink->writeExistingPart(part, /* deduplicate_part */ false);
}

StorageReplicatedMergeTree::GetReplicasResult StorageReplicatedMergeTree::getAllReplicasInPath(const String & zk_path, bool prefer_same_region)
{
    GetReplicasResult res;
    auto zookeeper = getZooKeeper();
    res.all_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zk_path, "replicas"));
    std::shuffle(res.all_replicas.begin(), res.all_replicas.end(), thread_local_rng);
    auto it = res.all_replicas.end();
    if (geo_replication_controller.isConfigured() && !prefer_same_region)
    {
        /// The region is not preferred: all replicas are candidates on equal terms, in random order.
        it = res.all_replicas.begin();
    }
    else if (geo_replication_controller.isConfigured())
    {
        /// Prefer fetching from node in same region
        it = std::partition(res.all_replicas.begin(), res.all_replicas.end(), [&](const auto & replica)
        {
            String region;
            /// Region metadata must be read from the same path the replicas were enumerated from (`zk_path`).
            /// Callers such as fetch-from-shard pass a `zk_path` that differs from this table's `zookeeper_path`.
            zookeeper->tryGet(zkutil::joinZooKeeperPath(zk_path, "replicas", replica, "region"), region);
            return region == geo_replication_controller.getRegion();
        });
    }
    res.replicas_same_region = std::span<String>(res.all_replicas.begin(), it);
    res.replicas_not_same_region = std::span<String>(it, res.all_replicas.end());
    return res;
}
}
