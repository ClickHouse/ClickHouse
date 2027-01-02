#include <base/pathToString.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/StorageProxy.h>

#include <algorithm>
#include <optional>
#include <ranges>
#include <set>
#include <thread>
#include <tuple>
#include <unordered_map>

#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/IBackupEntry.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/MergeSelectorAlgorithm.h>
#include <Core/Names.h>
#include <Core/QueryProcessingStage.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/ISharedPathWriter.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskRoot.h>
#include <Disks/DiskType.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/supportWritingWithAppend.h>
#include <IO/SharedThreadPools.h>
#include <IO/copyData.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TransactionManager.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCheckQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTSetQuery.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/ConstructFuturePart.h>
#include <Storages/MergeTree/Compaction/MergePredicates/MergeTreeMergePredicate.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/MergeTreePartsCollector.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeLeaderElection.h>
#include <Storages/MergeTree/MergePlainMergeTreeTask.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/Streaming/Subscription/SubscriptionEnrichment.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeSink.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergeTreeSinkPatch.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>
#include <Storages/MergeTree/PartitionOfAdoptedParts.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/checkProjectionContents.h>
#include <Storages/MergeTree/retryTransientStoreError.h>
#include <Storages/PartitionCommands.h>
#include <Storages/buildQueryTreeForShard.h>
#include <Common/Hex.h>
#include <base/scope_guard.h>
#include <base/sleep.h>
#include <fmt/core.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/saturatedDuration.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/formatReadable.h>
#include <Common/MemoryTracker.h>
#include <Common/ObjectStorageKey.h>
#include <Common/ProfileEventsScope.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/thread_local_rng.h>

#include "config.h"

#if USE_AWS_S3
#    include <IO/S3/Client.h>
#endif


namespace ProfileEvents
{
    extern const Event PatchesAcquireLockTries;
    extern const Event PatchesAcquireLockMicroseconds;
    extern const Event MergesRejectedByMemoryLimit;
}

namespace CurrentMetrics
{
    extern const Metric OptimizeFinalThreads;
    extern const Metric OptimizeFinalThreadsActive;
    extern const Metric OptimizeFinalThreadsScheduled;
}

namespace DB
{

namespace FailPoints
{
    extern const char storage_merge_tree_background_clear_old_parts_pause[];
    extern const char storage_merge_tree_load_mutations_pause_before_read[];
    extern const char storage_merge_tree_load_mutations_pause_after_failed_read[];
    extern const char mt_merge_selecting_task_pause_when_scheduled[];
    extern const char mt_select_parts_to_mutate_no_free_threads[];
    extern const char mt_select_parts_to_mutate_max_part_size[];
    extern const char storage_shared_merge_tree_mutate_pause_before_wait[];
    extern const char storage_merge_tree_background_schedule_merge_fail[];
    extern const char mt_skip_scheduling_merge_once[];
    extern const char mt_drop_selected_ttl_merge_once[];
    extern const char mt_fail_selected_merge_before_start_once[];
    extern const char mt_alter_throw_in_start_mutation[];
    extern const char mt_alter_settings_throw_before_metadata_commit[];
    extern const char mt_throw_after_renaming_empty_parts[];
    extern const char mt_alter_settings_pause_before_metadata_commit[];
    extern const char mt_alter_readonly_pause_after_metadata_commit[];
    extern const char mt_move_partition_pause_before_commit[];
    extern const char mt_drop_partition_pause_after_merges_stopped[];
    extern const char mt_merge_selecting_task_pause_after_selection[];
    extern const char mt_merge_selecting_task_pause_before_mutate_task[];
    extern const char mt_alter_readonly_throw_in_start_background_workers[];
    extern const char mt_alter_throw_after_mutation_registered[];
    extern const char mt_throw_after_mutation_commit[];
    extern const char mt_pause_before_register_mutation[];
    extern const char merge_tree_leader_election_no_lease_renewal_after_mutation_published[];
    extern const char merge_tree_leader_election_no_lease_renewal_after_mutation_killed[];
    extern const char mt_alter_throw_in_durable_rollback[];
    extern const char mt_lightweight_update_pause_after_block_allocation[];
    extern const char kill_mutation_pause_after_transaction_resolve[];
    extern const char merge_tree_leader_election_stale_epoch_before_commit[];
    extern const char merge_tree_leader_election_stale_epoch_before_detached_clone[];
    extern const char merge_tree_leader_election_stale_lease_cleanup[];
    extern const char merge_tree_leader_election_stale_lease_before_clear_empty[];
    /// Deterministically simulates a leadership lease that goes stale in the MIDDLE of dropping
    /// a batch of empty (or unused patch) parts: the first part is dropped and the per-part
    /// freshness re-check leaves the rest to the current leader.
    extern const char merge_tree_leader_election_stale_lease_mid_clear_empty_parts[];
    extern const char merge_tree_leader_election_stale_lease_mid_clear_old_mutations[];
    extern const char merge_tree_leader_election_stale_lease_between_move_publishes[];
    extern const char merge_tree_leader_election_stale_lease_between_move_commits[];
}

namespace Setting
{
    extern const SettingsBool allow_replace_partition_from_empty_source;
    extern const SettingsBool check_query_verify_projection_deleted_rows;
    extern const SettingsBool allow_suspicious_primary_key;
    extern const SettingsUInt64 alter_sync;
    extern const SettingsBool drop_partition_removes_parts_immediately;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool materialize_ttl_after_modify;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsUInt64 mutations_sync;
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsBool parallel_replicas_for_non_replicated_merge_tree;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
    extern const SettingsBool truncate_removes_parts_immediately;
    extern const SettingsUInt64 max_parts_to_move;
    extern const SettingsUpdateParallelMode update_parallel_mode;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool fsync_part_directory;
    extern const MergeTreeSettingsMergeTreePatchPartsVersion patch_parts_version;
    extern const MergeTreeSettingsBool always_use_copy_instead_of_hardlinks;
    extern const MergeTreeSettingsBool assign_part_uuids;
    extern const MergeTreeSettingsBool count_affected_rows_in_mutations;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsUInt64 max_postpone_time_for_failed_mutations_ms;
    extern const MergeTreeSettingsMergeSelectorAlgorithm merge_selector_algorithm;
    extern const MergeTreeSettingsUInt64 merge_tree_clear_old_parts_interval_seconds;
    extern const MergeTreeSettingsUInt64 merge_tree_clear_old_temporary_directories_interval_seconds;
    extern const MergeTreeSettingsUInt64 non_replicated_deduplication_window;
    extern const MergeTreeSettingsSeconds temporary_directories_lifetime;
    extern const MergeTreeSettingsString auto_statistics_types;
    extern const MergeTreeSettingsBool table_disk;
    extern const MergeTreeSettingsBool table_readonly;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsSeconds leader_election_heartbeat_interval;
    extern const MergeTreeSettingsSeconds leader_election_session_timeout;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_ENOUGH_SPACE;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_POLICY;
    extern const int NO_SUCH_DATA_PART;
    extern const int ABORTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_DROPPED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TOO_MANY_PARTS;
    extern const int PART_IS_LOCKED;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int FAULT_INJECTED;
    extern const int INVALID_TRANSACTION;
    extern const int FILE_DOESNT_EXIST;
    extern const int UNFINISHED;
    extern const int READONLY_SETTING;
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsTTLMerge;
    extern const StorageActionBlockType PartsMove;
    extern const StorageActionBlockType Cleanup;
}

/// The directory with the log of the block numbers inserted into a non-replicated table, see `MergeTreeDeduplicationLog`.
static constexpr auto DEDUPLICATION_LOGS_DIR_NAME = "deduplication_logs";

static MergeTreeTransactionPtr tryGetTransactionForMutation(const MergeTreeMutationEntry & mutation, LoggerPtr log = nullptr)
{
    chassert(!mutation.tid.isEmpty());
    if (mutation.tid.isNonTransactional())
        return {};

    auto txn = TransactionManager::instance().tryGetRunningTransaction(mutation.tid.getHash());
    if (txn)
        return txn;

    if (log)
        LOG_WARNING(log, "Cannot find transaction {} which had started mutation {}, probably it finished", mutation.tid, mutation.file_name);

    return {};
}

static bool supportTransaction(const Disks & disks, LoggerPtr log)
{
    for (const auto & disk : disks)
    {
        if (!supportWritingWithAppend(disk))
        {
            LOG_DEBUG(log, "Disk {} does not support writing with append", disk->getName());
            return false;
        }
    }
    return true;
}

namespace
{

/// Where the lease of a table with `leader_election` is kept: a disk of the storage policy
/// and the key of the lease object in the object storage of that disk.
struct LeaseLocation
{
    DiskPtr disk;
    DiskRoot disk_root;
    String key;
};

/// The lease is kept on one disk of the storage policy, and every node of the table has to keep it on the same disk,
/// whenever the node has attached the table. The order of the disks in the policy does not tell which one it is: the
/// order follows the priorities of the volumes, a configuration reload may change the priorities or add a volume
/// (`StoragePolicy::checkCompatibleWith` accepts both), and a table that is attached keeps the policy it was attached
/// with, while a table that is attached after the reload takes the new one. Two nodes with the same configuration
/// would keep two leases then, and both of them would lead. So the disk is chosen by what does not depend on the
/// time of the attach:
///  - The lease stays where it is: the disk that has the lease object of the table is the one, whatever was changed
///    in the policy since the lease was written. The lease object is never removed (see `MergeTreeLeaderElection`).
///  - A table that has no lease yet gets it on the disk whose root in the object storage is the least one. The roots
///    of the disks of one policy differ (see `StoragePolicy::buildVolumeIndices`), and the volumes do not matter.
/// Lease objects on several disks mean that the nodes have kept the lease in different places already. Nothing tells
/// which of them the other nodes follow, so the table is not attached then.
LeaseLocation chooseLeaseLocation(const Disks & disks, const String & relative_data_path)
{
    VectorWithMemoryTracking<LeaseLocation> locations;
    locations.reserve(disks.size());

    for (const auto & disk : disks)
    {
        /// The lease is accessed through the object storage directly, not through the disk's
        /// metadata, so resolve its key inside the root of the disk the same way the paths of the
        /// disk are: otherwise a disk configured with an endpoint like `.../bucket/team-a/data/`
        /// would keep its lease at the bucket root, outside the prefix its credentials may be
        /// restricted to, and disks with different prefixes would share one lease namespace.
        /// The root is the key prefix of the object storage and, for an `encrypted` disk, the path of
        /// the disk inside the disk under it (see `getDiskRoot`): the object storage of an `encrypted` disk
        /// is the one of the disk under it, so with its key prefix alone two tables with `table_disk` on
        /// encrypted disks with different paths over one disk would share one lease, and only one of them
        /// would ever be writable.
        auto disk_root = getDiskRoot(disk);
        if (!disk_root)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Disk '{}' of a table with `leader_election` has no root in the object storage", disk->getName());

        String key = ObjectStorageKey::createAsRelative(disk_root->path, relative_data_path + "leader_election").serialize();
        locations.push_back(LeaseLocation{.disk = disk, .disk_root = std::move(*disk_root), .key = std::move(key)});
    }

    /// With one disk there is nothing to choose from.
    if (locations.size() > 1)
    {
        const LeaseLocation * existing = nullptr;
        for (const auto & location : locations)
        {
            if (!location.disk->getObjectStorage()->exists(StoredObject(location.key)))
                continue;

            if (existing)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The lease of the table is found on two disks of its storage policy: '{}' on disk '{}' and '{}' on disk '{}'."
                    " The nodes of the table have kept the lease in different places, so more than one of them could write"
                    " to the table. Stop all the nodes of the table and leave only one of these objects before attaching it",
                    existing->key, existing->disk->getName(), location.key, location.disk->getName());

            existing = &location;
        }

        if (existing)
            return *existing;
    }

    return *std::ranges::min_element(locations, {}, [](const LeaseLocation & location)
    {
        return std::tie(location.disk_root.path, location.disk_root.filesystem);
    });
}

/// Answers the disks of a table with `leader_election` about the lease (see `ISharedPathWriter`). A disk keeps the
/// object for as long as the server works, so it does not keep the election of the table: for a table that is gone
/// this server is not a writer.
class LeaseHolderAsSharedPathWriter final : public ISharedPathWriter
{
public:
    explicit LeaseHolderAsSharedPathWriter(std::weak_ptr<MergeTreeLeaderElection> election_)
        : election(std::move(election_))
    {
    }

    [[nodiscard]] UInt64 getEpoch() const override
    {
        const auto locked = election.lock();
        return locked ? locked->leadershipEpoch() : 0;
    }

    [[nodiscard]] bool isWriterInEpoch(UInt64 epoch) const override
    {
        /// The state first, the epoch second: a lease that was lost and taken again gives another epoch.
        const auto locked = election.lock();
        return locked && locked->isLeader() && locked->leadershipEpoch() == epoch;
    }

    void onRollbackAbandoned(UInt64 epoch) const noexcept override
    {
        /// The lease may be healthy again (`isLeader` also refuses while the last renewal is too old), and then this
        /// server would go on with a disk whose memory lacks what the failed transaction left in the storage. The
        /// takeover that follows the step-down reads the disk again, like after any other change of the leader.
        if (const auto locked = election.lock())
            locked->onStorageRollbackAbandoned(epoch);
    }

private:
    const std::weak_ptr<MergeTreeLeaderElection> election;
};

}

StoragePolicyPtr StorageMergeTree::getStoragePolicy() const
{
    if (leader_election_state)
        return leader_election_state->storage_policy;

    return MergeTreeData::getStoragePolicy();
}

StorageMergeTree::StorageMergeTree(
    const StorageID & table_id_,
    const String & relative_data_path_,
    const StorageInMemoryMetadata & metadata_,
    LoadingStrictnessLevel mode,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> storage_settings_)
    : MergeTreeData(
          table_id_,
          metadata_,
          context_,
          date_column_name,
          merging_params_,
          std::move(storage_settings_),
          false, /// require_part_metadata
          mode)
    , writer(*this)
    , merger_mutator(*this)
    , cleanup_thread(*this)
    , support_transaction(supportTransaction(getDisks(), log.load()))
{
    /// `UNIQUE KEY` tables do not follow the leadership contract yet: loading the parts may repair or
    /// remove a dense index, or detach a part, without holding the lease, and a transient read error
    /// of a dense index drops the part from the in-memory set instead of failing a takeover, so a new
    /// leader could enable writes over an incomplete part set. Reject the combination before the parts
    /// are loaded, because that loading is one of the paths that would mutate the shared storage.
    if ((*getSettings())[MergeTreeSetting::leader_election] && metadata_.hasUniqueKey())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `leader_election` setting cannot be used with a table that has a `UNIQUE KEY`");
    }

    /// Every disk of the policy is validated to be shared below, before the parts are loaded; keep using
    /// exactly that policy, so that a configuration reload cannot add a non-shared disk to it.
    if ((*getSettings())[MergeTreeSetting::leader_election])
    {
        leader_election_state = std::make_unique<LeaderElectionState>();
        leader_election_state->storage_policy = MergeTreeData::getStoragePolicy();
    }

    if (isFreshDefinition(mode) && metadata_.hasUniqueKey() && !support_transaction)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "UNIQUE KEY is not supported for table {}: a disk of its storage policy does not support transactions",
            getStorageID().getNameForLogs());

    /// The path that `initializeDirectoriesAndFormatVersion` below makes the relative data path of the table.
    /// Under `leader_election` the lease is needed before that, see the registration of the reader.
    const String relative_data_path_for_lease = (*getSettings())[MergeTreeSetting::table_disk] ? String() : relative_data_path_;

    if ((*getSettings())[MergeTreeSetting::leader_election])
    {
        /// A read-only table returns from `startup` before the lease task is created. Allowing
        /// this combination would let a later `ALTER ... MODIFY SETTING table_readonly = 0`
        /// turn the table into a writer without any leadership fence. Supporting that lifecycle
        /// requires starting and managing the election task for read-only tables too; reject it
        /// until then rather than silently weakening the single-writer guarantee.
        if ((*getSettings())[MergeTreeSetting::table_readonly])
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The `table_readonly` and `leader_election` settings cannot be enabled together: "
                "a read-only table does not start the leader-election task, so making it writable "
                "later would bypass the leadership fence.");
        }

        /// Leader election relies on conditional writes (`If-Match` / `If-None-Match`) on object
        /// storage to implement the lease protocol. Only `S3` and `Azure` backends support these
        /// operations. Other remote backends (`HDFS`, `Web`) and local disks do not.
        ///
        /// In addition to a shared object-storage backend, we also require shared *metadata*:
        /// after failover, the new leader must see all parts committed by the previous leader,
        /// otherwise the active/standby invariant ("the elected leader sees all successful
        /// inserts") cannot be enforced. Only `PlainRewritable` and `Keeper` metadata are
        /// shared across nodes. The default `Local` metadata is per-replica — each node's
        /// metadata files live on its own local disk and are not visible to its peers, so the
        /// next leader after a failover would lose the previous leader's parts from its view.
        ///
        /// Validate every disk in the storage policy, not just the primary one. Otherwise a
        /// multi-volume policy could place parts on a non-shared disk via `TTL`-driven moves
        /// or a default-volume fallback, and the new leader after a failover would not see
        /// those parts on a different node — silently breaking correctness. The policy is pinned
        /// (`LeaderElectionState::storage_policy`), so a configuration reload cannot add a disk to it later.
        for (const auto & disk : getDisks())
        {
            /// An `encrypted` disk has the description of the disk under it, so it is accepted on top of a disk that
            /// is: its files are in the object storage of that disk, inside the path of the encrypted disk.
            auto description = disk->getDataSourceDescription();
            /// `Azure` is intentionally not accepted yet: the lease protocol's conditional-write
            /// and error-mapping behavior is backend-specific and is currently only covered by
            /// `S3` (Minio) integration tests. Restrict to `S3` until an Azurite two-node failover
            /// test exists. The lease code already maps `AZURE_BLOB_STORAGE_ERROR`, so re-enabling
            /// `Azure` here is a one-line change once it is covered.
            /// A read-only disk still lets the lease be written (the lease goes to the object storage directly,
            /// not through the disk), while the table on it is permanently read-only. Such a node would take the
            /// lease, keep renewing it and reject every write, and the writable nodes would stay followers of it
            /// forever. A node that can only read does not take part in the election.
            if (disk->isReadOnly())
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The `leader_election` setting requires every disk in the storage policy to be writable,"
                    " because any node of the table may become the leader, but disk '{}' is read-only."
                    " A node with a read-only disk would hold the lease without being able to write.",
                    disk->getName());
            }

            /// `Azure` is intentionally not accepted yet: the lease protocol's conditional-write
            /// and error-mapping behavior is backend-specific and is currently only covered by
            /// `S3` (Minio) integration tests. Restrict to `S3` until an Azurite two-node failover
            /// test exists. The lease code already maps `AZURE_BLOB_STORAGE_ERROR`, so re-enabling
            /// `Azure` here is a one-line change once it is covered.
            if (description.object_storage_type != ObjectStorageType::S3)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The `leader_election` setting currently requires every disk in the storage policy"
                    " to be an `S3` object storage disk that supports conditional writes, but disk '{}'"
                    " uses a different backend. (`Azure` is implemented but not yet covered by tests,"
                    " so it is rejected for now.) Mixed shared and non-shared disks would also place"
                    " parts on a node-local volume that another node cannot see after failover.",
                    disk->getName());
            }

#if USE_AWS_S3
            /// `Google Cloud Storage` behind the `S3` interface: the conditions of the writes of the lease
            /// (`If-None-Match` to create it, `If-Match` to renew it or to take it over) are not verified to be
            /// evaluated there, and without them two nodes can take the same expired lease. It is rejected like
            /// `Azure`, until a failover test covers it.
            if (auto s3_client = disk->getObjectStorage()->tryGetS3StorageClient(); s3_client && s3_client->isClientForGCS())
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The `leader_election` setting is not supported on Google Cloud Storage, but disk '{}' is an `S3` disk"
                    " of a Google Cloud Storage endpoint. The conditional writes that the lease relies on are not"
                    " covered by tests there, so it is rejected for now.",
                    disk->getName());
            }
#endif

            /// `PlainRewritable` is the only accepted layout. `Keeper` metadata is shared
            /// across nodes too and would satisfy the invariant in principle, but it is not a
            /// layout this build can even be configured with: `MetadataStorageFromKeeper` is
            /// registered only under `CLICKHOUSE_CLOUD`, so `metadata_type = keeper` already
            /// fails earlier, when the disk itself is created. Enabling it for
            /// `leader_election` would need both the metadata storage and a keeper-backed
            /// failover test, so it is not advertised here as merely awaiting coverage.
            if (description.metadata_type != MetadataStorageType::PlainRewritable)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The `leader_election` setting requires every disk in the storage policy to use"
                    " `metadata_type = plain_rewritable`, so that the next leader after a failover"
                    " sees the parts written by the previous leader. Disk '{}' uses a different"
                    " metadata layout: with node-local metadata each replica's part list is"
                    " invisible to its peers. Use a disk with `metadata_type = plain_rewritable`.",
                    disk->getName());
            }

            /// An `encrypted` disk takes a path that starts with its own path for a path that is already inside it
            /// (see `MetadataStorageWithPathWrapperTransaction::wrappedPath`). The directory of such a table is then
            /// not the path of the table inside the root of the disk, where the lease of the table is kept (see
            /// `chooseLeaseLocation`). A table that reaches the same directory in another way, e.g. with `table_disk`
            /// on a disk whose root is that directory, would keep its lease in another place, and the nodes of both
            /// tables would write to the directory.
            String path_in_layer = relative_data_path_for_lease;
            for (DiskPtr layer = disk; layer;)
            {
                DiskPtr delegate = layer->getDelegateDiskIfExists();
                if (!delegate)
                    break;

                const String & layer_path = layer->getPath();
                const String & delegate_path = delegate->getPath();
                String path_of_layer = layer_path.starts_with(delegate_path) ? layer_path.substr(delegate_path.size()) : String();
                if (!path_of_layer.empty() && path_in_layer.starts_with(path_of_layer))
                {
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The `leader_election` setting cannot be used on disk '{}': the path '{}' of the table starts with"
                        " the path '{}' that the disk adds to the disk under it, so the disk takes it for a path that"
                        " is already inside it, and the directory of the table is not where its lease is kept."
                        " Give the disk a path that the paths of the tables do not start with.",
                        disk->getName(), path_in_layer, path_of_layer);
                }

                path_in_layer = path_of_layer + path_in_layer;
                layer = std::move(delegate);
            }
        }

        /// The lease coordinates what the nodes do with the table, but not what a disk keeps only in the memory of one
        /// node. On `plain_rewritable` that is the number of links to a blob shared by several files
        /// (`enable_hard_links`, on by default) and the snapshot of the whole disk that every writable disk publishes for
        /// the read-only ones (`metadata_snapshot_enabled`, on by default): a node counts the links from its own listing
        /// of the disk, which may be older than a link that another node has just made, and a node whose state is older
        /// than the snapshot would replace it. So the directory of the table is declared to the disk as written by other
        /// servers, before anything is written to it.
        ///
        /// The links between the files of the table stay hard links (a mutation links the files it does not change):
        /// they are stored on the disk, and only the leader adds and removes them and the blobs, with the counts of the
        /// listing that it made when it took over (see `loadNewlyAppearedParts`) and of its own changes since then.
        /// A hard link that crosses the directory of the table is made as a copy, because the file on the other side
        /// is written under another lease or under none. What an operation in the directory of the table leaves on
        /// the disk when it is not finished is rolled back or deleted only by the node that takes over the table (in
        /// `dropCache`, see `loadNewlyAppearedParts`), and not by a node that starts while the leader may be in the
        /// middle of that operation. An unfinished removal leaves only the blobs that the removal deletes in the lists
        /// of its directories, so the node that deletes them does not depend on the links that its listing has.
        /// And the snapshot is replaced only by a state that is known to be not older.
        ///
        /// What a disk does on its own after a failure is not coordinated by the lease either: it reverses a
        /// transaction that failed in the middle by more writes, and repeats them until the object storage accepts
        /// them. That can be after another node has taken over and has loaded what the transaction published, for
        /// example the result of a merge whose source parts the new leader has removed since. So the disk is given
        /// the lease to ask (`LeaseHolderAsSharedPathWriter`), and it reverses a transaction under the directory
        /// of the table only while this node holds the lease in the epoch in which the transaction began to change
        /// the storage. Otherwise what the transaction changed stays, as after a node that stopped in the middle
        /// of it, and the blobs that it wrote stay too.
        ///
        /// Only after every disk is validated: the declaration changes how the disk publishes the snapshot,
        /// and it stays in effect for as long as the server works. It is made below, once the election exists.

        /// Create the election state before the storage is exposed: `CREATE` / `ATTACH` publish the
        /// table before calling `startup`, and a concurrent `INSERT` must already see a follower then.
        /// Until `startup` starts the lease task, `isLeader` is false, so every write is rejected.
        /// It is created before the directory of the table is initialized and the parts are loaded, after
        /// the disks are validated above: see the registration of the reader below.

        /// The disk of the lease does not depend on the order of the disks in the policy, see `chooseLeaseLocation`.
        LeaseLocation lease_location = chooseLeaseLocation(getDisks(), relative_data_path_for_lease);
        ObjectStoragePtr object_storage = lease_location.disk->getObjectStorage();

        auto heartbeat_ms = (*getSettings())[MergeTreeSetting::leader_election_heartbeat_interval].totalMilliseconds();
        auto session_timeout_ms = (*getSettings())[MergeTreeSetting::leader_election_session_timeout].totalMilliseconds();

        leader_election_ptr = std::make_shared<MergeTreeLeaderElection>(
            getStorageID(),
            std::move(object_storage),
            std::move(lease_location.key),
            getContext(),
            heartbeat_ms,
            session_timeout_ms);
        leader_election_state->lease_disk = std::move(lease_location.disk);

        /// See the comment above. Nothing was written to the directory of the table so far.
        const auto shared_path_writer = std::make_shared<LeaseHolderAsSharedPathWriter>(leader_election_ptr);
        for (const auto & disk : getDisks())
            disk->getMetadataStorage()->registerPathSharedWithOtherServers(relative_data_path_for_lease, shared_path_writer);

        /// Tell the leader that this server reads the table before the parts are listed below: the leader removes
        /// an outdated part only after every registered server has refreshed its parts past the replacement of
        /// that part, and it looks for the registrations after the part became outdated. So a server that lists a
        /// part as active must be registered already (see `MergeTreeLeaderElection`). The registration is an
        /// object of this server next to the lease; it changes nothing in the data of the table.
        leader_election_ptr->registerReader();

        /// The disks are written by the leader, which may be another server, and a disk object outlives the tables
        /// that use it, so its metadata may be as old as its last reload. Reload it now, after the registration
        /// and before anything of the table is looked at:
        ///  - `initializeDirectoriesAndFormatVersion` below creates the directory of the table and `format_version.txt`
        ///    if they are missing. Judged on an old state, a server that attaches a table created by another server
        ///    would create them again on the shared storage, without holding the lease.
        ///  - The parts loaded below are then listed from a state that is not older than the registration. A set of
        ///    parts built from an older state could contain parts that the leader removed before it could see the
        ///    registration.
        for (const auto & disk : getDisks())
            if (!disk->isBroken())
                disk->refresh(/*not_sooner_than_milliseconds=*/ 0);
    }

    initializeDirectoriesAndFormatVersion(relative_data_path_, expectsExistingState(mode), date_column_name);
    chassert(!leader_election_ptr || getRelativeDataPath() == relative_data_path_for_lease);

    const auto broken_rolled_back_parts = loadDataParts(mode == LoadingStrictnessLevel::FORCE_RESTORE, std::nullopt);

    if (!expectsExistingState(mode) && !getDataPartsForInternalUsage().empty() && !isTableReadonly())
        throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Data directory for table already containing data parts - probably "
                        "it was unclean DROP table or manual intervention. "
                        "You must either clear directory by hand or use ATTACH TABLE instead "
                        "of CREATE TABLE if you need to use those parts");

    increment.set(getMaxBlockNumber());

    /// Block numbers restart from the parts on disk, so new parts can get the names of removed ones,
    /// which the query condition cache still holds verdicts for.
    if (isAttachQuery(mode) && getStorageID().hasUUID())
        getContext()->clearQueryConditionCache();

    loadMutations();
    loadDeduplicationLog();

    /// The entries go first, durably: if the load stops in between, the next one finds the part again.
    for (const auto & part : broken_rolled_back_parts)
    {
        LOG_WARNING(log, "Removing broken part {}, which a transaction that did not commit created",
            part->getDataPartStorage().getFullPath());
        if (auto current_deduplication_log = getDeduplicationLog())
            current_deduplication_log->dropPart(part->info, /*sync_to_disk=*/ true, /*include_covered_parts=*/ false);
        part->remove();
    }

    prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0));
}


void StorageMergeTree::startup()
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::startup");

    /// A late async startup of a table that was already shut down (e.g. by a concurrent `DETACH`) must not
    /// arm anything: the cleanup thread and the part-loading tasks run their first iteration right away,
    /// before the re-check of `shutdown_called` below could unwind them.
    if (shutdown_called.load())
        return;

    delayMergesAfterStartup();

    const bool readonly = isTableReadonly();

    /// When `leader_election` is enabled, data lives on shared object storage and only
    /// the leader may mutate it. Defer startup cleanup (`clearEmptyParts`,
    /// `clearOldTemporaryDirectories`) until leadership is acquired — otherwise a follower
    /// would delete parts or temp directories of the real leader during its own startup.
    /// The cleanup thread will run both periodically after the leadership callback starts it.
    if (!readonly && !(*getSettings())[MergeTreeSetting::leader_election])
    {
        clearEmptyParts();

        /// Temporary directories contain incomplete results of merges (after forced restart)
        /// and don't allow to reinitialize them, so delete each of them immediately
        clearOldTemporaryDirectories(0, ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_RECOVERY);
    }

    /// NOTE background task will also clean runtime temporary directories periodically.

    try
    {
        /// Under `leader_election` the leadership callbacks start and stop the background workers,
        /// but the workers run only while `background_workers_enabled` is set, so it must be set here
        /// for both modes. `table_readonly` cannot change on such a table: settings `ALTER` is rejected.
        if (!readonly)
            enableBackgroundWorkers();

        if ((*getSettings())[MergeTreeSetting::leader_election])
        {
            /// Created in the constructor, so that no write is admitted before this point.
            chassert(leader_election_ptr);

            leader_election_ptr->setBlockNumberCounter([this] { return increment.value.load(); });

            leader_election_ptr->setOnLeadershipChangeCallback([this](bool became_leader)
            {
                if (became_leader)
                {
                    LOG_INFO(log, "Became leader, syncing shared storage and starting background operations");

                    /// Stop the follower refresh task before issuing the forced disk refresh
                    /// below so the two paths cannot interleave `disk->refresh` calls or
                    /// `loadNewlyAppearedParts` updates against the same disk metadata cache.
                    /// `deactivate` waits for any in-flight refresh execution to finish, so the
                    /// takeover sync that follows observes a quiesced follower-state.
                    if (refresh_parts_task)
                        refresh_parts_task->deactivate();

                    /// Before accepting any writes, refresh the local view of parts and
                    /// advance the block-number counter past anything the previous leaders
                    /// assigned. The constructor has already validated that
                    /// every disk uses `PlainRewritable` metadata, so a forced full reload of
                    /// the disk metadata makes the previous leader's committed parts visible
                    /// via `disk->iterateDirectory`. After `loadNewlyAppearedParts` returns,
                    /// the in-memory part set reflects every part the previous leader committed.
                    /// The highest block number among them is not enough for the counter: the
                    /// parts with the highest numbers may have been removed already, and their
                    /// names must not be assigned again. So the counter is also advanced to the
                    /// block numbers that the previous leaders reserved in the lease, see
                    /// `MergeTreeLeaderElection::setBlockNumberCounter`.
                    ///
                    /// The strict scan forces that reload itself (bypassing the rate limit of the
                    /// periodic follower path, `refreshDataParts`), after it has checked that no
                    /// write of an earlier leadership epoch still holds a part: see the beginning
                    /// of `loadNewlyAppearedParts`. Leadership transitions are infrequent, so the
                    /// extra unrate-limited listing pressure is bounded.
                    ///
                    /// User-facing writes are gated by the `LeaderWritable` state of
                    /// `MergeTreeLeaderElection`, which the election task publishes only
                    /// after this callback returns. Until then `assertNotReadonly` rejects
                    /// `INSERT`s — so the part refresh and counter advance below run with no
                    /// concurrent user writers competing for block numbers.
                    ///
                    /// If the refresh fails, refuse to enable writes — running without a fresh
                    /// view is precisely the split-brain case we are guarding against. The
                    /// election task will retry on the next heartbeat.
                    try
                    {
                        /// No operation of an earlier leadership epoch of this server publishes a part from here
                        /// on, and the ones that had checked their epoch have finished the rename: the listing
                        /// below sees their parts. See `takeover_publication_mutex`.
                        std::lock_guard publication_lock(takeover_publication_mutex);

                        /// Strict load: broken/duplicate parts get the cleanup (detach/remove)
                        /// that the read-only pre-lease and follower loaders skipped, replayed
                        /// here under the held lease — bounded by `max_suspicious_broken_parts`,
                        /// beyond which the takeover aborts rather than enabling writes having
                        /// detached a suspiciously large slice of the active set. Unconditionally
                        /// aborting on any broken part would livelock takeover: every heartbeat
                        /// retry would rediscover the same part, keeping the table read-only.
                        size_t newly_loaded = loadNewlyAppearedParts(/* strict_takeover = */ true);

                        /// From the same listing as the parts above, and before writes are enabled: a part that an
                        /// earlier leader was publishing when it lost the lease must not appear later, next to what
                        /// this node makes of the parts that it replaces. If such a part has appeared since the
                        /// listing, this throws, and the next attempt of the takeover loads it.
                        size_t renamed_directories = renameTemporaryDirectoriesOfEarlierLeaders();

                        Int64 max_block_number = getMaxBlockNumber();
                        UInt64 next_block = std::max<UInt64>(increment.value.load(), static_cast<UInt64>(std::max<Int64>(0, max_block_number)));
                        /// The versions of the mutations of the earlier leaders are not given again, also when their
                        /// files are not on the storage anymore: see `recordMutationVersionInLease`.
                        next_block = std::max(next_block, leader_election_ptr->getMaxMutationVersionInLease());
                        /// The block numbers that the previous leaders reserved in the lease.
                        next_block = std::max(next_block, leader_election_ptr->getBlockNumberFloor());
                        increment.set(next_block);
                        LOG_INFO(log, "Synced from shared storage: loaded {} new parts, renamed {} temporary directories of earlier leaders, "
                            "max block {}, advanced counter to {}",
                            newly_loaded, renamed_directories, max_block_number, increment.value.load());
                    }
                    catch (...)
                    {
                        /// If we cannot read shared storage, do not enable writes — leadership
                        /// without a fresh view is precisely the split-brain case we are
                        /// guarding against. The election task will retry on the next tick.
                        ///
                        /// Reactivate the follower refresh task so `SELECT` keeps observing the
                        /// current leader's parts during the retry window. Without this, a single
                        /// takeover failure would leave the follower's view permanently frozen.
                        if (refresh_parts_task)
                            refresh_parts_task->activateAndSchedule();
                        tryLogCurrentException(log, "Failed to sync parts from shared storage on leadership acquisition, refusing to enable writes");
                        throw;
                    }

                    /// The takeover sync above can take longer than
                    /// `leader_election_session_timeout`, and the heartbeat task cannot renew
                    /// the lease while it is executing this callback. If the lease has gone
                    /// stale, another node may have already claimed leadership — reconciling the
                    /// remaining shared state and starting background write jobs below as a stale
                    /// leader would violate the single-writer invariant. Re-check lease freshness
                    /// (relaxed to `session_timeout` by `TakeoverSyncScope`) and abort the
                    /// takeover: the exception propagates to the election task, which relinquishes
                    /// leadership locally and retries on a later heartbeat.
                    if (!leader_election_ptr->isLeader())
                    {
                        if (refresh_parts_task)
                            refresh_parts_task->activateAndSchedule();
                        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                            "The leader lease was not renewed within the session timeout while "
                            "syncing parts from shared storage on leadership acquisition; "
                            "refusing to enable writes as a possibly stale leader");
                    }

                    /// Cancel pre-existing follower-state cancellations on merges and moves so the
                    /// background assignees can run. The cancellations are re-acquired below on
                    /// leadership loss.
                    leader_election_state->follower_merges_cancellation = {};
                    leader_election_state->follower_moves_cancellation = {};

                    /// Reconcile the rest of the shared write-order state created by the previous
                    /// leader while this node was a follower, before any writes or background jobs:
                    ///  - reload mutation entries so an acknowledged `ALTER ... UPDATE/DELETE` is
                    ///    tracked in `current_mutations_by_version` and actually finishes after
                    ///    failover (and stale `tmp_mutation_*`/uncommitted entries are now cleaned
                    ///    up as the leader);
                    ///  - open the deduplication log so retried inserts cannot bypass
                    ///    `non_replicated_deduplication_window` because the previous leader's dedup
                    ///    records were not loaded.
                    /// These run while `writes_enabled` is still false (set by the election task
                    /// only after this callback returns) and before the background jobs below.
                    try
                    {
                        loadMutations(/* reloading = */ true);
                        loadDeduplicationLog();
                    }
                    catch (...)
                    {
                        /// As for a failed part refresh above: do not enable writes, keep serving follower
                        /// reads during the retry window, and let the election task retry on the next tick.
                        if (refresh_parts_task)
                            refresh_parts_task->activateAndSchedule();
                        tryLogCurrentException(log, "Failed to reload mutations or the deduplication log on leadership acquisition, refusing to enable writes");
                        throw;
                    }

                    /// `loadMutations` / `loadDeduplicationLog` above can themselves run long — they
                    /// list and rewrite shared metadata (mutation entries can gain `csn:` markers or
                    /// have stale `tmp_mutation_*` entries removed; the dedup log can be rotated) —
                    /// and the heartbeat task still cannot renew the lease while it executes this
                    /// callback. Re-check lease freshness once more, after the mutating reloads and
                    /// immediately before enabling writes / starting background jobs, so a takeover
                    /// whose reloads outlasted the session timeout fails closed instead of becoming a
                    /// stale leader. This mirrors the freshness re-check above (after the part refresh).
                    if (!leader_election_ptr->isLeader())
                    {
                        if (refresh_parts_task)
                            refresh_parts_task->activateAndSchedule();
                        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                            "The leader lease was not renewed within the session timeout while reloading "
                            "mutations and the deduplication log on leadership acquisition; refusing to "
                            "enable writes as a possibly stale leader");
                    }

                    /// Do NOT run `clearEmptyParts` / `clearOldTemporaryDirectories` synchronously
                    /// here: those can be long (they list and delete on shared object storage),
                    /// and the heartbeat task cannot renew the lease while it executes this
                    /// callback, so a slow cleanup could run past lease expiry and overlap another
                    /// node's takeover. The `cleanup_thread` started just below performs both
                    /// periodically and re-checks `canRunDestructiveCleanup()` (lease freshness)
                    /// at execution time, outside the heartbeat, so it fails closed if the lease
                    /// is no longer held.
                    cleanup_thread.start();
                    background_operations_assignee.start();
                    startBackgroundMovesIfNeeded();
                }
                else
                {
                    /// Stop only write-side background tasks: merges/mutations, moves, and
                    /// outdated-parts cleanup. The parts-refresh and
                    /// outdated-parts loader keep running on followers because the data
                    /// lives on shared object storage and must remain readable.
                    LOG_INFO(log, "Lost leadership, stopping background write operations");

                    /// Actively cancel in-flight merges and moves rather than only waiting for
                    /// them to finish. `BackgroundJobsAssignee::finish` drains active tasks,
                    /// but a long-running merge can extend the dual-writer window beyond the
                    /// session timeout — the action blockers cause active tasks to bail out
                    /// at the next cancellation check (e.g. `swapClonedPart`, merge-task loop).
                    /// Ordered fail-closed: the blockers are set first, so even if a later step
                    /// throws, no new destructive work can start.
                    leader_election_state->follower_merges_cancellation = merger_mutator.merges_blocker.cancel();
                    leader_election_state->follower_moves_cancellation = parts_mover.moves_blocker.cancel();

                    /// The shared deduplication log must not carry its open writer across
                    /// leadership epochs. On the supported `S3`/`plain_rewritable` path every
                    /// rotation leaves `current_writer` pointing at the next numbered log file
                    /// in `WriteMode::Rewrite`, so finalizing it later — from `shutdown`, the
                    /// destructor, or when a future leadership reacquisition replaces the log
                    /// object in `loadDeduplicationLog` — would overwrite a log file the
                    /// intervening leader already owns, losing deduplication history and
                    /// letting retried inserts bypass deduplication. Cancel it instead; the
                    /// log object is rebuilt from shared storage on the next acquisition.
                    if (auto previous_deduplication_log = getDeduplicationLog())
                        previous_deduplication_log->discard();

                    /// Followers periodically re-scan shared object storage so that `SELECT`
                    /// observes parts the current leader has committed since this replica
                    /// started up. The task is created in `MergeTreeData::loadDataParts` and
                    /// is owned by `MergeTreeData::refresh_parts_task`. Reactivate it via a
                    /// scope guard: leadership-change callbacks fire only on transitions, so if
                    /// draining the background machinery below threw and the refresh task were
                    /// left deactivated, this node would serve permanently stale reads with no
                    /// retry.
                    SCOPE_EXIT({
                        if (refresh_parts_task)
                            refresh_parts_task->activateAndSchedule();
                    });

                    background_operations_assignee.finish();
                    background_moves_assignee.finish();
                    cleanup_thread.stop();

                    /// The previous copies of the parts that this server has moved stay on the storage: the next
                    /// leader finds them as duplicates.
                    dropSourcesOfMovedParts();
                }
            });

            /// Begin serving follower reads immediately. The leadership callback fires only
            /// on transitions, so a replica that never becomes leader would otherwise leave
            /// the refresh task dormant and serve stale `SELECT`s. If we later acquire
            /// leadership, the `became_leader=true` branch above deactivates this task.
            if (refresh_parts_task)
                refresh_parts_task->activateAndSchedule();

            /// The streaming assignee enriches streaming `SELECT` subscriptions from the local
            /// part set (`scheduleStreamingJob`); it performs no writes, merges, or mutations.
            /// Start it unconditionally — like the follower refresh task — so streaming reads
            /// remain available on followers, which must stay readable under leader election.
            background_streaming_assignee.start();

            leader_election_ptr->start();
        }

        /// When leader_election is enabled, background write operations (merges, mutations, cleanup)
        /// are started/stopped by the leadership change callback. Only start them here if we are not
        /// doing leader election (i.e., this is a standalone writer).
        if (leader_election_ptr)
        {
            /// The outdated and unexpected part loaders keep running on followers, see the callback above.
            startOutdatedAndUnexpectedDataPartsLoadingTask();
        }
        else
        {
            if (!readonly)
                startBackgroundWorkers();
            /// The streaming subscription enrichment only reads parts and must also
            /// run for read-only tables: without the streaming assignee, `triggerStreamingSubscriptionEnrichment`
            /// is a no-op and a `STREAM BOUNDED` read on the table never receives its first snapshot.
            background_streaming_assignee.start();
        }
        /// A concurrent `shutdown()` (e.g. a `DETACH` racing with this async startup) may have already set
        /// `shutdown_called`. `shutdown()` publishes that flag before stopping the background workers, so if
        /// we observe it here — after arming — we must unwind *everything* we just armed above; otherwise a
        /// logically shut-down table would keep doing background work until some later `shutdown()` stops it.
        /// In particular, if the concurrent `shutdown()` has already run `flushAndPrepareForShutdown()`
        /// (guarded by `flush_called`, so it never runs again), nothing else would ever stop the assignees
        /// and the cleanup thread re-armed by this startup. All the stops below are idempotent.
        if (shutdown_called.load())
            stopAllBackgroundTasks();
    }
    catch (...)
    {
        /// Exception safety: failed "startup" does not require a call to "shutdown" from the caller.
        /// And it should be able to safely destroy table after exception in "startup" method.
        /// It means that failed "startup" must not create any background tasks that we will have to wait.
        try
        {
            shutdown(false);
        }
        catch (...)
        {
            std::terminate();
        }

        /// Note: after failed "startup", the table will be in a state that only allows to destroy the object.
        throw;
    }
}

void StorageMergeTree::flushAndPrepareForShutdown()
{
    LOG_TRACE(log, "Start preparing for shutdown");

    if (flush_called.exchange(true))
        return;

    if (leader_election_ptr)
        leader_election_ptr->stop();

    merger_mutator.merges_blocker.cancelForever();
    parts_mover.moves_blocker.cancelForever();

    background_operations_assignee.finish();
    background_moves_assignee.finish();
    background_streaming_assignee.finish();

    cleanup_thread.stop();

    LOG_TRACE(log, "Finished preparing for shutdown");
}

void StorageMergeTree::shutdown(bool)
{
    /// Publish the shutdown intent *before* stopping the background tasks below. This, together with the
    /// matching re-checks after arming in `startup` and in the `table_readonly` 1 -> 0 `ALTER`, closes their
    /// race with `shutdown` (e.g. when a table is detached while its async startup is still in flight):
    /// whatever the interleaving, the tasks end up stopped. If a task is armed before the stops below, they
    /// stop it; if it is armed afterwards, the arming side observes `shutdown_called == true` and stops it.
    const bool already_called = shutdown_called.exchange(true);

    if (!already_called)
    {
        /// Stop the leader election first: losing leadership in `stop` runs the leadership-loss callback,
        /// which re-activates `refresh_parts_task`, so the task must be deactivated after it.
        if (leader_election_ptr)
            leader_election_ptr->stop();
        if (refresh_parts_task)
            refresh_parts_task->deactivate();
        stopOutdatedAndUnexpectedDataPartsLoadingTask();

        /// Unlock all waiting mutations
        {
            std::lock_guard lock(mutation_wait_mutex);
            mutation_wait_event.notify_all();
        }

        flushAndPrepareForShutdown();
    }

    /// Stop everything unconditionally on every call, after `flushAndPrepareForShutdown` has cancelled the
    /// merges and moves. `flushAndPrepareForShutdown` runs only once (guarded by `flush_called`), and
    /// `flushAndShutdown` runs it before `shutdown_called` is set, so a concurrent `startup` may re-arm the
    /// assignees and the cleanup thread after it already stopped them, without observing `shutdown_called`.
    /// The destructor's repeated `shutdown(false)` stops anything a racing `startup` or a failed `startup`
    /// left armed, so no task fires while `~MergeTreeData` destroys the state it touches.
    stopAllBackgroundTasks();

    if (!already_called)
    {
        if (auto current_deduplication_log = getDeduplicationLog())
            current_deduplication_log->shutdown();
    }
}

void StorageMergeTree::stopAllBackgroundTasks()
{
    /// The leadership callbacks start the background workers and re-activate `refresh_parts_task`,
    /// so the leader election must be stopped before them. `stop` is idempotent.
    if (leader_election_ptr)
        leader_election_ptr->stop();
    if (refresh_parts_task)
        refresh_parts_task->deactivate();
    stopOutdatedAndUnexpectedDataPartsLoadingTask();
    cleanup_thread.stop();
    background_operations_assignee.finish();
    background_moves_assignee.finish();
    background_streaming_assignee.finish();

    /// After the leader election and the moves were stopped: the parts must not outlive the table.
    dropSourcesOfMovedParts();
}


StorageMergeTree::~StorageMergeTree()
{
    shutdown(false);

    /// Stop assignees before derived member destruction in case shutdown did
    /// not (flushAndPrepareForShutdown early-returns on flush_called).
    /// finish is idempotent.
    background_operations_assignee.finish();
    background_streaming_assignee.finish();
    background_moves_assignee.finish();
}

void StorageMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    /// The reading step for parallel replicas is built in the Planner, so don't do it here.
    /// TODO(unique-key): support parallel reading.
    const bool enable_parallel_reading = !storage_snapshot->metadata->hasUniqueKey()
        && local_context->canUseParallelReplicasOnFollower()
        && local_context->getSettingsRef()[Setting::parallel_replicas_for_non_replicated_merge_tree];

    QueryPlanPtr plan = MergeTreeDataSelectExecutor(*this).read(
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

CursorPromotersMap StorageMergeTree::buildPromoters()
{
    const auto data_parts = getDataPartsVectorForInternalUsage();
    std::map<String, PartBlockNumberRanges> partition_ranges;

    for (const auto & part : data_parts)
        partition_ranges[part->info.getPartitionId()].addPart(part->info.min_block, part->info.max_block);

    return constructPromoters(/*committing_block_numbers=*/{}, std::move(partition_ranges));
}

std::optional<UInt64> StorageMergeTree::totalRows(ContextPtr local_context) const
{
    chassert(local_context);

    /// Each part's rows and its bitmap come from one read snapshot, so the count matches a `SELECT`'s.
    if (hasUniqueKey())
    {
        const auto uk_read_snapshot = makeDeleteBitmapSnapshot(local_context);
        UInt64 res = 0;
        for (const auto & part : getVisibleDataPartsVector(uk_read_snapshot->snapshotCSN(), uk_read_snapshot->readerTID()))
            res += uk_read_snapshot->liveRows(*part);
        return res;
    }

    UInt64 res = 0;
    if (local_context->getCurrentTransaction())
    {
        for (const auto & part : getVisibleDataPartsVector(local_context))
            res += part->rows_count;
    }
    else
    {
        auto lock = readLockParts();
        for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
            res += part->rows_count;
    }

    return res;
}

std::optional<UInt64> StorageMergeTree::totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr local_context) const
{
    chassert(local_context);

    /// Guarded, so a plain count on a table without a unique key does not start a transaction
    /// as a side effect.
    DeleteBitmapSnapshotPtr uk_read_snapshot;
    if (hasUniqueKey())
        uk_read_snapshot = makeDeleteBitmapSnapshot(local_context);
    auto parts = uk_read_snapshot
        ? getVisibleDataPartsVector(uk_read_snapshot->snapshotCSN(), uk_read_snapshot->readerTID())
        : getVisibleDataPartsVector(local_context);
    return totalRowsByPartitionPredicateImpl(filter_actions_dag, local_context, RangesInDataParts(parts), uk_read_snapshot.get());
}

std::optional<UInt64> StorageMergeTree::totalBytes(ContextPtr) const
{
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesOnDisk();
    return res;
}

std::optional<UInt64> StorageMergeTree::totalBytesUncompressed(const Settings &) const
{
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesUncompressedOnDisk();
    return res;
}

SinkToStoragePtr
StorageMergeTree::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    /// Capture the leadership epoch BEFORE the admission gate and hand it to the sink. If it
    /// were sampled after the gate, an `INSERT` that passes the gate under one lease, survives
    /// a lose-and-reacquire window, and only then samples the epoch would inherit the new epoch
    /// without ever passing the new epoch's writable-leader check. Captured first, any leadership
    /// change after the gate makes the sink's commit-time `assertWritableLeaderAtEpoch` fail closed.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();

    if (metadata_snapshot->hasUniqueKey() && !support_transaction)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "UNIQUE KEY is not supported for table {}: a disk of its storage policy does not support transactions",
            getStorageID().getNameForLogs());

    stopDelayingMergesAfterStartup();

    const auto & settings = local_context->getSettingsRef();
    return std::make_shared<MergeTreeSink>(
        *this, metadata_snapshot, settings[Setting::max_partitions_per_insert_block], local_context, admission_epoch);
}

void StorageMergeTree::checkInsertIsAllowed(ContextPtr /*context*/) const
{
    /// `async_insert` queues the query before `write` creates a sink. Perform the
    /// same leader/read-only admission check here so a follower cannot acknowledge
    /// a buffered insert which might later be flushed after it becomes leader.
    assertNotReadonly();
}

void StorageMergeTree::drop()
{
    /// `DROP TABLE` is allowed even when the table is read-only — only the local metadata
    /// is removed; `dropAllData` itself skips file cleanup for static storage disks.
    /// Under `leader_election`, data on the shared object storage is owned by whichever
    /// node currently holds the lease. We skip `dropAllData` unconditionally in that case
    /// because (a) a follower must not touch the leader's data, and (b) checking leader
    /// status here is a TOCTOU race — leadership can change during `shutdown(true)` so
    /// even a current leader may execute `dropAllData` while no longer holding the lease.
    /// This matches the `ReplicatedMergeTree` model: `DROP TABLE` removes local metadata
    /// only, and shared data must be cleaned up out-of-band by the operator.
    ///
    /// The decision is keyed on the persisted setting rather than `leader_election_ptr`
    /// because `dropTableFinally` may invoke this method on a partially-dropped table
    /// reconstructed via `createTableFromAST` (server-restart recovery path), where
    /// `startup` was never called.
    bool skip_data_cleanup = (*getSettings())[MergeTreeSetting::leader_election];
    shutdown(true);

    /// The table is dropped once no query uses it anymore, and its heartbeat is stopped by now, so this server
    /// no longer reads the table: remove its reader file, or the leader would keep the outdated parts for it
    /// until the file expires. (The file is an object of this server next to the lease, not data of the table.)
    if (leader_election_ptr)
        leader_election_ptr->unregisterReader();

    if (!skip_data_cleanup)
        dropAllData();
}

bool StorageMergeTree::dropSkipsDataDirectoryCleanup() const
{
    return (*getSettings())[MergeTreeSetting::leader_election];
}

void StorageMergeTree::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    if (leader_election_ptr)
    {
        /// Under `leader_election`, table metadata is local to each replica and never
        /// replicated. Applying any metadata-mutating ALTER would leave followers with a
        /// stale schema, so after failover the new leader would interpret shared parts
        /// using the wrong schema. Only pure-text comment changes are safe.
        ///
        /// This check runs from `InterpreterAlterQuery::executeToTable` BEFORE
        /// `MergeTreeData::checkAlterIsPossible` and before `StorageMergeTree::alter`,
        /// so it produces a deterministic `SUPPORT_IS_DISABLED` error regardless of
        /// what type-safety or settings checks would otherwise fire first.
        bool only_comment_changes = std::all_of(commands.begin(), commands.end(), [](const auto & c)
        {
            return c.type == AlterCommand::COMMENT_TABLE || c.type == AlterCommand::COMMENT_COLUMN;
        });
        if (!only_comment_changes)
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "ALTER is not supported under `leader_election` because table metadata "
                "is not replicated across nodes. Recreate the table on every node to "
                "change schema or settings. Only COMMENT TABLE / COMMENT COLUMN are allowed.");
        }
    }
    MergeTreeData::checkAlterIsPossible(commands, local_context);
}

void StorageMergeTree::checkTableCanBeRenamed(const StorageID & /*new_name*/) const
{
    if (leader_election_ptr)
    {
        /// The data directory lives on shared object storage and the lease path is fixed
        /// at startup. Renaming it on the leader would orphan the followers' lease path
        /// and their cached `relative_data_path` — there is no protocol to broadcast the
        /// new path. Reject rather than silently diverge. Recreate the table to rename.
        ///
        /// This check must live here (not only in `rename`) because the default `Atomic`
        /// database renames a table via `checkTableCanBeRenamed` + `renameInMemory` and
        /// never calls `StorageMergeTree::rename` — only the on-disk/`Ordinary` path does.
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "RENAME TABLE is not supported under `leader_election` because the data path "
            "is shared between nodes and the lease path is fixed at startup. Followers "
            "would continue to track the old path. Drop and recreate the table instead.");
    }
}

void StorageMergeTree::checkTableCanBeRenamedByDatabaseRename(const String & /*new_database_name*/) const
{
    if (leader_election_ptr)
    {
        /// Same invariant as `checkTableCanBeRenamed`, reached via the `RENAME DATABASE` path:
        /// the data directory lives on shared object storage and the lease path is fixed at
        /// startup. Followers would keep tracking the old database name with no way to learn
        /// the new one. Reject rather than silently diverge. Recreate the table to rename.
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "RENAME DATABASE is not supported for a `leader_election` table because the data "
            "path is shared between nodes and the lease path is fixed at startup. Followers "
            "would continue to track the old path. Drop and recreate the table instead.");
    }
}

void StorageMergeTree::rename(const String & new_table_path, const StorageID & new_table_id)
{
    checkTableCanBeRenamed(new_table_id);
    MergeTreeData::rename(new_table_path, new_table_id);
}

void StorageMergeTree::removeOwnFilesInDiskRootOnDrop(const DiskPtr & disk)
{
    /// Runs after the parts are removed (see `MergeTreeData::dropAllData`): a drop that fails while removing the parts
    /// is retried, and `UNDROP TABLE` can restore the table until then, so the mutation entries and the deduplication
    /// log have to outlive the parts they describe.
    size_t removed_count = 0;
    for (auto it = disk->iterateDirectory(relative_data_path); it->isValid(); it->next())
    {
        if (startsWith(it->name(), "mutation_") || startsWith(it->name(), "tmp_mutation_"))
        {
            LOG_DEBUG(log, "Removing mutation file {} on drop", it->path());
            disk->removeFile(it->path());
            ++removed_count;
        }
    }

    /// Otherwise the next table created on the same disk loads the block numbers of this one and deduplicates
    /// (silently skips) its inserts.
    const auto deduplication_logs_path = pathToGenericString(fs::path(relative_data_path) / DEDUPLICATION_LOGS_DIR_NAME);
    if (disk->existsDirectory(deduplication_logs_path))
    {
        LOG_DEBUG(log, "Removing the deduplication log {} on drop", deduplication_logs_path);
        disk->removeRecursive(deduplication_logs_path);
        ++removed_count;
    }

    if (removed_count > 0)
        LOG_INFO(log, "Removed {} entries of this table from the root of the disk {} on drop", removed_count, disk->getName());
}

void StorageMergeTree::alter(
    const AlterCommands & commands,
    ContextPtr local_context,
    AlterLockHolder & table_lock_holder,
    DDLGuardPtr & ddl_guard)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::alter");

    /// Allow MODIFY_SETTING/RESET_SETTING through even when the table is readonly,
    /// so that the `table_readonly` flag can be toggled back. Everything else is rejected for a
    /// read-only table, including a settings change mixed with other commands in one `ALTER`
    /// (`MODIFY SETTING table_readonly = 0, MODIFY COMMENT ...`): the 1 -> 0 toggle can only go
    /// through the settings-only branch below, which restarts the background workers.
    bool only_setting_changes = std::all_of(commands.begin(), commands.end(), [](const auto & c)
    {
        return c.type == AlterCommand::MODIFY_SETTING || c.type == AlterCommand::RESET_SETTING;
    });
    /// Before the gate, see `prepareMutationEntry`.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    if (!only_setting_changes)
        assertNotReadonly();

    if (leader_election_ptr)
    {
        /// Under `leader_election`, table metadata (columns, indices, projections, TTLs,
        /// settings) is local to each replica and never replicated across the cluster.
        /// Allowing a metadata-mutating ALTER on the leader would silently desync the
        /// followers' on-disk schemas, so after failover the new leader would interpret
        /// shared parts using a stale schema. The only operations safe to apply locally
        /// are pure-text comment changes; everything else is rejected.
        bool only_comment_changes = std::all_of(commands.begin(), commands.end(), [](const auto & c)
        {
            return c.type == AlterCommand::COMMENT_TABLE || c.type == AlterCommand::COMMENT_COLUMN;
        });
        if (!only_comment_changes)
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "ALTER is not supported under `leader_election` because table metadata "
                "is not replicated across nodes — applying it on the leader would leave "
                "followers with a stale schema, so after failover the new leader would "
                "interpret shared parts incorrectly. Recreate the table on all nodes to "
                "change schema or settings. Only COMMENT TABLE / COMMENT COLUMN are allowed.");
        }
        leader_election_ptr->assertIsLeader();
    }

    if (local_context->getCurrentTransaction() && local_context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ALTER METADATA is not supported inside transactions");

    auto table_id = getStorageID();
    auto old_storage_settings = getSettings();
    const auto & query_settings = local_context->getSettingsRef();

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    const StorageInMemoryMetadata & old_metadata = *metadata_snapshot;

    auto maybe_mutation_commands = commands.getMutationCommands(new_metadata, query_settings[Setting::materialize_ttl_after_modify], local_context, /*with_alters*/ false, (*old_storage_settings)[MergeTreeSetting::share_nested_offsets]);
    if (!maybe_mutation_commands.empty())
    {
        stopDelayingMergesAfterStartup();
        delayMutationOrThrowIfNeeded(nullptr, local_context);
    }

    Int64 mutation_version = -1;

    removeImplicitStatistics(new_metadata.columns);
    auto settings_defaults = getDefaultSettings();
    commands.apply(
        new_metadata, local_context, (*old_storage_settings)[MergeTreeSetting::share_nested_offsets], settings_defaults.get());

    bool granularity_changed = false;
    if (std::ranges::any_of(commands, [](const AlterCommand & command)
        {
            return command.type == AlterCommand::MODIFY_SETTING || command.type == AlterCommand::RESET_SETTING;
        }))
    {
        MergeTreeSettings new_storage_settings = *settings_defaults;
        if (new_metadata.hasSettingsChanges())
            new_storage_settings.applyChangesLeavingDiskUnresolved(new_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes);

        granularity_changed
            = new_storage_settings[MergeTreeSetting::index_granularity] != (*old_storage_settings)[MergeTreeSetting::index_granularity]
            || new_storage_settings[MergeTreeSetting::index_granularity_bytes] != (*old_storage_settings)[MergeTreeSetting::index_granularity_bytes];
    }

    /// A part brought into the table while the granularity changes could have been checked against the old value
    /// and be read with the new one. So the change holds the lock of the operations that bring parts in from
    /// before the new value is applied until it is committed or rolled back. It is not held while waiting for
    /// a mutation: `DROP PARTITION` blocks the mutations of its partition before it takes the lock.
    OperationDataPartsLock granularity_change_lock;
    auto lock_for_granularity_change = [&]
    {
        if (!granularity_changed)
            return;
        granularity_change_lock = lockOperationsWithParts();
        checkNoNonAdaptivePartsForGranularityChange();
    };

    auto [auto_statistics_types, statistics_changed] = getNewImplicitStatisticsTypes(new_metadata, *old_storage_settings);
    addImplicitStatistics(new_metadata.columns, auto_statistics_types);

    /// Check that the resulting metadata does not exceed max_query_size before mutating any in-memory state.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, local_context);

    /// Set for a settings `ALTER` of a read-only table, see the branch below. Declared here so that
    /// the window it opens is closed only when this method returns, after the post-commit tail at
    /// its end has restored the background workers and done the disk cleanup, not already when the
    /// settings branch exits.
    bool commit_of_readonly_table = false;
    SCOPE_EXIT({ if (commit_of_readonly_table) readonly_commit_in_flight = false; });

    /// This alter can be performed at new_metadata level only
    if (commands.isSettingsAlter())
    {
        /// `changeSettings` below makes the new `table_readonly` value visible in memory before it is
        /// durable. The background workers of a read-only table must not act on that window: a worker
        /// that passes the `isTableReadonly` guard while the setting is temporarily off could queue a
        /// merge, mutation, move, or disk cleanup that then runs on a table whose failed commit has
        /// restored `table_readonly = 1`. So the workers are disabled for the whole commit of a
        /// read-only table and enabled again only after the commit succeeded, see the end of this
        /// method. They are already disabled for a table that started read-only or was made read-only
        /// by an earlier `ALTER`; this keeps the invariant for a table created with `table_readonly = 1`.
        /// The table is durably read-only until the commit succeeds, so foreground queries that
        /// modify data keep being rejected for the whole window, exactly like the background workers
        /// disabled just below.
        ///
        /// The window does not end at the commit. A successful 1 -> 0 toggle leaves the table durably
        /// writable while its workers are still disabled, until the post-commit tail at the end of
        /// this method enables them and reschedules the part loaders. A command that ran in that gap
        /// would see a writable table whose `waitForOutdatedPartsToBeLoaded` still takes the
        /// "nothing is loading" fast path, and could therefore drop or replace a partition before the
        /// deferred outdated parts were loaded. So the flag is cleared only by the scope guard above,
        /// when the statement returns or unwinds, after the tail has brought the workers back.
        lock_for_granularity_change();
        commit_of_readonly_table = (*old_storage_settings)[MergeTreeSetting::table_readonly];
        if (commit_of_readonly_table)
        {
            readonly_commit_in_flight = true;
            disableBackgroundWorkers();
        }

        StartedBackgroundWorkers started_workers;
        bool workers_disabled_for_readonly_commit = false;
        try
        {
            changeSettings(new_metadata.getSettingsChanges(), table_lock_holder);

            /// The opposite transition, 0 -> 1, disables the workers before the commit as well. The
            /// cleanup thread and the asynchronous outdated and unexpected part loaders of a writable
            /// table are gated by `background_workers_enabled` alone, so disabling them only after
            /// `alterTable` returned would leave a window in which a timer wake-up or a queued load
            /// still modifies the disk of a table that is already durably read-only. Disabled here,
            /// nothing that starts after this point touches the disk, while the workers that were
            /// already running may finish, as documented for `table_readonly`. A failed commit
            /// enables them again in the rollback below.
            if (!(*old_storage_settings)[MergeTreeSetting::table_readonly] && isReadonlySettingSet())
            {
                disableBackgroundWorkers();
                workers_disabled_for_readonly_commit = true;
            }

            if (statistics_changed)
            {
                /// Route the long-lived metadata snapshot clone into the dedicated MergeTree arena.
                ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
                setInMemoryMetadata(new_metadata);
            }

            /// A table that started read-only has none of the background workers that modify data:
            /// `startup` skipped them (only the statistics refresh and the streaming assignee, which
            /// merely read, run on every table). `table_readonly` is documented to be toggleable back,
            /// so restore them here instead of requiring a server restart. `isTableReadonly` stays
            /// true for a static storage, which must never run them.
            ///
            /// The restart is exception-safe as a unit. Everything that can throw, i.e. allocating and
            /// enqueueing the scheduling tasks, happens here, before the metadata commit, inside the
            /// rollback below. The started workers are disabled (see above), so a wake-up in this
            /// window, whether from a `trigger` or from the `storage_policy` handling of
            /// `changeSettings`, runs nothing. A failed commit thus leaves the table exactly as
            /// read-only as before, with no merge, mutation, move, or cleanup slipping through, and
            /// the rollback tears down the assignees this call created, so a table that had no
            /// background scheduling before the `ALTER` has none after it either. The only step after
            /// the commit is enabling the workers, a flag flip that cannot fail, so the table can never
            /// end up durably writable with some workers absent until a restart. Starting is
            /// idempotent, so a retried `ALTER` completes the transition.
            if ((*old_storage_settings)[MergeTreeSetting::table_readonly] && !isReadonlySettingSet() && !shutdown_called)
            {
                startBackgroundWorkers(&started_workers);

                /// A concurrent `shutdown` may have set `shutdown_called` after the check above and stopped
                /// the workers before they were started here. It publishes the flag before stopping them,
                /// so re-checking it after starting closes the race: either `shutdown` stops what was
                /// started here, or this re-check observes the flag and stops it itself.
                if (shutdown_called.load())
                    stopAllBackgroundTasks();
            }

            FailPointInjection::pauseFailPoint(FailPoints::mt_alter_settings_pause_before_metadata_commit);
            fiu_do_on(FailPoints::mt_alter_settings_throw_before_metadata_commit,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before committing settings metadata");
            });

            /// Safe because the early max_query_size check already passed.
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);
        }
        catch (...)
        {
            /// Restore the settings and statistics metadata before propagating a failed commit.
            /// The worker lifecycle is restored too: the assignees that `startBackgroundWorkers`
            /// created for this `ALTER` are torn down again, so a table that was attached read-only
            /// does not keep `BackgroundJobsAssignee` tasks waking up on a durably read-only table,
            /// while the workers of a table that started writable, which the call found already
            /// running, are left as they were (disabled, see above). The cleanup thread is stopped
            /// as on a 0 -> 1 toggle: a read-only table never cleans its disk.
            changeSettings(old_metadata.getSettingsChanges(), table_lock_holder);
            if (statistics_changed)
                setInMemoryMetadata(old_metadata);
            if ((*old_storage_settings)[MergeTreeSetting::table_readonly])
            {
                cleanup_thread.stop();
                finishBackgroundWorkers(started_workers);
            }
            else
            {
                /// A failed 0 -> 1 toggle: the table stays writable, but `changeSettings` above made
                /// `table_readonly = 1` visible to its workers for the duration of the commit, and the
                /// workers were disabled for it. An assignee that woke up in that window found nothing
                /// to do and went into its backoff, which grows up to minutes, with merges, mutations,
                /// or moves possibly pending, and a part loader that ran there returned without
                /// re-arming itself, as it does for a read-only table. Enable the workers again and
                /// wake them up, so the pending work resumes now rather than after the backoff or a
                /// manual `SYSTEM START MERGES`, and the loaders finish loading the parts.
                if (workers_disabled_for_readonly_commit)
                    enableBackgroundWorkers();
                wakeupBackgroundWorkers();
            }
            throw;
        }
    }
    else if (commands.isCommentAlter())
    {
        {
            /// Route the long-lived metadata snapshot clone into the dedicated MergeTree arena.
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(new_metadata);
        }
        try
        {
            /// Safe because the early max_query_size check already passed.
            DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);
        }
        catch (...)
        {
            setInMemoryMetadata(old_metadata);
            throw;
        }
    }
    else
    {
        /// Re-verify the key only when the ALTER actually changed it (see #104463).
        if (!query_settings[Setting::allow_suspicious_primary_key]
            && MergeTreeData::sortingKeyChanged(old_metadata.sorting_key, new_metadata.sorting_key))
            MergeTreeData::verifySortingKey(new_metadata.sorting_key);

        /// Validate the new CREATE query before taking the lock below. Validation
        /// runs through `QueryAnalyzer`, which acquires `storage_snapshot_cache_mutex`.
        /// Query resolution paths acquire `currently_processing_in_background_mutex`
        /// while holding that cache mutex (via `getMutationsSnapshot`), so doing the
        /// validation under the lock below would invert the order and deadlock.
        /// Mirrors the pattern in `StorageReplicatedMergeTree::alter`.
        {
            auto create_ast = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, local_context);
            applyMetadataChangesToCreateQuery(create_ast, new_metadata, local_context);
        }

        /// Waiting for a mutation takes as long as the mutation runs, so the guard is not held for it.
        /// It is re-acquired under the table locks and re-resolves the table, a concurrent DROP can win.
        auto wait_for_mutation_unguarded = [&](Int64 version_to_wait)
        {
            const bool reacquire = ddl_guard != nullptr;
            ddl_guard.reset();
            waitForMutation(version_to_wait, /* from_another_mutation */ true);
            if (reacquire)
            {
                ddl_guard = DatabaseCatalog::instance().getDDLGuardForStorage(
                    shared_from_this(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);
                table_id = getStorageID();
            }
        };

        if (!maybe_mutation_commands.empty() && maybe_mutation_commands.containBarrierCommand())
        {
            int64_t prev_mutation = 0;
            {
                std::lock_guard lock(currently_processing_in_background_mutex);
                auto it = current_mutations_by_version.rbegin();
                if (it != current_mutations_by_version.rend())
                    prev_mutation = it->first;
            }

            /// Always wait previous mutations synchronously, because alters
            /// should be executed in sequential order.
            if (prev_mutation != 0)
            {
                LOG_DEBUG(log, "Cannot change metadata with barrier alter query, will wait for mutation {}", prev_mutation);
                wait_for_mutation_unguarded(prev_mutation);
                LOG_DEBUG(log, "Mutation {} finished", prev_mutation);
            }
        }
        else
        {
            int64_t mutation_to_wait = 0;
            {
                std::lock_guard lock(currently_processing_in_background_mutex);
                for (const auto & [version, mutation_entry] : current_mutations_by_version | std::views::reverse)
                {
                    if (mutation_entry.commands->containBarrierCommand())
                    {
                        mutation_to_wait = version;
                        break;
                    }
                }
            }

            if (mutation_to_wait != 0)
            {
                LOG_DEBUG(log, "Cannot change metadata while rename mutation {} is not finished, will wait for it", mutation_to_wait);
                wait_for_mutation_unguarded(mutation_to_wait);
                LOG_DEBUG(log, "Mutation {} finished", mutation_to_wait);
            }
        }

        lock_for_granularity_change();

        {
            /// Settings, the rename `mutation_*.txt`, and the durable metadata commit are
            /// done in one try so that any pre-commit throw restores the old settings.
            /// `prepareMutationEntry` writes the file but leaves `is_registered == false`,
            /// so `~MergeTreeMutationEntry` removes it on unwinding. Writing it before the
            /// durable commit keeps durable metadata and the mutation file in lockstep. See #80648.
            std::optional<PreparedMutationEntry> prepared;
            try
            {
                changeSettings(new_metadata.getSettingsChanges(), table_lock_holder);
                checkTTLExpressions(new_metadata, old_metadata);

                /// Validate setting-dependent metadata against the just-applied settings
                /// before the durable commit; otherwise `setProperties` below can reject it
                /// after the commit, leaving durable metadata ahead of the in-memory state.
                /// The CREATE-AST pre-validation above does not cover these checks. See #80648.
                checkMetadataProperties(new_metadata, old_metadata, local_context);

                if (!maybe_mutation_commands.empty())
                    prepared.emplace(prepareMutationEntry(maybe_mutation_commands, local_context, admission_epoch));

                /// Not under `currently_processing_in_background_mutex`: `alterTable` takes
                /// `DatabaseAtomic::mutex`, which would invert lock order with the
                /// scheduler/`RENAME`/`DROP` paths. Validation already ran above. See #80648.
                DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/false);
            }
            catch (...)
            {
                LOG_ERROR(log, "Failed to commit metadata changes, reverting settings");
                changeSettings(old_metadata.getSettingsChanges(), table_lock_holder);
                /// `prepared` destructor removes the orphan `mutation_*.txt` (is_registered == false).
                throw;
            }

            /// Durable metadata is committed. Bind the file to the commit so any subsequent
            /// throw preserves `mutation_*.txt`; the rollback below keeps it alive until the
            /// durable metadata rollback succeeds, then removes it.
            if (prepared)
                prepared->entry.is_registered = true;

            /// Lock declared outside the try so it stays held through the catch handler;
            /// a `lock_guard` would be destroyed during unwinding and leak a race window
            /// where another thread observes `new_metadata` without the pending mutation.
            std::unique_lock background_lock(currently_processing_in_background_mutex);
            bool mutation_registered = false;
            try
            {
                fiu_do_on(FailPoints::mt_alter_throw_in_start_mutation,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in startMutation");
                });

                /// Register first under the same lock as `setProperties`: merge selection
                /// reads metadata and `current_mutations_by_version` together, so it cannot
                /// observe `new_metadata` without the matching rename mutation.
                if (prepared)
                {
                    mutation_version = prepared->version;
                    addPreparedMutationEntry(std::move(*prepared));
                    mutation_registered = true;
                }

                fiu_do_on(FailPoints::mt_alter_throw_after_mutation_registered,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after mutation registered");
                });

                setPropertiesAndResetSerializationHints(new_metadata, old_metadata, false, local_context);
            }
            catch (...)
            {
                LOG_ERROR(log, "In-memory metadata commit failed, rolling back");

                auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);

                if (database->hasReplicationThread())
                {
                    /// Durable commit is in ZooKeeper and cannot be rolled back, so converge to
                    /// the successful-alter state: register the mutation if not yet registered
                    /// (its file is already durable) and publish `new_metadata`. Reverting to
                    /// `old_metadata` while the rename mutation stays registered would let a merge
                    /// run the rename against the old schema and reopen the #80648 data loss.
                    try
                    {
                        if (!mutation_registered && prepared)
                        {
                            mutation_version = prepared->version;
                            addPreparedMutationEntry(std::move(*prepared));
                            mutation_registered = true;
                        }
                        setPropertiesAndResetSerializationHints(new_metadata, old_metadata, false, local_context);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Failed to bring in-memory metadata in sync with durable metadata; server may be inconsistent until restart");
                    }
                    background_lock.unlock();
                    /// Settings stay at `new_metadata` to match the durable commit; do not revert.
                }
                else
                {
                    /// Revert in-memory metadata to `old_metadata` and take the rename
                    /// mutation out of the in-memory map under the lock, so merge selection
                    /// cannot observe `new_metadata` without a matching mutation while the
                    /// durable rollback runs. The committed `mutation_*.txt` is kept alive in
                    /// `held_entry` (its `is_registered` flag stops the destructor from
                    /// removing it) and is only removed once `alterTable(old_metadata)`
                    /// durably succeeds. See #80648.
                    /// Plain `setProperties`: the rejected settings stay live until `changeSettings` after the
                    /// durable rollback, so hints rebuilt now would come from settings about to be undone.
                    try
                    {
                        setProperties(old_metadata, new_metadata, false, local_context);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Failed to revert in-memory metadata; server may be inconsistent until restart");
                    }

                    std::optional<MergeTreeMutationEntry> held_entry;
                    Int64 held_version = -1;
                    if (mutation_registered)
                    {
                        auto it = current_mutations_by_version.find(mutation_version);
                        if (it != current_mutations_by_version.end())
                        {
                            decrementMutationsCounters(mutation_counters, *it->second.commands);
                            rememberUnfinishedRemovedMutation(it->first);
                            held_version = it->first;
                            held_entry.emplace(std::move(it->second));
                            current_mutations_by_version.erase(it);
                        }
                    }
                    else if (prepared)
                    {
                        held_version = prepared->version;
                        held_entry.emplace(std::move(prepared->entry));
                    }

                    background_lock.unlock();

                    bool durable_rolled_back = false;
                    try
                    {
                        fiu_do_on(FailPoints::mt_alter_throw_in_durable_rollback,
                        {
                            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure in durable rollback");
                        });
                        database->alterTable(local_context, table_id, old_metadata, /*validate_new_create_query=*/false);
                        durable_rolled_back = true;
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Failed to roll back on-disk metadata; keeping new metadata and rename mutation in sync instead");
                    }

                    if (durable_rolled_back)
                    {
                        /// Durable metadata is `old_metadata` again; the rename mutation is no
                        /// longer needed. Remove the file now that nothing depends on it.
                        if (held_entry)
                        {
                            try
                            {
                                LOG_INFO(log, "Removing rename mutation file {} after rolling durable metadata back", held_entry->file_name);
                                held_entry->removeFile();
                            }
                            catch (...)
                            {
                                tryLogCurrentException(log, "Failed to remove rolled-back rename mutation file");
                            }
                        }
                        changeSettings(old_metadata.getSettingsChanges(), table_lock_holder);
                    }
                    else
                    {
                        /// Durable metadata is still `new_metadata` and could not be rolled
                        /// back. Converge to the successful-alter state instead of leaving
                        /// in-memory and durable metadata mismatched: re-register the on-disk
                        /// rename mutation (if any) and republish `new_metadata` so a merge
                        /// applies the rename consistently. Settings stay new to match durable.
                        std::lock_guard relock(currently_processing_in_background_mutex);
                        try
                        {
                            if (held_entry)
                            {
                                auto [it, inserted] = current_mutations_by_version.try_emplace(held_version, std::move(*held_entry));
                                if (inserted)
                                {
                                    it->second.is_registered = true;
                                    incrementMutationsCounters(mutation_counters, *it->second.commands);
                                    background_operations_assignee.trigger();
                                }
                            }
                            setPropertiesAndResetSerializationHints(new_metadata, old_metadata, false, local_context);
                        }
                        catch (...)
                        {
                            tryLogCurrentException(log, "Failed to bring in-memory metadata in sync with durable metadata; server may be inconsistent until restart");
                        }
                    }
                }
                throw;
            }
        }

        /// Schema is committed and the mutation (if any) is queued; don't hold DDLGuard across
        /// the wait, otherwise a blocked mutation (e.g. after SYSTEM STOP MERGES) would block
        /// any concurrent DROP/RENAME on this table.
        ddl_guard.reset();
        if (granularity_change_lock.owns_lock())
            granularity_change_lock.unlock();

        if (!maybe_mutation_commands.empty() && query_settings[Setting::alter_sync] > 0)
            waitForMutation(mutation_version, false);
    }

    if (granularity_change_lock.owns_lock())
        granularity_change_lock.unlock();

    {
        /// Some additional changes in settings
        auto new_storage_settings = getSettings();

        /// Wait for an active cleanup iteration and prevent further disk cleanup while read-only.
        /// Already scheduled merges, mutations and moves may finish, as documented for `table_readonly`.
        /// The workers were disabled before the commit (see the settings-alter branch), so a cleanup
        /// iteration or a part load that starts after this point runs nothing even before the
        /// cleanup thread is deactivated here; stopping it only waits for an iteration that was
        /// already running.
        if (!(*old_storage_settings)[MergeTreeSetting::table_readonly] && isReadonlySettingSet())
            cleanup_thread.stop();

        /// The background workers were started, but kept disabled, before the settings commit above
        /// (see the settings-alter branch). Now that the table is durably writable, enable them and
        /// do the disk cleanup that `startup` performs for a writable table. Both run only after the
        /// commit: an enabled worker could otherwise queue work on a table whose commit then fails,
        /// and the cleanup modifies the disk. Enabling and the wake-up cannot fail. The cleanup can,
        /// but that leaves the table in a consistent writable state with every worker running.
        if ((*old_storage_settings)[MergeTreeSetting::table_readonly] && !isReadonlySettingSet() && !shutdown_called)
        {
            FailPointInjection::pauseFailPoint(FailPoints::mt_alter_readonly_pause_after_metadata_commit);

            enableBackgroundWorkers();
            wakeupBackgroundWorkers();

            /// The table is durably writable and every worker that a writable table runs is back, but
            /// `readonly_commit_in_flight` stays set until the scope guard at the top of this method
            /// clears it when the statement returns (or unwinds). `INSERT` does not take the `alter_lock`,
            /// so clearing it here would let writes in while the disk cleanup below is still running,
            /// contrary to the documented contract of `table_readonly`.

            /// Preserve `SYSTEM STOP CLEANUP` while restoring writable startup work. Skip the cleanup on a
            /// table that a concurrent `shutdown` has already shut down.
            if (!cleanup_thread.isCleanupCancelled() && !shutdown_called.load())
            {
                clearEmptyParts();
                clearOldTemporaryDirectories(0, ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_BACKGROUND_CLEANUP);
            }
        }

        if ((*old_storage_settings)[MergeTreeSetting::non_replicated_deduplication_window] != (*new_storage_settings)[MergeTreeSetting::non_replicated_deduplication_window])
        {
            /// We cannot place this check into settings sanityCheck because it depends on format_version.
            /// sanityCheck must work event without storage.
            if ((*new_storage_settings)[MergeTreeSetting::non_replicated_deduplication_window] != 0 && format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deduplication for non-replicated MergeTree in old syntax is not supported");
        }

        /// Called even if the setting did not change: the settings are committed before this call, so after a failed
        /// call the retried `ALTER` has to apply the window to the log again. It does nothing if the window is the same.
        if (auto current_deduplication_log = getDeduplicationLog())
            current_deduplication_log->setDeduplicationWindowSize((*new_storage_settings)[MergeTreeSetting::non_replicated_deduplication_window]);
    }
}


/// While exists, marks parts as 'currently_merging_mutating_parts' and reserves free space on filesystem.
CurrentlyMergingPartsTagger::CurrentlyMergingPartsTagger(
    FutureMergedMutatedPartPtr future_part_,
    size_t total_size,
    StorageMergeTree & storage_,
    const StorageMetadataPtr & metadata_snapshot,
    bool is_mutation)
    : future_part(future_part_), storage(storage_)
{
    /// Assume mutex is already locked, because this method is called from mergeTask.

    /// if we mutate part, than we should reserve space on the same disk, because mutations possible can create hardlinks
    if (is_mutation)
    {
        reserved_space = StorageMergeTree::tryReserveSpace(total_size, future_part->parts[0]->getDataPartStorage());
    }
    else
    {
        IMergeTreeDataPart::TTLInfos ttl_infos;
        size_t max_volume_index = 0;
        for (auto & part_ptr : future_part->parts)
        {
            ttl_infos.update(part_ptr->ttl_infos);
            auto disk_name = part_ptr->getDataPartStorage().getDiskName();
            size_t volume_index = storage.getStoragePolicy()->getVolumeIndexByDiskName(disk_name);
            max_volume_index = std::max(max_volume_index, volume_index);
        }

        reserved_space = storage.balancedReservation(
            metadata_snapshot,
            total_size,
            max_volume_index,
            future_part->name,
            future_part->part_info,
            future_part->parts,
            &tagger,
            &ttl_infos);

        if (!reserved_space)
            reserved_space
                = storage.tryReserveSpacePreferringTTLRules(metadata_snapshot, total_size, ttl_infos, time(nullptr), max_volume_index);
    }

    if (!reserved_space)
    {
        if (is_mutation)
            throw Exception(ErrorCodes::NOT_ENOUGH_SPACE, "Not enough space for mutating part '{}'", future_part->parts[0]->name);
        throw Exception(ErrorCodes::NOT_ENOUGH_SPACE, "Not enough space for merging parts");
    }

    future_part->updatePath(storage, reserved_space.get());

    for (const auto & part : future_part->parts)
    {
        if (storage.currently_merging_mutating_parts.contains(part))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Tagging already tagged part {}. This is a bug.", part->name);
    }
    storage.currently_merging_mutating_parts.insert(future_part->parts.begin(), future_part->parts.end());

    if (is_mutation)
        storage.currently_mutating_part_future_versions[future_part->parts[0]] = future_part->part_info.mutation;
}


void CurrentlyMergingPartsTagger::finalize()
{
    std::lock_guard lock(storage.currently_processing_in_background_mutex);
    finalized = true;

    for (const auto & part : future_part->parts)
    {
        if (!storage.currently_merging_mutating_parts.contains(part))
            std::terminate();
        storage.currently_merging_mutating_parts.erase(part);
        storage.currently_mutating_part_future_versions.erase(part);
        storage.current_parts_postpone_reasons.erase(part->name);
    }

    ++storage.finished_background_operations;
    storage.currently_processing_in_background_condition.notify_all();
}

CurrentlyMergingPartsTagger::~CurrentlyMergingPartsTagger()
{
    if (!finalized)
    {
        LOG_WARNING(getLogger("CurrentlyMergingPartsTagger"), "CurrentlyMergingPartsTagger was not finalized, the finalization will happen in the destructor");
        finalize();
    }

}

void MergeMutateSelectedEntry::finalize()
{
    finalized = true;
    tagger->finalize();
}

MergeMutateSelectedEntry::~MergeMutateSelectedEntry()
{
    if (!finalized)
    {
        LOG_WARNING(getLogger("MergeMutateSelectedEntry"), "MergeMutateSelectedEntry was not finalized, the finalization will happen in the destructor");
        finalize();
    }
}

StorageMergeTree::PreparedMutationEntry StorageMergeTree::prepareMutationEntry(
    const MutationCommands & commands, ContextPtr query_context, UInt64 admission_epoch)
{
    /// The caller captures the leadership epoch before its write gate (`assertNotReadonly`), as `write`,
    /// `updateLightweight` and `killMutation` do, so the fence before `entry.commit` can reject an entry whose
    /// block number was allocated under a lease that was lost and reacquired at any moment after the gate.

    /// Before the entry is written: the background task would refuse it and leave it queued.
    if (hasUniqueKey())
        throwIfInsideTransaction(query_context->getCurrentTransaction(), "A mutation");

    /// Choose any disk, because when we load mutations we search them at each disk
    /// where storage can be placed. See `loadMutations`.
    auto disk = getStoragePolicy()->getAnyDisk();
    TransactionID current_tid = Tx::NonTransactionalTID;
    String additional_info;
    auto txn = query_context->getCurrentTransaction();

    /// The entry of a mutation started inside a transaction is written twice: here, and when the transaction commits
    /// and stores its CSN into the file (`setMutationCSN`). The second write is not fenced by the leadership lease and
    /// cannot be: it runs in the commit callback of the transaction, which cannot fail. The file name is reused after
    /// a failover (the next leader counts the versions from the beginning once the table is empty), so that write
    /// would replace the file of a mutation that the next leader has accepted. So no entry is created for a
    /// transaction. The interpreters refuse a query inside a transaction for a table with `leader_election` anyway,
    /// because its disks do not support transactions, but a query that names another table in front of it (an `Alias`
    /// table, a materialized view) with `throw_on_unsupported_query_inside_transaction` disabled gets here.
    throwIfTransactionalPartitionOpUnderLeaderElection(txn, "A mutation");

    if (txn)
    {
        current_tid = txn->tid;
        additional_info = fmt::format(" (TID: {}; TIDH: {})", current_tid, current_tid.getHash());
    }

    /** Resolve the partitions of the commands that name some, once, here: the per-part selection of the
      * commands to apply on the fly has to respect that scope, and a partition expression is arbitrary
      * user SQL (`getPartitionIDFromQuery` ends in `evaluateConstantExpression`, and the expression may
      * contain a subquery over this very table), so it must not be evaluated on the read path.
      */
    MutationCommands commands_with_partitions = commands;
    resolvePartitionIdsOfScopedCommands(commands_with_partitions, query_context);

    MergeTreeMutationEntry entry(
        std::move(commands_with_partitions), disk, relative_data_path, insert_increment.get(), current_tid, getContext()->getWriteSettings(),
        getPostfixForTempPartName());

    /// If the entry is destroyed after `commit` and before it is registered (an exception here, in `startMutation`,
    /// or in `alter` in between), its destructor removes the published file. Under `leader_election` the file is on
    /// the shared storage and its name is reused, so the destructor may do it only while this node is the writable
    /// leader of the admission epoch. After the leadership is lost, the file belongs to the leader of the storage:
    /// its takeover reload has loaded the file, or the name is already the one of a mutation that it has accepted
    /// (it has removed this file, and has counted the versions from the beginning after the table was emptied).
    if (leader_election_ptr)
        entry.may_remove_unregistered_file = [this, admission_epoch] { return isWritableLeaderAtEpoch(admission_epoch); };

    auto block_holder = allocateBlockNumber(CommittingBlock::Op::Mutation);

    Int64 version = block_holder->block.number;

    /// The name of the file is the version. The lease records it before the file is published, so that no leader
    /// gives the name to another mutation later, see `recordMutationVersionInLease`.
    recordMutationVersionInLease(version, admission_epoch);

    /// Re-fence leadership immediately before publishing the mutation file on shared storage.
    /// The caller (`mutate`) checks `assertNotReadonly` at entry, but leadership can be lost while
    /// waiting in `delayMutationOrThrowIfNeeded` / `tryLockForAlter` before we get here. `entry.commit`
    /// is a non-transactional write to shared object storage that a new leader would later load and
    /// apply, so committing it after losing the lease would break the single-writer contract.
    /// The check is against the epoch captured at admission, not merely the current writable state:
    /// a lease lost and reacquired while waiting would look writable again, but the block number
    /// above belongs to the previous epoch.
    assertNotReadonly();
    assertWritableLeaderAtEpoch(admission_epoch);
    entry.commit(version);

    /// The request that has published the file may have reached the storage late, see
    /// `confirmLeaseAfterMutationFilePublished`. If it throws, the destructor of the entry removes the file only
    /// while this node is the leader that has published it (`may_remove_unregistered_file`).
    confirmLeaseAfterMutationFilePublished(entry.file_name, admission_epoch);

    /// From here until `addPreparedMutationEntry` registers the entry in
    /// `current_mutations_by_version`, a throw would leave `mutation_*.txt`
    /// on disk without an in-memory counterpart. The destructor of
    /// `MergeTreeMutationEntry` removes the orphaned file because
    /// `is_registered` is still false (under `leader_election`, only while
    /// this node is still the leader that has published it, see above). See #80648.
    fiu_do_on(FailPoints::mt_throw_after_mutation_commit,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after mutation commit");
    });

    String mutation_id = entry.file_name;
    if (txn)
        txn->addMutation(shared_from_this(), mutation_id);

    return {std::move(entry), version, std::move(mutation_id), std::move(additional_info), std::move(block_holder), admission_epoch};
}

/// Whether two entries of the same version are the same mutation: one of them is in memory, and the other one was read
/// from the file of that version or was published by a command of this server earlier.
/// The version of a mutation is a block number, and a node that starts with a table that has neither parts nor
/// mutations counts the block numbers from the beginning. So for a node that has loaded or published a mutation
/// before that, the version alone does not tell which mutation it is (see `loadMutations`, `addPreparedMutationEntry`).
static bool isSameMutation(const MergeTreeMutationEntry & lhs, const MergeTreeMutationEntry & rhs)
{
    /// What the file has, see `MergeTreeMutationEntry::writeText`. The CSN is added to the file later.
    return lhs.create_time == rhs.create_time
        && lhs.tid == rhs.tid
        && lhs.commands->toString(/*with_pure_metadata_commands=*/ false) == rhs.commands->toString(/*with_pure_metadata_commands=*/ false);
}

void StorageMergeTree::addPreparedMutationEntry(PreparedMutationEntry prepared)
{
    auto existing = current_mutations_by_version.find(prepared.version);
    if (existing != current_mutations_by_version.end())
    {
        /// Under `leader_election` the published `mutation_*.txt` can already have been adopted:
        /// foreground mutation commands are not drained on leadership loss, so if this node lost
        /// and reacquired the lease after `prepareMutationEntry` committed the file, the takeover
        /// reload (`loadMutations(true)`) has registered the same entry. That entry now owns the
        /// file and the mutation runs under the new epoch. Hand ownership over instead of failing:
        /// an exception here would let the destructor of the unregistered prepared entry remove the
        /// file of the adopted mutation, which a later restart or takeover would then lose.
        if ((*getSettings())[MergeTreeSetting::leader_election] && existing->second.file_name == prepared.entry.file_name)
        {
            /// Either way the file under this name is not the one of the prepared entry to remove.
            prepared.entry.is_registered = true;

            /// The name of the file is the version, and the versions are counted from the beginning once the table
            /// is empty. So the entry that the reload has registered can be a mutation that another command
            /// published under the same version, after the mutation of this command was removed (killed, or
            /// finished and cleaned up) and the table was emptied. The command must not report the work of that
            /// other mutation as its own, nor wait for it.
            if (!isSameMutation(existing->second, prepared.entry))
                throw Exception(ErrorCodes::UNFINISHED,
                    "Mutation {}{} does not exist anymore: the leadership of the table was lost after the mutation was "
                    "published, the mutation was removed (killed, or finished and cleaned up) while another leadership "
                    "epoch owned it, and its version was given to another mutation after the table was emptied "
                    "(leader_election)",
                    prepared.mutation_id, prepared.additional_info);

            LOG_INFO(log, "Mutation {}{} was already adopted by the leadership takeover reload", prepared.mutation_id, prepared.additional_info);
            background_operations_assignee.trigger();
            return;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mutation {} already exists, it's a bug", prepared.version);
    }

    /// The entry is not registered, but a leadership acquisition happened after the file was published.
    /// The takeover reload (`loadMutations(true)`) of that acquisition adopts every `mutation_*.txt` on
    /// shared storage, so the file has either been adopted and then removed in the new epoch (the mutation
    /// was killed, or finished and cleaned up), or it is still to be adopted by a reload that has not
    /// run yet. Either way the reload owns it: registering the old commands here would resurrect a
    /// mutation whose cancellation already succeeded, and letting the destructor of the prepared entry
    /// remove the file would lose a mutation the reload is about to adopt.
    if (leader_election_ptr && currentLeadershipEpoch() != prepared.admission_epoch)
    {
        prepared.entry.is_registered = true;
        LOG_WARNING(log, "Not registering mutation {}{}: the leadership was reacquired after its file was published, "
            "and the takeover reload owns it", prepared.mutation_id, prepared.additional_info);
        return;
    }

    auto it = current_mutations_by_version.try_emplace(prepared.version, std::move(prepared.entry)).first;

    /// Transfer ownership of `mutation_*.txt` to the registered entry so its
    /// destructor will not remove the file. See #80648.
    it->second.is_registered = true;

    incrementMutationsCounters(mutation_counters, *it->second.commands);

    LOG_INFO(log, "Added mutation: {}{}", prepared.mutation_id, prepared.additional_info);
    background_operations_assignee.trigger();
}

void StorageMergeTree::restoreKilledMutationEntry(UInt64 mutation_version, MergeTreeMutationEntry entry, UInt64 admission_epoch)
{
    std::lock_guard lock(currently_processing_in_background_mutex);

    /// A leadership acquisition after the command was admitted makes the takeover reload
    /// (`loadMutations(true)`) the owner of the mutation: it re-registers the entry from the file on
    /// shared storage, and a command of the new epoch may already have killed it, removing both the
    /// entry and the file. An absent entry is then not a permission to put the old one back: that
    /// would resurrect a mutation whose cancellation succeeded, without a durable file. The epoch
    /// is incremented before the reload runs, and the reload registers entries under this mutex,
    /// so checking it here is not racy. The entry keeps `is_registered`, so dropping it does not
    /// remove the file.
    if (leader_election_ptr && currentLeadershipEpoch() != admission_epoch)
    {
        LOG_INFO(log, "Not restoring mutation {}: the leadership was reacquired after the command was admitted, "
            "and the takeover reload owns it", mutation_version);
        return;
    }

    auto [it, inserted] = current_mutations_by_version.try_emplace(mutation_version, std::move(entry));
    if (!inserted)
        return;

    it->second.is_registered = true;
    /// `killMutation` has remembered the version as removed unfinished. The mutation is back, so a query that waits
    /// for it must not report it as killed once it finishes and `clearOldMutations` removes its entry.
    unfinished_removed_mutation_versions.erase(mutation_version);
    if (!it->second.is_done)
        incrementMutationsCounters(mutation_counters, *it->second.commands);

    LOG_INFO(log, "Restored mutation {} because its removal was rejected by the leadership fence", mutation_version);
}

Int64 StorageMergeTree::startMutation(PreparedMutationEntry prepared, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::startMutation");

    /// File I/O (`writeFile` + `sync` + `moveFile`) happened in `prepareMutationEntry`
    /// outside the mutex; only the in-memory registration is locked. Holding the
    /// mutex across the file I/O would block merge selection for its full duration.
    Int64 version = prepared.version;
    String mutation_id = prepared.mutation_id;
    FailPointInjection::pauseFailPoint(FailPoints::mt_pause_before_register_mutation);

    std::optional<MergeTreeMutationEntry> rolled_back_entry;
    {
        std::lock_guard lock(currently_processing_in_background_mutex);
        addPreparedMutationEntry(std::move(prepared));
        /// A mutation that has no parts to process (e.g. on a table without parts) is completed
        /// right at creation. Do not mark from `addPreparedMutationEntry`: the `alter` path
        /// registers entries through it and its rollback assumes they are not done yet.
        markFinishedMutations(version);

        /// `prepareMutationEntry` added the mutation to the transaction before the entry
        /// was registered in `current_mutations_by_version`. A rollback in that window
        /// (e.g. KILL TRANSACTION) calls `killMutation`, which finds nothing to remove,
        /// and the entry registered above would be orphaned: its transaction is gone and
        /// its CSN will never be assigned, which aborts background jobs and blocks all
        /// subsequent mutations of the affected parts. Re-check the transaction state
        /// under the same lock as the registration: a rollback that starts after this
        /// critical section finds the entry and removes it via `killMutation`; a rollback
        /// that started before is detected here and the entry is removed immediately.
        /// Holding the lock across both steps also keeps the orphaned entry invisible to
        /// `selectPartsToMutate`, which reads the map under the same lock.
        auto txn = query_context->getCurrentTransaction();
        if (txn && txn->getState() == MergeTreeTransaction::ROLLED_BACK)
        {
            auto it = current_mutations_by_version.find(version);
            chassert(it != current_mutations_by_version.end());
            if (it != current_mutations_by_version.end())
            {
                decrementMutationsCounters(mutation_counters, *it->second.commands);
                rememberUnfinishedRemovedMutation(it->first);
                rolled_back_entry.emplace(std::move(it->second));
                current_mutations_by_version.erase(it);
            }
        }
    }

    if (rolled_back_entry)
    {
        rolled_back_entry->removeFile();
        LOG_INFO(log, "Removed mutation {}: transaction {} was rolled back concurrently with its registration",
                 mutation_id, rolled_back_entry->tid);
        throw Exception(ErrorCodes::INVALID_TRANSACTION,
                        "Transaction {} was rolled back while mutation {} was being registered, the mutation was removed",
                        rolled_back_entry->tid, mutation_id);
    }

    return version;
}

void StorageMergeTree::updateMutationEntriesErrors(FutureMergedMutatedPartPtr result_part, bool is_successful, const String & exception_message, const String & error_code_name)
{
    /// Update the information about failed parts in the system.mutations table.

    Int64 sources_data_version = result_part->parts.at(0)->info.getDataVersion();
    Int64 result_data_version = result_part->part_info.getDataVersion();
    auto & failed_part = result_part->parts.at(0);

    if (sources_data_version != result_data_version)
    {
        std::lock_guard lock(currently_processing_in_background_mutex);
        auto mutations_begin_it = current_mutations_by_version.upper_bound(sources_data_version);
        auto mutations_end_it = current_mutations_by_version.upper_bound(result_data_version);

        for (auto it = mutations_begin_it; it != mutations_end_it; ++it)
        {
            MergeTreeMutationEntry & entry = it->second;
            if (is_successful)
            {
                if (!entry.latest_failed_part.empty() && result_part->part_info.contains(entry.latest_failed_part_info))
                {
                    entry.latest_failed_part.clear();
                    entry.latest_failed_part_info = MergeTreePartInfo();
                    entry.latest_fail_time = 0;
                    entry.latest_fail_reason.clear();
                    entry.latest_fail_error_code_name.clear();
                    if (static_cast<UInt64>(result_part->part_info.mutation) == it->first)
                        mutation_backoff_policy.removePartFromFailed(failed_part->name);
                }
            }
            else
            {
                entry.latest_failed_part = failed_part->name;
                entry.latest_failed_part_info = failed_part->info;
                entry.latest_fail_time = time(nullptr);
                entry.latest_fail_reason = exception_message;
                entry.latest_fail_error_code_name = error_code_name;

                if (static_cast<UInt64>(result_part->part_info.mutation) == it->first)
                {
                    mutation_backoff_policy.addPartMutationFailure(failed_part->name, (*getSettings())[MergeTreeSetting::max_postpone_time_for_failed_mutations_ms]);
                }
            }
        }

        /// The commit of the mutated part completes exactly the mutations that were still
        /// pending on the source part, i.e. versions greater than its data version.
        if (is_successful)
            markFinishedMutations(sources_data_version + 1);
    }

    std::unique_lock lock(mutation_wait_mutex);
    mutation_wait_event.notify_all();
}

void StorageMergeTree::addAffectedRowsToMutationEntries(const AffectedRowsByMutationCommandsMap & affected_rows)
{
    if (affected_rows.empty())
        return;

    std::lock_guard lock(currently_processing_in_background_mutex);
    for (const auto & [command_identifier, rows] : affected_rows)
    {
        /// The mutation is removed if it is killed while the part is mutated.
        if (auto it = current_mutations_by_version.find(command_identifier.mutation_number); it != current_mutations_by_version.end())
            addAffectedRowsToMutation(
                it->second.affected_rows_by_command, command_identifier.command_index, rows, it->second.file_name, log.load());
    }
}

void StorageMergeTree::waitForMutation(Int64 version, bool wait_for_another_mutation)
{
    String mutation_id = MergeTreeMutationEntry::versionToFileName(version);
    waitForMutation(version, mutation_id, wait_for_another_mutation);
}

void StorageMergeTree::waitForMutation(const String & mutation_id, bool wait_for_another_mutation)
{
    Int64 version = MergeTreeMutationEntry::parseFileName(mutation_id);
    waitForMutation(version, mutation_id, wait_for_another_mutation);
}

void StorageMergeTree::waitForMutation(Int64 version, const String & mutation_id, bool wait_for_another_mutation)
{
    LOG_INFO(log, "Waiting mutation: {}", mutation_id);
    {
        auto check = [version, wait_for_another_mutation, this]()
        {
            if (shutdown_called)
                return true;
            auto mutation_status = getIncompleteMutationsStatus(version, nullptr, wait_for_another_mutation);
            return !mutation_status || mutation_status->is_done || !mutation_status->latest_fail_reason.empty();
        };

        /// Get the process list element to check for query cancellation while waiting.
        QueryStatusPtr process_list_element;
        if (CurrentThread::isInitialized())
        {
            auto query_context = CurrentThread::get().tryGetQueryContext();
            if (query_context)
                process_list_element = query_context->getProcessListElement();
        }

        std::unique_lock lock(mutation_wait_mutex);
        while (!check())
        {
            mutation_wait_event.wait_for(lock, std::chrono::seconds(1));

            /// Throws on `max_execution_time` with `timeout_overflow_mode = 'break'` too: the wait has no partial result.
            if (process_list_element)
                process_list_element->checkTimeLimit(OverflowMode::THROW);
        }
    }

    /// At least we have our current mutation
    std::set<String> mutation_ids;
    mutation_ids.insert(mutation_id);

    auto mutation_status = getIncompleteMutationsStatus(version, &mutation_ids, wait_for_another_mutation);
    checkMutationStatus(mutation_status, mutation_ids);

    if (shutdown_called && !mutation_status->is_done)
        throw Exception(ErrorCodes::UNFINISHED,
                        "Mutation {} is not finished because the table was shut down. "
                        "It continues when the table is attached again, unless the table was dropped.", mutation_id);

    LOG_INFO(log, "Mutation {} done", mutation_id);
}

void StorageMergeTree::setMutationCSN(const String & mutation_id, CSN csn)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::setMutationCSN");

    /// This write is not fenced by the leadership lease, so a table with `leader_election` has no mutations of
    /// transactions at all, see `prepareMutationEntry`.
    chassert(!leader_election_ptr);

    LOG_INFO(log, "Writing CSN {} for mutation {}", csn, mutation_id);
    UInt64 version = MergeTreeMutationEntry::parseFileName(mutation_id);

    /// A transient storage error is retried here when the caller is the `noexcept` commit
    /// callback of a transaction, which could only terminate otherwise. Every attempt takes
    /// the mutex and looks the entry up again, so no lock is held while an attempt waits.
    retryTransientStoreError(log.load(), fmt::format("mutation {} at {}", mutation_id, relative_data_path), [&]
    {
        std::lock_guard lock(currently_processing_in_background_mutex);
        auto it = current_mutations_by_version.find(version);
        if (it == current_mutations_by_version.end())
        {
            /// The entry was removed before the committing transaction stored the CSN, and that
            /// transaction cannot be rolled back any more. The parts are already mutated; the
            /// file, if its deletion is still pending or failed, is resolved at the next load.
            LOG_WARNING(log, "Mutation {} was killed before its CSN {} could be stored", mutation_id, csn);
            return;
        }
        it->second.writeCSN(csn, (*getSettings())[MergeTreeSetting::fsync_part_directory]);
    });
}

void StorageMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    /// Before the gate, see `prepareMutationEntry`.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();
    stopDelayingMergesAfterStartup();

    delayMutationOrThrowIfNeeded(nullptr, query_context);

    /// A command whose partition is not a scope (`IN PARTITION ALL`) is never resolved;
    /// validate it here, so that it is rejected before the mutation starts.
    /// The partitions of a scoped command are resolved exactly once, by `prepareMutationEntry`, under
    /// the `alter_lock` below: a partition expression may depend on the table state (e.g. a subquery
    /// over this table), so it must be evaluated after the mutation is ordered with metadata `ALTER`s.
    /// Unlike the replicated case there is no need to analyze the predicate here:
    /// parts of unaffected partitions are skipped by `canSkipMutationCommandForPart`.
    for (const auto & command : commands)
    {
        if (command.has_partition)
            continue;

        auto alter = command.ast();
        if (!alter)
            continue;

        if (alter->partitions)
        {
            for (const auto & partition_ast : alter->partitions->children)
                getPartitionIDFromQuery(partition_ast, query_context);
        }
        else if (alter->partition)
        {
            getPartitionIDFromQuery(ASTPtr(alter->partition), query_context);
        }
    }

    std::optional<PreparedMutationEntry> prepared;
    {
        /// It's important to serialize order of mutations with alter queries because
        /// they can depend on each other.
        /// The lock is held through `prepareMutationEntry`, which resolves the partitions of scoped
        /// commands and allocates the mutation version. The registration of the prepared entry does
        /// not need it: a mutation or `ALTER` that gets a higher version in the meantime handles a
        /// version that is allocated but not registered yet.
        auto alter_lock = tryLockForAlter(query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
        if (alter_lock == std::nullopt)
        {
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "Cannot start mutation in {}ms because some metadata-changing ALTER (MODIFY|RENAME|ADD|DROP) is currently executing. "
                "You can change this timeout with `lock_acquire_timeout` setting",
                query_context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds());
        }
        prepared.emplace(prepareMutationEntry(commands, query_context, admission_epoch));
    }
    Int64 version = startMutation(std::move(*prepared), query_context);

    if (query_context->getSettingsRef()[Setting::mutations_sync] > 0 || query_context->getCurrentTransaction())
    {
        FailPointInjection::pauseFailPoint(FailPoints::storage_shared_merge_tree_mutate_pause_before_wait);
        waitForMutation(version, false);
    }
}

std::unique_ptr<PlainLightweightUpdateLock> StorageMergeTree::getLockForLightweightUpdate(const MutationCommands & commands, const ContextPtr & local_context)
{
    auto update_lock = std::make_unique<PlainLightweightUpdateLock>();
    auto parallel_mode = local_context->getSettingsRef()[Setting::update_parallel_mode];
    auto timeout_ms = saturatedMilliseconds(local_context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds()).count();

    if (parallel_mode == UpdateParallelMode::SYNC)
    {
        ProfileEvents::increment(ProfileEvents::PatchesAcquireLockTries);
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::PatchesAcquireLockMicroseconds);

        update_lock->sync_lock = std::unique_lock(lightweight_updates_sync.sync_mutex, std::defer_lock);

        if (!lightweight_updates_sync.lockSyncMutex(local_context, update_lock->sync_lock, timeout_ms))
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Failed to get lock in {} ms for lightweight update with sync mode", timeout_ms);

        LOG_TRACE(log, "Got lock for lightweight update in sync mode");
    }
    else if (parallel_mode == UpdateParallelMode::AUTO)
    {
        ProfileEvents::increment(ProfileEvents::PatchesAcquireLockTries);
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::PatchesAcquireLockMicroseconds);

        auto affected_columns = getUpdateAffectedColumns(commands, local_context);
        lightweight_updates_sync.lockColumns(local_context, affected_columns, timeout_ms);

        update_lock->affected_columns = std::move(affected_columns);
        update_lock->lightweight_updates_sync = &lightweight_updates_sync;

        LOG_TRACE(log, "Got lock for lightweight update in auto mode");
    }

    return update_lock;
}

QueryPipeline StorageMergeTree::updateLightweight(const MutationCommands & commands, ContextPtr query_context)
{
    /// Same ordering as `write`: capture the epoch before the admission gate so the patch sink's
    /// commit-time epoch check covers the whole window from admission (including the block number
    /// allocated below) to publish.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();
    stopDelayingMergesAfterStartup();
    auto context_copy = Context::createCopy(query_context);

    /// Unlike `StorageReplicatedMergeTree::updateLightweight`, the partitions of the scoped commands are
    /// not resolved here: a single global block number is allocated (not one per affected partition),
    /// and no pending mutation entry is persisted, so the partition expression is evaluated only once,
    /// by `MutationsInterpreter` while it produces the patch.
    PlainLightweightUpdateHolder update_holder;
    update_holder.update_lock = getLockForLightweightUpdate(commands, context_copy);
    update_holder.block_holder = allocateBlockNumber(CommittingBlock::Op::Update);

    auto all_partitions = getAllPartitionIds();
    auto partition_id_to_max_block = std::make_shared<PartitionIdToMaxBlock>();
    UInt64 block_number = update_holder.block_holder->block.number;

    size_t timeout_ms = saturatedMilliseconds(context_copy->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds()).count();
    waitForCommittingInsertsAndMutations(block_number, timeout_ms);
    auto metadata_snapshot_handle = getInMemoryMetadataPtr(context_copy, false);
    StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;
    assertNoUnfinishedClearOfBlockColumns(block_number, metadata_snapshot);

    /// Here the block number of the update is reserved in `committing_blocks`, but its patch part is not committed yet.
    FailPointInjection::pauseFailPoint(FailPoints::mt_lightweight_update_pause_after_block_allocation);

    for (const auto & partition_id : all_partitions)
    {
        if (!partition_id.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
            partition_id_to_max_block->emplace(partition_id, block_number);
    }

    context_copy->setPartitionIdToMaxBlock(getStorageID().uuid, std::move(partition_id_to_max_block));
    /// Updates currently don't work with parallel replicas.
    context_copy->setSetting("max_parallel_replicas", Field(1));

    /// A snapshot cached by `enable_shared_storage_snapshot_in_query` before the wait for committing
    /// inserts above (e.g. by the validation of `IN` operands in `InterpreterUpdateQuery`) would hide
    /// the parts committed during the wait from the update. See `StorageReplicatedMergeTree::updateLightweight`.
    discardSharedStorageSnapshot(context_copy);

    auto [pipeline, patch_metadata] = updateLightweightImpl(commands, context_copy);

    auto sink = std::make_shared<MergeTreeSinkPatch>(
        *this,
        std::move(patch_metadata),
        std::move(update_holder),
        context_copy,
        admission_epoch);

    chassert(!pipeline.completed());
    pipeline.complete(std::move(sink));
    return std::move(pipeline);
}

namespace
{

struct PartVersionWithName
{
    Int64 version;
    String name;
};

bool comparator(const PartVersionWithName & f, const PartVersionWithName & s)
{
    return f.version < s.version;
}

}

void StorageMergeTree::rememberUnfinishedRemovedMutation(UInt64 version)
{
    unfinished_removed_mutation_versions.insert(version);
    if (unfinished_removed_mutation_versions.size() > max_remembered_unfinished_removed_mutations)
        unfinished_removed_mutation_versions.erase(unfinished_removed_mutation_versions.begin());
}

void StorageMergeTree::assertNoUnfinishedClearOfBlockColumns(Int64 block_number, const StorageMetadataPtr & metadata_snapshot) const
{
    /// The patch of the update would store the values of `_block_number` and `_block_offset` of the parts the mutation has
    /// not rewritten yet, and it would be applied to the rewritten parts, which have other values: to other rows or to none.
    std::unique_lock lock(currently_processing_in_background_mutex);
    for (const auto & [version, entry] : current_mutations_by_version)
    {
        if (static_cast<Int64>(version) >= block_number)
            break;

        if (!std::ranges::any_of(*entry.commands, [&](const MutationCommand & command) { return command.isClearOfBlockColumns(*metadata_snapshot); }))
            continue;

        auto status = getIncompleteMutationsStatusUnlocked(version, lock, nullptr, /*from_another_mutation=*/ true);
        if (status && !status->is_done)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute a lightweight update, because mutation {} that clears columns `_block_number` and `_block_offset` "
                "is not finished. Wait until it finishes, or kill it", entry.file_name);
    }
}

std::optional<MergeTreeMutationStatus> StorageMergeTree::getIncompleteMutationsStatus(
    Int64 mutation_version, std::set<String> * mutation_ids, bool from_another_mutation) const
{
    std::unique_lock lock(currently_processing_in_background_mutex);
    return getIncompleteMutationsStatusUnlocked(mutation_version, lock, mutation_ids, from_another_mutation);
}

std::optional<MergeTreeMutationStatus> StorageMergeTree::getIncompleteMutationsStatusUnlocked(
    Int64 mutation_version, std::unique_lock<std::mutex> & /*lock*/, std::set<String> * mutation_ids, bool from_another_mutation) const
{
    auto current_mutation_it = current_mutations_by_version.find(mutation_version);
    if (current_mutation_it == current_mutations_by_version.end())
    {
        /// The entry of a finished mutation may be already removed by `clearOldMutations`
        /// (it is removed right away if `finished_mutations_to_keep` is zero).
        /// A later mutation that is finished and removed does not make a killed mutation finished.
        if (mutation_version > 0
            && static_cast<UInt64>(mutation_version) <= max_cleared_finished_mutation_version
            && !unfinished_removed_mutation_versions.contains(static_cast<UInt64>(mutation_version)))
            return MergeTreeMutationStatus{.is_done = true};

        /// Killed
        return {};
    }

    MergeTreeMutationStatus result{.is_done = false};

    const auto & mutation_entry = current_mutation_it->second;

    auto txn = tryGetTransactionForMutation(mutation_entry, log.load());
    /// There's no way a transaction may finish before a mutation that was started by the transaction.
    /// But sometimes we need to check status of an unrelated mutation, in this case we don't care about transactions.
    chassert(txn || mutation_entry.tid.isNonTransactional() || from_another_mutation);

    /// Check deadlock: if this mutation belongs to a transaction, check if there are
    /// intermediate mutations between it and an earlier mutation from the same transaction
    /// Scenario:
    /// 1. mutation_1 (txn 1)  is submitted
    /// 2. mutation_2 (no txn) is submitted - will wait for mutation_1 (txn 1) to commit or rollback
    /// 3. mutation_3 (txn 1)  is submitted - will wait for mutation_2 to finish: Deadlock!
    if (txn && !from_another_mutation)
    {
        /// Scan backwards to find the most recent mutation from the same transaction
        for (auto it = current_mutation_it; it != current_mutations_by_version.begin();)
        {
            --it;

            const auto & earlier_mutation = it->second;
            if (earlier_mutation.tid == mutation_entry.tid)
            {
                ++it;
                if (it != current_mutation_it)
                {
                    result.latest_failed_part = "";
                    result.latest_fail_reason = fmt::format(
                        "Deadlock detected: mutation {} in transaction {} depends on earlier mutation {} "
                        "from the same transaction with intermediate mutations in between. ",
                        mutation_entry.file_name, mutation_entry.tid, earlier_mutation.file_name);
                    result.latest_fail_error_code_name = ErrorCodes::getName(ErrorCodes::LOGICAL_ERROR);
                    result.latest_fail_time = time(nullptr);
                    return result;
                }

                break;
            }
        }
    }

    auto data_parts = getVisibleDataPartsVector(txn);
    for (const auto & data_part : data_parts)
    {
        Int64 data_version = data_part->info.getDataVersion();
        if (data_version < mutation_version)
        {
            if (!mutation_entry.latest_fail_reason.empty())
            {
                result.latest_failed_part = mutation_entry.latest_failed_part;
                result.latest_fail_reason = mutation_entry.latest_fail_reason;
                result.latest_fail_error_code_name = mutation_entry.latest_fail_error_code_name;
                result.latest_fail_time = mutation_entry.latest_fail_time;

                /// Fill all mutations which failed with the same error
                /// (we can execute several mutations together)
                if (mutation_ids)
                {
                    auto mutations_begin_it = current_mutations_by_version.upper_bound(data_version);

                    for (auto it = mutations_begin_it; it != current_mutations_by_version.end(); ++it)
                        /// All mutations with the same failure
                        if (it->second.latest_fail_reason == result.latest_fail_reason)
                            mutation_ids->insert(it->second.file_name);
                }
            }
            else if (txn && !from_another_mutation)
            {
                /// Part is locked by concurrent transaction, most likely it will never be mutated
                TIDHash part_locked = data_part->version->getRemovalTIDLockHash();
                if (part_locked && part_locked != mutation_entry.tid.getHash())
                {
                    result.latest_failed_part = data_part->name;
                    result.latest_fail_reason = fmt::format("Serialization error: part {} is locked by transaction {}", data_part->name, part_locked);
                    result.latest_fail_error_code_name = ErrorCodes::getName(ErrorCodes::PART_IS_LOCKED);
                    result.latest_fail_time = time(nullptr);
                }

                LOG_DEBUG(
                    log,
                    "Mutation {} of {} waits on part {} (data_version {} < {}), state {}, removal_tid {}, "
                    "lock hash {}, fail reason {}",
                    mutation_entry.file_name,
                    mutation_entry.tid,
                    data_part->name,
                    data_version,
                    mutation_version,
                    data_part->stateString(),
                    data_part->version->getInfo().removal_tid,
                    part_locked,
                    result.latest_fail_reason.empty() ? "none, still waiting" : result.latest_fail_reason);
            }

            return result;
        }
    }

    result.is_done = true;
    return result;
}

std::map<std::string, MutationCommands> StorageMergeTree::getUnfinishedMutationCommands() const
{
    std::lock_guard lock(currently_processing_in_background_mutex);
    if (current_mutations_by_version.empty())
        return {};

    std::vector<PartVersionWithName> part_versions_with_names;
    auto data_parts = getDataPartsVectorForInternalUsage();
    part_versions_with_names.reserve(data_parts.size());
    for (const auto & part : data_parts)
        part_versions_with_names.emplace_back(PartVersionWithName{part->info.getDataVersion(), part->name});
    std::sort(part_versions_with_names.begin(), part_versions_with_names.end(), comparator);

    std::map<std::string, MutationCommands> result;

    for (const auto & [mutation_version, entry] : current_mutations_by_version)
    {
        const PartVersionWithName needle{static_cast<Int64>(mutation_version), ""};
        auto versions_it = std::lower_bound(
            part_versions_with_names.begin(), part_versions_with_names.end(), needle, comparator);

        size_t parts_to_do = versions_it - part_versions_with_names.begin();
        if (parts_to_do > 0)
            result.emplace(entry.file_name, *entry.commands);
    }
    return result;
}

std::vector<MergeTreeMutationStatus> StorageMergeTree::getMutationsStatus() const
{
    std::lock_guard lock(currently_processing_in_background_mutex);

    std::vector<PartVersionWithName> part_versions_with_names;
    auto data_parts = getDataPartsVectorForInternalUsage();
    part_versions_with_names.reserve(data_parts.size());
    for (const auto & part : data_parts)
        part_versions_with_names.emplace_back(PartVersionWithName{part->info.getDataVersion(), part->name});
    std::sort(part_versions_with_names.begin(), part_versions_with_names.end(), comparator);

    std::vector<MergeTreeMutationStatus> result;
    for (const auto & kv : current_mutations_by_version)
    {
        Int64 mutation_version = kv.first;
        const MergeTreeMutationEntry & entry = kv.second;
        const PartVersionWithName needle{mutation_version, ""};
        auto versions_it = std::lower_bound(
            part_versions_with_names.begin(), part_versions_with_names.end(), needle, comparator);

        size_t parts_to_do = versions_it - part_versions_with_names.begin();
        Names parts_to_do_names;
        parts_to_do_names.reserve(parts_to_do);
        for (size_t i = 0; i < parts_to_do; ++i)
            parts_to_do_names.push_back(part_versions_with_names[i].name);

        std::map<String, Int64> block_numbers_map({{"", entry.block_number}});

        Names parts_in_progress_names;
        for (const auto &[part, future_version] : currently_mutating_part_future_versions)
        {
            if (part->info.getDataVersion() < mutation_version && future_version >= mutation_version)
                parts_in_progress_names.push_back(part->name);
        }

        std::map<String, String> parts_postpone_reasons_map;
        if (!parts_to_do_names.empty())
        {
            for (const auto &[part_name, postpone_reason] : current_parts_postpone_reasons)
            {
                if (part_name == PostponeReasons::ALL_PARTS_KEY)
                {
                    parts_postpone_reasons_map[part_name] = postpone_reason;
                    chassert(current_parts_postpone_reasons.size() == 1);
                }
                else
                {
                    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
                    if (part_info.getDataVersion() < mutation_version && !std::ranges::contains(parts_in_progress_names, part_name))
                        parts_postpone_reasons_map[part_name] = postpone_reason;
                }
            }
        }

        for (size_t command_index = 0; command_index < entry.commands->size(); ++command_index)
        {
            result.push_back(MergeTreeMutationStatus
            {
                entry.file_name,
                (*entry.commands)[command_index].ast_text,
                entry.create_time,
                entry.finish_time,
                block_numbers_map,
                parts_in_progress_names,
                parts_to_do_names,
                parts_postpone_reasons_map,
                /* is_done = */parts_to_do_names.empty(),
                entry.latest_failed_part,
                entry.latest_fail_time,
                entry.latest_fail_reason,
                entry.latest_fail_error_code_name,
                /* is_killed = */ false,
                entry.affected_rows_by_command[command_index],
            });
        }
    }

    return result;
}

CancellationCode StorageMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::killMutation");

    /// Capture the leadership epoch that admits this command BEFORE the admission gate (the same
    /// pattern as `write` and `prepareMutationEntry`): if it were sampled after the gate, a command
    /// admitted under one lease that survives a lose-and-reacquire window would inherit the new
    /// epoch without ever passing the new epoch's gate. Everything below — the transaction
    /// rollback, the cancellation of running part mutations and finally the removal of
    /// `mutation_*.txt` from shared storage — belongs to this epoch; if leadership is lost (and
    /// possibly reacquired) in between, the removal must not happen, see the fence before it.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();

    LOG_TRACE(log, "Killing mutation {}", mutation_id);
    UInt64 mutation_version = MergeTreeMutationEntry::tryParseFileName(mutation_id);
    if (!mutation_version)
        return CancellationCode::NotFound;

    /// A transaction past its commit point stamps this mutation's CSN in `afterCommit` through
    /// `setMutationCSN`, which needs the entry to still be registered.
    MergeTreeTransactionPtr txn;
    {
        std::lock_guard lock(currently_processing_in_background_mutex);
        auto it = current_mutations_by_version.find(mutation_version);
        if (it == current_mutations_by_version.end())
            return CancellationCode::NotFound;
        txn = tryGetTransactionForMutation(it->second, log.load());
    }

    bool claimed_transaction = false;
    if (txn && txn->getCSN() != Tx::RolledBackCSN)
    {
        /// Test-only: makes the CSN read above stale before the claim.
        FailPointInjection::pauseFailPoint(FailPoints::kill_mutation_pause_after_transaction_resolve);

        /// This CAS contends with the commit's on the same atomic, so exactly one of them wins.
        claimed_transaction = TransactionManager::claimRollbackFor(txn);

        if (!claimed_transaction && txn->getCSN() != Tx::RolledBackCSN)
        {
            /// The commit won. `beforeCommit` waits for all mutations of the transaction before its
            /// CAS, so there is nothing left to cancel and the entry must survive for `setMutationCSN`.
            LOG_TRACE(log, "Cannot kill mutation {}: transaction {} is already past its commit point", mutation_id, txn->tid);
            return CancellationCode::CancelCannotBeSent;
        }
    }

    std::optional<MergeTreeMutationEntry> to_kill;
    {
        /// A won claim is always followed by the rollback, also when the erase throws. It runs after
        /// the erase and the unlock, so the rollback's re-entrant `killMutation` has nothing to remove.
        SCOPE_EXIT({
            if (claimed_transaction)
            {
                LOG_TRACE(log, "Cancelling transaction {} which had started mutation {}", txn->tid, mutation_id);
                TransactionManager::instance().rollbackTransaction(txn, /* already_claimed */ true);
            }
        });

        std::lock_guard lock(currently_processing_in_background_mutex);

        /// The entries of the map belong to the current leadership epoch: an acquisition increments the epoch
        /// before its takeover reload (`loadMutations(true)`) runs, and the reload registers the entries under
        /// this mutex. So a command that was admitted in an earlier epoch must not take an entry out of the map.
        /// It would be an entry of the reload, possibly of another mutation, which a leader in between has
        /// accepted under the same name, and the leadership check below would then reject the command without
        /// putting the entry back (see `restoreKilledMutationEntry`), so the mutation would stay on the shared
        /// storage while its leader does not know about it.
        if (leader_election_ptr)
        {
            const UInt64 current_epoch = currentLeadershipEpoch();
            if (current_epoch != admission_epoch)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "Leadership epoch changed ({} -> {}) after KILL MUTATION was admitted; rejecting it before "
                    "the mutation {} is cancelled, because the mutation belongs to the new leadership epoch (leader_election)",
                    admission_epoch, current_epoch, mutation_id);
        }

        auto it = current_mutations_by_version.find(mutation_version);
        if (it != current_mutations_by_version.end())
        {
            if (!it->second.is_done)
            {
                /// Can throw (it allocates), so it runs before the counters change.
                rememberUnfinishedRemovedMutation(it->first);
                decrementMutationsCounters(mutation_counters, *it->second.commands);
            }

            to_kill.emplace(std::move(it->second));
            current_mutations_by_version.erase(it);
        }
    }

    mutation_backoff_policy.resetMutationFailures();

    /// A concurrent eraser may have taken the entry after our claim, which already cancelled it.
    if (!to_kill)
        return claimed_transaction ? CancellationCode::CancelSent : CancellationCode::NotFound;

    getContext()->getMergeList().cancelPartMutations(getStorageID(), {}, to_kill->block_number);
    /// Re-fence leadership immediately before deleting the mutation file on shared storage. The
    /// entry-level `assertNotReadonly` above can pass and the lease then be lost while we roll
    /// back the transaction / cancel running part mutations; without this re-check a stale leader
    /// would remove a `mutation_*.txt` that now belongs to another node's lease epoch. Freshness
    /// alone is not enough: a lease lost and reacquired in between looks writable again, but by
    /// then the entry belongs to the new epoch (the takeover reload may even have re-added it),
    /// so the check is against the epoch that admitted this command.
    try
    {
        /// The removal can reach the storage after the lease was lost, so the lease must record the version before
        /// it, see `recordMutationVersionInLease`. It does since the file was published, unless the lease is newer
        /// than the file.
        recordMutationVersionInLease(mutation_version, admission_epoch);
        assertNotReadonly();
        assertWritableLeaderAtEpoch(admission_epoch);
    }
    catch (...)
    {
        /// The shared `mutation_*.txt` stays where it is, so put the in-memory entry back to keep
        /// this node consistent with shared storage: the command had already removed it from
        /// `current_mutations_by_version` before the leadership check could reject it. This
        /// covers the freshness check too: if it rejects the command, the same unexpired lease
        /// can be renewed by the next heartbeat without a takeover reload, so nothing else would
        /// put the entry back.
        restoreKilledMutationEntry(mutation_version, std::move(*to_kill), admission_epoch);
        throw;
    }
    to_kill->removeFile();
    LOG_TRACE(log, "Cancelled part mutations and removed mutation file {}", mutation_id);
    {
        std::lock_guard lock(mutation_wait_mutex);
        mutation_wait_event.notify_all();
    }

    /// The removal can reach the storage after the lease of this node has expired and the next leader has listed
    /// the mutations of the table: that leader has the mutation and executes it, although the file is gone, and
    /// it does not list the mutations again while it leads. So the cancellation is reported only after a renewal
    /// of the lease that has started after the removal, as the acceptance of a mutation is
    /// (`confirmLeaseAfterMutationFilePublished`).
    confirmLeaseAfterKilledMutationFileRemoved(mutation_id, admission_epoch);

    /// Maybe there is another mutation that was blocked by the killed one. Try to execute it immediately.
    background_operations_assignee.trigger();

    return CancellationCode::CancelSent;
}

void StorageMergeTree::loadDeduplicationLog()
{
    auto settings = getSettings();
    if ((*settings)[MergeTreeSetting::non_replicated_deduplication_window] != 0 && format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deduplication for non-replicated MergeTree in old syntax is not supported");

    /// Sampled before the log is loaded: if the leadership changes during the load, the log is attributed
    /// to the older epoch, and the operations admitted in the newer one fail closed instead of using it.
    const UInt64 load_epoch = currentLeadershipEpoch();

    /// The log is one for the table. Under `leader_election` every node that leads the table has to find it on the
    /// same disk, and the first disk of the policy is not the same for all of them (see `chooseLeaseLocation`):
    /// a node that takes over with another order of the disks would start an empty log on another disk and insert
    /// the blocks that the log of the previous leader deduplicates. So it is kept on the disk of the lease.
    auto disk = leader_election_state ? leader_election_state->lease_disk : getDisks()[0];
    std::string path = pathToGenericString(fs::path(relative_data_path) / DEDUPLICATION_LOGS_DIR_NAME);

    /// Deduplication log only matters on INSERTs, so followers never need it. Under
    /// `leader_election`, `MergeTreeDeduplicationLog::load` rotates/drops shared log files,
    /// which a non-leader must not do — defer creation until the leadership-acquisition
    /// callback (which calls this again once the lease is held). Followers reach this with
    /// `mayMutateSharedStorage() == false` and leave `deduplication_log` null.
    if (!disk->isReadOnly() && mayMutateSharedStorage())
    {
        /// Under `leader_election`, let the log re-check lease freshness immediately before it
        /// rewrites shared state (rotation / dropping outdated logs) during `load`: the takeover
        /// reload runs on the heartbeat task and can outlast the lease, and the check at the top
        /// of this function covers only its beginning.
        std::function<bool()> may_write_shared_state;
        if ((*settings)[MergeTreeSetting::leader_election])
        {
            may_write_shared_state = [this] { return mayMutateSharedStorage(); };

            /// Defense in depth: the leadership-loss callback already discards the previous
            /// epoch's log object, but if one survived with an open writer, destroying it via
            /// the replacement below would finalize that writer and clobber a shared log file
            /// the previous epoch no longer owns (see the callback for details). A foreground
            /// operation of the previous epoch may still hold the object (see
            /// `getDeduplicationLog`); once discarded, its further updates throw.
            if (auto previous_deduplication_log = getDeduplicationLog())
                previous_deduplication_log->discard();
        }

        auto new_deduplication_log = std::make_shared<MergeTreeDeduplicationLog>(
            path, (*settings)[MergeTreeSetting::non_replicated_deduplication_window], format_version, disk,
            std::move(may_write_shared_state));
        /// Under `leader_election`, an error reading any log aborts the takeover (it is retried on the next
        /// heartbeat) instead of enabling writes with a partial deduplication history.
        new_deduplication_log->load(/* throw_on_broken_log = */ (*settings)[MergeTreeSetting::leader_election]);

        /// Reconcile the loaded log with the part set. An active *empty* part is a covering
        /// part: all data in its range was dropped (`DROP`/`DETACH`/`TRUNCATE`/`REPLACE
        /// PARTITION` retire partitions by publishing covering empty parts under
        /// `leader_election`). If the previous leader died — or its lease went stale — after
        /// committing the covering part but before appending the matching deduplication-log
        /// `DROP` records, the loaded map still holds block ids of the dropped data, and an
        /// `INSERT` retrying that data on this leader would be silently deduplicated even
        /// though the rows are gone. Dropping the covered entries here writes the missing
        /// records under the fresh lease (this runs on the takeover path, after the part
        /// refresh). For a range that was already reconciled the map holds no covered
        /// entries and nothing is written.
        ///
        /// The removal must be durable: otherwise the tombstone cleanup (`dropPartsSelectedByCleanup`) could remove the covering
        /// part while the `DROP` records are lost, and the next leader would load the surviving `ADD` records with nothing
        /// left to reconcile them against. A failure aborts the takeover, which is retried on the next heartbeat.
        ///
        /// The same holds for a block id whose part is not covered by any active part at all: its data is gone. A former
        /// leader may publish a log after it has lost the lease (the upload was in flight), with `ADD` records that the
        /// leaders after it have never loaded, so they have not written `DROP` records when they removed the data, and
        /// the covering empty part may have been removed too. Such a record must not deduplicate a retry of the insert.
        ///
        /// An active empty part is not always a covering part, though: a mutation that deletes all the rows of a part
        /// (`ALTER TABLE ... DELETE`, or a TTL) produces one too, which is kept with `remove_empty_parts = 0`. Such data was
        /// not dropped, and an ordinary `MergeTree` keeps its block ids, so a retry of the insert is still deduplicated
        /// within the window. The logged part may have been merged with other parts before the mutation, so the empty
        /// part is kept as a result of a mutation when its mutation version is newer than the data of the logged part:
        /// the data of the logged part went through a mutation, which an ordinary `MergeTree` does not count as a drop.
        /// A covering part of `DROP`/`DETACH`/`TRUNCATE`/`REPLACE PARTITION` keeps the mutation version of the part it
        /// covers, with the level increased by one, so it is not kept unless that part was mutated. In that case the
        /// covering part is still recognized while the part it covers is present as an outdated part with rows: it has
        /// the same block range and mutation version and the level below by one, which a result of a mutation never has
        /// (a mutation keeps the level and increases the mutation version). A merge of a single part has this shape too:
        /// `OPTIMIZE ... FINAL` after a delete-to-empty mutation makes an empty part from an empty one. So a covered part
        /// without rows is not taken for a drop (a merge that removes every row of a part with rows by TTL still is).
        /// An empty part is kept as well when it is a merge of the outdated parts inside its range, which are still
        /// present: a `SummingMergeTree`, `CollapsingMergeTree` or TTL merge can remove all the rows of several parts.
        /// The block ids
        /// of a drop not recorded in the log because of a lost leadership are kept, as they were before this
        /// reconciliation existed, only when the covered part was mutated and has already been removed, or was empty.
        if ((*settings)[MergeTreeSetting::leader_election])
        {
            std::unordered_map<String, std::vector<DataPartPtr>> active_parts_by_partition;
            for (const auto & part : getDataPartsVectorForInternalUsage())
                active_parts_by_partition[part->info.getPartitionId()].push_back(part);

            /// Only the outdated parts with rows: a part that covers an empty one with the level above by one is also
            /// what a merge of that single empty part produces (`OPTIMIZE ... FINAL` after a delete-to-empty mutation).
            SetWithMemoryTracking<MergeTreePartInfo> non_empty_outdated_part_infos;
            std::unordered_map<String, VectorWithMemoryTracking<MergeTreePartInfo>> outdated_part_infos_by_partition;
            for (const auto & part : getDataPartsVectorForInternalUsage({DataPartState::Outdated}))
            {
                if (part->rows_count != 0)
                    non_empty_outdated_part_infos.insert(part->info);
                outdated_part_infos_by_partition[part->info.getPartitionId()].push_back(part->info);
            }

            /// Whether the empty part is the result of a merge of the outdated parts that it covers, for example of a
            /// `SummingMergeTree` merge that cancelled all rows. The sources of a merge are the outermost outdated parts
            /// inside its range, if they are still present: together they span the same block range, and the merge has
            /// the level above the highest of them by one and their highest mutation version. A covering part of a drop
            /// has the level above by one of the single part that it covers, so it has this shape only with that part,
            /// which `is_covering_part_of_non_empty_outdated_part` recognizes, or with the sources of a merge that
            /// produced that part when the part itself is already removed: then its level is above theirs by two.
            /// When the covered part was a result of a mutation of a part with the same range, the level is the same,
            /// but the mutation version is newer than that of the sources. A merge that applied patch parts has a newer
            /// mutation version too, and is not recognized here; it is kept by the mutation version below.
            auto is_merge_of_outdated_parts = [&](const MergeTreePartInfo & info)
            {
                auto it = outdated_part_infos_by_partition.find(info.getPartitionId());
                if (it == outdated_part_infos_by_partition.end())
                    return false;

                VectorWithMemoryTracking<const MergeTreePartInfo *> covered;
                for (const auto & outdated : it->second)
                    if (outdated != info && info.contains(outdated))
                        covered.push_back(&outdated);

                bool found = false;
                Int64 min_block = 0;
                Int64 max_block = 0;
                UInt32 max_level = 0;
                Int64 max_mutation = 0;
                for (const auto * source : covered)
                {
                    bool outermost = std::ranges::none_of(covered, [&](const MergeTreePartInfo * other)
                    {
                        return *other != *source && other->contains(*source);
                    });
                    if (!outermost)
                        continue;

                    if (!found)
                    {
                        min_block = source->min_block;
                        max_block = source->max_block;
                        max_level = source->level;
                        max_mutation = source->mutation;
                        found = true;
                    }
                    else
                    {
                        min_block = std::min(min_block, source->min_block);
                        max_block = std::max(max_block, source->max_block);
                        max_level = std::max(max_level, source->level);
                        max_mutation = std::max(max_mutation, source->mutation);
                    }
                }

                return found && min_block == info.min_block && max_block == info.max_block
                    && max_level + 1 == info.level && max_mutation == info.mutation;
            };

            auto is_covering_part_of_non_empty_outdated_part = [&](const MergeTreePartInfo & info)
            {
                if (info.level == 0)
                    return false;
                MergeTreePartInfo covered = info;
                covered.level -= 1;
                return non_empty_outdated_part_infos.contains(covered);
            };

            for (const auto & logged_part : new_deduplication_log->getPartInfos())
            {
                bool keep = false;
                if (auto it = active_parts_by_partition.find(logged_part.getPartitionId()); it != active_parts_by_partition.end())
                {
                    keep = std::ranges::any_of(it->second, [&](const DataPartPtr & part)
                    {
                        if (!part->info.contains(logged_part))
                            return false;
                        if (part->rows_count != 0)
                            return true;
                        if (is_covering_part_of_non_empty_outdated_part(part->info))
                            return false;
                        return is_merge_of_outdated_parts(part->info) || part->info.mutation > logged_part.getDataVersion();
                    });
                }

                if (!keep)
                {
                    LOG_INFO(log, "Removing the block ids of part {} from the deduplication log: its data was dropped, "
                        "or no active part covers it (leader_election)", logged_part.getPartNameForLogs());
                    new_deduplication_log->dropPart(logged_part, /*sync_to_disk=*/ true, /*include_covered_parts=*/ false);
                }
            }
        }

        /// An INSERT whose transaction was unresolved at shutdown keeps its entries, and the part loads rolled back
        /// if the transaction never committed.
        for (const auto & part : getDataPartsVectorForInternalUsage({DataPartState::Outdated}))
            if (part->version->getInfo().creation_csn == Tx::RolledBackCSN)
                dropDeduplicationOfRolledBackPartFromLog(*new_deduplication_log, *part, /*sync_to_disk=*/ true);

        if (!leader_election_state)
        {
            /// The only load of the log: the constructor, before the table is visible to another thread.
            deduplication_log = std::move(new_deduplication_log);
            return;
        }

        std::lock_guard lock(leader_election_state->deduplication_log_mutex);
        deduplication_log = std::move(new_deduplication_log);
        leader_election_state->deduplication_log_epoch = load_epoch;
    }
}

std::pair<std::shared_ptr<MergeTreeDeduplicationLog>, UInt64> StorageMergeTree::getDeduplicationLogAndEpoch() const
{
    /// Without `leader_election` the pointer does not change after the constructor.
    if (!leader_election_state)
        return {deduplication_log, 0};

    std::lock_guard lock(leader_election_state->deduplication_log_mutex);
    return {deduplication_log, leader_election_state->deduplication_log_epoch};
}

std::shared_ptr<MergeTreeDeduplicationLog> StorageMergeTree::getDeduplicationLog() const
{
    return getDeduplicationLogAndEpoch().first;
}

void StorageMergeTree::dropDeduplicationLogParts(const DataPartsVector & parts, UInt64 admission_epoch)
{
    /// Keep the log object captured for the whole operation, including the error recovery below:
    /// a leadership reacquisition can replace `deduplication_log` concurrently.
    const auto [current_deduplication_log, current_deduplication_log_epoch] = getDeduplicationLogAndEpoch();
    if (!current_deduplication_log)
        return;

    /// The log of the admission epoch is discarded when that epoch loses the leadership, so `dropPart` below
    /// throws for it. A log of another epoch must not be touched at all: after a takeover the new leader may
    /// have removed the retired parts and reused their names for new data, and dropping the block ids by part
    /// info would retire the block ids of that new data, so a retry of an acknowledged `INSERT` would create
    /// duplicates. The covering parts committed in the admission epoch were already reconciled with the newer
    /// log when it was loaded (see `loadDeduplicationLog`), so nothing is lost by failing here.
    if (leader_election_ptr && current_deduplication_log_epoch != admission_epoch)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Leadership epoch changed ({} -> {}) before the deduplication log was updated for the retired parts; "
            "leaving the log of the new epoch unchanged (leader_election)",
            admission_epoch, current_deduplication_log_epoch);

    /// Under `leader_election` the removal must be durable, not only applied in memory: `dropPart` without `sync_to_disk`
    /// does not report a `DROP` record lost by a failed flush of the shared log (see `records_may_be_lost`), and the
    /// tombstone cleanup could then remove the covering part, leaving the surviving `ADD` records with nothing to be
    /// reconciled against on the next takeover. A failure goes to the recovery below.
    try
    {
        for (const auto & part : parts)
            current_deduplication_log->dropPart(part->info, /*sync_to_disk=*/ leader_election_ptr != nullptr);
    }
    catch (...)
    {
        /// The covering empty parts are already committed at every caller below. A failed
        /// `dropPart` may have removed only a prefix of the corresponding block ids from the
        /// in-memory map, so continuing to accept writes can silently deduplicate a retry of
        /// data that was just retired. Discard the writer and fence all writes until a later
        /// election epoch reloads and reconciles the log from the committed empty parts.
        if (leader_election_ptr)
        {
            current_deduplication_log->discard();
            leader_election_ptr->relinquishLeadership();
        }
        throw;
    }
}

std::optional<MergeTreeMutationEntry> StorageMergeTree::loadMutationEntry(const DiskPtr & disk, const String & file_name) const
{
    try
    {
        return std::make_optional<MergeTreeMutationEntry>(disk, relative_data_path, file_name);
    }
    catch (const std::exception & e)
    {
        /// A readonly table over the directory of a live table (`table_disk` on a shared `plain_rewritable` endpoint)
        /// does not own the entries: the owner removes one at any moment (`KILL MUTATION`, `clearOldMutations`), also
        /// between the listing and this read (on Azure the read throws the SDK's own exception, not an `Exception`).
        /// The table cannot load without the entry - a part below its version would miss the commands - so the load
        /// waits until the reloaded metadata of the disk no longer lists the entry and fails with the reason instead
        /// of a missing object.
        /// Convert the error only when the probe proves that the metadata still lists the entry, but its object is
        /// gone. If the probe itself fails, the original read failure is the more useful one.
        /// The same holds for a `leader_election` table that does not hold the lease (a follower, or a node that
        /// has not acquired it yet): its disk is writable, but the leader owns the entries and removes them at any
        /// moment. Only a writer that owns the directory treats a vanished entry as an error outright.
        const bool owns_entries = !disk->isReadOnly() && mayMutateSharedStorage();
        if (owns_entries)
            throw;

        FailPointInjection::pauseFailPoint(FailPoints::storage_merge_tree_load_mutations_pause_after_failed_read);

        const String path = pathToGenericString(fs::path(relative_data_path) / file_name);
        bool object_exists = true;
        try
        {
            object_exists = disk->checkUniqueId(disk->getUniqueId(path));
        }
        catch (...)
        {
            /// Another table on the same disk may have reloaded its metadata since the read, which then no longer lists the entry.
            object_exists = getCurrentExceptionCode() != ErrorCodes::FILE_DOESNT_EXIST;
            if (object_exists)
                tryLogCurrentException(log, fmt::format("While checking whether the mutation entry {} still exists", file_name));
        }

        if (object_exists)
            throw;

        if (!disk->isReadOnly())
        {
            /// A follower does not apply the mutation itself, and the leader removed the entry because the mutation
            /// was killed or finished. The takeover reload (`loadMutations(true)`) rescans the entries under the
            /// lease, so skipping the entry here does not lose a mutation the new leader has to run.
            LOG_INFO(log, "The mutation entry {} was removed by the leader while this follower was loading it, skipping it", file_name);
            return std::nullopt;
        }

        /// The owner rewrites the metadata that the disk loads some time after a change (`metadata_snapshot_write_delay_ms`),
        /// so wait until the reloaded metadata no longer lists the entry: a new construction of the table then loads a newer state.
        static constexpr UInt64 max_wait_ms = 30000;
        bool still_listed = true;
        Stopwatch watch;
        for (size_t backoff_ms = 100;; backoff_ms = std::min<size_t>(backoff_ms * 2, 1000))
        {
            try
            {
                disk->refresh(/*not_sooner_than_milliseconds=*/ 0);
                still_listed = disk->existsFile(path);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("While reloading the metadata of the disk {}", backQuoteIfNeed(disk->getName())));
            }
            if (!still_listed || watch.elapsedMilliseconds() >= max_wait_ms)
                break;
            std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
        }

        if (still_listed)
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "The mutation entry {} of the readonly table {} was removed by the table that owns the directory while this "
                "table was loading it, and the metadata of the disk {} still lists it after {} ms. The read failed with: {}",
                file_name, getStorageID().getNameForLogs(), backQuoteIfNeed(disk->getName()), watch.elapsedMilliseconds(), e.what());

        throw Exception(
            ErrorCodes::FILE_DOESNT_EXIST,
            "The mutation entry {} of the readonly table {} was removed by the table that owns the directory while this "
            "table was loading it. The read failed with: {}",
            file_name, getStorageID().getNameForLogs(), e.what());
    }
}

void StorageMergeTree::loadMutations(bool reloading)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::loadMutations");

    std::unique_lock<std::mutex> lock;
    if (reloading)
    {
        /// The leadership-takeover reload runs on a live, published table:
        /// `current_mutations_by_version` and `mutation_counters` are concurrently read (and
        /// written) under `currently_processing_in_background_mutex` by `system.mutations`,
        /// `waitForMutation`, mutation snapshots, and merge/mutation selection, so the reload
        /// must update them under the same mutex.
        lock = std::unique_lock(currently_processing_in_background_mutex);
    }
    else
    {
        /// The constructor path is called before this storage is published to any database, so
        /// no other thread holds a reference and the lock is unnecessary. Avoiding it also
        /// breaks a TSan lock-order edge between `DatabaseAtomic::mutex` (held during lazy
        /// table construction via `tryCreateSymlink`) and
        /// `currently_processing_in_background_mutex`. See STID 3367-4813.
        chassert(current_mutations_by_version.empty());
    }

    /// Under `leader_election` a follower (or a node that has not yet acquired the lease) must
    /// not delete or rewrite files on shared storage; it still loads the mutation state into
    /// memory so reads observe the correct mutated view. The leadership-acquisition callback
    /// calls this again with `reloading = true` once the lease is held, which both performs the
    /// deferred file maintenance and picks up entries the previous leader created meanwhile.
    /// `mayMutateSharedStorage` is re-evaluated immediately before EVERY shared write/delete
    /// below (it is a couple of atomic loads) rather than hoisted: the takeover reload runs on
    /// the heartbeat task, which cannot renew the lease meanwhile, so the lease can expire
    /// mid-reload and the remaining shared writes must then fail closed.

    /// On a takeover reload the scan below must be reconciling, not merely additive: an entry
    /// this node loaded as a follower may have been killed (or cleaned up as finished) by the
    /// previous leader, so its `mutation_*.txt` is gone from shared storage while the stale
    /// in-memory entry would keep feeding `selectPartsToMutate` after failover. Collect the
    /// versions actually present on disk and prune the rest after the scan.
    std::unordered_set<UInt64> mutation_versions_on_disk;
    bool pruned = false;

    for (const auto & disk : getDisks())
    {
        /// The names are taken before any file is touched: repairing a record rewrites
        /// `mutation_N.txt` through a temporary file, and a directory iterator gives no
        /// guarantee about entries that change under it. `iterateDirectory`, not `listFiles`:
        /// it is empty, not an error, on a broken disk or a disk without this table's directory.
        std::vector<String> names;
        for (auto it = disk->iterateDirectory(relative_data_path); it->isValid(); it->next())
            names.push_back(it->name());
        for (const auto & name : names)
        {
            const String path = pathToGenericString(fs::path(relative_data_path) / name);
            if (startsWith(name, "mutation_"))
            {
                FailPointInjection::pauseFailPoint(FailPoints::storage_merge_tree_load_mutations_pause_before_read);

                auto loaded_entry = loadMutationEntry(disk, name);
                if (!loaded_entry)
                    continue;
                MergeTreeMutationEntry entry = std::move(*loaded_entry);
                UInt64 block_number = entry.block_number;

                if (reloading)
                    mutation_versions_on_disk.insert(block_number);

                /// On a leadership-takeover reload, entries created by the previous leader while
                /// this node was a follower are already in memory. Don't re-emplace or re-count
                /// them (avoids the "already exists" bug check and double counting), but DO
                /// reconcile their transaction state: a follower that saw the mutation file before
                /// the old leader appended `csn:` left the in-memory CSN unresolved (it could not
                /// write the file). Now that we are the leader, resolve it so `selectPartsToMutate`
                /// does not hit an `UnknownCSN` logical error for a committed mutation. Prefer the
                /// `csn:` the old leader has meanwhile persisted in the file (just parsed into
                /// `entry`): the transaction log entry may already be garbage-collected, so
                /// `TransactionManager::getCSN` alone cannot be relied upon.
                if (reloading)
                {
                    auto existing = current_mutations_by_version.find(block_number);
                    if (existing != current_mutations_by_version.end() && isSameMutation(existing->second, entry))
                    {
                        auto & loaded = existing->second;
                        if (!loaded.tid.isNonTransactional() && !loaded.csn)
                        {
                            if (entry.csn)
                                loaded.csn = entry.csn;
                            else if (mayMutateSharedStorage())
                            {
                                if (auto csn = TransactionManager::getCSN(loaded.tid))
                                    loaded.writeCSN(csn, (*getSettings())[MergeTreeSetting::fsync_part_directory]);
                            }
                        }
                        continue;
                    }

                    if (existing != current_mutations_by_version.end())
                    {
                        /// The file is another mutation than the one that this node has loaded under this version:
                        /// the table was emptied, a leader started and counted the block numbers from the beginning
                        /// (as it does with the names of the parts), and this version was given to a new mutation.
                        /// The mutation in memory does not exist anymore, and its commands must not run instead of
                        /// the ones in the file: the leader has accepted the mutation of the file, and the parts
                        /// that it has to change would get its version without its changes. So the entry is loaded
                        /// from the file, like an entry that this node has not seen.
                        LOG_INFO(log, "Mutation {} on shared storage is not the mutation that was loaded under this version before "
                            "(the version was reused after the table was emptied); replacing its in-memory entry", name);
                        if (!existing->second.is_done)
                            decrementMutationsCounters(mutation_counters, *existing->second.commands);
                        current_mutations_by_version.erase(existing);
                        pruned = true;
                    }
                }

                /** Only the command text is persisted with the entry, so resolve the partition ids of the
                  * scoped commands again here - once, and not while a storage snapshot is built. An entry
                  * created by this version names its partitions as `ID '...'` already, so this reads back
                  * exactly the partitions resolved at creation and evaluates nothing. An older entry may
                  * still carry a partition expression; it is left unresolved, because the table is not
                  * attached yet and the expression may refer to it.
                  */
                resolvePartitionIdsOfScopedCommands(*entry.commands, getContext(), /* only_pinned = */ true);

                LOG_DEBUG(log, "Loading mutation: {} entry, commands size: {}", name, entry.commands->size());

                if (!entry.tid.isNonTransactional() && !entry.csn)
                {
                    if (auto csn = TransactionManager::getCSN(entry.tid))
                    {
                        /// Transaction is committed => mutation is finished, but let's load it anyway (so it will be shown in system.mutations)
                        if (mayMutateSharedStorage())
                            entry.writeCSN(csn, (*getSettings())[MergeTreeSetting::fsync_part_directory]);
                    }
                    else
                    {
                        /// Transaction is not committed. The TID may be outdated if the transaction log entry
                        /// was garbage-collected (e.g. after upgrade from a version that advanced tail_ptr).
                        /// In either case the mutation was not committed and should be removed (by the leader).
                        LOG_DEBUG(log, "Mutation entry {} was created by transaction {}, but it was not committed. Removing mutation entry",
                                  name, entry.tid);
                        if (mayMutateSharedStorage())
                            disk->removeFile(path);
                        continue;
                    }
                }

                auto [entry_it, inserted] = current_mutations_by_version.try_emplace(block_number, std::move(entry));
                if (!inserted)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Mutation {} already exists, it's a bug", block_number);

                incrementMutationsCounters(mutation_counters, *entry_it->second.commands);
            }
            else if (startsWith(name, "tmp_mutation_") && !disk->isReadOnly())
            {
                /// A record repaired earlier in this pass may have consumed its temporary file.
                /// A readonly disk does not own the temporary file: it may be the entry the owner is committing now.
                if (mayMutateSharedStorage())
                    disk->removeFileIfExists(path);
            }
        }
    }

    if (reloading)
    {
        /// Prune in-memory entries whose file is no longer on shared storage: the previous
        /// leader killed the mutation (or removed a finished one via `clearOldMutations`)
        /// while this node was a follower and could not observe the deletion. Without this,
        /// the new leader would resurrect a killed mutation from stale in-memory state.
        /// Background mutations are still gated at this point (writes are enabled only after
        /// the takeover completes), so no pruned entry can be mid-execution on this node.
        for (auto it = current_mutations_by_version.begin(); it != current_mutations_by_version.end();)
        {
            if (!mutation_versions_on_disk.contains(it->first))
            {
                LOG_INFO(log, "Mutation {} is no longer present on shared storage "
                    "(killed or cleaned up by the previous leader); removing its in-memory entry", it->second.file_name);
                if (!it->second.is_done)
                    decrementMutationsCounters(mutation_counters, *it->second.commands);
                it = current_mutations_by_version.erase(it);
                pruned = true;
            }
            else
                ++it;
        }
    }

    if (!current_mutations_by_version.empty())
    {
        increment.value = std::max(increment.value.load(), current_mutations_by_version.rbegin()->first);

        /// For a lease that does not record the versions of these files: the next write of the lease does, see
        /// `recordMutationVersionInLease`.
        if (leader_election_ptr)
            leader_election_ptr->announceMutationVersion(current_mutations_by_version.rbegin()->first);
    }

    /// Mutations that were completed before the table was loaded are marked as done,
    /// but their actual completion time is unknown, so `finish_time` is left zero.
    markFinishedMutations();

    if (pruned)
    {
        /// Wake up `waitForMutation` waiters so they observe the entry's disappearance
        /// (the same way `killMutation` notifies them after removing an entry). Release
        /// `currently_processing_in_background_mutex` first: a waiter holds `mutation_wait_mutex`
        /// while its predicate takes `currently_processing_in_background_mutex`
        /// (`getIncompleteMutationsStatus`), so taking them in the opposite order deadlocks.
        if (lock.owns_lock())
            lock.unlock();
        std::lock_guard wait_lock(mutation_wait_mutex);
        mutation_wait_event.notify_all();
    }
}

std::expected<MergeMutateSelectedEntryPtr, SelectMergeFailure> StorageMergeTree::selectPartsToMerge(
    StorageMetadataPtr & metadata_snapshot,
    bool aggressive,
    const String & partition_id,
    bool final,
    const StorageMetadataPtr & deduplicate_metadata_snapshot,
    TableLockHolder & /* table_lock_holder */,
    std::unique_lock<std::mutex> & lock,
    const MergeTreeTransactionPtr & txn,
    bool optimize_skip_merged_partitions,
    const std::function<void()> & on_wait_for_running_merges)
{
    /// Sample the leadership epoch before selecting the source parts and carry it with the
    /// selected entry: the merge task publishes only if the epoch is still the same, so a
    /// selection that outlives a leadership loss and reacquire is rejected. See `MergeMutateSelectedEntry::leadership_epoch`.
    const UInt64 leadership_epoch = currentLeadershipEpoch();

    /// TODO(unique-key): support TTL; see `MergeTreeData::checkProperties`.
    if (metadata_snapshot->hasUniqueKey() && metadata_snapshot->hasAnyTTL())
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("Merges are disabled for UNIQUE KEY tables with TTL"),
        });

    auto merge_predicate = std::make_shared<MergeTreeMergePredicate>(*this, txn, lock);
    auto parts_collector = std::make_shared<MergeTreePartsCollector>(*this, txn, merge_predicate);

    const auto is_background_memory_usage_ok = []() -> std::expected<void, PreformattedMessage>
    {
        if (canEnqueueBackgroundTask())
            return {};

        ProfileEvents::increment(ProfileEvents::MergesRejectedByMemoryLimit);
        return std::unexpected(PreformattedMessage::create("Current background tasks memory usage ({}) is more than the limit ({})",
                formatReadableSizeWithBinarySuffix(background_memory_tracker.get()),
                formatReadableSizeWithBinarySuffix(background_memory_tracker.getSoftLimit())));
    };

    const auto construct_future_part = [&](MergeSelectorChoices choices) -> std::expected<FutureMergedMutatedPartPtr, SelectMergeFailure>
    {
        chassert(choices.size() == 1);
        MergeSelectorChoice choice = std::move(choices[0]);

        auto constructed_part = [&]()
        {
            if (txn != nullptr)
                return constructFuturePart(*this, choice, {MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});

            return constructFuturePart(*this, choice, {MergeTreeDataPartState::Active});
        }();

        if (!constructed_part)
        {
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("Can't construct future part from source parts ({}). Probably there was a drop part/partition user query.", constructed_part.error().text),
            });
        }

        auto future_part = std::move(*constructed_part);

        /// The mutation version of a patch part is the maximum data version its index covers, not a
        /// position in the mutation queue, so it cannot carry this. Patch parts store the updated
        /// values of a single `UPDATE` and are never rewritten by a metadata mutation anyway.
        if (!future_part->isResultPatch())
        {
            /// `lock` is `currently_processing_in_background_mutex`, the same one `alter` publishes
            /// the new metadata and registers the rename mutation under, so the mutations read here
            /// match the `metadata_snapshot` this merge writes its result with.
            auto mutation_version = getMutationVersionForMergedPart(
                future_part->part_info.getDataVersion(), future_part->part_info.getPartitionId(), lock);

            if (!mutation_version)
                return std::unexpected(SelectMergeFailure{
                    .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                    .explanation = PreformattedMessage::create(
                        "Merging {} would materialize a pending RENAME COLUMN that the result part cannot record, "
                        "because an earlier pending mutation is not materialized by the merge", future_part->name),
                });

            if (*mutation_version > future_part->part_info.getDataVersion())
                future_part->raiseMutationVersion(*mutation_version);
        }

        if ((*getSettings())[MergeTreeSetting::assign_part_uuids])
            future_part->uuid = UUIDHelpers::generateV4();

        return future_part;
    };

    const auto construct_merge_select_entry = [&](FutureMergedMutatedPartPtr future_part) -> std::expected<MergeMutateSelectedEntryPtr, SelectMergeFailure>
    {
        /// Account TTL merge here to avoid exceeding the max_number_of_merges_with_ttl_in_pool limit.
        /// The slot is handed over to the selected entry below, so it is given back when that entry
        /// dies - on this path if anything throws before the hand-over, later on whether the merge
        /// ran, was cancelled, or was dropped before it ever started.
        MergeList::TTLMergeSlot ttl_merge_slot;
        if (isTTLMergeType(future_part->merge_type))
            ttl_merge_slot = MergeList::TTLMergeSlot(getContext()->getMergeList());

        /// Test hook: a selected merge that fails before it starts, as when the parts cannot be
        /// tagged or the disk space for the result cannot be reserved.
        fiu_do_on(FailPoints::mt_fail_selected_merge_before_start_once,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint mt_fail_selected_merge_before_start_once is triggered");
        });

        uint64_t needed_disk_space = CompactionStatistics::estimateNeededDiskSpaceForMerge(future_part->parts, true);
        auto tagger = std::make_unique<CurrentlyMergingPartsTagger>(future_part, needed_disk_space, *this, metadata_snapshot, false);

        auto entry = std::make_shared<MergeMutateSelectedEntry>(future_part, std::move(tagger), std::make_shared<MutationCommands>());
        entry->ttl_merge_slot = std::move(ttl_merge_slot);
        entry->leadership_epoch = leadership_epoch;
        return entry;
    };

    const auto check_structure_for_deduplicate = [&](FutureMergedMutatedPartPtr future_part) -> std::expected<FutureMergedMutatedPartPtr, SelectMergeFailure>
    {
        if (deduplicate_metadata_snapshot && metadata_snapshot != deduplicate_metadata_snapshot
            && (metadata_snapshot->getColumns() != deduplicate_metadata_snapshot->getColumns()
                || metadata_snapshot->getProjections() != deduplicate_metadata_snapshot->getProjections()))
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("The table columns or projections changed while OPTIMIZE with DEDUPLICATE was running"),
            });

        return future_part;
    };

    const auto select_without_hint = [&]() -> std::expected<MergeMutateSelectedEntryPtr, SelectMergeFailure>
    {
        if (auto check_memory_result = is_background_memory_usage_ok(); !check_memory_result.has_value())
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = std::move(check_memory_result.error()),
            });

        UInt64 max_source_parts_bytes_for_merge = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);
        UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(*this);
        size_t max_parts_to_merge_for_memory = CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(*this);
        bool merge_with_ttl_allowed = getTotalMergesWithTTLInMergeList() < (*getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool];

        /// TTL requirements is much more strict than for regular merge, so
        /// if regular not possible, than merge with ttl is also not possible.
        if (max_source_parts_bytes_for_merge == 0)
        {
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("Current value of max_source_parts_bytes is zero"),
            });
        }

        auto select_result = merger_mutator.selectPartsToMerge(
            parts_collector,
            merge_predicate,
            MergeSelectorApplier(
                /*merge_constraints=*/{{max_source_parts_bytes_for_merge, max_result_part_rows, max_parts_to_merge_for_memory}},
                /*merge_with_ttl_allowed=*/merge_with_ttl_allowed,
                /*aggressive=*/aggressive,
                /*range_filter_=*/nullptr,
                /*storage_id_=*/getStorageID()
            ),
            /*partitions_hint=*/std::nullopt);

        if (!select_result.has_value())
            return std::unexpected(std::move(select_result.error()));

        /// Selecting a TTL merge has already postponed the next TTL merge of its partition by
        /// `merge_with_ttl_timeout` / `merge_with_recompression_ttl_timeout`. That postponement is
        /// for a merge that runs: if the selected merge dies below - the future part cannot be
        /// constructed, or the parts cannot be tagged and the disk space reserved - no TTL merge
        /// starts, so give the postponement back. The map is shared with background selection, and a
        /// partially expired single part has no regular merge to fall back to, so a leaked
        /// postponement would defer its TTL rewrite for the whole timeout. The slot discard in `merge`
        /// does the same for a selection it gives up. `lock` protects `merger_mutator`'s TTL times.
        chassert(select_result->size() == 1);
        const MergeType selected_merge_type = select_result->front().merge_type;
        const String selected_partition_id = select_result->front().range.front().info.getPartitionId();
        const auto rollback_ttl_merge_time = [&]
        {
            if (isTTLMergeType(selected_merge_type))
                merger_mutator.rollbackTTLMergeTime(selected_partition_id, selected_merge_type);
        };

        try
        {
            auto entry = construct_future_part(std::move(*select_result)).and_then(check_structure_for_deduplicate).and_then(construct_merge_select_entry);
            if (!entry.has_value())
                rollback_ttl_merge_time();
            return entry;
        }
        catch (...)
        {
            rollback_ttl_merge_time();
            throw;
        }
    };

    const auto select_in_partition = [&]() -> std::expected<FutureMergedMutatedPartPtr, SelectMergeFailure>
    {
        /// Nothing wakes the waits below when the query is cancelled, so they check its status between slices and when they end.
        QueryStatusPtr query_status;
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_status = query_context->getProcessListElementSafe();
        const auto check_query_status = [&]
        {
            if (query_status)
                query_status->checkTimeLimit(OverflowMode::THROW);
        };

        while (true)
        {
            auto timeout = saturatedMilliseconds((*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations].totalMilliseconds());
            auto timeout_ms = timeout.count();

            if (auto memory_check = is_background_memory_usage_ok(); !memory_check.has_value())
            {
                constexpr auto poll_interval = std::chrono::seconds(1);
                Int64 attempts = timeout / poll_interval;
                bool ok = false;
                for (Int64 i = 0; i < attempts; ++i)
                {
                    check_query_status();
                    std::this_thread::sleep_for(poll_interval);
                    if (memory_check = is_background_memory_usage_ok(); memory_check.has_value())
                    {
                        ok = true;
                        break;
                    }
                }
                check_query_status();
                if (!ok)
                    return std::unexpected(SelectMergeFailure{
                        .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                        .explanation = std::move(memory_check.error()),
                    });
            }

            auto select_result = merger_mutator.selectAllPartsToMergeWithinPartition(
                metadata_snapshot,
                parts_collector,
                merge_predicate,
                partition_id,
                final,
                optimize_skip_merged_partitions);

            if (!select_result.has_value())
            {
                /// If final, wait for currently running merges to finish and retry. A merge frees
                /// both its source parts (unblocking a part conflict in this partition) and its
                /// reserved disk space (unblocking a shared-resource failure such as the free-space
                /// check) - and with parallel OPTIMIZE FINAL a concurrently assigned merge for
                /// another partition can be exactly what temporarily blocks this one - so we wait
                /// while any merge is active. We only skip the wait when there is simply nothing to
                /// merge in this partition (e.g. optimize_skip_merged_partitions): waiting there
                /// would needlessly hold a slot while other partitions are still merging (#46770).
                if (final
                    && select_result.error().reason != SelectMergeFailure::Reason::NOTHING_TO_MERGE
                    && !currently_merging_mutating_parts.empty())
                {
                    LOG_DEBUG(log, "Waiting for currently running merges ({} parts are merging right now) to perform OPTIMIZE FINAL",
                        currently_merging_mutating_parts.size());

                    /// Give back the reserved foreground executor slot (if any) for the duration
                    /// of the wait, so that other merges can use it meanwhile (see `merge`).
                    if (on_wait_for_running_merges)
                        on_wait_for_running_merges();

                    constexpr auto check_period = std::chrono::milliseconds(1000);
                    const UInt64 finished_before = finished_background_operations;
                    const auto merge_finished = [&] { return finished_background_operations != finished_before; };
                    bool notified = false;
                    Stopwatch watch;
                    while (!notified)
                    {
                        check_query_status();
                        const auto elapsed = std::chrono::milliseconds(static_cast<Int64>(watch.elapsedMilliseconds()));
                        if (elapsed >= timeout)
                            break;
                        notified = currently_processing_in_background_condition.wait_for(
                            lock, std::min(timeout - elapsed, check_period), merge_finished);
                    }
                    check_query_status();

                    if (!notified)
                        return std::unexpected(SelectMergeFailure{
                            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                            .explanation = PreformattedMessage::create("Timeout ({} ms) while waiting for already running merges before running OPTIMIZE with FINAL.", timeout_ms),
                        });

                    /// The wait released `lock`: select again from the metadata, mutations and parts as they are now.
                    auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
                    metadata_snapshot = metadata_snapshot_handle;
                    merge_predicate = std::make_shared<MergeTreeMergePredicate>(*this, txn, lock);
                    parts_collector = std::make_shared<MergeTreePartsCollector>(*this, txn, merge_predicate);

                    continue;
                }
                else
                    return std::unexpected(select_result.error());
            }

            return select_result.and_then(construct_future_part);
        }
    };

    if (partition_id.empty())
        return select_without_hint();
    else
        return select_in_partition().and_then(check_structure_for_deduplicate).and_then(construct_merge_select_entry);
}

bool StorageMergeTree::merge(
    bool aggressive,
    const String & partition_id,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    const StorageMetadataPtr & deduplicate_metadata_snapshot,
    bool cleanup,
    const MergeTreeTransactionPtr & txn,
    const ThreadGroupPtr & query_thread_group,
    PreformattedMessage & out_disable_reason,
    bool optimize_skip_merged_partitions)
{
    /// Only `OPTIMIZE` calls this; a table-wide `OPTIMIZE ... FINAL` calls it once per partition.
    CurrentThread::checkIfNotCancelled();

    auto table_lock_holder = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
    StorageMetadataPtr metadata_snapshot;  // assigned under the lock below; used later when constructing the merge task

    /// The selected merge runs synchronously on this (foreground) thread, outside the merge
    /// executor's worker pool. It still must occupy an executor task slot, so that the total
    /// number of concurrently running merges never exceeds the configured merge capacity and
    /// no merge can start while the executor is shutting down.
    auto merge_mutate_executor = getContext()->getMergeMutateExecutor();
    size_t reserved_merge_slot = 0;
    SCOPE_EXIT({
        if (reserved_merge_slot)
            merge_mutate_executor->releaseTaskSlots(reserved_merge_slot);
    });

    /// If selection has to wait for currently running merges (OPTIMIZE FINAL on a partition whose
    /// parts are being merged right now), it must not pin a task slot meanwhile: the slot would
    /// keep an executor worker idle for the whole wait, and with parallel OPTIMIZE FINAL the
    /// helpers of the other partitions could not use it (#46770).
    const auto release_slot_before_wait = [&]
    {
        if (reserved_merge_slot)
        {
            merge_mutate_executor->releaseTaskSlots(reserved_merge_slot);
            reserved_merge_slot = 0;
        }
    };

    while (true)
    {
        auto merge_select_result = [&]()
        {
            std::unique_lock lock(currently_processing_in_background_mutex);
            if (merger_mutator.merges_blocker.isCancelledForPartition(partition_id))
                throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

            /// Read in-memory metadata under the mutex. Pairs with `StorageMergeTree::alter`,
            /// which publishes new metadata and registers the rename mutation atomically under
            /// the same mutex, so this `OPTIMIZE`-driven merge selection cannot observe new
            /// metadata without also seeing the pending rename mutation. See #80648.
            /// Bind the handle to a named lvalue first: converting an rvalue StorageMetadataHandle to StorageMetadataPtr is deleted.
            auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
            metadata_snapshot = metadata_snapshot_handle;

            return selectPartsToMerge(
                metadata_snapshot,
                aggressive,
                partition_id,
                final,
                deduplicate ? deduplicate_metadata_snapshot : StorageMetadataPtr{},
                table_lock_holder,
                lock,
                txn,
                optimize_skip_merged_partitions,
                release_slot_before_wait);
        }();

        if (!merge_select_result.has_value())
        {
            auto error = std::move(merge_select_result.error());
            out_disable_reason = std::move(error.explanation);

            /// If there is nothing to merge then we treat this merge as successful (needed for optimize final optimization).
            /// A no-op OPTIMIZE never reserves a slot, so it neither waits for nor pins merge capacity.
            return error.reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE;
        }

        MergeMutateSelectedEntryPtr merge_entry = std::move(merge_select_result.value());

        /// The selection has installed a `CurrentlyMergingPartsTagger`, which pins the source parts
        /// and reserves disk space for the result. Acquire the executor slot without waiting: if no
        /// slot is free right now, first roll the selection back, then wait for a slot while holding
        /// neither parts nor disk space (the pending reservation of a waiting foreground merge could
        /// otherwise make unrelated merges fail their free-space check), and retry the selection
        /// with the slot already in hand.
        if (merge_mutate_executor && reserved_merge_slot == 0)
        {
            reserved_merge_slot = merge_mutate_executor->tryReserveTaskSlots(1);
            if (reserved_merge_slot == 0)
            {
                /// The discarded selection may have booked a TTL merge
                /// (`max_number_of_merges_with_ttl_in_pool`) and postponed the next TTL merge of
                /// the partition; give both back, since no TTL merge is going to run for it. A
                /// single-part TTL rewrite has no regular-merge fallback, so keeping the partition
                /// postponed would defer the TTL cleanup or recompression until
                /// `merge_with_ttl_timeout` / `merge_with_recompression_ttl_timeout` expires,
                /// instead of running it as soon as a slot frees. A retried selection books and
                /// postpones again if it picks a TTL merge once more.
                if (isTTLMergeType(merge_entry->future_part->merge_type))
                {
                    std::lock_guard lock(currently_processing_in_background_mutex);
                    merger_mutator.rollbackTTLMergeTime(
                        merge_entry->future_part->part_info.getPartitionId(), merge_entry->future_part->merge_type);
                }

                /// The query is going to wait for a slot, possibly for long. Show the merge it has selected in
                /// `system.merges` as waiting for a slot of the pool for that time: it holds neither parts nor
                /// disk space, so otherwise nothing but the `OPTIMIZE` query itself would tell about it.
                /// The parts are selected again once the slot is there, and the merge is listed anew then.
                auto waiting_merge_context = Context::createCopy(getContext()->getBackgroundContext());
                waiting_merge_context->makeQueryContextForMerge(*getSettings());
                auto waiting_merge_list_entry = getContext()->getMergeList().insert(
                    getStorageID(), merge_entry->future_part, waiting_merge_context);
                (*waiting_merge_list_entry)->setAssigned();
                (*waiting_merge_list_entry)->setWaitingForPoolSlot(true);

                /// Untag the parts and release the disk reservation of the discarded selection;
                /// dropping `merge_entry` gives its TTL merge slot back.
                merge_entry->finalize();
                merge_entry.reset();

                reserved_merge_slot = merge_mutate_executor->reserveTaskSlots(1);
                if (reserved_merge_slot == 0)
                    throw Exception(ErrorCodes::ABORTED, "Cannot OPTIMIZE because merge executor is shutting down");

                continue;
            }
        }

        /// Copying a vector of columns `deduplicate by columns.
        IExecutableTask::TaskResultCallback f = [](bool) {};
        auto task = std::make_shared<MergePlainMergeTreeTask>(
            *this, metadata_snapshot, deduplicate, deduplicate_by_columns, cleanup, merge_entry, table_lock_holder, f, query_thread_group);

        task->setCurrentTransaction(MergeTreeTransactionHolder{}, MergeTreeTransactionPtr{txn});

        executeHere(task);
        return true;
    }
}


bool StorageMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr & part) const
{
    std::lock_guard background_processing_lock(currently_processing_in_background_mutex);
    return currently_merging_mutating_parts.contains(part);
}

MergeMutateSelectedEntryPtr StorageMergeTree::selectPartsToMutate(
    const StorageMetadataPtr & metadata_snapshot, PreformattedMessage & /* disable_reason */, TableLockHolder & /* table_lock_holder */,
    std::unique_lock<std::mutex> & /*currently_processing_in_background_mutex_lock*/)
{
    /// Sampled before selecting the source part, see `selectPartsToMerge`.
    const UInt64 leadership_epoch = currentLeadershipEpoch();

    current_parts_postpone_reasons.clear();

    if (current_mutations_by_version.empty())
        return {};

    size_t max_source_part_size = CompactionStatistics::getMaxSourcePartBytesForMutation(*this);
    fiu_do_on(FailPoints::mt_select_parts_to_mutate_no_free_threads, { max_source_part_size = 0; });
    if (max_source_part_size == 0)
    {
        LOG_DEBUG(
            log,
            "Not enough idle threads to apply mutations at the moment. See settings 'number_of_free_entries_in_pool_to_execute_mutation' "
            "and 'background_pool_size'");
        current_parts_postpone_reasons[PostponeReasons::ALL_PARTS_KEY] = PostponeReasons::NO_FREE_THREADS;
        return {};
    }

    size_t max_ast_elements = getContext()->getSettingsRef()[Setting::max_expanded_ast_elements];

    auto future_part = std::make_shared<FutureMergedMutatedPart>();
    if ((*storage_settings.get())[MergeTreeSetting::assign_part_uuids])
        future_part->uuid = UUIDHelpers::generateV4();

    CurrentlyMergingPartsTaggerPtr tagger;

    /// A lightweight update reserves its block number in `committing_blocks` before its patch part is committed
    /// (see `updateLightweight`), so a mutation with a higher version must not be executed on a part that the update
    /// may patch until the update is committed: `MutateTask` would either miss the patch (it is not visible yet, and it
    /// is never applied to the result part because that part has a higher data version), or apply it before the commands
    /// of the mutations with a lower version. The same is done for a replicated table in `ReplicatedMergeTreeQueue::havePendingPatchPartsForMutation`.
    /// The committing blocks are taken before the patch parts, so that an update committed in between is seen
    /// at least in one of the two places. Blocks with an unknown operation are conservatively treated as updates,
    /// as in `getMinUpdateBlockNumber`. The set of committing blocks is ordered by number, so this vector is sorted.
    ///
    /// The block numbers still being committed are read once for the whole selection: lightweight updates that
    /// have not written their patch part yet, and mutations not in `current_mutations_by_version` yet. A block
    /// allocated after this snapshot is above every registered mutation, so no selection below can skip it.
    const CommittingBlocksSet committing_blocks_snapshot = getCommittingBlocks();

    std::vector<Int64> pending_update_blocks;
    if (supportsPatchParts())
    {
        for (const auto & block : committing_blocks_snapshot)
        {
            if (block.op == CommittingBlock::Op::Update || block.op == CommittingBlock::Op::Unknown)
                pending_update_blocks.push_back(block.number);
        }
    }

    /// Patch parts are applied to the source part before any of the mutation commands are evaluated,
    /// and the set of applied patches is bounded from above by the data version of the result part.
    /// So a batch of mutations squashed into a single task must not span the version of a patch part:
    /// the commands with a lower version would be evaluated over an update that they must not see.
    /// Only the max data version of a patch part is taken, although a merged patch part covers a range of versions:
    /// patch parts are never merged across the version of a known mutation (they would have different
    /// `getCurrentMutationVersion`, see `MergeTreeMergePredicate::canMergeParts`), so no pending mutation lies
    /// inside that range, and the range splits a batch exactly when its max version does.
    std::unordered_map<String, std::set<Int64>> patch_versions_by_partition;
    for (const auto & patch : getPatchPartsVectorForInternalUsage())
        patch_versions_by_partition[patch->info.getOriginalPartitionId()].insert(patch->info.getDataVersion());

    for (const auto & part : getDataPartsVectorForInternalUsage())
    {
        if (currently_merging_mutating_parts.contains(part))
        {
            current_parts_postpone_reasons[part->name] = currently_mutating_part_future_versions.contains(part)
                ? PostponeReasons::PART_IS_BEING_MUTATED
                : PostponeReasons::PART_IS_BEING_MERGED;
            continue;
        }

        /// Skip parts in partitions where merges/mutations are blocked (e.g. by REPLACE PARTITION).
        /// This check must be inside selectPartsToMutate (under currently_processing_in_background_mutex)
        /// to prevent a race where a mutation is selected after the partition blocker is set
        /// but before stopMergesAndWaitForPartition finishes waiting.
        if (merger_mutator.merges_blocker.isCancelledForPartition(part->info.getPartitionId()))
            continue;

        auto mutations_begin_it = current_mutations_by_version.upper_bound(part->info.getDataVersion());
        if (mutations_begin_it == current_mutations_by_version.end())
            continue;

        /// A pending update reads only the parts with block numbers below its own (see `partition_id_to_max_block`
        /// in `updateLightweight`), so its patch part can be applied only to a part that contains data inserted before
        /// the update. A part with all blocks above the update (e.g. inserted after the update reserved its block number,
        /// possibly into a new partition) is never patched by it, so the update does not restrict mutations of such a part.
        std::optional<Int64> update_block;
        if (auto update_it = std::ranges::upper_bound(pending_update_blocks, part->info.min_block); update_it != pending_update_blocks.end())
            update_block = *update_it;

        /// Block numbers of mutations and updates come from the same increment, so an update is never equal to a mutation version.
        auto mutations_end_it = update_block ? current_mutations_by_version.upper_bound(*update_block) : current_mutations_by_version.end();

        /// Compare versions rather than iterators: for a part with a data version above `update_block`
        /// (e.g. a merged part that contains data inserted after the update), `mutations_end_it` may point
        /// before `mutations_begin_it`.
        if (update_block && static_cast<Int64>(mutations_begin_it->first) > *update_block)
        {
            LOG_DEBUG(
                log,
                "Will not mutate part {} to version {} yet because the lightweight update with block number {} is not committed yet",
                part->name,
                mutations_begin_it->first,
                *update_block);
            current_parts_postpone_reasons[part->name] = PostponeReasons::PENDING_LIGHTWEIGHT_UPDATE;
            continue;
        }

        fiu_do_on(FailPoints::mt_select_parts_to_mutate_max_part_size, { max_source_part_size = 1; });
        if (max_source_part_size < part->getBytesOnDisk())
        {
            LOG_DEBUG(
                log,
                "Current max source part size for mutation is {} but part size {}. Will not mutate part {} yet",
                max_source_part_size,
                part->getBytesOnDisk(),
                part->name);
            current_parts_postpone_reasons[part->name] = PostponeReasons::EXCEED_MAX_PART_SIZE;
            continue;
        }

        TransactionID first_mutation_tid = mutations_begin_it->second.tid;
        MergeTreeTransactionPtr txn;

        if (!mutation_backoff_policy.partCanBeMutated(part->name))
        {
            LOG_DEBUG(log, "According to exponential backoff policy, do not perform mutations for the part {} yet. Put it aside.", part->name);
            current_parts_postpone_reasons[part->name] = PostponeReasons::HIT_MUTATION_BACKOFF;
            continue;
        }

        if (!first_mutation_tid.isNonTransactional())
        {

            /// Mutate visible parts only
            /// NOTE Do not mutate visible parts in Outdated state, because it does not make sense:
            /// mutation will fail anyway due to serialization error.

            /// It's possible that both mutation and transaction are already finished,
            /// because that part should not be mutated because it was not visible for that transaction.
            if (!part->version->isVisible(first_mutation_tid.start_csn, first_mutation_tid))
            {
                current_parts_postpone_reasons[part->name] = PostponeReasons::VERSION_NOT_VISIBLE;
                continue;
            }

            txn = tryGetTransactionForMutation(mutations_begin_it->second, log.load());
            if (!txn)
            {
                CSN mutation_csn = mutations_begin_it->second.csn;
                if (mutation_csn == Tx::RolledBackCSN)
                {
                    /// Transaction was rolled back, mutation should be removed soon, skip it for now
                    LOG_DEBUG(log, "Mutation {} was started by transaction {} that was rolled back, skipping part {}",
                              mutations_begin_it->second.file_name, first_mutation_tid, part->name);
                    continue;
                }
                if (mutation_csn == Tx::UnknownCSN)
                {
                    /// Transaction is not running but hasn't committed yet - this shouldn't happen
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find transaction {} that has started mutation {} "
                                    "that is going to be applied to part {}, and mutation CSN is still unknown",
                                    first_mutation_tid, mutations_begin_it->second.file_name, part->name);
                }
                /// Transaction has committed, mutation can proceed without the transaction pointer
                /// (txn is already null, which is fine for MergeMutateSelectedEntry)
            }
        }
        else
        {
            /// Mutate visible parts only (similar to mutation with transaction)
            /// NOTE Do not mutate parts in an active transaction.
            /// Mutation without transaction should wait for the transaction to commit or rollback.
            if (!part->version->isVisibleByLatestSnapshot())
            {
                LOG_DEBUG(log, "Cannot mutate part {} because it's not visible (outdated, being created or removed "
                          "in an active transaction) to mutation {}.",
                          part->name, mutations_begin_it->second.file_name);
                current_parts_postpone_reasons[part->name] = PostponeReasons::VERSION_NOT_VISIBLE;
                continue;
            }
        }

        const std::set<Int64> * patch_versions = nullptr;
        if (auto patches_it = patch_versions_by_partition.find(part->info.getPartitionId()); patches_it != patch_versions_by_partition.end())
            patch_versions = &patches_it->second;

        auto commands = std::make_shared<MutationCommands>();
        Strings mutation_ids;
        size_t current_ast_elements = 0;
        auto last_mutation_to_apply = mutations_end_it;

        /// Add commands to the list and remember which mutation each command comes from to count the rows it affects.
        const bool count_affected_rows = (*getSettings())[MergeTreeSetting::count_affected_rows_in_mutations];
        auto add_mutation_commands = [&commands, count_affected_rows](UInt64 mutation_version, const MutationCommands & mutation_commands)
        {
            for (size_t i = 0; i < mutation_commands.size(); ++i)
            {
                auto & command = commands->emplace_back(mutation_commands[i]);
                if (count_affected_rows)
                    command.command_identifier = MutationCommandIdentifier{mutation_version, i};
            }
        };

        for (auto it = mutations_begin_it; it != mutations_end_it; ++it)
        {
            /// Do not squash mutations from different transactions to be able to commit/rollback them independently.
            if (first_mutation_tid != it->second.tid)
                break;

            /// Stop before a mutation that is separated from the previous one by a patch part - see the
            /// comment about `patch_versions_by_partition` above. The same is done for a replicated table
            /// in `ReplicatedMergeTreeZooKeeperMergePredicate::getExpectedMutationVersion`.
            if (patch_versions && it != mutations_begin_it
                && patch_versions->lower_bound(std::prev(it)->first) != patch_versions->upper_bound(it->first))
            {
                break;
            }

            size_t commands_size = 0;
            MutationCommands commands_for_size_validation;
            for (const auto & command : *it->second.commands)
            {
                if (command.type != MutationCommand::Type::DROP_COLUMN
                    && command.type != MutationCommand::Type::DROP_INDEX
                    && command.type != MutationCommand::Type::DROP_PROJECTION
                    && command.type != MutationCommand::Type::DROP_STATISTICS
                    && command.type != MutationCommand::Type::RENAME_COLUMN)
                {
                    commands_for_size_validation.push_back(command);
                }
                else
                {
                    commands_size += command.ast()->size();
                }
            }

            if (!commands_for_size_validation.empty())
            {
                try
                {
                    auto fake_query_context = Context::createCopy(getContext());
                    fake_query_context->makeQueryContext();
                    fake_query_context->setCurrentQueryId("");
                    commands_size += evaluateMutationCommandsSize(
                        commands_for_size_validation, shared_from_this(), fake_query_context);
                }
                catch (...)
                {
                    tryLogCurrentException(log);
                    MergeTreeMutationEntry & entry = it->second;
                    entry.latest_fail_time = time(nullptr);
                    entry.latest_fail_reason = getCurrentExceptionMessage(false);
                    entry.latest_fail_error_code_name = ErrorCodes::getName(getCurrentExceptionCode());
                    /// NOTE we should not skip mutations, because exception may be retryable (e.g. MEMORY_LIMIT_EXCEEDED)
                    break;
                }
            }

            if (current_ast_elements + commands_size >= max_ast_elements)
                break;

            const auto & single_mutation_commands = it->second.commands;

            if (single_mutation_commands->containBarrierCommand())
            {
                if (commands->empty())
                {
                    add_mutation_commands(it->first, *single_mutation_commands);
                    mutation_ids.push_back(it->second.file_name);
                    last_mutation_to_apply = it;
                }
                break;
            }

            current_ast_elements += commands_size;
            add_mutation_commands(it->first, *single_mutation_commands);
            mutation_ids.push_back(it->second.file_name);
            last_mutation_to_apply = it;

            /// `MutateTask` removes a dropped (or cleared) column, index or projection from the result part after all
            /// other commands, so a later mutation that writes it again must not be squashed into the same task.
            if (std::ranges::any_of(*single_mutation_commands, [](const MutationCommand & command) { return command.isDropOrRename(); }))
                break;
        }

        chassert(commands->empty() == (last_mutation_to_apply == mutations_end_it));
        if (!commands->empty())
        {
            auto new_part_info = part->info;
            new_part_info.mutation = last_mutation_to_apply->first;

            /// A mutation takes its block number before it is registered. Mutating past it now would
            /// skip its commands, yet the part's data version would mark it applied.
            std::optional<Int64> unregistered_mutation_block;
            for (const auto & block : committing_blocks_snapshot)
            {
                if (block.number > new_part_info.getDataVersion())
                    break;

                if (block.op == CommittingBlock::Op::Mutation && !current_mutations_by_version.contains(block.number))
                {
                    unregistered_mutation_block = block.number;
                    break;
                }
            }

            if (unregistered_mutation_block.has_value())
            {
                LOG_DEBUG(
                    log,
                    "Will not mutate part {} yet because the mutation with block number {} is not registered",
                    part->name,
                    *unregistered_mutation_block);
                current_parts_postpone_reasons[part->name] = PostponeReasons::UNREGISTERED_MUTATION;
                continue;
            }

            future_part->parts.push_back(part);
            future_part->part_info = new_part_info;
            future_part->name = part->getNewName(new_part_info);
            future_part->part_format = part->getFormat();

            tagger = std::make_unique<CurrentlyMergingPartsTagger>(future_part, CompactionStatistics::estimateNeededDiskSpaceForMutation(part), *this, metadata_snapshot, true);
            auto entry = std::make_shared<MergeMutateSelectedEntry>(future_part, std::move(tagger), commands, txn, mutation_ids);
            entry->leadership_epoch = leadership_epoch;
            return entry;
        }
    }

    return {};
}

std::pair<UInt32, Int64> StorageMergeTree::getMaxLevelMutationInBetween(const PartProperties & left, const PartProperties & right) const
{
    auto parts_lock = readLockParts();

    auto begin = data_parts_by_info.find(left.info);
    if (begin == data_parts_by_info.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "unable to find left part, left part {}. It's a bug", left.name);

    auto end = data_parts_by_info.find(right.info);
    if (end == data_parts_by_info.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "unable to find right part, right part {}. It's a bug", right.name);

    UInt32 level = 0;
    Int64 mutation = 0;

    for (auto it = begin; it != end; ++it)
    {
        if (it == data_parts_by_info.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "left and right parts in the wrong order, left part {}, right part {}. It's a bug", left.name, right.name);

        if ((*it)->version->getInfo().creation_csn == Tx::RolledBackCSN)
            continue;

        level = std::max(level, (*it)->info.level);
        mutation = std::max(mutation, (*it)->info.mutation);
    }

    return {level, mutation};
}

bool StorageMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    if (shutdown_called)
        return false;

    /// When leader election is enabled, only the leader should perform merges and mutations.
    if (leader_election_ptr && !leader_election_ptr->isLeader())
        return false;

    if (isReadonlySettingSet() || !background_workers_enabled)
        return false;

    FailPointInjection::pauseFailPoint(FailPoints::mt_merge_selecting_task_pause_when_scheduled);

    cleanup_thread.wakeupEarlierIfNeeded();

    const bool merges_delayed_after_startup = areMergesDelayedAfterStartup();

    StorageMetadataPtr metadata_snapshot;  // assigned under the lock below; used later when constructing the merge task
    MergeMutateSelectedEntryPtr merge_entry;
    MergeMutateSelectedEntryPtr mutate_entry;

    auto shared_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    MergeTreeTransactionHolder transaction_for_merge;
    MergeTreeTransactionPtr txn;
    if (transactions_enabled.load(std::memory_order_relaxed))
    {
        /// A transactional commit also removes the outdated parts covered by its new part, so it must not miss unloaded ones.
        if (!outdated_data_parts_loading_finished)
            return false;

        /// TODO Transactions: avoid beginning transaction if there is nothing to merge.
        txn = TransactionManager::instance().beginTransaction();
        transaction_for_merge = MergeTreeTransactionHolder{txn, /* autocommit = */ false};
    }

    bool has_mutations = false;
    {
        std::unique_lock lock(currently_processing_in_background_mutex);

        /// Pairs with `StorageMergeTree::alter`, which updates in-memory metadata and
        /// inserts rename mutations atomically under this mutex. See #80648.
        /// Bind the handle to a named lvalue first: converting an rvalue StorageMetadataHandle to StorageMetadataPtr is deleted.
        auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
        metadata_snapshot = metadata_snapshot_handle;

        if (merger_mutator.merges_blocker.isCancelled())
            return false;

        if (merges_delayed_after_startup)
        {
            LOG_TRACE(LogFrequencyLimiter(log.load(), 300), "Didn't start merge: merges are delayed after the table startup");
        }
        else
        {
            if (auto merge_select_result = selectPartsToMerge(metadata_snapshot, false, {}, false, /*deduplicate_metadata_snapshot=*/ nullptr, shared_lock, lock, txn))
                merge_entry = std::move(merge_select_result.value());
            else
                LOG_TRACE(LogFrequencyLimiter(log.load(), 300), "Didn't start merge: {}", merge_select_result.error().explanation.text);
        }

        if (!merge_entry && !current_mutations_by_version.empty())
        {
            PreformattedMessage out_reason;
            mutate_entry = selectPartsToMutate(metadata_snapshot, out_reason, shared_lock, lock);

            if (!mutate_entry)
                LOG_TRACE(LogFrequencyLimiter(log.load(), 300), "Didn't start mutation: {}", out_reason.text);
        }

        has_mutations = !current_mutations_by_version.empty();
    }

    /// Test hook: holds the selection between releasing the mutex and the blocker check below, only for a table
    /// with a blocked partition so that a test does not stall the merges of the whole server.
    fiu_do_on(FailPoints::mt_merge_selecting_task_pause_after_selection,
    {
        if (merger_mutator.merges_blocker.countPartitionBlockers() > 0)
            FailPointInjection::notifyPauseAndWaitForResume(FailPoints::mt_merge_selecting_task_pause_after_selection);
    });

    auto is_cancelled = [&merges_blocker = merger_mutator.merges_blocker](const MergeMutateSelectedEntryPtr & entry)
    {
        if (entry->future_part)
            return merges_blocker.isCancelledForPartition(entry->future_part->part_info.getPartitionId());

        return merges_blocker.isCancelled();
    };

    if (merge_entry)
    {
        if (is_cancelled(merge_entry))
            return false;

        bool cleanup = merge_entry->future_part->final
            && (*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
            && (*getSettings())[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
            && (*getSettings())[MergeTreeSetting::min_age_to_force_merge_seconds]
            && (*getSettings())[MergeTreeSetting::min_age_to_force_merge_on_partition_only];

        auto task = std::make_shared<MergePlainMergeTreeTask>(
            *this, metadata_snapshot, /* deduplicate */ false, Names{}, cleanup, merge_entry, shared_lock, common_assignee_trigger,
            /* query_thread_group */ nullptr);
        task->setCurrentTransaction(std::move(transaction_for_merge), std::move(txn));

        /// Test hook: drop the merge task before it ever runs, the way the background pool discards
        /// a queued task when its table is dropped. The task is already constructed, so the selected
        /// entry - and with it the slot a merge with TTL takes - is owned by the task, exactly as for
        /// a queued task, and everything the selection reserved has to be given back when it dies.
        /// The merge type is checked first so that the one-shot fires on a merge with TTL and is not
        /// spent on whichever unrelated merge the server happened to select first.
        if (isTTLMergeType(merge_entry->future_part->merge_type))
        {
            fiu_do_on(FailPoints::mt_drop_selected_ttl_merge_once,
            {
                merge_entry.reset();
                task.reset();
                return false;
            });
        }

        /// Test hook: pretend the background pool is full for a manually scheduled merge and drop
        /// the selected merge without scheduling it. The merge must be retried (its queue entry in
        /// ManualMergeSelector must not be lost), otherwise SYSTEM SYNC MERGES would hang.
        if ((*getSettings())[MergeTreeSetting::merge_selector_algorithm] == MergeSelectorAlgorithm::MANUAL)
        {
            fiu_do_on(FailPoints::mt_skip_scheduling_merge_once,
            {
                return false;
            });
        }

        bool scheduled = assignee.scheduleMergeMutateTask(task);
        /// Selecting the TTL merge postponed the next TTL merge of its partition; a merge that never
        /// starts gives that back, so the next selection can pick it up again (see `selectPartsToMerge`).
        /// Its TTL merge slot is given back by `merge_entry` itself.
        if (!scheduled && isTTLMergeType(merge_entry->future_part->merge_type))
        {
            std::lock_guard lock(currently_processing_in_background_mutex);
            merger_mutator.rollbackTTLMergeTime(merge_entry->future_part->part_info.getPartitionId(), merge_entry->future_part->merge_type);
        }

        fiu_do_on(FailPoints::storage_merge_tree_background_schedule_merge_fail,
        {
            scheduled = false;
        });

        return scheduled;
    }
    if (mutate_entry)
    {
        if (is_cancelled(mutate_entry) || (mutate_entry->txn && !outdated_data_parts_loading_finished))
            return false;

        /// We take new metadata snapshot here. It's because mutation commands can be executed only with metadata snapshot
        /// which is equal or more fresh than commands themselves. In extremely rare case it can happen that we will have alter
        /// in between we took snapshot above and selected commands. That is why we take new snapshot here.
        const auto new_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        FailPointInjection::pauseFailPoint(FailPoints::mt_merge_selecting_task_pause_before_mutate_task);
        auto task = std::make_shared<MutatePlainMergeTreeTask>(*this, new_metadata_snapshot, mutate_entry, shared_lock, common_assignee_trigger);
        return assignee.scheduleMergeMutateTask(task);
    }
    if (has_mutations)
    {
        /// Notify in case of errors if no mutation was successfully selected.
        /// Otherwise, notification will occur after any of mutations complete.
        std::lock_guard lock(mutation_wait_mutex);
        mutation_wait_event.notify_all();
    }

    return false;
}

UInt64 StorageMergeTree::getCurrentMutationVersion(UInt64 data_version, std::unique_lock<std::mutex> & /*currently_processing_in_background_mutex_lock*/) const
{
    auto it = current_mutations_by_version.upper_bound(data_version);
    if (it == current_mutations_by_version.begin())
        return 0;
    --it;
    return it->first;
}

/// True if nothing is left for a mutation to do with the entry on a merged part of `partition_id`:
/// every command is either a metadata mutation that the merge materializes on its own, or scoped to
/// another partition, and then it is never applied to that part at all. Anything else (`UPDATE`,
/// `DELETE`, `MATERIALIZE INDEX`, ...) needs a mutation to run, so a merge leaves it pending.
/// Where a mutation command applies relative to one partition. `IN PARTITION p` is stored in
/// `ASTAlterCommand::partition`, and `IN PARTITION p1, p2, ...` in `ASTAlterCommand::partitions`;
/// both shapes are honoured per part by `canSkipMutationCommandForPart`.
enum class PartitionScope
{
    Unscoped,
    ThisPartition,
    OtherPartitions,
};

static PartitionScope getPartitionScope(
    const MergeTreeData & storage,
    const ASTAlterCommand * alter,
    const std::optional<NameSet> & resolved_partition_ids,
    const String & partition_id,
    const ContextPtr & context)
{
    /// The partitions of a scoped command were resolved when the mutation entry was created or loaded,
    /// so the scope is read off the command here instead of evaluating the partition expression again.
    if (resolved_partition_ids)
    {
        return resolved_partition_ids->contains(partition_id)
            ? PartitionScope::ThisPartition
            : PartitionScope::OtherPartitions;
    }

    if (!alter)
        return PartitionScope::Unscoped;

    if (alter->partition)
    {
        return storage.getPartitionIDFromQuery(ASTPtr(alter->partition), context) == partition_id
            ? PartitionScope::ThisPartition
            : PartitionScope::OtherPartitions;
    }

    if (alter->partitions)
    {
        for (const auto & partition_ast : alter->partitions->children)
        {
            if (storage.getPartitionIDFromQuery(partition_ast, context) == partition_id)
                return PartitionScope::ThisPartition;
        }
        return PartitionScope::OtherPartitions;
    }

    return PartitionScope::Unscoped;
}

static bool isMaterializedByMerge(
    const MergeTreeData & storage, const MutationCommands & commands, const String & partition_id, const ContextPtr & context)
{
    if (commands.empty())
        return false;

    return std::all_of(commands.begin(), commands.end(), [&](const auto & command)
    {
        auto alter = command.ast();
        auto scope = getPartitionScope(storage, alter.get(), command.partition_ids, partition_id, context);

        /// A command scoped to other partitions is not applied to this part: `MutateTask` skips it
        /// through `canSkipMutationCommandForPart` and clones the untouched part forward to the
        /// mutation version. So it leaves nothing pending for the merged part, whatever the command
        /// is. Checked before the type of the command on purpose: an `UPDATE ... IN PARTITION p1`
        /// treated as a blocker would refuse every merge in the other partitions - including
        /// `OPTIMIZE FINAL PARTITION p2` - as soon as a `RENAME COLUMN` is pending behind it.
        if (scope == PartitionScope::OtherPartitions)
            return true;

        if (!AlterConversions::isSupportedMetadataMutation(command.type))
            return false;

        /// `CLEAR COLUMN` is a `DROP_COLUMN` with `clear`. A merge does replace its values with
        /// defaults, because `AlterConversions` reports the column as dropped while the mutation is
        /// pending, but the command keeps the column in the metadata, so re-running it later is a
        /// no-op rather than a loss. There is nothing to gain from recording it in the merged part,
        /// and the equivalence is subtle enough that it is not worth relying on: leave it pending.
        if (command.clear)
            return false;

        /// A metadata mutation scoped to this very partition stays pending too. `AlterConversions`
        /// does not honour the scope, so whether the merge materializes such a command for the
        /// merged part alone is not something to rely on. No command reaches this today: `RENAME
        /// COLUMN` has no `IN PARTITION` form, and the only partition-scoped `DROP_COLUMN` is
        /// `CLEAR COLUMN`, excluded above.
        if (scope == PartitionScope::ThisPartition)
            return false;

        return true;
    });
}

std::optional<Int64> StorageMergeTree::getMutationVersionForMergedPart(
    Int64 sources_data_version,
    const String & partition_id,
    std::unique_lock<std::mutex> & /* currently_processing_in_background_mutex_lock */) const
{
    auto first_pending = current_mutations_by_version.upper_bound(sources_data_version);
    auto pending = std::ranges::subrange(first_pending, current_mutations_by_version.end());

    /// A metadata mutation is the only kind a merge materializes by itself, so with none pending
    /// there is nothing to record and nothing to refuse. Checked up front, because the analysis
    /// below reparses the AST of every command and evaluates partition expressions, and this is the
    /// case that every merge of every table hits.
    auto has_metadata_mutation = [](const auto & entry)
    {
        return std::ranges::any_of(*entry.second.commands, [](const auto & command)
        {
            return AlterConversions::isSupportedMetadataMutation(command.type);
        });
    };

    if (!std::ranges::any_of(pending, has_metadata_mutation))
        return sources_data_version;

    /// A mutation that has its block number but is not registered yet is not materialized by the merge
    /// either: recording a version above it would mark it applied to the merged part.
    std::optional<Int64> first_unregistered_mutation;
    for (const auto & block : getCommittingBlocks())
    {
        if (block.number > sources_data_version && block.op == CommittingBlock::Op::Mutation
            && !current_mutations_by_version.contains(block.number))
        {
            first_unregistered_mutation = block.number;
            break;
        }
    }

    Int64 version = sources_data_version;

    auto it = first_pending;
    for (; it != current_mutations_by_version.end(); ++it)
    {
        if (first_unregistered_mutation && static_cast<Int64>(it->first) > *first_unregistered_mutation)
            break;

        if (!isMaterializedByMerge(*this, *it->second.commands, partition_id, getContext()))
            break;

        version = it->first;
    }

    /// A part carries a single data version, so it can only express a contiguous prefix of the
    /// pending mutations as applied. Past the first mutation the merge leaves pending for this part,
    /// a pending `RENAME COLUMN` would be materialized without being recorded: the mutation would
    /// resolve the new name back to the physical name the merge already replaced, read the column as
    /// missing and fill defaults, losing the values of a column with no default expression. Refuse
    /// the merge instead; it becomes possible again as soon as the mutation ahead of the rename has
    /// run. Two `ALTER` queries cannot reach this state, because `RENAME COLUMN` is a barrier command
    /// and `alter` waits out every earlier mutation before registering it, but a single `ALTER` that
    /// combines a rename with an `UPDATE` puts both into one entry, and a merge does not materialize
    /// that entry.
    ///
    /// Only `RENAME COLUMN` needs this barrier. The other metadata mutation a merge materializes is
    /// `DROP COLUMN` - including its `CLEAR COLUMN` form - and applying it a second time to the
    /// merged part is a no-op rather than a loss, so the merged part not recording it costs nothing.
    /// A `CLEAR COLUMN` pending in front of a mutation that still has to run does spoil the values
    /// that mutation reads, but through `AlterConversions` alone: it happens with no merge involved
    /// at all, and refusing the merge does not prevent it.
    for (; it != current_mutations_by_version.end(); ++it)
    {
        for (const auto & command : *it->second.commands)
        {
            if (command.type == MutationCommand::RENAME_COLUMN)
                return {};
        }
    }

    return version;
}

UInt64 StorageMergeTree::getNextMutationVersion(UInt64 data_version, std::unique_lock<std::mutex> & /* currently_processing_in_background_mutex_lock */) const
{
    auto it = current_mutations_by_version.upper_bound(data_version);
    if (it == current_mutations_by_version.end())
        return 0;
    return it->first;
}

bool StorageMergeTree::areMutationsRegistered(const Strings & mutation_ids) const
{
    std::lock_guard lock(currently_processing_in_background_mutex);
    return std::ranges::all_of(mutation_ids, [&](const String & mutation_id)
    {
        return current_mutations_by_version.contains(MergeTreeMutationEntry::parseFileName(mutation_id));
    });
}

size_t StorageMergeTree::markFinishedMutations(UInt64 first_just_completed_version)
{
    auto end_it = current_mutations_by_version.end();
    if (std::optional<Int64> min_version = getMinPartDataVersion())
        end_it = current_mutations_by_version.upper_bound(*min_version);

    const time_t now = time(nullptr);

    size_t done_count = 0;
    for (auto it = current_mutations_by_version.begin(); it != end_it; ++it)
    {
        auto & entry = it->second;

        if (!entry.tid.isNonTransactional())
            break;

        if (!entry.is_done)
        {
            entry.is_done = true;
            decrementMutationsCounters(mutation_counters, *entry.commands);
        }

        /// Stamp `finish_time` only on mutations completed by the caller's own event; a mutation
        /// completed by an event that cannot be attributed to it (parts dropped by `DROP PARTITION`
        /// or TTL, entries loaded at startup) keeps zero `finish_time` because its completion moment
        /// was not observed. A mutation in the attributed range can be `is_done` already if a
        /// concurrent unattributed pass flipped it right after the event, so check `finish_time`
        /// itself rather than stamping under the `is_done` flip above.
        if (!entry.finish_time && it->first >= first_just_completed_version)
            entry.finish_time = now;

        ++done_count;
    }

    return done_count;
}

size_t StorageMergeTree::clearOldMutations(bool truncate, UInt64 cleanup_epoch)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::clearOldMutations");

    size_t finished_mutations_to_keep = truncate ? 0 : (*getSettings())[MergeTreeSetting::finished_mutations_to_keep];
    std::vector<MergeTreeMutationEntry> mutations_to_delete;
    /// Under `leader_election` the mutation files are on the shared storage, and they are removed by name. A name is
    /// reused: a leader that starts with an empty table counts the versions from the beginning (see `loadMutations`).
    /// So the entries are selected, and their files are removed, only while this node is the leader that has finished
    /// the takeover synchronization of `cleanup_epoch`:
    ///  - A node that holds the lease but has not reloaded the mutations yet still has the entries of its previous
    ///    leadership, and the files with their names may be the mutations of the leader in between. The lease alone
    ///    is not enough for that reason, and neither is the epoch at the moment of the selection.
    ///  - After the reload the entries are the files, and only this node changes the files while the epoch lasts.
    /// It is checked again before every file, as in `dropPartsSelectedByCleanup`: this runs after a partition command
    /// too, with none of its locks, so it can be suspended across a loss and a reacquisition of the leadership.
    auto may_remove_mutation_files = [&]
    {
        return canRunDestructiveCleanup() && isWritableLeaderAtEpoch(cleanup_epoch);
    };

    if (!may_remove_mutation_files())
        return 0;

    {
        std::lock_guard lock(currently_processing_in_background_mutex);

        size_t done_count = markFinishedMutations();

        if (done_count <= finished_mutations_to_keep)
            return 0;

        size_t to_delete_count = done_count - finished_mutations_to_keep;

        auto it = current_mutations_by_version.begin();
        for (size_t i = 0; i < to_delete_count; ++i)
        {
            const auto & tid = it->second.tid;
            if (!tid.isNonTransactional() && !TransactionManager::getCSN(tid))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove mutation {}, because transaction {} is not committed. It's a bug",
                                it->first, tid);

            /// Queries may still be waiting for this mutation, let them know that it was finished and not killed.
            max_cleared_finished_mutation_version = std::max(max_cleared_finished_mutation_version, it->first);

            mutations_to_delete.push_back(std::move(it->second));
            it = current_mutations_by_version.erase(it);
        }
    }

    size_t removed = 0;
    for (auto & mutation : mutations_to_delete)
    {
        /// The removal can reach the storage after the lease was lost, so the lease must record the version before
        /// it, see `recordMutationVersionInLease`. It does since the file was published, unless the lease is newer
        /// than the file. The leadership is checked after the wait.
        const bool version_is_in_lease = !leader_election_ptr
            || leader_election_ptr->waitForMutationVersionInLease(mutation.block_number, cleanup_epoch);

        bool lease_went_stale = !version_is_in_lease || !may_remove_mutation_files();
        /// The test hook fires only after the first file was removed, so that the test sees the loop stop in the middle.
        if (removed > 0)
        {
            fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_clear_old_mutations, { lease_went_stale = true; });
        }
        if (lease_went_stale)
        {
            LOG_WARNING(log, "Stopping the removal of mutations after {} of {}: this node is no longer the leader "
                "of the leadership epoch they were selected in (leader_election)", removed, mutations_to_delete.size());

            /// The files of the remaining entries stay. While the leadership epoch is the one of the cleanup, the
            /// entries return to the memory. The node may still be the leader of this epoch (a heartbeat was late),
            /// and then nothing reloads the mutations: without the entries, the files would stay until the next
            /// takeover or restart. If the node has lost the leadership, the reload of its next takeover reconciles
            /// the entries with the files (see `loadMutations`).
            ///
            /// After an acquisition the entries do not return. The takeover reload of the new epoch loads what is in
            /// the files, and it may have finished already: the file of an old entry may be gone, or the version may
            /// belong to nothing yet, and an old entry in the memory would apply its commands to the parts that the
            /// table has got since then (`selectPartsToMutate` takes an entry by its version). The epoch is
            /// incremented before the reload runs, and the reload registers the entries under this mutex, so the
            /// check is not racy (as in `restoreKilledMutationEntry`). The entries keep `is_registered`, so dropping
            /// them does not remove the files.
            std::lock_guard lock(currently_processing_in_background_mutex);
            if (currentLeadershipEpoch() == cleanup_epoch)
            {
                for (size_t i = removed; i < mutations_to_delete.size(); ++i)
                {
                    const UInt64 version = mutations_to_delete[i].block_number;
                    current_mutations_by_version.try_emplace(version, std::move(mutations_to_delete[i]));
                }
            }
            break;
        }

        LOG_TRACE(log, "Removing mutation: {}", mutation.file_name);
        mutation.removeFile();
        ++removed;
    }

    return removed;
}

bool StorageMergeTree::stampOutdatedPartsForReaders()
{
    auto parts_lock = lockParts();

    /// Sampled with the lock held: every part found outdated below became outdated before this moment, so a write
    /// of the lease with a greater number starts after the replacement of the part was committed to the storage.
    const UInt64 lease_sequence = leader_election_ptr->currentLeaseSequence();

    bool has_outdated_parts = false;
    for (const auto & part : getDataPartsStateRange(DataPartState::Outdated))
    {
        has_outdated_parts = true;

        /// The first stamp stays: it is still true later, and a greater one would only make the readers catch up again.
        UInt64 not_stamped = 0;
        part->removal_lease_sequence.compare_exchange_strong(not_stamped, lease_sequence, std::memory_order_acq_rel);
    }

    return has_outdated_parts;
}

size_t StorageMergeTree::clearOldPartsFromFilesystem(bool force, bool with_pause_fail_point)
{
    /// Under `leader_election` the parts are removed only in the leadership epoch sampled BEFORE they are selected:
    /// see `clearPartsFromFilesystemImplMaybeInParallel`.
    std::optional<UInt64> cleanup_epoch;
    if (hasLeaderElection())
        cleanup_epoch = currentLeadershipEpoch();

    /// Under `leader_election` the other servers read the same parts, and their queries hold the parts where this
    /// server cannot see them. Every such server says in its reader file how recent its set of parts is and which
    /// outdated parts its queries still hold (see `MergeTreeLeaderElection`), and a part is removed only if no
    /// reader can still use it. The order of the three steps matters:
    ///  1. Stamp the parts that are outdated by now with the number of the latest write of the lease. A reader
    ///     that names a later write listed the storage after the part was replaced.
    ///  2. Only then list the reader files. A server writes its reader file before it lists the storage, so a
    ///     server that still considers a stamped part active is in this listing.
    ///  3. Select the parts. A part that became outdated after the first step has no stamp and waits for the next round.
    std::optional<MergeTreeLeaderElection::ReadersSnapshot> readers;
    OutdatedPartPredicate may_be_used_by_other_servers;
    if (leader_election_ptr)
    {
        if (!stampOutdatedPartsForReaders())
            return 0;

        try
        {
            readers = leader_election_ptr->scanReaders();
        }
        catch (...)
        {
            /// This runs inside partition DDL too, after its changes are committed, so it must not fail the query.
            /// Nothing is removed without knowing the readers; the next cleanup round retries.
            tryLogCurrentException(log, "Cannot read the reader files of the other servers, not removing old parts (leader_election)");
            return 0;
        }

        may_be_used_by_other_servers = [&readers](const DataPartPtr & part)
        {
            const UInt64 removal_lease_sequence = part->removal_lease_sequence.load(std::memory_order_acquire);
            return removal_lease_sequence == 0 || !readers->allowsRemoval(part->name, removal_lease_sequence);
        };
    }

    DataPartsVector parts_to_remove = grabOldParts(force, may_be_used_by_other_servers);
    if (parts_to_remove.empty())
        return 0;

    /// `grabOldParts` moved the whole batch to the `Deleting` state, and nothing selects a part in that state again.
    /// So until `clearPartsFromFilesystemAndRollbackIfError` takes the batch over, an exception thrown below must
    /// return to the `Outdated` state every part of the batch that is still `Deleting`, for a later round to retry.
    /// This also runs in the query of a partition command, under its memory limit, so the lookups of the
    /// directories and the allocations below can throw.
    auto roll_back_parts_that_are_still_deleting = [&]
    {
        auto lock = lockParts();
        for (const auto & part : parts_to_remove)
        {
            /// A part that `removePartsFinally` has taken out of the set is not rolled back.
            auto it = data_parts_by_info.find(part->info);
            if (it == data_parts_by_info.end() || it->get() != part.get() || part->getState() != DataPartState::Deleting)
                continue;

            modifyPartState(it, DataPartState::Outdated, lock);
            part->removal_state.store(DataPartRemovalState::REMOVE_ROLLED_BACK, std::memory_order_relaxed);
        }
    };

    DataPartsVector parts_with_own_directory;
    DataPartsVector parts_with_replaced_directory;
    try
    {
        if (with_pause_fail_point)
        {
            // storage_merge_tree_background_clear_old_parts_pause is set after grabOldParts intentionally
            // It allows the use case
            // - firstly SYSTEM ENABLE FAILPOINT storage_merge_tree_background_clear_old_parts_pause
            // - after do operation like merge / optimize final (operations like drop part / drop partition / truncate do not fit here, they remove old parts synchronously without timeout)
            // All parts which are dropped in that operations are not removed until failpoint is released
            // If we would set this failpoint before grabOldParts, it leads us to a case when
            // background thread already passed the failpoint but did not reach grabOldParts yet
            // if failpoint is enabled at that time, background thread could grab parts from those operations and remove them regardless enabled failpoint
            FailPointInjection::pauseFailPoint(FailPoints::storage_merge_tree_background_clear_old_parts_pause);
        }

        /// Re-check lease freshness at the actual deletion point, not only at the entry into the
        /// cleanup pass: selecting the parts above (and the pause point) can hold this thread past
        /// `leader_election_session_timeout`, and deleting the selected parts as a stale leader
        /// would destroy data the next leader still serves. Return the parts to the Outdated state
        /// so a later pass (as the leader) can retry.
        if (!canRunDestructiveCleanup() || (cleanup_epoch && currentLeadershipEpoch() != *cleanup_epoch))
        {
            LOG_WARNING(log, "Not removing {} old parts: the leader lease is no longer fresh, or the leadership epoch changed "
                "since they were selected (leader_election)", parts_to_remove.size());
            rollbackDeletingParts(parts_to_remove);
            return 0;
        }

        if (cleanup_epoch)
        {
            /// A part may outlive the directory it was loaded from: a cleanup rejected by the epoch fence above returns
            /// its parts to the `Outdated` state, possibly after the takeover scan of a later epoch, which reconciles
            /// only the parts that are not being removed. If an intermediate leader removed the directory and then
            /// reused its name for new data, removing the part would remove the new data. Its own directory is gone
            /// already, so it is only forgotten in memory.
            for (const auto & part : parts_to_remove)
            {
                std::optional<String> current_incarnation;
                if (part->shared_storage_incarnation)
                    current_incarnation = getPartSharedStorageIncarnation(*part);

                if (current_incarnation && *current_incarnation != *part->shared_storage_incarnation)
                    parts_with_replaced_directory.push_back(part);
                else
                    parts_with_own_directory.push_back(part);
            }

            if (!parts_with_replaced_directory.empty())
            {
                Strings names;
                for (const auto & part : parts_with_replaced_directory)
                    names.push_back(part->name);
                LOG_WARNING(log, "Forgetting {} old parts without removing them from the shared storage: their directories were "
                    "replaced by other ones with the same names (leader_election). Parts: [{}]",
                    names.size(), fmt::join(names, ", "));
                removePartsFinally(parts_with_replaced_directory);
            }
        }
    }
    catch (...)
    {
        roll_back_parts_that_are_still_deleting();
        throw;
    }

    /// With an epoch, every part of the batch went to one of the two lists above, and the parts whose directories
    /// were replaced are forgotten already.
    if (cleanup_epoch)
        parts_to_remove = std::move(parts_with_own_directory);

    clearPartsFromFilesystemAndRollbackIfError(parts_to_remove, "old", cleanup_epoch);

    /// This is needed to close files to avoid they reside on disk after being deleted.
    /// NOTE: we can drop files from cache more selectively but this is good enough.
    getContext()->clearMMappedFileCache();

    return parts_to_remove.size();
}

bool StorageMergeTree::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & query_metadata_snapshot,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr local_context)
{
    assertNotReadonly();
    stopDelayingMergesAfterStartup();

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);

    checkUniqueKeyOptimizeIsPossible(*metadata_snapshot, deduplicate);

    const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
    if (deduplicate && metadata_snapshot->hasProjections()
        && (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
                    "Please drop all projections manually before running the query, "
                    "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
                    getStorageID().getTableName());

    if (deduplicate)
    {
        if (deduplicate_by_columns.empty())
            LOG_DEBUG(log, "DEDUPLICATE BY all columns");
        else
            LOG_DEBUG(log, "DEDUPLICATE BY ('{}')", fmt::join(deduplicate_by_columns, "', '"));
    }

    /// `deduplicate_by_columns` were resolved against `query_metadata_snapshot`, an earlier read without `enable_shared_storage_snapshot_in_query`.
    if (deduplicate && !deduplicate_by_columns.empty() && query_metadata_snapshot
        && query_metadata_snapshot->getColumns().getNamesOfPhysical() != metadata_snapshot->getColumns().getNamesOfPhysical())
    {
        constexpr auto message = "Cannot OPTIMIZE table: {}";
        constexpr auto reason = "The table columns or projections changed while OPTIMIZE with DEDUPLICATE was running";
        LOG_INFO(log, message, reason);

        if (local_context->getSettingsRef()[Setting::optimize_throw_if_noop])
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, reason);

        return false;
    }

    auto txn = local_context->getCurrentTransaction();
    /// The merges run for this query, so it gets their counters.
    const ThreadGroupPtr query_thread_group = CurrentThread::getGroup();

    /// See `scheduleDataProcessingJob`.
    if (txn)
        waitForOutdatedPartsToBeLoaded();

    PreformattedMessage disable_reason;
    auto merge_mutate_executor = getContext()->getMergeMutateExecutor();

    if (!partition && final)
    {
        if (cleanup && this->merging_params.mode != MergingParams::Mode::Replacing)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE with CLEANUP table: only ReplacingMergeTree can be CLEANUP");

        if (cleanup && !(*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");

        DataPartsVector data_parts = getVisibleDataPartsVector(local_context);
        std::unordered_set<String> partition_ids_set;

        for (const DataPartPtr & part : data_parts)
            partition_ids_set.emplace(part->info.getPartitionId());

        const std::vector<String> partition_ids(partition_ids_set.begin(), partition_ids_set.end());
        const bool optimize_skip_merged_partitions = local_context->getSettingsRef()[Setting::optimize_skip_merged_partitions];

        /// OPTIMIZE FINAL assigns and runs the per-partition merges in parallel, so that merges for
        /// all partitions appear at once (e.g. in system.merges) instead of being processed one by
        /// one (issue #46770). Partitions are independent, so their merges can run concurrently.
        /// Explicit transactions take the sequential path: parallel merges would otherwise share a
        /// single transaction object, which is not designed for concurrent use.
        ///
        std::optional<PreformattedMessage> failure_reason;

        if (txn == nullptr && partition_ids.size() > 1)
        {
            /// Each task writes only its own slot, so no synchronization is needed for the results.
            /// A default-constructed std::expected holds a value (i.e. "assigned successfully").
            auto results = std::make_shared<std::vector<std::expected<void, PreformattedMessage>>>(partition_ids.size());

            /// Every helper first selects its partition and reserves an executor slot only when
            /// that selection found a real merge. Thus a fully merged table and no-op partitions
            /// neither wait for nor pin foreground merge capacity. A helper holds neither parts,
            /// disk space, nor an executor slot while it waits (see `merge`), so the number of
            /// helpers is bounded by the configured merge concurrency - the same bound that caps
            /// how many reserved slots can run at once - rather than by the capacity that happens
            /// to be free at this instant. Helpers pull partitions from a shared queue, so at most
            /// this many helper jobs exist regardless of the partition count.
            const size_t max_parallel_merges = std::min(
                {partition_ids.size(),
                 std::max<size_t>(1, std::min(merge_mutate_executor->getMaxTasksCount(), merge_mutate_executor->getMaxThreads()))});

            ThreadPool pool(
                CurrentMetrics::OptimizeFinalThreads,
                CurrentMetrics::OptimizeFinalThreadsActive,
                CurrentMetrics::OptimizeFinalThreadsScheduled,
                max_parallel_merges);
            ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGE_MUTATE);

            auto shared_partition_ids = std::make_shared<const std::vector<String>>(partition_ids);
            auto next_partition_index = std::make_shared<std::atomic<size_t>>(0);

            for (size_t helper = 0; helper < max_parallel_merges; ++helper)
            {
                /// Everything the task needs is captured by value (or by shared_ptr), so the task
                /// stays self-contained even if `enqueueAndKeepTrack` throws before it is tracked and
                /// stack unwinding starts before the runner waits (ThreadPoolCallbackRunnerLocal
                /// requires callbacks not to reference stack locals). `this` (the storage) and the
                /// merge inputs outlive any such task.
                runner.enqueueAndKeepTrack(
                    [this, results, shared_partition_ids, next_partition_index, deduplicate, deduplicate_by_columns, metadata_snapshot, cleanup, txn,
                     query_thread_group, optimize_skip_merged_partitions]
                    {
                        while (true)
                        {
                            const size_t i = next_partition_index->fetch_add(1);
                            if (i >= shared_partition_ids->size())
                                return;

                            PreformattedMessage partition_reason;
                            if (!merge(
                                    true,
                                    (*shared_partition_ids)[i],
                                    true,
                                    deduplicate,
                                    deduplicate_by_columns,
                                    metadata_snapshot,
                                    cleanup,
                                    txn,
                                    query_thread_group,
                                    partition_reason,
                                    optimize_skip_merged_partitions))
                                (*results)[i] = std::unexpected(std::move(partition_reason));
                        }
                    });
            }
            runner.waitForAllToFinishAndRethrowFirstError();

            for (auto & result : *results)
            {
                if (!result.has_value())
                {
                    failure_reason = std::move(result.error());
                    break;
                }
            }
        }
        else
        {
            for (const String & partition_id : partition_ids)
            {
                PreformattedMessage partition_reason;
                if (!merge(true, partition_id, true, deduplicate, deduplicate_by_columns, metadata_snapshot, cleanup, txn, query_thread_group, partition_reason,
                           optimize_skip_merged_partitions))
                {
                    failure_reason = std::move(partition_reason);
                    break;
                }
            }
        }

        if (failure_reason)
        {
            constexpr auto message = "Cannot OPTIMIZE table: {}";
            LOG_INFO(log, message, failure_reason->text);

            if (local_context->getSettingsRef()[Setting::optimize_throw_if_noop])
                throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, failure_reason->text);

            return false;
        }
    }
    else
    {
        String partition_id;
        if (partition)
            partition_id = getPartitionIDFromQuery(partition, local_context);

        if (!merge(
                true,
                partition_id,
                final,
                deduplicate,
                deduplicate_by_columns,
                metadata_snapshot,
                cleanup,
                txn,
                query_thread_group,
                disable_reason,
                local_context->getSettingsRef()[Setting::optimize_skip_merged_partitions]))
        {
            constexpr auto message = "Cannot OPTIMIZE table: {}";
            LOG_INFO(log, message, disable_reason.text);

            if (local_context->getSettingsRef()[Setting::optimize_throw_if_noop])
                throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, disable_reason.text);

            return false;
        }
    }

    return true;
}

namespace
{

auto getNameWithState(const auto & parts)
{
    return std::views::transform(parts, [](const auto & p)
    {
        return p->getNameWithState();
    });
}

}

// Same as stopMergesAndWait, but waits only for merges and mutations of parts belonging to a certain partition.
ActionLock StorageMergeTree::stopMergesAndWaitForPartition(String partition_id)
{
    LOG_DEBUG(log, "StorageMergeTree::stopMergesAndWaitForPartition partition_id: `{}`", partition_id);

    std::unique_lock lock(currently_processing_in_background_mutex);

    /// Asks to complete merges and does not allow them to start.
    /// This protects against "revival" of data for a removed partition after completion of merge.
    auto merge_blocker = merger_mutator.merges_blocker.cancelForPartition(partition_id);

    /// Wait for tagged parts in any state: a merge with a transaction outdates its sources before it commits
    /// and untags them (`MergePlainMergeTreeTask::finish`), and its uncommitted result cannot be dropped
    /// non-transactionally.
    const auto count_merging_in_partition = [&]
    {
        size_t count = 0;
        for (const auto & part : currently_merging_mutating_parts)
            count += part->info.getPartitionId() == partition_id;
        return count;
    };

    LOG_DEBUG(log, "StorageMergeTree::stopMergesAndWaitForPartition all mutating parts: {} ({} items)",
        fmt::join(getNameWithState(currently_merging_mutating_parts), ", "), currently_merging_mutating_parts.size());

    while (size_t still_merging = count_merging_in_partition())
    {
        LOG_DEBUG(log, "StorageMergeTree::stopMergesAndWaitForPartition Waiting for currently running merges ({} {} parts are merging right now)",
            fmt::join(getNameWithState(currently_merging_mutating_parts), ", "), still_merging);

        if (std::cv_status::timeout == currently_processing_in_background_condition.wait_for(
            lock, std::chrono::seconds(DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC)))
        {
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout while waiting for already running merges");
        }
    }

    LOG_DEBUG(log, "StorageMergeTree::stopMergesAndWaitForPartition done waiting, still merging {} ({} items)",
              fmt::join(getNameWithState(currently_merging_mutating_parts), ", "), currently_merging_mutating_parts.size());
    return merge_blocker;
}

ActionLock StorageMergeTree::stopMergesAndWait()
{
    /// TODO allow to stop merges in specific partition only (like it's done in ReplicatedMergeTree)
    std::unique_lock lock(currently_processing_in_background_mutex);

    /// Asks to complete merges and does not allow them to start.
    /// This protects against "revival" of data for a removed partition after completion of merge.
    auto merge_blocker = merger_mutator.merges_blocker.cancel();

    while (!currently_merging_mutating_parts.empty())
    {
        LOG_DEBUG(log, "Waiting for currently running merges ({} parts are merging right now)",
            currently_merging_mutating_parts.size());

        if (std::cv_status::timeout == currently_processing_in_background_condition.wait_for(
            lock, std::chrono::seconds(DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC)))
        {
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout while waiting for already running merges");
        }
    }

    return merge_blocker;
}

MergeTreeDataPartPtr StorageMergeTree::outdatePart(MergeTreeTransaction * txn, const String & part_name, bool force, bool clear_without_timeout)
{
    if (force)
    {
        /// Forcefully stop merges and make part outdated
        auto merge_blocker = stopMergesAndWait();
        auto parts_lock = lockParts();
        auto part = getPartIfExistsUnlocked(part_name, {MergeTreeDataPartState::Active}, parts_lock);
        if (!part)
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} not found, won't try to drop it.", part_name);

        removePartsFromWorkingSet(txn, {part}, clear_without_timeout, parts_lock);
        return part;
    }

    /// Wait merges selector
    std::unique_lock lock(currently_processing_in_background_mutex);
    auto parts_lock = lockParts();

    auto part = getPartIfExistsUnlocked(part_name, {MergeTreeDataPartState::Active}, parts_lock);
    /// It's okay, part was already removed
    if (!part)
        return nullptr;

    /// Part will be "removed" by merge or mutation, it's OK in case of some
    /// background cleanup processes like removing of empty parts.
    if (currently_merging_mutating_parts.contains(part))
        return nullptr;

    removePartsFromWorkingSet(txn, {part}, clear_without_timeout, parts_lock);
    return part;
}

void StorageMergeTree::detachPartAfterFailedFsync(const DataPartPtr & part)
{
    /// Merges and mutations select the parts under this mutex, so the part cannot be selected while it is detached.
    std::lock_guard lock(currently_processing_in_background_mutex);

    /// A merge or a mutation that is already running has read the data of the part, and the resulting part
    /// replaces it. The in-memory record of the failed files still fails the inserts that rely on them.
    if (part->getState() != DataPartState::Active || currently_merging_mutating_parts.contains(part))
    {
        LOG_WARNING(log, "The fsync of part {} failed, but it is not detached, because it is {}",
            part->name, currently_merging_mutating_parts.contains(part) ? "being merged or mutated" : part->stateString());
        return;
    }

    /// The deduplication record is removed first: if detaching fails afterwards, a retry of the insert duplicates the data,
    /// but if it were the other way around, a retry would be acknowledged without the data.
    /// The removal is synced before detaching for the same reason: otherwise, after a power loss, the detach could be durable
    /// while the old deduplication record is restored. If the sync fails, the part is not detached.
    /// A leadership reacquisition under `leader_election` can replace `deduplication_log` concurrently.
    if (auto current_deduplication_log = getDeduplicationLog())
        current_deduplication_log->dropPart(part->info, /*sync_to_disk=*/ true);

    forcefullyMovePartToDetachedAndRemoveFromMemory(part, "fsync-failed");
}

void StorageMergeTree::dropPartsNoWaitNoThrow(const Strings & part_names)
{
    /// A leadership reacquisition under `leader_election` can replace `deduplication_log` concurrently.
    auto current_deduplication_log = getDeduplicationLog();

    bool outdated_any = false;
    for (const auto & part_name : part_names)
    {
        if (auto part = outdatePart(NO_TRANSACTION_RAW, part_name, /*force=*/ false, /*clear_without_timeout=*/ false))
        {
            if (current_deduplication_log)
                current_deduplication_log->dropPart(part->info);
            outdated_any = true;
        }
        /// Else nothing to do, part was removed in some different way
    }

    /// Once per batch: each call scans all outdated parts.
    if (outdated_any)
        clearOldPartsFromFilesystem();
}

size_t StorageMergeTree::dropPartsSelectedByCleanup(DataPartsVector && parts, UInt64 cleanup_epoch, bool only_empty)
{
    if (!leader_election_ptr)
        return MergeTreeData::dropPartsSelectedByCleanup(std::move(parts), cleanup_epoch, only_empty);

    if (parts.empty())
        return 0;

    /// Under `leader_election` a part is dropped only if all of this holds at the moment it is retired, under the
    /// lock of the parts:
    ///  - this server holds a fresh lease, in the leadership epoch the parts were selected in (`cleanup_epoch`);
    ///  - its name still resolves to the selected part itself, and the part is still what the cleanup looks for.
    /// A name is not enough: this runs after a partition DDL too, with none of its locks, so the cleanup can be
    /// suspended across a loss and a reacquisition of the leadership. The leader in between may have removed the
    /// empty part, restarted with an empty table, so that the block numbers start again, and written new data into
    /// a part with the same name. This server loads that part on its next takeover, and a cleanup that resolved the
    /// name again would retire the new data, for the removal of the outdated parts to delete it in the new epoch.
    ///
    /// The deduplication log is the one loaded in `cleanup_epoch` for the same reason: the block ids are dropped by
    /// the part info, and in the log of another epoch they may belong to the new data. A log is published only after
    /// the takeover scan of its epoch, so the parts checked below are the ones that scan reconciled with the storage.
    const auto [current_deduplication_log, current_deduplication_log_epoch] = getDeduplicationLogAndEpoch();
    if (!current_deduplication_log || current_deduplication_log_epoch != cleanup_epoch)
    {
        LOG_INFO(log, "Not removing {} {} parts: the deduplication log of the leadership epoch they were selected in ({}) "
            "is not the current one; the parts are left to a later cleanup (leader_election)",
            parts.size(), only_empty ? "empty" : "unused patch", cleanup_epoch);
        return 0;
    }

    enum class Verdict : uint8_t
    {
        Drop,
        Skip,
        Stop,
    };

    /// `simulate_stale_lease` gates the test hook so that the simulated staleness fires only after the first part
    /// was actually dropped (the failpoint is global, but must only fire for the table under test).
    auto check = [&](const DataPartPtr & part, bool simulate_stale_lease, DataPartsLock & parts_lock)
    {
        /// The lease first, the epoch second: an acquisition increments the epoch before it publishes the leadership,
        /// so a lease that is fresh because of a later acquisition is always seen together with its own epoch.
        bool lease_went_stale = !canRunDestructiveCleanup() || currentLeadershipEpoch() != cleanup_epoch;
        if (simulate_stale_lease)
            fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_clear_empty_parts, { lease_went_stale = true; });
        if (lease_went_stale)
            return Verdict::Stop;

        /// The part was removed in some different way, or replaced by another part with the same name.
        if (getPartIfExistsUnlocked(part->name, {DataPartState::Active}, parts_lock) != part)
            return Verdict::Skip;

        if (only_empty)
        {
            if (part->rows_count != 0)
                return Verdict::Skip;

            /// First remove all covered parts, then remove the covering empty part. Under
            /// `leader_election` the active empty covering part is the durable tombstone
            /// for the outdated parts it covers: if some covered part is still on the shared
            /// storage (for example, a reader still holds it, or its delete rolled back after
            /// an I/O error), dropping the covering part now would let the old part be loaded
            /// again on the next ATTACH or leader takeover — undoing the TRUNCATE /
            /// DROP PARTITION / REPLACE PARTITION that produced the empty part. This mirrors
            /// the `EMPTY_PART_COVERS_OTHER_PARTS` invariant in `grabOldParts`; the skipped
            /// parts are retried on the next cleanup round. Dropping the covering part once the
            /// covered parts are gone is safe for the other replicas: `loadNewlyAppearedParts`
            /// retires active parts that vanished from the shared storage
            /// (`retirePartsVanishedFromStorage`), so the retirement converges without the
            /// tombstone. Without `leader_election` the
            /// empty part is dropped right away, as before: keeping it active until the
            /// covered parts are gone would change the long-standing visible behavior of
            /// ordinary tables (an extra active part lingering after TRUNCATE or DETACH).
            /// The outdated parts that are still being loaded after a restart are not known yet, as in `grabOldParts`:
            /// a covered part among them would become active again on a follower that has loaded this part as
            /// `Outdated` before (`loadNewlyAppearedParts` looks below an outdated covering part).
            if (!outdated_data_parts_loading_finished.load() || hasCoveredRetiredParts(part, parts_lock))
            {
                LOG_TRACE(log, "Not dropping empty part {}: it still covers outdated parts that were not removed or not loaded yet", part->name);
                return Verdict::Skip;
            }
        }

        return Verdict::Drop;
    };

    const size_t num_parts = parts.size();
    size_t dropped = 0;

    auto log_stop = [&]
    {
        LOG_INFO(log, "Stopping the removal of {} parts after {} of {}: the leadership lease went stale, "
            "or the leadership epoch changed since they were selected; the remaining parts are left to the current leader "
            "(leader_election)", only_empty ? "empty" : "unused patch", dropped, num_parts);
    };

    for (auto & selected_part : parts)
    {
        /// Released at the end of the iteration: the cleanup of the outdated parts below
        /// does not remove a part that somebody else holds.
        const DataPartPtr part = std::move(selected_part);

        /// Each drop below persists removal metadata and a dedup-log `DROP` record before the
        /// filesystem cleanup at the end re-checks the lease, so the freshness is re-checked per
        /// part: a lease that goes stale in the middle of the loop must leave the remaining parts to
        /// the current leader instead of mutating shared metadata under the stale lease.
        Verdict verdict = Verdict::Skip;
        {
            auto parts_lock = lockParts();
            verdict = check(part, /*simulate_stale_lease=*/ dropped > 0, parts_lock);
        }

        if (verdict == Verdict::Stop)
        {
            log_stop();
            break;
        }
        if (verdict == Verdict::Skip)
            continue;

        /// Update the shared deduplication log BEFORE retiring the part.
        /// This path drops only empty covering parts and unused patch parts, so the covered block
        /// ids always refer to data that is already gone and dropping them early is consistent.
        /// The reverse order has a failover hole: once the part is outdated, the background cleanup
        /// eventually removes it from shared storage even when the deduplication-log write below
        /// failed its lease re-check, and with the covering part gone the next leader's post-`load`
        /// reconciliation can no longer see that the surviving block ids belong to dropped data.
        /// Writing the records first fails closed instead: if the lease re-check inside `dropPart`
        /// throws, the part stays active and this cleanup is simply retried later.
        ///
        /// Durably: the part is the tombstone that lets the next leader reconcile `ADD` records whose `DROP` records were
        /// lost, so it is removed only once the removal is known to be on storage. If some records of the log may be lost,
        /// the tombstone stays until a later leadership epoch reloads and reconciles the log.
        try
        {
            current_deduplication_log->dropPart(part->info, /*sync_to_disk=*/ true);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format(
                "Cannot update the deduplication log before dropping part {}; leaving the part to a later cleanup", part->name));
            continue;
        }

        /// The retirement. The lock of the parts was released for the write above, so everything is checked again
        /// under the lock that the part is retired under: the lease, the epoch, the identity of the part.
        {
            /// Wait merges selector
            std::unique_lock lock(currently_processing_in_background_mutex);
            auto parts_lock = lockParts();

            verdict = check(part, /*simulate_stale_lease=*/ false, parts_lock);

            /// Part will be "removed" by merge or mutation, it's OK in case of some
            /// background cleanup processes like removing of empty parts.
            if (verdict == Verdict::Drop && currently_merging_mutating_parts.contains(part))
                verdict = Verdict::Skip;

            if (verdict == Verdict::Drop)
            {
                removePartsFromWorkingSet(NO_TRANSACTION_RAW, {part}, /*clear_without_timeout=*/ false, parts_lock);
                ++dropped;
            }
        }

        if (verdict == Verdict::Stop)
        {
            log_stop();
            break;
        }
    }

    parts.clear();

    /// Once per batch: each call scans all outdated parts.
    if (dropped)
        clearOldPartsFromFilesystem();

    return dropped;
}

void StorageMergeTree::dropDeduplicationOfRolledBackPart(const IMergeTreeDataPart & part)
{
    /// Keep the log object captured: under `leader_election` a leadership reacquisition can replace `deduplication_log`.
    if (auto current_deduplication_log = getDeduplicationLog())
        dropDeduplicationOfRolledBackPartFromLog(*current_deduplication_log, part, /*sync_to_disk=*/ false);
}

void StorageMergeTree::dropDeduplicationOfRolledBackPartFromLog(MergeTreeDeduplicationLog & from_log, const IMergeTreeDataPart & part, bool sync_to_disk)
{
    /// Only the part's own entries: a rolled back merge or mutation must keep the entries of its committed sources.
    from_log.dropPart(part.info, sync_to_disk, /*include_covered_parts=*/ false);
}

struct FutureNewEmptyPart
{
    MergeTreePartInfo part_info;
    MergeTreePartition partition;
    std::string part_name;
    /// Metadata of the source part being covered; see `MergeTreeData::createEmptyPart`.
    StorageMetadataPtr metadata_snapshot;
    std::optional<PatchPartIndex> patch_part_index;

    StorageMergeTree::MutableDataPartPtr data_part;
};

using FutureNewEmptyParts = std::vector<FutureNewEmptyPart>;

static Strings getPartsNames(const FutureNewEmptyParts & parts)
{
    Strings part_names;
    for (const auto & p : parts)
        part_names.push_back(p.part_name);
    return part_names;
}

static FutureNewEmptyParts initCoverageWithNewEmptyParts(const DataPartsVector & old_parts)
{
    FutureNewEmptyParts future_parts;

    for (const auto & old_part : old_parts)
    {
        future_parts.emplace_back();
        auto & new_part = future_parts.back();

        new_part.part_info = old_part->info;
        new_part.part_info.level += 1;
        new_part.partition = old_part->partition;
        new_part.part_name = old_part->getNewName(new_part.part_info);
        new_part.metadata_snapshot = MergeTreeData::getMetadataSnapshotForEmptyPart(*old_part);

        if (old_part->info.isPatch())
            new_part.patch_part_index = old_part->getPatchPartIndex().cloneEmpty();
    }

    return future_parts;
}

static std::pair<StorageMergeTree::MutableDataPartsVector, std::vector<scope_guard>> createEmptyDataParts(
    MergeTreeData & data, FutureNewEmptyParts & future_parts, const MergeTreeTransactionPtr & txn)
{
    std::pair<StorageMergeTree::MutableDataPartsVector, std::vector<scope_guard>> data_parts;
    for (auto & part: future_parts)
    {
        auto [new_data_part, tmp_dir_holder] = data.createEmptyPart(part.part_info, part.partition, part.part_name, part.metadata_snapshot, txn, std::move(part.patch_part_index));
        data_parts.first.emplace_back(std::move(new_data_part));
        data_parts.second.emplace_back(std::move(tmp_dir_holder));
    }
    return data_parts;
}


void StorageMergeTree::removeRolledBackEmptyPartsAndRethrow(MutableDataPartsVector & new_parts, Transaction & transaction)
{
    /// Without a transaction nothing on disk marks the empty parts as rolled back. If they stayed on disk until
    /// the background cleanup, a restart would load them as covering parts and resurrect the failed operation,
    /// and a merge of the parts inside their ranges would write a part intersecting them, so the table could not
    /// be loaded. The cleanup cannot remove them earlier, because an empty part waits for the outdated parts in
    /// its range, which it never covered. So remove them right away. With a transaction, the rolled back
    /// creation CSN is stored on disk, and the transaction itself takes care of its parts.
    /// The removal renames the part directory to `delete_tmp_` first, and such directories are not loaded, so only
    /// a failure of that rename leaves a part to be loaded. No marker could be written to the disk in that case
    /// either, so report the parts that stay on disk loudly instead of pretending the restart is safe.
    if (!transaction.getMergeTreeTransaction())
    {
        Strings not_removed_parts;

        /// Under `leader_election` the undo of the publish leaves in place the parts that this node may no longer
        /// take back, because the next leader may have adopted them (see `Transaction::undoPublishedRenames`). They
        /// leave the working set like the others, but their directories must not be removed below either. They are
        /// put after the first `num_parts_to_remove` parts while the transaction still knows them: the rollback
        /// forgets it. Nothing is allocated for that, so it cannot fail, and a part that was set aside stays there.
        size_t num_parts_to_remove = new_parts.size();
        auto set_aside_parts_left_in_place = [&]() noexcept
        {
            auto first_left_in_place = std::partition(
                new_parts.begin(), new_parts.begin() + static_cast<std::ptrdiff_t>(num_parts_to_remove),
                [&](const MutableDataPartPtr & part) { return !part || !transaction.isAbandonedPublishedPart(part); });
            num_parts_to_remove = static_cast<size_t>(first_left_in_place - new_parts.begin());
        };

        try
        {
            /// The rollback does the undo itself, but then it is too late to ask which parts were left in place.
            transaction.undoPublishedRenames();
            set_aside_parts_left_in_place();
            transaction.rollback();
        }
        catch (...)
        {
            tryLogCurrentException(log, "while rolling back the empty parts");

            /// `rollback` can throw before it moves the parts out of `PreActive`, e.g. when storing the rolled back
            /// creation CSN fails. Evict such parts from the working set directly, so that they do not leak there
            /// (counted by the size limits, awaited by `preactive_parts_cv` waiters) and can be removed below.
            /// Clear the transaction as well, otherwise its destructor would roll back the parts again.
            DataPartsVector preactive_parts;
            {
                auto parts_lock = lockParts();
                for (const auto & part : new_parts)
                    if (part && part->getState() == DataPartState::PreActive)
                        preactive_parts.push_back(part);
                removePartsFromWorkingSetImmediatelyAndSetTemporaryState(preactive_parts, parts_lock);
                /// Once more, before the transaction forgets them, so that it holds wherever the exception came from.
                set_aside_parts_left_in_place();
                transaction.clear();
            }
            preactive_parts_cv.notify_all();
        }
        for (size_t i = 0; i < num_parts_to_remove; ++i)
        {
            auto & part = new_parts[i];
            if (!part)
                continue;
            String part_name = part->name;

            /// `createEmptyPart` opened a part storage transaction, which is still active unless `commit` reached it.
            /// On object storage its operations and uploaded blobs are only staged, so the removal below would not see
            /// them and they would be stranded. Undo it first (it is a no-op for an already committed transaction).
            try
            {
                part->getDataPartStorage().undoTransaction();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("while undoing the transaction of the rolled back empty part {}", part_name));
            }

            try
            {
                if (!tryRemovePartImmediately(std::move(part)))
                    not_removed_parts.push_back(part_name);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("while removing the rolled back empty part {}", part_name));
                not_removed_parts.push_back(part_name);
            }
        }
        if (!not_removed_parts.empty())
        {
            /// Put the warning into the error returned to the client as well, because only a manual detach fixes it.
            auto warning = PreformattedMessage::create("Cannot remove the rolled back empty parts {}. They stay on disk and will be loaded as covering"
                " parts after a restart, which can make the table fail to load. Detach them manually.",
                fmt::join(not_removed_parts, ", "));
            LOG_ERROR(log, warning);
            try
            {
                throw;
            }
            catch (Exception & e)
            {
                e.addMessage(warning.text);
                throw;
            }
            catch (...)
            {
                throw Exception(getCurrentExceptionCode(), "{}. {}", getCurrentExceptionMessage(false), warning.text);
            }
        }
    }
    throw;
}


DataPartsVector StorageMergeTree::renameAndCommitEmptyParts(
    MutableDataPartsVector & new_parts, Transaction & transaction, UInt64 admission_epoch, bool remove_covered_parts_immediately)
{
    DataPartsVector covered_parts;
    size_t next_part_index = 0;

    /// The covering empty parts are published one rename at a time; arm the fence so that each
    /// individual rename is checked and a lease lost in the middle of the batch undoes the
    /// renames already done (see `Transaction::renameParts`).
    if (leader_election_ptr)
        transaction.setPublishFenceEpoch(admission_epoch);

    auto timeout_ms = getContext()->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds();
    QueryStatusPtr query_status;
    if (auto query_context = CurrentThread::tryGetQueryContext())
        query_status = query_context->getProcessListElementSafe();
    Stopwatch watch;
    do
    {
        try
        {
            auto part_lock = lockParts();
            while (next_part_index < new_parts.size())
            {
                auto & part = new_parts.at(next_part_index);
                DataPartsVector covered_parts_by_one_part
                    = renameTempPartAndReplaceUnlocked(part, part_lock, transaction, /*rename_in_transaction=*/true);

                if (covered_parts_by_one_part.size() > 1)
                    LOG_INFO(log, "Part {} covers {} parts instead of the expected 1."
                        " This is possible if a concurrent merge was rolled back after stopMergesAndWait returned.",
                        part->name, covered_parts_by_one_part.size());

                std::move(covered_parts_by_one_part.begin(), covered_parts_by_one_part.end(), std::back_inserter(covered_parts));
                ++next_part_index;
            }
            break;
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::PART_IS_TEMPORARILY_LOCKED)
                throw;

            if (Int64(watch.elapsedMilliseconds()) >= timeout_ms)
                throw;

            auto & part = new_parts[next_part_index];
            LOG_INFO(log, "Part {} is temporarily locked, will clear old parts and retry.", part->name);
        }

        /// Nothing else ends the retries on KILL QUERY or max_execution_time, and there is no partial result to return.
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);

        clearOldPartsFromFilesystem();
        sleepForMilliseconds(200);
    } while (true);

    /// The rename below is the first write that publishes the covering empty parts into the
    /// (possibly shared) storage prefix. A lease lost during `stopMergesAndWait` or the empty-part
    /// preparation above must fail closed here, before anything becomes visible to the new leader.
    DataPartsVector removed_parts;
    try
    {
        assertWritableLeaderAtEpoch(admission_epoch);
        /// Inside the batch the fence is re-checked before each rename, and the renames already
        /// done are undone if the lease goes stale in the middle, so on a failure here nothing of
        /// this DDL is left under a persistent name either.
        transaction.renameParts();

        /// The parts are already renamed on disk, so the rollback has to deal with them, as when committing their metadata fails.
        fiu_do_on(FailPoints::mt_throw_after_renaming_empty_parts,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after renaming empty parts");
        });

        /// `covered_parts` above is only the precommit selection: `commit` reacquires the parts lock
        /// and recomputes the covered set, so it is the only authoritative answer to "what was
        /// removed". Everything below -- and the clone to `detached/` made by the callers -- must
        /// use that answer, otherwise a concurrently appearing covering part makes us report,
        /// undelay and detach a part that is still active.
        ///
        /// The commit is inside the fenced scope as well: it re-checks the epoch itself and undoes
        /// the renames above on any failure, so its exception must run the same cleanup as a
        /// failure of the publish.
        removed_parts = transaction.commit();
    }
    catch (...)
    {
        if (leader_election_ptr)
        {
            /// The covering parts are no longer under their persistent names, and those names are
            /// deterministic (covered part with `level + 1`). A regular rollback would leave them in
            /// the working set as Outdated with storage still pointing at the `tmp_empty_*` directory;
            /// a later retry of the same DDL on the same partition re-creates that exact directory,
            /// and the lazy cleanup of the zombie would then destroy the retry's live part storage.
            /// Remove them from the working set entirely: they were never visible to anyone.
            /// As in `movePartitionToTable`: the publish is taken back first, and the parts that it leaves in place
            /// (`getAbandonedPublishedParts`, read before the rollback clears the journal) keep their persistent names,
            /// so they must not get temporary ownership below.
            transaction.undoPublishedRenames();
            const auto abandoned_parts = transaction.getAbandonedPublishedParts();
            transaction.rollbackPartsToTemporaryState();
            /// Restore temporary ownership (cleared by `preparePartForCommit`) so the destructors
            /// remove the never-published directories instead of leaving stale leftovers.
            for (auto & part : new_parts)
                if (std::find(abandoned_parts.begin(), abandoned_parts.end(), part) == abandoned_parts.end())
                    part->is_temp = true;
            throw;
        }

        /// Ok: the function rethrows the current exception.
        removeRolledBackEmptyPartsAndRethrow(new_parts, transaction);
    }

    LOG_INFO(log, "Removed {} parts out of the {} selected by covering them with empty {} parts. With txn {}.",
             removed_parts.size(), covered_parts.size(), new_parts.size(), transaction.getTID());

    /// Remove covered parts without waiting for old_parts_lifetime seconds.
    if (remove_covered_parts_immediately)
        for (auto & part : removed_parts)
            part->remove_time.store(0, std::memory_order_relaxed);

    dropDeduplicationLogParts(removed_parts, admission_epoch);

    return removed_parts;
}

void StorageMergeTree::clonePartsToDetached(const DataPartsVector & parts, ContextPtr query_context, UInt64 admission_epoch)
{
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);

    for (const auto & part : parts)
    {
        /// The clone writes into the shared `detached/` namespace, so it is fenced like any other
        /// shared write. The removal is already committed at this point; a node that lost
        /// leadership since the admission must stop here instead of writing next to the names the
        /// new leader may concurrently `ATTACH` or `DROP DETACHED`.
        UInt64 epoch_to_check = admission_epoch;
        fiu_do_on(FailPoints::merge_tree_leader_election_stale_epoch_before_detached_clone,
        {
            if (leader_election_ptr)
                epoch_to_check = admission_epoch >= 1 ? admission_epoch - 1 : admission_epoch + 1;
        });
        try
        {
            assertWritableLeaderAtEpoch(epoch_to_check);
        }
        catch (Exception & e)
        {
            e.addMessage("The parts are already removed from the table; part {} and the parts after it were not copied to `detached/`", part->name);
            throw;
        }

        String part_dir = part->getDataPartStorage().getPartDirectory();
        LOG_INFO(log, "Detaching {}", part_dir);
        auto holder = getTemporaryPartDirectoryHolder(String(DETACHED_DIR_NAME) + "/" + part_dir);

        if (!leader_election_ptr)
        {
            part->makeCloneInDetached("", metadata_snapshot, /*disk_transaction*/ {});
            continue;
        }

        /// Under `leader_election` the copy becomes a detached part in two steps.
        ///
        /// The files of the part are copied one after another, by the name of its directory. If this node stalls
        /// in the middle for longer than its lease, another leader may remove the part and reuse its name for
        /// other data, and the rest of the files would be taken from the other part: the copy would be a mix that
        /// `ATTACH` accepts, because loading a part compares the sizes of the files, not their contents. So the
        /// copy is first written under a name that `ATTACH PARTITION` does not take (`clone_...`). Then the source
        /// is checked: its storage is bound to its directory (see `IDataPartStorage::pinSharedStorageIdentity`),
        /// an identity never comes back to a name, so if the name still refers to that directory after everything
        /// is copied, every file was taken from it. Only then, and only if this node still leads in the epoch of
        /// the command, the copy is renamed to the name of a detached part.
        ///
        /// If a check fails, the copy stays under the `clone_` name. It is not removed: this node may no longer
        /// be the leader, and it must not remove anything by name then.
        ///
        /// The `clone_` name is the one of a repeated attempt, `clone_<part>_try<N>`, with a random number: no other
        /// command, on this node or on another one, writes under it. With a name that the next leader would use
        /// too, a former leader that continues its copy after a stall could put its files into the copy of the next
        /// leader. And if that fails, the copy removes its destination by name, which this node may still resolve
        /// to the directory that the next leader has already renamed to a detached part (a rename keeps the
        /// directory, and this node sees the rename only after it refreshes its view of the disk). The removal of a
        /// failed copy is fenced as well (see `MergeTreeData::getRemovalGuardOfFailedCopy`), but the fence is a check
        /// followed by an action, while such a name cannot refer to a directory of another command at all.
        const String clone_path = pathToGenericString(fs::path(DETACHED_DIR_NAME)
            / fmt::format("clone_{}{}{}", pathToGenericString(fs::path(part_dir).filename()), DetachedPartInfo::TRY_N_SUFFIX, thread_local_rng()));
        auto clone_holder = getTemporaryPartDirectoryHolder(clone_path);
        part->makeCloneAt(clone_path, /*disk_transaction*/ {});

        try
        {
            part->getDataPartStorage().assertSharedStorageIdentityUnchanged();
            assertWritableLeaderAtEpoch(admission_epoch);
        }
        catch (Exception & e)
        {
            e.addMessage("The parts are already removed from the table; the copy of part {} was left in `{}`, which is not a detached part, "
                "and the parts after it were not copied to `detached/`", part->name, clone_path);
            throw;
        }

        const auto detached_path = part->getRelativePathForDetachedPart("", /* broken= */ false);
        chassert(detached_path);
        auto disk = getStoragePolicy()->getDiskByName(part->getDataPartStorage().getDiskName());
        disk->moveDirectory(
            pathToGenericString(fs::path(relative_data_path) / clone_path),
            pathToGenericString(fs::path(relative_data_path) / *detached_path));
    }
}

void StorageMergeTree::checkPartsCanBeClonedToDetached(const DataPartsVector & parts)
{
    for (const auto & part : parts)
        part->checkCanPickNameInDetached("");
}

void StorageMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::truncate");

    /// Capture the leadership epoch before the admission gate (same ordering as `write`); it is
    /// re-checked immediately before the covering empty parts are published.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();

    /// A transaction removes the parts with no covering part to carry their delete bitmaps, so UNIQUE KEY refuses
    /// TRUNCATE there.
    if (hasUniqueKey())
        throwIfInsideTransaction(query_context->getCurrentTransaction(), "TRUNCATE");

    {
        /// Asks to complete merges and does not allow them to start.
        /// This protects against "revival" of data for a removed partition after completion of merge.
        waitForOutdatedPartsToBeLoaded();
        auto merge_blocker = stopMergesAndWait();

        Stopwatch watch;
        ProfileEventsScope profile_events_scope;

        const bool remove_parts_immediately = query_context->getSettingsRef()[Setting::truncate_removes_parts_immediately];

        auto txn = query_context->getCurrentTransaction();
        throwIfTransactionalPartitionOpUnderLeaderElection(txn, "TRUNCATE");
        if (txn)
        {
            DataPartsVector parts_to_remove;
            {
                auto data_parts_lock = lockParts();
                parts_to_remove = getVisibleDataPartsVectorUnlocked(query_context, data_parts_lock);
                removePartsFromWorkingSet(txn.get(), parts_to_remove, /*clear_without_timeout=*/ remove_parts_immediately, data_parts_lock);
            }
            dropPartsImpl(std::move(parts_to_remove), /*detach=*/ false, query_context, admission_epoch);
        }
        else
        {
            MergeTreeData::Transaction transaction(*this, txn.get());

            auto operation_data_parts_lock = lockOperationsWithParts();

            auto parts = getVisibleDataPartsVector(query_context);

            /// Do not remove parts whose creating transaction has not committed yet:
            /// removing such a part would discard a write that may still commit.
            /// Only needed when transactions are in use; otherwise every part is already committed.
            if (transactions_enabled.load(std::memory_order_relaxed))
                std::erase_if(parts, [](const auto & part) { return !part->version->isVisible(Tx::MaxCommittedCSN, Tx::EmptyTID); });

            auto future_parts = initCoverageWithNewEmptyParts(parts);

            LOG_TEST(log, "Made {} empty parts in order to cover {} parts. Empty parts: {}, covered parts: {}. With txn {}",
                     future_parts.size(), parts.size(),
                     fmt::join(getPartsNames(future_parts), ", "), fmt::join(getPartsNames(parts), ", "),
                     transaction.getTID());

            auto [new_data_parts, tmp_dir_holders] = createEmptyDataParts(*this, future_parts, txn);
            renameAndCommitEmptyParts(new_data_parts, transaction, admission_epoch, remove_parts_immediately);

            PartLog::addNewParts(query_context, PartLog::createPartLogEntries(new_data_parts, watch.elapsed(), profile_events_scope.getSnapshot()));

            LOG_INFO(log, "Truncated table with {} parts by replacing them with new empty {} parts. With txn {}",
                     parts.size(), future_parts.size(),
                     transaction.getTID());
        }
    }

    clearDataAfterPartitionDDL("TRUNCATE", /*with_mutations=*/ true, admission_epoch);
}

void StorageMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    /// See the comment in `truncate` — same admission-epoch fence for the empty-part publish.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();
    {
        /// Asks to complete merges and does not allow them to start.
        /// This protects against "revival" of data for a removed partition after completion of merge.
        auto merge_blocker = stopMergesAndWait();

        /// Only the base part is detached; the pending patch is left behind, so re-attaching would
        /// silently revert the update. Reject instead (same guard as the Replicated engine).
        if (detach && supportsPatchParts())
        {
            if (auto part = getPartIfExists(part_name, {MergeTreeDataPartState::Active}))
            {
                auto patch_parts = getPatchPartsVectorForPartition(part->info.getPartitionId());
                assertNoPatchesForParts({part}, patch_parts, "DETACH PART " + part_name);
            }
        }

        Stopwatch watch;
        ProfileEventsScope profile_events_scope;

        const bool remove_parts_immediately = query_context->getSettingsRef()[Setting::drop_partition_removes_parts_immediately];

        /// It's important to create it outside of lock scope because
        /// otherwise it can lock parts in destructor and deadlock is possible.
        auto txn = query_context->getCurrentTransaction();
        throwIfTransactionalPartitionOpUnderLeaderElection(txn, detach ? "DETACH PART" : "DROP PART");
        if (txn)
        {
            if (auto part = outdatePart(txn.get(), part_name, /*force=*/ true, /*clear_without_timeout=*/ remove_parts_immediately))
                dropPartsImpl({part}, detach, query_context, admission_epoch);
        }
        else
        {
            MergeTreeData::Transaction transaction(*this, txn.get());

            auto operation_data_parts_lock = lockOperationsWithParts();

            auto part = getPartIfExists(part_name, {MergeTreeDataPartState::Active});
            if (!part)
                throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} not found, won't try to drop it.", part_name);

            /// `renameAndCommitEmptyParts` below can refuse to remove the part. Find that out before
            /// anything is written, so that the usual case fails without any side effect at all.
            /// It is only a fast path, not a reservation: the removal itself is what decides, so the
            /// clone to `detached/` is made after it, out of the parts it reports as removed.
            checkPartsCanBeRemovedNonTransactionally({part}, NonTransactionalRemovalKind::Discard);
            if (detach)
                checkPartsCanBeClonedToDetached({part});

            {
                auto future_parts = initCoverageWithNewEmptyParts({part});

                LOG_TEST(log, "Made {} empty parts in order to cover {} part. With txn {}",
                         fmt::join(getPartsNames(future_parts), ", "), fmt::join(getPartsNames({part}), ", "),
                         transaction.getTID());

                auto [new_data_parts, tmp_dir_holders] = createEmptyDataParts(*this, future_parts, txn);
                auto removed_parts = renameAndCommitEmptyParts(new_data_parts, transaction, admission_epoch, remove_parts_immediately);

                if (detach)
                    clonePartsToDetached(removed_parts, query_context, admission_epoch);

                PartLog::addNewParts(query_context, PartLog::createPartLogEntries(new_data_parts, watch.elapsed(), profile_events_scope.getSnapshot()));

                const auto * op = detach ? "Detached" : "Dropped";
                LOG_INFO(log, "{} {} part by replacing it with new empty {} part. With txn {}",
                         op, part->name, future_parts[0].part_name,
                         transaction.getTID());
            }
        }
    }

    clearDataAfterPartitionDDL("DROP/DETACH PART", /*with_mutations=*/ false, admission_epoch);
}

void StorageMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    /// See the comment in `truncate` — same admission-epoch fence for the empty-part publish.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    assertNotReadonly();
    {
        const auto * partition_ast = partition->as<ASTPartition>();

        /// Asks to complete merges and does not allow them to start.
        /// This protects against "revival" of data for a removed partition after completion of merge.
        /// A merge or mutation never produces a part outside the partition of its source parts,
        /// so dropping a single partition only needs to stop the merges in that partition.
        ActionLock merge_blocker;
        String partition_id_to_drop;
        if (partition_ast && partition_ast->all)
        {
            merge_blocker = stopMergesAndWait();
        }
        else
        {
            partition_id_to_drop = getPartitionIDFromQuery(partition, query_context);
            merge_blocker = stopMergesAndWaitForPartition(partition_id_to_drop);
        }

        FailPointInjection::pauseFailPoint(FailPoints::mt_drop_partition_pause_after_merges_stopped);

        /// Only base parts are detached; pending patches are left behind, so re-attaching would
        /// silently revert the update. Reject instead (same guard as the Replicated engine).
        if (detach && supportsPatchParts())
        {
            auto data_parts_lock = lockParts();
            DataPartsVector parts_to_detach;
            if (partition_ast && partition_ast->all)
            {
                parts_to_detach = getVisibleDataPartsVectorUnlocked(query_context, data_parts_lock);
            }
            else
            {
                parts_to_detach = getVisibleDataPartsVectorInPartition(query_context, partition_id_to_drop, data_parts_lock);
            }

            NameSet partition_ids;
            for (const auto & part : parts_to_detach)
                partition_ids.insert(part->info.getPartitionId());

            for (const auto & partition_id : partition_ids)
            {
                DataPartsVector partition_parts;
                for (const auto & part : parts_to_detach)
                    if (part->info.getPartitionId() == partition_id)
                        partition_parts.push_back(part);

                auto patch_parts = getPatchPartsVectorForPartition(partition_id, data_parts_lock);
                assertNoPatchesForParts(partition_parts, patch_parts, "DETACH PARTITION " + partition_id);
            }
        }

        Stopwatch watch;
        ProfileEventsScope profile_events_scope;

        const bool remove_parts_immediately = query_context->getSettingsRef()[Setting::drop_partition_removes_parts_immediately];

        /// It's important to create it outside of lock scope because
        /// otherwise it can lock parts in destructor and deadlock is possible.
        auto txn = query_context->getCurrentTransaction();
        throwIfTransactionalPartitionOpUnderLeaderElection(txn, detach ? "DETACH PARTITION" : "DROP PARTITION");

        if (txn)
        {
            DataPartsVector parts_to_remove;
            {
                auto data_parts_lock = lockParts();
                if (partition_ast && partition_ast->all)
                    parts_to_remove = getVisibleDataPartsVectorUnlocked(query_context, data_parts_lock);
                else
                {
                    parts_to_remove = getVisibleDataPartsVectorInPartition(query_context, partition_id_to_drop, data_parts_lock);
                }
                removePartsFromWorkingSet(txn.get(), parts_to_remove, /*clear_without_timeout=*/ remove_parts_immediately, data_parts_lock);
            }
            dropPartsImpl(std::move(parts_to_remove), detach, query_context, admission_epoch);
        }
        else
        {
            MergeTreeData::Transaction transaction(*this, txn.get());

            auto operation_data_parts_lock = lockOperationsWithParts();

            DataPartsVector parts;

            if (partition_ast && partition_ast->all)
            {
                parts = getVisibleDataPartsVector(query_context);
            }
            else
            {
                parts = getVisibleDataPartsVectorInPartition(query_context, partition_id_to_drop);
            }

            /// Same as in `dropPart`: refuse before anything is written, and clone to `detached/`
            /// only once the removal has gone through.
            checkPartsCanBeRemovedNonTransactionally(parts, NonTransactionalRemovalKind::Discard);
            if (detach)
                checkPartsCanBeClonedToDetached(parts);

            auto future_parts = initCoverageWithNewEmptyParts(parts);

            LOG_TEST(log, "Made {} empty parts in order to cover {} parts. Empty parts: {}, covered parts: {}. With txn {}",
                     future_parts.size(), parts.size(),
                     fmt::join(getPartsNames(future_parts), ", "), fmt::join(getPartsNames(parts), ", "),
                     transaction.getTID());

            auto [new_data_parts, tmp_dir_holders] = createEmptyDataParts(*this, future_parts, txn);
            auto removed_parts = renameAndCommitEmptyParts(new_data_parts, transaction, admission_epoch, remove_parts_immediately);

            if (detach)
                clonePartsToDetached(removed_parts, query_context, admission_epoch);

            PartLog::addNewParts(query_context, PartLog::createPartLogEntries(new_data_parts, watch.elapsed(), profile_events_scope.getSnapshot()));

            const auto * op = detach ? "Detached" : "Dropped";
            LOG_INFO(log, "{} partition with {} parts by replacing them with new empty {} parts. With txn {}",
                     op, parts.size(), future_parts.size(),
                     transaction.getTID());
        }
    }

    clearDataAfterPartitionDDL("DROP/DETACH PARTITION", /*with_mutations=*/ false, admission_epoch);
}

void StorageMergeTree::dropPartsImpl(DataPartsVector && parts_to_remove, bool detach, ContextPtr query_context, UInt64 admission_epoch)
{
    if (detach)
    {
        /// If DETACH clone parts to detached/ directory
        /// NOTE: no race with background cleanup until we hold pointers to parts
        clonePartsToDetached(parts_to_remove, query_context, admission_epoch);
    }

    dropDeduplicationLogParts(parts_to_remove, admission_epoch);

    if (detach)
        LOG_INFO(log, "Detached {} parts: [{}]", parts_to_remove.size(), fmt::join(getPartsNames(parts_to_remove), ", "));
    else
        LOG_INFO(log, "Removed {} parts: [{}]", parts_to_remove.size(), fmt::join(getPartsNames(parts_to_remove), ", "));
}

PartitionCommandsResultInfo StorageMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr &, ContextPtr local_context)
{
    /// Capture the leadership epoch before the admission gate (same ordering as `write`);
    /// `tryLoadPartsToAttach` can take arbitrary time, so the epoch is re-checked immediately
    /// before each rename that publishes an attached part.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    throwIfTransactionalPartitionOpUnderLeaderElection(
        local_context->getCurrentTransaction(), command.part ? "ATTACH PART" : "ATTACH PARTITION");
    assertNotReadonly();

    /// A part loaded here takes its granularity settings from the table, so a granularity change must not
    /// interleave, see `alter`. Declared before `renamed_parts`, which renames the parts back on unwinding.
    auto operation_data_parts_lock = lockOperationsWithParts();

    PartitionCommandsResultInfo results;
    PartsTemporaryRename renamed_parts(*this, DETACHED_DIR_NAME);
    /// Both rollbacks below write to `detached/` through the names that this node gave to the directories,
    /// so they are done only while this node holds the lease in the epoch of the command: a node that has
    /// lost it leaves the directories as they are (`attaching_`, `inactive_`, `ignored_`), because the next
    /// leader may already have taken them (see `DetachedNamespaceRollback`).
    if (leader_election_ptr)
        renamed_parts.fenceRollbackByEpoch(admission_epoch);

    /// Declared after `renamed_parts` on purpose: the journal restores files inside the
    /// `attaching_` directories, so it has to run before `renamed_parts` renames them back.
    /// Armed only under `leader_election`; for every other table it records nothing.
    DetachedNamespaceRollback detached_rollback(*this, leader_election_ptr != nullptr, admission_epoch);
    /// An attached part gets a data version newer than every mutation, so no pending mutation applies to it.
    /// That is why a `RENAME COLUMN` made while the part was detached is lost (#123956); fixing it means passing `true` here.
    MutableDataPartsVector loaded_parts = tryLoadPartsToAttach(
        command, local_context, renamed_parts, /* check_simple_aggregate_functions */ true, /* pending_metadata_mutations_apply */ false,
        admission_epoch, &detached_rollback);

    if (loaded_parts.empty())
    {
        /// Nothing is published, but `ignored_` / `inactive_` renames of a command that found no
        /// part to attach are its intended and only effect, so they stay.
        detached_rollback.commit();
        return results;
    }

    /// All parts are published through a single transaction so that a lease lost — or lost and
    /// reacquired — in the middle of the batch undoes the renames already done instead of
    /// leaving the command partially applied. It's important to create it outside of lock scope
    /// because otherwise it can lock parts in destructor and deadlock is possible.
    MergeTreeData::Transaction transaction(*this, local_context->getCurrentTransaction().get());
    {
        /// The renames below publish the attached parts into the (possibly shared) storage
        /// prefix; a lease lost during `tryLoadPartsToAttach` must fail closed before any part
        /// becomes visible to the new leader, and the fence is re-checked before each individual
        /// rename (see `Transaction::renameParts`).
        if (leader_election_ptr)
            transaction.setPublishFenceEpoch(admission_epoch);

        auto lock = lockParts();

        /// Check the size limits of a temporary table for all parts before adding any of them: an `ATTACH PARTITION`
        /// that does not fit is rejected as a whole. The parts are committed in one transaction under the same lock,
        /// so the check is atomic with concurrent writes.
        throwIfTemporaryTableSizeLimitsExceededForReplacement(local_context, lock, loaded_parts, std::nullopt);

        std::vector<std::unique_ptr<PlainCommittingBlockHolder>> block_holders;

        for (size_t i = 0; i < loaded_parts.size(); ++i)
        {
            LOG_INFO(log, "Attaching part {} from {}", loaded_parts[i]->name, renamed_parts.old_and_new_names[i].new_dir);
            /// We should write version metadata on part creation to distinguish it from parts that were created without transaction.
            auto txn = local_context->getCurrentTransaction();
            TransactionID tid = txn ? txn->tid : Tx::NonTransactionalTID;
            loaded_parts[i]->version->setAndStoreCreationTID(tid, nullptr);

            block_holders.emplace_back(fillNewPartNameAndResetLevel(loaded_parts[i], lock));
            renameTempPartAndAdd(loaded_parts[i], transaction, lock, /*rename_in_transaction=*/ true);
        }

        try
        {
            assertWritableLeaderAtEpoch(admission_epoch);
            transaction.renameParts();
        }
        catch (...)
        {
            /// `renameParts` renamed the parts it already published back into `detached/` (the
            /// recorded directories are process-scoped `attaching_` names, so restoring them
            /// cannot collide). Remove the parts from the working set; they were never visible
            /// to anyone. `is_temp` is deliberately NOT set: the directories belong to the
            /// user's `detached/` namespace, and `renamed_parts`'s destructor restores their
            /// original names because `old_dir` is cleared only on success below (while this
            /// node still holds the lease in the epoch of the command, see above).
            if (!local_context->getCurrentTransaction())
                transaction.rollbackPartsToTemporaryState(&lock);
            throw;
        }

        transaction.commit(lock);
    }

    /// The parts are published: the changes this command made to `detached/` are final.
    detached_rollback.commit();

    for (size_t i = 0; i < loaded_parts.size(); ++i)
    {
        results.push_back(PartitionCommandResultInfo{
            .command_type = "ATTACH_PART",
            .partition_id = loaded_parts[i]->info.getPartitionId(),
            .part_name = loaded_parts[i]->name,
            .old_part_name = renamed_parts.old_and_new_names[i].old_dir,
        });
        renamed_parts.old_and_new_names[i].old_dir.clear();
    }
    LOG_INFO(log, "Finished attaching {} parts", loaded_parts.size());

    return results;
}

void StorageMergeTree::checkNoNonAdaptivePartsForGranularityChange() const
{
    auto throw_non_adaptive_part = [this](const String & part_name)
    {
        throw Exception(ErrorCodes::READONLY_SETTING,
            "Settings 'index_granularity' and 'index_granularity_bytes' cannot be changed for storage '{}', "
            "because part {} has non-adaptive granularity", getName(), part_name);
    };

    /// A restart loads the parts in every state, and an outdated part may be activated again then.
    waitForOutdatedPartsToBeLoaded();
    {
        /// A read-only table does not load its outdated parts, so their marks are unknown. An empty queue is not
        /// enough: a load that started before the table became read-only has already taken its part from the queue
        /// but has not registered it yet, and `waitForOutdatedPartsToBeLoaded` does not wait for a read-only table.
        /// The loading is marked finished only after every load has completed and the queue is empty.
        std::lock_guard lock(outdated_data_parts_mutex);
        if (!outdated_data_parts_loading_finished)
            throw Exception(ErrorCodes::READONLY_SETTING,
                "Settings 'index_granularity' and 'index_granularity_bytes' cannot be changed for storage '{}' "
                "while its outdated parts are not loaded ({} are waiting), for example because the table is read-only",
                getName(), outdated_unloaded_data_parts.size());
    }

    const auto parts = getDataPartsVectorForInternalUsage(
        {DataPartState::PreActive, DataPartState::Active, DataPartState::Outdated, DataPartState::Deleting, DataPartState::DeleteOnDestroy});
    for (const auto & part : parts)
    {
        if (!part->index_granularity_info.mark_type.adaptive)
            throw_non_adaptive_part(part->name);
    }

    /// The mark type is probed the way `ATTACH` loads the part, which also looks inside a packed part.
    const String detached_path = pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME);
    for (const auto & detached_part : getDetachedParts())
    {
        if (!detached_part.disk->existsDirectory(pathToGenericString(fs::path(detached_path) / detached_part.dir_name)))
            continue;

        auto volume = std::make_shared<SingleDiskVolume>("volume_" + detached_part.dir_name, detached_part.disk, 0);
        const auto [storage, mark_type] = MergeTreeDataPartBuilder::getPartStorageAndMarkType(
            volume, detached_path, detached_part.dir_name, getReadSettings());
        if (mark_type && !mark_type->adaptive)
            throw_non_adaptive_part(pathToGenericString(fs::path(DETACHED_DIR_NAME) / detached_part.dir_name));
    }
}

void StorageMergeTree::replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr local_context)
{
    /// Capture the leadership epoch before the admission gate (same ordering as `write`); it is
    /// re-checked immediately before the cloned parts are published below, so a lease lost and
    /// reacquired while parts were being cloned fails closed instead of publishing parts named
    /// with block numbers from the previous epoch.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    throwIfTransactionalPartitionOpUnderLeaderElection(
        local_context->getCurrentTransaction(), replace ? "REPLACE PARTITION FROM" : "ATTACH PARTITION FROM");
    assertNotReadonly();
    LOG_DEBUG(log, "StorageMergeTree::replacePartitionFrom\tsource_table: {}, replace: {}", source_table->getStorageID().getShortName(), replace);

    /// TODO(unique-key): support a UNIQUE KEY source; the destination's is refused in `alterPartition`.
    auto source_uk_metadata_snapshot = source_table->getInMemoryMetadataPtr(local_context, false);
    if (source_uk_metadata_snapshot->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "REPLACE/ATTACH PARTITION FROM a source table with UNIQUE KEY is not supported");

    auto lock1 = lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    auto lock2 = source_table->lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    bool is_all = partition->as<ASTPartition>()->all;

    auto source_metadata_snapshot = source_table->getInMemoryMetadataPtr(local_context, false);
    auto my_metadata_snapshot = getInMemoryMetadataPtr(local_context, false);

    /// `ATTACH PARTITION ... FROM` accepts a source table with a different partition key if it is more granular,
    /// see `getPartitionOfAdoptedParts`. `REPLACE PARTITION` does not: it would replace a partition of this table
    /// with a part of it.
    MergeTreeData & src_data = checkStructureAndGetMergeTreeData(
        source_table, source_metadata_snapshot, my_metadata_snapshot, /*allow_different_partition_key=*/ !replace);
    const bool different_partition_key = !hasSamePartitionKey(*source_metadata_snapshot, *my_metadata_snapshot);

    /// The partition ID of the source table. It is the partition ID of this table as well, unless the partition keys are different.
    String partition_id;

    /// The merges_blocker must live until the end of the function to prevent background mutations
    /// from starting on parts in the target partition between when we stop waiting and when we
    /// actually remove old parts via removePartsInRangeFromWorkingSet. Without this, a mutation
    /// could "resurrect" old data by completing on an already-removed part and adding a new version
    /// of it back to the working set.
    ActionLock merges_blocker;
    if (is_all)
    {
        if (replace)
            throw DB::Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support DROP/DETACH/ATTACH PARTITION ALL currently");
        merges_blocker = stopMergesAndWait();
    }
    else if (different_partition_key)
    {
        /// The partition is a partition of the source table. The partition of this table is not known yet, and
        /// its merges do not have to be stopped: nothing is removed from it.
        partition_id = src_data.getPartitionIDFromQuery(partition, local_context);
    }
    else
    {
        partition_id = getPartitionIDFromQuery(partition, local_context);
        merges_blocker = stopMergesAndWaitForPartition(partition_id);
    }

    /// `REPLACE` removes the parts of the destination partition, so it must not interleave with the other
    /// operations that alter the set of parts, like `MOVE PARTITION` from this table. That one reads the
    /// parts to move, and later covers them with empty parts. If `REPLACE` removed them in between, the
    /// empty parts would be committed over the parts that are already outdated and would intersect the
    /// empty part covering the drop range, so the table could not be loaded after a restart.
    auto operation_data_parts_lock = lockOperationsWithParts();

    /// The tables can be altered while the query waits above, so the structure is checked again,
    /// with the metadata that the parts are cloned with. The partition key of a table does not change.
    source_metadata_snapshot = source_table->getInMemoryMetadataPtr(local_context, false);
    my_metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    checkStructureAndGetMergeTreeData(source_table, source_metadata_snapshot, my_metadata_snapshot, /*allow_different_partition_key=*/ !replace);

    /// Under `leader_election` of the source table, only its writable leader has an authoritative set of parts:
    /// a follower knows the parts that the leader commits only after its periodic refresh, so it would clone a
    /// subset of them, and `REPLACE` would drop the rows of the destination partition that are only in the missing
    /// parts. The leader of the source table on another server does not know which parts are cloned here either, so
    /// it may merge them away and remove their files meanwhile. The same as in `backupData`: the source table must be
    /// the writable leader on this server, and stay it at the same epoch until the parts are cloned.
    const UInt64 src_admission_epoch = src_data.currentLeadershipEpoch();
    src_data.assertWritableLeaderAtEpoch(src_admission_epoch);

    Stopwatch watch;
    ProfileEventsScope profile_events_scope;

    DataPartsVector src_parts;
    DataPartsVector src_patch_parts;

    /// Read the base parts to clone and the patch parts under a single source-side parts lock, so a
    /// concurrent APPLY PATCHES on the source cannot drop a patch between selecting the base parts
    /// and checking for patches. Only base parts are cloned below; pending patches are not carried,
    /// so reject when the source has unapplied patches (same as StorageReplicatedMergeTree).
    {
        auto src_parts_lock = src_data.lockParts();
        if (is_all)
        {
            src_parts = src_data.getVisibleDataPartsVectorUnlocked(local_context, src_parts_lock);
            NameSet src_partition_ids;
            for (const auto & src_part : src_parts)
                src_partition_ids.insert(src_part->info.getPartitionId());
            for (const auto & src_partition_id : src_partition_ids)
            {
                auto partition_patches = src_data.getPatchPartsVectorForPartition(src_partition_id, src_parts_lock);
                src_patch_parts.insert(src_patch_parts.end(), partition_patches.begin(), partition_patches.end());
            }
        }
        else
        {
            src_parts = src_data.getVisibleDataPartsVectorInPartition(local_context, partition_id, src_parts_lock);
            src_patch_parts = src_data.getPatchPartsVectorForPartition(partition_id, src_parts_lock);
        }
    }

    /// Reject when the source partition has unapplied patches (assertNoPatchesForParts is a no-op
    /// when there are none, so this is free for tables without lightweight updates). The check is
    /// per partition because patches and parts are matched by partition id.
    {
        NameSet src_partition_ids;
        for (const auto & src_part : src_parts)
            src_partition_ids.insert(src_part->info.getPartitionId());

        for (const auto & src_partition_id : src_partition_ids)
        {
            DataPartsVector partition_parts;
            for (const auto & src_part : src_parts)
                if (src_part->info.getPartitionId() == src_partition_id)
                    partition_parts.push_back(src_part);

            DataPartsVector partition_patches;
            for (const auto & patch_part : src_patch_parts)
                if (isPatchForPartition(patch_part->info, src_partition_id))
                    partition_patches.push_back(patch_part);

            auto command_name = fmt::format("{} PARTITION {} FROM", replace ? "REPLACE" : "ATTACH", src_partition_id);
            src_data.assertNoPatchesForParts(partition_parts, partition_patches, command_name);
            src_data.assertNoUnappliedMetadataMutationsForParts(partition_parts, source_metadata_snapshot, command_name);
        }
    }

    /// REPLACE PARTITION FROM a source that has no parts in the requested partition would
    /// silently drop the destination partition's data without writing anything in its place
    /// (see #23727). Reject by default; users who actually want this behavior (e.g. to clear
    /// the destination partition using an empty source) must opt in via the
    /// `allow_replace_partition_from_empty_source` setting, or use `DROP PARTITION` instead.
    /// The check is skipped for `is_all` because `REPLACE PARTITION ALL` is already rejected
    /// above with `SUPPORT_IS_DISABLED`.
    if (replace && !is_all && src_parts.empty()
        && !local_context->getSettingsRef()[Setting::allow_replace_partition_from_empty_source])
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Source table {} has no parts in partition {}: refusing `REPLACE PARTITION` because it would "
            "silently drop the destination partition's data. "
            "Set `allow_replace_partition_from_empty_source = 1` to restore the previous behavior, "
            "or use `ALTER TABLE ... DROP PARTITION` if you intend to drop the destination data.",
            source_table->getStorageID().getNameForLogs(), partition_id);
    }

    /// With a different partition key, every partition of the source table goes to one partition of this table.
    /// The partitions of this table by the partition IDs of the source table.
    std::unordered_map<String, MergeTreePartition> adopted_partitions;
    if (different_partition_key)
    {
        /// An empty part has no rows to attach, and no min-max index to find the partition with.
        std::erase_if(src_parts, [](const DataPartPtr & part) { return part->isEmpty(); });

        std::unordered_map<String, DataPartsVector> src_parts_by_partition;
        for (const auto & src_part : src_parts)
            src_parts_by_partition[src_part->info.getPartitionId()].push_back(src_part);

        for (const auto & [src_partition_id, parts] : src_parts_by_partition)
            adopted_partitions.emplace(
                src_partition_id,
                getPartitionOfAdoptedParts(parts, src_data, source_metadata_snapshot, *this, my_metadata_snapshot, local_context));
    }

    MutableDataPartsVector dst_parts;
    std::vector<scope_guard> dst_parts_locks;

    /// Scope the temporary directory names to this server process: under `leader_election`,
    /// several processes share the destination data path and the process-local `temp_index`
    /// below is not unique across them. See `getPostfixForTempPartName`.
    String tmp_prefix = "tmp_replace_from_";
    if (const auto temp_postfix = getPostfixForTempPartName(); !temp_postfix.empty())
        tmp_prefix += temp_postfix + "_";

    bool are_policies_partition_op_compatible = getStoragePolicy()->isCompatibleForPartitionOps(source_table->getStoragePolicy());
    for (const DataPartPtr & src_part : src_parts)
    {
        if (is_all)
            partition_id = src_part->partition.getID(src_data);

        if (!canReplacePartition(src_part))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Cannot replace partition '{}' because part '{}' has inconsistent granularity with table",
                            partition_id, src_part->name);

        const MergeTreePartition * adopted_partition = nullptr;
        String dst_partition_id = partition_id;
        if (different_partition_key)
        {
            adopted_partition = &adopted_partitions.at(src_part->info.getPartitionId());
            dst_partition_id = adopted_partition->getID(my_metadata_snapshot->getPartitionKey().sample_block);
        }

        /// This will generate unique name in scope of current server process.
        Int64 temp_index = insert_increment.get();
        MergeTreePartInfo dst_part_info(dst_partition_id, temp_index, temp_index, getLevelForAdoptedPart(src_data, src_part->info.level));

        IDataPartStorage::ClonePartParams clone_params
        {
            .txn = local_context->getCurrentTransaction(),
            .invalidated_columns_to_write = IMergeTreeDataPart::getSystemColumnsToInvalidate(src_part->info),
            .temporary_data = local_context->getTempDataOnDisk(),
        };
        if (replace)
        {
            /// Replace can only work on the same disk
            auto [dst_part, part_lock] = cloneAndLoadDataPart(
                src_part,
                tmp_prefix,
                dst_part_info,
                my_metadata_snapshot,
                clone_params,
                local_context->getReadSettings(),
                local_context->getWriteSettings(),
                !are_policies_partition_op_compatible /*must_on_same_disk*/);
            dst_parts.emplace_back(std::move(dst_part));
            dst_parts_locks.emplace_back(std::move(part_lock));
        }
        else
        {
            /// Attach can work on another disk
            auto [dst_part, part_lock] = cloneAndLoadDataPart(
                src_part,
                tmp_prefix,
                dst_part_info,
                my_metadata_snapshot,
                clone_params,
                local_context->getReadSettings(),
                local_context->getWriteSettings(),
                false/*must_on_same_disk*/,
                adopted_partition);
            dst_parts.emplace_back(std::move(dst_part));
            dst_parts_locks.emplace_back(std::move(part_lock));
        }
    }

    /// See above: if the source table lost its leadership meanwhile, the parts that were cloned may be incomplete or stale.
    src_data.assertWritableLeaderAtEpoch(src_admission_epoch);

    /// ATTACH empty part set
    if (!replace && dst_parts.empty())
        return;

    MergeTreePartInfo drop_range;
    std::unique_ptr<PlainCommittingBlockHolder> block_holder;

    if (replace)
    {
        block_holder = allocateBlockNumber(CommittingBlock::Op::NewPart);
        drop_range.setPartitionId(partition_id);
        drop_range.min_block = 0;
        drop_range.max_block = block_holder->block.number; // there will be a "hole" in block numbers
        drop_range.level = std::numeric_limits<decltype(drop_range.level)>::max();
    }

    /// Under `leader_election`, the old destination partition cannot be retired via
    /// `removePartsInRangeFromWorkingSet` below: it records the removal only in local memory and
    /// through `VersionMetadataOnDisk`, which defers or skips non-transactional writes, so nothing
    /// on shared storage says the old parts are gone. Until the lazy cleanup deletes their
    /// directories, a failover or restart would make the next leader load both the old partition
    /// and the cloned parts. Retire the old parts by covering them with empty parts instead —
    /// staged here and published below in the SAME fenced transaction as the cloned parts, so the
    /// retirement cannot be separated from the publish by a stale lease. The snapshot taken here
    /// is exactly the set `removePartsInRangeFromWorkingSet` would remove: merges and mutations in
    /// the partition are blocked by `merges_blocker`, and any concurrent insert gets a block
    /// number above `drop_range.max_block` (its `block_holder` was allocated above), so it
    /// survives the REPLACE in both designs.
    DataPartsVector parts_to_cover;
    MutableDataPartsVector new_empty_covering_parts;
    std::vector<scope_guard> empty_parts_locks;
    if (replace && leader_election_ptr)
    {
        parts_to_cover = getVisibleDataPartsVectorInPartition(local_context, partition_id);
        std::erase_if(parts_to_cover, [&](const auto & part) { return part->info.max_block > drop_range.max_block; });
        auto future_parts = initCoverageWithNewEmptyParts(parts_to_cover);
        std::tie(new_empty_covering_parts, empty_parts_locks)
            = createEmptyDataParts(*this, future_parts, local_context->getCurrentTransaction());
    }

    /// Atomically add new parts and remove old ones
    try
    {
        /// Declared outside the `data_parts_lock` scope: the deduplication log of the retired
        /// parts is dropped after the lock is released (see below).
        DataPartsVector covered_parts;
        DataPartsVector replaced_parts;
        {
            /// Here we use the transaction just like RAII since rare errors in renameTempPartAndReplace() are possible
            ///  and we should be able to rollback already added (Precomitted) parts
            Transaction transaction(*this, local_context->getCurrentTransaction().get());

            /// The cloned parts are published one rename at a time; arm the fence so that every
            /// individual rename is checked against the epoch captured at admission and a lease
            /// lost in the middle of the batch undoes the renames already done (see
            /// `Transaction::renameParts`).
            if (leader_election_ptr)
                transaction.setPublishFenceEpoch(admission_epoch);

            auto data_parts_lock = lockParts();
            std::vector<std::unique_ptr<PlainCommittingBlockHolder>> block_holders;

            /// The new parts are committed first and the destination partition is removed only afterwards,
            /// through `removePartsInRangeFromWorkingSet`, so the parts being replaced are not covered by any
            /// of the new parts and the per-part check of the 'max_table_size_*' limits cannot see them.
            /// Check the limits for the operation as a whole instead.
            throwIfTableSizeLimitsExceededForReplacement(
                data_parts_lock, dst_parts, replace ? std::optional<MergeTreePartInfo>(drop_range) : std::nullopt);
            throwIfTemporaryTableSizeLimitsExceededForReplacement(
                local_context, data_parts_lock, dst_parts, replace ? std::optional<MergeTreePartInfo>(drop_range) : std::nullopt);

            /// The new parts are committed before the replaced ones are removed, and that removal can be
            /// refused for a part whose creating transaction has not committed. Find that out now, while
            /// nothing has been published yet, so a refused REPLACE does not leave the partition half
            /// replaced. The same `data_parts_lock` is held throughout, so no part can gain an in-flight
            /// creator in between.
            if (replace && !local_context->getCurrentTransaction())
                checkPartsCanBeRemovedNonTransactionally(
                    grabActivePartsToRemoveForDropRange(NO_TRANSACTION_RAW, drop_range, data_parts_lock),
                    NonTransactionalRemovalKind::Discard);

            /** It is important that obtaining new block number and adding that block to parts set is done atomically.
              * Otherwise there is race condition - merge of blocks could happen in interval that doesn't yet contain new part.
              */
            for (auto part : dst_parts)
            {
                block_holders.emplace_back(fillNewPartName(part, data_parts_lock));
                renameTempPartAndReplaceUnlocked(
                    part, transaction, data_parts_lock, /*rename_in_transaction=*/ true, /*check_table_size_limits=*/ false);
            }

            /// Stage the covering empty parts that retire the old destination partition (see the
            /// comment where they are created) into the same transaction, so the retirement is
            /// published under the same fence — and undone together with the cloned parts if the
            /// lease goes stale in the middle of the batch.
            for (auto & part : new_empty_covering_parts)
            {
                auto covered_by_one_part = renameTempPartAndReplaceUnlocked(part, data_parts_lock, transaction, /*rename_in_transaction=*/ true);
                std::move(covered_by_one_part.begin(), covered_by_one_part.end(), std::back_inserter(covered_parts));
            }

            /// Under `leader_election`, re-fence at the epoch captured at admission BEFORE
            /// `renameParts` publishes the cloned parts on shared storage. `transaction.commit`
            /// re-checks leadership, but by then the renames have already happened, and it cannot
            /// detect a lease lost and reacquired while the parts were being cloned.
            try
            {
                assertWritableLeaderAtEpoch(admission_epoch);
                /// Inside the batch the fence is re-checked before each rename, and the renames
                /// already done are undone if the lease goes stale in the middle, so on a failure
                /// here nothing of this DDL is left under a persistent name either.
                transaction.renameParts();
            }
            catch (...)
            {
                /// None of the cloned parts were renamed to their persistent names, and their
                /// names are deterministic. A regular rollback would leave them in the working set
                /// as Outdated with storage still pointing at the temporary directory; a later
                /// retry of the same `ATTACH`/`REPLACE PARTITION` re-creates that exact directory,
                /// and the lazy cleanup of the zombie would then destroy the retry's live part
                /// storage. Remove them from the working set entirely: they were never visible to
                /// anyone. Skipped for `MergeTreeTransaction` to keep its CSN bookkeeping on the
                /// regular rollback path.
                if (!local_context->getCurrentTransaction())
                {
                    transaction.rollbackPartsToTemporaryState(&data_parts_lock);
                    /// Restore temporary ownership (cleared by `preparePartForCommit`) so the
                    /// destructors remove the never-published directories instead of leaving
                    /// stale leftovers.
                    for (auto & part : dst_parts)
                        part->is_temp = true;
                    for (auto & part : new_empty_covering_parts)
                        part->is_temp = true;
                }
                throw;
            }

            /// Populate transaction
            transaction.commit(data_parts_lock);

            /// If it is REPLACE (not ATTACH), remove all parts which max_block_number less then min_block_number of the first new block
            if (replace)
            {
                const bool remove_parts_immediately = local_context->getSettingsRef()[Setting::drop_partition_removes_parts_immediately];
                if (leader_election_ptr)
                {
                    /// The old parts were retired by the covering empty parts committed above. With
                    /// `drop_partition_removes_parts_immediately` they are removed without waiting for
                    /// `old_parts_lifetime`, like the other coverage-based retirements
                    /// (see `renameAndCommitEmptyParts`).
                    if (remove_parts_immediately)
                        for (const auto & part : covered_parts)
                            part->remove_time.store(0, std::memory_order_relaxed);
                }
                else
                    replaced_parts = removePartsInRangeFromWorkingSet(
                        local_context->getCurrentTransaction().get(),
                        drop_range,
                        data_parts_lock,
                        /*clear_without_timeout=*/ remove_parts_immediately);
            }
        }

        /// Retire the block ids of the replaced parts in the deduplication log, like every other
        /// coverage-based retirement (see `renameAndCommitEmptyParts` and `movePartitionToTable`).
        /// This must happen after `data_parts_lock` is released: on a storage error
        /// `dropDeduplicationLogParts` fails closed by relinquishing leadership, which
        /// synchronously drains the background merge and mutation executors, and a task that
        /// already reached its publish phase needs the very same `lockParts()` critical section to
        /// finish — draining it while holding the lock would deadlock.
        if (replace)
            dropDeduplicationLogParts(leader_election_ptr ? covered_parts : replaced_parts, admission_epoch);

        /// Note: same elapsed time and profile events for all parts is used
        PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed(), profile_events_scope.getSnapshot()));
    }
    catch (...)
    {
        PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed()), ExecutionStatus::fromCurrentException("", true));
        throw;
    }
}

/// `std::lock` + `std::adopt_lock` pattern for two mutexes is correct but opaque to
/// Clang's thread-safety analyzer, which cannot track mutex ownership across `std::lock`.
void StorageMergeTree::movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr local_context) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// Capture the source-side leadership epoch before the admission gate (same ordering as
    /// `write`); both the source and the destination epoch are re-checked immediately before
    /// the renames publish parts on shared storage below.
    const UInt64 src_admission_epoch = currentLeadershipEpoch();
    throwIfTransactionalPartitionOpUnderLeaderElection(local_context->getCurrentTransaction(), "MOVE PARTITION TO TABLE");
    assertNotReadonly();
    auto dest_table_storage = std::dynamic_pointer_cast<StorageMergeTree>(resolveStorageProxyLoading(dest_table));
    if (!dest_table_storage)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Table {} supports movePartitionToTable only for MergeTree family of table engines. Got {}",
                        getStorageID().getNameForLogs(), dest_table->getName());

    /// When the source lease is lost after both sides have published, the source can no longer retract
    /// its empty covering parts (a successor may adopt them), so the destination copy must stay published
    /// too, or the moved rows are lost. Only a `leader_election` destination journals its publish and can
    /// leave it in place; a destination without it is rolled back by removing its parts.
    if (leader_election_ptr && !dest_table_storage->leader_election_ptr)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "MOVE PARTITION TO TABLE from table {} with the leader_election setting to table {} without it is not supported",
            getStorageID().getNameForLogs(), dest_table_storage->getStorageID().getNameForLogs());

    /// `MOVE PARTITION TO TABLE` mutates the destination too: below we delay/throttle inserts on it,
    /// clone parts into it, allocate destination block numbers, and rename/commit through the
    /// destination transaction. The source check above does not cover that, so fence the destination
    /// here — before any destination-side work — so a `leader_election` destination on which this node
    /// is a follower (or is still in post-failover takeover sync) fails closed rather than publishing
    /// parts with a stale destination block counter. As with the source, capture the destination
    /// epoch before its admission gate.
    const UInt64 dest_admission_epoch = dest_table_storage->currentLeadershipEpoch();
    dest_table_storage->throwIfTransactionalPartitionOpUnderLeaderElection(
        local_context->getCurrentTransaction(), "MOVE PARTITION TO TABLE");
    dest_table_storage->assertNotReadonly();

    /// TODO(unique-key): support a UNIQUE KEY destination; the source's is refused in `alterPartition`.
    auto dest_uk_metadata_snapshot = dest_table_storage->getInMemoryMetadataPtr(local_context, false);
    if (dest_uk_metadata_snapshot->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "MOVE PARTITION TO a destination table with UNIQUE KEY is not supported");

    /// A read-only destination table (the `table_readonly` MergeTree setting, used e.g. for rotated
    /// system log tables) must not have parts moved into it. The source-side gate in
    /// `MergeTreeData::alterPartition` only rejects `MOVE PARTITION ... TO TABLE` when the *source*
    /// is read-only, because the command is dispatched through the source table; when the source is
    /// writable and only the destination is read-only that gate does not fire, so the destination
    /// has to be checked here, before any parts are cloned into it.
    dest_table_storage->assertNotReadonly();

    bool are_policies_partition_op_compatible = getStoragePolicy()->isCompatibleForPartitionOps(dest_table_storage->getStoragePolicy());

    if (!are_policies_partition_op_compatible)
        throw Exception(
            ErrorCodes::UNKNOWN_POLICY,
            "Destination table {} should have the same storage policy of source table, or the policies must be compatible for partition "
            "operations {}. {}: {}, {}: {}",
            dest_table_storage->getStorageID().getNameForLogs(),
            getStorageID().getNameForLogs(),
            getStorageID().getNameForLogs(),
            this->getStoragePolicy()->getName(),
            dest_table_storage->getStorageID().getNameForLogs(),
            dest_table_storage->getStoragePolicy()->getName());

    // Use the same back-pressure (delay/throw) logic as for INSERTs to be consistent and avoid possibility of exceeding part limits using MOVE PARTITION queries
    dest_table_storage->delayInsertOrThrowIfNeeded(nullptr, local_context, true);
    const auto & settings = local_context->getSettingsRef();
    auto lock1 = lockForShare(local_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto lock2 = dest_table->lockForShare(local_context->getCurrentQueryId(), settings[Setting::lock_acquire_timeout]);
    auto merges_blocker = stopMergesAndWait();

    /// Lock both mutexes in a deadlock-free order to prevent potential deadlock
    /// when two concurrent MOVE PARTITION operations work with the same pair of tables
    /// in opposite directions (A→B and B→A).
    /// This is equivalent to calling `lockOperationsWithParts` on both tables; see also MergeTreeData.h.
    std::lock(operation_with_data_parts_mutex, dest_table_storage->operation_with_data_parts_mutex);
    OperationDataPartsLock operation_data_parts_lock_src(operation_with_data_parts_mutex, std::adopt_lock);
    OperationDataPartsLock operation_data_parts_lock_dest(dest_table_storage->operation_with_data_parts_mutex, std::adopt_lock);

    auto dest_metadata_snapshot = dest_table->getInMemoryMetadataPtr(local_context, false);
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    Stopwatch watch;
    ProfileEventsScope profile_events_scope;

    /// The destination table can have a different partition key if the one of this table is more granular,
    /// see `getPartitionOfAdoptedParts`.
    MergeTreeData & src_data = dest_table_storage->checkStructureAndGetMergeTreeData(
        *this, metadata_snapshot, dest_metadata_snapshot, /*allow_different_partition_key=*/ true);
    const bool different_partition_key = !hasSamePartitionKey(*metadata_snapshot, *dest_metadata_snapshot);
    String partition_id = getPartitionIDFromQuery(partition, local_context);

    DataPartsVector src_parts;
    DataPartsVector src_patch_parts;

    /// Read the parts to move and the patch parts under a single source-side lock, so a concurrent
    /// APPLY PATCHES on the source cannot drop a patch between the two reads. Patch parts are not
    /// moved with the base parts; reject when the source partition has unapplied patches (same guard
    /// as the Replicated engine, see replacePartitionFrom).
    {
        auto src_parts_lock = src_data.readLockParts();
        src_parts = src_data.getVisibleDataPartsVectorInPartition(local_context, partition_id, src_parts_lock);
        src_patch_parts = src_data.getPatchPartsVectorForPartition(partition_id, src_parts_lock);
    }

    src_data.assertNoPatchesForParts(src_parts, src_patch_parts, "MOVE PARTITION " + partition_id);
    src_data.assertNoUnappliedMetadataMutationsForParts(src_parts, metadata_snapshot, "MOVE PARTITION " + partition_id);

    if (src_parts.size() > settings[Setting::max_parts_to_move])
    {
        /// Moving a large number of parts at once can take a long time or get stuck in a retry loop in case of an S3 error, for example.
        /// Since merging is blocked, it can lead to a kind of deadlock:
        /// MOVE cannot be done because of the number of parts, and merges are not executed because of the MOVE.
        /// So abort the operation until parts are merged and user should retry
        throw Exception(ErrorCodes::TOO_MANY_PARTS,
                        "Cannot move {} parts at once, the limit is {}. "
                        "Wait until some parts are merged and retry, move smaller partitions, or increase the setting 'max_parts_to_move'.",
                        src_parts.size(), settings[Setting::max_parts_to_move].value);
    }

    /// With a different partition key, the partition goes to one partition of the destination table.
    std::optional<MergeTreePartition> adopted_partition;
    String dst_partition_id = partition_id;
    if (different_partition_key)
    {
        /// An empty part has no rows to move, and no min-max index to find the partition with.
        DataPartsVector src_parts_with_rows;
        for (const auto & src_part : src_parts)
            if (!src_part->isEmpty())
                src_parts_with_rows.push_back(src_part);

        if (src_parts_with_rows.empty())
            return;

        adopted_partition = getPartitionOfAdoptedParts(
            src_parts_with_rows, src_data, metadata_snapshot, *dest_table_storage, dest_metadata_snapshot, local_context);
        dst_partition_id = adopted_partition->getID(dest_metadata_snapshot->getPartitionKey().sample_block);
    }

    MutableDataPartsVector dst_parts;
    std::vector<scope_guard> dst_parts_locks;

    /// Scope the temporary directory names (created under the DESTINATION data path by
    /// `cloneAndLoadDataPart`) to this server process: under `leader_election`, several
    /// processes share that path and the process-local `temp_index` below is not unique
    /// across them. See `getPostfixForTempPartName`.
    String tmp_prefix = "tmp_move_from_";
    if (const auto temp_postfix = dest_table_storage->getPostfixForTempPartName(); !temp_postfix.empty())
        tmp_prefix += temp_postfix + "_";

    for (const DataPartPtr & src_part : src_parts)
    {
        if (different_partition_key && src_part->isEmpty())
            continue;

        if (!dest_table_storage->canReplacePartition(src_part))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Cannot move partition '{}' because part '{}' has inconsistent granularity with table",
                            partition_id, src_part->name);

        /// This will generate unique name in scope of current server process.
        Int64 temp_index = insert_increment.get();
        MergeTreePartInfo dst_part_info(dst_partition_id, temp_index, temp_index, dest_table_storage->getLevelForAdoptedPart(src_data, src_part->info.level));

        IDataPartStorage::ClonePartParams clone_params
        {
            .txn = local_context->getCurrentTransaction(),
            .copy_instead_of_hardlink = (*getSettings())[MergeTreeSetting::always_use_copy_instead_of_hardlinks],
            .invalidated_columns_to_write = IMergeTreeDataPart::getSystemColumnsToInvalidate(src_part->info),
            .temporary_data = local_context->getTempDataOnDisk(),
        };

        auto [dst_part, part_lock] = dest_table_storage->cloneAndLoadDataPart(
            src_part,
            tmp_prefix,
            dst_part_info,
            dest_metadata_snapshot,
            clone_params,
            local_context->getReadSettings(),
            local_context->getWriteSettings(),
            !are_policies_partition_op_compatible /*must_on_same_disk*/,
            adopted_partition ? &*adopted_partition : nullptr
        );

        dst_parts.emplace_back(std::move(dst_part));
        dst_parts_locks.emplace_back(std::move(part_lock));
    }

    /// empty part set
    if (dst_parts.empty())
        return;

    FailPointInjection::pauseFailPoint(FailPoints::mt_move_partition_pause_before_commit);

    /// Move new parts to the destination table. NOTE It doesn't look atomic.
    try
    {
        auto txn = local_context->getCurrentTransaction();
        auto future_parts = initCoverageWithNewEmptyParts(src_parts);
        auto [new_empty_covering_src_parts, _] = createEmptyDataParts(*this, future_parts, txn);

        Transaction dest_transaction(*dest_table_storage, txn.get());
        Transaction src_transaction(*this, txn.get());

        /// Both sides publish batches of parts one rename at a time; arm the fence so that every
        /// individual rename is checked against the epoch captured at admission and a lease lost
        /// in the middle of a batch undoes the renames already done (see `Transaction::renameParts`).
        if (dest_table_storage->leader_election_ptr)
            dest_transaction.setPublishFenceEpoch(dest_admission_epoch);
        if (leader_election_ptr)
            src_transaction.setPublishFenceEpoch(src_admission_epoch);

        bool src_empty_parts_renaming = false;
        try
        {
            auto dest_data_parts_lock = dest_table_storage->lockParts();
            auto src_data_parts_lock = lockParts();

            std::vector<std::unique_ptr<PlainCommittingBlockHolder>> block_holders;

            dest_table_storage->throwIfTemporaryTableSizeLimitsExceededForReplacement(
                local_context, dest_data_parts_lock, dst_parts, std::nullopt);

            /// The destination is committed before the source parts are covered by the empty parts, and
            /// that removal can be refused for a part whose creating transaction has not committed. Find
            /// that out now, so a refused MOVE does not leave the partition half moved. The check is
            /// stricter than for a plain removal: a creation that is still running may yet roll back, and
            /// committing its rows in another table cannot be taken back.
            if (!txn)
                checkPartsCanBeRemovedNonTransactionally(src_parts, NonTransactionalRemovalKind::Republish);

            for (auto & part : dst_parts)
            {
                block_holders.push_back(dest_table_storage->fillNewPartName(part, dest_data_parts_lock));
                dest_table_storage->renameTempPartAndReplaceUnlocked(part, dest_transaction, dest_data_parts_lock, /*rename_in_transaction=*/true);
            }

            for (auto & part : new_empty_covering_src_parts)
            {
                renameTempPartAndReplaceUnlocked(part, src_data_parts_lock, src_transaction, /*rename_in_transaction=*/true);
            }

            /// Under `leader_election`, re-fence both tables at the epochs captured at admission
            /// BEFORE `renameParts` publishes anything on shared storage. The `commit` calls below
            /// re-check leadership, but by then the renames have already happened, and they cannot
            /// detect a lease lost and reacquired while the parts were being cloned.
            try
            {
                dest_table_storage->assertWritableLeaderAtEpoch(dest_admission_epoch);
                assertWritableLeaderAtEpoch(src_admission_epoch);

                /// Publish both sides before committing either of them: the renames are the
                /// irreversible part, they re-check the fence per rename, and they undo what they
                /// already published if the lease goes stale in the middle of a batch. Both parts
                /// locks are held for the whole scope, so the reordering is not observable.
                dest_transaction.renameParts();

                /// Test hook for the cross-transaction window: the destination batch has fully
                /// published, and the source-side publish below is about to fail.
                fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_between_move_publishes,
                {
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "Simulated leadership loss between the two publishes of MOVE PARTITION TO TABLE (leader_election)");
                });

                src_empty_parts_renaming = true;
                src_transaction.renameParts();

                fiu_do_on(FailPoints::mt_throw_after_renaming_empty_parts,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after renaming empty parts");
                });

                /// Run every throw-capable step of BOTH commits before committing either of
                /// them. The leadership fence is not the only way a commit can fail: after it
                /// passes, `commit` still calls `IDataPartStorage::commitTransaction`,
                /// `getActivePartsToReplace`, `addNewPartAndRemoveCovered` and
                /// `NonTransactionalRemovalLocks::store`, any of which can throw. With the two
                /// commits back to back, a source side that failed in any of those after the
                /// destination had already committed would leave the moved partition visible in
                /// the destination while it is still present in the source, even though the
                /// command returns an exception. Preparing both sides here makes the commits
                /// below unable to fail at all, and a failure of either preparation is undone for
                /// the whole command by the handler below. A rejected side does not undo its own
                /// publish here: the handler undoes the source first, and the destination keeps
                /// its copy of the rows if the source could not retract. If the destination
                /// renamed its copy back right away, a source that has lost its lease would leave
                /// its empty covering parts to the next leader, and the rows in neither table.
                dest_transaction.validateCommitPreconditions(/*undo_published_renames_on_failure=*/ false);
                src_transaction.validateCommitPreconditions(/*undo_published_renames_on_failure=*/ false);

                /// Both leadership fences have passed; now run the rest of the throw-capable
                /// commit work of both sides, still before either of them is finalized.
                dest_transaction.prepareCommit(dest_data_parts_lock);

                /// Test hook for the last window in which the command can still fail: both
                /// commit preconditions have passed and the destination side has completed every
                /// step of its commit that can throw — its parts are durable under their
                /// persistent names and their removal locks are stored — and the source side is
                /// then rejected. This stands in for any throw from the source's own
                /// post-validation commit work.
                fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_between_move_commits,
                {
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "Simulated leadership loss between the two commits of MOVE PARTITION TO TABLE (leader_election)");
                });

                src_transaction.prepareCommit(src_data_parts_lock);
            }
            catch (...)
            {
                /// Undoing what `renameParts` already published (each aborted batch undoes its
                /// own renames) may still leave the OTHER side's fully-published batch visible
                /// under persistent names: when the source-side publish fails, the destination
                /// batch has already completed. Rename those parts back to their temporary
                /// directories too — after that, none of the staged parts is left under a
                /// persistent name, and their temporary names are deterministic. A regular
                /// rollback would leave them in the working sets as Outdated with storage still
                /// pointing at the temporary directories; a later retry of the same
                /// `MOVE PARTITION` re-creates those exact directories, and the lazy cleanup of
                /// the zombies would then destroy the retry's live part storage. Remove them from
                /// the working sets entirely: they were never visible to anyone. Skipped for
                /// `MergeTreeTransaction` to keep its CSN bookkeeping on the regular rollback
                /// path.
                if (!txn)
                {
                    /// The one step of the source that cannot be taken back is the removal of the
                    /// parts it moves out: it is written part by part (`NonTransactionalRemovalLocks::store`),
                    /// and a part whose removal is written stays removed on a storage that persists it,
                    /// whatever happens to the empty part that was to cover it. If that step has thrown,
                    /// the rows of such parts survive only in the destination copy, so it is committed
                    /// right here: every step of its commit that can throw has already run. The source
                    /// is retracted as usual, and the statement still returns the exception; the parts
                    /// of the source whose removal was not written stay in both tables. A duplicate is
                    /// preferable to a loss, and it is what committing the destination before the source
                    /// (without `prepareCommit`) would give.
                    const bool keep_destination_copy = src_transaction.removalOfCoveredPartsMayBePartiallyStored();

                    /// The two leases can expire independently, so the two undos must agree. The
                    /// source is undone first: if it can no longer retract its published empty
                    /// covering parts (the source lease was lost, and a successor may adopt them and
                    /// remove the covered source parts), the moved rows survive only in the
                    /// destination copy, so it must stay published too, even though the destination
                    /// lease is still held. The same holds when the source undo fails, and when a
                    /// rename back of the source returned only after the source lease was lost: it
                    /// may have reached the storage after the successor had adopted the empty part
                    /// and removed the parts that it covers (`publishMayHaveBeenAdopted`). The
                    /// destination then gives up its leadership epoch, and its copy becomes visible
                    /// when the next takeover of the destination table loads the parts from the
                    /// storage; a duplicate is preferable to a loss.
                    try
                    {
                        src_transaction.undoPublishedRenames();
                    }
                    catch (...)
                    {
                        if (keep_destination_copy)
                            dest_transaction.commit(dest_data_parts_lock);
                        else
                            dest_transaction.abandonPublishedRenames();
                        throw;
                    }

                    if (keep_destination_copy)
                        dest_transaction.commit(dest_data_parts_lock);
                    else if (src_transaction.publishMayHaveBeenAdopted())
                        dest_transaction.abandonPublishedRenames();
                    else
                        dest_transaction.undoPublishedRenames();

                    /// The abandoned parts keep their persistent names: they must not get temporary
                    /// ownership below, which is meant for the directories renamed back.
                    const auto dest_abandoned_parts = dest_transaction.getAbandonedPublishedParts();
                    const auto src_abandoned_parts = src_transaction.getAbandonedPublishedParts();
                    auto is_abandoned = [](const MutableDataPartsVector & abandoned, const MutableDataPartPtr & part)
                    {
                        return std::find(abandoned.begin(), abandoned.end(), part) != abandoned.end();
                    };

                    /// Only the renames of a `leader_election` side are journaled and undone above. A side
                    /// without it is left to the regular path: the destination to the regular rollback, the
                    /// source empty parts to `removeRolledBackEmptyPartsAndRethrow` in the handler below.
                    if (dest_table_storage->leader_election_ptr && !keep_destination_copy)
                    {
                        dest_transaction.rollbackPartsToTemporaryState(&dest_data_parts_lock);
                        /// Restore temporary ownership (cleared by `preparePartForCommit`) so the
                        /// destructors remove the never-published directories instead of leaving
                        /// stale leftovers.
                        for (auto & part : dst_parts)
                            if (!is_abandoned(dest_abandoned_parts, part))
                                part->is_temp = true;
                    }
                    if (leader_election_ptr)
                    {
                        src_transaction.rollbackPartsToTemporaryState(&src_data_parts_lock);
                        for (auto & part : new_empty_covering_src_parts)
                            if (!is_abandoned(src_abandoned_parts, part))
                                part->is_temp = true;
                        src_empty_parts_renaming = false;
                    }
                }
                throw;
            }

            dest_transaction.commit(dest_data_parts_lock);
            src_transaction.commit(src_data_parts_lock);
        }
        catch (...)
        {
            /// The empty parts covering the source parts are renamed on disk, so they have to be removed right away,
            /// see `removeRolledBackEmptyPartsAndRethrow`. It locks the parts, which the `try` block above has already unlocked.
            if (src_empty_parts_renaming)
                removeRolledBackEmptyPartsAndRethrow(new_empty_covering_src_parts, src_transaction);
            throw;
        }

        /// The moved-out source parts were retired by the covering empty parts committed above.
        /// Remove them without waiting for `old_parts_lifetime` and retire their block ids in the
        /// source deduplication log, like every other coverage-based retirement (see
        /// `renameAndCommitEmptyParts` and `replacePartitionFrom`). Without this, an `INSERT`
        /// retrying data that was just moved out of the source table would be silently
        /// deduplicated against block ids of a partition the source no longer contains.
        for (const auto & part : src_parts)
            part->remove_time.store(0, std::memory_order_relaxed);
        dropDeduplicationLogParts(src_parts, src_admission_epoch);

        /// Note: same elapsed time and profile events for all parts is used
        PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed(), profile_events_scope.getSnapshot()));
    }
    catch (...)
    {
        PartLog::addNewParts(getContext(), PartLog::createPartLogEntries(dst_parts, watch.elapsed()), ExecutionStatus::fromCurrentException("", true));
        throw;
    }

    clearOldPartsFromFilesystem();
}

ActionLock StorageMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();
    if (action_type == ActionLocks::PartsTTLMerge)
        return merger_mutator.ttl_merges_blocker.cancel();
    if (action_type == ActionLocks::PartsMove)
        return parts_mover.moves_blocker.cancel();
    if (action_type == ActionLocks::Cleanup)
        return cleanup_thread.getCleanupLock();

    return {};
}

void StorageMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge ||  action_type == ActionLocks::PartsTTLMerge)
        background_operations_assignee.trigger();
    else if (action_type == ActionLocks::PartsMove)
        background_moves_assignee.trigger();
    else if (action_type == ActionLocks::Cleanup)
        cleanup_thread.wakeup();
}

IStorage::DataValidationTasksPtr StorageMergeTree::getCheckTaskList(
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
        /// The leader may remove the files of this outdated part at any time, see `released_to_leader_cleanup`.
        if (part->getState() != MergeTreeDataPartState::Active && part->released_to_leader_cleanup.load(std::memory_order_relaxed))
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                            "The data part '{}' of table '{}' is outdated and its files are being removed by the leader",
                            *part_name, getStorageID().getFullTableName());
        data_parts.emplace_back(std::move(part));
    }
    else
        data_parts = getVisibleDataPartsVector(local_context);

    return std::make_unique<DataValidationTasks>(std::move(data_parts), local_context);
}

std::optional<CheckResult> StorageMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto component_guard = Coordination::setCurrentComponent("StorageMergeTree::checkDataNext");
    auto * data_validation_tasks = assert_cast<DataValidationTasks *>(check_task_list.get());
    auto local_context = data_validation_tasks->context;
    if (auto part = data_validation_tasks->next())
    {
        /// If the checksums file is not present, calculate the checksums and write them to disk.
        static constexpr auto checksums_path = "checksums.txt";
        bool noop = false;
        CheckResult result(part->name, true, "");
        if (!part->getDataPartStorage().existsFile(checksums_path))
        {
            try
            {
                auto calculated_checksums = checkDataPart(part, false, noop, /* is_cancelled */[]{ return false; }, /* throw_on_broken_projection */true);
                calculated_checksums.checkEqual(part->checksums, true, part->name);

                /// Persisting the recomputed `checksums.txt` writes into the directory of the part by its name,
                /// which for `leader_election` tables is on the shared storage. The part was checked without any
                /// tie to the leadership: this node may have been a follower then, and by now another leader may
                /// have removed the part and reused its name for other data, so the write would put the checksums
                /// of the checked part into the directory of another one. A check of the lease here does not
                /// tell that, so the part is only validated, on the leader as well, and the missing file is
                /// reported without repairing. `checksums.txt` is optional for a part.
                if (leader_election_ptr)
                    return CheckResult(part->name, true, "Checksums are missing; not rewritten because the part is on shared storage (leader_election).");

                auto & part_mutable = const_cast<IMergeTreeDataPart &>(*part);
                part_mutable.writeChecksums(part->checksums, local_context->getWriteSettings());

                result = CheckResult(part->name, true, "Checksums recounted and written to disk.");
            }
            catch (...)
            {
                if (isRetryableException(std::current_exception()))
                    throw;

                tryLogCurrentException(log, __PRETTY_FUNCTION__);
                result = CheckResult(part->name, false, "Check of part finished with error: '" + getCurrentExceptionMessage(false) + "'");
            }
        }
        else
        {
            try
            {
                checkDataPart(part, true, noop, /* is_cancelled */[]{ return false; }, /* throw_on_broken_projection */true);
            }
            catch (...)
            {
                if (isRetryableException(std::current_exception()))
                    throw;

                result = CheckResult(part->name, false, getCurrentExceptionMessage(false));
            }
        }

        /// The checksums say only that the files are the ones that were written, so the projections are verified in both cases.
        if (local_context->getSettingsRef()[Setting::check_query_verify_projection_deleted_rows])
            result = addProjectionContentsCheck(part, local_context, std::move(result));
        return result;
    }

    return {};
}


namespace
{

/// A backup entry of a file of a `leader_election` table: the file is read only in the leadership epoch that has
/// admitted the backup.
///
/// The entries address the files of the parts by path, and the backup reads them long after the entries were
/// made. The files of a part do not change while this node is the leader that has admitted the backup. After a
/// leadership change another node may remove the part, and the name of the part may be given to another part
/// (the block numbers are counted from the beginning after the table is emptied and a leader restarts). Once this
/// node has refreshed what it knows about the disk, the path leads to the files of that other part, and the
/// backup would store them under the sizes and the checksums of the original one.
///
/// So `check_leadership` runs before the path is resolved to the blobs of the file and once more after that (see
/// `inAdmissionEpoch`). A node that is the writable leader of the admission epoch after the resolution has been
/// that leader all the time since the admission, whatever the thread has waited for in between: the epoch is
/// incremented at every acquisition. So the blobs are the ones of the original file. What is read from them
/// later is the original content, or the read fails: the key of a blob is not given to other content. The same
/// holds for the small files that an entry has read into memory when it was made, after the admission.
///
/// The entry gives no disk. With a disk the backup copies the file by its path on its own, natively or through
/// the buffers of the disk (see `BackupImpl::writeFile`): it resolves the path outside of the entry, after it has
/// waited for the destination. Without a disk every byte goes through `getReadBuffer`, so a backup of such a table
/// to an object storage of the same kind is not copied on the side of the object storage.
class BackupEntryFencedByLeadership final : public IBackupEntry
{
public:
    using CheckLeadership = std::shared_ptr<const std::function<void()>>;

private:
    BackupEntryPtr entry;
    /// One for all the entries of a backup of a table.
    CheckLeadership check_leadership;

    /// Runs `access`, which resolves the path of the file, and makes sure that the node has been the writable
    /// leader of the admission epoch when the path was resolved.
    template <typename Access>
    auto inAdmissionEpoch(Access && access) const
    {
        (*check_leadership)();
        auto result = access();
        (*check_leadership)();
        return result;
    }

public:
    BackupEntryFencedByLeadership(BackupEntryPtr entry_, CheckLeadership check_leadership_)
        : entry(std::move(entry_))
        , check_leadership(std::move(check_leadership_))
    {
    }

    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> getReadBuffer(const ReadSettings & read_settings) const override
    {
        return inAdmissionEpoch([&] { return entry->getReadBuffer(read_settings); });
    }

    [[nodiscard]] std::unique_ptr<SeekableReadBuffer> getReadBufferForEncryptionHeader(const ReadSettings & read_settings) const override
    {
        return inAdmissionEpoch([&] { return entry->getReadBufferForEncryptionHeader(read_settings); });
    }

    /// The checksums are calculated from the content of the file, and all of it is read inside the call.
    [[nodiscard]] UInt128 getChecksum(const ReadSettings & read_settings) const override
    {
        return inAdmissionEpoch([&] { return entry->getChecksum(read_settings); });
    }

    [[nodiscard]] std::optional<UInt128> getPartialChecksum(UInt64 limit, const ReadSettings & read_settings) const override
    {
        return inAdmissionEpoch([&] { return entry->getPartialChecksum(limit, read_settings); });
    }

    /// The size is asked from the disk by the path if the part has not recorded it.
    [[nodiscard]] UInt64 getSize() const override
    {
        return inAdmissionEpoch([&] { return entry->getSize(); });
    }

    [[nodiscard]] String getRemotePath() const override
    {
        return inAdmissionEpoch([&] { return entry->getRemotePath(); });
    }

    /// See the comment of the class.
    [[nodiscard]] DiskPtr getDisk() const override { return nullptr; }

    [[nodiscard]] DataSourceDescription getDataSourceDescription() const override { return entry->getDataSourceDescription(); }
    [[nodiscard]] bool isEncryptedByDisk() const override { return entry->isEncryptedByDisk(); }
    [[nodiscard]] bool isFromFile() const override { return entry->isFromFile(); }
    [[nodiscard]] bool isFromImmutableFile() const override { return entry->isFromImmutableFile(); }
    [[nodiscard]] bool isFromRemoteFile() const override { return entry->isFromRemoteFile(); }
    [[nodiscard]] bool isFromSnapshot() const override { return entry->isFromSnapshot(); }
    [[nodiscard]] bool isNativeCopyAllowed() const override { return entry->isNativeCopyAllowed(); }
    [[nodiscard]] String getEndpointURI() const override { return entry->getEndpointURI(); }
    [[nodiscard]] String getNamespace() const override { return entry->getNamespace(); }
    [[nodiscard]] String getFilePath() const override { return entry->getFilePath(); }
    [[nodiscard]] bool isReference() const override { return entry->isReference(); }
    [[nodiscard]] String getReferenceTarget() const override { return entry->getReferenceTarget(); }
};

}

void StorageMergeTree::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    auto local_context = backup_entries_collector.getContext();

    /// TODO(unique-key): support BACKUP.
    if (auto uk_metadata = getInMemoryMetadataPtr(local_context, false); uk_metadata && uk_metadata->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "BACKUP is not supported for UNIQUE KEY tables yet: a restored part is renamed, and "
            "the delete bitmaps held for it are filed under its old name.");

    /// Under `leader_election` only the writable leader has an authoritative set of parts. A follower
    /// learns about the parts the leader commits only through the periodic `refreshDataParts` scan, so a
    /// backup built from its in-memory set could silently miss committed data. Refreshing synchronously
    /// here would not make it safe either: the leader does not know which parts a follower's backup still
    /// references, so it may merge them away and delete their files while the backup is being written.
    /// `isLeaderAndWritable` also excludes the takeover window, in which a new leader has not yet loaded
    /// what the previous one committed.
    /// The epoch is taken before the gate, as in `restoreDataFromBackup`.
    const UInt64 admission_epoch = currentLeadershipEpoch();
    if (leader_election_ptr)
        leader_election_ptr->assertIsLeaderAndWritable();

    DataPartsVector data_parts;
    if (partitions)
        data_parts = getVisibleDataPartsVectorInPartitions(local_context, getPartitionIDsFromQuery(*partitions, local_context));
    else
        data_parts = getVisibleDataPartsVector(local_context);

    Int64 min_data_version = std::numeric_limits<Int64>::max();
    for (const auto & data_part : data_parts)
        min_data_version = std::min(min_data_version, data_part->info.getDataVersion() + 1);

    auto parts_backup_entries = backupParts(data_parts, data_path_in_backup, backup_settings, local_context);

    /// Once this node is not the leader anymore, the leader does not know which parts the backup still reads:
    /// see `BackupEntryFencedByLeadership`. The check does not keep the table alive.
    BackupEntryFencedByLeadership::CheckLeadership check_leadership;
    if (leader_election_ptr)
    {
        std::weak_ptr<const StorageMergeTree> weak_storage = std::static_pointer_cast<const StorageMergeTree>(shared_from_this());
        check_leadership = std::make_shared<const std::function<void()>>([weak_storage, storage_id = getStorageID(), admission_epoch]
        {
            auto storage = weak_storage.lock();
            if (!storage)
                throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} was dropped while it was being backed up", storage_id.getNameForLogs());

            try
            {
                storage->assertWritableLeaderAtEpoch(admission_epoch);
            }
            catch (Exception & e)
            {
                e.addMessage("While reading a file of table {} for a backup: the leadership has changed since the backup "
                    "was admitted, so the files of the parts may have been replaced. Run the backup again on the leader",
                    storage_id.getNameForLogs());
                throw;
            }
        });
    }

    for (auto & part_backup_entries : parts_backup_entries)
    {
        if (check_leadership)
        {
            for (auto & [_, backup_entry] : part_backup_entries.backup_entries)
                backup_entry = std::make_shared<BackupEntryFencedByLeadership>(std::move(backup_entry), check_leadership);
        }
        backup_entries_collector.addBackupEntries(std::move(part_backup_entries.backup_entries));
    }

    backup_entries_collector.addBackupEntries(backupMutations(min_data_version, data_path_in_backup));
}


BackupEntries StorageMergeTree::backupMutations(UInt64 version, const String & data_path_in_backup) const
{
    std::lock_guard lock(currently_processing_in_background_mutex);

    const String mutations_path_in_backup = joinBackupPath(data_path_in_backup, "mutations");
    BackupEntries backup_entries;
    for (auto it = current_mutations_by_version.lower_bound(version); it != current_mutations_by_version.end(); ++it)
        backup_entries.emplace_back(joinBackupPath(mutations_path_in_backup, fmt::format("{:010}.txt", it->first)), it->second.backup());
    return backup_entries;
}


void StorageMergeTree::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    /// The election of a table that the `RESTORE` has just created (or that was created right before it) runs in the
    /// background, started by `startup`. Without the wait, the `RESTORE` would be rejected below while the first
    /// attempt is still running, and would leave the table empty. If another server holds the lease of the table, the
    /// check below rejects the `RESTORE` as before.
    if (leader_election_ptr)
        leader_election_ptr->waitForElectionAttempt();

    /// Capture the leadership epoch BEFORE the admission gate, like `write` does: sampled after
    /// the gate, a `RESTORE` admitted under one lease that survives a lose-and-reacquire window
    /// and only then samples the epoch would inherit the new epoch without ever passing the new
    /// epoch's writable-leader check. Captured first, any leadership change after the gate makes
    /// every later fence of the restore fail closed.
    const UInt64 admission_epoch = currentLeadershipEpoch();

    /// Fail closed at admission: `restorePartFromBackup` streams every file of the backup into
    /// `tmp_restore_<part>-…` directories under the table's data path — which is the SHARED
    /// object storage prefix under `leader_election` — long before `attachRestoredParts`
    /// publishes anything. Without this check a follower could write the whole backup into
    /// another node's shared prefix and be rejected only at the final publish.
    /// The setting `table_readonly` is not checked here: `restoreDataFromBackupAtEpoch` checks it
    /// and admits a read-only table that the `RESTORE` itself has created (`create_table = 'create'`).
    /// A table on a static storage cannot take the restored parts in any case, so it is rejected
    /// here, before anything is written.
    if (isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode: it is on a static storage");
    if (leader_election_ptr)
        leader_election_ptr->assertIsLeaderAndWritable();

    /// The epoch is fixed here and threaded through every stage (`RestoredPartsHolder`): the
    /// backup metadata reads and the non-empty-table check in `restoreDataFromBackupAtEpoch`
    /// run after admission, so a lease lost and reacquired during them must be rejected too —
    /// an interim leader may have written into this table in that window.
    restoreDataFromBackupAtEpoch(restorer, data_path_in_backup, partitions, admission_epoch);
}

void StorageMergeTree::attachRestoredParts(
    MutableDataPartsVector && parts, const ContextPtr & query_context, const std::optional<ZooKeeperRetriesInfo> &, UInt64 admission_epoch)
{
    /// Same admission-epoch fence as `attachPartition`, except the epoch is the one sampled when
    /// the `RESTORE` command was admitted (not at this publish step, which runs long after): a
    /// lease lost during the restore must fail closed before each rename even if this node has
    /// reacquired leadership meanwhile, and the whole batch is published through a single
    /// transaction so that a lease lost in the middle undoes the renames already done instead of
    /// leaving the restore partially applied.
    if (parts.empty())
        return;

    /// It's important to create it outside of lock scope because
    /// otherwise it can lock parts in destructor and deadlock is possible.
    MergeTreeData::Transaction transaction(*this, NO_TRANSACTION_RAW);
    {
        if (leader_election_ptr)
            transaction.setPublishFenceEpoch(admission_epoch);

        auto lock = lockParts();

        /// Check the size limits of a temporary table for all the parts before publishing any of them,
        /// with the settings of the `RESTORE` query: a restore that does not fit is rejected as a whole, as `ATTACH PARTITION`.
        throwIfTemporaryTableSizeLimitsExceededForReplacement(query_context, lock, parts, std::nullopt);

        std::vector<std::unique_ptr<PlainCommittingBlockHolder>> block_holders;

        for (auto part : parts)
        {
            /// Mutation versions are numbered per table, so a carried-over one would name a version this table never reached.
            part->info.mutation = 0;
            block_holders.emplace_back(fillNewPartName(part, lock));
            renameTempPartAndAdd(part, transaction, lock, /*rename_in_transaction=*/ true);
        }

        try
        {
            assertWritableLeaderAtEpoch(admission_epoch);
            transaction.renameParts();
        }
        catch (...)
        {
            /// The restored parts never became visible; remove them from the working set and
            /// restore temporary ownership (cleared by `preparePartForCommit`) so their
            /// never-published directories are removed by the destructors.
            transaction.rollbackPartsToTemporaryState(&lock);
            for (auto & part : parts)
                part->is_temp = true;
            throw;
        }

        transaction.commit(lock);
    }
}

StorageMergeTree::MutationsSnapshot::MutationsSnapshot(Params params_, MutationCounters counters_, MutationsByVersion mutations_snapshot, DataPartsVector patches_)
    : MutationsSnapshotBase(std::move(params_), std::move(counters_), std::move(patches_))
    , mutations_by_version(std::move(mutations_snapshot))
{
}

MutationCommands StorageMergeTree::MutationsSnapshot::getOnFlyMutationCommandsForPart(const DataPartPtr & part) const
{
    MutationCommands result;
    UInt64 part_data_version = part->info.getDataVersion();

    for (const auto & [mutation_version, commands] : mutations_by_version | std::views::reverse)
    {
        if (mutation_version <= part_data_version)
            break;

        addSupportedCommands(*commands, mutation_version, result);
    }

    /// A command that names a partition applies to that partition alone. Selecting the pending commands
    /// by mutation version alone applied it to every part whose data version predates the mutation, so
    /// while a `CLEAR COLUMN c IN PARTITION p` was pending, reads of *all* partitions answered the
    /// column's default, and went back to the stored values once the mutation materialized.
    filterCommandsOutsidePartition(result, part->info.getOriginalPartitionId());

    std::reverse(result.begin(), result.end());
    return result;
}

NameSet StorageMergeTree::MutationsSnapshot::getColumnsChangedOnFly() const
{
    NameSet res = getColumnsUpdatedInPatches();
    if (!hasDataMutations() && !hasAlterMutations() && !hasMetadataMutations())
        return res;

    for (const auto & [version, commands] : mutations_by_version)
        addColumnsChangedOnFly(*commands, res);

    return res;
}

MergeTreeData::MutationsSnapshotPtr StorageMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    DataPartsVector patch_parts;
    MutationCounters mutations_snapshot_counters;
    MutationsSnapshot::MutationsByVersion mutations_snapshot;

    if (params.need_patch_parts)
        patch_parts = getPatchPartsVectorForInternalUsage();

    std::lock_guard lock(currently_processing_in_background_mutex);
    if (!params.need_data_mutations && !params.need_alter_mutations && mutation_counters.num_metadata <= 0)
        return std::make_shared<MutationsSnapshot>(params, std::move(mutations_snapshot_counters), std::move(mutations_snapshot), std::move(patch_parts));

    UInt64 max_mutation_version = std::numeric_limits<UInt64>::max();
    if (params.max_mutation_versions && !params.max_mutation_versions->empty())
        max_mutation_version = params.max_mutation_versions->begin()->second;

    for (const auto & [version, entry] : current_mutations_by_version)
    {
        /// Copy a pointer to all commands to avoid extracting and copying them.
        /// Required commands will be copied later only for specific parts.
        if (version <= max_mutation_version && MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(params, *entry.commands))
        {
            mutations_snapshot.emplace(version, entry.commands);
            incrementMutationsCounters(mutations_snapshot_counters, *entry.commands);
        }
    }

    return std::make_shared<MutationsSnapshot>(params, std::move(mutations_snapshot_counters), std::move(mutations_snapshot), std::move(patch_parts));
}

MutationCounters StorageMergeTree::getMutationCounters() const
{
    std::lock_guard lock(currently_processing_in_background_mutex);
    return mutation_counters;
}

void StorageMergeTree::startBackgroundMovesIfNeeded()
{
    /// `changeSettings` calls this on a `storage_policy` change before the metadata commit. For a
    /// table whose workers are disabled (attached with `table_readonly = 1`, or in the middle of a
    /// `table_readonly` toggle), the toggle itself starts the move assignee in `startBackgroundWorkers`.
    ///
    /// Nothing is started after `shutdown`. `shutdown` publishes `shutdown_called` before finishing the
    /// assignee, so re-checking it after `start` closes the race with a concurrent `shutdown`: either it
    /// finishes the assignee started here, or this re-check observes the flag and finishes it itself.
    if (shutdown_called.load())
        return;

    if (background_workers_enabled && areBackgroundMovesNeeded())
    {
        background_moves_assignee.start();
        if (shutdown_called.load())
            background_moves_assignee.finish();
    }
}

bool StorageMergeTree::scheduleDataMovingJob(BackgroundJobsAssignee & assignee)
{
    if (!background_workers_enabled || shutdown_called.load())
        return false;

    return MergeTreeData::scheduleDataMovingJob(assignee);
}

void StorageMergeTree::startBackgroundWorkers(StartedBackgroundWorkers * started)
{
    StartedBackgroundWorkers ignored;
    if (!started)
        started = &ignored;

    cleanup_thread.start();
    started->operations = background_operations_assignee.start();

    /// Models a scheduling failure after some workers were already started.
    fiu_do_on(FailPoints::mt_alter_readonly_throw_in_start_background_workers,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while starting background workers");
    });

    if (areBackgroundMovesNeeded())
        started->moves = background_moves_assignee.start();
    startOutdatedAndUnexpectedDataPartsLoadingTask();
}

void StorageMergeTree::finishBackgroundWorkers(const StartedBackgroundWorkers & started) noexcept
{
    /// Runs on a rollback path, so a failure here must not replace the exception being propagated.
    /// The workers are disabled, so their scheduling functions return at once and `finish` does not
    /// wait for any job of this table; there is nothing queued in the executors to cancel either.
    try
    {
        if (started.operations)
            background_operations_assignee.finish();
        if (started.moves)
            background_moves_assignee.finish();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to tear down the background workers started by a rolled back ALTER");
    }
}

void StorageMergeTree::enableBackgroundWorkers() noexcept
{
    background_workers_enabled = true;
}

void StorageMergeTree::wakeupBackgroundWorkers() noexcept
{
    /// Runs on a rollback path as well, so a failure here must not replace the exception being
    /// propagated. A worker that was not woken up here wakes up by itself after its backoff. The
    /// part loaders returned without loading while the workers were disabled; a loader that saw a
    /// writable table re-arms itself, one that saw the temporary `table_readonly = 1` of a failed
    /// 0 -> 1 commit does not, so they are scheduled again explicitly, which is also faster.
    ///
    /// Nothing is woken up after `shutdown`: it has already stopped the part loaders and the cleanup
    /// thread, and re-arming them here (e.g. from the rollback of a failed settings `ALTER`) would let
    /// them fire on a shut-down table, possibly while `~MergeTreeData` destroys the state they touch.
    /// `shutdown` publishes `shutdown_called` before stopping them, so re-checking it after the wake-up
    /// closes the race with a concurrent `shutdown`: either it stops what was woken up here, or this
    /// re-check observes the flag and stops it itself.
    if (shutdown_called.load())
        return;

    try
    {
        background_operations_assignee.trigger();
        background_moves_assignee.trigger();
        cleanup_thread.wakeup();
        startOutdatedAndUnexpectedDataPartsLoadingTask();

        if (shutdown_called.load())
            stopAllBackgroundTasks();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to wake up the background workers");
    }
}

void StorageMergeTree::disableBackgroundWorkers() noexcept
{
    background_workers_enabled = false;
}

std::unique_ptr<MergeTreeSettings> StorageMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getMergeTreeSettings());
}

PreparedSetsCachePtr StorageMergeTree::getPreparedSetsCache(Int64 mutation_id)
{
    auto l = std::lock_guard(mutation_prepared_sets_cache_mutex);

    /// Cleanup stale entries where the shared_ptr is expired.
    while (!mutation_prepared_sets_cache.empty())
    {
        auto it = mutation_prepared_sets_cache.begin();
        if (it->second.lock())
            break;
        mutation_prepared_sets_cache.erase(it);
    }

    /// Look up an existing entry.
    auto it = mutation_prepared_sets_cache.find(mutation_id);
    if (it != mutation_prepared_sets_cache.end())
    {
        /// If the entry is still alive, return it.
        auto existing_set_cache = it->second.lock();
        if (existing_set_cache)
            return existing_set_cache;
    }

    /// Create new entry.
    auto cache = std::make_shared<PreparedSetsCache>();
    mutation_prepared_sets_cache[mutation_id] = cache;
    return cache;
}

bool StorageMergeTree::isReadonlySettingSet() const
{
    return isStaticStorage() || (*getSettings())[MergeTreeSetting::table_readonly];
}

bool StorageMergeTree::isTableReadonly() const
{
    /// `readonly_commit_in_flight` keeps the durable value visible while a `table_readonly` 1 -> 0
    /// `ALTER` has already published the new settings in memory but has not committed them.
    return readonly_commit_in_flight || isReadonlySettingSet();
}

void StorageMergeTree::assertNotReadonly() const
{
    if (isTableReadonly())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode");
    if (leader_election_ptr)
    {
        /// User-facing write gate: rejects writes both when we are not the leader and
        /// when we hold the lease but the post-failover takeover-sync callback is still
        /// in progress. The latter window is short but must not admit user `INSERT`s —
        /// they would allocate block numbers from the stale pre-takeover counter and
        /// race with the new leader's own writes, causing data loss on failover.
        leader_election_ptr->assertIsLeaderAndWritable();
    }
}

bool StorageMergeTree::canRunDestructiveCleanup() const
{
    if (!leader_election_ptr)
        return true;

    /// Test hook: deterministically simulate a lease that went stale before a destructive
    /// cleanup (e.g. between a partition DDL's commit and its synchronous cleanup).
    fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_cleanup, { return false; });

    /// `isLeader()` returns false once the last successful lease renewal is older than the
    /// freshness threshold, so a stale leader (whose heartbeat — and therefore its
    /// leadership-loss callback — stalled) fails closed here even before `cleanup_thread.stop()`
    /// runs. Note we deliberately use `isLeader()` (lease freshness), not
    /// `isLeaderAndWritable()`: cleanup must keep running during the short post-failover
    /// takeover-sync window when writes are not enabled yet but the lease is held.
    return leader_election_ptr->isLeader();
}

UInt64 StorageMergeTree::currentLeadershipEpoch() const
{
    return leader_election_ptr ? leader_election_ptr->leadershipEpoch() : 0;
}

String StorageMergeTree::getLeadershipEpochName(UInt64 epoch) const
{
    return leader_election_ptr ? leader_election_ptr->getLeadershipEpochName(epoch) : String();
}

UInt64 StorageMergeTree::getAbandonedStorageRollbacks() const
{
    return leader_election_ptr ? leader_election_ptr->getAbandonedStorageRollbacks() : 0;
}

void StorageMergeTree::stepDownFromLeadershipEpoch(UInt64 epoch) const noexcept
{
    if (leader_election_ptr)
        leader_election_ptr->stepDownFromEpoch(epoch);
}

bool StorageMergeTree::hasLeaderElection() const
{
    return leader_election_ptr != nullptr;
}

void StorageMergeTree::onRefreshedFromSharedStorage()
{
    /// The leader has its mutations from its own commands and from its takeover. A follower has loaded them when the
    /// table was loaded, and the leader may have killed some since then, or finished and removed them: such an entry
    /// would stay in memory here, and a query with `apply_mutations_on_fly` would keep applying a killed mutation.
    /// The file of a killed mutation is removed, while the periodic refresh of the disk may keep listing it (it does
    /// not list the files of a directory again), so the objects of the files are looked at. Without the lock of the
    /// mutations: this is a request to the object storage per mutation. The entries of mutations that the leader has
    /// added since the table was loaded are not loaded here, as the cached listing does not have them; the takeover
    /// loads them with a full listing (`loadMutations`).
    if (!leader_election_ptr || mayMutateSharedStorage())
        return;

    struct LoadedEntry
    {
        UInt64 version;
        DiskPtr disk;
        String file_name;
    };
    std::vector<LoadedEntry> loaded_entries;
    {
        std::lock_guard lock(currently_processing_in_background_mutex);
        for (const auto & [version, entry] : current_mutations_by_version)
            if (entry.disk)
                loaded_entries.push_back({version, entry.disk, entry.file_name});
    }

    std::vector<LoadedEntry> removed_entries;
    for (auto & loaded_entry : loaded_entries)
    {
        const String path = pathToGenericString(fs::path(relative_data_path) / loaded_entry.file_name);
        bool object_exists = true;
        try
        {
            object_exists = loaded_entry.disk->checkUniqueId(loaded_entry.disk->getUniqueId(path));
        }
        catch (...)
        {
            if (getCurrentExceptionCode() == ErrorCodes::FILE_DOESNT_EXIST)
                object_exists = false;
            else
                tryLogCurrentException(log, fmt::format("While checking whether the mutation entry {} still exists", loaded_entry.file_name));
        }

        if (!object_exists)
            removed_entries.push_back(std::move(loaded_entry));
    }

    if (removed_entries.empty())
        return;

    {
        std::lock_guard lock(currently_processing_in_background_mutex);
        for (const auto & removed_entry : removed_entries)
        {
            auto it = current_mutations_by_version.find(removed_entry.version);
            /// The entry may have been replaced meanwhile by a takeover (this node became the leader).
            if (it == current_mutations_by_version.end() || it->second.file_name != removed_entry.file_name || mayMutateSharedStorage())
                continue;

            LOG_INFO(log, "Mutation {} is no longer present on shared storage (killed or cleaned up by the leader); "
                "removing its in-memory entry", removed_entry.file_name);
            if (!it->second.is_done)
                decrementMutationsCounters(mutation_counters, *it->second.commands);
            current_mutations_by_version.erase(it);
        }
    }

    /// As in `loadMutations`, after the lock of the mutations is released.
    std::lock_guard wait_lock(mutation_wait_mutex);
    mutation_wait_event.notify_all();
}

void StorageMergeTree::onPartsRefreshedFromSharedStorage(std::chrono::steady_clock::time_point view_time, Names parts_to_keep)
{
    if (leader_election_ptr)
        leader_election_ptr->publishReaderView(view_time, std::move(parts_to_keep));
}

std::optional<String> StorageMergeTree::getObservedMovedPartsMarkOfLeader(std::chrono::steady_clock::time_point time)
{
    if (!leader_election_ptr)
        return {};
    return leader_election_ptr->getObservedMovedPartsMark(time);
}

std::optional<String> StorageMergeTree::readMovedPartsMarkOfLeader()
{
    if (!leader_election_ptr)
        return {};
    return leader_election_ptr->readMovedPartsMark();
}

void StorageMergeTree::onSourceOfMovedPartReplaced(const DataPartPtr & source)
{
    if (!leader_election_ptr)
        return;

    /// The entry is added first: if that fails, nothing is announced, and the caller has changed nothing yet.
    std::lock_guard lock(leader_election_state->sources_of_moved_parts_mutex);
    auto & kept = leader_election_state->sources_of_moved_parts.emplace_back();
    kept.part = source;
    kept.generation = leader_election_ptr->announceRemovalOfMovedPart();
}

void StorageMergeTree::releaseSourcesOfMovedParts(bool wait)
{
    if (!leader_election_ptr)
        return;

    UInt64 max_generation = 0;
    {
        std::lock_guard lock(leader_election_state->sources_of_moved_parts_mutex);
        for (const auto & source : leader_election_state->sources_of_moved_parts)
            max_generation = std::max(max_generation, source.generation);
    }

    if (max_generation == 0)
        return;

    /// A server that has stopped being the leader does not wait: the parts are dropped by the callback of the loss of
    /// leadership, and their directories stay on the storage. Neither does a server whose lease is not valid anymore
    /// because its heartbeat is stalled: the parts are kept here until the cleanup thread calls this again.
    const UInt64 generation_in_lease = wait
        ? leader_election_ptr->waitForMovedPartsGenerationInLease(max_generation)
        : leader_election_ptr->getMovedPartsGenerationInLease();

    /// Destroyed after the mutex is released: the last reference to a part removes its directory from the storage.
    VectorWithMemoryTracking<DataPartPtr> released;
    {
        std::lock_guard lock(leader_election_state->sources_of_moved_parts_mutex);
        auto & sources = leader_election_state->sources_of_moved_parts;
        released.reserve(sources.size());

        size_t kept = 0;
        for (size_t i = 0; i < sources.size(); ++i)
        {
            if (sources[i].generation <= generation_in_lease)
            {
                released.push_back(std::move(sources[i].part));
            }
            else
            {
                if (kept != i)
                    sources[kept] = std::move(sources[i]);
                ++kept;
            }
        }
        sources.resize(kept);
    }

    if (!released.empty())
        LOG_DEBUG(log, "The lease has recorded the removal of the previous copies of {} moved parts (leader_election)", released.size());
}

void StorageMergeTree::dropSourcesOfMovedParts()
{
    if (!leader_election_state)
        return;

    /// Destroyed after the mutex is released.
    VectorWithMemoryTracking<LeaderElectionState::SourceOfMovedPart> dropped;
    {
        std::lock_guard lock(leader_election_state->sources_of_moved_parts_mutex);
        dropped.swap(leader_election_state->sources_of_moved_parts);
    }
}

bool StorageMergeTree::isWritableLeaderAtEpoch(UInt64 epoch) const
{
    if (!leader_election_ptr)
        return true;

    /// The state first, the epoch second: an acquisition increments the epoch before it publishes the leadership, and
    /// it publishes the writable state only after the takeover synchronization. So if the node is the writable leader
    /// because of a later acquisition, the epoch that is read after that is already another one.
    return leader_election_ptr->isLeaderAndWritable() && leader_election_ptr->leadershipEpoch() == epoch;
}

void StorageMergeTree::clearDataAfterPartitionDDL(std::string_view ddl_kind, bool with_mutations, UInt64 admission_epoch)
{
    /// See the comment in the header: under `leader_election` the lease freshness is re-checked
    /// before EACH destructive helper, because it may go stale between them; a stale lease must
    /// leave the cleanup to the current leader rather than touch the just-committed empty parts.
    if (!canRunDestructiveCleanup())
    {
        LOG_INFO(log, "Skipping synchronous cleanup after {}: the leadership lease is stale (leader_election)", ddl_kind);
        return;
    }

    /// See the comment in the header. The lease first, the epoch second, as in `dropPartsSelectedByCleanup`.
    if (currentLeadershipEpoch() != admission_epoch)
    {
        LOG_INFO(log, "Skipping synchronous cleanup after {}: the leadership epoch has changed since the command was admitted (leader_election)", ddl_kind);
        return;
    }

    /// Old parts are needed to be destroyed before clearing them from filesystem.
    if (with_mutations)
        clearOldMutations(/*truncate=*/ true, admission_epoch);
    clearOldPartsFromFilesystem();

    /// Test hook: deterministically simulate a lease that went stale inside the helpers above,
    /// after the first freshness check passed.
    bool lease_went_stale = !canRunDestructiveCleanup() || currentLeadershipEpoch() != admission_epoch;
    fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_before_clear_empty, { lease_went_stale = true; });
    if (lease_went_stale)
    {
        LOG_INFO(log, "Skipping the rest of the synchronous cleanup after {}: the leadership lease went stale, "
            "or the leadership epoch has changed since the command was admitted (leader_election)", ddl_kind);
        return;
    }

    clearEmptyParts();
}

void StorageMergeTree::throwIfTransactionalPartitionOpUnderLeaderElection(const MergeTreeTransactionPtr & txn, std::string_view command) const
{
    if (!txn || !leader_election_ptr)
        return;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "{} inside a transaction is not supported for tables with the leader_election setting: "
        "the final COMMIT TRANSACTION is not fenced by the leadership lease, so a leader that "
        "lost its lease could finalize the operation after failover, and what the operation "
        "changes on the shared storage at once is not taken back by ROLLBACK",
        command);
}

void StorageMergeTree::recordMutationVersionInLease(UInt64 version, UInt64 epoch)
{
    if (!leader_election_ptr)
        return;

    if (!leader_election_ptr->waitForMutationVersionInLease(version, epoch))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The lease does not record the version {} of a mutation: this node has stopped being the writable leader "
            "of the leadership epoch {} before it could write the lease (leader_election)",
            version, epoch);
}

void StorageMergeTree::confirmLeaseAfterMutationFilePublished(const String & file_name, UInt64 epoch)
{
    if (!leader_election_ptr)
        return;

    bool confirmed = leader_election_ptr->waitForLeaseRenewalStartedAfterNow(epoch);

    /// For testing: as if this node has stopped being the leader while the file was being published.
    fiu_do_on(FailPoints::merge_tree_leader_election_no_lease_renewal_after_mutation_published,
    {
        confirmed = false;
    });

    if (!confirmed)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The mutation {} is not accepted: this node has stopped being the writable leader of the leadership epoch {} "
            "before it could renew the lease after the file of the mutation was published, so it does not know whether "
            "the leader of the table has the mutation (leader_election)",
            file_name, epoch);
}

void StorageMergeTree::confirmLeaseAfterKilledMutationFileRemoved(const String & mutation_id, UInt64 epoch)
{
    if (!leader_election_ptr)
        return;

    bool confirmed = leader_election_ptr->waitForLeaseRenewalStartedAfterNow(epoch);

    /// For testing: as if this node has stopped being the leader while the file was being removed.
    fiu_do_on(FailPoints::merge_tree_leader_election_no_lease_renewal_after_mutation_killed,
    {
        confirmed = false;
    });

    if (!confirmed)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The cancellation of the mutation {} is not confirmed: this node has stopped being the writable leader of the "
            "leadership epoch {} before it could renew the lease after the file of the mutation was removed, so the "
            "leader of the table may still execute the mutation (leader_election)",
            mutation_id, epoch);
}

void StorageMergeTree::assertWritableLeaderAtEpoch(UInt64 admission_epoch) const
{
    if (!leader_election_ptr)
        return;

    /// Test hook: deterministically simulate a leadership loss+reacquire between a write's
    /// admission and its commit by presenting an older admission epoch than the current one, so
    /// the epoch comparison below rejects the write before any shared write. Placed here so every
    /// fenced publish path (insert, merge, mutation, partition DDL, attach) is covered.
    fiu_do_on(FailPoints::merge_tree_leader_election_stale_epoch_before_commit,
    {
        admission_epoch = admission_epoch >= 1 ? admission_epoch - 1 : admission_epoch + 1;
    });

    /// Must still be the writable leader (not merely hold the lease): user/background writes are
    /// only valid once the post-failover takeover sync has completed.
    leader_election_ptr->assertIsLeaderAndWritable();

    /// And must be the SAME leadership epoch that admitted this write. If leadership was lost and
    /// reacquired in between, the block numbers / dedup state were prepared under the previous
    /// lease; publishing the part now would race the new leadership's own writes.
    const UInt64 current_epoch = leader_election_ptr->leadershipEpoch();
    if (current_epoch != admission_epoch)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Leadership epoch changed ({} -> {}) between this write's admission and its commit; "
            "rejecting before publishing a part prepared under a stale lease (leader_election)",
            admission_epoch, current_epoch);
}

std::string StorageMergeTree::getPostfixForTempPartName() const
{
    /// See the comment in the header. The token must be stable within the process (temporary
    /// cleanup on restart matches only the `tmp_*` prefixes, not the token) and distinct across
    /// the server processes sharing the data path; a hash of the server UUID satisfies both.
    if (!(*getSettings())[MergeTreeSetting::leader_election])
        return "";

    static const std::string node_token = [] {
        SipHash hash;
        hash.update(toString(ServerUUID::get()));
        return getHexUIntLowercase(hash.get64());
    }();
    return node_token;
}

bool StorageMergeTree::mayMutateSharedStorage() const
{
    /// Without `leader_election` this is a standalone writer that owns its data outright.
    if (!(*getSettings())[MergeTreeSetting::leader_election])
        return true;

    /// Otherwise only the lease-holding leader may write to shared storage. This is keyed on
    /// `isLeader()` (lease freshness), matching `canRunDestructiveCleanup`: during the
    /// post-failover takeover sync `writes_enabled` is still false but the lease is held, and
    /// the callback must be able to reconcile shared state. `leader_election_ptr` is not a leader
    /// until `startup` starts it, so initial part/mutation/dedup loading runs read-only.
    return leader_election_ptr && leader_election_ptr->isLeader();
}

Pipe StorageMergeTree::alterPartition(
    const StorageMetadataPtr & metadata_snapshot,
    const PartitionCommands & commands,
    ContextPtr query_context)
{
    /// Defense-in-depth: enforce leader/readonly guard at the dispatcher level. The
    /// per-command handlers that mutate shared data (`dropPart`, `dropPartition`,
    /// `attachPartition`, `replacePartitionFrom`, `movePartitionToTable`) already call
    /// `assertNotReadonly` themselves, but other commands dispatch into shared
    /// `MergeTreeData` methods (`dropDetached`, `movePartitionToDisk`,
    /// `movePartitionToVolume`) that do not, so a follower could otherwise mutate
    /// shared object storage. `FREEZE`/`UNFREEZE` write to the table's disks, which are
    /// shared object storage under `leader_election`, so there they are leader-only; only
    /// for tables without `leader_election` do they stay node-local and unrestricted.
    ///
    /// No partition command of a table with `leader_election` runs inside a transaction. The commands that
    /// publish parts would be finalized by a `COMMIT` that the lease does not fence, and the other ones
    /// (`DROP DETACHED`, `FREEZE` / `UNFREEZE`, the moves between disks and volumes) are not a part of a
    /// transaction at all: they change the shared storage at once, and `ROLLBACK` does not take that back.
    /// The interpreter refuses a query that names the table itself, because its disks do not support
    /// transactions; a query that names an `Alias` table in front of it with
    /// `throw_on_unsupported_query_inside_transaction` disabled gets here.
    if (const auto txn = query_context->getCurrentTransaction(); txn && leader_election_ptr && !commands.empty())
        throwIfTransactionalPartitionOpUnderLeaderElection(txn, commands.front().typeToString());

    for (const auto & command : commands)
    {
        switch (command.type)
        {
            case PartitionCommand::FREEZE_PARTITION:
            case PartitionCommand::FREEZE_ALL_PARTITIONS:
            case PartitionCommand::UNFREEZE_PARTITION:
            case PartitionCommand::UNFREEZE_ALL_PARTITIONS:
                /// `FREEZE`/`UNFREEZE` write to / delete from `shadow/<backup>/<relative_data_path>`
                /// on the table's disks. Under `leader_election` those are the shared `S3`/`Azure`
                /// disks (and `shadow/increment.txt` is per-node, so default backup names collide
                /// across nodes), so only the leader may run them. For other tables these are
                /// node-local backup operations and remain unrestricted (including on a
                /// `table_readonly` table), so we gate only on leadership here, not `assertNotReadonly`.
                if (leader_election_ptr)
                    leader_election_ptr->assertIsLeaderAndWritable();
                continue;
            default:
                assertNotReadonly();
                break;
        }
    }
    return MergeTreeData::alterPartition(metadata_snapshot, commands, query_context);
}

void StorageMergeTree::assertCanCommitTransaction() const
{
    if (leader_election_ptr)
        leader_election_ptr->assertIsLeader();
}

std::unique_ptr<PlainCommittingBlockHolder> StorageMergeTree::fillNewPartName(MutableDataPartPtr & part, DataPartsLock &)
{
    auto block_holder = allocateBlockNumber(CommittingBlock::Op::NewPart);

    part->info.min_block = block_holder->block.number;
    part->info.max_block = block_holder->block.number;
    part->setName(part->getNewName(part->info));

    return block_holder;
}

std::unique_ptr<PlainCommittingBlockHolder> StorageMergeTree::fillNewPartNameAndResetLevel(MutableDataPartPtr & part, DataPartsLock &)
{
    auto block_holder = allocateBlockNumber(CommittingBlock::Op::NewPart);

    part->info.min_block = block_holder->block.number;
    part->info.max_block = block_holder->block.number;
    part->info.mutation = 0;

    /// A part adopted from detached/ may have been merged under other semantics, so a non-zero
    /// level would wrongly mark its ORDER BY keys as collapsed and let FINAL skip collapsing them.
    part->info.level = 0;
    part->info.use_legacy_max_level = false;
    part->setName(part->getNewName(part->info));

    return block_holder;
}

void StorageMergeTree::removeCommittingBlock(CommittingBlock block)
{
    {
        std::lock_guard lock(committing_blocks_mutex);
        committing_blocks.erase(block);
        committing_blocks_cv.notify_one();
    }

    /// `selectPartsToMutate` leaves a part alone while a lightweight update with a lower block number is
    /// uncommitted, and the scheduler backs off when nothing is selected. The block is released on every
    /// exit of the update, including the ones that write no patch part, so this is the one place where the
    /// postponed mutation can be woken up as soon as it is allowed to run.
    if (block.op == CommittingBlock::Op::Update)
        background_operations_assignee.trigger();
}

std::unique_ptr<PlainCommittingBlockHolder> StorageMergeTree::allocateBlockNumber(CommittingBlock::Op op)
{
    std::lock_guard lock(committing_blocks_mutex);

    CommittingBlock block(op, increment.get());

    /// See `MergeTreeLeaderElection::setBlockNumberCounter`.
    if (leader_election_ptr)
        leader_election_ptr->reserveBlockNumber(static_cast<UInt64>(block.number));

    auto block_holder = std::make_unique<PlainCommittingBlockHolder>(std::move(block), *this);
    committing_blocks.insert(block_holder->block);

    LOG_DEBUG(log, "Allocated block number {}", block_holder->block.number);
    return block_holder;
}

void StorageMergeTree::waitForCommittingInsertsAndMutations(Int64 max_block_number, size_t timeout_ms) const
{
    auto all_committed = [&]
    {
        for (const auto & block : committing_blocks)
        {
            if (block.number >= max_block_number)
                break;

            if (block.op != CommittingBlock::Op::Update)
                return false;
        }

        return true;
    };

    std::unique_lock lock(committing_blocks_mutex);
    bool res = committing_blocks_cv.wait_for(lock, std::chrono::milliseconds(timeout_ms), all_committed);

    if (!res)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Failed to wait ({} ms) for inserts and mutations to commit up to block number {}", timeout_ms, max_block_number);
}

CommittingBlocksSet StorageMergeTree::getCommittingBlocks() const
{
    std::lock_guard lock(committing_blocks_mutex);
    return committing_blocks;
}
}
