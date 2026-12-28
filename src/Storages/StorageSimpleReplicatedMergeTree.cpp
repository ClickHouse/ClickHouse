#include <Storages/StorageSimpleReplicatedMergeTree.h>

#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Databases/DatabasesCommon.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterserverCredentials.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Storages/MergeTree/ReplicatedMergeTreePartHeader.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedMergeMutateTask.h>
#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedMergeTreeSink.h>
#include <Storages/MergeTree/Streaming/Cursors/CursorPromoter.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/checkProjectionContents.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/EventNotifier.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEventsScope.h>
#include <Common/SipHash.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/randomSeed.h>
#include <Common/scope_guard_safe.h>
#include <Common/thread_local_rng.h>
#include <base/pathToString.h>
#include <base/sleep.h>

#include <filesystem>
#include <random>


namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event ReplicatedPartFetches;
    extern const Event ReplicatedPartFailedFetches;
    extern const Event ObsoleteReplicatedParts;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool check_query_verify_projection_deleted_rows;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsUInt64 select_sequential_consistency;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool always_fetch_merged_part;
    extern const MergeTreeSettingsBool always_fetch_mutated_part;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period_random_add;
    extern const MergeTreeSettingsBool enable_the_endpoint_id_with_zookeeper_name_prefix;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_replicated_fetches_network_bandwidth;
    extern const MergeTreeSettingsUInt64 max_replicated_merges_in_queue;
    extern const MergeTreeSettingsUInt64 max_replicated_mutations_in_queue;
    extern const MergeTreeSettingsUInt64 max_replicated_sends_network_bandwidth;
    extern const MergeTreeSettingsUInt64 min_relative_delay_to_measure;
    extern const MergeTreeSettingsSeconds refresh_parts_interval;
    extern const MergeTreeSettingsBool replicated_can_become_leader;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window_seconds;
    extern const MergeTreeSettingsBool table_readonly;
    extern const MergeTreeSettingsSeconds temporary_directories_lifetime;
    extern const MergeTreeSettingsSeconds zookeeper_session_expiration_check_period;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int INCORRECT_DATA;
    extern const int INTERSERVER_SCHEME_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_REPLICA_HAS_PART;
    extern const int NO_SUCH_DATA_PART;
    extern const int NO_ZOOKEEPER;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int REPLICA_IS_ALREADY_ACTIVE;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_WAS_NOT_DROPPED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace FailPoints
{
    extern const char simple_replicated_merge_tree_pause_before_adding_fetched_part[];
    extern const char simple_replicated_merge_tree_pause_before_adding_merged_part[];
    extern const char simple_replicated_merge_tree_pause_before_registering_fetched_part[];
    extern const char simple_replicated_merge_tree_session_expired[];
    extern const char simple_replicated_merge_tree_pause_before_removing_lost_part[];
    extern const char simple_replicated_merge_tree_keeper_error_after_adding_fetched_part[];
    extern const char simple_replicated_merge_tree_keeper_error_on_registering_replica[];
    extern const char simple_replicated_merge_tree_connection_loss_before_commit[];
    extern const char simple_replicated_merge_tree_connection_loss_after_commit[];
    extern const char simple_replicated_merge_tree_commit_status_remains_unknown[];
    extern const char simple_replicated_merge_tree_pause_before_checking_commit[];
    extern const char simple_replicated_merge_tree_pause_before_removing_old_blocks[];
    extern const char simple_replicated_merge_tree_pause_after_dropping_replica[];
    extern const char simple_replicated_merge_tree_pause_before_removing_table_nodes[];
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsFetch;
    extern const StorageActionBlockType PartsSend;
    extern const StorageActionBlockType ReplicationQueue;
    extern const StorageActionBlockType PartsTTLMerge;
    extern const StorageActionBlockType PartsMove;
}

namespace
{

/// The intervals of the background tasks.
constexpr UInt64 SYNC_PERIOD_MS = 30 * 1000;
constexpr UInt64 SYNC_RETRY_PERIOD_MS = 1000;
constexpr UInt64 INITIALIZATION_RETRY_PERIOD_MS = 10 * 1000;

/// The delays before the next attempt to obtain a part after a failure.
constexpr UInt64 MIN_POSTPONE_MS = 100;
constexpr UInt64 MAX_POSTPONE_MS = 60 * 1000;

/// How often a replica checks if another replica has produced a part, see `isPartProducedByOneReplica`.
constexpr UInt64 PRODUCER_CHECK_PERIOD_MS = 1000;

/// How many requests to send to Keeper at once.
constexpr size_t KEEPER_BATCH_SIZE = 100;

/// A read-only disk can cache the list of its files (an object storage). When a part is looked for on such a disk,
/// the list is updated, but not more frequently than that.
constexpr UInt64 READ_ONLY_DISK_REFRESH_PERIOD_MS = 1000;

/// The child nodes of the node of a part with `PartReplicasLayout::InChildNodes`.
const String REPLICA_NODE_PREFIX = "replica:";
const String SHARED_DISK_NODE_PREFIX = "disk:";

/// The limit for the request that removes the node of a part along with its child nodes. The child nodes are the replicas
/// and the shared disks that have the part, and a part is on a few of them.
constexpr UInt32 MAX_CHILD_NODES_OF_PART = 100000;

UInt64 nowMilliseconds()
{
    return static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

}


/// ---------------------------------------------------------------------------------------------------------------------
/// Construction and destruction
/// ---------------------------------------------------------------------------------------------------------------------

StorageSimpleReplicatedMergeTree::StorageSimpleReplicatedMergeTree(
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
    PartReplicasLayout part_replicas_layout_)
    : MergeTreeData(
          table_id_,
          metadata_,
          context_,
          date_column_name,
          merging_params_,
          std::move(settings_),
          true, /// require_part_metadata
          mode)
    , zookeeper_info(zookeeper_info_)
    , zookeeper_name(zookeeper_info.zookeeper_name)
    , zookeeper_path(zookeeper_info.path)
    , replica_name(zookeeper_info.replica_name)
    , replica_path(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica_name))
    , part_replicas_layout(part_replicas_layout_)
    , writer(*this)
    , merger_mutator(*this)
    , fetcher(*this)
    , replicated_fetches_throttler(std::make_shared<Throttler>((*getSettings())[MergeTreeSetting::max_replicated_fetches_network_bandwidth], getContext()->getReplicatedFetchesThrottler()))
    , replicated_sends_throttler(std::make_shared<Throttler>((*getSettings())[MergeTreeSetting::max_replicated_sends_network_bandwidth], getContext()->getReplicatedSendsThrottler()))
    , active_node_identity(toString(UUIDHelpers::generateV4()))
    , changes_in_keeper(std::make_shared<ChangesInKeeper>())
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::StorageSimpleReplicatedMergeTree");
    checkSettingsAreSupported(*getSettings());

    initializeDirectoriesAndFormatVersion(relative_data_path_, expectsExistingState(mode), date_column_name);

    /// The tasks are activated when the table starts and when the replica gets a session with Keeper.
    auto storage_id = getStorageID();
    restarting_task = getContext()->getSchedulePool()->createTask(
        storage_id, storage_id.getFullTableName() + " (StorageSimpleReplicatedMergeTree::restartingTask)", [this] { restartingTask(); });
    restarting_task->deactivate();

    sync_task = getContext()->getSchedulePool()->createTask(
        storage_id, storage_id.getFullTableName() + " (StorageSimpleReplicatedMergeTree::syncTask)", [this] { syncTask(); });
    sync_task->deactivate();

    cleanup_task = getContext()->getSchedulePool()->createTask(
        storage_id, storage_id.getFullTableName() + " (StorageSimpleReplicatedMergeTree::cleanupTask)", [this] { cleanupTask(); });
    cleanup_task->deactivate();

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->partitions_watch = makeWatchCallback([](ChangesInKeeper & changes) { changes.partitions = true; });
        changes_in_keeper->mutations_watch = makeWatchCallback([](ChangesInKeeper & changes) { changes.mutations = true; });
        changes_in_keeper->metadata_watch = makeWatchCallback([](ChangesInKeeper & changes) { changes.metadata = true; });
        changes_in_keeper->replicas_watch = makeWatchCallback([](ChangesInKeeper & changes) { changes.replicas = true; });
    }

    loadDataParts(mode == LoadingStrictnessLevel::FORCE_RESTORE, std::nullopt);
    prewarmCaches(getActivePartsLoadingThreadPool().get(), getCachesToPrewarm(0));

    if (!expectsExistingState(mode))
    {
        /// The table is being created by a query: create it in Keeper right now, so the query fails if it is not possible.
        try
        {
            auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
            setZooKeeper(zookeeper);
            createTableAndReplicaInKeeper(zookeeper, /*has_local_parts=*/ !getDataPartsForInternalUsage().empty(), need_check_structure);
        }
        catch (...)
        {
            /// If the replica was not created, rollback the creation of the data directory.
            dropIfEmpty();
            throw;
        }
    }
}

StorageSimpleReplicatedMergeTree::~StorageSimpleReplicatedMergeTree()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::~StorageSimpleReplicatedMergeTree");
    try
    {
        /// A derived class shuts down in its own destructor.
        StorageSimpleReplicatedMergeTree::shutdown(false);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    /// The assignees are stopped before the members of this class are destroyed.
    background_operations_assignee.finish();
    background_moves_assignee.finish();
    background_streaming_assignee.finish();
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Keeper
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::setZooKeeper(zkutil::ZooKeeperPtr zookeeper)
{
    std::lock_guard lock(current_zookeeper_mutex);
    current_zookeeper = std::move(zookeeper);
}

zkutil::ZooKeeperPtr StorageSimpleReplicatedMergeTree::tryGetZooKeeper() const
{
    std::lock_guard lock(current_zookeeper_mutex);
    return current_zookeeper;
}

zkutil::ZooKeeperPtr StorageSimpleReplicatedMergeTree::getZooKeeper() const
{
    auto res = tryGetZooKeeper();
    if (!res)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "Cannot get ZooKeeper");
    return res;
}

void StorageSimpleReplicatedMergeTree::assertNotReadonly() const
{
    if (is_readonly)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (replica path: {})", replica_path);
}

void StorageSimpleReplicatedMergeTree::assertCanWrite() const
{
    assertNotReadonly();

    /// A replica on read-only disks has a session with Keeper, but it must not change the common state of the table
    /// through Keeper either: it is shown as readonly in `system.replicas`, see `getStatus`. The error is the same as
    /// for `ReplicatedMergeTree` and for the queries that the interpreters reject: it is not transient, unlike `is_readonly`.
    if (isStaticStorage())
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode due to static storage (replica path: {})", replica_path);
}

void StorageSimpleReplicatedMergeTree::checkCanContinueWaiting(const ContextPtr & query_context) const
{
    if (shutdown_called)
        throw Exception(ErrorCodes::ABORTED, "The table is shut down");

    /// Throws on `max_execution_time` with `timeout_overflow_mode = 'break'` too: a wait has no partial result,
    /// and with `break` the time limit would only make `checkTimeLimit` return false, so the wait would never end.
    if (query_context)
        if (auto process_list_element = query_context->getProcessListElementSafe())
            process_list_element->checkTimeLimit(OverflowMode::THROW);
}

StorageSimpleReplicatedMergeTree::ReplicasToWait StorageSimpleReplicatedMergeTree::getReplicasToWait(
    const zkutil::ZooKeeperPtr & zookeeper, const ContextPtr & query_context) const
{
    const String replicas_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas");

    while (true)
    {
        checkCanContinueWaiting(query_context);

        /// The names of the replicas and the `czxid` of their nodes are read by different requests. A replica can be dropped
        /// and created again with the same name in between, and then its `czxid` would be of a replica that was created
        /// after the names were read. The creation and the removal of a replica change `cversion` of the `replicas` node:
        /// if it is the same before and after the nodes of the replicas are read, these are the nodes of the replicas
        /// that existed when the names were read. Otherwise the replicas are read again.
        Coordination::Stat replicas_stat;
        const Strings replicas = zookeeper->getChildren(replicas_path, &replicas_stat);

        Strings paths;
        paths.reserve(replicas.size());
        for (const auto & replica : replicas)
            paths.push_back(zkutil::joinZooKeeperPath(replicas_path, replica));

        auto responses = zookeeper->exists(paths);

        Coordination::Stat replicas_stat_after;
        if (!zookeeper->exists(replicas_path, &replicas_stat_after) || replicas_stat_after.cversion != replicas_stat.cversion)
            continue;

        ReplicasToWait result;
        result.reserve(replicas.size());
        for (size_t i = 0; i < replicas.size(); ++i)
        {
            /// A replica that is removed just now is not waited for.
            if (responses[i].error == Coordination::Error::ZNONODE)
                continue;
            if (responses[i].error != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
            result.emplace_back(replicas[i], responses[i].stat.czxid);
        }
        return result;
    }
}

NameSet StorageSimpleReplicatedMergeTree::getRemainingReplicasToWait(const zkutil::ZooKeeperPtr & zookeeper, const ReplicasToWait & replicas_to_wait) const
{
    Strings paths;
    paths.reserve(replicas_to_wait.size());
    for (const auto & [replica, _] : replicas_to_wait)
        paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica));

    auto responses = zookeeper->exists(paths);

    NameSet result;
    for (size_t i = 0; i < replicas_to_wait.size(); ++i)
    {
        if (responses[i].error == Coordination::Error::ZNONODE)
            continue;
        if (responses[i].error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
        if (responses[i].stat.czxid == replicas_to_wait[i].second)
            result.insert(replicas_to_wait[i].first);
    }
    return result;
}

String StorageSimpleReplicatedMergeTree::getPartitionPath(const String & partition_id) const
{
    return zkutil::joinZooKeeperPath(zookeeper_path, "parts", partition_id);
}

String StorageSimpleReplicatedMergeTree::getPartPath(const String & partition_id, const String & part_name) const
{
    return zkutil::joinZooKeeperPath(zookeeper_path, "parts", partition_id, part_name);
}

String StorageSimpleReplicatedMergeTree::getPartPath(const MergeTreePartInfo & info, const String & part_name) const
{
    return getPartPath(info.getPartitionId(), part_name);
}

String StorageSimpleReplicatedMergeTree::getEndpointName() const
{
    if ((*getSettings())[MergeTreeSetting::enable_the_endpoint_id_with_zookeeper_name_prefix])
        return zookeeper_name + ":" + replica_path;
    return replica_path;
}

String StorageSimpleReplicatedMergeTree::getEndpointNameOfReplica(const String & replica) const
{
    String path_of_replica = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica);
    if ((*getSettings())[MergeTreeSetting::enable_the_endpoint_id_with_zookeeper_name_prefix])
        return zookeeper_name + ":" + path_of_replica;
    return path_of_replica;
}

bool StorageSimpleReplicatedMergeTree::isDropMarker(const MergeTreePartInfo & info)
{
    return info.isFakeDropRangePart();
}

String StorageSimpleReplicatedMergeTree::getDropMarkerName(const MergeTreePartInfo & marker_info) const
{
    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        const auto & date_lut = DateLUT::serverTimezoneInstance();
        time_t start_time = date_lut.YYYYMMDDToDate(parse<UInt32>(marker_info.getPartitionId() + "01"));
        DayNum left_date = DayNum(static_cast<DayNum::UnderlyingType>(date_lut.toDayNum(start_time)));
        DayNum right_date = DayNum(left_date.toUnderType() + date_lut.daysInMonth(start_time) - 1);
        return marker_info.getPartNameV0(left_date, right_date);
    }

    return marker_info.getPartNameV1();
}

bool StorageSimpleReplicatedMergeTree::containsPart(const MergeTreePartInfo & common_info, const MergeTreePartInfo & info)
{
    /// The mutation version of a part is a block number of the table. It is not limited by the mutation version
    /// in the name of a marker, so the mutation versions are not compared for the markers.
    if (isDropMarker(common_info))
        return common_info.getPartitionId() == info.getPartitionId()
            && common_info.min_block <= info.min_block
            && info.max_block <= common_info.max_block;

    return common_info.contains(info);
}

static String getReplicaAddress(const ContextPtr & context, const StorageID & table_id)
{
    auto host_port = context->getInterserverIOAddress();

    ReplicatedMergeTreeAddress address;
    address.host = host_port.first;
    address.replication_port = host_port.second;
    address.queries_port = context->getTCPPort();
    address.database = table_id.database_name;
    address.table = table_id.table_name;
    address.scheme = context->getInterserverScheme();
    return address.toString();
}

String StorageSimpleReplicatedMergeTree::getAddressOfThisReplica() const
{
    return getReplicaAddress(getContext(), getStorageID());
}

namespace
{

/// The block numbers are allocated by the `Increment` request, see `commitWithBlockNumbers`.
void checkIncrementIsSupported(const zkutil::ZooKeeperPtr & zookeeper)
{
    if (!zookeeper->isFeatureEnabled(KeeperFeatureFlag::INCREMENT))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The table allocates block numbers with the `Increment` request of ClickHouse Keeper, and Keeper does not support it. "
            "Enable the `increment` feature flag in the configuration of ClickHouse Keeper (`keeper_server.feature_flags.increment`) "
            "when all servers of the Keeper cluster have a version that supports it");
}

}

void StorageSimpleReplicatedMergeTree::createTableAndReplicaInKeeper(
    const zkutil::ZooKeeperPtr & zookeeper, bool has_local_parts, bool need_check_structure)
{
    /// A table that cannot be written is not created.
    checkIncrementIsSupported(zookeeper);

    const auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
    StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;

    /// A new replica of an existing table can be created on a storage that already has data parts: it is a storage
    /// that is shared with another replica, or the data remains from a replica that was not dropped completely.
    /// The parts are compared with the common set of parts when the replica starts, see `checkPartsOnStart`.
    /// But the first replica of a table defines the common set of parts, and it is empty.
    if (has_local_parts && !zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas")))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Data directory for table already contains data parts, and the table does not exist in Keeper at {} - probably it was unclean DROP table "
            "or manual intervention. You must either clear directory by hand "
            "or use ATTACH TABLE instead of CREATE TABLE if you need to use those parts", zookeeper_path);

    zookeeper->createAncestors(zookeeper_path);

    const String metadata_str = ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString();
    const String columns_str = metadata_snapshot->getColumns().toString(true);

    /// The table can be removed from Keeper by its last replica at the same time, see `removeTableFromKeeperIfNoReplicas`.
    constexpr size_t max_tries = 100;
    for (size_t try_no = 0; try_no < max_tries; ++try_no)
    {
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path, "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), metadata_str, zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "columns"), columns_str, zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "incompatible_alter"), "0", zkutil::CreateMode::Persistent));
        /// The first block number is zero, as in `ReplicatedMergeTree`.
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "block_number"), "-1", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count"), "0", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "parts"), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "blocks"), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "mutations"), "", zkutil::CreateMode::Persistent));
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"), "", zkutil::CreateMode::Persistent));
        /// The node also tells which of the two engines the table in Keeper belongs to: the layouts of the nodes of the parts are different.
        if (part_replicas_layout == PartReplicasLayout::InChildNodes)
            ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(zookeeper_path, ACTIVE_REPLICAS_NODE), "", zkutil::CreateMode::Persistent));

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);

        bool table_was_created = code == Coordination::Error::ZOK;
        if (!table_was_created && code != Coordination::Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);

        /// The version of the metadata in Keeper, and the version of the metadata that the replica has.
        Int32 metadata_version_in_keeper = 0;
        Int32 metadata_version = 0;
        if (table_was_created)
        {
            LOG_DEBUG(log, "Created the table in Keeper at {}", zookeeper_path);
        }
        else
        {
            /// The nodes are the leftovers of a table whose last replica was removed: the query that has removed it is removing them
            /// right now, or it did not finish it. A table cannot be created until they are removed: the removal would remove its nodes.
            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "dropped")))
            {
                if (!tryRemoveLeftoversOfRemovedTable(zookeeper, zookeeper_path, log.load()))
                {
                    /// The lock is an ephemeral node of the query that removes the nodes: it disappears along with the last nodes
                    /// of the table, or when the session of that query is lost. The removal of a large table can take minutes.
                    const auto is_query_cancelled = [] { return CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled(); };
                    if (!zookeeper->waitForDisappear(zkutil::joinZooKeeperPath(zookeeper_path, "dropped", "lock"), is_query_cancelled))
                        CurrentThread::get().throwIfQueryCanceled();
                }
                continue;
            }

            /// The nodes can be a table of `ReplicatedMergeTree`: it has the same `metadata` and `replicas` nodes, but it does not have
            /// the `block_number` node, and a replica of this engine would never work there.
            if (!zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "block_number")))
            {
                if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "log")))
                    throw Exception(ErrorCodes::METADATA_MISMATCH,
                        "Cannot create a replica of `{}` for the table in Keeper at {}, because it is a table of `ReplicatedMergeTree`",
                        getName(), zookeeper_path);

                /// The removal of the table has started after the check above: the next try waits for it.
                continue;
            }

            /// The table already exists: check that its structure is the same.
            LOG_DEBUG(log, "The table already exists in Keeper at {}, will add the replica {}", zookeeper_path, replica_name);

            const bool has_replicas_in_child_nodes = zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, ACTIVE_REPLICAS_NODE));
            if (has_replicas_in_child_nodes != (part_replicas_layout == PartReplicasLayout::InChildNodes))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The table in Keeper at {} is a {} table, a replica with another table engine cannot be added to it",
                    zookeeper_path, has_replicas_in_child_nodes ? "DistributedMergeTree" : "SimpleReplicatedMergeTree");

            Coordination::Stat metadata_stat;
            String metadata_from_keeper_str;
            String columns_from_keeper_str;
            if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), metadata_from_keeper_str, &metadata_stat)
                || !zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "columns"), columns_from_keeper_str))
            {
                /// The removal of the table has started after the check above: the next try waits for it.
                continue;
            }

            auto metadata_from_keeper = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
                metadata_from_keeper_str,
                metadata_snapshot->getColumns(),
                metadata_snapshot->add_minmax_index_for_numeric_columns,
                metadata_snapshot->add_minmax_index_for_string_columns,
                getContext());

            /// The structure in Keeper can be newer if the table was altered after the query was written to the log of a `Replicated` database.
            /// Then the replica is created with the structure of the query, as a replica that has not applied the changes yet,
            /// and it applies the structure from Keeper when it starts, see `syncMetadataWithKeeper`.
            const bool can_have_obsolete_structure = !need_check_structure && metadata_stat.version != 0;

            ReplicatedMergeTreeTableMetadata local_metadata(*this, metadata_snapshot);
            const bool is_metadata_equal = local_metadata.checkEquals(metadata_from_keeper, metadata_snapshot->getColumns(), metadata_snapshot->virtuals,
                getStorageID().getNameForLogs(), getContext(), /*check_index_granularity=*/ true, /*strict_check=*/ !can_have_obsolete_structure, log.load());

            if (!is_metadata_equal && !can_have_obsolete_structure)
                throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "The structure of the table in Keeper at {} is different from the structure of the local table", zookeeper_path);

            auto columns_from_keeper = ColumnsDescription::parse(columns_from_keeper_str);
            const bool are_columns_equal = columns_from_keeper == metadata_snapshot->getColumns();

            if (!are_columns_equal && !can_have_obsolete_structure)
                throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
                    "The columns of the table in Keeper are different from the columns of the local table. Local columns:\n{}\nColumns in Keeper:\n{}",
                    metadata_snapshot->getColumns().toString(true), columns_from_keeper.toString(true));

            metadata_version_in_keeper = metadata_stat.version;

            if (is_metadata_equal && are_columns_equal)
                metadata_version = metadata_stat.version;
            else
                LOG_WARNING(log, "The structure of the table in Keeper at {} (version {}) is different from the structure of the local table. "
                    "The table was altered after this query was written to the log of the database: the replica will apply the structure from Keeper",
                    zookeeper_path, metadata_stat.version);

            if (zookeeper->exists(replica_path))
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} already exists", replica_path);

            if (!removeReplicaFromPartEntries(zookeeper))
            {
                /// The removal of the table has started after the check above: the next try waits for it.
                continue;
            }
        }

        Coordination::Requests replica_ops;
        replica_ops.emplace_back(zkutil::makeCreateRequest(replica_path, "", zkutil::CreateMode::Persistent));
        replica_ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(replica_path, "host"), getReplicaAddress(getContext(), getStorageID()), zkutil::CreateMode::Persistent));
        replica_ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(replica_path, "metadata_version"), toString(metadata_version), zkutil::CreateMode::Persistent));
        replica_ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(replica_path, "mutation_pointer"), "", zkutil::CreateMode::Persistent));
        replica_ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(replica_path, "last_commit"), "", zkutil::CreateMode::Persistent));
        /// The metadata must be the same as we have checked.
        replica_ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "metadata"), metadata_version_in_keeper));
        /// The table is a table of this engine, see the check above.
        replica_ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "block_number"), -1));

        Coordination::Responses replica_responses;
        code = zookeeper->tryMulti(replica_ops, replica_responses);

        if (code == Coordination::Error::ZOK)
        {
            if (metadata_version != metadata_snapshot->getMetadataVersion())
                setInMemoryMetadata(metadata_snapshot->withMetadataVersion(metadata_version));

            LOG_DEBUG(log, "Created the replica in Keeper at {}", replica_path);
            return;
        }

        if (code == Coordination::Error::ZNODEEXISTS)
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} already exists", replica_path);

        if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION)
        {
            /// The table is being removed by its last replica (the next try waits for it), or its metadata has just been changed.
            LOG_INFO(log, "The table in Keeper at {} was changed or removed concurrently, will retry", zookeeper_path);
            continue;
        }

        zkutil::KeeperMultiException::check(code, replica_ops, replica_responses);
    }

    throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED,
        "Cannot create the table in Keeper at {}: the nodes at this path are neither a table nor the leftovers of a removed table, "
        "or they were changed by other queries during all {} tries. If a table was not removed completely, remove the node manually",
        zookeeper_path, max_tries);
}

bool StorageSimpleReplicatedMergeTree::removeReplicaFromPartEntries(const zkutil::ZooKeeperPtr & zookeeper) const
{
    const String parts_path = zkutil::joinZooKeeperPath(zookeeper_path, "parts");

    Strings partitions;
    auto code = zookeeper->tryGetChildren(parts_path, partitions);
    if (code == Coordination::Error::ZNONODE)
        return false;
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, parts_path);

    size_t num_changed_entries = 0;

    for (const auto & partition_id : partitions)
    {
        const String partition_path = getPartitionPath(partition_id);

        /// The entries that do not have the name of the replica. Such an entry cannot get the name while the replica does not exist:
        /// only a replica adds itself to an existing entry. But a new entry inherits the names from the entries of its source parts,
        /// see `prepareReplacementOfSourceParts`, so the partition is listed again if an entry was replaced before the name was removed from it.
        /// The transaction that replaces the entries checks their versions, so it cannot use what it has read before the name was removed.
        UnorderedSetWithMemoryTracking<String> checked_parts;

        while (true)
        {
            Strings part_names;
            code = zookeeper->tryGetChildren(partition_path, part_names);
            if (code == Coordination::Error::ZNONODE)
                return false;
            if (code != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(code, partition_path);

            std::erase_if(part_names, [&](const String & part_name) { return checked_parts.contains(part_name); });

            bool changed_concurrently = false;

            for (size_t batch_begin = 0; batch_begin < part_names.size(); batch_begin += KEEPER_BATCH_SIZE)
            {
                size_t batch_end = std::min(part_names.size(), batch_begin + KEEPER_BATCH_SIZE);

                std::vector<String> paths;
                paths.reserve(batch_end - batch_begin);
                for (size_t i = batch_begin; i < batch_end; ++i)
                    paths.push_back(zkutil::joinZooKeeperPath(partition_path, part_names[i]));

                const auto entries = tryReadPartEntries(zookeeper, paths);

                /// The name is removed only while the replica does not exist: if another server creates the replica with the same name
                /// at the same time, the parts that it has already registered must remain.
                Coordination::Requests ops;
                zkutil::addCheckNotExistsRequest(ops, *zookeeper, replica_path);

                Strings changed_parts;
                for (size_t i = batch_begin; i < batch_end; ++i)
                {
                    const auto & current = entries[i - batch_begin];
                    if (!current)
                    {
                        changed_concurrently = true;
                        continue;
                    }

                    const Strings replicas_of_entry = current->entry.getReplicasWithSomeData();
                    if (std::ranges::find(replicas_of_entry, replica_name) == replicas_of_entry.end())
                    {
                        checked_parts.insert(part_names[i]);
                        continue;
                    }

                    auto entry = current->entry;
                    entry.removeReplica(replica_name);
                    addUpdatePartRequests(ops, paths[i - batch_begin], *current, entry);
                    changed_parts.push_back(part_names[i]);
                }

                if (changed_parts.empty())
                    continue;

                Coordination::Responses multi_responses;
                code = zookeeper->tryMulti(ops, multi_responses);

                if (code == Coordination::Error::ZOK)
                {
                    num_changed_entries += changed_parts.size();
                    checked_parts.insert(changed_parts.begin(), changed_parts.end());
                }
                else if (code == Coordination::Error::ZNODEEXISTS)
                {
                    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} already exists", replica_path);
                }
                else if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNOTEMPTY)
                {
                    if (!zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas")))
                        return false;
                    changed_concurrently = true;
                }
                else
                {
                    zkutil::KeeperMultiException::check(code, ops, multi_responses);
                }
            }

            if (!changed_concurrently)
                break;
        }
    }

    if (num_changed_entries)
        LOG_INFO(log, "A replica with the name {} existed before: removed it from the entries of {} parts", replica_name, num_changed_entries);

    return true;
}

void StorageSimpleReplicatedMergeTree::removeTableFromKeeperIfNoReplicas(const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, LoggerPtr logger)
{
    const String replicas_path = zkutil::joinZooKeeperPath(table_path, "replicas");
    const String dropped_path = zkutil::joinZooKeeperPath(table_path, "dropped");
    const String drop_lock_path = zkutil::joinZooKeeperPath(dropped_path, "lock");

    /// The `replicas` node can be removed only if there are no replicas, and no replica can be created after it is removed.
    /// The same transaction marks the nodes of the table as leftovers (the `dropped` node), and it makes this query the only one
    /// that removes them (the ephemeral `dropped/lock` node). A table can be created at the same path as soon as the nodes are removed,
    /// so a query that has removed another replica at the same time must not remove anything: it would remove the nodes of the new table.
    /// And the table cannot be created while the lock exists, see `createTableAndReplicaInKeeper`.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(replicas_path, -1));
    ops.emplace_back(zkutil::makeCreateRequest(dropped_path, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(drop_lock_path, "", zkutil::CreateMode::Ephemeral));

    Coordination::Responses responses;
    auto code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNOTEMPTY)
    {
        LOG_DEBUG(logger, "There are other replicas of the table at {}, will not remove the table from Keeper", table_path);
        return;
    }

    if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
    {
        /// If that query does not finish it, the leftovers are removed by the query that creates a table at this path.
        LOG_INFO(logger, "The table at {} is already removed from Keeper, or it is being removed by another query", table_path);
        return;
    }

    if (code != Coordination::Error::ZOK)
        zkutil::KeeperMultiException::check(code, ops, responses);

    LOG_INFO(logger, "Removing the table from Keeper at {}, because its last replica was removed", table_path);
    auto drop_lock = zkutil::EphemeralNodeHolder::existing(drop_lock_path, *zookeeper);

    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_removing_table_nodes);

    removeTableNodesFromKeeper(zookeeper, table_path, drop_lock, logger);
}

bool StorageSimpleReplicatedMergeTree::removeTableNodesFromKeeper(
    const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, const zkutil::EphemeralNodeHolder::Ptr & drop_lock, LoggerPtr logger)
{
    /// The lock belongs to the session of `zookeeper`: if the session expires, the lock disappears, and the requests fail.
    Strings children;
    auto code = zookeeper->tryGetChildren(table_path, children);
    if (code == Coordination::Error::ZNONODE)
    {
        LOG_WARNING(logger, "The table at {} was removed from Keeper by something else", table_path);
        drop_lock->setAlreadyRemoved();
        return false;
    }
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, table_path);

    for (const auto & child : children)
        if (child != "dropped")
            zookeeper->tryRemoveRecursive(zkutil::joinZooKeeperPath(table_path, child));

    /// The lock is released along with the removal of the last nodes, so a table that is created at this path is created from scratch.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(drop_lock->getPath(), -1));
    ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(table_path, "dropped"), -1));
    ops.emplace_back(zkutil::makeRemoveRequest(table_path, -1));

    Coordination::Responses responses;
    code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZOK)
    {
        drop_lock->setAlreadyRemoved();
        LOG_INFO(logger, "The table at {} is removed from Keeper", table_path);
        return true;
    }

    if (code == Coordination::Error::ZNOTEMPTY || code == Coordination::Error::ZNONODE)
    {
        /// The lock is released by its holder, and the `dropped` node remains.
        LOG_WARNING(logger, "The table at {} is not removed from Keeper completely: its nodes were changed by something else ({}). "
            "The leftovers will be removed when a table is created at this path", table_path, code);
        return false;
    }

    zkutil::KeeperMultiException::check(code, ops, responses);
    return false;
}

bool StorageSimpleReplicatedMergeTree::tryRemoveLeftoversOfRemovedTable(const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, LoggerPtr logger)
{
    const String drop_lock_path = zkutil::joinZooKeeperPath(table_path, "dropped", "lock");

    auto code = zookeeper->tryCreate(drop_lock_path, "", zkutil::CreateMode::Ephemeral);

    /// The query that has removed the last replica is removing the nodes right now.
    if (code == Coordination::Error::ZNODEEXISTS)
        return false;

    /// The nodes were removed in the meantime.
    if (code == Coordination::Error::ZNONODE)
        return true;

    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, drop_lock_path);

    /// The query that has removed the last replica did not finish the removal.
    LOG_WARNING(logger, "Removing the leftovers of the table that was removed from Keeper at {}", table_path);
    auto drop_lock = zkutil::EphemeralNodeHolder::existing(drop_lock_path, *zookeeper);
    removeTableNodesFromKeeper(zookeeper, table_path, drop_lock, logger);
    return true;
}

void StorageSimpleReplicatedMergeTree::dropReplica(const zkutil::ZooKeeperPtr & zookeeper, const String & table_path, const String & replica, LoggerPtr logger)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::dropReplica");
    const String path = zkutil::joinZooKeeperPath(table_path, "replicas", replica);

    if (zookeeper->exists(zkutil::joinZooKeeperPath(path, "is_active")))
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Cannot remove the replica {} of the table at {}: it is active", replica, table_path);

    LOG_INFO(logger, "Removing the replica {} from Keeper", path);
    zookeeper->tryRemoveRecursive(path);

    /// The last replica of the table can be removed by another query at this moment.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_after_dropping_replica);

    removeTableFromKeeperIfNoReplicas(zookeeper, table_path, logger);
}

Strings StorageSimpleReplicatedMergeTree::getActiveReplicas(const zkutil::ZooKeeperPtr & zookeeper) const
{
    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

    std::vector<String> paths;
    paths.reserve(replicas.size());
    for (const auto & replica : replicas)
        paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"));

    auto exists = zookeeper->exists(paths);

    Strings res;
    for (size_t i = 0; i < replicas.size(); ++i)
        if (exists[i].error == Coordination::Error::ZOK)
            res.push_back(replicas[i]);
    return res;
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Startup and shutdown
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::startup()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::startup");
    if (shutdown_called)
        return;

    try
    {
        /// The outdated parts are loaded in background. They are stopped being loaded by `shutdown`.
        startOutdatedAndUnexpectedDataPartsLoadingTask();

        auto endpoint = std::make_shared<DataPartsExchange::Service>(*this);
        getContext()->getInterserverIOHandler().addEndpoint(endpoint->getId(getEndpointName()), endpoint);
        std::atomic_store(&data_parts_exchange_endpoint, InterserverIOEndpointPtr(endpoint));

        session_expired_callback_handler = EventNotifier::instance().subscribe(Coordination::Error::ZSESSIONEXPIRED, [this]
        {
            restarting_task->schedule();
        });

        restarting_task->activateAndSchedule();

        /// Wait for the first attempt to initialize the replica. If it has failed
        /// (for example, if Keeper is unavailable), the table remains readonly and the attempts continue in background.
        while (!first_initialization_attempt_done.tryWait(10 * 1000))
        {
            if (shutdown_called)
                break;
            LOG_TRACE(log, "Waiting for the first attempt to initialize the replica");
        }

        background_streaming_assignee.start();
        startBackgroundMovesIfNeeded();

        if (shutdown_called)
            shutdown(false);
    }
    catch (...)
    {
        /// A failed startup does not require a call of shutdown from the caller.
        try
        {
            shutdown(false);
        }
        catch (...)
        {
            std::terminate();
        }

        throw;
    }
}

void StorageSimpleReplicatedMergeTree::flushAndPrepareForShutdown()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::flushAndPrepareForShutdown");
    if (shutdown_prepared_called.exchange(true))
        return;

    LOG_TRACE(log, "Start preparing for shutdown");

    /// Cancel the background operations, so the tasks finish as soon as possible.
    fetcher.blocker.cancelForever();
    merger_mutator.merges_blocker.cancelForever();
    parts_mover.moves_blocker.cancelForever();

    LOG_TRACE(log, "Finished preparing for shutdown");
}

void StorageSimpleReplicatedMergeTree::shutdown(bool)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::shutdown");
    std::lock_guard shutdown_lock(shutdown_mutex);

    shutdown_called = true;
    first_initialization_attempt_done.set();

    if (refresh_parts_task)
        refresh_parts_task->deactivate();
    stopOutdatedAndUnexpectedDataPartsLoadingTask();

    StorageSimpleReplicatedMergeTree::flushAndPrepareForShutdown();

    session_expired_callback_handler.reset();

    restarting_task->deactivate();
    stopSynchronization();
    /// The method is called from the destructor as well: a derived class removes its ephemeral nodes in its own `shutdown`.
    StorageSimpleReplicatedMergeTree::deactivateReplica();

    {
        /// Wake up the queries that are waiting for something.
        std::lock_guard lock(state_mutex);
        state_changed.notify_all();
    }
    metadata_applied.notify_all();

    background_operations_assignee.finish();
    background_moves_assignee.finish();
    background_streaming_assignee.finish();

    auto endpoint = std::atomic_exchange(&data_parts_exchange_endpoint, InterserverIOEndpointPtr{});
    if (endpoint)
    {
        getContext()->getInterserverIOHandler().removeEndpointIfExists(endpoint->getId(getEndpointName()));
        /// Ask all parts exchange handlers to finish as soon as possible. New ones will fail to start.
        endpoint->blocker.cancelForever();
        /// Wait for all of them.
        std::lock_guard lock(endpoint->rwlock);
    }
}

void StorageSimpleReplicatedMergeTree::stopSynchronization()
{
    /// A replica on read-only disks is read-only since the table was started, see `getStatus`.
    if (!is_readonly.exchange(true) && !isStaticStorage())
        readonly_start_time = static_cast<UInt32>(time(nullptr));

    sync_task->deactivate();
    cleanup_task->deactivate();
}

void StorageSimpleReplicatedMergeTree::partialShutdown()
{
    stopSynchronization();

    /// The node is removed if the session is still alive.
    deactivateReplica();
}

void StorageSimpleReplicatedMergeTree::deactivateReplica()
{
    replica_is_active_node = nullptr;
}

void StorageSimpleReplicatedMergeTree::drop()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::drop");
    /// The replica is removed from Keeper first: if it cannot be done right now, the table is not dropped.
    auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);

    shutdown(true);

    is_replica_removed = true;
    if (zookeeper->exists(replica_path))
    {
        /// The same message as in `ReplicatedMergeTree`. The node does not exist if the table is already removed from Keeper.
        String lost_part_count_str;
        if (zookeeper->tryGet(zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count"), lost_part_count_str))
        {
            const UInt64 lost_part_count = parse<UInt64>(lost_part_count_str);
            if (lost_part_count > 0)
                LOG_INFO(log, "Dropping table with non-zero lost_part_count equal to {}", lost_part_count);
        }

        LOG_INFO(log, "Removing the replica {} from Keeper", replica_path);
        zookeeper->tryRemoveRecursive(replica_path);

        /// A replica on read-only disks removes only its own node: it must not change the common state of the table,
        /// see `assertCanWrite`, so even as the last replica it leaves the table in Keeper to the replicas that write to it.
        if (isStaticStorage())
            LOG_INFO(log, "The replica is on static storage, so the table is not removed from Keeper at {} even if it has no replicas left",
                zookeeper_path);
        else
            removeTableFromKeeperIfNoReplicas(zookeeper, zookeeper_path, log.load());
    }

    zookeeper_info.dropAncestorZnodesIfNeeded(zookeeper);

    dropAllData();
}

void StorageSimpleReplicatedMergeTree::checkTableCanBeRenamed(const StorageID & new_name) const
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

void StorageSimpleReplicatedMergeTree::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::rename");
    checkTableCanBeRenamed(new_table_id);
    MergeTreeData::rename(new_path_to_table_data, new_table_id);

    /// The address of the replica in Keeper contains the name of the table.
    /// If the replica has no session with Keeper, the address is written when the replica gets the session.
    if (is_readonly)
        return;

    /// The table is already renamed, so an error of Keeper must not fail the query. The address is written again
    /// when the replica gets the next session, and the name of the table in it is not used to fetch the parts.
    try
    {
        getZooKeeper()->set(zkutil::joinZooKeeperPath(replica_path, "host"), getReplicaAddress(getContext(), getStorageID()));
    }
    catch (const Coordination::Exception & e)
    {
        LOG_WARNING(log, "Cannot update the address of the replica in Keeper: {}", e.displayText());
    }
}

void StorageSimpleReplicatedMergeTree::backupData(
    BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    /// The mutations that are not finished are not written to the backup: the identifier of a mutation is a block number
    /// of this table, and the parts get other block numbers when they are restored, see `attachRestoredParts`.
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    auto local_context = backup_entries_collector.getContext();

    DataPartsVector data_parts;
    if (partitions)
        data_parts = getVisibleDataPartsVectorInPartitions(local_context, getPartitionIDsFromQuery(*partitions, local_context));
    else
        data_parts = getVisibleDataPartsVector(local_context);

    /// The entries are not added to the collector right away: the other replicas of the table can be backed up by the same query,
    /// and they can have the parts that cover the parts of this replica.
    auto parts_backup_entries = backupParts(data_parts, /*data_path_in_backup=*/ "", backup_settings, local_context);

    /// The post task below keeps these entries until all tables are collected.
    size_t num_backup_entries = 0;
    for (const auto & part_backup_entries : parts_backup_entries)
        num_backup_entries += part_backup_entries.backup_entries.size();
    backup_entries_collector.countBackupEntriesHeldByPostTask(num_backup_entries);

    auto coordination = backup_entries_collector.getBackupCoordination();
    coordination->addReplicatedDataPath(zookeeper_info.full_path, data_path_in_backup);

    std::vector<IBackupCoordination::PartNameAndChecksum> part_names_with_hashes;
    part_names_with_hashes.reserve(parts_backup_entries.size());
    for (const auto & part_backup_entries : parts_backup_entries)
        part_names_with_hashes.emplace_back(IBackupCoordination::PartNameAndChecksum{part_backup_entries.part_name, part_backup_entries.part_checksum});

    coordination->addReplicatedPartNames(zookeeper_info.full_path, getStorageID().getFullTableName(), replica_name, part_names_with_hashes);

    /// The task is executed after all replicas have collected their parts: the coordination tells which parts are written by this replica.
    /// Every replica finds the data in its own path in the backup, so the parts are written to the paths of all replicas
    /// (it is one file in the backup).
    auto post_collecting_task = [my_full_zookeeper_path = zookeeper_info.full_path,
                                 my_replica_name = replica_name,
                                 coordination,
                                 my_parts_backup_entries = std::move(parts_backup_entries),
                                 &backup_entries_collector]()
    {
        Strings data_paths = coordination->getReplicatedDataPaths(my_full_zookeeper_path);

        Strings part_names = coordination->getReplicatedPartNames(my_full_zookeeper_path, my_replica_name);
        std::unordered_set<std::string_view> part_names_set{part_names.begin(), part_names.end()};

        for (const auto & part_backup_entries : my_parts_backup_entries)
        {
            if (!part_names_set.contains(part_backup_entries.part_name))
                continue;

            for (const auto & [relative_path, backup_entry] : part_backup_entries.backup_entries)
                for (const auto & data_path : data_paths)
                    backup_entries_collector.addBackupEntry(joinBackupPath(data_path, relative_path), backup_entry);
        }
    };

    backup_entries_collector.addPostTask(post_collecting_task);
}

void StorageSimpleReplicatedMergeTree::applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::applyMetadataChangesToCreateQueryForBackup");

    /// The errors are not ignored: the backup would have a definition that does not correspond to the data.
    auto zookeeper = getZooKeeper();
    const String metadata_path = zkutil::joinZooKeeperPath(zookeeper_path, "metadata");
    const String columns_path = zkutil::joinZooKeeperPath(zookeeper_path, "columns");

    /// The metadata and the columns are changed in one transaction but they are read by two requests.
    static constexpr size_t max_attempts = 10;
    for (size_t attempt = 0;; ++attempt)
    {
        Coordination::Stat stat;
        String metadata_str = zookeeper->get(metadata_path, &stat);
        String columns_str = zookeeper->get(columns_path);

        Coordination::Stat stat_after;
        zookeeper->get(metadata_path, &stat_after);
        if (stat_after.version != stat.version)
        {
            if (attempt + 1 >= max_attempts)
                throw Exception(ErrorCodes::ABORTED,
                    "Cannot read the metadata of table {} from Keeper for a backup: it is changed concurrently", getStorageID().getNameForLogs());
            continue;
        }

        auto current_metadata = getInMemoryMetadataPtr(getContext(), false);

        /// The definition is rewritten even if this replica has the same version of the metadata as Keeper:
        /// the query was captured before this method was called, and the replica could apply a new version in between,
        /// so the version of the replica does not tell which version the query has.
        /// The comments of the columns are not replicated either, so the backup keeps the comments of this replica,
        /// except for the columns that it does not have yet or has with another type, as `ReplicatedMergeTree` does.
        auto columns_from_keeper = ColumnsDescription::parse(columns_str);
        bool comments_are_changed = false;
        for (const auto & column : current_metadata->columns)
        {
            const auto * keeper_column = columns_from_keeper.tryGet(column.name);
            if (keeper_column && keeper_column->comment != column.comment && keeper_column->type->equals(*column.type))
            {
                columns_from_keeper.modify(column.name, [&](ColumnDescription & c) { c.comment = column.comment; });
                comments_are_changed = true;
            }
        }
        if (comments_are_changed)
            columns_str = columns_from_keeper.toString(/*include_comments=*/ true);

        /// The settings and the comment of the table are not replicated, so they are taken from this replica.
        auto metadata_from_keeper = buildMetadataFromKeeper(metadata_str, columns_str, stat.version, current_metadata, getContext());
        applyMetadataChangesToCreateQuery(create_query, metadata_from_keeper, getContext(), /*validate_new_create_query=*/ false);
        return;
    }
}

void StorageSimpleReplicatedMergeTree::restoreDataFromBackup(
    RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    /// The restored parts are added to the common set of parts, so all replicas get them.
    /// If another replica restores the data of this table by the same query, this replica must not restore it once more.
    if (!restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(zookeeper_info.full_path))
        return;

    if (!restorer.isNonEmptyTableAllowed())
    {
        auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::restoreDataFromBackup");

        /// The emptiness is decided by the current common set of parts in Keeper, not by a view of a replica that can lag behind.
        assertNotReadonly();
        {
            std::lock_guard lock(changes_in_keeper->mutex);
            changes_in_keeper->everything = true;
        }
        syncWithKeeper(getZooKeeper());

        bool is_empty = false;
        {
            /// The parts of the common set that this replica does not have yet are the data of the table as well.
            /// Both are checked under `state_mutex`: `finishPartTask` removes a part from `missing_parts` under it only after
            /// the part has become active, so a part that is fetched concurrently is seen either as missing or as active.
            std::lock_guard lock(state_mutex);
            is_empty = missing_parts.empty() && !getTotalActiveSizeInBytes();
        }

        if (!is_empty && restorer.getBackup()->hasFiles(data_path_in_backup))
            RestorerFromBackup::throwTableIsNotEmpty(getStorageID());
    }

    restorePartsFromBackup(restorer, data_path_in_backup, partitions);
}


/// ---------------------------------------------------------------------------------------------------------------------
/// The task that keeps the session with Keeper
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::restartingTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::restartingTask");
    if (shutdown_called)
    {
        first_initialization_attempt_done.set();
        return;
    }

    try
    {
        auto zookeeper = tryGetZooKeeper();
        bool is_session_expired = !zookeeper || zookeeper->expired();

        /// While the fail point is enabled, the replica behaves as if it has lost the session and cannot get a new one.
        fiu_do_on(FailPoints::simple_replicated_merge_tree_session_expired, { is_session_expired = true; });

        if (is_readonly || is_session_expired)
        {
            if (!is_readonly)
            {
                LOG_WARNING(log, "The session with Keeper has expired. The table will be in readonly mode until the replica is initialized again");
                partialShutdown();
            }

            if (!is_replica_removed)
                tryInitializeReplica();
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot initialize the replica, the table remains in readonly mode");
    }

    first_initialization_attempt_done.set();

    if (shutdown_called)
        return;

    if (is_readonly)
        restarting_task->scheduleAfter(INITIALIZATION_RETRY_PERIOD_MS);
    else
        restarting_task->scheduleAfter((*getSettings())[MergeTreeSetting::zookeeper_session_expiration_check_period].totalMilliseconds());
}

void StorageSimpleReplicatedMergeTree::tryInitializeReplica()
{
    /// The holder of the `is_active` node refers to the session, so it is destroyed before the session is replaced.
    /// And it must not remain if the initialization fails: the next attempt creates the node again,
    /// and the old holder would remove the new node when it is replaced.
    deactivateReplica();

    fiu_do_on(FailPoints::simple_replicated_merge_tree_session_expired,
    {
        throw Coordination::Exception::fromMessage(Coordination::Error::ZSESSIONEXPIRED, "Injected fault: there is no session with Keeper");
    });

    auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
    setZooKeeper(zookeeper);

    bool is_activated = false;
    SCOPE_EXIT({
        if (!is_activated)
            deactivateReplica();
    });

    if (!zookeeper->exists(replica_path))
    {
        LOG_ERROR(log, "There is no replica {} in Keeper: it was removed. The table remains in readonly mode. "
            "You can drop the table and create it again", replica_path);
        is_replica_removed = true;
        return;
    }

    if (!is_initialized)
        checkLocalStructureIsTheSameAsInKeeper(zookeeper);

    activateReplica(zookeeper);

    if (!is_initialized)
    {
        /// The version of the metadata is not stored in the local metadata of the table:
        /// take the version that the replica has applied before it was stopped.
        Int32 applied_metadata_version = parse<Int32>(zookeeper->get(zkutil::joinZooKeeperPath(replica_path, "metadata_version")));
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        if (metadata_snapshot->getMetadataVersion() != applied_metadata_version)
            setInMemoryMetadata(metadata_snapshot->withMetadataVersion(applied_metadata_version));

        std::lock_guard lock(reported_metadata_version_mutex);
        reported_metadata_version = applied_metadata_version;
    }

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->everything = true;
    }

    /// Note: the cached block number is not reset here. If it is obsolete, the allocation of a block number
    /// fails on the check of the version and the value is read again. And `commit_mutex` must not be locked here:
    /// a query that holds it can be waiting for this initialization to find out if its transaction was committed.

    syncWithKeeper(zookeeper);

    if (!is_initialized)
    {
        /// Before the parts that the replica is registered for and does not have are considered lost.
        restoreInsertedPartsOnStart(zookeeper);
        checkPartsOnStart(zookeeper);
        is_initialized = true;
    }

    is_readonly = false;
    /// A replica on read-only disks remains read-only for the queries, see `getStatus`.
    if (!isStaticStorage())
        readonly_start_time = 0;
    is_activated = true;

    sync_task->activateAndSchedule();
    cleanup_task->activateAndSchedule();
    background_operations_assignee.start();

    LOG_INFO(log, "The replica is initialized");
}

void StorageSimpleReplicatedMergeTree::checkLocalStructureIsTheSameAsInKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// The table is attached with the definition from its local metadata or from an `ATTACH` query with the full definition.
    /// Keeper does not store the structure of each replica, only the version that the replica has applied.
    /// If the replica has not applied the latest version, it applies the structure from Keeper, see `syncMetadataWithKeeper`,
    /// and its local structure is replaced. Otherwise the local structure must be the same as in Keeper:
    /// the replica would read and write the data with a structure that differs from the other replicas.
    /// Like `ReplicatedMergeTree`, the replica remains in readonly mode in this case.
    const String metadata_path = zkutil::joinZooKeeperPath(zookeeper_path, "metadata");
    const String columns_path = zkutil::joinZooKeeperPath(zookeeper_path, "columns");

    /// The metadata and the columns are changed in one transaction but they are read by two requests.
    Coordination::Stat metadata_stat;
    String metadata_from_keeper_str = zookeeper->get(metadata_path, &metadata_stat);
    String columns_from_keeper_str = zookeeper->get(columns_path);
    String applied_metadata_version_str = zookeeper->get(zkutil::joinZooKeeperPath(replica_path, "metadata_version"));

    Coordination::Stat metadata_stat_after;
    zookeeper->get(metadata_path, &metadata_stat_after);
    if (metadata_stat_after.version != metadata_stat.version)
        throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER, "The metadata of the table was changed while it was being read from Keeper, will try again");

    if (parse<Int32>(applied_metadata_version_str) != metadata_stat.version)
        return;

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    auto metadata_from_keeper = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        metadata_from_keeper_str,
        metadata_snapshot->getColumns(),
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());

    ReplicatedMergeTreeTableMetadata local_metadata(*this, metadata_snapshot);
    const bool is_metadata_equal = local_metadata.checkEquals(metadata_from_keeper, metadata_snapshot->getColumns(), metadata_snapshot->virtuals,
        getStorageID().getNameForLogs(), getContext(), /*check_index_granularity=*/ true, /*strict_check=*/ true, log.load());

    if (!is_metadata_equal)
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "The structure of the table in Keeper at {} (version {}) is different from the structure of the local table",
            zookeeper_path, metadata_stat.version);

    auto columns_from_keeper = ColumnsDescription::parse(columns_from_keeper_str);
    if (columns_from_keeper != metadata_snapshot->getColumns())
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "The columns of the table in Keeper (version {}) are different from the columns of the local table. Local columns:\n{}\nColumns in Keeper:\n{}",
            metadata_stat.version, metadata_snapshot->getColumns().toString(true), columns_from_keeper.toString(true));
}

void StorageSimpleReplicatedMergeTree::activateReplica(const zkutil::ZooKeeperPtr & zookeeper)
{
    const String is_active_path = zkutil::joinZooKeeperPath(replica_path, "is_active");

    /// The node could remain from the previous session of this instance of the table.
    zookeeper->deleteEphemeralNodeIfContentMatches(is_active_path, active_node_identity);

    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(is_active_path, active_node_identity, zkutil::CreateMode::Ephemeral));
    ops.emplace_back(zkutil::makeSetRequest(zkutil::joinZooKeeperPath(replica_path, "host"), getReplicaAddress(getContext(), getStorageID()), -1));

    Coordination::Responses responses;
    auto code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNODEEXISTS)
        throw Exception(ErrorCodes::REPLICA_IS_ALREADY_ACTIVE,
            "Replica {} appears to be already active. If you're sure it's not, "
            "try again in a minute or remove the node {} manually", replica_path, is_active_path);

    zkutil::KeeperMultiException::check(code, ops, responses);

    /// The node will be removed when the object is destroyed, if the session is still alive.
    replica_is_active_node = zkutil::EphemeralNodeHolder::existing(is_active_path, *zookeeper);
}

Coordination::WatchCallbackPtr StorageSimpleReplicatedMergeTree::makeWatchCallback(std::function<void(ChangesInKeeper &)> on_change)
{
    /// The callback can be called after the table is destroyed.
    return std::make_shared<Coordination::WatchCallback>(
        [changes_weak = std::weak_ptr<ChangesInKeeper>(changes_in_keeper), task_callback = sync_task->getWatchCallback(), callback = std::move(on_change)]
        (const Coordination::WatchResponse & response)
        {
            if (auto changes = changes_weak.lock())
            {
                std::lock_guard lock(changes->mutex);
                callback(*changes);
            }

            (*task_callback)(response);
        });
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Synchronization of the state with Keeper
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::syncTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::syncTask");
    if (is_readonly || shutdown_called)
        return;

    /// The task is not run more often than the engine allows: every change of the common set of parts wakes up all replicas.
    if (const UInt64 min_period_ms = getMinPeriodOfSyncTaskMs())
    {
        const UInt64 now_ms = nowMilliseconds();
        if (now_ms < last_sync_task_time_ms + min_period_ms)
        {
            sync_task->scheduleAfter(last_sync_task_time_ms + min_period_ms - now_ms);
            return;
        }
        last_sync_task_time_ms = now_ms;
    }

    try
    {
        auto zookeeper = getZooKeeper();
        syncWithKeeper(zookeeper);

        /// The parts of the `INSERT` queries that have failed when the replica was registered for them. Usually there are none.
        restoreInterruptedInsertedParts(zookeeper);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot synchronize the state of the replica with Keeper");

        {
            std::lock_guard lock(state_mutex);
            last_sync_exception = getCurrentExceptionMessage(false);
        }

        sync_task->scheduleAfter(SYNC_RETRY_PERIOD_MS);
        return;
    }

    /// Wake up when the next attempt to obtain a postponed part is allowed.
    UInt64 delay_ms = SYNC_PERIOD_MS;
    {
        std::lock_guard lock(state_mutex);

        /// Only the postponed parts are considered. The parts that can be obtained right now are obtained by the background tasks:
        /// they are triggered at the end of every synchronization and when a task finishes.
        UInt64 now_ms = nowMilliseconds();
        for (const auto & [name, missing_part] : missing_parts)
        {
            if (missing_part.is_processing || missing_part.postpone_until_ms <= now_ms)
                continue;
            delay_ms = std::min(delay_ms, std::max<UInt64>(missing_part.postpone_until_ms - now_ms, 10));
        }

        /// The requests that have failed are repeated, see `parts_to_register`.
        if (!parts_to_register.empty())
            delay_ms = std::min(delay_ms, SYNC_RETRY_PERIOD_MS);
    }

    sync_task->scheduleAfter(delay_ms);
}

void StorageSimpleReplicatedMergeTree::syncWithKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// The method can be called from the task and from queries.
    std::lock_guard sync_lock(sync_mutex);

    bool sync_everything = false;
    bool sync_partitions = false;
    bool sync_mutations = false;
    bool sync_metadata = false;
    bool sync_replicas = false;
    bool metadata_is_postponed = false;
    std::unordered_set<String> partitions_to_sync;

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        sync_everything = std::exchange(changes_in_keeper->everything, false);
        sync_partitions = std::exchange(changes_in_keeper->partitions, false);
        sync_mutations = std::exchange(changes_in_keeper->mutations, false);
        sync_metadata = std::exchange(changes_in_keeper->metadata, false);
        sync_replicas = std::exchange(changes_in_keeper->replicas, false);
        partitions_to_sync = std::exchange(changes_in_keeper->parts_in_partitions, {});
    }

    try
    {
        if (sync_everything || sync_replicas)
            syncReplicasWithKeeper(zookeeper);

        /// Note: if the metadata is changed, the mutations are loaded once again after the new metadata is read, see `syncMetadataWithKeeper`.
        if (sync_everything || sync_mutations)
            syncMutationsWithKeeper(zookeeper);

        if (sync_everything || sync_metadata)
            metadata_is_postponed = !syncMetadataWithKeeper(zookeeper);

        /// All parts are listed again after a new mutation has become known, see `MutationEntry::parts_are_synced`.
        std::vector<Int64> mutations_to_sync_parts;
        {
            std::lock_guard lock(state_mutex);
            for (const auto & [version, mutation] : mutations)
                if (!mutation.parts_are_synced)
                    mutations_to_sync_parts.push_back(version);
        }

        const bool sync_all_partitions = sync_everything || !mutations_to_sync_parts.empty();
        syncPartsWithKeeper(zookeeper, sync_all_partitions, sync_all_partitions || sync_partitions, partitions_to_sync);

        if (!mutations_to_sync_parts.empty())
        {
            std::lock_guard lock(state_mutex);
            for (Int64 version : mutations_to_sync_parts)
                if (auto it = mutations.find(version); it != mutations.end())
                    it->second.parts_are_synced = true;
        }
    }
    catch (...)
    {
        /// The changes must not be missed by the next attempt.
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->everything |= sync_everything;
        changes_in_keeper->partitions |= sync_partitions;
        changes_in_keeper->mutations |= sync_mutations;
        changes_in_keeper->metadata |= sync_metadata;
        changes_in_keeper->replicas |= sync_replicas;
        changes_in_keeper->parts_in_partitions.insert(partitions_to_sync.begin(), partitions_to_sync.end());
        throw;
    }

    if (metadata_is_postponed)
    {
        {
            std::lock_guard lock(changes_in_keeper->mutex);
            changes_in_keeper->metadata = true;
        }
        sync_task->scheduleAfter(SYNC_RETRY_PERIOD_MS, /*overwrite=*/ false);
    }

    reconcileParts(zookeeper);
    loadEntriesOfNewMissingParts(zookeeper);
    registerReplicaForObtainedParts(zookeeper);
    updateMutationsState(zookeeper);
    reportDelayStartTime(zookeeper);
    onSyncedWithKeeper(zookeeper);

    bool has_work = false;
    {
        std::lock_guard lock(state_mutex);
        ++sync_generation;
        has_work = !missing_parts.empty();

        /// The replica knows the state of the table as of this moment, see `getAbsoluteDelay`.
        last_sync_exception.clear();
        last_sync_time = time(nullptr);

        state_changed.notify_all();
    }

    if (has_work || is_initialized)
        background_operations_assignee.trigger();
}

void StorageSimpleReplicatedMergeTree::syncPartsWithKeeper(
    const zkutil::ZooKeeperPtr & zookeeper, bool sync_all_partitions, bool sync_list_of_partitions, std::unordered_set<String> partitions_to_sync)
{
    const String parts_path = zkutil::joinZooKeeperPath(zookeeper_path, "parts");

    if (sync_list_of_partitions)
    {
        Coordination::WatchCallbackPtr watch;
        {
            std::lock_guard lock(changes_in_keeper->mutex);
            watch = changes_in_keeper->partitions_watch;
        }

        Strings partitions = zookeeper->getChildrenWatch(parts_path, nullptr, watch);
        NameSet partitions_set(partitions.begin(), partitions.end());

        std::lock_guard lock(state_mutex);

        for (auto it = common_parts.begin(); it != common_parts.end();)
        {
            if (partitions_set.contains(it->first))
                ++it;
            else
                it = common_parts.erase(it);
        }

        for (const auto & partition_id : partitions)
            if (sync_all_partitions || !common_parts.contains(partition_id))
                partitions_to_sync.insert(partition_id);
    }

    if (partitions_to_sync.empty())
        return;

    std::vector<String> partitions(partitions_to_sync.begin(), partitions_to_sync.end());
    std::sort(partitions.begin(), partitions.end());

    for (size_t batch_begin = 0; batch_begin < partitions.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        size_t batch_end = std::min(partitions.size(), batch_begin + KEEPER_BATCH_SIZE);

        std::vector<zkutil::ZooKeeper::FutureGetChildren> futures;
        futures.reserve(batch_end - batch_begin);

        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            Coordination::WatchCallbackPtr watch;
            {
                std::lock_guard lock(changes_in_keeper->mutex);
                auto & partition_watch = changes_in_keeper->parts_watches[partitions[i]];
                if (!partition_watch)
                    partition_watch = makeWatchCallback([partition_id = partitions[i]](ChangesInKeeper & changes) { changes.parts_in_partitions.insert(partition_id); });
                watch = partition_watch;
            }

            futures.push_back(zookeeper->asyncTryGetChildrenNoThrow(zkutil::joinZooKeeperPath(parts_path, partitions[i]), watch));
        }

        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            auto response = futures[i - batch_begin].get();
            const auto & partition_id = partitions[i];

            if (response.error == Coordination::Error::ZNONODE)
            {
                std::lock_guard lock(state_mutex);
                common_parts.erase(partition_id);
                continue;
            }

            if (response.error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(response.error, zkutil::joinZooKeeperPath(parts_path, partition_id));

            PartsInPartition parts;
            for (const auto & part_name : response.names)
            {
                auto info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
                if (!info || info->getPartitionId() != partition_id)
                {
                    LOG_ERROR(log, "Unexpected node {} in {}, ignoring it", part_name, zkutil::joinZooKeeperPath(parts_path, partition_id));
                    continue;
                }
                parts.emplace(*info, part_name);
            }

            std::lock_guard lock(state_mutex);
            common_parts[partition_id] = std::move(parts);
        }
    }
}

void StorageSimpleReplicatedMergeTree::reconcileParts(const zkutil::ZooKeeperPtr & zookeeper)
{
    Strings drop_markers_to_process;

    {
        std::lock_guard lock(state_mutex);
        auto parts_lock = readLockParts();

        time_t now = time(nullptr);

        for (const auto & [partition_id, parts] : common_parts)
        {
            for (const auto & [info, part_name] : parts)
            {
                if (isDropMarker(info))
                {
                    if (!processed_drop_markers.contains(part_name))
                        drop_markers_to_process.push_back(part_name);
                    continue;
                }

                if (getPartIfExistsUnlocked(info, {DataPartState::Active}, parts_lock))
                {
                    auto it = missing_parts.find(part_name);
                    if (it != missing_parts.end() && !it->second.is_processing)
                        missing_parts.erase(it);
                    continue;
                }

                if (missing_parts.contains(part_name))
                    continue;

                /// A replica of `DistributedMergeTree` has only some of the parts.
                if (!shouldObtainPart(info, part_name))
                    continue;

                if (auto covering_part = getActiveContainingPart(info, DataPartState::Active, parts_lock))
                {
                    /// The listing of the partition was requested before this replica has assigned a merge or a mutation of the part,
                    /// and the result is already produced. The partition will be listed again: its watch has been triggered.
                    LOG_DEBUG(log, "Part {} of the common set of parts in memory is covered by the local part {}, "
                        "the common set of parts in memory is not up to date", part_name, covering_part->name);
                    continue;
                }

                MissingPart missing_part;
                missing_part.info = info;
                missing_part.first_seen_time = now;
                missing_part.rows_missing_since = now;
                missing_parts.emplace(part_name, std::move(missing_part));
            }
        }

        /// Forget about the parts that are not in the common set anymore. It is done after the new parts are remembered:
        /// a new part can be the result of a merge or of a mutation of a part that the replica did not have.
        for (auto it = missing_parts.begin(); it != missing_parts.end();)
        {
            if (!it->second.is_processing && !hasCommonPart(it->second.info, it->first))
                it = forgetReplacedMissingPart(it, parts_lock);
            else
                ++it;
        }

        for (auto it = processed_drop_markers.begin(); it != processed_drop_markers.end();)
        {
            const auto marker_info = MergeTreePartInfo::fromPartName(*it, format_version);
            if (hasCommonPart(marker_info, *it))
            {
                ++it;
                continue;
            }

            /// The marker is removed from Keeper, and the nodes of the parts inside its range were removed along with its creation,
            /// so the parts are not in the common set in memory, and a task cannot register the replica for such a part.
            /// The range is not needed anymore, unless a part inside it is being obtained right now, and only the range tells
            /// that the part must not be added to the working set:
            /// - a part that was inserted just before the marker is being added to the working set
            ///   (its name is not known yet if the query is counted in `commits_with_unknown_part_names`);
            /// - a part is being fetched: it is added to the working set according to the state in memory, which can be obsolete;
            /// - a part is being loaded from the shared storage, and the replica has already registered itself for it;
            /// - a source part of a merge is being fetched: such a part is not in the common set, so nothing else is checked for it;
            /// - the result of a merge or a mutation is being added to the working set, and the replica registers itself for it in between.
            /// The task of a missing part works only with the parts inside the missing part.
            auto is_inside_range = [&](const String & name)
            {
                return containsPart(marker_info, MergeTreePartInfo::fromPartName(name, format_version));
            };

            bool has_part_being_obtained = commits_with_unknown_part_names > 0
                || std::ranges::any_of(parts_being_committed, is_inside_range)
                || std::ranges::any_of(currently_fetching_parts, is_inside_range)
                || std::ranges::any_of(missing_parts, [&](const auto & missing_part)
                {
                    return missing_part.second.is_processing && containsPart(marker_info, missing_part.second.info);
                });

            if (has_part_being_obtained)
            {
                ++it;
                continue;
            }

            forgetRemovedRange(marker_info);
            it = processed_drop_markers.erase(it);
        }
    }

    if (!drop_markers_to_process.empty())
        processDropMarkers(zookeeper, drop_markers_to_process);
}

void StorageSimpleReplicatedMergeTree::restoreInsertedPartsOnStart(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// A replica on read-only disks does not write parts.
    if (isStaticStorage())
        return;

    /// The temporary directories of the `INSERT` queries that were left on the disks, loaded as parts.
    /// Usually there are none: the directories are left by the queries that were running when the server was stopped,
    /// and by the queries that have failed when the replica was registered for their parts, see `keepInterruptedInsertedParts`.
    /// No query writes to the table at this moment: the replica is in the readonly mode until it is initialized.
    InterruptedInsertedPartsByPartition candidates;
    size_t num_candidates = 0;

    /// A temporary directory is held by its name, and the name has a number of this server, which is counted from zero
    /// when the table is loaded. So the names can repeat: on another disk, and in the queries that will run now.
    NameSet directory_names;
    Int64 max_number_in_names = 0;

    String prefix = "tmp_insert_";
    if (const String postfix = getPostfixForTempPartName(); !postfix.empty())
        prefix += postfix + "_";

    for (const auto & disk : getStoragePolicy()->getDisks())
    {
        if (disk->isBroken() || disk->isReadOnly() || !disk->existsDirectory(relative_data_path))
            continue;

        for (auto it = disk->iterateDirectory(relative_data_path); it->isValid(); it->next())
        {
            const String directory = it->name();
            if (!directory.starts_with(prefix))
                continue;

            /// The name of a temporary part has numbers of this server instead of the block numbers.
            const String temporary_name = directory.substr(prefix.size());
            const auto temporary_info = MergeTreePartInfo::tryParsePartName(temporary_name, format_version);
            if (!temporary_info)
                continue;

            max_number_in_names = std::max(max_number_in_names, temporary_info->max_block);

            if (!directory_names.insert(directory).second)
            {
                LOG_WARNING(log, "The temporary directory {} is on more than one disk, the one on disk {} is not looked at",
                    directory, disk->getName());
                continue;
            }

            InterruptedInsertedPart candidate;
            candidate.directory = directory;

            try
            {
                auto volume = std::make_shared<SingleDiskVolume>("volume_" + directory, disk, 0);
                candidate.part = getDataPartBuilder(temporary_name, volume, directory, getReadSettings(), PartDirIntent::OpenExisting)
                    .withPartInfo(*temporary_info)
                    .withPartFormatFromDisk()
                    .build();

                candidate.part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ true);
                candidate.part->modification_time = disk->getLastModified(pathToGenericString(fs::path(relative_data_path) / directory)).epochTime();
                candidate.part->version->loadAndUpdateMetadata();
                candidate.header = getPartHeader(candidate.part);
            }
            catch (...)
            {
                /// If the directory cannot be looked at now (for example, there is not enough memory), nothing is decided
                /// about the parts that the replica is registered for: the replica is not started, and it is tried again.
                if (isRetryableException(std::current_exception()))
                    throw;

                /// The query was writing the directory when the server was stopped, so the transaction of the query was not sent.
                /// Or the data was not written to the disk before a failure of the whole server: such a part is lost.
                LOG_INFO(log, "The temporary directory {} on disk {} is not a complete part, it is not looked at: {}",
                    directory, disk->getName(), getCurrentExceptionMessage(false));
                continue;
            }

            /// The directory is held as a temporary directory that is in use, as an `INSERT` holds it, see `MergeTreeData::preparePartForCommit`.
            candidate.directory_holder = getTemporaryPartDirectoryHolder(directory);

            candidates[temporary_info->getPartitionId()].push_back(std::move(candidate));
            ++num_candidates;
        }
    }

    /// The directories can be kept for a while, see below, and a new `INSERT` must not get the name of a directory that is kept.
    if (max_number_in_names > 0)
        insert_increment.set(static_cast<UInt64>(max_number_in_names));

    if (num_candidates)
        LOG_INFO(log, "Found {} temporary directories of the INSERT queries that were interrupted. "
            "Looking for the parts that this replica is registered for and that are not at their places", num_candidates);

    /// It is called also when there are no directories: what the other replicas have recorded about the parts of this replica
    /// is not needed anymore, see `rememberPartToConfirm`.
    size_t num_restored = 0;
    restoreInsertedParts(zookeeper, candidates, num_restored, /*all_candidates_are_known=*/ true);

    if (!num_candidates)
        return;

    /// The other directories are kept until the replica has obtained the parts of the common set that it does not have:
    /// a part that the replica is registered for is looked for among them before it is considered lost,
    /// see `tryRestoreInterruptedInsertedPart`. Not all parts of the common set were looked at here.
    size_t num_kept = 0;
    {
        std::lock_guard lock(state_mutex);
        for (auto & [_, partition_candidates] : candidates)
        {
            for (auto & candidate : partition_candidates)
            {
                if (!candidate.part)
                    continue;

                candidate.is_scanned = true;
                interrupted_inserted_parts.push_back(std::move(candidate));
                ++num_kept;
            }
        }
    }

    LOG_INFO(log, "Moved {} parts of the interrupted INSERT queries to their places. The other {} temporary directories are kept "
        "until the replica has all parts that it is registered for", num_restored, num_kept);
}

void StorageSimpleReplicatedMergeTree::keepInterruptedInsertedParts(
    std::vector<NewPart> & parts, const std::vector<String> & headers, std::optional<Int64> first_block_number)
{
    const bool is_result_unknown = !first_block_number;

    size_t num_kept = 0;
    {
        std::lock_guard lock(state_mutex);
        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto & new_part = parts[i];
            if (!new_part.temporary_directory_lock || !new_part.part || !new_part.part->is_temp)
                continue;

            InterruptedInsertedPart kept;
            kept.part = new_part.part;
            kept.directory = new_part.part->getDataPartStorage().getPartDirectory();
            kept.header = headers[i];
            kept.is_result_unknown = is_result_unknown;
            kept.num_parts_of_transaction = parts.size();
            if (first_block_number)
                kept.block_number = *first_block_number + static_cast<Int64>(i);
            interrupted_inserted_parts.push_back(std::move(kept));

            /// Nothing removes the directory from now on: not the query, and not the table when it is shut down.
            interrupted_inserted_parts.back().directory_holder = std::move(*new_part.temporary_directory_lock);
            new_part.part->is_temp = false;
            ++num_kept;
        }
    }

    if (num_kept)
    {
        LOG_WARNING(log, "An INSERT has failed {}. Its {} parts are kept in the temporary directories, they will be moved to their places",
            is_result_unknown
                ? "while the result of its transaction in Keeper is unknown"
                : "after its transaction in Keeper, when the replica is registered for its parts",
            num_kept);
        sync_task->schedule();
    }
}

void StorageSimpleReplicatedMergeTree::restoreInterruptedInsertedParts(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// The parts are taken from the list while they are looked for: whoever needs one of them waits for the result,
    /// see `tryRestoreInterruptedInsertedPart`.
    std::lock_guard restore_lock(interrupted_inserted_parts_restore_mutex);

    /// The parts that are not looked for in the common set yet, and the ones that were not found there.
    InterruptedInsertedPartsByPartition candidates;
    InterruptedInsertedParts scanned_parts;
    bool has_unknown_results = false;
    bool has_all_parts = false;
    {
        std::lock_guard lock(state_mutex);
        if (interrupted_inserted_parts.empty())
            return;

        for (auto & candidate : interrupted_inserted_parts)
        {
            if (candidate.is_scanned)
            {
                scanned_parts.push_back(std::move(candidate));
            }
            else
            {
                has_unknown_results |= candidate.is_result_unknown;
                candidates[candidate.part->info.getPartitionId()].push_back(std::move(candidate));
            }
        }
        interrupted_inserted_parts.clear();

        /// The replica has all parts of the common set that it has to have, so the parts that were not found are not needed.
        has_all_parts = missing_parts.empty();
    }

    /// The parts that are not moved to their places are kept again, also if nothing can be found out now.
    SCOPE_EXIT_MEMORY_SAFE({
        bool has_parts_to_scan = false;
        {
            std::lock_guard lock(state_mutex);
            for (auto & candidate : scanned_parts)
                if (candidate.part)
                    interrupted_inserted_parts.push_back(std::move(candidate));

            for (auto & [_, partition_candidates] : candidates)
            {
                for (auto & candidate : partition_candidates)
                {
                    if (candidate.part)
                    {
                        interrupted_inserted_parts.push_back(std::move(candidate));
                        has_parts_to_scan = true;
                    }
                }
            }
        }
        if (has_parts_to_scan)
            sync_task->scheduleAfter(SYNC_RETRY_PERIOD_MS);
    });

    size_t num_restored = 0;
    size_t num_removed = 0;
    size_t num_kept = 0;

    if (!candidates.empty())
    {
        if (has_unknown_results)
        {
            /// A transaction with an unknown result can be committed later, if its request is still on its way. It has checked
            /// the version of the record of the last transaction of the replica, so after the version is changed here,
            /// every such transaction is either committed already or it will never be, see `commitWithBlockNumbers`.
            /// If the transaction is committed in between, the version is not the same: the exception is thrown, and it is tried again.
            const String last_commit_path = zkutil::joinZooKeeperPath(replica_path, "last_commit");

            std::lock_guard lock(commit_mutex);
            Coordination::Stat stat;
            const String record = zookeeper->get(last_commit_path, &stat);
            cached_last_commit_version.reset();
            zookeeper->set(last_commit_path, record, stat.version, &stat);
            cached_last_commit_version = stat.version;
        }

        const bool is_complete = restoreInsertedParts(zookeeper, candidates, num_restored, /*all_candidates_are_known=*/ false);

        /// The replica is not registered for a part that is not found when all parts that can be the part were looked at:
        /// the transaction of its query was not committed, or the part was removed from the common set in the meantime.
        /// Such a part is removed, as a failed query removes its temporary parts. It is known exactly for a part
        /// with a known block number. The other parts are kept until the replica has all parts that it is registered for.
        for (auto & [_, partition_candidates] : candidates)
        {
            for (auto & candidate : partition_candidates)
            {
                if (!candidate.part)
                    continue;

                if (candidate.block_number || is_complete)
                {
                    candidate.part->is_temp = true;
                    candidate.part.reset();
                    candidate.directory_holder = {};
                    ++num_removed;
                }
                else
                {
                    candidate.is_scanned = true;
                    scanned_parts.push_back(std::move(candidate));
                    ++num_kept;
                }
            }
        }
    }
    else if (has_all_parts)
    {
        /// The directories stay on the disks: they are removed as the old temporary directories, see `cleanupTask`.
        for (auto & candidate : scanned_parts)
        {
            candidate.part.reset();
            candidate.directory_holder = {};
            ++num_removed;
        }

        LOG_INFO(log, "The replica has all parts that it is registered for: {} temporary directories of the interrupted INSERT queries "
            "are not needed, they will be removed as old temporary directories", num_removed);
        return;
    }
    else
    {
        return;
    }

    LOG_INFO(log, "Moved {} parts of the failed INSERT queries to their places. The replica is not registered for {} parts, they are removed{}",
        num_restored, num_removed,
        num_kept ? fmt::format(". It is not known for {} parts, they are kept", num_kept) : "");
}

bool StorageSimpleReplicatedMergeTree::restoreInsertedParts(
    const zkutil::ZooKeeperPtr & zookeeper, InterruptedInsertedPartsByPartition & candidates, size_t & num_restored, bool all_candidates_are_known)
{
    /// The parts of this replica that another replica has stored by itself, see `rememberPartToConfirm`: the entry of such a part
    /// can be replaced already by the result of a merge or of a mutation that the other replica has assigned.
    for (const auto & part_to_confirm : getPartsToConfirm(zookeeper))
    {
        const auto info = MergeTreePartInfo::tryParsePartName(part_to_confirm.part_name, format_version);

        /// The record is not needed if the replica has the part or the part that has replaced it.
        bool is_resolved = !info || getActiveContainingPart(*info) || getPartIfExists(*info, {DataPartState::PreActive});

        if (!is_resolved)
        {
            const String digest = getPartHeaderDigest(part_to_confirm.header);
            if (auto it = candidates.find(info->getPartitionId()); it != candidates.end())
            {
                for (auto & candidate : it->second)
                {
                    if (!candidate.part || getPartHeaderDigest(candidate.header) != digest)
                        continue;

                    if (candidate.block_number && *candidate.block_number != info->min_block)
                        continue;

                    const String directory = candidate.directory;
                    if (restoreInsertedPart(candidate, *info, part_to_confirm.part_name))
                    {
                        LOG_INFO(log, "The part {} was inserted by a query that was interrupted after its transaction in Keeper, "
                            "and another replica has stored the same data as this part. The part is moved to its place "
                            "from the temporary directory {}", part_to_confirm.part_name, directory);
                        ++num_restored;
                    }

                    is_resolved = true;
                    break;
                }
            }

            /// The data of the part is not on this replica.
            is_resolved |= all_candidates_are_known;
        }

        if (is_resolved)
            zookeeper->tryRemove(part_to_confirm.path);
    }

    if (candidates.empty())
        return true;

    /// The block number of a part is known if its query has failed after its transaction: then only the part of the common set
    /// with that block number is looked at. Otherwise (the result of the transaction is unknown, or the server was stopped)
    /// the part is one of the parts of the last transactions of this replica. The record of the last transaction has
    /// its first block number, and the block numbers of a transaction are consecutive, so the parts of the other replicas
    /// that were inserted after it are not looked at: there can be many of them if the replica did not work for a long time.
    /// The parts of one transaction can be in different partitions, so the parts are counted in all partitions.
    /// It is only to look at fewer parts here: a part that is not found is not removed if it is not known exactly
    /// that the replica is not registered for it, see the callers.
    size_t max_parts_of_transaction = 100;
    size_t num_parts_with_unknown_names = 0;
    for (const auto & [_, partition_candidates] : candidates)
    {
        for (const auto & candidate : partition_candidates)
        {
            if (!candidate.part || candidate.block_number)
                continue;

            ++num_parts_with_unknown_names;
            max_parts_of_transaction = std::max(max_parts_of_transaction, candidate.num_parts_of_transaction);
        }
    }
    max_parts_of_transaction = std::max(max_parts_of_transaction, num_parts_with_unknown_names);

    std::optional<Int64> last_commit;
    {
        const String record = zookeeper->get(zkutil::joinZooKeeperPath(replica_path, "last_commit"));
        Int64 first_block_number = 0;
        if (tryParse<Int64>(first_block_number, record))
            last_commit = first_block_number;
    }

    /// The entries of that many parts of a partition are read at most, the newest first.
    const size_t max_parts_to_check = 10 * max_parts_of_transaction;

    bool is_complete = true;

    for (auto & [partition_id, partition_candidates] : candidates)
    {
        SetWithMemoryTracking<Int64> known_block_numbers;
        bool has_unknown_block_numbers = false;
        for (const auto & candidate : partition_candidates)
        {
            if (!candidate.part)
                continue;

            if (candidate.block_number)
                known_block_numbers.insert(*candidate.block_number);
            else
                has_unknown_block_numbers = true;
        }

        /// The partition is listed again: the state in memory can be behind the state in Keeper.
        Strings names_in_partition;
        const auto list_code = zookeeper->tryGetChildren(getPartitionPath(partition_id), names_in_partition);
        if (list_code == Coordination::Error::ZNONODE)
            continue;
        if (list_code != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(list_code, getPartitionPath(partition_id));

        /// The parts that the replica does not have and that can be the parts of the queries.
        VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> parts_to_check;
        VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> parts_with_unknown_names;
        for (const auto & part_name : names_in_partition)
        {
            const auto info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
            if (!info || isDropMarker(*info))
                continue;

            /// The part with a known block number, or the part that has replaced it.
            auto it = known_block_numbers.lower_bound(info->min_block);
            const bool has_known_block_number = it != known_block_numbers.end() && *it <= info->max_block;

            const bool can_have_unknown_block_number = has_unknown_block_numbers
                && !(last_commit && info->min_block >= *last_commit + static_cast<Int64>(max_parts_of_transaction));

            if (!has_known_block_number && !can_have_unknown_block_number)
                continue;

            if (getPartIfExists(*info, {DataPartState::PreActive, DataPartState::Active}))
                continue;

            if (has_known_block_number)
                parts_to_check.emplace_back(*info, part_name);
            else
                parts_with_unknown_names.emplace_back(*info, part_name);
        }

        std::sort(parts_with_unknown_names.begin(), parts_with_unknown_names.end(), [](const auto & left, const auto & right)
        {
            return std::tie(left.first.max_block, left.second) > std::tie(right.first.max_block, right.second);
        });

        if (parts_with_unknown_names.size() > max_parts_to_check)
        {
            LOG_WARNING(log, "The replica does not have {} parts of the partition {}, only the newest {} of them are compared "
                "with the parts of the interrupted INSERT queries", parts_with_unknown_names.size(), partition_id, max_parts_to_check);
            parts_with_unknown_names.resize(max_parts_to_check);
            is_complete = false;
        }

        parts_to_check.insert(parts_to_check.end(), parts_with_unknown_names.begin(), parts_with_unknown_names.end());

        size_t num_remaining_candidates = 0;
        for (const auto & candidate : partition_candidates)
            num_remaining_candidates += candidate.part != nullptr;

        /// Looks for the part with these checksums among the parts in the temporary directories.
        auto restore = [&](const MergeTreePartInfo & info, const String & part_name, const String & digest)
        {
            for (auto & candidate : partition_candidates)
            {
                /// The data is the same if the checksums are the same, whichever query has written the directory.
                if (!candidate.part || getPartHeaderDigest(candidate.header) != digest)
                    continue;

                if (candidate.block_number && (*candidate.block_number < info.min_block || *candidate.block_number > info.max_block))
                    continue;

                const String directory = candidate.directory;
                if (restoreInsertedPart(candidate, info, part_name))
                {
                    LOG_INFO(log, "The part {} was inserted by a query that was interrupted after its transaction in Keeper. "
                        "The part is moved to its place from the temporary directory {}", part_name, directory);
                    ++num_restored;
                }

                --num_remaining_candidates;
                return;
            }
        };

        for (size_t batch_begin = 0; batch_begin < parts_to_check.size() && num_remaining_candidates; batch_begin += KEEPER_BATCH_SIZE)
        {
            const size_t batch_end = std::min(parts_to_check.size(), batch_begin + KEEPER_BATCH_SIZE);

            Strings paths;
            for (size_t i = batch_begin; i < batch_end; ++i)
                paths.push_back(getPartPath(parts_to_check[i].first, parts_to_check[i].second));

            const auto entries = tryReadPartEntries(zookeeper, paths);

            for (size_t i = batch_begin; i < batch_end && num_remaining_candidates; ++i)
            {
                const auto & current = entries[i - batch_begin];
                if (!current)
                    continue;

                const auto & entry = current->entry;
                const auto & [info, part_name] = parts_to_check[i];

                if (entry.type == PartEntry::Type::Insert)
                {
                    if (entry.hasReplica(replica_name))
                        restore(info, part_name, getPartHeaderDigest(entry.part_header));
                    continue;
                }

                /// In `DistributedMergeTree` a merge or a mutation is assigned by a replica that does not have the source parts,
                /// so the part of the query could be replaced in the common set. The entry of the result tells which replicas
                /// have the source parts, and it has what identifies the data of the source parts that only the replicas
                /// that have inserted them were registered for.
                for (size_t source = 0; source < entry.source_parts.size() && source < entry.source_part_digests.size(); ++source)
                {
                    if (entry.source_part_digests[source].empty())
                        continue;

                    const auto & source_part_name = entry.source_parts[source];
                    const auto replicas_of_source_part = entry.getReplicasOfSourcePart(source_part_name);
                    if (std::ranges::find(replicas_of_source_part, replica_name) == replicas_of_source_part.end())
                        continue;

                    const auto source_info = MergeTreePartInfo::fromPartName(source_part_name, format_version);
                    if (getPartIfExists(source_info, {DataPartState::PreActive, DataPartState::Active}))
                        continue;

                    restore(source_info, source_part_name, entry.source_part_digests[source]);
                }
            }
        }
    }

    return is_complete;
}

void StorageSimpleReplicatedMergeTree::rememberPartToConfirm(const zkutil::ZooKeeperPtr & zookeeper, const String & part_name, const PartEntry & entry)
{
    const String path = zkutil::joinZooKeeperPath(zookeeper_path, "parts_to_confirm");
    zookeeper->createIfNotExists(path, "");
    zookeeper->createIfNotExists(zkutil::joinZooKeeperPath(path, part_name + ":" + entry.creator), entry.part_header);
}

StorageSimpleReplicatedMergeTree::PartsToConfirm StorageSimpleReplicatedMergeTree::getPartsToConfirm(
    const zkutil::ZooKeeperPtr & zookeeper, bool of_all_replicas) const
{
    const String path = zkutil::joinZooKeeperPath(zookeeper_path, "parts_to_confirm");

    /// Usually the node does not exist: it is created when a replica stores the data of a repeated `INSERT` as the part of another replica.
    Strings names;
    const auto code = zookeeper->tryGetChildren(path, names);
    if (code == Coordination::Error::ZNONODE)
        return {};
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, path);

    PartsToConfirm res;
    for (const auto & name : names)
    {
        /// The name of a part has no colons, and the name of a replica can have them.
        const size_t separator = name.find(':');
        if (separator == String::npos)
            continue;

        PartToConfirm part_to_confirm;
        part_to_confirm.part_name = name.substr(0, separator);
        part_to_confirm.replica = name.substr(separator + 1);
        part_to_confirm.path = zkutil::joinZooKeeperPath(path, name);

        if (!of_all_replicas && part_to_confirm.replica != replica_name)
            continue;

        /// The node can be removed in the meantime by the replica that it is about.
        if (zookeeper->tryGet(part_to_confirm.path, part_to_confirm.header))
            res.push_back(std::move(part_to_confirm));
    }
    return res;
}

void StorageSimpleReplicatedMergeTree::clearPartsToConfirm(const zkutil::ZooKeeperPtr & zookeeper)
{
    std::optional<Strings> existing_replicas;

    for (const auto & part_to_confirm : getPartsToConfirm(zookeeper, /*of_all_replicas=*/ true))
    {
        if (part_to_confirm.replica != replica_name)
        {
            /// The replica was removed: nobody looks at the record.
            if (!existing_replicas)
                existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

            if (std::ranges::find(*existing_replicas, part_to_confirm.replica) == existing_replicas->end())
                zookeeper->tryRemove(part_to_confirm.path);

            continue;
        }

        const auto info = MergeTreePartInfo::tryParsePartName(part_to_confirm.part_name, format_version);

        /// The replica has the part, or the part that has replaced it: the usual case, when the query of this replica
        /// was moving the part to its place while the other replica was storing the same data.
        if (!info || getActiveContainingPart(*info))
            zookeeper->tryRemove(part_to_confirm.path);
    }
}

bool StorageSimpleReplicatedMergeTree::restoreInsertedPart(
    InterruptedInsertedPart & candidate, const MergeTreePartInfo & info, const String & part_name)
{
    auto & part = candidate.part;
    const TemporaryPartState temporary_state(part);

    part->info = info;
    part->setName(part_name);

    /// The directory is temporary while the part is being moved to its place: if the part is not needed
    /// (its range was removed in the meantime), the directory is removed with the part.
    part->is_temp = true;

    Transaction transaction(*this, NO_TRANSACTION_RAW);

    /// If the part cannot be moved to its place now, it is kept as it was: its data is not removed.
    bool is_finished = false;
    SCOPE_EXIT_MEMORY_SAFE({
        if (!is_finished)
        {
            returnPartToTemporaryState(part, transaction, temporary_state);
            part->is_temp = false;
        }
    });

    /// The common set of parts in memory is not checked: it can be behind the state in Keeper, where the part was found just now.
    /// So it is as in `commitNewParts`: the part is not added only if its range of blocks is removed, or if the replica
    /// already has the part that contains it.
    const bool is_added = addPartToWorkingSetIfNeeded(part, transaction, /*check_common_set=*/ false, /*replaced_parts=*/ nullptr, /*is_in_place=*/ false);
    is_finished = true;

    if (is_added)
    {
        std::lock_guard lock(state_mutex);
        state_changed.notify_all();
    }

    /// The part is not looked at anymore: it is in the working set, or it is removed with its directory.
    candidate.part.reset();
    candidate.directory_holder = {};

    if (is_added)
        background_operations_assignee.trigger();

    return is_added;
}

bool StorageSimpleReplicatedMergeTree::tryRestoreInterruptedInsertedPart(
    const MergeTreePartInfo & info, const String & part_name, const String & header)
{
    /// If the parts are being looked for in the common set right now, it is waited for: the caller is going
    /// to consider the part lost.
    std::lock_guard restore_lock(interrupted_inserted_parts_restore_mutex);

    /// The part could be moved to its place in the meantime.
    if (getPartIfExists(info, {DataPartState::PreActive, DataPartState::Active}))
        return true;

    InterruptedInsertedPart candidate;
    {
        std::lock_guard lock(state_mutex);
        if (interrupted_inserted_parts.empty())
            return false;

        const String digest = getPartHeaderDigest(header);
        auto it = std::ranges::find_if(interrupted_inserted_parts, [&](const InterruptedInsertedPart & elem)
        {
            return elem.part->info.getPartitionId() == info.getPartitionId() && getPartHeaderDigest(elem.header) == digest;
        });

        if (it == interrupted_inserted_parts.end())
            return false;

        candidate = std::move(*it);
        interrupted_inserted_parts.erase(it);
    }

    /// If the part cannot be moved to its place now, it is kept again.
    SCOPE_EXIT_MEMORY_SAFE({
        if (candidate.part)
        {
            std::lock_guard lock(state_mutex);
            interrupted_inserted_parts.push_back(std::move(candidate));
        }
    });

    const String directory = candidate.directory;
    if (!restoreInsertedPart(candidate, info, part_name))
        return false;

    LOG_INFO(log, "The part {} was inserted by a query that has failed after its transaction in Keeper. "
        "The part is moved to its place from the temporary directory {}", part_name, directory);
    return true;
}

void StorageSimpleReplicatedMergeTree::checkPartsOnStart(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// The local parts that are in the common set: check that the replica is registered as having them.
    /// The local parts that are not in the common set and are not covered by its parts: they are unexpected.
    DataPartsVector parts_to_check;
    DataPartsVector unexpected_parts;

    {
        std::lock_guard lock(state_mutex);
        for (const auto & part : getDataPartsVectorForInternalUsage())
        {
            if (hasCommonPart(part->info, part->name))
                parts_to_check.push_back(part);
            else if (getContainingCommonPart(part->info).empty())
                unexpected_parts.push_back(part);
        }
    }

    const bool is_static_storage = isStaticStorage();

    auto remove_unexpected_part = [&](const DataPartPtr & part)
    {
        removeUnexpectedPart(part);
    };

    for (const auto & part : unexpected_parts)
    {
        /// Check in Keeper directly: maybe the state in memory is not up to date.
        if (zookeeper->exists(getPartPath(part->info, part->name)))
            continue;

        if (is_static_storage)
            LOG_INFO(log, "The local part {} is not in the common set of parts and is not covered by its parts. "
                "The disks of the table are read-only, so the part is only removed from the working set", part->name);
        else
            LOG_WARNING(log, "The local part {} is not in the common set of parts and is not covered by its parts. "
                "It will be moved to the detached directory with the prefix 'unexpected'", part->name);

        remove_unexpected_part(part);
    }

    for (size_t batch_begin = 0; batch_begin < parts_to_check.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        size_t batch_end = std::min(parts_to_check.size(), batch_begin + KEEPER_BATCH_SIZE);

        std::vector<String> paths;
        for (size_t i = batch_begin; i < batch_end; ++i)
            paths.push_back(getPartPath(parts_to_check[i]->info, parts_to_check[i]->name));

        const auto entries = tryReadPartEntries(zookeeper, paths);

        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const auto & part = parts_to_check[i];
            const auto & current = entries[i - batch_begin];
            if (!current)
                continue;

            if (current->entry.hasReplica(replica_name))
                continue;

            try
            {
                registerReplicaForPart(zookeeper, part->info, part->name, getPartHeader(part));
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::CHECKSUM_DOESNT_MATCH)
                    throw;

                LOG_ERROR(log, "The local part {} differs from the part of the common set of parts: {}. "
                    "It will be {} and obtained again", part->name, e.message(),
                    is_static_storage ? "removed from the working set" : "moved to the detached directory with the prefix 'unexpected'");
                remove_unexpected_part(part);
            }
        }
    }

    /// The parts that were moved to detached have to be obtained.
    reconcileParts(zookeeper);
}


/// ---------------------------------------------------------------------------------------------------------------------
/// The common set of parts in memory
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::addCommonPart(const String & part_name)
{
    auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    common_parts[info.getPartitionId()][info] = part_name;
}

void StorageSimpleReplicatedMergeTree::removeCommonPart(const String & part_name)
{
    auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    auto it = common_parts.find(info.getPartitionId());
    if (it != common_parts.end())
        it->second.erase(info);
}

bool StorageSimpleReplicatedMergeTree::hasCommonPart(const MergeTreePartInfo & info, const String & part_name) const
{
    auto it = common_parts.find(info.getPartitionId());
    if (it == common_parts.end())
        return false;

    auto part_it = it->second.find(info);
    return part_it != it->second.end() && part_it->second == part_name;
}

bool StorageSimpleReplicatedMergeTree::updateMissingPartFromEntry(const String & part_name, const PartEntry & entry)
{
    bool has_source_parts = entry.type == PartEntry::Type::Merge || entry.type == PartEntry::Type::Mutate;
    for (const auto & source_part_name : entry.source_parts)
        has_source_parts = has_source_parts && getPartIfExists(source_part_name, {DataPartState::Active});

    std::lock_guard lock(state_mutex);

    auto it = missing_parts.find(part_name);
    if (it == missing_parts.end())
        return false;

    auto & part_state = it->second;
    const bool rows_are_found = has_source_parts && !part_state.has_source_parts;
    part_state.type = entry.type;
    part_state.has_source_parts = has_source_parts;

    /// The replica can find out about a part long after its rows were added to the table: when it starts, when it gets a session
    /// with Keeper again, or when the parts that it did not have were replaced by the part before the replica has seen them.
    if (const time_t time = entry.getRowsMissingSince(replica_name))
        part_state.rows_missing_since = std::min(part_state.rows_missing_since, time);

    return rows_are_found;
}

void StorageSimpleReplicatedMergeTree::loadEntriesOfNewMissingParts(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// The names and the paths of the parts.
    std::vector<std::pair<String, String>> parts;
    {
        std::lock_guard lock(state_mutex);
        for (const auto & [part_name, missing_part] : missing_parts)
            if (!missing_part.type)
                parts.emplace_back(part_name, getPartPath(missing_part.info, part_name));
    }

    for (size_t batch_begin = 0; batch_begin < parts.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        const size_t batch_end = std::min(parts.size(), batch_begin + KEEPER_BATCH_SIZE);

        std::vector<String> paths;
        paths.reserve(batch_end - batch_begin);
        for (size_t i = batch_begin; i < batch_end; ++i)
            paths.push_back(parts[i].second);

        auto responses = zookeeper->tryGet(paths);

        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const auto & response = responses[i - batch_begin];

            /// The part was replaced or removed in the meantime. The partition will be listed again: its watch has been triggered.
            if (response.error == Coordination::Error::ZNONODE)
                continue;

            if (response.error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(response.error, paths[i - batch_begin]);

            const auto entry = PartEntry::parse(response.data);
            if (entry.type != PartEntry::Type::Drop)
                updateMissingPartFromEntry(parts[i].first, entry);
        }
    }
}

std::map<String, StorageSimpleReplicatedMergeTree::MissingPart>::iterator StorageSimpleReplicatedMergeTree::forgetReplacedMissingPart(
    std::map<String, MissingPart>::iterator it, const DataPartsAnyLock & parts_lock)
{
    const auto & part_state = it->second;

    const String containing_part_name = getContainingCommonPart(part_state.info);
    if (!containing_part_name.empty() && containing_part_name != it->first)
    {
        const auto containing_info = MergeTreePartInfo::fromPartName(containing_part_name, format_version);

        /// A marker of a removed range is not in `missing_parts`: the rows are removed from the table.
        /// If the replica has the part that contains this part, it has obtained the rows.
        if (!isDropMarker(containing_info) && !getActiveContainingPart(containing_info, DataPartState::Active, parts_lock))
        {
            /// The replacement can be in the common set in memory already, while `reconcileParts` has not created its entry yet:
            /// the common set and `missing_parts` are updated in separate scopes of `state_mutex`. The entry is created here,
            /// so the rows of this part never look obtained (for `SYSTEM SYNC REPLICA`, for example) before they are.
            auto containing_it = missing_parts.find(containing_part_name);
            if (containing_it == missing_parts.end())
            {
                const time_t now = time(nullptr);
                MissingPart missing_part;
                missing_part.info = containing_info;
                missing_part.first_seen_time = now;
                missing_part.rows_missing_since = now;
                containing_it = missing_parts.emplace(containing_part_name, std::move(missing_part)).first;
            }

            /// If the replica has the source parts of the part, it has the rows of the part.
            if (!part_state.has_source_parts)
                containing_it->second.rows_missing_since = std::min(containing_it->second.rows_missing_since, part_state.rows_missing_since);
        }
    }

    return missing_parts.erase(it);
}

String StorageSimpleReplicatedMergeTree::getContainingCommonPart(const MergeTreePartInfo & info) const
{
    auto it = common_parts.find(info.getPartitionId());
    if (it == common_parts.end())
        return {};

    /// The parts of the common set do not intersect, but the state in memory can be a mix of old and new states for a short time.
    for (const auto & [common_info, common_name] : it->second)
    {
        if (common_info.min_block > info.min_block)
            break;
        if (containsPart(common_info, info))
            return common_name;
    }

    return {};
}

bool StorageSimpleReplicatedMergeTree::isInRemovedRange(const MergeTreePartInfo & info) const
{
    auto it = removed_ranges.find(info.getPartitionId());
    if (it == removed_ranges.end())
        return false;

    for (const auto & [min_block, max_block] : it->second)
        if (min_block <= info.min_block && info.max_block <= max_block)
            return true;

    return false;
}

void StorageSimpleReplicatedMergeTree::addRemovedRange(const MergeTreePartInfo & marker_info)
{
    auto & ranges = removed_ranges[marker_info.getPartitionId()];

    /// The ranges inside the new range are not needed anymore. It keeps the list short:
    /// the range of a removed partition contains all previous ranges of the partition.
    std::erase_if(ranges, [&](const auto & range) { return marker_info.min_block <= range.first && range.second <= marker_info.max_block; });
    ranges.emplace_back(marker_info.min_block, marker_info.max_block);
}

void StorageSimpleReplicatedMergeTree::forgetRemovedRange(const MergeTreePartInfo & marker_info)
{
    auto it = removed_ranges.find(marker_info.getPartitionId());
    if (it == removed_ranges.end())
        return;

    std::erase(it->second, std::make_pair(marker_info.min_block, marker_info.max_block));
    if (it->second.empty())
        removed_ranges.erase(it);
}

bool StorageSimpleReplicatedMergeTree::areAdjacentInCommonSet(const MergeTreePartInfo & left, const MergeTreePartInfo & right) const
{
    auto it = common_parts.find(left.getPartitionId());
    if (it == common_parts.end())
        return false;

    auto left_it = it->second.find(left);
    if (left_it == it->second.end())
        return false;

    ++left_it;
    return left_it != it->second.end() && left_it->first == right;
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Entries of parts in Keeper
/// ---------------------------------------------------------------------------------------------------------------------

String StorageSimpleReplicatedMergeTree::getReplicaNodeName(const String & replica)
{
    return REPLICA_NODE_PREFIX + replica;
}

std::optional<String> StorageSimpleReplicatedMergeTree::tryGetReplicaOfNodeName(const String & node_name)
{
    if (!node_name.starts_with(REPLICA_NODE_PREFIX))
        return {};
    return node_name.substr(REPLICA_NODE_PREFIX.size());
}

String StorageSimpleReplicatedMergeTree::getSharedDiskNodeName(const String & disk)
{
    return SHARED_DISK_NODE_PREFIX + disk;
}

bool StorageSimpleReplicatedMergeTree::tryReadPartEntry(const zkutil::ZooKeeperPtr & zookeeper, const String & path, PartEntryInKeeper & res) const
{
    auto entries = tryReadPartEntries(zookeeper, {path});
    if (!entries.front())
        return false;

    res = std::move(*entries.front());
    return true;
}

std::vector<std::optional<StorageSimpleReplicatedMergeTree::PartEntryInKeeper>> StorageSimpleReplicatedMergeTree::tryReadPartEntries(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & paths) const
{
    std::vector<std::optional<PartEntryInKeeper>> res(paths.size());
    if (paths.empty())
        return res;

    if (part_replicas_layout == PartReplicasLayout::InValue)
    {
        auto responses = zookeeper->tryGet(paths);

        for (size_t i = 0; i < paths.size(); ++i)
        {
            const auto & response = responses[i];
            if (response.error == Coordination::Error::ZNONODE)
                continue;
            if (response.error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(response.error, paths[i]);

            auto & elem = res[i].emplace();
            elem.entry = PartEntry::parse(response.data);
            elem.version = response.stat.version;
        }

        return res;
    }

    /// The value and the child nodes of a part are read by one request, so they are of the same moment.
    Coordination::Requests requests;
    requests.reserve(paths.size() * 2);
    for (const auto & path : paths)
    {
        requests.push_back(zkutil::makeGetRequest(path));
        requests.push_back(zkutil::makeListRequest(path));
    }

    Coordination::Responses responses;
    zookeeper->tryMulti(requests, responses);

    if (responses.size() != requests.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper has returned {} responses for {} requests of the entries of parts", responses.size(), requests.size());

    for (size_t i = 0; i < paths.size(); ++i)
    {
        const auto & get_response = dynamic_cast<const Coordination::GetResponse &>(*responses[i * 2]);
        const auto & list_response = dynamic_cast<const Coordination::ListResponse &>(*responses[i * 2 + 1]);

        if (get_response.error == Coordination::Error::ZNONODE || list_response.error == Coordination::Error::ZNONODE)
            continue;
        if (get_response.error != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(get_response.error, paths[i]);
        if (list_response.error != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(list_response.error, paths[i]);

        auto & elem = res[i].emplace();
        elem.entry = PartEntry::parse(get_response.data);
        elem.version = get_response.stat.version;
        elem.children = list_response.names;

        for (const auto & child : elem.children)
        {
            if (auto replica = tryGetReplicaOfNodeName(child))
                elem.entry.replicas.push_back(std::move(*replica));
            else if (child.starts_with(SHARED_DISK_NODE_PREFIX))
                elem.entry.shared_disks.push_back(child.substr(SHARED_DISK_NODE_PREFIX.size()));
        }

        /// The order of the child nodes is arbitrary.
        std::sort(elem.entry.replicas.begin(), elem.entry.replicas.end());
        std::sort(elem.entry.shared_disks.begin(), elem.entry.shared_disks.end());
    }

    return res;
}

String StorageSimpleReplicatedMergeTree::getPartEntryValue(const PartEntry & entry) const
{
    return entry.toString(/*with_replicas=*/ part_replicas_layout == PartReplicasLayout::InValue);
}

void StorageSimpleReplicatedMergeTree::addCreatePartRequests(Coordination::Requests & ops, const String & path, const PartEntry & entry) const
{
    ops.emplace_back(zkutil::makeCreateRequest(path, getPartEntryValue(entry), zkutil::CreateMode::Persistent));

    if (part_replicas_layout == PartReplicasLayout::InChildNodes)
    {
        for (const auto & replica : entry.replicas)
            ops.emplace_back(zkutil::makeCreateRequest(
                zkutil::joinZooKeeperPath(path, getReplicaNodeName(replica)), "", zkutil::CreateMode::Persistent));

        chassert(entry.shared_disk_values.empty() || entry.shared_disk_values.size() == entry.shared_disks.size());
        for (size_t i = 0; i < entry.shared_disk_values.size(); ++i)
            ops.emplace_back(zkutil::makeCreateRequest(
                zkutil::joinZooKeeperPath(path, getSharedDiskNodeName(entry.shared_disks[i])), entry.shared_disk_values[i], zkutil::CreateMode::Persistent));
    }
}

size_t StorageSimpleReplicatedMergeTree::getNumberOfCreatePartRequests(const PartEntry & entry) const
{
    return part_replicas_layout == PartReplicasLayout::InChildNodes ? 1 + entry.replicas.size() + entry.shared_disk_values.size() : 1;
}

bool StorageSimpleReplicatedMergeTree::addUpdatePartRequests(
    Coordination::Requests & ops, const String & path, const PartEntryInKeeper & current, const PartEntry & new_entry) const
{
    const String current_value = getPartEntryValue(current.entry);
    const String new_value = getPartEntryValue(new_entry);

    if (part_replicas_layout == PartReplicasLayout::InValue)
    {
        if (current_value == new_value)
            return false;

        ops.emplace_back(zkutil::makeSetRequest(path, new_value, current.version));
        return true;
    }

    Strings added_replicas;
    Strings removed_replicas;
    for (const auto & replica : new_entry.replicas)
        if (!current.entry.hasReplica(replica))
            added_replicas.push_back(replica);
    for (const auto & replica : current.entry.replicas)
        if (!new_entry.hasReplica(replica))
            removed_replicas.push_back(replica);

    if (current_value == new_value && added_replicas.empty() && removed_replicas.empty())
        return false;

    /// The registrations are changed only if the value is as it was read (the checksums of the part, for example).
    /// A check does not change the version of the node, so the replicas that register themselves for a part
    /// at the same time do not make the requests of each other fail.
    if (current_value == new_value)
        ops.emplace_back(zkutil::makeCheckRequest(path, current.version));
    else
        ops.emplace_back(zkutil::makeSetRequest(path, new_value, current.version));

    for (const auto & replica : added_replicas)
        ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(path, getReplicaNodeName(replica)), "", zkutil::CreateMode::Persistent));
    for (const auto & replica : removed_replicas)
        ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(path, getReplicaNodeName(replica)), -1));

    return true;
}

void StorageSimpleReplicatedMergeTree::addRemovePartRequests(Coordination::Requests & ops, const String & path, const PartEntryInKeeper & current) const
{
    /// The node cannot be removed while it has child nodes: if a replica has registered itself for the part after the entry
    /// was read, the transaction fails (`ZNOTEMPTY`), and if a replica has removed its registration, it fails as well (`ZNONODE`).
    for (const auto & child : current.children)
        ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(path, child), -1));

    ops.emplace_back(zkutil::makeRemoveRequest(path, current.version));
}

void StorageSimpleReplicatedMergeTree::addRemovePartRequestWithoutChecks(
    const zkutil::ZooKeeperPtr & zookeeper, Coordination::Requests & ops, const String & path) const
{
    if (part_replicas_layout == PartReplicasLayout::InChildNodes)
        ops.emplace_back(zkutil::makeRemoveRecursiveRequest(*zookeeper, path, MAX_CHILD_NODES_OF_PART));
    else
        ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
}

bool StorageSimpleReplicatedMergeTree::isPartEntryConflict(Coordination::Error code)
{
    return code == Coordination::Error::ZBADVERSION
        || code == Coordination::Error::ZNONODE
        || code == Coordination::Error::ZNODEEXISTS
        || code == Coordination::Error::ZNOTEMPTY;
}

String StorageSimpleReplicatedMergeTree::getPartHeader(const DataPartPtr & part)
{
    String header = ReplicatedMergeTreePartHeader::fromColumnsAndChecksums(part->getColumns(), part->checksums).toString();
    return hexString(header.data(), header.size());
}

static ReplicatedMergeTreePartHeader parsePartHeader(const String & hex)
{
    if (hex.size() % 2 != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect header of a part: {}", hex);

    String binary(hex.size() / 2, '\0');
    for (size_t i = 0; i < binary.size(); ++i)
        binary[i] = unhex2(hex.data() + i * 2);

    return ReplicatedMergeTreePartHeader::fromString(binary);
}

String StorageSimpleReplicatedMergeTree::getPartHeaderDigest(const String & header)
{
    if (header.empty())
        return {};

    const auto parsed = parsePartHeader(header);
    const auto & checksums = parsed.getChecksums();

    /// The same values as `arePartHeadersEqual` compares.
    SipHash hash;
    hash.update(parsed.getColumnsHash());
    hash.update(checksums.num_compressed_files);
    hash.update(checksums.num_uncompressed_files);
    hash.update(checksums.hash_of_uncompressed_files);
    hash.update(checksums.uncompressed_hash_of_compressed_files);
    return getHexUIntLowercase(hash.get128());
}

bool StorageSimpleReplicatedMergeTree::arePartHeadersEqual(const String & left, const String & right)
{
    if (left == right)
        return true;

    /// The entry of a part that nobody has produced yet has no header.
    if (left.empty() || right.empty())
        return false;

    const auto left_header = parsePartHeader(left);
    const auto right_header = parsePartHeader(right);

    if (left_header.getColumnsHash() != right_header.getColumnsHash())
        return false;

    /// The compressed data can be different (for example, if the replicas have different settings of compression),
    /// so the hash of all files is not compared: only the checksums of the uncompressed data are,
    /// as `MinimalisticDataPartChecksums::checkEqual` does it with `check_uncompressed_hash_in_compressed_files`.
    const auto & left_checksums = left_header.getChecksums();
    const auto & right_checksums = right_header.getChecksums();

    return left_checksums.num_compressed_files == right_checksums.num_compressed_files
        && left_checksums.num_uncompressed_files == right_checksums.num_uncompressed_files
        && left_checksums.hash_of_uncompressed_files == right_checksums.hash_of_uncompressed_files
        && left_checksums.uncompressed_hash_of_compressed_files == right_checksums.uncompressed_hash_of_compressed_files;
}

void StorageSimpleReplicatedMergeTree::checkPartHeadersAreEqual(const String & expected, const String & actual, const String & part_name)
{
    if (arePartHeadersEqual(expected, actual))
        return;

    /// The headers are different: the exception tells what is different.
    auto expected_header = parsePartHeader(expected);
    auto actual_header = parsePartHeader(actual);

    if (expected_header.getColumnsHash() != actual_header.getColumnsHash())
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "The columns of the part {} are different from the columns of this part on other replicas", part_name);

    /// Throws `CHECKSUM_DOESNT_MATCH`.
    expected_header.getChecksums().checkEqual(actual_header.getChecksums(), /*check_uncompressed_hash_in_compressed_files=*/ true, part_name);

    throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "The checksums of the part {} are different from the checksums of this part on other replicas", part_name);
}

bool StorageSimpleReplicatedMergeTree::checkPartHeaderInEntry(
    const zkutil::ZooKeeperPtr & zookeeper, PartEntry & entry, const String & header, const String & part_name) const
{
    bool changed = false;

    if (entry.isProduced() && entry.part_header != header)
    {
        /// The replicas that were removed can remain in the entry. If no existing replica has the part,
        /// nobody can provide the part with the checksums of the entry, so this replica becomes the first one that has produced it.
        const Strings existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
        size_t removed = std::erase_if(entry.replicas, [&](const String & replica)
        {
            return std::ranges::find(existing_replicas, replica) == existing_replicas.end();
        });
        changed |= removed > 0;
    }

    if (entry.isProduced())
    {
        checkPartHeadersAreEqual(entry.part_header, header, part_name);
    }
    else if (entry.part_header != header)
    {
        /// Nobody has the part: this replica is the first one that has produced it.
        /// The source parts were read at their places, so they are not looked for in the temporary directories anymore.
        entry.part_header = header;
        entry.source_part_digests.clear();
        changed = true;
    }

    return changed;
}

namespace
{

/// A pause between the attempts of a request that is done with a check of a version and fails because another replica
/// has changed the same node: the replicas that have a part are written to the node of the part, so the replicas that obtain
/// a part at the same time change the same node. Without the pause all replicas that have failed repeat their requests at once,
/// and all of them but one fail again: with many replicas most of the requests to Keeper are the failed ones.
/// The pause is random, so the replicas do not repeat together, and it grows with the number of failures in a row,
/// so it adapts to the number of the replicas that modify the node.
class ConflictBackoff
{
public:
    void sleep()
    {
        const UInt64 max_ms = std::min<UInt64>(MAX_PAUSE_MS, 1ULL << std::min<size_t>(num_conflicts, 16));
        ++num_conflicts;
        sleepForMilliseconds(std::uniform_int_distribution<UInt64>(0, max_ms)(thread_local_rng));
    }

private:
    static constexpr UInt64 MAX_PAUSE_MS = 200;
    size_t num_conflicts = 0;
};

}

bool StorageSimpleReplicatedMergeTree::registerReplicaForPart(
    const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name, const String & header_to_check,
    bool * may_be_registered)
{
    const String path = getPartPath(info, part_name);

    ConflictBackoff backoff;

    while (true)
    {
        PartEntryInKeeper current;
        if (!tryReadPartEntry(zookeeper, path, current))
            return false;

        auto entry = current.entry;

        if (!header_to_check.empty() && entry.type != PartEntry::Type::Drop)
            checkPartHeaderInEntry(zookeeper, entry, header_to_check, part_name);

        entry.addReplica(replica_name);

        /// The header is checked by this moment. If the request fails after that, it is not known if the replica is registered.
        if (may_be_registered)
            *may_be_registered = true;

        Coordination::Requests ops;
        if (!addUpdatePartRequests(ops, path, current, entry))
            return true;

        addRequestsOfRegisteredPart(ops, path, current, info, part_name);

        /// The fault is injected only for the callers that make the part visible after the request.
        if (may_be_registered != nullptr)
        {
            fiu_do_on(FailPoints::simple_replicated_merge_tree_keeper_error_on_registering_replica,
            {
                throw Coordination::Exception::fromMessage(Coordination::Error::ZCONNECTIONLOSS,
                    "Injected fault: the connection with Keeper is lost while the replica registers itself for a part");
            });
        }

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
            return true;

        /// The request is not done for sure.
        if (may_be_registered)
            *may_be_registered = false;

        if (!isPartEntryConflict(code))
            throw Coordination::Exception::fromPath(code, path);

        /// The part was removed from the common set: it is found out when the entry is read again.
        if (code == Coordination::Error::ZNONODE)
            continue;

        /// Another replica has changed the entry: with the names of the replicas in the value, usually it has registered itself
        /// for the same part.
        backoff.sleep();
    }
}

void StorageSimpleReplicatedMergeTree::registerReplicaForPartLater(const String & part_name)
{
    {
        std::lock_guard lock(state_mutex);
        parts_to_register.insert(part_name);
    }

    sync_task->schedule();
}

void StorageSimpleReplicatedMergeTree::removeUnexpectedPart(const DataPartPtr & part)
{
    /// If the disks are read-only, the storage belongs to another replica that writes to it (see `tryUseExistingLocalPart`):
    /// the parts that this replica must not have are the parts that the other replica has not deleted yet. They are only forgotten.
    if (isStaticStorage())
        removePartsFromWorkingSet(NO_TRANSACTION_RAW, {part}, /*clear_without_timeout=*/ true);
    else
        forcefullyMovePartToDetachedAndRemoveFromMemory(part, "unexpected");
}

void StorageSimpleReplicatedMergeTree::registerReplicaForSourcePart(
    const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name)
{
    const String partition_path = getPartitionPath(info.getPartitionId());

    ConflictBackoff backoff;

    while (true)
    {
        /// The node of a partition is never removed while the table exists, so every error is an exception:
        /// the task that has called it fails, and the replica tells about the part when the task is selected again, see `selectPartTask`.
        const Strings names_in_partition = zookeeper->getChildren(partition_path);

        String containing_part;
        for (const auto & name : names_in_partition)
        {
            auto common_info = MergeTreePartInfo::tryParsePartName(name, format_version);
            if (common_info && containsPart(*common_info, info))
            {
                containing_part = name;
                break;
            }
        }

        /// The part was removed, or it is a part of the common set: the replica registers itself in the entry of such a part.
        if (containing_part.empty() || containing_part == part_name)
            return;

        const String path = zkutil::joinZooKeeperPath(partition_path, containing_part);

        PartEntryInKeeper current;
        /// The part that contains it was replaced in turn: look for the new one.
        if (!tryReadPartEntry(zookeeper, path, current))
            continue;

        auto entry = current.entry;
        if (entry.type == PartEntry::Type::Drop || !entry.addReplicaWithSourcePart(replica_name, part_name, format_version))
            return;

        Coordination::Requests ops;
        if (!addUpdatePartRequests(ops, path, current, entry))
            return;

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
            return;
        if (!isPartEntryConflict(code))
            throw Coordination::Exception::fromPath(code, path);

        backoff.sleep();
    }
}

void StorageSimpleReplicatedMergeTree::registerReplicaForObtainedPart(
    const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name, const String & header_to_check)
{
    /// If the part is not in the common set, it is a source part of a merge or a mutation whose result this replica does not have.
    /// The replica has its rows now, and the inserts with a quorum take it into account.
    if (!registerReplicaForPart(zookeeper, info, part_name, header_to_check))
        registerReplicaForSourcePart(zookeeper, info, part_name);

    std::lock_guard lock(state_mutex);
    parts_to_register.erase(part_name);
}

void StorageSimpleReplicatedMergeTree::registerReplicaForObtainedParts(const zkutil::ZooKeeperPtr & zookeeper)
{
    Strings part_names;
    {
        std::lock_guard lock(state_mutex);
        for (const auto & part_name : parts_to_register)
            if (!currently_fetching_parts.contains(part_name))
                part_names.push_back(part_name);
    }

    for (const auto & part_name : part_names)
    {
        const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);

        if (auto part = getPartIfExists(info, {DataPartState::Active}))
        {
            LOG_INFO(log, "The replica has the part {}, but the request that tells about it has failed. Repeating it", part_name);

            try
            {
                /// The header is checked: if it is the result of a merge or of a mutation that the replica has made visible
                /// while the result of its request was unknown (see `commitMergedOrMutatedPart`), and the request was not done,
                /// another replica could become the first one that has produced the part.
                registerReplicaForObtainedPart(zookeeper, info, part_name, getPartHeader(part));
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::CHECKSUM_DOESNT_MATCH)
                    throw;

                LOG_ERROR(log, "The local part {} differs from the part of the common set of parts: {}. "
                    "It will be removed from the working set and obtained again", part_name, e.message());
                removeUnexpectedPart(part);

                {
                    std::lock_guard lock(state_mutex);
                    parts_to_register.erase(part_name);
                }

                /// The part has to be obtained.
                reconcileParts(zookeeper);
            }
        }
        else
        {
            /// The part was replaced or removed on the replica in the meantime, there is nothing to tell about.
            std::lock_guard lock(state_mutex);
            parts_to_register.erase(part_name);
        }
    }
}

bool StorageSimpleReplicatedMergeTree::prepareReplacementOfSourceParts(
    const zkutil::ZooKeeperPtr & zookeeper, const String & partition_id, PartEntry & entry, Coordination::Requests & ops) const
{
    std::vector<String> paths;
    paths.reserve(entry.source_parts.size());
    for (const auto & source_part_name : entry.source_parts)
        paths.push_back(getPartPath(partition_id, source_part_name));

    const auto entries = tryReadPartEntries(zookeeper, paths);

    std::vector<PartEntry> source_entries;
    source_entries.reserve(paths.size());

    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (!entries[i])
            return false;

        if (!canReplaceSourcePart(MergeTreePartInfo::fromPartName(entry.source_parts[i], format_version), *entries[i]))
            return false;

        /// The entry is removed only if it is not changed: a replica that registers itself as an owner of the source part
        /// after the entry is read would not be counted, and an insert with a quorum would wait for it in vain.
        addRemovePartRequests(ops, paths[i], *entries[i]);

        source_entries.push_back(entries[i]->entry);
    }

    entry.setReplicasWithSources(source_entries);

    /// The source parts are read from the replicas that have them until the result is produced.
    if (isPartProducedByOneReplica())
    {
        entry.setSourcePartReplicas(source_entries);

        /// A part that only the replica that has inserted it is registered for can still be in the temporary directory
        /// of the query on that replica: nobody has fetched it. The entry of the part is removed by this transaction,
        /// so what identifies the data of the part is kept in the entry of the result, see `restoreInsertedPartsOnStart`.
        entry.source_part_digests.clear();
        bool has_digests = false;
        for (const auto & source_entry : source_entries)
        {
            const bool is_only_on_inserting_replica = source_entry.type == PartEntry::Type::Insert
                && source_entry.replicas.size() == 1 && source_entry.replicas.front() == source_entry.creator;

            entry.source_part_digests.push_back(is_only_on_inserting_replica ? getPartHeaderDigest(source_entry.part_header) : String());
            has_digests |= is_only_on_inserting_replica;
        }

        if (!has_digests)
            entry.source_part_digests.clear();
    }

    /// The replicas that were removed can remain in the entries. The names of the parts of a removed replica are not kept:
    /// it will never obtain the result, so its list would be copied to the results of all further merges.
    if (!entry.replicas_with_some_sources.empty())
    {
        const Strings existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
        std::erase_if(entry.replicas_with_some_sources, [&](const PartEntry::ReplicaWithSomeSources & elem)
        {
            return std::ranges::find(existing_replicas, elem.replica) == existing_replicas.end();
        });
    }

    return true;
}

bool StorageSimpleReplicatedMergeTree::removeLostInsertedPart(
    const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name, const PartEntryInKeeper & current)
{
    const String lost_part_count_path = zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count");

    /// The node of the part is replaced with a marker of its range, as `DROP PART` does it. No replica is registered as having the part,
    /// but a replica can have it nevertheless: it has fetched the part from a replica that was removed afterwards (or that has lost
    /// the part afterwards), and it has not registered itself yet. Such a replica adds the part to its working set according to
    /// the common set of parts in memory, which can be obsolete, and nothing but a marker makes a replica remove a part
    /// that is in its working set, see `processDropMarkers`. Otherwise the replica would show the rows of a part that is not in the table.
    /// The part is counted as lost, and the data can be inserted again, so the replica does not return the part to the common set.
    /// But it does not delete the data: it keeps a copy of the part in the `detached` directory.
    const MergeTreePartInfo marker_info(
        info.getPartitionId(), info.min_block, info.max_block, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);
    const String marker = getDropMarkerName(marker_info);

    PartEntry marker_entry;
    marker_entry.type = PartEntry::Type::Drop;
    marker_entry.create_time = time(nullptr);
    marker_entry.creator = replica_name;
    marker_entry.detach = true;

    /// At this moment the replica has decided that the part is lost. The part and its blocks can change before the transaction.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_removing_lost_part);

    /// The lost parts are counted by the transactions that remove them, so every lost part is counted exactly once.
    /// If another lost part is removed at the same time, the counter is read again.
    constexpr size_t max_tries = 10;
    for (size_t try_no = 0; try_no < max_tries; ++try_no)
    {
        /// The node does not exist if the table is being removed from Keeper.
        String lost_part_count_str;
        Coordination::Stat lost_part_count_stat;
        if (!zookeeper->tryGet(lost_part_count_path, lost_part_count_str, &lost_part_count_stat))
            return false;

        /// The blocks of the part are not removed by this transaction: a block can expire and be created again by an INSERT
        /// of the same data in the meantime, and the new node cannot be told from the old one by its version.
        Coordination::Requests ops;
        ops.emplace_back(zkutil::makeSetRequest(lost_part_count_path, toString(parse<UInt64>(lost_part_count_str) + 1), lost_part_count_stat.version));
        addRemovePartRequests(ops, getPartPath(info, part_name), current);
        addCreatePartRequests(ops, getPartPath(marker_info, marker), marker_entry);

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);

        /// Another lost part was counted in the meantime.
        if (code == Coordination::Error::ZBADVERSION && zkutil::getFailedOpIndex(code, responses) == 0)
            continue;

        /// The part was changed in the meantime (or a replica has registered itself for it), it will be checked again.
        if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNOTEMPTY)
            return false;

        zkutil::KeeperMultiException::check(code, ops, responses);

        {
            /// The marker takes the place of the part at once: the parts around it must not look adjacent, see `areAdjacentInCommonSet`.
            std::lock_guard lock(state_mutex);
            removeCommonPart(part_name);
            addCommonPart(marker);
            auto it = missing_parts.find(part_name);
            if (it != missing_parts.end() && !it->second.is_processing)
                missing_parts.erase(it);
        }

        /// This replica processes the marker as every other replica does, see `reconcileParts`.
        {
            std::lock_guard lock(changes_in_keeper->mutex);
            changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
        }
        sync_task->schedule();

        /// The blocks of the part are removed, so its data can be inserted again. The same as in `dropPartImpl`:
        /// while a block of the removed part exists, an INSERT of the same data replaces it, see `ensureDuplicatesAreNotLost`,
        /// and if the blocks are not removed here, the cleanup removes them before the marker, see `clearProcessedDropMarkers`.
        removeBlocksOfRemovedParts(zookeeper, {marker_info});

        return true;
    }

    /// The part is not removed, it will be checked again.
    return false;
}

void StorageSimpleReplicatedMergeTree::unregisterReplicaForPart(const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name)
{
    const String partition_path = getPartitionPath(info.getPartitionId());
    const String path = zkutil::joinZooKeeperPath(partition_path, part_name);

    ConflictBackoff backoff;

    while (true)
    {
        PartEntryInKeeper current;
        if (tryReadPartEntry(zookeeper, path, current))
        {
            if (!current.entry.hasReplica(replica_name))
                return;

            auto entry = current.entry;
            entry.removeReplica(replica_name);

            Coordination::Requests ops;
            if (!addUpdatePartRequests(ops, path, current, entry))
                return;

            Coordination::Responses responses;
            auto code = zookeeper->tryMulti(ops, responses);
            if (code == Coordination::Error::ZOK)
                return;
            if (!isPartEntryConflict(code))
                throw Coordination::Exception::fromPath(code, path);

            /// The entry was changed, or the part was replaced in the meantime.
            backoff.sleep();
            continue;
        }

        /// The part is not in the common set. If it was replaced with the result of a merge or of a mutation while the replica
        /// was registered for it, the entry of the result has inherited the registration, see `prepareReplacementOfSourceParts`:
        /// the replica is counted there as having the rows of the part. It is removed from that entry.
        const Strings names_in_partition = zookeeper->getChildren(partition_path);

        String containing_part;
        for (const auto & name : names_in_partition)
        {
            auto common_info = MergeTreePartInfo::tryParsePartName(name, format_version);
            if (common_info && containsPart(*common_info, info))
            {
                containing_part = name;
                break;
            }
        }

        /// The part was removed.
        if (containing_part.empty())
            return;

        /// The part is listed: read its node again.
        if (containing_part == part_name)
            continue;

        const String containing_path = zkutil::joinZooKeeperPath(partition_path, containing_part);

        /// The part that contains it was replaced in turn: look for the new one.
        if (!tryReadPartEntry(zookeeper, containing_path, current))
            continue;

        auto entry = current.entry;
        if (entry.type == PartEntry::Type::Drop || !entry.removeReplicaWithSourcePart(replica_name, part_name, format_version))
            return;

        Coordination::Requests ops;
        if (!addUpdatePartRequests(ops, containing_path, current, entry))
            return;

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
            return;
        if (!isPartEntryConflict(code))
            throw Coordination::Exception::fromPath(code, containing_path);

        backoff.sleep();
    }
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Block numbers
/// ---------------------------------------------------------------------------------------------------------------------

String StorageSimpleReplicatedMergeTree::makeNameWithPlaceholder(const String & name_with_zero, const String & name_with_one, const String & placeholder)
{
    if (name_with_zero.size() != name_with_one.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected names for a block number: {} and {}", name_with_zero, name_with_one);

    String res;
    bool has_placeholder = false;
    for (size_t i = 0; i < name_with_zero.size(); ++i)
    {
        if (name_with_zero[i] == name_with_one[i])
        {
            res += name_with_zero[i];
        }
        else if (name_with_zero[i] == '0' && name_with_one[i] == '1')
        {
            res += placeholder;
            has_placeholder = true;
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected names for a block number: {} and {}", name_with_zero, name_with_one);
    }

    if (!has_placeholder)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The name {} does not have a block number", name_with_zero);

    return res;
}

Coordination::Error StorageSimpleReplicatedMergeTree::commitWithBlockNumbers(
    size_t count,
    const std::function<void(size_t index, const String & placeholder, Coordination::Requests & requests)> & make_requests,
    Int64 & first_block_number,
    size_t & failed_request_index,
    bool * is_result_unknown)
{
    chassert(count > 0);

    const String block_number_path = zkutil::joinZooKeeperPath(zookeeper_path, "block_number");
    const String last_commit_path = zkutil::joinZooKeeperPath(replica_path, "last_commit");

    /// Keeper puts the block number instead of the placeholder into the requests that follow the allocation of the block number.
    /// The placeholder is random, so it is not found in anything else that the requests have: the names and the values
    /// of the nodes have what the users choose, for example, the identifiers of the partitions.
    const String placeholder = fmt::format("block_number_{:016x}{:016x}", thread_local_rng(), thread_local_rng());

    /// The record of the last transaction that was abandoned, see below.
    static const String abandoned_record = "abandoned";

    std::lock_guard lock(commit_mutex);

    /// How many times to try again when the result of the transaction is unknown because of a lost connection with Keeper.
    constexpr size_t max_tries_after_connection_loss = 10;
    size_t tries_after_connection_loss = 0;

    while (true)
    {
        /// The same error as `ReplicatedMergeTree` has for a query that modifies a table that is being shut down
        /// (for example, an `INSERT` into a table of a database that is being dropped): nothing was written, and the query can be repeated.
        if (shutdown_called)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode due to shutdown (replica path: {})", replica_path);

        assertNotReadonly();
        auto zookeeper = getZooKeeper();

        /// Keeper closes the session of a request that it does not support, so it is checked for every session.
        checkIncrementIsSupported(zookeeper);

        if (!cached_last_commit_version)
        {
            Coordination::Stat stat;
            zookeeper->get(last_commit_path, &stat);
            cached_last_commit_version = stat.version;
        }

        const Int32 last_commit_version = *cached_last_commit_version;

        /// A block number is allocated by its own request, and the requests that use it follow: the placeholder is replaced
        /// with the value of the last `Increment` request before the request.
        Coordination::Requests ops;
        /// The number of the requests of this function before every request.
        VectorWithMemoryTracking<size_t> num_own_requests_before;
        /// Whether the request is a request of this function.
        VectorWithMemoryTracking<UInt8> is_own_request;
        size_t num_own_requests = 0;
        size_t last_commit_request_index = 0;

        auto add_own_request = [&](Coordination::RequestPtr request)
        {
            ops.emplace_back(std::move(request));
            num_own_requests_before.push_back(num_own_requests);
            is_own_request.push_back(1);
            ++num_own_requests;
        };

        for (size_t i = 0; i < count; ++i)
        {
            add_own_request(zkutil::makeIncrementRequest(block_number_path, placeholder));

            /// The record of the transaction: it tells whether the transaction was committed if the connection with Keeper is lost,
            /// and what block numbers it has got. The node is written only by this replica, and only with the mutex locked.
            if (i == 0)
            {
                last_commit_request_index = ops.size();
                add_own_request(zkutil::makeSetRequest(last_commit_path, placeholder, last_commit_version));
            }

            make_requests(i, placeholder, ops);

            num_own_requests_before.resize(ops.size(), num_own_requests);
            is_own_request.resize(ops.size(), 0);
        }

        Coordination::Responses responses;
        Coordination::Error code = Coordination::Error::ZOK;

        /// From this moment until the result is found out, the transaction can be committed, also if the function throws.
        if (is_result_unknown)
            *is_result_unknown = true;

        try
        {
            /// The request is lost.
            fiu_do_on(FailPoints::simple_replicated_merge_tree_connection_loss_before_commit,
            {
                throw Coordination::Exception::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Injected fault: the transaction is not sent");
            });

            code = zookeeper->tryMulti(ops, responses);

            /// The response is lost.
            fiu_do_on(FailPoints::simple_replicated_merge_tree_connection_loss_after_commit,
            {
                if (code == Coordination::Error::ZOK)
                    throw Coordination::Exception::fromMessage(
                        Coordination::Error::ZCONNECTIONLOSS, "Injected fault: the response to the transaction is lost");
            });
        }
        catch (const Coordination::Exception & e)
        {
            /// The version is not known until the result of the transaction is known.
            cached_last_commit_version.reset();

            if (!Coordination::isHardwareError(e.code))
                throw;

            /// The result of the transaction is unknown, and the transaction can even be committed later, if its request is still on its way.
            /// The nodes that the transaction creates cannot tell the result: they can be removed by the other replicas
            /// before this replica looks at them (a part by `DROP PARTITION`, a marker of a removed range when all replicas have processed it),
            /// and their names are not known, because they have the block numbers of the transaction.
            /// So the result is decided by a write to the record of the last transaction of this replica with a check of the version
            /// that the transaction has checked: only one of the two writes can succeed.
            /// - If this write succeeds, the transaction was not committed, and it will never be: it can be done again.
            /// - Otherwise the version was changed by the transaction, so it was committed, and the record has its first block number.
            /// The mutex is still locked, so nothing else writes the record from this replica.
            LOG_WARNING(log, "The connection with Keeper was lost during a transaction, will find out if it was committed: {}", e.message());

            /// As if the connection with Keeper was not established again in time: the result of the transaction remains unknown.
            fiu_do_on(FailPoints::simple_replicated_merge_tree_commit_status_remains_unknown,
            {
                tries_after_connection_loss = max_tries_after_connection_loss;
            });

            String last_error = e.message();
            while (true)
            {
                if (++tries_after_connection_loss > max_tries_after_connection_loss)
                    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                        "Unknown status of a transaction in Keeper, it may be committed or not: {}", last_error);

                sleepForMilliseconds(100 * (1ULL << std::min<size_t>(tries_after_connection_loss, 6)));

                if (shutdown_called)
                    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                        "Unknown status of a transaction in Keeper, it may be committed or not: "
                        "the table was shut down before it was found out. The last error: {}", last_error);

                try
                {
                    /// The session is established again by `restartingTask`.
                    auto new_zookeeper = tryGetZooKeeper();
                    if (is_readonly || !new_zookeeper || new_zookeeper->expired())
                    {
                        restarting_task->schedule();
                        continue;
                    }

                    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_checking_commit);

                    Coordination::Stat stat;
                    auto abandon_code = new_zookeeper->trySet(last_commit_path, abandoned_record, last_commit_version, &stat);
                    if (abandon_code == Coordination::Error::ZOK)
                    {
                        cached_last_commit_version = stat.version;
                        break;
                    }

                    if (abandon_code != Coordination::Error::ZBADVERSION)
                        throw Coordination::Exception::fromPath(abandon_code, last_commit_path);

                    /// The record was written by the transaction, or by this write itself if the connection was lost once again:
                    /// one of them has made the next version of the node.
                    String record = new_zookeeper->get(last_commit_path, &stat);
                    Int64 committed_block_number = 0;
                    const bool is_committed = tryParse<Int64>(committed_block_number, record);

                    if (stat.version == last_commit_version + 1 && is_committed)
                    {
                        cached_last_commit_version = stat.version;
                        first_block_number = committed_block_number;
                        if (is_result_unknown)
                            *is_result_unknown = false;
                        return Coordination::Error::ZOK;
                    }

                    if (stat.version == last_commit_version + 1 && record == abandoned_record)
                    {
                        cached_last_commit_version = stat.version;
                        break;
                    }

                    throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                        "Unknown status of a transaction in Keeper, it may be committed or not: the record of the last transaction "
                        "of the replica at {} was changed by something else, it is '{}' with the version {}, and the version {} was expected. "
                        "It can happen if another server works as the same replica",
                        last_commit_path, record, stat.version, last_commit_version + 1);
                }
                catch (const Coordination::Exception & check_exception)
                {
                    if (!Coordination::isHardwareError(check_exception.code))
                        throw;
                    last_error = check_exception.message();
                }
            }

            /// It was not committed, and it will not be. Try again.
            if (is_result_unknown)
                *is_result_unknown = false;
            continue;
        }

        if (is_result_unknown)
            *is_result_unknown = false;

        if (code == Coordination::Error::ZOK)
        {
            first_block_number = dynamic_cast<const Coordination::IncrementResponse &>(*responses[0]).value;
            const auto & last_commit_response = dynamic_cast<const Coordination::SetResponse &>(*responses[last_commit_request_index]);
            cached_last_commit_version = last_commit_response.stat.version;
            return code;
        }

        const size_t failed_op_index = zkutil::getFailedOpIndex(code, responses);
        if (!is_own_request[failed_op_index])
        {
            failed_request_index = failed_op_index - num_own_requests_before[failed_op_index];
            return code;
        }

        if (failed_op_index == last_commit_request_index)
        {
            /// The record is written only by this replica, so it can be a transaction whose result has remained unknown
            /// (see `UNKNOWN_STATUS_OF_INSERT` above) and that was committed after all. Read the version again.
            if (code != Coordination::Error::ZBADVERSION)
                throw Coordination::Exception::fromPath(code, last_commit_path);

            cached_last_commit_version.reset();
            continue;
        }

        /// The node of the block number is not a number, or the structure of the table in Keeper was removed.
        throw Coordination::Exception::fromPath(code, block_number_path);
    }
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Obtaining the parts of the common set
/// ---------------------------------------------------------------------------------------------------------------------

bool StorageSimpleReplicatedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::scheduleDataProcessingJob");
    if (shutdown_called || is_readonly)
        return false;

    zkutil::ZooKeeperPtr zookeeper;
    try
    {
        zookeeper = getZooKeeper();

        enum class ScheduleResult : uint8_t
        {
            Scheduled,
            NoFreeThreads,
            NoTasks,
        };

        /// If there are no free threads for a task, a task of the other kind is tried,
        /// so the merges that wait for a thread do not block the fetches and vice versa.
        auto select_and_schedule_part_task = [&]
        {
            bool skip_fetches = false;
            bool skip_merges_and_mutations = false;

            while (!skip_fetches || !skip_merges_and_mutations)
            {
                auto task = selectPartTask(zookeeper, skip_fetches, skip_merges_and_mutations);
                if (!task)
                    return (skip_fetches || skip_merges_and_mutations) ? ScheduleResult::NoFreeThreads : ScheduleResult::NoTasks;

                const bool is_fetch = task->type == PartTask::Type::Fetch;
                if (schedulePartTask(assignee, *task))
                    return ScheduleResult::Scheduled;

                if (is_fetch)
                    skip_fetches = true;
                else
                    skip_merges_and_mutations = true;
            }

            return ScheduleResult::NoFreeThreads;
        };

        /// `SYSTEM STOP REPLICATION QUEUES`: the replica does not obtain the parts of the common set.
        /// It does not assign merges and mutations either: a replica does that only when it has nothing to obtain,
        /// and the result of a merge or a mutation that it has assigned is a part that it has to obtain.
        if (replication_blocker.isCancelled())
            return false;

        /// The parts that have to be obtained go first.
        {
            auto result = select_and_schedule_part_task();
            if (result != ScheduleResult::NoTasks)
                return result == ScheduleResult::Scheduled;
        }

        if (merger_mutator.merges_blocker.isCancelled() || areMergesDelayedAfterStartup())
            return false;

        /// A replica on read-only disks cannot produce parts, so it does not assign merges and mutations.
        if (isStaticStorage())
            return false;

        /// Assign a new merge or a mutation of a part.
        auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
        StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;

        /// There is no replication queue: the replica assigns a merge or a mutation only when it has nothing to obtain.
        /// But the zero values of the settings that limit the queue of `ReplicatedMergeTree` are respected:
        /// they are used to keep the replica from assigning merges and mutations, as well as `replicated_can_become_leader`.
        const auto storage_settings = getSettings();
        const bool can_assign_merges = (*storage_settings)[MergeTreeSetting::replicated_can_become_leader]
            && (*storage_settings)[MergeTreeSetting::max_replicated_merges_in_queue] > 0;
        const bool can_assign_mutations = can_assign_merges && (*storage_settings)[MergeTreeSetting::max_replicated_mutations_in_queue] > 0;

        std::optional<String> assigned_part_name;

        if (can_assign_merges)
        {
            auto merge_result = selectAndAssignMerge(
                zookeeper, metadata_snapshot, /*aggressive=*/ false, /*partition_id=*/ {}, /*final=*/ false,
                /*deduplicate=*/ false, /*deduplicate_by_columns=*/ {}, /*cleanup=*/ false, /*optimize_skip_merged_partitions=*/ false);

            if (merge_result)
                assigned_part_name = *merge_result;
            else
                LOG_TRACE(LogFrequencyLimiter(log.load(), 300), "Didn't assign a merge: {}", merge_result.error().explanation.text);
        }

        if (!assigned_part_name && can_assign_mutations)
            assigned_part_name = selectAndAssignMutation(zookeeper);

        if (!assigned_part_name)
            return false;

        /// The assigned part is a part of the common set that the replica does not have, so it will be selected.
        if (select_and_schedule_part_task() == ScheduleResult::Scheduled)
            return true;

        /// In `DistributedMergeTree` the part is usually produced by other replicas, and this replica is the one
        /// that assigns the merges of the partition: it looks for the next merge at once, instead of waiting
        /// for the next change in Keeper.
        if (isPartProducedByOneReplica())
        {
            assignee.trigger();
            return true;
        }

        return false;
    }
    catch (const Coordination::Exception & e)
    {
        if (!Coordination::isHardwareError(e.code))
            throw;

        LOG_INFO(log, "Cannot schedule a background operation because of an error of Keeper: {}", e.message());
        return false;
    }
}

std::optional<StorageSimpleReplicatedMergeTree::PartTask> StorageSimpleReplicatedMergeTree::selectPartTask(
    const zkutil::ZooKeeperPtr & zookeeper, bool skip_fetches, bool skip_merges_and_mutations)
{
    /// The candidates are checked without the mutex, because the entries are read from Keeper.
    std::vector<std::pair<String, MissingPart>> candidates;
    {
        std::lock_guard lock(state_mutex);
        UInt64 now_ms = nowMilliseconds();
        for (const auto & [part_name, missing_part] : missing_parts)
        {
            if (missing_part.is_processing || missing_part.postpone_until_ms > now_ms)
                continue;

            if ((skip_fetches && missing_part.last_task_kind == MissingPart::TaskKind::Fetch)
                || (skip_merges_and_mutations && missing_part.last_task_kind == MissingPart::TaskKind::MergeOrMutation))
                continue;

            candidates.emplace_back(part_name, missing_part);

            constexpr size_t max_candidates = 16;
            if (candidates.size() >= max_candidates)
                break;
        }
    }

    const bool merges_are_blocked = merger_mutator.merges_blocker.isCancelled();
    const bool fetches_are_blocked = fetcher.blocker.isCancelled();
    const bool is_static_storage = isStaticStorage();
    const auto settings = getSettings();

    /// Nothing can be done for the part right now, look at it later.
    auto postpone = [&](const String & part_name, const String & reason, UInt64 min_delay_ms = 0, UInt64 max_delay_ms = MAX_POSTPONE_MS)
    {
        std::lock_guard lock(state_mutex);
        auto it = missing_parts.find(part_name);
        if (it == missing_parts.end() || it->second.is_processing)
            return;

        auto & part_state = it->second;
        ++part_state.num_tries;
        part_state.last_try_time = time(nullptr);
        UInt64 delay_ms = std::min(max_delay_ms, MIN_POSTPONE_MS << std::min<size_t>(part_state.num_tries, 16));
        part_state.postpone_until_ms = nowMilliseconds() + std::max(delay_ms, min_delay_ms);
        part_state.last_exception = reason;
        part_state.is_postponed = true;
    };

    /// The replicas of the table, they are requested when they are needed.
    std::optional<Strings> existing_replicas;

    for (const auto & [part_name, missing_part] : candidates)
    {
        const auto & info = missing_part.info;

        PartEntryInKeeper entry_in_keeper;
        if (!tryReadPartEntry(zookeeper, getPartPath(info, part_name), entry_in_keeper))
        {
            /// The part was removed from the common set, and the state in memory is not updated yet. The part is not forgotten here:
            /// if it was replaced by the result of a merge or of a mutation, that part is not known yet, and it has to take over
            /// the time since which the replica does not have the rows, see `forgetReplacedMissingPart`.
            /// It is done when the partition is listed again.
            {
                std::lock_guard lock(state_mutex);
                auto it = missing_parts.find(part_name);
                if (it != missing_parts.end() && !it->second.is_processing)
                    it->second.postpone_until_ms = nowMilliseconds() + SYNC_RETRY_PERIOD_MS;
            }
            {
                std::lock_guard lock(changes_in_keeper->mutex);
                changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
            }
            sync_task->schedule();
            continue;
        }

        auto entry = entry_in_keeper.entry;
        if (entry.type == PartEntry::Type::Drop)
            continue;

        if (getPartIfExists(info, {DataPartState::PreActive, DataPartState::Active}))
            continue;

        /// For the status of the replica and of the mutations on it.
        /// A mutation can be done on the replica now, see `updateMutationsState`.
        if (updateMissingPartFromEntry(part_name, entry))
            sync_task->schedule();

        if (entry.hasReplica(replica_name))
        {
            /// The replica is registered as having the part, but it does not have it:
            /// either the part is being added to the working set right now, or the replica failed after it had registered itself, or the part was lost.
            {
                std::lock_guard lock(state_mutex);
                if (mayBeBeingCommitted(part_name))
                    continue;
            }

            if (getPartIfExists(info, {DataPartState::PreActive, DataPartState::Active}))
                continue;

            /// The query that has inserted the part has failed before it has moved the part to its place,
            /// and the part is kept in its temporary directory.
            if (entry.type == PartEntry::Type::Insert && tryRestoreInterruptedInsertedPart(info, part_name, entry.part_header))
                continue;

            if (entry.type == PartEntry::Type::Insert && entry.creator == replica_name && entry.replicas.size() == 1 && entry.shared_disks.empty())
            {
                /// The part was inserted by this replica, and the replica has lost it: the data of an INSERT is not synced to the disk
                /// by default, so the part does not survive a failure of the whole server right after the INSERT.
                /// Nobody could fetch the part, and the query that inserted it did not finish successfully. Remove the part from the common set.
                LOG_WARNING(log, "The part {} was inserted by this replica, but the replica does not have it and nobody else has it. "
                    "Removing it from the common set of parts", part_name);

                removeLostInsertedPart(zookeeper, info, part_name, entry_in_keeper);
                continue;
            }

            {
                /// A query can store its data as this part right now: it registers the replica for the part before the part is visible,
                /// see `ensureDuplicatesAreNotLost`, and the request below would remove that registration. Such a query marks the part
                /// in `currently_fetching_parts`. The part is marked here in the same way, so the query does not start in between,
                /// and the checks above are repeated under the lock.
                std::lock_guard lock(state_mutex);
                if (mayBeBeingCommitted(part_name)
                    || getPartIfExists(info, {DataPartState::PreActive, DataPartState::Active})
                    || !currently_fetching_parts.insert(part_name).second)
                    continue;
            }

            SCOPE_EXIT({
                std::lock_guard lock(state_mutex);
                currently_fetching_parts.erase(part_name);
            });

            LOG_WARNING(log, "The replica is registered as having the part {}, but it does not have it. The part will be obtained again", part_name);
            unregisterReplicaForPart(zookeeper, info, part_name);
            entry.removeReplica(replica_name);

            /// The replica could add the part to its working set in the meantime, if the part was written to its storage
            /// by another replica, see `tryUseExistingLocalPart`. Then it has registered itself after the part was added,
            /// and the request above could remove that registration: it is repeated.
            if (getPartIfExists(info, {DataPartState::Active}))
            {
                registerReplicaForPartLater(part_name);
                continue;
            }
        }

        /// A replica of `DistributedMergeTree` has only some of the parts: the part can be on enough replicas already.
        if (!shouldObtainPartByEntry(info, part_name, entry_in_keeper))
        {
            std::lock_guard lock(state_mutex);
            auto it = missing_parts.find(part_name);
            if (it != missing_parts.end() && !it->second.is_processing)
                missing_parts.erase(it);
            state_changed.notify_all();
            continue;
        }

        /// If another replica has already written the part to the storage of this replica, there is nothing to do.
        if (tryUseExistingLocalPart(zookeeper, info, part_name))
        {
            {
                std::lock_guard lock(state_mutex);
                auto it = missing_parts.find(part_name);
                if (it != missing_parts.end() && !it->second.is_processing)
                    missing_parts.erase(it);
                state_changed.notify_all();
            }

            /// The state of the mutations on the replica could change.
            sync_task->schedule();
            continue;
        }

        if (is_static_storage)
        {
            /// The replica cannot write to its disks: it waits until the part is written by the replica that writes to the same storage.
            /// There is no reason to look for the part before the list of files of the disks can be updated again.
            postpone(part_name, "The part is not found on the disks of the table, and the disks are read-only", READ_ONLY_DISK_REFRESH_PERIOD_MS);
            continue;
        }

        /// A part with the same name remains from an attempt that was rolled back, or it was removed recently.
        /// It has to be deleted from the disks before the part can be obtained again.
        if (getPartIfExists(info, {DataPartState::Outdated, DataPartState::Deleting}))
        {
            cleanup_task->schedule();
            postpone(part_name, "A part with the same name is being deleted from the disks");
            continue;
        }

        Strings other_replicas;
        for (const auto & replica : entry.replicas)
            if (replica != replica_name)
                other_replicas.push_back(replica);

        /// The replicas that were removed can remain in the entry, the part cannot be fetched from them.
        if (!other_replicas.empty() && !areReplicasKnownToExist(other_replicas))
        {
            if (!existing_replicas)
                existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

            std::erase_if(other_replicas, [&](const String & replica)
            {
                return std::ranges::find(*existing_replicas, replica) == existing_replicas->end();
            });
        }

        if (entry.type == PartEntry::Type::Insert && other_replicas.empty() && entry.shared_disks.empty())
        {
            /// The part can be only fetched from a replica that has it. If there are no such replicas
            /// (the replicas that had the part have lost it or they were removed), the part is lost.
            /// If the node was changed in the meantime, it will be checked again.
            LOG_ERROR(log, "The part {} is lost: no replica has it. Removing it from the common set of parts", part_name);
            removeLostInsertedPart(zookeeper, info, part_name, entry_in_keeper);
            continue;
        }

        const bool can_fetch = entry.isProduced() && !other_replicas.empty() && !fetches_are_blocked;

        std::optional<PartTask> task;

        /// This replica is the one that produces the part, see `isPartProducedByOneReplica`.
        /// It stops being that replica if no task that produces the part is returned.
        bool is_producing = false;
        bool is_task_returned = false;
        SCOPE_EXIT({
            if (is_producing && !is_task_returned)
                stopProducingPart(part_name);
        });

        if (entry.type == PartEntry::Type::Merge || entry.type == PartEntry::Type::Mutate)
        {
            /// If the result of this replica differs from the part of another replica, the part is fetched,
            /// but only while there is a replica that has the part: otherwise the part can be only produced again.
            /// A part that is produced by one replica is fetched by the other replicas.
            bool must_fetch = (missing_part.must_fetch && entry.isProduced() && !other_replicas.empty())
                || (isPartProducedByOneReplica() && entry.isProduced() && !other_replicas.empty() && canFetchFromAnyOf(other_replicas))
                || (entry.type == PartEntry::Type::Merge && (*settings)[MergeTreeSetting::always_fetch_merged_part])
                || (entry.type == PartEntry::Type::Mutate && (*settings)[MergeTreeSetting::always_fetch_mutated_part]);

            DataPartsVector source_parts;
            Strings missing_source_parts;
            for (const auto & source_part_name : entry.source_parts)
            {
                auto source_part = getPartIfExists(source_part_name, {DataPartState::Active});
                if (source_part)
                    source_parts.push_back(source_part);
                else
                    missing_source_parts.push_back(source_part_name);
            }

            /// The replica has the rows of the source parts that it has, and the inserts with a quorum take it into account.
            /// The entry tells it about the replicas that had the source parts when the entry was created,
            /// and a replica that fetches a source part later tells about it itself, see `fetchPart`.
            /// But that request can fail after the part was added to the working set, and the part is not fetched again,
            /// so the entry is checked here every time: the replica tells about every source part that the entry does not know about.
            for (const auto & source_part : source_parts)
            {
                const Strings replicas_with_data = entry.getReplicasWithDataOfPart(source_part->info, format_version);
                if (std::ranges::find(replicas_with_data, replica_name) == replicas_with_data.end())
                    registerReplicaForSourcePart(zookeeper, source_part->info, source_part->name);
            }

            /// The part can be mutated only if the replica knows all mutations that were known to the replica that has assigned it.
            bool mutations_are_loaded = true;
            if (entry.type == PartEntry::Type::Mutate)
            {
                {
                    std::lock_guard lock(state_mutex);
                    mutations_are_loaded = mutations_node_version >= entry.mutations_version;
                }

                if (!mutations_are_loaded)
                {
                    {
                        std::lock_guard lock(changes_in_keeper->mutex);
                        changes_in_keeper->mutations = true;
                    }
                    sync_task->schedule();
                }
            }

            const bool can_produce = !must_fetch && !merges_are_blocked && mutations_are_loaded;

            if (can_produce && isPartProducedByOneReplica())
            {
                String reason;
                if (!tryStartProducingPart(zookeeper, info, part_name, entry_in_keeper, reason))
                {
                    /// The part is fetched soon after the other replica has produced it.
                    postpone(part_name, reason, 0, PRODUCER_CHECK_PERIOD_MS);
                    continue;
                }
                is_producing = true;

                /// The source parts of a merge that the replica does not have are read from the replicas that have them.
                if (entry.type == PartEntry::Type::Merge && !missing_source_parts.empty())
                {
                    String error;
                    DataPartsVector all_source_parts;
                    try
                    {
                        for (const auto & source_part_name : entry.source_parts)
                        {
                            auto source_part = getPartIfExists(source_part_name, {DataPartState::Active});
                            if (!source_part)
                                source_part = tryGetSourcePartOfAnotherReplica(entry, source_part_name);
                            if (!source_part)
                                break;
                            all_source_parts.push_back(std::move(source_part));
                        }
                    }
                    catch (...)
                    {
                        /// A replica that has a source part is not available: it is an error of obtaining this part only.
                        error = getCurrentExceptionMessage(false);
                    }

                    if (!error.empty())
                    {
                        postpone(part_name, error);
                        continue;
                    }

                    if (all_source_parts.size() == entry.source_parts.size())
                    {
                        source_parts = std::move(all_source_parts);
                        missing_source_parts.clear();
                    }
                }
            }

            if (missing_source_parts.empty() && can_produce)
            {
                task.emplace();
                task->type = entry.type == PartEntry::Type::Merge ? PartTask::Type::Merge : PartTask::Type::Mutate;
                task->part_name = part_name;
                task->target_part_name = part_name;
                task->source_parts = std::move(source_parts);
            }
            else if (can_fetch)
            {
                task.emplace();
                task->type = PartTask::Type::Fetch;
                task->part_name = part_name;
                task->target_part_name = part_name;
                task->source_replicas = other_replicas;
            }
            else if (!missing_source_parts.empty() && !must_fetch && !fetches_are_blocked)
            {
                /// Nobody has produced the part yet, and this replica does not have all source parts to produce it:
                /// it has not obtained them before they were replaced in the common set. Fetch the source part from a replica that still has it.
                /// The replica that has assigned the merge had all source parts, so it goes first.
                task.emplace();
                task->type = PartTask::Type::Fetch;
                task->part_name = missing_source_parts.front();
                task->target_part_name = part_name;

                /// The replicas that have the rows of the source part according to the entry go first, then the replica
                /// that has assigned the merge, then all other replicas: a replica can have the part without the entry telling it.
                const auto source_info = MergeTreePartInfo::fromPartName(task->part_name, format_version);
                task->source_replicas = entry.getReplicasOfSourcePart(task->part_name);
                auto add_source_replica = [&](const String & replica)
                {
                    if (std::ranges::find(task->source_replicas, replica) == task->source_replicas.end())
                        task->source_replicas.push_back(replica);
                };
                for (const auto & replica : entry.getReplicasWithDataOfPart(source_info, format_version))
                    add_source_replica(replica);
                add_source_replica(entry.creator);
                for (const auto & replica : getActiveReplicas(zookeeper))
                    add_source_replica(replica);
                std::erase(task->source_replicas, replica_name);
            }
        }
        else if (can_fetch)
        {
            task.emplace();
            task->type = PartTask::Type::Fetch;
            task->part_name = part_name;
            task->target_part_name = part_name;
            task->source_replicas = other_replicas;
        }

        if (!task || (task->type == PartTask::Type::Fetch && task->source_replicas.empty()))
        {
            if (entry.type == PartEntry::Type::Insert && !entry.isProduced())
                postpone(part_name, "No replica has the part");
            else if (merges_are_blocked || fetches_are_blocked)
                postpone(part_name, "Merges or fetches are stopped");
            else
                postpone(part_name, "The part is not produced by any replica yet and this replica cannot produce it");
            continue;
        }

        std::lock_guard lock(state_mutex);
        auto it = missing_parts.find(part_name);
        if (it == missing_parts.end() || it->second.is_processing)
            continue;

        const auto task_kind = task->type == PartTask::Type::Fetch ? MissingPart::TaskKind::Fetch : MissingPart::TaskKind::MergeOrMutation;
        it->second.last_task_kind = task_kind;

        /// There are no free threads for such tasks.
        if ((skip_fetches && task_kind == MissingPart::TaskKind::Fetch)
            || (skip_merges_and_mutations && task_kind == MissingPart::TaskKind::MergeOrMutation))
            continue;

        it->second.is_processing = true;
        task->entry = std::move(entry);
        is_task_returned = true;
        return task;
    }

    return {};
}

bool StorageSimpleReplicatedMergeTree::schedulePartTask(BackgroundJobsAssignee & assignee, const PartTask & task)
{
    bool scheduled = false;

    /// The part is marked as being processed when its task is selected. If the task is not scheduled, because there are
    /// no free threads in the pool or because of an exception (the job could not be created), the mark is removed.
    /// Otherwise the part would not be selected again, and the replica would never obtain it.
    /// The task is copied to the job, so it can be used here.
    SCOPE_EXIT({
        if (scheduled)
            return;

        stopProducingPart(task.target_part_name);

        std::lock_guard lock(state_mutex);
        auto it = missing_parts.find(task.target_part_name);
        if (it != missing_parts.end())
            it->second.is_processing = false;
    });

    if (task.type == PartTask::Type::Fetch)
    {
        auto fetch_task = std::make_shared<ExecutableLambdaAdapter>(
            [this, fetch = task]() -> bool
            {
                auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::fetchPart");
                bool is_part_of_common_set = fetch.part_name == fetch.target_part_name;
                try
                {
                    bool fetched = fetchPart(fetch.part_name, fetch.source_replicas, is_part_of_common_set);
                    finishPartTask(fetch.target_part_name, fetched, fetched ? "" : "The part was not fetched");
                    return fetched;
                }
                catch (...)
                {
                    LOG_INFO(log, "Cannot fetch the part {}: {}", fetch.part_name, getCurrentExceptionMessage(false));
                    finishPartTask(fetch.target_part_name, false, getCurrentExceptionMessage(false));
                    return false;
                }
            },
            common_assignee_trigger,
            getStorageID());

        scheduled = assignee.scheduleFetchTask(fetch_task);
    }
    else
    {
        auto merge_mutate_task = std::make_shared<SimpleReplicatedMergeMutateTask>(*this, PartTask(task), common_assignee_trigger);
        scheduled = assignee.scheduleMergeMutateTask(merge_mutate_task);
    }

    return scheduled;
}

void StorageSimpleReplicatedMergeTree::finishPartTask(const String & target_part_name, bool success, const String & exception_message, bool must_fetch)
{
    /// If the part is produced, the replica is already registered as having it.
    stopProducingPart(target_part_name);

    {
        std::lock_guard lock(state_mutex);

        auto it = missing_parts.find(target_part_name);
        if (it != missing_parts.end())
        {
            auto & part_state = it->second;
            part_state.is_processing = false;
            part_state.last_try_time = time(nullptr);

            if (success)
            {
                if (getPartIfExists(part_state.info, {DataPartState::Active}))
                {
                    missing_parts.erase(it);
                }
                else if (!hasCommonPart(part_state.info, target_part_name))
                {
                    /// The part was replaced in the common set while the task was running, and the task has obtained something else
                    /// (a source part, for example).
                    forgetReplacedMissingPart(it, readLockParts());
                }
                else
                {
                    /// A source part was fetched, the part can be produced now.
                    part_state.num_tries = 0;
                    part_state.postpone_until_ms = 0;
                    part_state.last_exception.clear();
                    part_state.is_postponed = false;
                }
            }
            else
            {
                ++part_state.num_tries;
                part_state.last_exception = exception_message;
                part_state.is_postponed = false;
                part_state.postpone_until_ms = nowMilliseconds() + std::min(MAX_POSTPONE_MS, MIN_POSTPONE_MS << std::min<size_t>(part_state.num_tries - 1, 16));
                part_state.must_fetch |= must_fetch;
                part_state.last_failure_is_mismatch = must_fetch;
            }
        }

        state_changed.notify_all();
    }

    /// If the task has failed, the synchronization task calculates when to wake up to try again.
    /// If the part is obtained, the state of the mutations on the replica could change.
    if (!shutdown_called)
        sync_task->schedule();
}

bool StorageSimpleReplicatedMergeTree::fetchPart(const String & part_name, const Strings & source_replicas, bool is_part_of_common_set)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::fetchPart");
    auto zookeeper = getZooKeeper();
    assertNotReadonly();

    const auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    if (getActiveContainingPart(part_info))
        return true;

    if (getPartIfExists(part_info, {DataPartState::Outdated, DataPartState::Deleting}))
    {
        /// The part with the same name remains from a previous attempt or it was removed recently. It has to be deleted from disk first.
        LOG_DEBUG(log, "Part {} should be deleted before it can be fetched again", part_name);
        cleanup_task->schedule();
        return false;
    }

    /// Another replica could have written the part to the storage of this replica while the task was waiting for a thread.
    if (is_part_of_common_set && tryUseExistingLocalPart(zookeeper, part_info, part_name))
        return true;

    {
        std::lock_guard lock(state_mutex);
        if (!currently_fetching_parts.insert(part_name).second)
        {
            LOG_DEBUG(log, "Part {} is already being fetched right now", part_name);
            return false;
        }
    }

    SCOPE_EXIT({
        std::lock_guard lock(state_mutex);
        currently_fetching_parts.erase(part_name);
    });

    String expected_header;
    if (is_part_of_common_set)
    {
        String data;
        if (!zookeeper->tryGet(getPartPath(part_info, part_name), data))
            return false;
        expected_header = PartEntry::parse(data).part_header;
    }

    auto table_lock_holder = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
    auto metadata_snapshot_handle = getInMemoryMetadataPtr(getContext(), false);
    StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;

    Stopwatch stopwatch;
    ProfileEventsScope profile_events_scope;
    MutableDataPartPtr part;
    DataPartsVector replaced_parts;

    auto write_part_log = [&](const ExecutionStatus & execution_status)
    {
        writePartLog(
            PartLogElement::DOWNLOAD_PART, execution_status, stopwatch.elapsed(),
            part_name, part, replaced_parts, nullptr,
            profile_events_scope.getSnapshot(), {}, {});
    };

    /// The replicas are tried in random order.
    Strings replicas = source_replicas;
    if (is_part_of_common_set)
        std::shuffle(replicas.begin(), replicas.end(), thread_local_rng);

    auto timeouts = ConnectionTimeouts::getFetchPartHTTPTimeouts(getContext()->getServerSettings(), getContext()->getSettingsRef());
    auto credentials = getContext()->getInterserverCredentials();
    String interserver_scheme = getContext()->getInterserverScheme();

    scope_guard part_directory_lock;
    std::optional<CurrentlySubmergingEmergingTagger> tagger;
    String fetched_from;
    String last_error;

    try
    {
        for (const auto & replica : replicas)
        {
            const String source_replica_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica);

            String address_str;
            if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(source_replica_path, "host"), address_str))
            {
                last_error = fmt::format("The replica {} does not exist", replica);
                continue;
            }

            ReplicatedMergeTreeAddress address(address_str);
            if (interserver_scheme != address.scheme)
                throw Exception(ErrorCodes::INTERSERVER_SCHEME_DOESNT_MATCH,
                    "Interserver schemes are different: '{}' != '{}', can't fetch part from {}", interserver_scheme, address.scheme, address.host);

            try
            {
                auto [fetched_part, lock] = fetcher.fetchSelectedPart(
                    metadata_snapshot,
                    getContext(),
                    part_name,
                    zookeeper_name,
                    source_replica_path,
                    address.host,
                    address.replication_port,
                    timeouts,
                    credentials->getUser(),
                    credentials->getPassword(),
                    interserver_scheme,
                    replicated_fetches_throttler,
                    /*to_detached=*/ false,
                    /*tmp_prefix=*/ "",
                    &tagger,
                    /*try_zero_copy=*/ false);

                part = std::move(fetched_part);
                part_directory_lock = std::move(lock);
                fetched_from = replica;
                break;
            }
            catch (...)
            {
                if (shutdown_called || fetcher.blocker.isCancelled())
                    throw;

                last_error = getCurrentExceptionMessage(false);
                LOG_DEBUG(log, "Cannot fetch part {} from replica {}: {}", part_name, replica, last_error);
            }
        }

        if (!part)
            throw Exception(ErrorCodes::NO_REPLICA_HAS_PART, "Cannot fetch part {} from replicas {}: {}",
                part_name, fmt::join(replicas, ", "), last_error);

        if (!expected_header.empty())
            checkPartHeadersAreEqual(expected_header, getPartHeader(part), part_name);

        /// The range of the part can be removed while the part is being fetched.
        FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_adding_fetched_part);

        /// The part is added to the working set before the replica is registered as having it. The queries that wait for the replicas
        /// (an `INSERT` with a quorum, a query with `alter_sync`) read the registration: when such a query returns,
        /// the replica has the part on its disks under its name, and the queries on the replica see the part.
        /// If the part is removed from the common set while it is being fetched, it can be still needed as a source part
        /// of a part that the replica does not have, so it is checked against the state in memory.
        ///
        /// When the part is in the working set, it is not fetched again if the request to Keeper fails. The request is repeated:
        /// - by `syncWithKeeper`, see `registerReplicaForObtainedParts`;
        /// - after a restart of the server, by `checkPartsOnStart` for a part of the common set
        ///   and by `selectPartTask` for a source part of a merge or a mutation.
        /// The part is remembered before it is added: nothing can fail between these two steps,
        /// and if the part is not added, `registerReplicaForObtainedParts` forgets it.
        {
            std::lock_guard lock(state_mutex);
            parts_to_register.insert(part_name);
        }

        Transaction transaction(*this, NO_TRANSACTION_RAW);
        if (!addPartToWorkingSetIfNeeded(part, transaction, /*check_common_set=*/ is_part_of_common_set, &replaced_parts))
        {
            LOG_DEBUG(log, "Part {} was fetched from replica {}, but it is not needed anymore", part_name, fetched_from);
            std::lock_guard lock(state_mutex);
            parts_to_register.erase(part_name);
            return false;
        }

        fiu_do_on(FailPoints::simple_replicated_merge_tree_keeper_error_after_adding_fetched_part,
        {
            throw Coordination::Exception::fromMessage(Coordination::Error::ZCONNECTIONLOSS,
                "Injected fault: the connection with Keeper is lost after the fetched part was added to the working set");
        });

        /// At this moment the replica has the part, and nobody knows about it: if the replicas that are registered as having the part
        /// are removed, the part is removed from the common set as lost, see `removeLostInsertedPart`.
        FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_registering_fetched_part);

        /// The header is checked once more by the registration: the replicas that had the part can be removed while the part
        /// was being fetched, and then another replica can become the first one that has produced the part, with other data
        /// (for example, a merge has written a default that is not deterministic). The part of this replica is not that part:
        /// the request fails, and the part is removed and obtained again, see `registerReplicaForObtainedParts`.
        registerReplicaForObtainedPart(zookeeper, part_info, part_name, getPartHeader(part));

        prewarmCachesForObtainedPart(part);

        write_part_log({});
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::ReplicatedPartFailedFetches);
        write_part_log(ExecutionStatus::fromCurrentException("", true));
        throw;
    }

    ProfileEvents::increment(ProfileEvents::ReplicatedPartFetches);
    ProfileEvents::increment(ProfileEvents::ObsoleteReplicatedParts, replaced_parts.size());

    LOG_DEBUG(log, "Fetched part {} from replica {}", part_name, fetched_from);
    return true;
}

bool StorageSimpleReplicatedMergeTree::addPartToWorkingSetIfNeeded(
    MutableDataPartPtr & part, Transaction & transaction, bool check_common_set, DataPartsVector * replaced_parts, bool is_in_place)
{
    /// The mutex is locked while the part is being added, so the part cannot be added
    /// after the removal of its range was processed, see `processDropMarkers`.
    std::lock_guard state_lock(state_mutex);

    if (isInRemovedRange(part->info))
        return false;

    if (check_common_set && !hasCommonPart(part->info, part->name))
    {
        /// The part could be replaced in the common set while it was being obtained. If it is replaced by a part
        /// that this replica does not have yet (by the result of a merge or a mutation), the part is still useful:
        /// it is a source part, and it will be replaced on this replica when the result is obtained.
        String containing_part = getContainingCommonPart(part->info);
        if (containing_part.empty() || isDropMarker(MergeTreePartInfo::fromPartName(containing_part, format_version)))
            return false;
    }

    auto parts_lock = lockParts();

    /// The limits on the size of the table are not checked: the part is already accepted to the common set of parts.
    if (is_in_place)
    {
        /// Nothing is renamed. The transaction is committed right after that, so it does not remove the part.
        if (!addTempPart(part, transaction, parts_lock, /*out_covered_parts=*/ nullptr))
            return false;
    }
    else if (!renameTempPartAndReplaceUnlocked(part, transaction, parts_lock, /*rename_in_transaction=*/ false, /*check_table_size_limits=*/ false))
    {
        return false;
    }

    auto covered_parts = transaction.commit(parts_lock);
    if (replaced_parts)
        *replaced_parts = std::move(covered_parts);

    return true;
}

bool StorageSimpleReplicatedMergeTree::tryUseExistingLocalPart(
    const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & part_info, const String & part_name)
{
    static constexpr std::initializer_list<DataPartState> all_states
        = {DataPartState::PreActive, DataPartState::Active, DataPartState::Outdated, DataPartState::Deleting, DataPartState::DeleteOnDestroy};

    /// A directory of a part that this replica knows in some state is not what we are looking for:
    /// for example, it is an old part that the replica is going to delete.
    if (getPartIfExists(part_info, all_states))
        return false;

    const String part_path = pathToGenericString(fs::path(relative_data_path) / part_name);

    DiskPtr part_disk;
    for (const auto & disk : getStoragePolicy()->getDisks())
    {
        if (disk->isBroken())
            continue;

        if (disk->isReadOnly())
            disk->refresh(READ_ONLY_DISK_REFRESH_PERIOD_MS);

        if (disk->existsDirectory(part_path))
        {
            part_disk = disk;
            break;
        }
    }

    if (!part_disk)
        return false;

    /// The part must not be obtained by a query or by another task of this replica at the same time.
    {
        std::lock_guard lock(state_mutex);
        if (mayBeBeingCommitted(part_name) || !currently_fetching_parts.insert(part_name).second)
            return false;
    }

    SCOPE_EXIT({
        std::lock_guard lock(state_mutex);
        currently_fetching_parts.erase(part_name);
    });

    if (getPartIfExists(part_info, all_states))
        return false;

    LOG_DEBUG(log, "The part {} of the common set of parts already exists on disk {}: "
        "another replica has written it to the same storage. The part will be loaded from it", part_name, part_disk->getName());

    MutableDataPartPtr part;
    try
    {
        auto volume = std::make_shared<SingleDiskVolume>("volume_" + part_name, part_disk, 0);
        part = getDataPartBuilder(part_name, volume, part_name, getReadSettings(), PartDirIntent::OpenExisting)
            .withPartInfo(part_info)
            .withPartFormatFromDisk()
            .build();

        part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ !part_disk->isReadOnly());
        part->modification_time = part_disk->getLastModified(part_path).epochTime();
        part->version->loadAndUpdateMetadata();
    }
    catch (...)
    {
        /// For example, another replica is writing or removing the directory right now. The replica will look at it again.
        LOG_INFO(log, "Cannot load the part {} that exists on disk {}: {}", part_name, part_disk->getName(), getCurrentExceptionMessage(false));
        return false;
    }

    /// The part is compared with the checksums of the common set of parts. The entry is not changed here:
    /// the replica is registered as having the part only after the part is added to the working set, as in `fetchPart`.
    /// The queries that wait for the replicas (an `INSERT` with a quorum, a query with `alter_sync`) read the registration,
    /// and when such a query returns, the queries on the replica must see the part.
    {
        PartEntryInKeeper current;
        if (!tryReadPartEntry(zookeeper, getPartPath(part_info, part_name), current))
            return false;

        auto & entry = current.entry;
        if (entry.type == PartEntry::Type::Drop)
            return false;

        try
        {
            checkPartHeaderInEntry(zookeeper, entry, getPartHeader(part), part_name);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::CHECKSUM_DOESNT_MATCH)
                throw;

            LOG_WARNING(log, "The part {} on disk {} differs from the part of the common set of parts, it will not be used: {}",
                part_name, part_disk->getName(), e.message());
            return false;
        }

        /// Nobody has produced the part yet: for example, the replica that has written it to the storage has not registered itself
        /// as having it. The checksums to compare with are not known, so the replica will look at the part again later.
        if (!entry.isProduced())
        {
            LOG_DEBUG(log, "The part {} exists on disk {}, but no replica is registered as having it yet. It will be looked at again later",
                part_name, part_disk->getName());
            return false;
        }
    }

    /// The part is remembered before it is added: if the registration below fails, it is repeated by `syncWithKeeper`,
    /// see `registerReplicaForObtainedParts`, and if the part is not added, `registerReplicaForObtainedParts` forgets it.
    {
        std::lock_guard lock(state_mutex);
        parts_to_register.insert(part_name);
    }

    Transaction transaction(*this, NO_TRANSACTION_RAW);
    if (!addPartToWorkingSetIfNeeded(part, transaction, /*check_common_set=*/ true, /*replaced_parts=*/ nullptr, /*is_in_place=*/ true))
    {
        std::lock_guard lock(state_mutex);
        parts_to_register.erase(part_name);
        return false;
    }

    /// The header is checked once more by the registration, as in `fetchPart`: the entry can be changed after the comparison above.
    registerReplicaForObtainedPart(zookeeper, part_info, part_name, getPartHeader(part));

    prewarmCachesForObtainedPart(part);

    LOG_INFO(log, "Loaded the part {} from disk {}: it was written by another replica to the same storage", part_name, part_disk->getName());
    return true;
}

void StorageSimpleReplicatedMergeTree::checkSettingsAreSupported(const MergeTreeSettings & settings) const
{
    if (settings[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Zero-copy replication is not supported for {}", getEngineName());

    if (settings[MergeTreeSetting::table_readonly])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The `table_readonly` setting is not supported for {}", getEngineName());

    /// The set of parts of a replica follows the common set of parts in Keeper instead of the list of directories on disk.
    if (settings[MergeTreeSetting::refresh_parts_interval].totalSeconds() != 0)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The `refresh_parts_interval` setting is not supported for {}", getEngineName());

    /// The same as for `ReplicatedMergeTree`: the replicas are coordinated by Keeper.
    if (settings[MergeTreeSetting::leader_election])
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `leader_election` setting is only supported on the `MergeTree` engine. "
            "`{}` already uses Keeper for the coordination of the replicas.", getEngineName());
}

void StorageSimpleReplicatedMergeTree::prewarmCachesForObtainedPart(const DataPartPtr & part) const
{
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
}

bool StorageSimpleReplicatedMergeTree::commitMergedOrMutatedPart(MutableDataPartPtr & part, const String & part_name, Transaction & transaction)
{
    auto zookeeper = getZooKeeper();
    assertNotReadonly();

    const String header = getPartHeader(part);

    /// If another replica has already produced the part, the results are compared while the part of this replica is temporary:
    /// if they differ, an exception is thrown, the temporary part is removed, and the part is fetched from that replica.
    {
        PartEntryInKeeper current;
        if (!tryReadPartEntry(zookeeper, getPartPath(part->info, part_name), current))
            return false;

        /// The changes of the entry are not written here: it is done by the registration below.
        if (current.entry.type != PartEntry::Type::Drop)
            checkPartHeaderInEntry(zookeeper, current.entry, header, part_name);
    }

    /// The part is moved to its place on the disk before the replica is registered as having it, and after that only the state
    /// in memory is changed to make the part visible for the queries. The queries that wait for the replicas read the registration
    /// (`alter_sync`): when such a query returns, the replica has the part on its disks under its name,
    /// and the queries on the replica see the part, apart from the moment that the change of the state in memory takes.
    if (!renamePartToItsPlace(part, transaction))
        return false;

    /// A replica that is registered for a part has the part, see `registerReplicaForPart`. So when the request
    /// that registers the replica is sent, the part is made visible, also if the task fails after that: the request can fail
    /// with an unknown result. The part is not removed in this case: the request that removes the registration could fail as well,
    /// and the registration is counted by the queries that wait for the replicas and inherited by the results of further merges.
    /// The request that registers the replica is repeated then, see `parts_to_register`.
    /// The part is not made visible only if its range is removed: the nodes of the parts inside a removed range
    /// were removed along with the creation of its marker, so the replica is not registered. It is checked nevertheless.
    bool may_be_registered = false;
    bool is_committed = false;
    SCOPE_EXIT_MEMORY_SAFE({
        if (may_be_registered && !is_committed)
        {
            is_committed = commitRenamedPart(part, transaction);
            if (is_committed)
                registerReplicaForPartLater(part_name);
            else
                unregisterReplicaForPart(zookeeper, part->info, part_name);
        }
    });

    /// The first replica that has produced the part writes its checksums, and the other replicas compare their results with it.
    /// The results are compared once again: another replica could produce the part in the meantime.
    /// If the part is not registered, the transaction is rolled back by the caller, and the part is removed.
    if (!registerReplicaForPart(zookeeper, part->info, part_name, header, &may_be_registered))
        return false;

    /// The other replicas can see that this replica has the part, while the part is not in its working set yet.
    FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_adding_merged_part);

    /// The part is in the common set of parts, as the replica has just registered itself for it. The state in memory
    /// is not checked, because it can be obsolete. If the part is removed from the common set right now,
    /// it will be removed from the replica when the replica finds it out.
    is_committed = commitRenamedPart(part, transaction);
    if (!is_committed)
    {
        /// The range of the part is removed. An error of this request is an error of the task.
        may_be_registered = false;
        unregisterReplicaForPart(zookeeper, part->info, part_name);
        return false;
    }

    return true;
}

bool StorageSimpleReplicatedMergeTree::renamePartToItsPlace(MutableDataPartPtr & part, Transaction & transaction)
{
    {
        std::lock_guard state_lock(state_mutex);
        if (isInRemovedRange(part->info))
            return false;
    }

    /// The limits on the size of the table are not checked: the part is already accepted to the common set of parts.
    auto parts_lock = lockParts();
    return renameTempPartAndReplaceUnlocked(part, transaction, parts_lock, /*rename_in_transaction=*/ false, /*check_table_size_limits=*/ false);
}

void StorageSimpleReplicatedMergeTree::waitForPartBeingAdded(const String & part_name, bool until_in_working_set)
{
    /// While a query of this replica is adding parts whose names are not known yet, the part can be one of them.
    constexpr auto max_wait = std::chrono::seconds(10);

    std::unique_lock lock(state_mutex);
    state_changed.wait_for(lock, max_wait, [&]
    {
        if (shutdown_called)
            return true;
        if (until_in_working_set)
        {
            if (getPartIfExists(part_name, {DataPartState::Active, DataPartState::Outdated}))
                return true;

            /// The part is being added by an `INSERT`, or by a merge, a mutation or a query that stores a duplicate:
            /// these register the replica for the part while the part is in the `PreActive` state, see `commitMergedOrMutatedPart`.
            return !mayBeBeingCommitted(part_name) && !getPartIfExists(part_name, {DataPartState::PreActive});
        }
        return commits_with_unknown_part_names == 0 && !parts_being_moved_to_their_places.contains(part_name);
    });
}

bool StorageSimpleReplicatedMergeTree::hasPartWithBlockNumbersOf(const MergeTreePartInfo & info, DataPartsLock & parts_lock) const
{
    static const DataPartStates all_states{
        DataPartState::PreActive, DataPartState::Active, DataPartState::Outdated, DataPartState::Deleting, DataPartState::DeleteOnDestroy};

    if (getPartIfExistsUnlocked(info, all_states, parts_lock))
        return true;

    const auto hierarchy = getPartHierarchy(info, DataPartState::Active, parts_lock);
    return hierarchy.duplicate_part || !hierarchy.covering_parts.empty() || !hierarchy.covered_parts.empty() || !hierarchy.intersected_parts.empty();
}

StorageSimpleReplicatedMergeTree::TemporaryPartState::TemporaryPartState(const MutableDataPartPtr & part)
    : name(part->name)
    , info(part->info)
    , directory(part->getDataPartStorage().getPartDirectory())
    , is_temp(part->is_temp)
{
}

void StorageSimpleReplicatedMergeTree::returnPartToTemporaryState(
    MutableDataPartPtr & part, Transaction & transaction, const TemporaryPartState & temporary_state)
{
    /// The directory is renamed back first, while the part is in the working set and its name cannot be chosen by another query.
    /// It was not renamed if the part was not added to the transaction, or if the renaming has failed.
    if (part->getDataPartStorage().getPartDirectory() != temporary_state.directory)
        part->renameTo(temporary_state.directory, /*remove_new_dir_if_exists=*/ false);

    /// The transaction is empty if the part was not added to it.
    transaction.rollbackPartsToTemporaryState();
    part->is_temp = temporary_state.is_temp;
    part->info = temporary_state.info;
    part->setName(temporary_state.name);
}

bool StorageSimpleReplicatedMergeTree::commitRenamedPart(const DataPartPtr & part, Transaction & transaction)
{
    {
        /// The replica is registered for the part, so the part has to be made visible:
        /// the task does not fail here because of a memory limit, as an `INSERT` does not, see `commitNewParts`.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

        /// The mutex is locked while the part is being made visible, so it cannot happen
        /// after the removal of its range was processed, see `processDropMarkers`.
        std::lock_guard state_lock(state_mutex);

        if (!isInRemovedRange(part->info))
        {
            {
                auto parts_lock = lockParts();
                transaction.commit(parts_lock);
            }
            /// For `waitForPartBeingAdded`.
            state_changed.notify_all();
            return true;
        }
    }

    transaction.rollback();
    {
        std::lock_guard state_lock(state_mutex);
        state_changed.notify_all();
    }
    return false;
}

bool StorageSimpleReplicatedMergeTree::waitForReplicaToSync(
    SyncReplicaMode sync_mode, const std::unordered_set<String> & source_replicas, UInt64 timeout_milliseconds, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::waitForReplicaToSync");
    assertNotReadonly();
    auto zookeeper = getZooKeeper();

    if (!source_replicas.empty())
    {
        const Strings existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
        for (const auto & source_replica : source_replicas)
        {
            if (std::ranges::find(existing_replicas, source_replica) == existing_replicas.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "SYSTEM SYNC REPLICA FROM '{}' failed: replica does not exist. Available replicas at '{}/replicas': {}",
                    source_replica, zookeeper_path, fmt::join(existing_replicas, ", "));
        }
    }

    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->everything = true;
    }

    syncWithKeeper(zookeeper);

    if (sync_mode == SyncReplicaMode::PULL)
        return true;

    /// In the lightweight mode, a part is not waited for if the replica has its source parts:
    /// the replica has the rows of the part, and the merge or the mutation is done in background.
    /// It is known after the first attempt to obtain the part.
    const bool lightweight = sync_mode == SyncReplicaMode::LIGHTWEIGHT;

    /// Wait for the data of the parts that are in the common set right now.
    /// The parts can be replaced by other parts while we are waiting, so we wait for all parts that intersect them.
    std::vector<MergeTreePartInfo> parts_to_wait;
    Strings paths_of_parts_to_wait;
    {
        std::lock_guard lock(state_mutex);
        for (const auto & [part_name, missing_part] : missing_parts)
        {
            parts_to_wait.push_back(missing_part.info);
            paths_of_parts_to_wait.push_back(getPartPath(missing_part.info, part_name));
        }
    }

    Stopwatch watch;

    if (!source_replicas.empty() && !parts_to_wait.empty())
    {
        /// Wait only for the parts whose data the specified replicas have.
        /// A part that is not in the common set anymore was replaced by a merge or a mutation (or removed): then the parts
        /// that have replaced it are checked instead. The entry of such a part lists the replicas that have some rows
        /// of its source parts, so the parts that the specified replicas have never had are not waited for.
        std::vector<MergeTreePartInfo> parts_of_source_replicas;
        std::vector<MergeTreePartInfo> parts_to_check = std::move(parts_to_wait);
        Strings paths_of_parts_to_check = std::move(paths_of_parts_to_wait);

        while (!parts_to_check.empty())
        {
            const auto entries = tryReadPartEntries(zookeeper, paths_of_parts_to_check);

            std::vector<MergeTreePartInfo> replaced_parts;
            for (size_t i = 0; i < parts_to_check.size(); ++i)
            {
                if (!entries[i])
                {
                    replaced_parts.push_back(parts_to_check[i]);
                    continue;
                }

                /// A replica that has only some rows of the part counts: these rows may be on no other replica.
                const Strings replicas_with_data = entries[i]->entry.getReplicasWithSomeData();
                if (std::ranges::any_of(replicas_with_data, [&](const String & replica) { return source_replicas.contains(replica); }))
                    parts_of_source_replicas.push_back(parts_to_check[i]);
            }

            parts_to_check.clear();
            paths_of_parts_to_check.clear();

            if (replaced_parts.empty())
                break;

            checkCanContinueWaiting(query_context);
            if (watch.elapsedMilliseconds() >= timeout_milliseconds)
                return false;

            /// Find out which parts have replaced them.
            {
                std::lock_guard lock(changes_in_keeper->mutex);
                for (const auto & info : replaced_parts)
                    changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
            }
            syncWithKeeper(zookeeper);

            std::lock_guard lock(state_mutex);
            for (const auto & [part_name, missing_part] : missing_parts)
            {
                bool intersects = std::ranges::any_of(replaced_parts, [&](const auto & info) { return !missing_part.info.isDisjoint(info); });
                if (intersects)
                {
                    parts_to_check.push_back(missing_part.info);
                    paths_of_parts_to_check.push_back(getPartPath(missing_part.info, part_name));
                }
            }
        }

        parts_to_wait = std::move(parts_of_source_replicas);
    }

    if (parts_to_wait.empty())
        return true;

    /// The query asks to obtain the parts now: do not wait for the next attempt after the previous failures.
    retryPostponedPartsNow();

    auto is_synced = [&]
    {
        for (const auto & [part_name, missing_part] : missing_parts)
        {
            if (lightweight && missing_part.has_source_parts)
                continue;

            for (const auto & info : parts_to_wait)
                if (!missing_part.info.isDisjoint(info))
                    return false;
        }
        return true;
    };

    std::unique_lock lock(state_mutex);
    while (!is_synced())
    {
        checkCanContinueWaiting(query_context);

        if (watch.elapsedMilliseconds() >= timeout_milliseconds)
            return false;

        state_changed.wait_for(lock, std::chrono::milliseconds(200));
    }

    return true;
}


void StorageSimpleReplicatedMergeTree::getStatus(ReplicatedStatus & res, bool with_zk_fields)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::getStatus");
    auto zookeeper = tryGetZooKeeper();

    /// Every replica that can write assigns merges and mutations, unless it is forbidden by the setting.
    /// A replica on read-only disks has a session with Keeper and follows the common set of parts, but it does not accept writes
    /// and does not assign merges and mutations (see `isTableReadOnly`), so it is shown as read-only, and it cannot be a leader.
    const bool is_static_storage = isStaticStorage();
    res.can_become_leader = !is_static_storage && (*getSettings())[MergeTreeSetting::replicated_can_become_leader];
    res.is_readonly = is_readonly || is_static_storage;
    res.is_leader = !res.is_readonly && res.can_become_leader;
    res.is_session_expired = !zookeeper || zookeeper->expired();
    res.readonly_start_time = readonly_start_time.load(std::memory_order_relaxed);

    {
        std::lock_guard lock(state_mutex);

        auto & queue = res.queue;
        queue.queue_size = static_cast<UInt32>(missing_parts.size());
        queue.future_parts = queue.queue_size;
        queue.last_queue_update = static_cast<UInt32>(last_sync_time);

        auto account = [](const String & part_name, UInt32 time, UInt32 & count, UInt32 & oldest_time, String & oldest_part)
        {
            ++count;
            if (!oldest_time || time < oldest_time)
            {
                oldest_time = time;
                oldest_part = part_name;
            }
        };

        for (const auto & [part_name, missing_part] : missing_parts)
        {
            const auto time = static_cast<UInt32>(missing_part.first_seen_time);
            if (!queue.queue_oldest_time || time < queue.queue_oldest_time)
                queue.queue_oldest_time = time;

            if (missing_part.type == PartEntry::Type::Merge)
                account(part_name, time, queue.merges_in_queue, queue.merges_oldest_time, queue.oldest_part_to_merge_to);
            else if (missing_part.type == PartEntry::Type::Mutate)
                account(part_name, time, queue.part_mutations_in_queue, queue.part_mutations_oldest_time, queue.oldest_part_to_mutate_to);
            else
                account(part_name, time, queue.inserts_in_queue, queue.inserts_oldest_time, queue.oldest_part_to_get);
        }

        res.last_queue_update_exception = last_sync_exception;
    }

    res.absolute_delay = getAbsoluteDelay();
    res.parts_to_check = 0;
    res.zookeeper_info = zookeeper_info;
    res.replica_path = replica_path;
    auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
    res.columns_version = current_metadata->getMetadataVersion();

    /// There is no replication log.
    res.log_max_index = 0;
    res.log_pointer = 0;
    res.total_replicas = 0;
    res.active_replicas = 0;
    res.lost_part_count = 0;

    if (with_zk_fields && !res.is_session_expired)
    {
        try
        {
            const Strings all_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

            std::vector<String> paths;
            paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "lost_part_count"));
            for (const auto & replica : all_replicas)
                paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active"));

            auto get_result = zookeeper->tryGet(paths);

            /// The parts that were removed from the common set of parts because no replica had them, see `removeLostInsertedPart`.
            /// The node does not exist if the table is being removed from Keeper.
            if (get_result[0].error == Coordination::Error::ZOK)
                res.lost_part_count = parse<UInt64>(get_result[0].data);

            res.total_replicas = static_cast<UInt32>(all_replicas.size());
            for (size_t i = 0; i < all_replicas.size(); ++i)
            {
                const bool is_replica_active = get_result[i + 1].error != Coordination::Error::ZNONODE;
                res.active_replicas += static_cast<UInt32>(is_replica_active);
                res.replica_is_active.emplace(all_replicas[i], is_replica_active);
            }
        }
        catch (const Coordination::Exception &)
        {
            res.zookeeper_exception = getCurrentExceptionMessage(false);
        }
    }
}

time_t StorageSimpleReplicatedMergeTree::getAbsoluteDelay() const
{
    const time_t now = time(nullptr);

    time_t oldest_time = 0;
    time_t last_successful_sync_time = 0;
    bool last_sync_has_failed = false;
    {
        std::lock_guard lock(state_mutex);
        oldest_time = getDelayStartTime();
        last_successful_sync_time = last_sync_time;
        last_sync_has_failed = !last_sync_exception.empty();
    }

    /// The replica finds out about the new parts from Keeper. If it cannot do it (it has no session with Keeper,
    /// or its last synchronization has failed), it does not know what it is missing: the parts that were added
    /// since its last successful synchronization are not in `missing_parts`. So the replica can be as stale
    /// as the time since that synchronization. A replica on read-only disks is not meant here: it has a session.
    bool cannot_sync = is_readonly || last_sync_has_failed;
    if (!cannot_sync)
    {
        auto zookeeper = tryGetZooKeeper();
        cannot_sync = !zookeeper || zookeeper->expired();
    }

    if (cannot_sync)
    {
        /// The replica has not synchronized even once (for example, there was no Keeper when the server started):
        /// nothing is known about the state of the table, and the delay is effectively infinite, as in `ReplicatedMergeTree`.
        if (!last_successful_sync_time)
            return now;

        if (!oldest_time || last_successful_sync_time < oldest_time)
            oldest_time = last_successful_sync_time;
    }

    if (!oldest_time)
        return 0;

    return now > oldest_time ? now - oldest_time : 0;
}

time_t StorageSimpleReplicatedMergeTree::getDelayStartTime() const
{
    time_t oldest_time = 0;
    for (const auto & [part_name, missing_part] : missing_parts)
    {
        if (missing_part.has_source_parts)
            continue;

        if (!oldest_time || missing_part.rows_missing_since < oldest_time)
            oldest_time = missing_part.rows_missing_since;
    }

    return oldest_time;
}

void StorageSimpleReplicatedMergeTree::reportDelayStartTime(const zkutil::ZooKeeperPtr & zookeeper)
{
    time_t delay_start_time = 0;
    {
        std::lock_guard lock(state_mutex);
        delay_start_time = getDelayStartTime();
    }

    const time_t now = time(nullptr);
    const time_t min_delay_to_report = static_cast<time_t>((*getSettings())[MergeTreeSetting::min_relative_delay_to_measure]);
    if (delay_start_time && (now < delay_start_time || now - delay_start_time < min_delay_to_report))
        delay_start_time = 0;

    const String path = zkutil::joinZooKeeperPath(replica_path, "delay_start_time");

    /// The replica could report a delay before the server was restarted.
    if (!reported_delay_start_time)
    {
        String value;
        reported_delay_start_time = zookeeper->tryGet(path, value) && !value.empty() ? static_cast<time_t>(parse<Int64>(value)) : 0;
    }

    if (*reported_delay_start_time == delay_start_time)
        return;

    zookeeper->createOrUpdate(path, toString(delay_start_time), zkutil::CreateMode::Persistent);
    reported_delay_start_time = delay_start_time;
}

void StorageSimpleReplicatedMergeTree::getReplicaDelays(time_t & out_absolute_delay, time_t & out_relative_delay) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::getReplicaDelays");
    assertNotReadonly();

    out_absolute_delay = getAbsoluteDelay();
    out_relative_delay = 0;

    if (out_absolute_delay < static_cast<time_t>((*getSettings())[MergeTreeSetting::min_relative_delay_to_measure]))
        return;

    auto zookeeper = getZooKeeper();
    const String replicas_path = zkutil::joinZooKeeperPath(zookeeper_path, "replicas");

    /// The table can be dropped at this moment: its nodes are removed after the replica has become read-only.
    Strings replicas;
    auto code = zookeeper->tryGetChildren(replicas_path, replicas);
    if (code == Coordination::Error::ZNONODE)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is removed from Keeper (replica path: {})", replica_path);
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, replicas_path);

    std::vector<String> is_active_paths;
    std::vector<String> delay_start_time_paths;
    for (const auto & replica : replicas)
    {
        if (replica == replica_name)
            continue;

        is_active_paths.push_back(zkutil::joinZooKeeperPath(replicas_path, replica, "is_active"));
        delay_start_time_paths.push_back(zkutil::joinZooKeeperPath(replicas_path, replica, "delay_start_time"));
    }

    if (is_active_paths.empty())
        return;

    auto is_active_responses = zookeeper->exists(is_active_paths);
    auto delay_start_time_responses = zookeeper->tryGet(delay_start_time_paths);

    const time_t now = time(nullptr);
    std::optional<time_t> min_delay_of_other_replicas;

    for (size_t i = 0; i < is_active_paths.size(); ++i)
    {
        /// A replica that is not working is not what this replica is compared with.
        if (is_active_responses[i].error != Coordination::Error::ZOK)
            continue;

        /// A replica that has not reported a delay has the rows of all parts, or its delay is small.
        time_t delay = 0;
        const auto & response = delay_start_time_responses[i];
        if (response.error == Coordination::Error::ZOK && !response.data.empty())
        {
            const time_t delay_start_time = static_cast<time_t>(parse<Int64>(response.data));
            if (delay_start_time && delay_start_time < now)
                delay = now - delay_start_time;
        }

        if (!min_delay_of_other_replicas || delay < *min_delay_of_other_replicas)
            min_delay_of_other_replicas = delay;
    }

    /// There is no active replica to compare with.
    if (!min_delay_of_other_replicas)
        return;

    if (out_absolute_delay > *min_delay_of_other_replicas)
        out_relative_delay = out_absolute_delay - *min_delay_of_other_replicas;
}

IStorage::DataValidationTasksPtr StorageSimpleReplicatedMergeTree::getCheckTaskList(
    const CheckTaskFilter & check_task_filter, ContextPtr query_context)
{
    DataPartsVector data_parts;
    if (const auto * partition = std::get_if<ASTPtr>(&check_task_filter))
    {
        const String partition_id = getPartitionIDFromQuery(*partition, query_context);
        data_parts = getVisibleDataPartsVectorInPartition(query_context, partition_id);
    }
    else if (const auto * part_name = std::get_if<String>(&check_task_filter))
    {
        auto part = getPartIfExists(*part_name, {DataPartState::Active, DataPartState::Outdated});
        if (!part)
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No such data part '{}' to check in table '{}'",
                *part_name, getStorageID().getFullTableName());
        data_parts.emplace_back(std::move(part));
    }
    else
    {
        data_parts = getVisibleDataPartsVector(query_context);
    }

    return std::make_unique<DataValidationTasks>(std::move(data_parts), query_context);
}

std::optional<CheckResult> StorageSimpleReplicatedMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto * data_validation_tasks = assert_cast<DataValidationTasks *>(check_task_list.get());

    auto part = data_validation_tasks->next();
    if (!part)
        return {};

    try
    {
        bool noop = false;
        checkDataPart(part, /*require_checksums=*/ true, noop, /*is_cancelled=*/ [] { return false; }, /*throw_on_broken_projection=*/ true);
        CheckResult result(part->name, true, "");
        const auto & local_context = data_validation_tasks->context;
        if (local_context->getSettingsRef()[Setting::check_query_verify_projection_deleted_rows]
            && part->getState() == MergeTreeDataPartState::Active)
            result = addProjectionContentsCheck(part, local_context, std::move(result));
        return result;
    }
    catch (...)
    {
        if (isRetryableException(std::current_exception()))
            throw;

        tryLogCurrentException(log, fmt::format("The part {} is broken", part->name));
        return CheckResult(part->name, false, getCurrentExceptionMessage(false));
    }
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Reading and writing
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    /// It is not recorded in Keeper which parts were inserted with a quorum, so a replica cannot tell
    /// which of its parts are on the quorum of replicas, and which parts of the quorum it does not have.
    /// The setting is not ignored: the query would return the data that the setting must hide.
    if (local_context->getSettingsRef()[Setting::select_sequential_consistency])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The setting `select_sequential_consistency` is not supported by the table engine {}", getName());

    /// The reading step for parallel replicas is built in the Planner, so don't do it here.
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

CursorPromotersMap StorageSimpleReplicatedMergeTree::buildPromoters()
{
    const auto data_parts = getDataPartsVectorForInternalUsage();
    std::map<String, PartBlockNumberRanges> partition_ranges;

    for (const auto & part : data_parts)
        partition_ranges[part->info.getPartitionId()].addPart(part->info.min_block, part->info.max_block);

    return constructPromoters(/*committing_block_numbers=*/{}, std::move(partition_ranges));
}

std::optional<UInt64> StorageSimpleReplicatedMergeTree::totalRows(ContextPtr query_context) const
{
    if (query_context->getCurrentTransaction())
        return {};

    /// The number of rows is not known, so a query is not answered without reading the table, and `read` throws an exception.
    if (query_context->getSettingsRef()[Setting::select_sequential_consistency])
        return {};

    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->rows_count;
    return res;
}

std::optional<UInt64> StorageSimpleReplicatedMergeTree::totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr query_context) const
{
    if (query_context->getCurrentTransaction())
        return {};

    /// See `totalRows`.
    if (query_context->getSettingsRef()[Setting::select_sequential_consistency])
        return {};

    auto parts = getDataPartsVectorForInternalUsage();
    return totalRowsByPartitionPredicateImpl(filter_actions_dag, query_context, RangesInDataParts(parts));
}

std::optional<UInt64> StorageSimpleReplicatedMergeTree::totalBytes(ContextPtr) const
{
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesOnDisk();
    return res;
}

std::optional<UInt64> StorageSimpleReplicatedMergeTree::totalBytesUncompressed(const Settings &) const
{
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesUncompressedOnDisk();
    return res;
}

SinkToStoragePtr StorageSimpleReplicatedMergeTree::write(
    const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    if (local_context->getCurrentTransaction())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} (table {}) does not support transactions", getName(), getStorageID().getNameForLogs());

    assertCanWrite();

    stopDelayingMergesAfterStartup();

    /// Whether the blocks of this INSERT are deduplicated is told by the deduplication info of the chunks,
    /// see `isDeduplicationEnabledForInsert`.
    const auto & query_settings = local_context->getSettingsRef();
    bool deduplicate = (*getSettings())[MergeTreeSetting::replicated_deduplication_window] != 0;

    return std::make_shared<SimpleReplicatedMergeTreeSink>(
        *this, metadata_snapshot, query_settings[Setting::max_partitions_per_insert_block], deduplicate, local_context);
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Other
/// ---------------------------------------------------------------------------------------------------------------------

ActionLock StorageSimpleReplicatedMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();

    if (action_type == ActionLocks::PartsTTLMerge)
        return merger_mutator.ttl_merges_blocker.cancel();

    if (action_type == ActionLocks::PartsFetch)
        return fetcher.blocker.cancel();

    if (action_type == ActionLocks::PartsSend)
    {
        auto endpoint = std::atomic_load(&data_parts_exchange_endpoint);
        return endpoint ? endpoint->blocker.cancel() : ActionLock();
    }

    if (action_type == ActionLocks::ReplicationQueue)
        return replication_blocker.cancel();

    if (action_type == ActionLocks::PartsMove)
        return parts_mover.moves_blocker.cancel();

    return {};
}

void StorageSimpleReplicatedMergeTree::retryPostponedPartsNow()
{
    {
        std::lock_guard lock(state_mutex);
        for (auto & [part_name, missing_part] : missing_parts)
            missing_part.postpone_until_ms = 0;
    }
    background_operations_assignee.trigger();
}

void StorageSimpleReplicatedMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    /// The parts that were postponed because the operations were stopped can be obtained now.
    if (action_type == ActionLocks::PartsMerge || action_type == ActionLocks::PartsTTLMerge
        || action_type == ActionLocks::PartsFetch || action_type == ActionLocks::PartsSend
        || action_type == ActionLocks::ReplicationQueue)
        retryPostponedPartsNow();
    else if (action_type == ActionLocks::PartsMove)
        background_moves_assignee.trigger();
}

bool StorageSimpleReplicatedMergeTree::partIsAssignedToBackgroundOperation(const DataPartPtr & part) const
{
    /// A part that is not in the common set of parts is a source part of a merge or a mutation that is not finished on this replica.
    std::lock_guard lock(state_mutex);
    return !hasCommonPart(part->info, part->name);
}

void StorageSimpleReplicatedMergeTree::startBackgroundMovesIfNeeded()
{
    if (shutdown_called)
        return;

    if (areBackgroundMovesNeeded())
    {
        background_moves_assignee.start();
        if (shutdown_called)
            background_moves_assignee.finish();
    }
}

std::unique_ptr<MergeTreeSettings> StorageSimpleReplicatedMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getReplicatedMergeTreeSettings());
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Cleanup
/// ---------------------------------------------------------------------------------------------------------------------

void StorageSimpleReplicatedMergeTree::cleanupTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::cleanupTask");
    if (is_readonly || shutdown_called)
        return;

    try
    {
        clearOldPartsFromFilesystem();

        /// A replica on static storage does not modify the shared state in Keeper: the expiration of the shared
        /// deduplication blocks, mutations and drop markers is decided only by the writable replicas,
        /// so a read-only follower with different settings cannot shorten the deduplication window of the table.
        if (!isStaticStorage())
        {
            clearOldTemporaryDirectories((*getSettings())[MergeTreeSetting::temporary_directories_lifetime].totalSeconds());
            clearEmptyParts();

            auto zookeeper = getZooKeeper();
            clearProcessedDropMarkers(zookeeper);
            clearOldBlocksInKeeper(zookeeper);
            clearOldMutationsInKeeper(zookeeper);
            clearPartsToConfirm(zookeeper);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot do the cleanup");
    }

    const auto settings = getSettings();
    UInt64 delay_ms = (*settings)[MergeTreeSetting::cleanup_delay_period] * 1000;
    if (UInt64 random_add_ms = (*settings)[MergeTreeSetting::cleanup_delay_period_random_add] * 1000)
        delay_ms += thread_local_rng() % random_add_ms;

    cleanup_task->scheduleAfter(std::max<UInt64>(delay_ms, 1000));
}

void StorageSimpleReplicatedMergeTree::clearOldPartsFromFilesystem(bool force)
{
    DataPartsVector parts_to_remove = grabOldParts(force);
    if (parts_to_remove.empty())
        return;

    if (isStaticStorage())
    {
        /// The disks are read-only: the parts are deleted by the replica that writes to the storage, and this replica only forgets them.
        for (const auto & part : parts_to_remove)
            asMutableDeletingPart(part)->clearCaches();
        removePartsFinally(parts_to_remove);
        return;
    }

    clearPartsFromFilesystemAndRollbackIfError(parts_to_remove, "old");

    /// This is needed to close files to avoid they reside on disk after being deleted.
    getContext()->clearMMappedFileCache();
}

void StorageSimpleReplicatedMergeTree::clearProcessedDropMarkers(const zkutil::ZooKeeperPtr & zookeeper)
{
    std::vector<std::pair<MergeTreePartInfo, String>> markers;
    {
        std::lock_guard lock(state_mutex);
        for (const auto & [partition_id, parts] : common_parts)
            for (const auto & [info, part_name] : parts)
                if (isDropMarker(info))
                    markers.emplace_back(info, part_name);
    }

    if (markers.empty())
        return;

    /// A marker can be removed when all replicas of the table have removed the parts in its range.
    Strings replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));

    struct ProcessedMarker
    {
        String part_name;
        String path;
        PartEntryInKeeper entry;
    };

    std::vector<ProcessedMarker> processed_markers;
    std::vector<MergeTreePartInfo> processed_marker_infos;

    for (const auto & [info, part_name] : markers)
    {
        String path = getPartPath(info, part_name);

        PartEntryInKeeper current;
        if (!tryReadPartEntry(zookeeper, path, current))
            continue;

        bool processed_by_all_replicas = std::ranges::all_of(replicas, [&](const String & replica) { return current.entry.hasReplica(replica); });
        if (!processed_by_all_replicas)
            continue;

        processed_markers.push_back(ProcessedMarker{.part_name = part_name, .path = std::move(path), .entry = std::move(current)});
        processed_marker_infos.push_back(info);
    }

    if (processed_markers.empty())
        return;

    /// The blocks of the removed parts must not outlive the markers. The query that has removed the parts removes the blocks
    /// after that, and it can be interrupted in between. While the marker exists, an INSERT of the same data finds out
    /// that the part of such a block is removed, see `isPartRemovedFromCommonSet`. But the parts around a removed range
    /// can be merged when its marker is removed, and the merged part covers the block numbers of the removed parts,
    /// so a remaining block would look like a block of the data that is inside the merged part,
    /// and an INSERT of the same data would be skipped as a duplicate.
    ///
    /// The blocks that refer to the parts inside a removed range cannot appear after the range is removed:
    /// the parts that are added later have greater block numbers. So if there are no such blocks now, there will be none.
    if (!removeBlocksOfRemovedParts(zookeeper, processed_marker_infos))
        return;

    for (const auto & marker : processed_markers)
    {
        Coordination::Requests ops;
        addRemovePartRequests(ops, marker.path, marker.entry);

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
            LOG_DEBUG(log, "Removed the marker of the removed range {}, because it is processed by all replicas", marker.part_name);
    }
}

void StorageSimpleReplicatedMergeTree::clearOldBlocksInKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    const String blocks_path = zkutil::joinZooKeeperPath(zookeeper_path, "blocks");
    const auto settings = getSettings();

    Strings blocks = zookeeper->getChildren(blocks_path);
    if (blocks.empty())
    {
        cached_block_creation_times.clear();
        return;
    }

    /// The creation times of the nodes are cached, so only the new nodes are requested from Keeper.
    NameSet blocks_set(blocks.begin(), blocks.end());
    std::erase_if(cached_block_creation_times, [&](const auto & elem) { return !blocks_set.contains(elem.first); });

    std::vector<String> new_blocks;
    for (const auto & block : blocks)
        if (!cached_block_creation_times.contains(block))
            new_blocks.push_back(block);

    for (size_t batch_begin = 0; batch_begin < new_blocks.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        size_t batch_end = std::min(new_blocks.size(), batch_begin + KEEPER_BATCH_SIZE);

        std::vector<String> paths;
        for (size_t i = batch_begin; i < batch_end; ++i)
            paths.push_back(zkutil::joinZooKeeperPath(blocks_path, new_blocks[i]));

        auto responses = zookeeper->exists(paths);
        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const auto & response = responses[i - batch_begin];
            if (response.error == Coordination::Error::ZOK)
                cached_block_creation_times[new_blocks[i]] = response.stat.ctime;
        }
    }

    const UInt64 window_size = (*settings)[MergeTreeSetting::replicated_deduplication_window];
    const Int64 window_ms = static_cast<Int64>((*settings)[MergeTreeSetting::replicated_deduplication_window_seconds]) * 1000;

    std::vector<std::pair<Int64, String>> blocks_by_time;
    blocks_by_time.reserve(cached_block_creation_times.size());
    for (const auto & [block, creation_time] : cached_block_creation_times)
        blocks_by_time.emplace_back(creation_time, block);

    /// All blocks could be removed while their creation times were being requested.
    if (blocks_by_time.empty())
        return;

    /// The newest blocks go first.
    std::sort(blocks_by_time.begin(), blocks_by_time.end(), std::greater<>());
    const Int64 newest_time = blocks_by_time.front().first;

    Strings blocks_to_remove;
    for (size_t i = 0; i < blocks_by_time.size(); ++i)
    {
        const auto & [creation_time, block] = blocks_by_time[i];
        if (i >= window_size || newest_time - creation_time > window_ms)
            blocks_to_remove.push_back(block);
    }

    /// The node of a block can be removed and created again: its partition was dropped (or the block was removed by the cleanup
    /// of another replica), and the same data was inserted again. If it has happened between two runs of the cleanup,
    /// the cached time is the time of the node that was removed. And it can happen while this cleanup is running.
    /// The new node must stay: its block is one of the newest ones. So a transaction that removes blocks makes sure
    /// that it removes the nodes whose times are known:
    /// - the times of the blocks are requested again, and a block whose time has changed is not removed: it will be chosen
    ///   by one of the next runs of the cleanup. The other blocks that were chosen are still old,
    ///   because a block can only become newer or disappear;
    /// - a block is created only by a transaction that allocates block numbers, so the transaction checks that no block numbers
    ///   were allocated since the times were requested, as `removeBlocksOfRemovedParts` does.
    const String block_number_path = zkutil::joinZooKeeperPath(zookeeper_path, "block_number");
    constexpr size_t max_tries = 10;

    size_t num_removed_blocks = 0;
    size_t num_remaining_blocks = 0;

    for (size_t batch_begin = 0; batch_begin < blocks_to_remove.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        size_t batch_end = std::min(blocks_to_remove.size(), batch_begin + KEEPER_BATCH_SIZE);
        Strings batch(blocks_to_remove.begin() + batch_begin, blocks_to_remove.begin() + batch_end);

        for (size_t try_no = 0; try_no < max_tries && !batch.empty(); ++try_no)
        {
            Coordination::Stat block_number_stat;
            zookeeper->get(block_number_path, &block_number_stat);

            std::vector<String> paths;
            paths.reserve(batch.size());
            for (const auto & block : batch)
                paths.push_back(zkutil::joinZooKeeperPath(blocks_path, block));

            auto responses = zookeeper->exists(paths);

            Coordination::Requests ops;
            ops.emplace_back(zkutil::makeCheckRequest(block_number_path, block_number_stat.version));

            Strings unchanged_blocks;
            for (size_t i = 0; i < batch.size(); ++i)
            {
                auto it = cached_block_creation_times.find(batch[i]);
                chassert(it != cached_block_creation_times.end());

                if (responses[i].error != Coordination::Error::ZOK)
                {
                    cached_block_creation_times.erase(it);
                }
                else if (it->second != responses[i].stat.ctime)
                {
                    it->second = responses[i].stat.ctime;
                }
                else
                {
                    ops.emplace_back(zkutil::makeRemoveRequest(paths[i], -1));
                    unchanged_blocks.push_back(batch[i]);
                }
            }

            batch = std::move(unchanged_blocks);
            if (batch.empty())
                break;

            FailPointInjection::pauseFailPoint(FailPoints::simple_replicated_merge_tree_pause_before_removing_old_blocks);

            Coordination::Responses op_responses;
            auto code = zookeeper->tryMulti(ops, op_responses);

            /// Parts were added to the table, or a block was removed by a query or by the cleanup of another replica in the meantime:
            /// request the times again.
            if (code == Coordination::Error::ZBADVERSION || code == Coordination::Error::ZNONODE)
                continue;

            zkutil::KeeperMultiException::check(code, ops, op_responses);

            for (const auto & block : batch)
                cached_block_creation_times.erase(block);

            num_removed_blocks += batch.size();
            batch.clear();
        }

        num_remaining_blocks += batch.size();
    }

    if (num_removed_blocks)
        LOG_TRACE(log, "Removed {} old blocks for deduplication from Keeper", num_removed_blocks);

    /// They will be removed by the next run of the cleanup.
    if (num_remaining_blocks)
        LOG_DEBUG(log, "{} old blocks for deduplication are not removed from Keeper, because parts are being added to the table at the same time",
            num_remaining_blocks);
}

}
