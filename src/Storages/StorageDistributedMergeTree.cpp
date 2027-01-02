#include <Storages/StorageDistributedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterserverCredentials.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Server/CloudPlacementInfo.h>
#include <Storages/MergeTree/Distributed/DistributedMergeTreeRemoteIO.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/ReplicatedMergeTreeAddress.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/thread_local_rng.h>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <chrono>
#include <filesystem>
#include <random>


namespace fs = std::filesystem;

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsString distributed_availability_zone;
    extern const MergeTreeSettingsUInt64 distributed_availability_zones_per_part;
    extern const MergeTreeSettingsSeconds distributed_inactive_replica_timeout;
    extern const MergeTreeSettingsUInt64 distributed_placement_groups;
    extern const MergeTreeSettingsString distributed_placement_key;
    extern const MergeTreeSettingsUInt64 distributed_replicas_per_part;
    extern const MergeTreeSettingsString distributed_shared_disks;
    extern const MergeTreeSettingsUInt64 distributed_shared_disks_per_part;
    extern const MergeTreeSettingsBool distributed_store_parts;
    extern const MergeTreeSettingsUInt64 distributed_sync_period_per_replica_ms;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INTERSERVER_SCHEME_DOESNT_MATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_REPLICA_HAS_PART;
    extern const int NO_ZOOKEEPER;
    extern const int REPLICA_STATUS_CHANGED;
}

namespace
{

/// The period of the task that removes the local parts that the replica does not have to keep,
/// and the period while there are parts that will be removed soon.
constexpr UInt64 PLACEMENT_TASK_PERIOD_MS = 10 * 1000;
constexpr UInt64 PLACEMENT_TASK_SHORT_PERIOD_MS = 1000;

/// What was decided about the placement of the parts is decided again from time to time: a replica that was chosen
/// for a part can fail to obtain it, and it does not change the set of replicas.
constexpr UInt64 PLACEMENT_REFRESH_PERIOD_MS = 300 * 1000;

/// For how long the entry of a part of another replica is used without reading it from Keeper again.
/// It is much less than the time that a replica keeps a part that it does not need anymore (`old_parts_lifetime`).
constexpr UInt64 REMOTE_ENTRY_CACHE_TIME_MS = 30 * 1000;
/// For how long an opened part of another replica is kept after it was read.
constexpr UInt64 REMOTE_PART_CACHE_TIME_MS = 600 * 1000;

constexpr size_t KEEPER_BATCH_SIZE = 100;

/// The node of a replica with the directory of its table, relative to its disks.
constexpr auto DATA_PATH_NODE = "data_path";

UInt64 nowMilliseconds()
{
    return static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

}


StorageDistributedMergeTree::StorageDistributedMergeTree(
    const TableZnodeInfo & zookeeper_info_,
    LoadingStrictnessLevel mode,
    const StorageID & table_id_,
    const String & relative_data_path_,
    const StorageInMemoryMetadata & metadata_,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> settings_,
    bool need_check_structure)
    : StorageSimpleReplicatedMergeTree(
          zookeeper_info_,
          mode,
          table_id_,
          relative_data_path_,
          metadata_,
          context_,
          date_column_name,
          merging_params_,
          std::move(settings_),
          need_check_structure,
          PartReplicasLayout::InChildNodes)
    , replicas(std::make_shared<const Replicas>())
    , recently_unreachable_replicas(std::make_shared<DistributedMergeTreeUnreachableReplicas>())
{
    /// The names of the parts are made of the common set of parts, without the parts themselves, and a name in the old format
    /// has the dates of the rows of the part.
    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The old syntax of creating a MergeTree table is not supported by the table engine {}", getEngineName());

    /// The value of the setting is checked.
    parseDistributedMergeTreePlacementKey((*getSettings())[MergeTreeSetting::distributed_placement_key].value);

    auto storage_id = getStorageID();
    placement_task = getContext()->getSchedulePool()->createTask(
        storage_id, storage_id.getFullTableName() + " (StorageDistributedMergeTree::placementTask)", [this] { placementTask(); });
    placement_task->deactivate();
}

StorageDistributedMergeTree::~StorageDistributedMergeTree()
{
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::~StorageDistributedMergeTree");

    try
    {
        StorageDistributedMergeTree::shutdown(false);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    /// The background tasks call the methods of this class, so they are stopped before its members are destroyed.
    background_operations_assignee.finish();
    background_moves_assignee.finish();
    background_streaming_assignee.finish();
}

void StorageDistributedMergeTree::startup()
{
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::startup");

    if (shutdown_called)
        return;

    /// The endpoint is added before the replica tells the other replicas that it is working.
    auto endpoint = std::make_shared<DistributedMergeTreeRemoteIOService>(*this);
    getContext()->getInterserverIOHandler().addEndpoint(endpoint->getId(getEndpointName()), endpoint);
    std::atomic_store(&remote_io_endpoint, endpoint);

    /// If it fails, it calls `shutdown`.
    StorageSimpleReplicatedMergeTree::startup();

    if (!shutdown_called)
    {
        placement_task->activate();
        schedulePlacementTask(PLACEMENT_TASK_SHORT_PERIOD_MS);
    }
}

void StorageDistributedMergeTree::shutdown(bool is_drop)
{
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::shutdown");

    if (placement_task)
        placement_task->deactivate();

    StorageSimpleReplicatedMergeTree::shutdown(is_drop);

    /// The ephemeral nodes of this engine.
    StorageDistributedMergeTree::deactivateReplica();

    auto endpoint = std::atomic_exchange(&remote_io_endpoint, std::shared_ptr<DistributedMergeTreeRemoteIOService>{});
    if (endpoint)
    {
        getContext()->getInterserverIOHandler().removeEndpointIfExists(endpoint->getId(getEndpointName()));
        endpoint->blocker.cancelForever();
        /// Wait for the requests that are being processed.
        std::lock_guard lock(endpoint->rwlock);
    }

    /// The parts refer to the table.
    MapWithMemoryTracking<String, RemotePart> parts_to_destroy;
    {
        std::lock_guard lock(remote_parts_mutex);
        parts_to_destroy.swap(remote_parts);
        entries_of_remote_parts.clear();
    }
}


/// ---------------------------------------------------------------------------------------------------------------------
/// The replicas of the table
/// ---------------------------------------------------------------------------------------------------------------------

const DistributedMergeTreeReplica * StorageDistributedMergeTree::Replicas::tryGetStoring(const String & name) const
{
    auto it = replicas.find(name);
    if (it == replicas.end() || !it->second.replica.stores_parts)
        return nullptr;
    return &it->second.replica;
}

const DistributedMergeTreeReplica * StorageDistributedMergeTree::Replicas::tryGetActive(const String & name) const
{
    auto it = replicas.find(name);
    if (it == replicas.end() || it->second.inactive_since_ms)
        return nullptr;
    return &it->second.replica;
}

String StorageDistributedMergeTree::getActiveReplicasPath() const
{
    return zkutil::joinZooKeeperPath(zookeeper_path, ACTIVE_REPLICAS_NODE);
}

DistributedMergeTreeReplica StorageDistributedMergeTree::getThisReplica() const
{
    const auto settings = getSettings();

    Replica res;
    res.name = replica_name;
    res.name_hash = sipHash64(replica_name);
    /// A replica on read-only disks cannot obtain parts.
    res.stores_parts = (*settings)[MergeTreeSetting::distributed_store_parts] && !isStaticStorage();
    res.availability_zone = (*settings)[MergeTreeSetting::distributed_availability_zone].value;
    if (res.availability_zone.empty())
        res.availability_zone = PlacementInfo::PlacementInfo::instance().getAvailabilityZone();
    res.address = getAddressOfThisReplica();
    res.data_path = getRelativeDataPath();
    return res;
}

StorageDistributedMergeTree::ReplicasPtr StorageDistributedMergeTree::getReplicas() const
{
    std::lock_guard lock(replicas_mutex);
    return replicas;
}

void StorageDistributedMergeTree::activateReplica(const zkutil::ZooKeeperPtr & zookeeper)
{
    StorageSimpleReplicatedMergeTree::activateReplica(zookeeper);

    /// This instance of the table is the only one that works as this replica: the `is_active` node is created.
    /// So a node that remains from the previous session of the replica can be removed.
    const String path = zkutil::joinZooKeeperPath(getActiveReplicasPath(), replica_name);
    auto code = zookeeper->tryRemove(path);
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
        throw Coordination::Exception::fromPath(code, path);

    /// The directory of the table of this replica on its disks: the other replicas find the parts of this replica
    /// on a shared disk by it, also when this replica does not work.
    zookeeper->createOrUpdate(zkutil::joinZooKeeperPath(replica_path, DATA_PATH_NODE), getRelativeDataPath(), zkutil::CreateMode::Persistent);

    active_replica_node = zkutil::EphemeralNodeHolder::create(path, *zookeeper, getThisReplica().toString());
}

void StorageDistributedMergeTree::deactivateReplica()
{
    /// The nodes are removed from Keeper here, whoever has called it.
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::deactivateReplica");

    {
        /// The nodes are removed if the session is still alive.
        MapWithMemoryTracking<String, zkutil::EphemeralNodeHolderPtr> locks;
        std::lock_guard lock(production_mutex);
        locks.swap(production_locks);
    }

    active_replica_node = nullptr;
    StorageSimpleReplicatedMergeTree::deactivateReplica();
}

void StorageDistributedMergeTree::syncReplicasWithKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    Coordination::WatchCallbackPtr watch;
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        watch = changes_in_keeper->replicas_watch;
    }

    const String active_replicas_path = getActiveReplicasPath();
    const Strings active_names = zookeeper->getChildrenWatch(active_replicas_path, nullptr, watch);

    const auto old_replicas = getReplicas();
    const UInt64 now_ms = nowMilliseconds();
    const UInt64 timeout_ms = (*getSettings())[MergeTreeSetting::distributed_inactive_replica_timeout].totalMilliseconds();

    auto new_replicas = std::make_shared<Replicas>();
    bool changed = false;

    /// The node of a replica that is already known to be working is not read again:
    /// when a replica starts or stops, every replica of the table lists the nodes.
    Strings names_to_read;
    for (const auto & name : active_names)
    {
        auto it = old_replicas->replicas.find(name);
        if (it != old_replicas->replicas.end() && !it->second.inactive_since_ms)
            new_replicas->replicas.emplace(name, it->second);
        else
            names_to_read.push_back(name);
    }

    for (size_t batch_begin = 0; batch_begin < names_to_read.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        const size_t batch_end = std::min(names_to_read.size(), batch_begin + KEEPER_BATCH_SIZE);

        Strings paths;
        paths.reserve(batch_end - batch_begin);
        for (size_t i = batch_begin; i < batch_end; ++i)
            paths.push_back(zkutil::joinZooKeeperPath(active_replicas_path, names_to_read[i]));

        auto responses = zookeeper->tryGet(paths);

        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const auto & response = responses[i - batch_begin];

            /// The replica has stopped in the meantime, the watch has been triggered.
            if (response.error == Coordination::Error::ZNONODE)
                continue;
            if (response.error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(response.error, paths[i - batch_begin]);

            ReplicaState state;
            state.replica = Replica::parse(names_to_read[i], response.data);
            new_replicas->replicas.emplace(names_to_read[i], std::move(state));
            changed = true;

            /// The replica has started (again).
            recently_unreachable_replicas->remove(names_to_read[i]);
        }
    }

    /// A replica that has stopped still counts as a replica that stores its parts for some time: usually it is restarted,
    /// and its parts must not be copied to other replicas because of it.
    for (const auto & [name, old_state] : old_replicas->replicas)
    {
        if (new_replicas->replicas.contains(name))
            continue;

        ReplicaState state = old_state;
        if (!state.inactive_since_ms)
        {
            state.inactive_since_ms = now_ms;
            changed = true;
        }

        if (now_ms - state.inactive_since_ms >= timeout_ms)
        {
            LOG_INFO(log, "The replica {} does not work for too long: it does not count as a replica that stores its parts anymore", name);
            changed = true;
            continue;
        }

        new_replicas->replicas.emplace(name, std::move(state));
    }

    /// The first time: the replicas that exist but do not work are not known to this replica, and it is not known
    /// for how long they do not work. They are counted as the replicas that have stopped just now.
    if (old_replicas->generation == 0)
    {
        const Strings existing_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
        for (const auto & name : existing_replicas)
        {
            if (new_replicas->replicas.contains(name))
                continue;

            ReplicaState state;
            state.replica.name = name;
            state.replica.name_hash = sipHash64(name);
            state.inactive_since_ms = now_ms;
            new_replicas->replicas.emplace(name, std::move(state));
        }

        changed = true;
    }

    if (!changed)
        return;

    new_replicas->generation = old_replicas->generation + 1;
    size_t num_active = 0;
    for (const auto & [_, state] : new_replicas->replicas)
    {
        if (state.replica.stores_parts && !state.inactive_since_ms)
            new_replicas->candidates.push_back(&state.replica);
        num_active += state.inactive_since_ms == 0;
    }

    LOG_DEBUG(log, "The table has {} replicas: {} are working, {} of them store parts",
        new_replicas->replicas.size(), num_active, new_replicas->candidates.size());

    std::lock_guard lock(replicas_mutex);
    replicas = std::move(new_replicas);
}

bool StorageDistributedMergeTree::hasExpiredInactiveReplicas(UInt64 & time_until_next_ms) const
{
    const auto replicas_snapshot = getReplicas();
    const UInt64 now_ms = nowMilliseconds();
    const UInt64 timeout_ms = (*getSettings())[MergeTreeSetting::distributed_inactive_replica_timeout].totalMilliseconds();

    bool res = false;
    time_until_next_ms = 0;

    for (const auto & [_, state] : replicas_snapshot->replicas)
    {
        if (!state.inactive_since_ms)
            continue;

        if (now_ms - state.inactive_since_ms >= timeout_ms)
        {
            res = true;
        }
        else
        {
            const UInt64 time_until_ms = state.inactive_since_ms + timeout_ms - now_ms + 1;
            if (!time_until_next_ms || time_until_ms < time_until_next_ms)
                time_until_next_ms = time_until_ms;
        }
    }

    return res;
}


/// ---------------------------------------------------------------------------------------------------------------------
/// The placement of parts
/// ---------------------------------------------------------------------------------------------------------------------

DistributedMergeTreePlacementRule StorageDistributedMergeTree::getPlacementRule() const
{
    const auto settings = getSettings();

    DistributedMergeTreePlacementRule rule;
    rule.replicas = (*settings)[MergeTreeSetting::distributed_replicas_per_part];
    rule.availability_zones = (*settings)[MergeTreeSetting::distributed_availability_zones_per_part];
    rule.shared_disks = (*settings)[MergeTreeSetting::distributed_shared_disks_per_part];
    return rule;
}

UInt64 StorageDistributedMergeTree::getPlacementHash(const MergeTreePartInfo & info) const
{
    const auto settings = getSettings();
    return Placement::getPlacementHash(
        info,
        parseDistributedMergeTreePlacementKey((*settings)[MergeTreeSetting::distributed_placement_key].value),
        (*settings)[MergeTreeSetting::distributed_placement_groups]);
}

DistributedMergeTreePlacement::Replicas StorageDistributedMergeTree::getOtherStoringHolders(const Replicas & replicas_snapshot, const PartEntry & entry) const
{
    Placement::Replicas holders;
    for (const auto & holder : entry.replicas)
    {
        if (holder == replica_name)
            continue;
        if (const auto * replica = replicas_snapshot.tryGetStoring(holder))
            holders.push_back(replica);
    }
    return holders;
}

bool StorageDistributedMergeTree::areReplicasKnownToExist(const Strings & replica_names) const
{
    const auto replicas_snapshot = getReplicas();
    return std::ranges::all_of(replica_names, [&](const String & name) { return replicas_snapshot->replicas.contains(name); });
}

bool StorageDistributedMergeTree::isAnyReplicaReachable(const Replicas & replicas_snapshot, const Strings & replica_names) const
{
    const NameSet recently_unreachable = recently_unreachable_replicas->get();
    return std::ranges::any_of(replica_names, [&](const String & name)
    {
        return name != replica_name && replicas_snapshot.tryGetActive(name) && !recently_unreachable.contains(name);
    });
}

bool StorageDistributedMergeTree::canFetchFromAnyOf(const Strings & replica_names) const
{
    return isAnyReplicaReachable(*getReplicas(), replica_names);
}

UInt64 StorageDistributedMergeTree::getMinPeriodOfSyncTaskMs() const
{
    const UInt64 per_replica_ms = (*getSettings())[MergeTreeSetting::distributed_sync_period_per_replica_ms];
    const auto replicas_snapshot = getReplicas();
    return per_replica_ms * replicas_snapshot->replicas.size();
}

size_t StorageDistributedMergeTree::getNumberOfReplicasOfPart(size_t num_replicas) const
{
    const auto rule = getPlacementRule();

    /// A part on the shared disks is read by every replica from the disks: it is not copied to the other replicas.
    if (rule.shared_disks && getSharedDisks().size() >= rule.shared_disks)
        return 1;

    size_t num_storing_replicas = 0;
    const auto replicas_snapshot = getReplicas();
    for (const auto & [_, state] : replicas_snapshot->replicas)
        num_storing_replicas += state.replica.stores_parts;

    /// The replicas are created in Keeper before they are known here.
    if (!num_storing_replicas)
        num_storing_replicas = num_replicas;

    return std::min<size_t>(rule.replicas, num_storing_replicas);
}

bool StorageDistributedMergeTree::shouldObtainPart(const MergeTreePartInfo & info, const String & part_name)
{
    const auto replicas_snapshot = getReplicas();
    const auto * this_replica = replicas_snapshot->tryGetStoring(replica_name);
    if (!this_replica)
        return false;

    std::lock_guard lock(placement_mutex);

    if (placement_generation != replicas_snapshot->generation)
    {
        can_be_holder.clear();
        parts_with_enough_holders.clear();
        placement_generation = replicas_snapshot->generation;
    }

    if (parts_with_enough_holders.contains(part_name))
        return false;

    auto it = can_be_holder.find(part_name);
    if (it == can_be_holder.end())
    {
        const bool res = Placement::canBeHolder(getPlacementRule(), getPlacementHash(info), replicas_snapshot->candidates, *this_replica);
        it = can_be_holder.emplace(part_name, res).first;
    }

    return it->second;
}

bool StorageDistributedMergeTree::shouldObtainPartByEntry(const MergeTreePartInfo & info, const String & part_name, const PartEntryInKeeper & entry)
{
    const auto replicas_snapshot = getReplicas();

    if (replicas_snapshot->tryGetStoring(replica_name))
    {
        const auto holders = getOtherStoringHolders(*replicas_snapshot, entry.entry);
        const auto new_holders = Placement::chooseNewHolders(
            getPlacementRule(), getPlacementHash(info), replicas_snapshot->candidates, holders, entry.entry.shared_disks.size());

        if (std::ranges::any_of(new_holders, [&](const Replica * holder) { return holder->name == replica_name; }))
            return true;
    }

    /// Enough replicas have the part, or the replicas with the higher scores have to obtain it.
    std::lock_guard lock(placement_mutex);
    if (placement_generation == replicas_snapshot->generation)
        parts_with_enough_holders.insert(part_name);

    return false;
}

bool StorageDistributedMergeTree::isStoredReliably(
    const Replicas & replicas_snapshot, const MergeTreePartInfo & info, const PartEntry & entry, bool with_this_replica) const
{
    if (!entry.isProduced())
        return false;

    const auto rule = getPlacementRule();
    if (rule.shared_disks && entry.shared_disks.size() >= rule.shared_disks)
        return true;

    auto holders = getOtherStoringHolders(replicas_snapshot, entry);
    if (with_this_replica && entry.hasReplica(replica_name))
    {
        if (const auto * this_replica = replicas_snapshot.tryGetStoring(replica_name))
            holders.push_back(this_replica);
    }

    if (holders.empty())
        return false;

    /// If the table does not have enough replicas (or availability zones), the part is stored as reliably as it is possible
    /// when no replica has to obtain it.
    return Placement::chooseNewHolders(rule, getPlacementHash(info), replicas_snapshot.candidates, holders, entry.shared_disks.size()).empty();
}

void StorageDistributedMergeTree::schedulePlacementTask(UInt64 delay_ms)
{
    if (!placement_task)
        return;

    /// The task is not postponed by the calls: under a constant load the state is synchronized with Keeper all the time.
    std::lock_guard lock(placement_task_mutex);

    const UInt64 run_time_ms = nowMilliseconds() + delay_ms;
    if (run_time_ms >= placement_task_time_ms)
        return;

    /// The task is not scheduled while it is deactivated (the table is not started yet, or it is shut down).
    if (placement_task->scheduleAfter(delay_ms))
        placement_task_time_ms = run_time_ms;
}

void StorageDistributedMergeTree::onSyncedWithKeeper(const zkutil::ZooKeeperPtr &)
{
    /// The common set of parts could change: maybe there are local parts that the replica does not have to keep anymore.
    schedulePlacementTask(PLACEMENT_TASK_SHORT_PERIOD_MS);
}

void StorageDistributedMergeTree::placementTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::placementTask");

    if (shutdown_called)
        return;

    /// The calls of `schedulePlacementTask` from now on schedule the task again.
    {
        std::lock_guard lock(placement_task_mutex);
        placement_task_time_ms = std::numeric_limits<UInt64>::max();
    }

    UInt64 delay_ms = PLACEMENT_TASK_PERIOD_MS;

    try
    {
        if (auto endpoint = std::atomic_load(&remote_io_endpoint))
            endpoint->releaseUnusedParts();

        const UInt64 now_ms = nowMilliseconds();

        /// The parts of other replicas that are not read anymore.
        MapWithMemoryTracking<String, RemotePart> parts_to_destroy;
        {
            std::lock_guard lock(remote_parts_mutex);

            for (auto it = remote_parts.begin(); it != remote_parts.end();)
            {
                if (it->second.last_used_ms + REMOTE_PART_CACHE_TIME_MS < now_ms)
                {
                    parts_to_destroy.insert(remote_parts.extract(it++));
                }
                else
                    ++it;
            }

            std::erase_if(entries_of_remote_parts, [&](const auto & elem) { return elem.second.loaded_ms + REMOTE_PART_CACHE_TIME_MS < now_ms; });
        }
        parts_to_destroy.clear();

        if (!is_readonly)
        {
            /// A replica that does not work is forgotten when its time is out.
            UInt64 time_until_replica_is_forgotten_ms = 0;
            bool need_sync = hasExpiredInactiveReplicas(time_until_replica_is_forgotten_ms);
            if (time_until_replica_is_forgotten_ms)
                delay_ms = std::min(delay_ms, time_until_replica_is_forgotten_ms);

            if (now_ms - last_placement_refresh_ms >= PLACEMENT_REFRESH_PERIOD_MS)
            {
                last_placement_refresh_ms = now_ms;
                need_sync = true;

                std::lock_guard lock(placement_mutex);
                can_be_holder.clear();
                parts_with_enough_holders.clear();
            }

            if (need_sync)
            {
                {
                    std::lock_guard lock(changes_in_keeper->mutex);
                    changes_in_keeper->replicas = true;
                }
                sync_task->schedule();
            }

            const auto zookeeper = getZooKeeper();
            registerPartsOnSharedDisks(zookeeper);

            if (removeUnneededLocalParts(zookeeper))
                delay_ms = std::min(delay_ms, PLACEMENT_TASK_SHORT_PERIOD_MS);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remove the local parts that the replica does not have to keep");
    }

    schedulePlacementTask(delay_ms);
}

bool StorageDistributedMergeTree::removeUnneededLocalParts(const zkutil::ZooKeeperPtr & zookeeper)
{
    const auto replicas_snapshot = getReplicas();
    const bool stores_parts = replicas_snapshot->tryGetStoring(replica_name) != nullptr;
    const NameSet shared_disks = getSharedDisks();

    struct Candidate
    {
        DataPartPtr part;
        /// The part of the common set that has the rows of the part: the part itself or a part that has replaced it.
        String common_part_name;
        String path;
        bool is_part_of_common_set = false;
    };

    VectorWithMemoryTracking<Candidate> candidates;
    {
        std::lock_guard lock(state_mutex);

        for (const auto & part : getDataPartsVectorForInternalUsage())
        {
            if (parts_being_committed.contains(part->name) || parts_to_register.contains(part->name) || currently_fetching_parts.contains(part->name))
                continue;

            if (hasCommonPart(part->info, part->name))
            {
                /// A part on a shared disk is kept by the replica that has written it: the other replicas read it from there.
                if (!stores_parts && !shared_disks.contains(part->getDataPartStorage().getDiskName()))
                    candidates.push_back(Candidate{
                        .part = part, .common_part_name = part->name, .path = getPartPath(part->info, part->name), .is_part_of_common_set = true});
                continue;
            }

            const String containing_part = getContainingCommonPart(part->info);
            if (containing_part.empty())
                continue;

            /// The replica obtains the part that has replaced this one: then this part is replaced in the working set.
            if (missing_parts.contains(containing_part))
                continue;

            const auto containing_info = MergeTreePartInfo::fromPartName(containing_part, format_version);

            /// The range is removed, the marker is processed by `processDropMarkers`.
            if (isDropMarker(containing_info))
                continue;

            candidates.push_back(Candidate{
                .part = part, .common_part_name = containing_part, .path = getPartPath(containing_info, containing_part), .is_part_of_common_set = false});
        }
    }

    if (candidates.empty())
        return false;

    MapWithMemoryTracking<String, std::optional<PartEntryInKeeper>> entries;
    for (const auto & candidate : candidates)
        entries.emplace(candidate.path, std::nullopt);

    Strings paths;
    for (const auto & [path, _] : entries)
        paths.push_back(path);

    for (size_t batch_begin = 0; batch_begin < paths.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        const size_t batch_end = std::min(paths.size(), batch_begin + KEEPER_BATCH_SIZE);
        const Strings batch(paths.begin() + batch_begin, paths.begin() + batch_end);
        auto batch_entries = tryReadPartEntries(zookeeper, batch);
        for (size_t i = 0; i < batch.size(); ++i)
            entries[batch[i]] = std::move(batch_entries[i]);
    }

    bool has_parts_to_remove_later = false;
    bool has_removed_parts = false;

    /// The state of the mutations on the replica depends on its parts, see `updateMutationsState`.
    SCOPE_EXIT({
        if (has_removed_parts && !shutdown_called)
            sync_task->schedule();
    });

    for (const auto & candidate : candidates)
    {
        const auto & entry = entries.at(candidate.path);

        /// The common set of parts in memory is obsolete.
        if (!entry)
        {
            has_parts_to_remove_later = true;
            continue;
        }

        if (entry->entry.type == PartEntry::Type::Drop)
            continue;

        /// The part is kept until the other replicas store its rows reliably: the part itself (if this replica does not store parts)
        /// or the part that has replaced it.
        const auto common_info = MergeTreePartInfo::fromPartName(candidate.common_part_name, format_version);
        if (!isStoredReliably(*replicas_snapshot, common_info, entry->entry, /*with_this_replica=*/ false))
        {
            has_parts_to_remove_later = true;
            continue;
        }

        /// The other replicas must not count on this replica anymore before the part is removed.
        if (candidate.is_part_of_common_set)
            unregisterReplicaForPart(zookeeper, candidate.part->info, candidate.part->name);

        {
            auto parts_lock = lockParts();
            if (candidate.part->getState() != DataPartState::Active)
                continue;
            removePartsFromWorkingSet(NO_TRANSACTION_RAW, {candidate.part}, /*clear_without_timeout=*/ false, parts_lock);
            has_removed_parts = true;
        }

        if (candidate.is_part_of_common_set)
            LOG_DEBUG(log, "Removed the part {} from the working set: the replica does not store parts, and the replicas {} have it",
                candidate.part->name, fmt::join(entry->entry.replicas, ", "));
        else
            LOG_DEBUG(log, "Removed the part {} from the working set: it is replaced by the part {}, which the replica does not store, "
                "and the replicas {} have it", candidate.part->name, candidate.common_part_name, fmt::join(entry->entry.replicas, ", "));
    }

    return has_parts_to_remove_later;
}


/// ---------------------------------------------------------------------------------------------------------------------
/// Reading the parts of other replicas
/// ---------------------------------------------------------------------------------------------------------------------

VectorWithMemoryTracking<std::optional<SimpleReplicatedPartEntry>> StorageDistributedMergeTree::getEntriesOfRemoteParts(
    const zkutil::ZooKeeperPtr & zookeeper, const VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> & parts)
{
    VectorWithMemoryTracking<std::optional<PartEntry>> res(parts.size());
    VectorWithMemoryTracking<size_t> indexes_to_read;

    const UInt64 now_ms = nowMilliseconds();

    {
        std::lock_guard lock(remote_parts_mutex);
        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto it = entries_of_remote_parts.find(parts[i].second);

            /// The entry of a part that is not produced yet is always read again: when the part is produced,
            /// the replicas that have its source parts do not keep them for long.
            if (it != entries_of_remote_parts.end() && it->second.entry.isProduced() && it->second.loaded_ms + REMOTE_ENTRY_CACHE_TIME_MS >= now_ms)
                res[i] = it->second.entry;
            else
                indexes_to_read.push_back(i);
        }
    }

    if (indexes_to_read.empty())
        return res;

    if (!zookeeper)
        throw Exception(ErrorCodes::NO_ZOOKEEPER,
            "The replica has no session with Keeper, so it cannot find out which replicas have the parts that it does not have");

    for (size_t batch_begin = 0; batch_begin < indexes_to_read.size(); batch_begin += KEEPER_BATCH_SIZE)
    {
        const size_t batch_end = std::min(indexes_to_read.size(), batch_begin + KEEPER_BATCH_SIZE);

        Strings paths;
        paths.reserve(batch_end - batch_begin);
        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const auto & [info, name] = parts[indexes_to_read[i]];
            paths.push_back(getPartPath(info, name));
        }

        auto entries = tryReadPartEntries(zookeeper, paths);

        std::lock_guard lock(remote_parts_mutex);
        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const size_t index = indexes_to_read[i];
            const String & name = parts[index].second;
            auto & entry = entries[i - batch_begin];

            if (!entry)
            {
                entries_of_remote_parts.erase(name);
                continue;
            }

            entries_of_remote_parts[name] = CachedEntry{.entry = entry->entry, .loaded_ms = now_ms};
            res[index] = std::move(entry->entry);
        }
    }

    return res;
}

std::optional<StorageDistributedMergeTree::PartsToRead> StorageDistributedMergeTree::tryChoosePartsToRead(
    const zkutil::ZooKeeperPtr & zookeeper, const DataPartsVector & local_parts, bool divide_local_parts, NameSet & partitions_to_sync)
{
    PartsToRead res;

    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> common;
    {
        /// The parts of the common set, and the local parts that are not inside any of them, as of the same moment:
        /// a part that is written by this replica is in its working set before the replica lists the partition from Keeper.
        std::lock_guard lock(state_mutex);

        for (const auto & [partition_id, parts] : common_parts)
            for (const auto & [info, name] : parts)
                if (!isDropMarker(info))
                    common.emplace_back(info, name);

        for (const auto & part : local_parts)
            if (!hasCommonPart(part->info, part->name) && getContainingCommonPart(part->info).empty())
                res.local.push_back(part);
    }

    UnorderedMapWithMemoryTracking<String, DataPartPtr> local_parts_by_name;
    for (const auto & part : local_parts)
        local_parts_by_name.emplace(part->name, part);

    auto try_get_local_part = [&](const MergeTreePartInfo & info, const String & name) -> DataPartPtr
    {
        auto it = local_parts_by_name.find(name);
        if (it != local_parts_by_name.end())
            return it->second;

        /// The replica could obtain the part after the snapshot of the query was made.
        return getPartIfExists(info, {DataPartState::Active});
    };

    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> remote_common;
    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> local_common;
    DataPartsVector local_common_parts;
    for (const auto & [info, name] : common)
    {
        if (auto part = try_get_local_part(info, name))
        {
            if (divide_local_parts)
            {
                local_common.emplace_back(info, name);
                local_common_parts.push_back(std::move(part));
            }
            else
                res.local.push_back(std::move(part));
        }
        else
            remote_common.emplace_back(info, name);
    }

    const auto entries = getEntriesOfRemoteParts(zookeeper, remote_common);
    const bool has_shared_disks = !getSharedDisks().empty();
    const auto replicas_snapshot = getReplicas();

    auto get_other_replicas = [&](Strings replicas_with_part)
    {
        std::erase(replicas_with_part, replica_name);
        return replicas_with_part;
    };

    if (divide_local_parts)
    {
        /// The other replicas that have the parts of this replica. If it is not known for a part
        /// (the common set of parts in memory is obsolete), the part is processed by this replica, as it would be otherwise.
        const auto local_entries = getEntriesOfRemoteParts(zookeeper, local_common);
        for (size_t i = 0; i < local_common.size(); ++i)
        {
            Strings other_replicas;
            if (local_entries[i] && local_entries[i]->isProduced() && local_entries[i]->type != PartEntry::Type::Drop)
                other_replicas = get_other_replicas(local_entries[i]->replicas);

            if (other_replicas.empty())
                res.local.push_back(std::move(local_common_parts[i]));
            else
                res.local_of_other_replicas.push_back(LocalPartOfOtherReplicas{
                    .part = std::move(local_common_parts[i]), .replicas = std::move(other_replicas), .is_on_shared_disk = false});
        }
    }

    for (size_t i = 0; i < remote_common.size(); ++i)
    {
        const auto & [info, name] = remote_common[i];

        /// The part was replaced or removed, and the replica does not know about it yet.
        if (!entries[i])
        {
            partitions_to_sync.insert(info.getPartitionId());
            continue;
        }

        const auto & entry = *entries[i];
        if (entry.type == PartEntry::Type::Drop)
            continue;

        /// A query of this replica is adding the part to the table right now: its transaction has registered the replica for the part,
        /// and the part gets to the working set after the transaction (the name of the part has the block number that the transaction
        /// allocates, so the part is moved to its place after it). That query has not finished, so the rows of the part are not read.
        if (entry.type == PartEntry::Type::Insert && entry.creator == replica_name && get_other_replicas(entry.replicas).empty())
        {
            bool may_be_being_committed = false;
            {
                std::lock_guard lock(state_mutex);
                may_be_being_committed = mayBeBeingCommitted(name);
            }

            /// The order is important: a query removes the name from `parts_being_committed` after it has added the part to the working set.
            if (auto part = getPartIfExists(info, {DataPartState::Active}))
            {
                res.local.push_back(std::move(part));
                continue;
            }

            if (may_be_being_committed)
                continue;
        }

        const bool has_source_parts = entry.type == PartEntry::Type::Merge || entry.type == PartEntry::Type::Mutate;

        /// The replica has the rows of the part as the source parts of a merge. It is not so for a mutation:
        /// the source part has the rows as they were before the mutation, so it is read only until the result is produced.
        if (entry.type == PartEntry::Type::Merge)
        {
            DataPartsVector source_parts;
            for (const auto & source_part_name : entry.source_parts)
            {
                auto source_part = try_get_local_part(MergeTreePartInfo::fromPartName(source_part_name, format_version), source_part_name);
                if (!source_part)
                    break;
                source_parts.push_back(std::move(source_part));
            }

            if (source_parts.size() == entry.source_parts.size())
            {
                res.local.insert(res.local.end(), source_parts.begin(), source_parts.end());
                continue;
            }
        }

        /// The result of a merge is on one replica until the other replicas that store it have fetched it, and its source parts
        /// are kept meanwhile. If that replica has stopped, the rows are read from the source parts, as when the merge
        /// is not finished. It is not so for a mutation: its source part has the rows as they were before.
        const bool is_result_unreachable = entry.isProduced() && entry.shared_disks.empty() && entry.type == PartEntry::Type::Merge
            && !isAnyReplicaReachable(*replicas_snapshot, entry.replicas);

        if (entry.isProduced() && !is_result_unreachable)
        {
            /// A part on a shared disk is processed by a replica that has it while such a replica works: it has the part opened.
            /// The part is read from the disk by other replicas when no replica that has it works, and when this replica
            /// reads all parts by itself (to open a part takes several requests to the disk).
            if (!entry.shared_disks.empty() && !(divide_local_parts && isAnyReplicaReachable(*replicas_snapshot, entry.replicas)))
                res.shared.push_back(SharedDiskPartToRead{
                    .name = name, .info = info, .disks = entry.shared_disks, .replicas = get_other_replicas(entry.replicas), .rows = entry.rows});
            else
                res.remote.push_back(RemotePartToRead{.name = name, .replicas = get_other_replicas(entry.replicas), .rows = entry.rows});
            continue;
        }

        if (!has_source_parts)
        {
            /// The replica that has written the part has lost it before another replica could fetch it.
            /// The part is going to be removed from the common set as a lost part, see `removeLostInsertedPart`.
            LOG_WARNING(log, "No replica has the part {}, it is not read", name);
            continue;
        }

        /// The merge or the mutation is not finished: its source parts are read, each from the replicas that have it.
        for (const auto & source_part_name : entry.source_parts)
        {
            const auto source_info = MergeTreePartInfo::fromPartName(source_part_name, format_version);
            if (auto source_part = try_get_local_part(source_info, source_part_name))
                res.local.push_back(std::move(source_part));
            else if (has_shared_disks && !(divide_local_parts && isAnyReplicaReachable(*replicas_snapshot, entry.getReplicasOfSourcePart(source_part_name))))
                res.shared.push_back(SharedDiskPartToRead{
                    .name = source_part_name,
                    .info = source_info,
                    .disks = {},
                    .replicas = entry.getReplicasOfSourcePart(source_part_name),
                    .rows = entry.rows / entry.source_parts.size()});
            else
                res.remote.push_back(RemotePartToRead{
                    .name = source_part_name,
                    .replicas = get_other_replicas(entry.getReplicasOfSourcePart(source_part_name)),
                    .rows = entry.rows / entry.source_parts.size()});
        }
    }

    if (!partitions_to_sync.empty())
        return {};

    return res;
}

StorageDistributedMergeTree::PartsToRead StorageDistributedMergeTree::choosePartsToRead(const DataPartsVector & local_parts, bool divide_local_parts)
{
    const auto zookeeper = tryGetZooKeeper();

    constexpr size_t max_tries = 5;
    for (size_t try_no = 0; try_no < max_tries; ++try_no)
    {
        NameSet partitions_to_sync;
        if (auto res = tryChoosePartsToRead(zookeeper, local_parts, divide_local_parts, partitions_to_sync))
        {
            /// The parts on the shared disks are read by this replica directly, and when the query is processed by many
            /// replicas, by any of them. If such a part cannot be opened (the disk is not configured on this server,
            /// for example), it is read from a replica that has it.
            for (const auto & shared_part : res->shared)
            {
                auto part = shared_part.disks.empty()
                    ? tryGetSharedDiskPartOfReplicas(zookeeper, shared_part.name, shared_part.replicas)
                    : tryGetSharedDiskPart(zookeeper, shared_part);

                if (part)
                {
                    if (divide_local_parts)
                        res->local_of_other_replicas.push_back(
                            LocalPartOfOtherReplicas{.part = std::move(part), .replicas = {}, .is_on_shared_disk = true});
                    else
                        res->local.push_back(std::move(part));
                }
                else
                {
                    Strings other_replicas = shared_part.replicas;
                    std::erase(other_replicas, replica_name);
                    res->remote.push_back(RemotePartToRead{.name = shared_part.name, .replicas = std::move(other_replicas), .rows = shared_part.rows});
                }
            }
            res->shared.clear();

            return std::move(*res);
        }

        /// The common set of parts in memory is obsolete: a part of it does not exist in Keeper anymore.
        {
            std::lock_guard lock(changes_in_keeper->mutex);
            changes_in_keeper->parts_in_partitions.insert(partitions_to_sync.begin(), partitions_to_sync.end());
        }
        syncWithKeeper(zookeeper);
    }

    throw Exception(ErrorCodes::REPLICA_STATUS_CHANGED,
        "The parts of the table {} are changed too frequently: the replica cannot find out which replicas have them",
        getStorageID().getNameForLogs());
}

NameSet StorageDistributedMergeTree::getSharedDisks() const
{
    const String & value = (*getSettings())[MergeTreeSetting::distributed_shared_disks].value;

    NameSet res;
    Strings names;
    boost::split(names, value, [](char c) { return c == ','; });
    for (auto & name : names)
    {
        boost::trim(name);
        if (!name.empty())
            res.insert(name);
    }
    return res;
}

String StorageDistributedMergeTree::getSharedDiskNodeValue(const DataPartPtr & part) const
{
    return replica_name + "\n" + part->getDataPartStorage().getRelativePath();
}

void StorageDistributedMergeTree::fillSharedDisksOfNewPart(PartEntry & entry, const DataPartPtr & part, const String & new_part_name) const
{
    const String disk_name = part->getDataPartStorage().getDiskName();
    if (!getSharedDisks().contains(disk_name))
        return;

    /// The part is a temporary part: it is moved to its place in the directory of the table after the transaction,
    /// so the record has the path that the part will have there, as `getSharedDiskNodeValue` for a part at its place.
    entry.shared_disks.push_back(disk_name);
    entry.shared_disk_values.push_back(replica_name + "\n" + (fs::path(getRelativeDataPath()) / new_part_name / "").generic_string());
}

void StorageDistributedMergeTree::addRequestsOfRegisteredPart(
    Coordination::Requests & ops, const String & path, const PartEntryInKeeper & current,
    const MergeTreePartInfo & info, const String & part_name) const
{
    const NameSet shared_disks = getSharedDisks();
    if (shared_disks.empty())
        return;

    /// The part is at its place on the disk when the replica registers itself for it.
    const auto part = getPartIfExists(info, {DataPartState::PreActive, DataPartState::Active});
    if (!part || part->name != part_name)
        return;

    const String disk_name = part->getDataPartStorage().getDiskName();
    if (!shared_disks.contains(disk_name))
        return;

    /// Another replica has the part on the same disk: the record is about its copy.
    const String node_name = getSharedDiskNodeName(disk_name);
    if (std::ranges::find(current.children, node_name) != current.children.end())
        return;

    ops.emplace_back(zkutil::makeCreateRequest(zkutil::joinZooKeeperPath(path, node_name), getSharedDiskNodeValue(part), zkutil::CreateMode::Persistent));
}

void StorageDistributedMergeTree::registerPartsOnSharedDisks(const zkutil::ZooKeeperPtr & zookeeper)
{
    const NameSet shared_disks = getSharedDisks();
    if (shared_disks.empty())
        return;

    struct PartOnSharedDisk
    {
        String name;
        String node_path;
        String value;
    };

    VectorWithMemoryTracking<PartOnSharedDisk> parts;
    {
        std::lock_guard lock(state_mutex);

        NameSet local_part_names;
        for (const auto & part : getDataPartsVectorForInternalUsage())
        {
            local_part_names.insert(part->name);

            if (parts_registered_on_shared_disks.contains(part->name) || !hasCommonPart(part->info, part->name))
                continue;

            const String disk_name = part->getDataPartStorage().getDiskName();
            if (!shared_disks.contains(disk_name))
                continue;

            parts.push_back(PartOnSharedDisk{
                .name = part->name,
                .node_path = zkutil::joinZooKeeperPath(getPartPath(part->info, part->name), getSharedDiskNodeName(disk_name)),
                .value = getSharedDiskNodeValue(part)});
        }

        std::erase_if(parts_registered_on_shared_disks, [&](const String & name) { return !local_part_names.contains(name); });
    }

    for (const auto & part : parts)
    {
        auto code = zookeeper->tryCreate(part.node_path, part.value, zkutil::CreateMode::Persistent);

        /// Another replica has the part on the same disk as well, or the part is not in the common set anymore.
        if (code == Coordination::Error::ZOK || code == Coordination::Error::ZNODEEXISTS)
            parts_registered_on_shared_disks.insert(part.name);
        else if (code != Coordination::Error::ZNONODE)
            throw Coordination::Exception::fromPath(code, part.node_path);
    }
}

MergeTreeData::DataPartPtr StorageDistributedMergeTree::tryGetSharedDiskPart(const zkutil::ZooKeeperPtr & zookeeper, const SharedDiskPartToRead & part_to_read)
{
    const UInt64 now_ms = nowMilliseconds();

    {
        std::lock_guard lock(remote_parts_mutex);
        auto it = remote_parts.find(part_to_read.name);
        if (it != remote_parts.end() && it->second.replica.empty())
        {
            it->second.last_used_ms = now_ms;
            return it->second.part;
        }
    }

    if (!zookeeper)
        return nullptr;

    /// The disk is a disk of the server: the table of this replica can be on other disks.
    const auto disks_of_server = getContext()->getDisksMap();

    for (const auto & disk_name : part_to_read.disks)
    {
        const auto disk_it = disks_of_server.find(disk_name);
        if (disk_it == disks_of_server.end())
            continue;
        const auto & disk = disk_it->second;

        String value;
        if (!zookeeper->tryGet(zkutil::joinZooKeeperPath(getPartPath(part_to_read.info, part_to_read.name), getSharedDiskNodeName(disk_name)), value))
            continue;

        /// The replica that has written the part, and the path of the part on the disk.
        const size_t separator = value.find('\n');
        if (separator == String::npos)
            continue;

        fs::path path_on_disk(value.substr(separator + 1));
        if (!path_on_disk.has_filename())
            path_on_disk = path_on_disk.parent_path();

        if (!disk->existsDirectory(path_on_disk))
            continue;

        return openSharedDiskPart(disk, path_on_disk, part_to_read.name);
    }

    return nullptr;
}

MergeTreeData::DataPartPtr StorageDistributedMergeTree::openSharedDiskPart(
    const DiskPtr & disk, const std::filesystem::path & path_on_disk, const String & part_name)
{
    auto volume = std::make_shared<SingleDiskVolume>("shared_" + part_name, disk);

    MergeTreeDataPartBuilder builder(
        *this, part_name, volume, path_on_disk.parent_path().string() + "/", path_on_disk.filename().string(),
        getReadSettings(), PartDirIntent::OpenExisting);
    auto part = builder.withPartFormatFromDisk().build();

    part->version->loadAndUpdateMetadata();
    part->modification_time = disk->getLastModified(path_on_disk).epochTime();
    part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ false);
    part->setState(DataPartState::Active);

    std::lock_guard lock(remote_parts_mutex);
    /// An empty name of the replica: the part is on a shared disk.
    remote_parts.insert_or_assign(part_name, RemotePart{.part = part, .replica = {}, .disk = nullptr, .last_used_ms = nowMilliseconds()});
    return part;
}

MapWithMemoryTracking<String, String> StorageDistributedMergeTree::getDataPathsOfReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, const Strings & replica_names)
{
    MapWithMemoryTracking<String, String> res;
    Strings names_to_read;

    {
        const auto replicas_snapshot = getReplicas();
        std::lock_guard lock(data_paths_mutex);

        for (const auto & name : replica_names)
        {
            auto snapshot_it = replicas_snapshot->replicas.find(name);
            if (snapshot_it != replicas_snapshot->replicas.end() && !snapshot_it->second.replica.data_path.empty())
            {
                res.emplace(name, snapshot_it->second.replica.data_path);
                continue;
            }

            auto it = data_paths_of_replicas.find(name);
            if (it != data_paths_of_replicas.end())
                res.emplace(name, it->second);
            else
                names_to_read.push_back(name);
        }
    }

    if (names_to_read.empty() || !zookeeper)
        return res;

    Strings paths;
    paths.reserve(names_to_read.size());
    for (const auto & name : names_to_read)
        paths.push_back(zkutil::joinZooKeeperPath(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"), zkutil::joinZooKeeperPath(name, DATA_PATH_NODE)));

    auto responses = zookeeper->tryGet(paths);

    std::lock_guard lock(data_paths_mutex);
    for (size_t i = 0; i < names_to_read.size(); ++i)
    {
        if (responses[i].error != Coordination::Error::ZOK || responses[i].data.empty())
            continue;

        data_paths_of_replicas[names_to_read[i]] = responses[i].data;
        res.emplace(names_to_read[i], responses[i].data);
    }

    return res;
}

MergeTreeData::DataPartPtr StorageDistributedMergeTree::tryGetSharedDiskPartOfReplicas(
    const zkutil::ZooKeeperPtr & zookeeper, const String & part_name, const Strings & replicas_with_part)
{
    const NameSet shared_disks = getSharedDisks();
    if (shared_disks.empty())
        return nullptr;

    {
        std::lock_guard lock(remote_parts_mutex);
        auto it = remote_parts.find(part_name);
        if (it != remote_parts.end() && it->second.replica.empty())
        {
            it->second.last_used_ms = nowMilliseconds();
            return it->second.part;
        }
    }

    const auto data_paths = getDataPathsOfReplicas(zookeeper, replicas_with_part);
    const auto disks_of_server = getContext()->getDisksMap();

    for (const auto & disk_name : shared_disks)
    {
        const auto disk_it = disks_of_server.find(disk_name);
        if (disk_it == disks_of_server.end())
            continue;

        for (const auto & [replica, data_path] : data_paths)
        {
            const fs::path path_on_disk = fs::path(data_path) / part_name;
            if (disk_it->second->existsDirectory(path_on_disk))
                return openSharedDiskPart(disk_it->second, path_on_disk, part_name);
        }
    }

    return nullptr;
}

MergeTreeData::DataPartPtr StorageDistributedMergeTree::tryGetSharedDiskPartByPlace(
    const String & part_name, const String & disk_name, const String & path)
{
    /// It throws if it is not a name of a part.
    MergeTreePartInfo::fromPartName(part_name, format_version);

    if (!getSharedDisks().contains(disk_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The disk {} is not a shared disk of the table {}: a part cannot be read from it", disk_name, getStorageID().getNameForLogs());

    fs::path path_on_disk(path);
    if (!path_on_disk.has_filename())
        path_on_disk = path_on_disk.parent_path();
    path_on_disk = path_on_disk.lexically_normal();

    /// The place is told by a setting of a query. Only a part of this table can be read: a directory with the name of the part
    /// in the directory of the table of one of the replicas.
    auto is_in_directory_of = [&](const MapWithMemoryTracking<String, String> & data_paths)
    {
        return std::ranges::any_of(data_paths, [&](const auto & elem)
        {
            return (fs::path(elem.second) / "").lexically_normal() == (path_on_disk.parent_path() / "").lexically_normal();
        });
    };

    bool is_in_directory_of_replica = false;
    if (path_on_disk.filename() == part_name)
    {
        /// The replicas that this replica knows as working, and if it is not a directory of any of them, all replicas of the table.
        Strings known_replicas;
        for (const auto & [name, _] : getReplicas()->replicas)
            known_replicas.push_back(name);

        const auto zookeeper = tryGetZooKeeper();
        is_in_directory_of_replica = is_in_directory_of(getDataPathsOfReplicas(zookeeper, known_replicas));
        if (!is_in_directory_of_replica && zookeeper)
            is_in_directory_of_replica = is_in_directory_of(
                getDataPathsOfReplicas(zookeeper, zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"))));
    }

    if (!is_in_directory_of_replica)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The path {} on the disk {} is not a place of the part {} of a replica of the table {}",
            path, disk_name, part_name, getStorageID().getNameForLogs());

    /// The part is opened already.
    {
        std::lock_guard lock(remote_parts_mutex);
        auto it = remote_parts.find(part_name);
        if (it != remote_parts.end() && it->second.replica.empty())
        {
            it->second.last_used_ms = nowMilliseconds();
            return it->second.part;
        }
    }

    const auto disks_of_server = getContext()->getDisksMap();
    const auto disk_it = disks_of_server.find(disk_name);
    if (disk_it == disks_of_server.end() || !disk_it->second->existsDirectory(path_on_disk))
        return nullptr;

    return openSharedDiskPart(disk_it->second, path_on_disk, part_name);
}

void StorageDistributedMergeTree::drop()
{
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::drop");

    /// The parts that this replica has written to the shared disks are deleted along with the table:
    /// the other replicas must not look for them there.
    const NameSet shared_disks = getSharedDisks();
    if (!shared_disks.empty())
    {
        auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
        const String value_prefix = replica_name + "\n";

        for (const auto & part : getDataPartsVectorForInternalUsage())
        {
            const String disk_name = part->getDataPartStorage().getDiskName();
            if (!shared_disks.contains(disk_name))
                continue;

            const String node_path = zkutil::joinZooKeeperPath(getPartPath(part->info, part->name), getSharedDiskNodeName(disk_name));

            String value;
            if (zookeeper->tryGet(node_path, value) && value.starts_with(value_prefix))
            {
                auto code = zookeeper->tryRemove(node_path);
                if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
                    throw Coordination::Exception::fromPath(code, node_path);
            }
        }
    }

    StorageSimpleReplicatedMergeTree::drop();
}

StorageDistributedMergeTree::RemotePart StorageDistributedMergeTree::openRemotePart(const Replica & replica, const String & part_name) const
{
    const ReplicatedMergeTreeAddress address(replica.address);
    const String interserver_scheme = getContext()->getInterserverScheme();
    if (interserver_scheme != address.scheme)
        throw Exception(ErrorCodes::INTERSERVER_SCHEME_DOESNT_MATCH,
            "Interserver schemes are different: '{}' != '{}', can't read part from {}", interserver_scheme, address.scheme, address.host);

    const auto credentials = getContext()->getInterserverCredentials();

    DistributedMergeTreeRemoteIOAddress io_address;
    io_address.replica = replica.name;
    io_address.scheme = interserver_scheme;
    io_address.host = address.host;
    io_address.port = address.replication_port;
    io_address.endpoint_id = DistributedMergeTreeRemoteIOService::getEndpointId(getEndpointNameOfReplica(replica.name));
    io_address.user = credentials->getUser();
    io_address.password = credentials->getPassword();
    io_address.timeouts = ConnectionTimeouts::getFetchPartHTTPTimeouts(getContext()->getServerSettings(), getContext()->getSettingsRef());

    auto files = listFilesOfRemotePart(io_address, part_name, getContext()->getReadSettings());
    const time_t modification_time = files.modification_time;

    /// The path is not used to access the files: it makes the paths of the files of the part unique for the caches
    /// (the replicas can compress the data differently, so the marks of the same part can differ between the replicas).
    const String root_path = fmt::format("/distributed_merge_tree_remote/{}/{}/", getStorageID().getFullTableName(), replica.name);

    auto disk = std::make_shared<DiskDistributedMergeTreeRemotePart>(
        root_path, std::move(io_address), part_name, std::move(files), recently_unreachable_replicas);
    auto volume = std::make_shared<SingleDiskVolume>("remote_" + part_name, disk);

    MergeTreeDataPartBuilder builder(*this, part_name, volume, /*root_path=*/ "", part_name, getReadSettings(), PartDirIntent::OpenExisting);
    auto part = builder.withPartFormatFromDisk().build();

    part->version->loadAndUpdateMetadata();
    part->modification_time = modification_time;
    part->loadColumnsChecksumsIndexes(/*require_columns_checksums=*/ true, /*check_consistency=*/ false);
    part->setState(DataPartState::Active);

    return RemotePart{.part = std::move(part), .replica = replica.name, .disk = std::move(disk)};
}

MergeTreeData::DataPartPtr StorageDistributedMergeTree::getRemotePart(const RemotePartToRead & part_to_read)
{
    const UInt64 now_ms = nowMilliseconds();
    const auto replicas_snapshot = getReplicas();
    const NameSet recently_unreachable = recently_unreachable_replicas->get();

    RemotePart part_to_destroy;
    {
        std::lock_guard lock(remote_parts_mutex);
        auto it = remote_parts.find(part_to_read.name);
        if (it != remote_parts.end())
        {
            if (std::ranges::find(part_to_read.replicas, it->second.replica) != part_to_read.replicas.end()
                && replicas_snapshot->tryGetActive(it->second.replica)
                && !it->second.disk->hasReadFailed()
                && !recently_unreachable.contains(it->second.replica))
            {
                it->second.last_used_ms = now_ms;
                return it->second.part;
            }

            /// The replica does not have the part anymore, or it has stopped, or a read from it has failed
            /// (a replica that has stopped is considered working until its session in Keeper expires).
            part_to_destroy = std::move(it->second);
            remote_parts.erase(it);
        }
    }
    part_to_destroy = {};

    /// The replicas are tried in random order, and the ones to which a request has failed recently are the last.
    Strings replicas_to_try = part_to_read.replicas;
    std::shuffle(replicas_to_try.begin(), replicas_to_try.end(), thread_local_rng);
    std::stable_partition(replicas_to_try.begin(), replicas_to_try.end(), [&](const String & name) { return !recently_unreachable.contains(name); });

    String errors;
    for (const auto & name : replicas_to_try)
    {
        const auto * replica = replicas_snapshot->tryGetActive(name);
        if (!replica)
        {
            errors += fmt::format("the replica {} is not working; ", name);
            continue;
        }

        RemotePart part;
        try
        {
            part = openRemotePart(*replica, part_to_read.name);
        }
        catch (...)
        {
            if (shutdown_called)
                throw;

            if (DistributedMergeTreeUnreachableReplicas::isCurrentExceptionAboutConnection())
                recently_unreachable_replicas->add(name);

            const String message = getCurrentExceptionMessage(false);
            LOG_DEBUG(log, "Cannot read the part {} from the replica {}: {}", part_to_read.name, name, message);
            errors += fmt::format("the replica {}: {}; ", name, message);
            continue;
        }

        part.last_used_ms = now_ms;

        std::lock_guard lock(remote_parts_mutex);
        auto [it, inserted] = remote_parts.emplace(part_to_read.name, std::move(part));
        if (!inserted)
            it->second.last_used_ms = now_ms;
        return it->second.part;
    }

    throw Exception(ErrorCodes::NO_REPLICA_HAS_PART,
        "Cannot read the part {} of the table {} from the replicas that have it: {}",
        part_to_read.name, getStorageID().getNameForLogs(), errors.empty() ? "no replica has it" : errors);
}

}
