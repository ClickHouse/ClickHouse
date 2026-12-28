#include <Storages/MergeTree/ReplicatedMergeTreeQueue.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQuorumEntry.h>
#include <Storages/MergeTree/ReplicatedMergeTreeMergeStrategyPicker.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergePredicates/ReplicatedMergeTreeMergePredicate.h>
#include <Storages/MergeTree/Streaming/Subscription/SubscriptionEnrichment.h>
#include <Storages/MergeTree/MutateTask.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Core/BackgroundSchedulePool.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/noexcept_scope.h>
#include <Common/StringUtils.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/formatReadable.h>
#include <Storages/MutationCommands.h>
#include <Interpreters/DatabaseCatalog.h>
#include <base/defines.h>
#include <base/sort.h>
#include <ranges>
#include <shared_mutex>
#include <Poco/Timestamp.h>
#include <Databases/IDatabase.h>

namespace ProfileEvents
{
    extern const Event ZooKeeperWatchTriggeredReplicatedMergeTreeLog;
    extern const Event ZooKeeperWatchTriggeredReplicatedMergeTreeMutations;
}

namespace DB
{

namespace FailPoints
{
    extern const char replicated_queue_pause_before_selecting_entry[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool count_affected_rows_in_mutations;
    extern const MergeTreeSettingsUInt64 max_bytes_to_merge_at_max_space_in_pool;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsUInt64 replicated_max_mutations_in_one_entry;
    extern const MergeTreeSettingsUInt64 max_postpone_time_for_failed_mutations_ms;
    extern const MergeTreeSettingsUInt64 max_postpone_time_for_failed_replicated_fetches_ms;
    extern const MergeTreeSettingsUInt64 max_postpone_time_for_failed_replicated_merges_ms;
    extern const MergeTreeSettingsUInt64 max_postpone_time_for_failed_replicated_tasks_ms;
    extern const MergeTreeSettingsUInt64 replicated_fetches_min_part_level;
    extern const MergeTreeSettingsUInt64 replicated_fetches_min_part_level_timeout_seconds;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNEXPECTED_NODE_IN_ZOOKEEPER;
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
    extern const char rmt_merge_selecting_task_max_part_size[];
}

static bool hasSupportedMetadataMutation(const MutationCommands & commands)
{
    for (const auto & cmd : commands)
        if (AlterConversions::isSupportedMetadataMutation(cmd.type))
            return true;
    return false;
}

/// A mutation applies the patch parts of its partition that are newer than its source part and older than its result part.
static bool isPatchPartAppliedByMutation(
    const MergeTreePartInfo & patch_info, const MergeTreePartInfo & source_part_info, const MergeTreePartInfo & mutated_part_info)
{
    return patch_info.isPatch()
        && patch_info.getOriginalPartitionId() == mutated_part_info.getPartitionId()
        && patch_info.getDataVersion() > source_part_info.getDataVersion()
        && patch_info.getDataVersion() < mutated_part_info.getDataVersion();
}


ReplicatedMergeTreeQueue::ReplicatedMergeTreeQueue(StorageReplicatedMergeTree & storage_, ReplicatedMergeTreeMergeStrategyPicker & merge_strategy_picker_)
    : storage(storage_)
    , merge_strategy_picker(merge_strategy_picker_)
    , format_version(storage.format_version)
    , current_parts(format_version)
    , virtual_parts(format_version)
    , drop_parts(format_version)
{
    zookeeper_path = storage.zookeeper_path;
    replica_path = storage.replica_path;
    logger_name = storage.getStorageID().getFullTableName() + " (ReplicatedMergeTreeQueue)";
    log = getLogger(logger_name);
}

void ReplicatedMergeTreeQueue::clear()
{
    auto locks = lockQueue();
    chassert(future_parts.empty());
    current_parts.clear();
    virtual_parts.clear();
    queue.clear();
    inserts_by_time.clear();
    mutations_by_znode.clear();
    mutations_by_partition.clear();
    /// The queue is reinitialized when the replica is restarted, which interrupts the queries waiting for mutations.
    killed_mutations.clear();
    mutation_pointer.clear();
    mutation_pointer_mtime = 0;
    mutation_pointer_being_written.clear();
    mutation_counters = {};
    num_metadata_mutations_in_map.store(0, std::memory_order_release);
    drop_parts.clear();
    alter_sequence.clear(locks.state_lock);
}

void ReplicatedMergeTreeQueue::setBrokenPartsToEnqueueFetchesOnLoading(Strings && parts_to_fetch)
{
    std::lock_guard lock(state_mutex);
    /// Can be called only before queue initialization
    chassert(broken_parts_to_enqueue_fetches_on_loading.empty());
    chassert(virtual_parts.size() == 0);
    broken_parts_to_enqueue_fetches_on_loading = std::move(parts_to_fetch);
}

void ReplicatedMergeTreeQueue::initialize(zkutil::ZooKeeperPtr zookeeper)
{
    clear();
    std::lock_guard lock(state_mutex);

    LOG_TRACE(log, "Initializing parts in queue");

    /// Get current parts state from zookeeper
    Strings parts = zookeeper->getChildren(replica_path + "/parts");
    for (const auto & part_name : parts)
    {
        LOG_TEST(log, "Adding part {} to current and virtual parts", part_name);
        current_parts.add(part_name, nullptr);
        virtual_parts.add(part_name, nullptr);
    }

    LOG_TRACE(log, "Queue initialized");
}

bool ReplicatedMergeTreeQueue::isVirtualPart(const MergeTreeData::DataPartPtr & data_part) const
{
    std::lock_guard lock(state_mutex);
    auto virtual_part_name = virtual_parts.getContainingPart(data_part->info);
    return !virtual_part_name.empty() && virtual_part_name != data_part->name;
}

bool ReplicatedMergeTreeQueue::isGoingToBeDropped(const MergeTreePartInfo & part_info, MergeTreePartInfo * out_drop_range_info) const
{
    std::lock_guard lock(state_mutex);
    return isGoingToBeDroppedImpl(part_info, out_drop_range_info);
}

std::vector<MergeTreePartInfo> ReplicatedMergeTreeQueue::getCurrentAndQueuedPartInfos() const
{
    std::shared_lock lock(state_mutex);
    auto infos = current_parts.getPartInfos();
    for (const auto & entry : queue)
        for (const auto & part_name : entry->getVirtualPartNames(format_version))
            infos.push_back(MergeTreePartInfo::fromPartName(part_name, format_version));
    return infos;
}

bool ReplicatedMergeTreeQueue::isGoingToBeDroppedImpl(const MergeTreePartInfo & part_info, MergeTreePartInfo * out_drop_range_info) const
{
    String covering_virtual = virtual_parts.getContainingPart(part_info);
    if (!covering_virtual.empty())
    {
        auto covering_virtual_info = MergeTreePartInfo::fromPartName(covering_virtual, format_version);
        if (covering_virtual_info.isFakeDropRangePart())
        {
            if (out_drop_range_info)
                *out_drop_range_info = covering_virtual_info;
            return true;
        }
    }
    return drop_parts.hasDropPart(part_info, out_drop_range_info);
}

bool ReplicatedMergeTreeQueue::checkPartInQueueAndGetSourceParts(const String & part_name, Strings & source_parts) const
{
    std::lock_guard lock(state_mutex);

    bool found = false;
    for (const auto & entry : queue)
    {
        if (entry->new_part_name == part_name && entry->source_parts.size() > source_parts.size())
        {
            source_parts.clear();
            source_parts.insert(source_parts.end(), entry->source_parts.begin(), entry->source_parts.end());
            found = true;
        }
    }

    return found;
}


bool ReplicatedMergeTreeQueue::load(zkutil::ZooKeeperPtr zookeeper)
{
    String queue_path = zkutil::joinZooKeeperPath(replica_path, "queue");
    LOG_DEBUG(log, "Loading queue from {}", queue_path);

    bool updated = false;
    std::optional<time_t> min_unprocessed_insert_time_changed;

    {
        std::lock_guard pull_logs_lock(pull_logs_to_queue_mutex);

        /// Reset batch size on initialization to recover from possible errors of too large batch size.
        current_multi_batch_size = 1;

        std::unordered_set<String> already_loaded_paths;
        {
            std::lock_guard lock(state_mutex);
            for (const LogEntryPtr & log_entry : queue)
                already_loaded_paths.insert(log_entry->znode_name);
        }

        Strings children = zookeeper->getChildren(queue_path);

        size_t removed_entries = std::erase_if(children,
            [&](const String & path)
            {
                return already_loaded_paths.count(path);
            });

        LOG_DEBUG(log, "Having {} queue entries to load, {} entries already loaded.", children.size(), removed_entries);

        ::sort(children.begin(), children.end());

        auto children_num = children.size();
        std::vector<std::string> paths;
        paths.reserve(children_num);

        for (const String & child : children)
            paths.emplace_back(zkutil::joinZooKeeperPath(queue_path, child));

        auto results = zookeeper->get(paths);
        for (size_t i = 0; i < children_num; ++i)
        {
            auto res = results[i];
            LogEntryPtr entry = LogEntry::parse(res.data, res.stat, format_version);
            entry->znode_name = children[i];

            std::lock_guard lock(state_mutex);

            insertUnlocked(entry, min_unprocessed_insert_time_changed, lock);

            updated = true;
        }

        {  /// Mutation pointer is a part of "state" and must be updated with state mutex
            std::lock_guard lock(state_mutex);
            Coordination::Stat mutation_pointer_stat;
            if (zookeeper->tryGet(zkutil::joinZooKeeperPath(replica_path, "mutation_pointer"), mutation_pointer, &mutation_pointer_stat))
                mutation_pointer_mtime = mutation_pointer_stat.mtime / 1000;
        }
    }

    updateTimesInZooKeeper(zookeeper, min_unprocessed_insert_time_changed, {});

    merge_strategy_picker.refreshState();

    LOG_TRACE(log, "Loaded queue");
    return updated;
}


void ReplicatedMergeTreeQueue::createLogEntriesToFetchBrokenParts()
{
    Strings broken_parts;
    {
        std::lock_guard lock(state_mutex);
        broken_parts = broken_parts_to_enqueue_fetches_on_loading;
    }

    /// It will lock state_mutex
    for (const auto & broken_part_name : broken_parts)
        storage.removePartAndEnqueueFetch(broken_part_name, /* storage_init = */true);

    Strings parts_in_zk = storage.getZooKeeper()->getChildren(replica_path + "/parts");

    /// Compute parts_to_fetch: parts that exist in ZooKeeper but don't have
    /// an active containing part locally. These parts are expected to be fetched,
    /// so they should not trigger the paranoid check assertion even if they are
    /// covered by another part in ZooKeeper and missing from disk.
    Strings parts_to_fetch;
    for (const auto & part_name : parts_in_zk)
        if (!storage.getActiveContainingPart(part_name))
            parts_to_fetch.push_back(part_name);

    storage.paranoidCheckForCoveredPartsInZooKeeperOnStart(parts_in_zk, parts_to_fetch);

    std::lock_guard lock(state_mutex);
    /// broken_parts_to_enqueue_fetches_on_loading can be assigned only once on table startup,
    /// so actually no race conditions are possible
    chassert(broken_parts == broken_parts_to_enqueue_fetches_on_loading);
    broken_parts_to_enqueue_fetches_on_loading.clear();
}

void ReplicatedMergeTreeQueue::addDropReplaceIntent(const MergeTreePartInfo & intent)
{
    std::lock_guard lock{state_mutex};
    drop_replace_range_intents.push_back(intent);
}

void ReplicatedMergeTreeQueue::removeDropReplaceIntent(const MergeTreePartInfo & intent)
{
    std::lock_guard lock{state_mutex};
    auto it = std::find(drop_replace_range_intents.begin(), drop_replace_range_intents.end(), intent);
    chassert(it != drop_replace_range_intents.end());
    drop_replace_range_intents.erase(it);
}

bool ReplicatedMergeTreeQueue::isIntersectingWithDropReplaceIntent(
    const LogEntry & entry, const String & part_name, String & out_reason, std::unique_lock<SharedMutex> & /*state_mutex lock*/) const
{
    const auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    for (const auto & intent : drop_replace_range_intents)
    {
        if (!intent.isDisjoint(part_info))
        {
            constexpr auto fmt_string = "Not executing {} of type {} for part {} (actual part {}) "
                                        "because there is a drop or replace intent with part name {}.";
            LOG_INFO(
                LogToStr(out_reason, log),
                fmt_string,
                entry.znode_name,
                entry.type,
                entry.new_part_name,
                part_name,
                intent.getPartNameForLogs());
            return true;
        }
    }
    return false;
}

bool ReplicatedMergeTreeQueue::isMergeOfPatchPartsBlocked(const LogEntry & entry, String & out_reason, std::unique_lock<SharedMutex> & /*state_mutex_lock*/) const
{
    if (entry.type != LogEntry::MERGE_PARTS || !storage.supportsPatchParts())
        return false;

    auto new_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);

    if (!new_part_info.isPatch())
        return false;

    auto source_parts_set = NameSet(entry.source_parts.begin(), entry.source_parts.end());

    for (const auto & merge_entry : queue)
    {
        if (merge_entry->type != LogEntry::MERGE_PARTS)
            continue;

        for (const auto & patch_part : merge_entry->patch_parts)
        {
            if (source_parts_set.contains(patch_part))
            {
                constexpr auto fmt_string = "Not executing log entry {} for patch part {} because source patch part {} is scheduled to be applied in merge for {}.";
                LOG_DEBUG(LogToStr(out_reason, log), fmt_string, entry.znode_name, entry.new_part_name, patch_part, merge_entry->new_part_name);
                return true;
            }
        }
    }

    return false;
}

bool ReplicatedMergeTreeQueue::isDropOfPatchPartBlocked(const LogEntry & entry, String & out_reason, std::unique_lock<SharedMutex> & /*state_mutex_lock*/) const
{
    if (entry.type != LogEntry::DROP_PART || !storage.supportsPatchParts())
        return false;

    auto dropped_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);

    if (!dropped_info.isPatch())
        return false;

    auto original_partition_id = dropped_info.getOriginalPartitionId();

    for (const auto & merge_mutate_entry : queue)
    {
        if (merge_mutate_entry->type != LogEntry::MERGE_PARTS && merge_mutate_entry->type != LogEntry::MUTATE_PART)
            continue;

        auto new_part_info = MergeTreePartInfo::fromPartName(merge_mutate_entry->new_part_name, format_version);

        if (new_part_info.getPartitionId() == original_partition_id && new_part_info.getDataVersion() > dropped_info.getDataVersion())
        {
            constexpr auto fmt_string = "Not executing log entry {} for patch part {} because the merge or mutation (with result part {}) that triggered the drop of the patch part has not been executed yet.";
            LOG_DEBUG(LogToStr(out_reason, log), fmt_string, entry.znode_name, entry.new_part_name, merge_mutate_entry->new_part_name);
            return true;
        }
    }

    return false;
}

bool ReplicatedMergeTreeQueue::havePendingPatchPartsForMutation(
    const LogEntry & entry,
    String & out_reason,
    const CommittingBlocks & committing_blocks,
    std::unique_lock<SharedMutex> & /*state_mutex_lock*/) const
{
    if (entry.type != LogEntry::MUTATE_PART || !storage.supportsPatchParts())
        return false;

    auto new_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);
    auto source_part_info = MergeTreePartInfo::fromPartName(entry.source_parts.at(0), format_version);
    auto data_version = new_part_info.getDataVersion();

    auto it = committing_blocks.find(new_part_info.getPartitionId());

    if (it != committing_blocks.end())
    {
        for (const auto & block : it->second)
        {
            if (block.number > data_version)
                break;

            if (block.op == CommittingBlock::Op::Update)
            {
                constexpr auto fmt_string = "Not executing log entry {} for part {} because lightweight update with data version {} is not committed yet";
                LOG_DEBUG(LogToStr(out_reason, log), fmt_string, entry.znode_name, entry.new_part_name, block.number);
                return true;
            }
        }
    }

    for (const auto & fetch_entry : queue)
    {
        if (fetch_entry->type != LogEntry::GET_PART)
            continue;

        auto fetch_part_info = MergeTreePartInfo::fromPartName(fetch_entry->new_part_name, format_version);
        if (!isPatchPartAppliedByMutation(fetch_part_info, source_part_info, new_part_info))
            continue;

        /// The fetch waits for a DROP_PART that waits for this mutation, so the mutated part is fetched instead.
        String drop_reason;
        if (drop_parts.isAffectedByDropPart(*fetch_entry, drop_reason))
            continue;

        constexpr auto fmt_string = "Not executing log entry {} for part {} because at least one patch part {} is not fetched yet";
        LOG_DEBUG(LogToStr(out_reason, log), fmt_string, entry.znode_name, entry.new_part_name, fetch_part_info.getPartNameForLogs());
        return true;
    }

    return false;
}

String ReplicatedMergeTreeQueue::getPatchPartBlockedByDropPart(const LogEntry & entry) const
{
    if (entry.type != LogEntry::MUTATE_PART || !storage.supportsPatchParts())
        return {};

    auto new_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);
    auto source_part_info = MergeTreePartInfo::fromPartName(entry.source_parts.at(0), format_version);
    std::shared_lock lock(state_mutex);

    for (const auto & fetch_entry : queue)
    {
        if (fetch_entry->type != LogEntry::GET_PART)
            continue;

        auto fetch_part_info = MergeTreePartInfo::fromPartName(fetch_entry->new_part_name, format_version);
        String drop_reason;
        if (isPatchPartAppliedByMutation(fetch_part_info, source_part_info, new_part_info)
            && drop_parts.isAffectedByDropPart(*fetch_entry, drop_reason))
            return fetch_entry->new_part_name;
    }

    return {};
}

void ReplicatedMergeTreeQueue::insertUnlocked(
    const LogEntryPtr & entry, std::optional<time_t> & min_unprocessed_insert_time_changed,
    std::lock_guard<SharedMutex> & state_lock)
{
    auto entry_virtual_parts = entry->getVirtualPartNames(format_version);

    LOG_TRACE(log, "Insert entry {} to queue with type {}", entry->znode_name, entry->getDescriptionForLogs(format_version));

    for (const String & virtual_part_name : entry_virtual_parts)
    {
        virtual_parts.add(virtual_part_name, nullptr);

        /// Don't add drop range parts to mutations
        /// they don't produce any useful parts
        /// Note: DROP_PART does not have virtual parts
        auto part_info = MergeTreePartInfo::fromPartName(virtual_part_name, format_version);
        if (part_info.isFakeDropRangePart())
            continue;

        addPartToMutations(virtual_part_name, part_info);
    }

    if (entry->type == LogEntry::MUTATE_PART)
    {
        auto source_part_name = entry->source_parts.at(0);
        auto part_info = MergeTreePartInfo::fromPartName(source_part_name, format_version);
        auto new_part_info = MergeTreePartInfo::fromPartName(entry->new_part_name, format_version);
        addPartInProgressToMutations(source_part_name, part_info, new_part_info);
    }

    if (entry->type == LogEntry::DROP_PART)
    {
        /// DROP PART remove parts, so we remove it from virtual parts to
        /// preserve invariant virtual_parts = current_parts + queue.
        /// Also remove it from parts_to_do to avoid intersecting parts in parts_to_do
        /// if fast replica will execute DROP PART and assign a merge that contains dropped blocks.
        drop_parts.addDropPart(entry);
        String drop_part_name = *entry->getDropRange(format_version);
        virtual_parts.removePartAndCoveredParts(drop_part_name);
        removeCoveredPartsFromMutations(drop_part_name, /*remove_part = */ true, /*remove_covered_parts = */ true);
    }

    /// Put 'DROP PARTITION' entries at the beginning of the queue not to make superfluous fetches of parts that will be eventually deleted
    if (entry->getDropRange(format_version))
        queue.push_front(entry);
    else
        queue.push_back(entry);

    if (entry->type == LogEntry::GET_PART || entry->type == LogEntry::ATTACH_PART)
    {
        inserts_by_time.insert(entry);

        if (entry->create_time && (!min_unprocessed_insert_time || entry->create_time < min_unprocessed_insert_time))
        {
            min_unprocessed_insert_time.store(entry->create_time, std::memory_order_relaxed);
            min_unprocessed_insert_time_changed = min_unprocessed_insert_time;
        }
    }
    if (entry->type == LogEntry::ALTER_METADATA)
    {
        LOG_TRACE(log, "Adding alter metadata version {} to the queue", entry->alter_version);
        alter_sequence.addMetadataAlter(entry->alter_version, state_lock);
    }
}


void ReplicatedMergeTreeQueue::insert(zkutil::ZooKeeperPtr zookeeper, LogEntryPtr & entry)
{
    std::optional<time_t> min_unprocessed_insert_time_changed;

    {
        std::lock_guard lock(state_mutex);
        insertUnlocked(entry, min_unprocessed_insert_time_changed, lock);
    }

    updateTimesInZooKeeper(zookeeper, min_unprocessed_insert_time_changed, {});
}


void ReplicatedMergeTreeQueue::updateStateOnQueueEntryRemoval(
    const LogEntryPtr & entry,
    bool is_successful,
    std::optional<time_t> & min_unprocessed_insert_time_changed,
    std::optional<time_t> & max_processed_insert_time_changed,
    std::unique_lock<SharedMutex> & state_lock)
{

    auto entry_virtual_parts = entry->getVirtualPartNames(format_version);
    LOG_TEST(log, "Removing {} entry {} from queue with type {}",
             is_successful ? "successful" : "unsuccessful",
             entry->znode_name, entry->getDescriptionForLogs(format_version));
    /// Update insert times.
    if (entry->type == LogEntry::GET_PART || entry->type == LogEntry::ATTACH_PART)
    {
        inserts_by_time.erase(entry);

        if (inserts_by_time.empty())
        {
            min_unprocessed_insert_time.store(0, std::memory_order_relaxed);
            min_unprocessed_insert_time_changed = min_unprocessed_insert_time;
        }
        else if ((*inserts_by_time.begin())->create_time > min_unprocessed_insert_time)
        {
            min_unprocessed_insert_time.store((*inserts_by_time.begin())->create_time, std::memory_order_relaxed);
            min_unprocessed_insert_time_changed = min_unprocessed_insert_time;
        }

        if (entry->create_time > max_processed_insert_time)
        {
            max_processed_insert_time.store(entry->create_time, std::memory_order_relaxed);
            max_processed_insert_time_changed = max_processed_insert_time;
        }
    }

    if (is_successful)
    {
        if (!entry->actual_new_part_name.empty())
        {
            LOG_TEST(log, "Entry {} has actual new part name {}, removing it from mutations", entry->znode_name, entry->actual_new_part_name);
            /// We don't add bigger fetched part to current_parts because we
            /// have an invariant `virtual_parts` = `current_parts` + `queue`.
            ///
            /// But we remove covered parts from mutations, because we actually
            /// have replacing part.
            ///
            /// NOTE actual_new_part_name is very confusing and error-prone. This approach must be fixed.
            removeCoveredPartsFromMutations(entry->actual_new_part_name, /*remove_part = */ false, /*remove_covered_parts = */ true);
        }
        for (const auto & actual_part : entry->replace_range_actual_new_part_names)
        {
            LOG_TEST(log, "Entry {} has actual new part name {}, removing it from mutations", entry->znode_name, actual_part);
            removeCoveredPartsFromMutations(actual_part, /*remove_part = */ false, /*remove_covered_parts = */ true);
        }

        LOG_TEST(log, "Adding parts [{}] to current parts", fmt::join(entry_virtual_parts, ", "));

        for (const String & virtual_part_name : entry_virtual_parts)
        {
            bool added = current_parts.add(virtual_part_name, nullptr);

            /// If the part was not added to current_parts (because a covering part already exists),
            /// then it is obsolete and should also be removed from mutations' parts_to_do.
            /// Otherwise, only remove parts covered by this new part.
            /// This prevents phantom entries in parts_to_do when e.g. PartCheckThread re-enqueues
            /// a GET_PART for an already-mutated part: addPartToMutations re-adds it, but the
            /// subsequent removePartsCoveredBy does not remove the part itself, leaving the mutation stuck.
            removeCoveredPartsFromMutations(virtual_part_name, /*remove_part = */ !added, /*remove_covered_parts = */ true);
        }

        if (auto drop_range_part_name = entry->getDropRange(format_version))
        {
            if (entry->type == LogEntry::DROP_PART)
            {
                /// DROP PART doesn't have virtual parts so remove from current
                /// parts all covered parts.
                LOG_TEST(log, "Removing DROP_PART from current parts {}", *drop_range_part_name);
                current_parts.removePartAndCoveredParts(*drop_range_part_name);
                drop_parts.removeDropPart(entry);
            }
            else
            {
                LOG_TEST(log, "Removing DROP_RANGE from current and virtual parts {}", *drop_range_part_name);
                current_parts.remove(*drop_range_part_name);
                virtual_parts.remove(*drop_range_part_name);
            }

            /// NOTE: we don't need to remove part/covered parts from mutations (removeCoveredPartsFromMutations()) here because:
            /// - for DROP PART we have this during inserting to queue (see insertUnlocked())
            /// - for DROP PARTITION we have this in the loop above (when we adding parts to current_parts)
        }

        if (entry->type == LogEntry::ALTER_METADATA)
        {
            LOG_TRACE(log, "Finishing metadata alter with version {}", entry->alter_version);
            alter_sequence.finishMetadataAlter(entry->alter_version, state_lock);
        }

        if (entry->type == LogEntry::MUTATE_PART)
        {
            auto source_part_name = entry->source_parts.at(0);
            auto part_info = MergeTreePartInfo::fromPartName(source_part_name, format_version);
            auto new_part_info = MergeTreePartInfo::fromPartName(entry->new_part_name, format_version);
            removePartInProgressFromMutations(source_part_name, part_info, new_part_info);
        }
    }
    else
    {
        if (entry->type == LogEntry::DROP_PART)
        {
            drop_parts.removeDropPart(entry);
        }

        LOG_TEST(log, "Removing unsuccessful entry {} virtual parts [{}]", entry->znode_name, fmt::join(entry_virtual_parts, ", "));

        for (const String & virtual_part_name : entry_virtual_parts)
        {
            /// This part will never appear, so remove it from virtual parts
            virtual_parts.remove(virtual_part_name);

            /// Because execution of the entry is unsuccessful,
            /// `virtual_part_name` will never appear so we won't need to mutate
            /// it.
            removeCoveredPartsFromMutations(virtual_part_name, /*remove_part = */ true, /*remove_covered_parts = */ false);
        }
    }
}


void ReplicatedMergeTreeQueue::removeCoveredPartsFromMutations(const String & part_name, bool remove_part, bool remove_covered_parts)
{
    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);

    LOG_TEST(log, "Removing part {} from mutations (remove_part: {}, remove_covered_parts: {})", part_name, remove_part, remove_covered_parts);

    auto in_partition = mutations_by_partition.find(part_info.getPartitionId());
    if (in_partition == mutations_by_partition.end())
        return;

    bool some_mutations_are_probably_done = false;

    for (auto & it : in_partition->second)
    {
        MutationStatus & status = *it.second;

        if (remove_part && remove_covered_parts)
            status.parts_to_do.removePartAndCoveredParts(part_name);
        else if (remove_covered_parts)
            status.parts_to_do.removePartsCoveredBy(part_name);
        else if (remove_part)
            status.parts_to_do.remove(part_name);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Called remove part from mutations, but nothing removed");

        if (status.parts_to_do.size() == 0)
            some_mutations_are_probably_done = true;

        if (!status.latest_failed_part.empty() && part_info.contains(status.latest_failed_part_info))
        {
            status.latest_failed_part.clear();
            status.latest_failed_part_info = MergeTreePartInfo();
            status.latest_fail_time = 0;
            status.latest_fail_reason.clear();
            status.latest_fail_error_code_name.clear();
        }
    }

    if (some_mutations_are_probably_done)
        storage.mutations_finalizing_task->schedule();
}

void ReplicatedMergeTreeQueue::addPartToMutations(const String & part_name, const MergeTreePartInfo & part_info)
{
    LOG_TEST(log, "Adding part {} to mutations", part_name);
    chassert(!part_info.isFakeDropRangePart());

    auto in_partition = mutations_by_partition.find(part_info.getPartitionId());
    if (in_partition == mutations_by_partition.end())
        return;

    auto from_it = in_partition->second.upper_bound(part_info.getDataVersion());
    for (auto it = from_it; it != in_partition->second.end(); ++it)
    {
        MutationStatus & status = *it->second;
        status.parts_to_do.add(part_name);
    }
}

void ReplicatedMergeTreeQueue::addPartInProgressToMutations(const String & part_name, const MergeTreePartInfo & part_info, const MergeTreePartInfo & new_part_info)
{
    LOG_TEST(log, "Adding part in progress {} to mutations", part_name);

    auto in_partition = mutations_by_partition.find(part_info.getPartitionId());
    if (in_partition == mutations_by_partition.end())
        return;

    auto from_it = in_partition->second.upper_bound(part_info.getDataVersion());
    auto to_it = in_partition->second.upper_bound(new_part_info.getMutationVersion());
    for (auto it = from_it; it != to_it; ++it)
    {
        MutationStatus & status = *it->second;
        status.parts_in_progress.add(part_name);
    }
}

void ReplicatedMergeTreeQueue::removePartInProgressFromMutations(const String & part_name, const MergeTreePartInfo & part_info, const MergeTreePartInfo & new_part_info)
{
    LOG_TEST(log, "Removing part in progress {} from mutations", part_name);

    auto in_partition = mutations_by_partition.find(part_info.getPartitionId());
    if (in_partition == mutations_by_partition.end())
        return;

    auto from_it = in_partition->second.upper_bound(part_info.getDataVersion());
    auto to_it = in_partition->second.upper_bound(new_part_info.getMutationVersion());
    for (auto it = from_it; it != to_it; ++it)
    {
        MutationStatus & status = *it->second;
        status.parts_in_progress.remove(part_name);
    }
}

void ReplicatedMergeTreeQueue::addPartsPostponeReasons(const String & part_name, const String & postpone_reason) const
{
    std::lock_guard lock(state_mutex);
    current_parts_postpone_reasons[part_name] = postpone_reason;
}

void ReplicatedMergeTreeQueue::clearPartsPostponeReasons() const
{
    std::lock_guard lock(state_mutex);
    current_parts_postpone_reasons.clear();
}

void ReplicatedMergeTreeQueue::updateTimesInZooKeeper(
    zkutil::ZooKeeperPtr zookeeper,
    std::optional<time_t> min_unprocessed_insert_time_changed,
    std::optional<time_t> max_processed_insert_time_changed) const
{
    /// Here there can be a race condition (with different remove at the same time)
    ///  because we update times in ZooKeeper with unlocked mutex, while these times may change.
    /// Consider it unimportant (for a short time, ZK will have a slightly different time value).

    Coordination::Requests ops;

    if (min_unprocessed_insert_time_changed)
        ops.emplace_back(zkutil::makeSetRequest(
            replica_path + "/min_unprocessed_insert_time", toString(*min_unprocessed_insert_time_changed), -1));

    if (max_processed_insert_time_changed)
        ops.emplace_back(zkutil::makeSetRequest(
            replica_path + "/max_processed_insert_time", toString(*max_processed_insert_time_changed), -1));

    if (!ops.empty())
    {
        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);

        if (code != Coordination::Error::ZOK)
            LOG_ERROR(log, "Couldn't set value of nodes for insert times "
                           "({}/min_unprocessed_insert_time, max_processed_insert_time): {}. "
                           "This shouldn't happen often.", replica_path, code);
    }
}


void ReplicatedMergeTreeQueue::removeProcessedEntry(zkutil::ZooKeeperPtr zookeeper, LogEntryPtr & entry)
{
    std::optional<time_t> min_unprocessed_insert_time_changed;
    std::optional<time_t> max_processed_insert_time_changed;

    bool found = false;
    bool need_remove_from_zk = true;
    size_t queue_size = 0;

    /// First remove from memory then from ZooKeeper
    {
        std::unique_lock lock(state_mutex);
        if (entry->removed_by_other_entry)
        {
            need_remove_from_zk = false;
            queue_size = queue.size();
        }
        else
        {
            /// Remove the job from the queue in the RAM.
            /// You can not just refer to a pre-saved iterator, because someone else might be able to delete the task.
            /// Why do we view the queue from the end?
            ///  - because the task for execution first is moved to the end of the queue, so that in case of failure it remains at the end.
            for (Queue::iterator it = queue.end(); it != queue.begin();)
            {
                --it;

                if (*it == entry)
                {
                    found = true;
                    updateStateOnQueueEntryRemoval(
                            entry, /* is_successful = */ true,
                            min_unprocessed_insert_time_changed, max_processed_insert_time_changed, lock);

                    queue.erase(it);
                    queue_size = queue.size();
                    break;
                }
            }
        }
    }

    if (!found && need_remove_from_zk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't find {} in the memory queue. It is a bug. Entry: {}",
                                                      entry->znode_name, entry->toString());
    notifySubscribers(queue_size, &(entry->znode_name));

    if (!need_remove_from_zk)
        return;

    auto code = zookeeper->tryRemove(zkutil::joinZooKeeperPath(replica_path, "queue", entry->znode_name));
    if (code != Coordination::Error::ZOK)
        LOG_ERROR(log, "Couldn't remove {}/queue/{}: {}. This shouldn't happen often.", replica_path, entry->znode_name, code);

    updateTimesInZooKeeper(zookeeper, min_unprocessed_insert_time_changed, max_processed_insert_time_changed);
}

bool ReplicatedMergeTreeQueue::removeFailedQuorumPart(const MergeTreePartInfo & part_info)
{
    chassert(part_info.level == 0);
    std::lock_guard lock(state_mutex);
    return virtual_parts.remove(part_info);
}

std::pair<int32_t, int32_t> ReplicatedMergeTreeQueue::pullLogsToQueue(zkutil::ZooKeeperPtr zookeeper, Coordination::WatchCallbackPtr watch_callback, PullLogsReason reason)
{
    std::lock_guard lock(pull_logs_to_queue_mutex);

    if (reason != LOAD && reason != FIX_METADATA_VERSION)
    {
        /// It's totally ok to load queue on readonly replica (that's what RestartingThread does on initialization).
        /// It's ok if replica became readonly due to connection loss after we got current zookeeper (in this case zookeeper must be expired).
        /// And it's ok if replica became readonly after shutdown.
        /// In other cases it's likely that someone called pullLogsToQueue(...) when queue is not initialized yet by RestartingThread.
        bool not_completely_initialized = storage.is_readonly && !zookeeper->expired() && !storage.shutdown_prepared_called;
        if (not_completely_initialized)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Tried to pull logs to queue (reason: {}) on readonly replica {}, it's a bug",
                            reason, storage.getStorageID().getNameForLogs());
    }

    if (pull_log_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Log pulling is cancelled");

    auto log_pointer_future = zookeeper->asyncGet(zkutil::joinZooKeeperPath(replica_path, "log_pointer"));

    /// The version of "/log" is modified when new entries to merge/mutate/drop appear.
    Coordination::Stat stat;
    Strings log_entries = zookeeper->getChildrenWatch(
        zkutil::joinZooKeeperPath(zookeeper_path, "log"),
        &stat,
        Coordination::WatchCallbackPtrOrEventPtr{watch_callback, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeLog});

    String index_str = log_pointer_future.get().data;
    UInt64 index = 0;

    /// We update mutations after we have loaded the list of log entries, but before we insert them
    /// in the queue.
    /// With this we ensure that if you read the log state L1 and then the state of mutations M1,
    /// then L1 "happened-before" M1.
    int32_t mutations_version = updateMutations(zookeeper);

    if (index_str.empty())
    {
        /// If we do not already have a pointer to the log, put a pointer to the first entry in it.
        index = log_entries.empty() ? 0 : parse<UInt64>(std::min_element(log_entries.begin(), log_entries.end())->substr(strlen("log-")));

        zookeeper->set(zkutil::joinZooKeeperPath(replica_path, "log_pointer"), toString(index));
    }
    else
    {
        index = parse<UInt64>(index_str);
    }

    String min_log_entry = "log-" + padIndex(index);

    /// Multiple log entries that must be copied to the queue.

    std::erase_if(log_entries, [&min_log_entry](const String & entry) { return entry < min_log_entry; });

    if (!log_entries.empty())
    {
        ::sort(log_entries.begin(), log_entries.end());

        for (size_t entry_idx = 0, num_entries = log_entries.size(); entry_idx < num_entries;)
        {
            auto begin = log_entries.begin() + entry_idx;
            auto end = entry_idx + current_multi_batch_size >= log_entries.size()
                ? log_entries.end()
                : (begin + current_multi_batch_size);
            auto last = end - 1;

            /// Increment entry_idx before batch size increase (we copied at most current_multi_batch_size entries)
            entry_idx += current_multi_batch_size;

            /// Increase the batch size exponentially, so it will saturate to MAX_MULTI_OPS.
            if (current_multi_batch_size < MAX_MULTI_OPS)
                current_multi_batch_size = std::min<size_t>(MAX_MULTI_OPS, current_multi_batch_size * 2);

            String last_entry = *last;
            if (!startsWith(last_entry, "log-"))
                throw Exception(ErrorCodes::UNEXPECTED_NODE_IN_ZOOKEEPER, "Error in zookeeper data: unexpected node {} in {}/log",
                    last_entry, zookeeper_path);

            UInt64 last_entry_index = parse<UInt64>(last_entry.substr(strlen("log-")));

            LOG_DEBUG(log, "Pulling {} entries to queue: {} - {}", (end - begin), *begin, *last);

            Strings get_paths;
            get_paths.reserve(end - begin);

            for (auto it = begin; it != end; ++it)
                get_paths.emplace_back(zkutil::joinZooKeeperPath(zookeeper_path, "log", *it));

            /// Simultaneously add all new entries to the queue and move the pointer to the log.

            Coordination::Requests ops;
            std::vector<LogEntryPtr> copied_entries;
            copied_entries.reserve(end - begin);

            std::optional<time_t> min_unprocessed_insert_time_changed;

            auto get_results = zookeeper->get(get_paths);
            auto get_num = get_results.size();
            for (size_t i = 0; i < get_num; ++i)
            {
                auto res = get_results[i];

                copied_entries.emplace_back(LogEntry::parse(res.data, res.stat, format_version));

                ops.emplace_back(zkutil::makeCreateRequest(
                    zkutil::joinZooKeeperPath(replica_path, "queue/queue-"), res.data, zkutil::CreateMode::PersistentSequential));

                const auto & entry = *copied_entries.back();
                if (entry.type == LogEntry::GET_PART || entry.type == LogEntry::ATTACH_PART)
                {
                    std::lock_guard state_lock(state_mutex);
                    if (entry.create_time && (!min_unprocessed_insert_time || entry.create_time < min_unprocessed_insert_time))
                    {
                        min_unprocessed_insert_time.store(entry.create_time, std::memory_order_relaxed);
                        min_unprocessed_insert_time_changed = min_unprocessed_insert_time;
                    }
                }
            }

            ops.emplace_back(zkutil::makeSetRequest(
                zkutil::joinZooKeeperPath(replica_path, "log_pointer"), toString(last_entry_index + 1), -1));

            if (min_unprocessed_insert_time_changed)
                ops.emplace_back(zkutil::makeSetRequest(
                    zkutil::joinZooKeeperPath(replica_path, "min_unprocessed_insert_time"), toString(*min_unprocessed_insert_time_changed), -1));

            auto responses = zookeeper->multi(ops, /* check_session_valid */ true);

            /// Now we have successfully updated the queue in ZooKeeper. Update it in RAM.

            try
            {
                std::lock_guard state_lock(state_mutex);

                for (size_t copied_entry_idx = 0, num_copied_entries = copied_entries.size(); copied_entry_idx < num_copied_entries; ++copied_entry_idx)
                {
                    String path_created = dynamic_cast<const Coordination::CreateResponse &>(*responses[copied_entry_idx]).path_created;
                    copied_entries[copied_entry_idx]->znode_name = path_created.substr(path_created.find_last_of('/') + 1);

                    std::optional<time_t> unused = false;
                    insertUnlocked(copied_entries[copied_entry_idx], unused, state_lock);
                }

                last_queue_update = time(nullptr);
            }
            catch (...)
            {
                tryLogCurrentException(log);
                /// If it fails, the data in RAM is incorrect. In order to avoid possible further corruption of data in ZK, we will kill ourselves.
                /// This is possible only if there is an unknown logical error.
                std::terminate();
            }

            if (!copied_entries.empty())
            {
                LOG_DEBUG(log, "Pulled {} entries to queue.", copied_entries.size());
                merge_strategy_picker.refreshState();
            }
        }

        storage.background_operations_assignee.trigger();
    }

    return std::pair{stat.version, mutations_version};
}


namespace
{


/// Simplified representation of queue entry. Contain two sets
/// 1) Which parts we will receive after entry execution
/// 2) Which parts we will drop/remove after entry execution
///
/// We use this representation to understand which parts mutation actually have to mutate.
struct QueueEntryRepresentation
{
    /// The name is stored rather than derived on demand: that is impossible in the V0 name format.
    struct NamedPartInfo
    {
        MergeTreePartInfo info;
        String name;
    };

    std::vector<NamedPartInfo> produced_parts;
    std::vector<MergeTreePartInfo> dropped_parts;
};

using PartitionQueueRepresentation = std::unordered_map<std::string, QueueEntryRepresentation>;

/// Produce a map from queue znode name to simplified entry representation.
PartitionQueueRepresentation getQueueRepresentation(const std::list<ReplicatedMergeTreeLogEntryPtr> & entries, MergeTreeDataFormatVersion format_version)
{
    using LogEntryType = ReplicatedMergeTreeLogEntryData::Type;
    std::unordered_map<std::string, QueueEntryRepresentation> representations_by_znode;

    for (const auto & entry : entries)
    {
        const auto & znode_name = entry->znode_name;
        switch (entry->type)
        {
            /// explicitly specify all types of entries without default, so if
            /// someone decide to add new type it will produce a compiler warning (error in our case)
            case LogEntryType::GET_PART:
            case LogEntryType::ATTACH_PART:
            case LogEntryType::MERGE_PARTS:
            case LogEntryType::MUTATE_PART:
            {
                representations_by_znode[znode_name].produced_parts.push_back(
                    {MergeTreePartInfo::fromPartName(entry->new_part_name, format_version), entry->new_part_name});
                break;
            }
            case LogEntryType::REPLACE_RANGE:
            {
                /// Quite tricky entry, it both produce and drop parts (in some cases)
                const auto & new_parts = entry->replace_range_entry->new_part_names;
                auto & produced_parts = representations_by_znode[znode_name].produced_parts;

                produced_parts.reserve(produced_parts.size() + new_parts.size());
                for (const auto & new_part : new_parts)
                {
                    produced_parts.push_back({MergeTreePartInfo::fromPartName(new_part, format_version), new_part});
                }

                if (auto drop_range = entry->getDropRange(format_version))
                {
                    auto & dropped_parts = representations_by_znode[znode_name].dropped_parts;
                    dropped_parts.push_back(MergeTreePartInfo::fromPartName(*drop_range, format_version));
                }
                break;
            }
            case LogEntryType::DROP_RANGE:
            case LogEntryType::DROP_PART:
            {
                representations_by_znode[znode_name].dropped_parts.push_back(MergeTreePartInfo::fromPartName(entry->new_part_name, format_version));
                break;
            }
            /// These entries don't produce/drop any parts
            case LogEntryType::EMPTY:
            case LogEntryType::ALTER_METADATA:
            case LogEntryType::CLEAR_INDEX:
            case LogEntryType::CLEAR_COLUMN:
            case LogEntryType::SYNC_PINNED_PART_UUIDS:
            case LogEntryType::CLONE_PART_FROM_SHARD:
            {
                break;
            }
        }
    }

    PartitionQueueRepresentation representations_by_partition;
    for (auto & [_, entry_representation] : representations_by_znode)
    {
        for (auto & part_to_drop_info : entry_representation.dropped_parts)
        {
            const auto partiton_id = part_to_drop_info.getPartitionId();
            representations_by_partition[partiton_id].dropped_parts.push_back(std::move(part_to_drop_info));
        }

        for (auto & part_to_add : entry_representation.produced_parts)
        {
            const auto partiton_id = part_to_add.info.getPartitionId();
            representations_by_partition[partiton_id].produced_parts.push_back(std::move(part_to_add));
        }
    }
    return representations_by_partition;
}

/// Try to understand which part we need to mutate to finish mutation. In ReplicatedQueue we have two sets of parts:
/// current parts -- set of parts which we actually have (on disk)
/// virtual parts -- set of parts which we will have after we will execute our queue
///
/// From the first glance it can sound that these two sets should be enough to understand which parts we have to mutate
/// to finish mutation but it's not true:
/// 1) Obviously we cannot rely on current_parts because we can have stale state (some parts are absent, some merges not finished).
///    We also have to account parts which we will get after queue execution.
/// 2) But we cannot rely on virtual_parts for this, because they contain parts which we will get after we have executed our queue.
///    So if we need to execute mutation 0000000001 for part all_0_0_0 and we have already pulled entry
///    to mutate this part into own queue our virtual parts will contain part all_0_0_0_1, not part all_0_0_0.
///
/// To avoid such issues we simply traverse all entries in queue in order and applying diff (add parts/remove parts) to current parts
/// if they could be affected by mutation. Such approach is expensive but we do it only once since we get the mutation.
/// After that we just update parts_to_do for each mutation when pulling entries into our queue (addPartToMutations, removePartFromMutations).
ActiveDataPartSet getPartNamesToMutate(
    const ReplicatedMergeTreeMutationEntry & mutation, const ActiveDataPartSet & current_parts,
    const PartitionQueueRepresentation & queue_representation, MergeTreeDataFormatVersion format_version)
{
    ActiveDataPartSet result(format_version);
    /// Traverse mutation by partition
    for (const auto & [partition_id, block_num] : mutation.block_numbers)
    {
        /// Note that we cannot simply count all parts to mutate using getPartsCoveredBy(appropriate part_info)
        /// because they are not consecutive in `parts`.
        MergeTreePartInfo covering_part_info(
            partition_id, 0, block_num, MergeTreePartInfo::MAX_LEVEL, MergeTreePartInfo::MAX_BLOCK_NUMBER);

        /// First of all add all affected current_parts
        for (const String & covered_part_name : current_parts.getPartsCoveredBy(covering_part_info))
        {
            auto part_info = MergeTreePartInfo::fromPartName(covered_part_name, current_parts.getFormatVersion());
            if (part_info.getDataVersion() < block_num)
                result.add(covered_part_name);
        }

        /// Traverse queue and update affected current_parts
        if (!queue_representation.contains(partition_id))
            continue;

        /// First we have to drop something if entry drop parts
        for (const auto & part_to_drop_info : queue_representation.at(partition_id).dropped_parts)
        {
            result.removePartAndCoveredParts(part_to_drop_info);
        }

        /// After we have to add parts if entry adds them
        for (const auto & part_to_add : queue_representation.at(partition_id).produced_parts)
        {
            if (part_to_add.info.getDataVersion() < block_num)
            {
                result.add(part_to_add.info, part_to_add.name);
            }
        }
    }

    return result;
}

}

int32_t ReplicatedMergeTreeQueue::updateMutations(zkutil::ZooKeeperPtr zookeeper, Coordination::WatchCallbackPtr watch_callback)
{
    if (pull_log_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Log pulling is cancelled");

    std::lock_guard lock(update_mutations_mutex);

    Coordination::Stat mutations_stat;
    Strings entries_in_zk = zookeeper->getChildrenWatch(
        zkutil::joinZooKeeperPath(zookeeper_path, "mutations"),
        &mutations_stat,
        Coordination::WatchCallbackPtrOrEventPtr{watch_callback, ProfileEvents::ZooKeeperWatchTriggeredReplicatedMergeTreeMutations});
    StringSet entries_in_zk_set(entries_in_zk.begin(), entries_in_zk.end());

    /// Compare with the local state, delete obsolete entries and determine which new entries to load.
    Strings entries_to_load;
    bool some_active_mutations_were_killed = false;
    {
        std::lock_guard state_lock(state_mutex);

        for (auto it = mutations_by_znode.begin(); it != mutations_by_znode.end();)
        {
            const ReplicatedMergeTreeMutationEntry & entry = *it->second.entry;
            if (!entries_in_zk_set.contains(entry.znode_name))
            {
                if (!it->second.is_done)
                {
                    LOG_DEBUG(log, "Removing killed mutation {} from local state.", entry.znode_name);
                    some_active_mutations_were_killed = true;
                    if (isRemovedMutationKilled(it->second))
                        rememberKilledMutation(entry.znode_name);
                    if (entry.isAlterMutation())
                    {
                        LOG_DEBUG(log, "Removed alter {} because mutation {} were killed.", entry.alter_version, entry.znode_name);
                        alter_sequence.finishDataAlter(entry.alter_version, state_lock);
                    }
                }
                else
                    LOG_DEBUG(log, "Removing obsolete mutation {} from local state.", entry.znode_name);

                for (const auto & partition_and_block_num : entry.block_numbers)
                {
                    auto & in_partition = mutations_by_partition[partition_and_block_num.first];
                    in_partition.erase(partition_and_block_num.second);
                    if (in_partition.empty())
                        mutations_by_partition.erase(partition_and_block_num.first);
                }

                if (hasSupportedMetadataMutation(entry.commands))
                    num_metadata_mutations_in_map.fetch_sub(1, std::memory_order_release);

                if (!it->second.is_done)
                {
                    const auto commands = entry.commands;
                    it = mutations_by_znode.erase(it);
                    decrementMutationsCounters(mutation_counters, commands);
                }
                else
                    it = mutations_by_znode.erase(it);
            }
            else
                ++it;
        }

        for (const String & znode : entries_in_zk_set)
        {
            if (!mutations_by_znode.contains(znode))
                entries_to_load.push_back(znode);
        }
    }

    if (some_active_mutations_were_killed)
        storage.background_operations_assignee.trigger();

    if (!entries_to_load.empty())
    {
        LOG_INFO(log, "Loading {} mutation entries: {} - {}", toString(entries_to_load.size()), entries_to_load.front(), entries_to_load.back());

        std::vector<String> entry_paths;
        entry_paths.reserve(entries_to_load.size());

        for (const String & entry : entries_to_load)
            entry_paths.emplace_back(zkutil::joinZooKeeperPath(zookeeper_path, "mutations", entry));

        auto entries = zookeeper->tryGet(entry_paths);

        /// Not `ReplicatedMergeTreeMutationEntryPtr`: the partitions of the scoped commands are
        /// resolved on the entries below, before they are published to the queue's state.
        std::vector<std::shared_ptr<ReplicatedMergeTreeMutationEntry>> new_mutations;
        for (size_t i = 0; i < entries_to_load.size(); ++i)
        {
            const auto & maybe_response = entries[i];
            if (maybe_response.error != Coordination::Error::ZOK)
            {
                chassert(maybe_response.error == Coordination::Error::ZNONODE);
                /// It's ok if it happened on server startup or table creation and replica loads all mutation entries.
                /// It's also ok if mutation was killed.
                LOG_WARNING(log, "Cannot get mutation node {} ({}), probably it was concurrently removed", entries_to_load[i], maybe_response.error);
                continue;
            }
            new_mutations.push_back(std::make_shared<ReplicatedMergeTreeMutationEntry>(
                ReplicatedMergeTreeMutationEntry::parse(maybe_response.data, entries_to_load[i])));
        }

        /** Resolve the partitions of the commands that name some, so that the per-part selection of the
          * on-the-fly commands can keep such a command out of the partitions it does not name. Done here,
          * once per entry, and not while a storage snapshot is built: a partition expression is arbitrary
          * user SQL and must not be evaluated on the read path.
          *
          * The submitting replica already replaced every partition expression of an entry with the
          * `ID '...'` it resolved to (`StorageReplicatedMergeTree::mutate`), so for such an entry this
          * evaluates nothing - no user SQL runs under `update_mutations_mutex` - and every replica gets
          * the same partitions. Only an entry created by an older version may still carry an expression;
          * it is left unresolved and not evaluated here.
          */
        for (const auto & entry : new_mutations)
            storage.resolvePartitionIdsOfScopedCommands(entry->commands, storage.getContext(), /* only_pinned = */ true);

        bool some_mutations_are_probably_done = false;
        {
            std::lock_guard state_lock(state_mutex);

            auto queue_representation = getQueueRepresentation(queue, format_version);

            for (const std::shared_ptr<ReplicatedMergeTreeMutationEntry> & entry : new_mutations)
            {
                auto & mutation = mutations_by_znode.emplace(entry->znode_name, MutationStatus(entry, format_version)).first->second;

                /// A mutation not newer than `mutation_pointer` is already finished on this replica: it is loaded again
                /// when the table is attached (e.g. on server startup). Mark it done right away instead of waiting for
                /// `tryFinalizeMutations`, otherwise `system.mutations` shows a finished mutation as not done.
                const bool is_already_done = entry->znode_name <= mutation_pointer;
                if (is_already_done)
                {
                    /// `tryFinalizeMutations` skips done mutations, so this also finishes the data stage of the alter.
                    /// `alter_sequence` is not reset by `clear`, so after a replica restart (e.g. a lost Keeper session
                    /// right after the pointer was written) it may still wait for this alter, postponing later ones.
                    markMutationDoneByPointer(entry->znode_name, mutation, state_lock);
                }
                else
                {
                    incrementMutationsCounters(mutation_counters, entry->commands);
                }
                if (hasSupportedMetadataMutation(entry->commands))
                    num_metadata_mutations_in_map.fetch_add(1, std::memory_order_release);

                NOEXCEPT_SCOPE({
                    for (const auto & pair : entry->block_numbers)
                    {
                        const String & partition_id = pair.first;
                        Int64 block_num = pair.second;
                        mutations_by_partition[partition_id].emplace(block_num, &mutation);
                    }
                });
                LOG_TRACE(log, "Adding mutation {} for {} partitions (data versions: {})",
                          entry->znode_name, entry->block_numbers.size(), entry->getBlockNumbersForLogs());

                if (is_already_done)
                    continue;

                /// Initialize `mutation.parts_to_do`. We cannot use only current_parts + virtual_parts here,
                /// so we use queue_representation to get the correct state of parts_to_do.
                mutation.parts_to_do = getPartNamesToMutate(*entry, current_parts, queue_representation, format_version);

                if (mutation.parts_to_do.size() == 0)
                    some_mutations_are_probably_done = true;

                /// otherwise it's already done
                if (entry->isAlterMutation() && entry->znode_name > mutation_pointer)
                {
                    LOG_TRACE(log, "Adding mutation {} with alter version {} to the queue", entry->znode_name, entry->alter_version);
                    alter_sequence.addMutationForAlter(entry->alter_version, state_lock);
                }
            }
        }

        storage.merge_selecting_task->schedule();

        if (some_mutations_are_probably_done)
            storage.mutations_finalizing_task->schedule();
    }
    return mutations_stat.version;
}


ReplicatedMergeTreeMutationEntryPtr ReplicatedMergeTreeQueue::removeMutation(
    zkutil::ZooKeeperPtr zookeeper, const String & mutation_id)
{
    std::lock_guard lock(update_mutations_mutex);

    auto rc = zookeeper->tryRemove(zkutil::joinZooKeeperPath(zookeeper_path, "mutations", mutation_id));
    if (rc == Coordination::Error::ZOK)
        LOG_DEBUG(log, "Removed mutation {} from ZooKeeper.", mutation_id);

    ReplicatedMergeTreeMutationEntryPtr entry;
    bool mutation_was_active = false;
    {
        std::lock_guard state_lock(state_mutex);

        auto it = mutations_by_znode.find(mutation_id);
        if (it == mutations_by_znode.end())
            return nullptr;

        mutation_was_active = !it->second.is_done;

        entry = it->second.entry;
        for (const auto & partition_and_block_num : entry->block_numbers)
        {
            auto & in_partition = mutations_by_partition[partition_and_block_num.first];
            in_partition.erase(partition_and_block_num.second);
            if (in_partition.empty())
                mutations_by_partition.erase(partition_and_block_num.first);
        }

        if (entry->isAlterMutation())
        {
            LOG_DEBUG(log, "Removed alter {} because mutation {} were killed.", entry->alter_version, entry->znode_name);
            alter_sequence.finishDataAlter(entry->alter_version, state_lock);
        }

        if (mutation_was_active)
        {
            decrementMutationsCounters(mutation_counters, entry->commands);
            if (isRemovedMutationKilled(it->second))
                rememberKilledMutation(entry->znode_name);
        }

        if (hasSupportedMetadataMutation(entry->commands))
            num_metadata_mutations_in_map.fetch_sub(1, std::memory_order_release);

        mutations_by_znode.erase(it);
        LOG_DEBUG(log, "Removed mutation {} from local state.", entry->znode_name);
    }

    if (mutation_was_active)
        storage.background_operations_assignee.trigger();

    return entry;
}


ReplicatedMergeTreeQueue::StringSet ReplicatedMergeTreeQueue::moveSiblingPartsForMergeToEndOfQueue(const String & part_name)
{
    std::lock_guard lock(state_mutex);

    /// Let's find the action to merge this part with others. Let's remember others.
    StringSet parts_for_merge;
    Queue::iterator merge_entry = queue.end();
    for (Queue::iterator it = queue.begin(); it != queue.end(); ++it)
    {
        if ((*it)->type == LogEntry::MERGE_PARTS || (*it)->type == LogEntry::MUTATE_PART)
        {
            if (std::find((*it)->source_parts.begin(), (*it)->source_parts.end(), part_name)
                != (*it)->source_parts.end())
            {
                parts_for_merge = StringSet((*it)->source_parts.begin(), (*it)->source_parts.end());
                merge_entry = it;
                break;
            }
        }
    }

    if (!parts_for_merge.empty())
    {
        /// Move to the end of queue actions that result in one of the parts in `parts_for_merge`.
        for (Queue::iterator it = queue.begin(); it != queue.end();)
        {
            auto it0 = it;
            ++it;

            if (it0 == merge_entry)
                break;

            const auto t = (*it0)->type;

            if ((t == LogEntry::MERGE_PARTS ||
                 t == LogEntry::GET_PART  ||
                 t == LogEntry::ATTACH_PART ||
                 t == LogEntry::MUTATE_PART)
                && parts_for_merge.contains((*it0)->new_part_name))
            {
                queue.splice(queue.end(), queue, it0, it);
            }
        }
    }

    return parts_for_merge;
}

bool ReplicatedMergeTreeQueue::checkReplaceRangeCanBeRemoved(const MergeTreePartInfo & part_info, LogEntryPtr entry_ptr, const ReplicatedMergeTreeLogEntryData & current) const
{
    if (entry_ptr->type != LogEntry::REPLACE_RANGE)
        return false;
    chassert(entry_ptr->replace_range_entry);

    if (current.type != LogEntry::REPLACE_RANGE && current.type != LogEntry::DROP_RANGE && current.type != LogEntry::DROP_PART)
        return false;

    if (entry_ptr->replace_range_entry == current.replace_range_entry) /// same partition, don't want to drop ourselves
        return false;

    if (!part_info.contains(MergeTreePartInfo::fromPartName(entry_ptr->replace_range_entry->drop_range_part_name, format_version)))
        return false;

    size_t number_of_covered_parts = 0;
    for (const String & new_part_name : entry_ptr->replace_range_entry->new_part_names)
    {
        if (part_info.contains(MergeTreePartInfo::fromPartName(new_part_name, format_version)))
            ++number_of_covered_parts;
    }

    /// It must either cover all new parts from REPLACE_RANGE or no one. Otherwise it's a bug in replication,
    /// which may lead to intersecting entries.
    chassert(number_of_covered_parts == 0 || number_of_covered_parts == entry_ptr->replace_range_entry->new_part_names.size());
    return number_of_covered_parts == entry_ptr->replace_range_entry->new_part_names.size();
}

void ReplicatedMergeTreeQueue::removePartProducingOpsInRange(
    zkutil::ZooKeeperPtr zookeeper,
    const MergeTreePartInfo & part_info,
    const std::optional<ReplicatedMergeTreeLogEntryData> & covering_entry)
{
    /// TODO is it possible to simplify it?
    Queue to_wait;
    size_t removed_entries = 0;
    std::optional<time_t> min_unprocessed_insert_time_changed;
    std::optional<time_t> max_processed_insert_time_changed;

    /// Remove operations with parts, contained in the range to be deleted, from the queue.
    std::unique_lock lock(state_mutex);

    [[maybe_unused]] bool called_from_alter_query_directly = covering_entry && covering_entry->replace_range_entry
        && covering_entry->replace_range_entry->columns_version < 0;
    [[maybe_unused]] bool called_for_broken_part = !covering_entry;
    chassert(currently_executing_drop_replace_ranges.contains(part_info) || called_from_alter_query_directly || called_for_broken_part);

    for (Queue::iterator it = queue.begin(); it != queue.end();)
    {
        auto type = (*it)->type;
        bool is_simple_producing_op = type == LogEntry::GET_PART ||
                                      type == LogEntry::ATTACH_PART ||
                                      type == LogEntry::MERGE_PARTS ||
                                      type == LogEntry::MUTATE_PART;
        bool simple_op_covered = is_simple_producing_op && part_info.contains(MergeTreePartInfo::fromPartName((*it)->new_part_name, format_version));
        bool replace_range_covered = covering_entry && checkReplaceRangeCanBeRemoved(part_info, *it, *covering_entry);
        if (simple_op_covered || replace_range_covered)
        {
            const String & znode_name = (*it)->znode_name;

            if ((*it)->currently_executing)
                to_wait.push_back(*it);

            const String entry_path = zkutil::joinZooKeeperPath(replica_path, "queue", znode_name);
            auto code = zookeeper->tryRemove(entry_path);
            if (code != Coordination::Error::ZOK)
                LOG_INFO(log, "Couldn't remove {}: {}", entry_path, code);

            updateStateOnQueueEntryRemoval(
                *it, /* is_successful = */ false,
                min_unprocessed_insert_time_changed, max_processed_insert_time_changed, lock);

            LogEntryPtr removing_entry = std::move(*it);   /// Make it live a bit longer
            removing_entry->removed_by_other_entry = true;
            it = queue.erase(it);
            notifySubscribers(queue.size(), &znode_name);
            ++removed_entries;
        }
        else
            ++it;
    }

    updateTimesInZooKeeper(zookeeper, min_unprocessed_insert_time_changed, max_processed_insert_time_changed);

    LOG_DEBUG(log, "Removed {} entries from queue. Waiting for {} entries that are currently executing.", removed_entries, to_wait.size());

    /// Let's wait for the operations with the parts contained in the range to be deleted.
    for (LogEntryPtr & entry : to_wait)
        entry->execution_complete.wait(lock, [&entry] { return !entry->currently_executing; });
}

void ReplicatedMergeTreeQueue::waitForCurrentlyExecutingOpsInRange(const MergeTreePartInfo & part_info) const
{
    Queue to_wait;

    std::unique_lock lock(state_mutex);

    for (const auto& entry : queue)
    {
        if (!entry->currently_executing)
                continue;

        const auto virtual_part_names = entry->getVirtualPartNames(format_version);
        for (const auto & virtual_part_name : virtual_part_names)
        {
            if (!part_info.isDisjoint(MergeTreePartInfo::fromPartName(virtual_part_name, format_version)))
            {
                to_wait.push_back(entry);
                break;
            }
        }
    }

    LOG_DEBUG(log, "Waiting for {} entries that are currently executing.", to_wait.size());

    for (LogEntryPtr & entry : to_wait)
        entry->execution_complete.wait(lock, [&entry] { return !entry->currently_executing; });
}

bool ReplicatedMergeTreeQueue::isCoveredByFuturePartsImpl(const LogEntry & entry, const String & new_part_name,
                                                          String & out_reason, std::unique_lock<SharedMutex> & /* queue_lock */,
                                                          std::vector<LogEntryPtr> * covered_entries_to_wait) const
{
    /// Let's check if the same part is now being created by another action.
    auto entry_for_same_part_it = future_parts.find(new_part_name);
    if (entry_for_same_part_it != future_parts.end())
    {
        const LogEntry & another_entry = *entry_for_same_part_it->second;
        constexpr auto fmt_string = "Not executing log entry {} of type {} for part {} (actual part {}) "
                                    "because another log entry {} of type {} for the same part ({}) is being processed.";
        LOG_INFO(LogToStr(out_reason, log), fmt_string, entry.znode_name, entry.type, entry.new_part_name, new_part_name,
                 another_entry.znode_name, another_entry.type, another_entry.new_part_name);
        return true;

        /** When the corresponding action is completed, then `isNotCoveredByFuturePart` next time, will succeed,
            *  and queue element will be processed.
            * Immediately in the `executeLogEntry` function it will be found that we already have a part,
            *  and queue element will be immediately treated as processed.
            */
    }

    /// A more complex check is whether another part is currently created by other action that will cover this part.
    /// NOTE The above is redundant, but left for a more convenient message in the log.
    auto result_part = MergeTreePartInfo::fromPartName(new_part_name, format_version);

    /// It can slow down when the size of `future_parts` is large. But it can not be large, since background pool is limited.
    /// (well, it can actually, thanks to REPLACE_RANGE, but it's a rare case)
    for (const auto & future_part_elem : future_parts)
    {
        auto future_part = MergeTreePartInfo::fromPartName(future_part_elem.first, format_version);

        if (future_part.isDisjoint(result_part))
            continue;

        /// Parts are not disjoint. They can be even intersecting and it's not a problem,
        /// because we may have two queue entries producing intersecting parts if there's DROP_RANGE between them (so virtual_parts are ok).

        /// Give priority to DROP_RANGEs and allow processing them even if covered entries are currently executing.
        /// DROP_RANGE will cancel covered operations and will wait for them in removePartProducingOpsInRange.
        if (result_part.isFakeDropRangePart() && result_part.contains(future_part))
            continue;

        /// In other cases we cannot execute `entry` (or upgrade its actual_part_name to `new_part_name`)
        /// while any covered or covering parts are processed.
        /// But we also cannot simply return true and postpone entry processing, because it may lead to kind of livelock.
        /// Since queue is processed in multiple threads, it's likely that there will be at least one thread
        /// executing faulty entry for some small part, so bigger covering part will never be processed.
        /// That's why it's better to wait for covered entry to be executed (does not matter successfully or not)
        /// instead of exiting and postponing covering entry.

        if (covered_entries_to_wait)
        {
            if (entry.znode_name < future_part_elem.second->znode_name)
            {
                constexpr auto fmt_string = "Not executing log entry {} for part {} "
                                            "because it is not disjoint with part {} that is currently executing and another entry {} is newer.";
                LOG_TRACE(LogToStr(out_reason, log), fmt_string, entry.znode_name, new_part_name, future_part_elem.first, future_part_elem.second->znode_name);
                return true;
            }

            covered_entries_to_wait->push_back(future_part_elem.second);
            continue;
        }

        constexpr auto fmt_string = "Not executing log entry {} for part {} "
                                    "because it is not disjoint with part {} that is currently executing.";

        /// This message can be too noisy, do not print it more than once per second
        LOG_TEST(LogToStr(out_reason, LogFrequencyLimiter(log, 5)), fmt_string, entry.znode_name, new_part_name, future_part_elem.first);
        return true;
    }

    return false;
}

bool ReplicatedMergeTreeQueue::addFuturePartIfNotCoveredByThem(const String & part_name, LogEntry & entry, String & reject_reason)
{
    /// We have found `part_name` on some replica and are going to fetch it instead of covered `entry->new_part_name`.
    std::unique_lock lock(state_mutex);

    String covering_part = virtual_parts.getContainingPart(part_name);
    if (covering_part.empty())
    {
        /// We should not fetch any parts that absent in our `virtual_parts` set,
        /// because we do not know about such parts according to our replication queue (we know about them from some side-channel).
        /// Otherwise, it may break invariants in replication queue reordering, for example:
        /// 1. Our queue contains GET_PART all_2_2_0, log contains DROP_RANGE all_2_2_0 and MERGE_PARTS all_1_3_1
        /// 2. We execute GET_PART all_2_2_0, but fetch all_1_3_1 instead
        ///    (drop_parts.isAffectedByDropPart(...) is false-negative, because DROP_RANGE all_2_2_0 is not pulled yet).
        ///    It actually means, that MERGE_PARTS all_1_3_1 is executed too, but it's not even pulled yet.
        /// 3. Then we pull log, trying to execute DROP_RANGE all_2_2_0
        ///    and reveal that it was incorrectly reordered with MERGE_PARTS all_1_3_1 (drop range intersects merged part).
        reject_reason = fmt::format("Log entry for part {} or covering part is not pulled from log to queue yet.", part_name);
        return false;
    }

    /// FIXME get rid of actual_part_name.
    /// If new covering part jumps over non-disjoint DROP_PART we should execute DROP_PART first to avoid intersection
    if (drop_parts.isAffectedByDropPart(part_name, reject_reason))
        return false;

    std::vector<LogEntryPtr> covered_entries_to_wait;
    if (isCoveredByFuturePartsImpl(entry, part_name, reject_reason, lock, &covered_entries_to_wait))
        return false;

    CurrentlyExecuting::setActualPartName(entry, part_name, *this, lock, covered_entries_to_wait);
    return true;

}


UInt64 ReplicatedMergeTreeQueue::getPostponeTimeMsForEntry(const LogEntry & entry, const MergeTreeData & data) const
{
    UInt64 postpone_time_upper_bound_ms = 0;
    const auto data_settings = data.getSettings();
    switch (entry.type)
    {
    case LogEntry::GET_PART:
        postpone_time_upper_bound_ms = (*data_settings)[MergeTreeSetting::max_postpone_time_for_failed_replicated_fetches_ms];
        break;
    case LogEntry::MUTATE_PART:
        postpone_time_upper_bound_ms = (*data_settings)[MergeTreeSetting::max_postpone_time_for_failed_mutations_ms];
        break;
    case LogEntry::MERGE_PARTS:
        postpone_time_upper_bound_ms = (*data_settings)[MergeTreeSetting::max_postpone_time_for_failed_replicated_merges_ms];
        break;
    default:
        postpone_time_upper_bound_ms = (*data_settings)[MergeTreeSetting::max_postpone_time_for_failed_replicated_tasks_ms];
        break;
    }
    if (!postpone_time_upper_bound_ms)
        return postpone_time_upper_bound_ms;

    auto current_time_ms = static_cast<UInt64>(Poco::Timestamp().epochMicroseconds()) / 1000ull;
    UInt64 postpone_time_ms = 1ull << std::min(entry.num_tries, static_cast<size_t>(std::numeric_limits<UInt64>::digits - 1));
    postpone_time_ms = std::min(postpone_time_ms, postpone_time_upper_bound_ms);

    auto next_min_allowed_time_ms = entry.last_exception_time_ms + postpone_time_ms;
    return ((current_time_ms >= next_min_allowed_time_ms) ? 0ull : next_min_allowed_time_ms - current_time_ms);
}

bool ReplicatedMergeTreeQueue::shouldExecuteLogEntry(
    const LogEntry & entry,
    String & out_postpone_reason,
    MergeTreeDataMergerMutator & merger_mutator,
    MergeTreeData & data,
    const CommittingBlocks & committing_blocks,
    bool merges_delayed_after_startup,
    std::unique_lock<SharedMutex> & state_lock,
    ExecuteDecision * out_decision) const
{
    if (auto postpone_time = getPostponeTimeMsForEntry(entry, data))
    {
        constexpr auto fmt_string = "Not executing log entry {} of type {} "
                           "because recently it has failed. According to exponential backoff policy, put aside this log entry for {} ms.";

        LOG_DEBUG(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.typeToString(), postpone_time);
        return false;
    }

    /// If our entry produce part which is already covered by
    /// some other entry which is currently executing, then we can postpone this entry.
    for (const String & new_part_name : entry.getVirtualPartNames(format_version))
    {
        /// Do not wait for any entries here, because we have only one thread that scheduling queue entries.
        /// We can wait in worker threads, but not in scheduler.
        if (isCoveredByFuturePartsImpl(entry, new_part_name, out_postpone_reason, state_lock, /* covered_entries_to_wait */ nullptr))
            return false;

        if (isIntersectingWithDropReplaceIntent(entry, new_part_name, out_postpone_reason, state_lock))
            return false;
    }

    if (entry.type != LogEntry::DROP_RANGE && entry.type != LogEntry::DROP_PART)
    {
        /// Do not touch any entries that are not disjoint with some DROP_PART to avoid intersecting parts
        if (drop_parts.isAffectedByDropPart(entry, out_postpone_reason))
            return false;
    }

    /// Optimization: it does not really make sense to generate parts that are going to be dropped anyway
    if (!entry.new_part_name.empty())
    {
        auto new_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);
        MergeTreePartInfo drop_info;
        if (entry.type != LogEntry::DROP_PART && !new_part_info.isFakeDropRangePart() && isGoingToBeDroppedImpl(new_part_info, &drop_info))
        {
            out_postpone_reason = fmt::format(
                "Not executing {} because it produces part {} that is going to be dropped by {}",
                entry.znode_name, entry.new_part_name, drop_info.getPartNameForLogs());
            return false;
        }
    }

    /// Check that fetches pool is not overloaded
    if ((entry.type == LogEntry::GET_PART || entry.type == LogEntry::ATTACH_PART)
        && !storage.canExecuteFetch(entry, out_postpone_reason))
    {
        /// Don't print log message about this, because we can have a lot of fetches,
        /// for example during replica recovery.
        return false;
    }

    if (entry.type == LogEntry::GET_PART
        && !entry.new_part_name.empty())
    {
        const auto settings = data.getSettings();
        const auto min_level = (*settings)[MergeTreeSetting::replicated_fetches_min_part_level];
        if (min_level > 0)
        {
            const auto part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);
            if (part_info.level < min_level)
            {
                const auto timeout_sec = (*settings)[MergeTreeSetting::replicated_fetches_min_part_level_timeout_seconds];

                /// timeout_sec == 0 means permanent block (no timeout override)
                if (timeout_sec == 0)
                {
                    out_postpone_reason = fmt::format(
                        "Not fetching part {} because its level {} is below replicated_fetches_min_part_level {}",
                        entry.new_part_name, part_info.level, static_cast<UInt64>(min_level));
                    return false;
                }

                /// timeout_sec > 0: block until timeout expires, then fall through to allow fetch.
                /// If create_time is unknown (0), be safe and allow the fetch immediately.
                if (entry.create_time > 0)
                {
                    const auto elapsed = std::max(time(nullptr) - entry.create_time, static_cast<time_t>(0));

                    if (elapsed < static_cast<time_t>(timeout_sec))
                    {
                        auto remaining = static_cast<time_t>(timeout_sec) - elapsed;
                        out_postpone_reason = fmt::format(
                            "Not fetching part {} because its level {} is below replicated_fetches_min_part_level {}"
                            " ({} seconds remaining until force fetch)",
                            entry.new_part_name, part_info.level, static_cast<UInt64>(min_level), remaining);
                        return false;
                    }
                }
                /// timeout expired (or create_time unknown) — fall through and allow fetch
            }
        }
    }

    if (entry.type == LogEntry::MERGE_PARTS || entry.type == LogEntry::MUTATE_PART)
    {
        if (merger_mutator.merges_blocker.isCancelled())
        {
            constexpr auto fmt_string = "Not executing log entry {} of type {} for part {} because merges and mutations are cancelled now.";
            LOG_DEBUG(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.typeToString(), entry.new_part_name);
            return false;
        }

        if (entry.type == LogEntry::MERGE_PARTS && merges_delayed_after_startup)
        {
            constexpr auto fmt_string = "Not executing log entry {} for part {} because merges are delayed after the table startup (delay_merges_after_startup_seconds).";
            LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.new_part_name);
            return false;
        }

        /** If any of the required parts are now fetched or in merge process, wait for the end of this operation.
          * Otherwise, even if all the necessary parts for the merge are not present, you should try to make a merge.
          * If any parts are missing, instead of merge, there will be an attempt to download a part.
          * Such a situation is possible if the receive of a part has failed, and it was moved to the end of the queue.
          */
        size_t sum_parts_size_in_bytes = 0;
        MergeTreeData::DataPartPtr mutation_source_part;
        MergeTreeData::DataPartsVector source_parts;
        for (const auto & name : entry.source_parts)
        {
            if (future_parts.contains(name))
            {
                constexpr auto fmt_string = "Not executing log entry {} of type {} for part {} "
                      "because part {} is not ready yet (log entry for that part is being processed).";
                LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.typeToString(), entry.new_part_name, name);
                return false;
            }

            auto part = data.getPartIfExists(name, {MergeTreeDataPartState::PreActive, MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});
            if (part)
            {
                if (entry.type == LogEntry::MERGE_PARTS)
                    sum_parts_size_in_bytes += part->getExistingBytesOnDisk();
                else
                {
                    sum_parts_size_in_bytes += part->getBytesOnDisk();
                    mutation_source_part = part;
                }
                source_parts.push_back(std::move(part));
            }
        }

        const auto data_settings = data.getSettings();
        if ((*data_settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        {
            auto disks = storage.getDisks();
            DiskPtr disk_with_zero_copy = nullptr;
            for (const auto & disk : disks)
            {
                if (disk->supportZeroCopyReplication())
                {
                    disk_with_zero_copy = disk;
                    break;
                }
            }

            /// Technically speaking if there are more than one disk that could store the part (a local hot + cloud cold)
            /// It would be possible for the merge to happen concurrently with other replica if the other replica is doing
            /// a merge using zero-copy and the cloud storage, and the local replica uses the local storage instead
            /// The question is, is it worth keep retrying to do the merge over and over for the opportunity to do
            /// double the work? Probably not
            /// So what we do is that, even if hot merge could happen, check the zero copy lock anyway.
            /// Keep in mind that for the zero copy lock check to happen (via existing_zero_copy_locks) we need to
            /// have failed first because of it and added it via watchZeroCopyLock. Considering we've already tried to
            /// use cloud storage and zero-copy replication, the most likely scenario is that we'll try again
            String replica_to_execute_merge;
            if (disk_with_zero_copy && storage.checkZeroCopyLockExists(entry.new_part_name, disk_with_zero_copy, replica_to_execute_merge))
            {
                constexpr auto fmt_string = "Not executing merge/mutation for the part {}, waiting for {} to execute it and will fetch after.";
                out_postpone_reason = fmt::format(fmt_string, entry.new_part_name, replica_to_execute_merge);
                LOG_TEST(log, fmt_string, entry.new_part_name, replica_to_execute_merge);
                return false;
            }
        }

        if (merge_strategy_picker.shouldMergeOnSingleReplica(entry))
        {
            auto replica_to_execute_merge = merge_strategy_picker.pickReplicaToExecuteMerge(entry);

            if (replica_to_execute_merge && !merge_strategy_picker.isMergeFinishedByReplica(replica_to_execute_merge.value(), entry))
            {
                constexpr auto fmt_string = "Not executing merge for the part {}, waiting for {} to execute merge.";
                out_postpone_reason = fmt::format(fmt_string, entry.new_part_name, replica_to_execute_merge.value());
                return false;
            }
        }

        if (havePendingPatchPartsForMutation(entry, out_postpone_reason, committing_blocks, state_lock))
            return false;

        /// min_unreserved_disk_space_for_merge is a selection-time limit, but the executing replica's
        /// disks can be tighter than the assigning replica's were, so the queue re-derives the limit for
        /// background merges. Entries ordered by OPTIMIZE ... FINAL / OPTIMIZE ... PARTITION were
        /// selected without the headroom and carry bypass_min_unreserved_space, because honouring it
        /// here would postpone them forever (see #80006).
        UInt64 max_source_parts_size = entry.type == LogEntry::MERGE_PARTS
            ? CompactionStatistics::getMaxSourcePartsBytesForMerge(
                data, /*respect_min_unreserved_space=*/!entry.bypass_min_unreserved_space)
            : CompactionStatistics::getMaxSourcePartBytesForMutation(data);
        /// The same 1 byte mutation budget the failpoint sets at assignment, without lifting a throttle.
        fiu_do_on(FailPoints::rmt_merge_selecting_task_max_part_size,
        {
            if (entry.type == LogEntry::MUTATE_PART)
                max_source_parts_size = std::min<UInt64>(max_source_parts_size, 1);
        });
        /** If there are enough free threads in background pool to do large merges (maximal size of merge is allowed),
          * then ignore value returned by getMaxSourcePartsBytesForMerge() and execute merge of any size,
          * because it may be ordered by OPTIMIZE or early with different settings.
          * Setting max_bytes_to_merge_at_max_space_in_pool still working for regular merges,
          * because the leader replica does not assign merges of greater size (except OPTIMIZE PARTITION and OPTIMIZE FINAL).
          */
        bool ignore_max_size = false;
        if (entry.type == LogEntry::MERGE_PARTS)
        {
            ignore_max_size = max_source_parts_size == (*data_settings)[MergeTreeSetting::max_bytes_to_merge_at_max_space_in_pool];

            if (isTTLMergeType(entry.merge_type))
            {
                if (merger_mutator.ttl_merges_blocker.isCancelled())
                {
                    constexpr auto fmt_string = "Not executing log entry {} for part {} because merges with TTL are cancelled now.";
                    LOG_DEBUG(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.new_part_name);
                    return false;
                }
                size_t total_merges_with_ttl = data.getTotalMergesWithTTLInMergeList();
                if (total_merges_with_ttl >= (*data_settings)[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool])
                {
                    constexpr auto fmt_string = "Not executing log entry {} for part {} because {} merges with TTL already executing, maximum {}.";
                    LOG_DEBUG(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.new_part_name, total_merges_with_ttl,
                              (*data_settings)[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool].value);
                    return false;
                }

                /// Every row of a part whose rows TTL has expired is dropped, so a TTLDrop merge needs room
                /// only for the other source parts.
                if (entry.merge_type == MergeType::TTLDrop)
                {
                    const auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
                    if (metadata_snapshot->hasOnlyRowsTTL())
                    {
                        sum_parts_size_in_bytes = 0;
                        for (const auto & part : source_parts)
                            if (!MergeTask::isRowsTTLExpired(*part, entry.create_time))
                                sum_parts_size_in_bytes += part->getExistingBytesOnDisk();
                    }
                }
            }

            if (isMergeOfPatchPartsBlocked(entry, out_postpone_reason, state_lock))
                return false;
        }

        /// A mutation that only hardlinks the files it does not touch needs almost no space, so the size
        /// of its source part is the wrong requirement for it. Classified only for a part that would be
        /// refused on size, so a part within budget keeps its usual reservation. A zero budget means
        /// mutations are throttled off and is rejected only by the comparison below, so it is never
        /// exempt. A missing source part is legitimate (the entry then fetches the result).
        if (entry.type == LogEntry::MUTATE_PART && mutation_source_part && max_source_parts_size != 0
            && sum_parts_size_in_bytes > max_source_parts_size
            && MutationHelpers::partAllowsHardlinkOnlyMutation(data, mutation_source_part))
        {
            const auto mutation_version = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version).mutation;
            Strings mutation_ids;
            /// Quiet: a killed mutation would otherwise log a warning on every scan of the queue.
            auto commands = getMutationCommandsLocked(
                mutation_source_part, mutation_version, mutation_ids, state_lock, /*log_missing_mutation=*/ false);
            const bool hardlink_only = MutationHelpers::isHardlinkOnlyMutation(
                data,
                mutation_source_part,
                commands,
                hasPendingRenameForPartLocked(mutation_source_part, mutation_version, state_lock));

            if (hardlink_only)
            {
                sum_parts_size_in_bytes = 0;
                if (out_decision)
                {
                    out_decision->mutation_source_part = mutation_source_part;
                    out_decision->hardlink_only = true;
                }
            }
        }

        if (!ignore_max_size && sum_parts_size_in_bytes > max_source_parts_size)
        {
            constexpr auto fmt_string = "Not executing log entry {} of type {} for part {}"
                                        " because source parts size ({}) is greater than the current maximum ({}).";
            LOG_DEBUG(LogToStr(out_postpone_reason, LogFrequencyLimiter(log, 5)), fmt_string, entry.znode_name, entry.typeToString(), entry.new_part_name,
                      ReadableSize(sum_parts_size_in_bytes), ReadableSize(max_source_parts_size));

            return false;
        }
    }

    /// Alters must be executed one by one. First metadata change, and after that data alter (MUTATE_PART entries with).
    /// corresponding alter_version.
    if (entry.type == LogEntry::ALTER_METADATA)
    {
        if (!alter_sequence.canExecuteMetaAlter(entry.alter_version, state_lock))
        {
            int head_alter = alter_sequence.getHeadAlterVersion(state_lock);
            constexpr auto fmt_string = "Cannot execute alter metadata {} with version {} because another alter {} must be executed before";
            LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.alter_version, head_alter);
            return false;
        }

        auto database_name = storage.getStorageID().database_name;
        auto database = DatabaseCatalog::instance().getDatabase(database_name);
        if (!database->canExecuteReplicatedMetadataAlter())
        {
            LOG_TRACE(LogToStr(out_postpone_reason, log), "Cannot execute alter metadata {} with version {} "
                      "because database {} cannot process metadata alters now", entry.znode_name, entry.alter_version, database_name);
            return false;
        }
    }

    /// If this MUTATE_PART is part of alter modify/drop query, than we have to execute them one by one
    if (entry.isAlterMutation())
    {
        if (!alter_sequence.canExecuteDataAlter(entry.alter_version, state_lock))
        {
            int head_alter = alter_sequence.getHeadAlterVersion(state_lock);
            if (head_alter == entry.alter_version)
            {
                constexpr auto fmt_string = "Cannot execute alter data {} with version {} because metadata still not altered";
                LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.alter_version);
            }
            else
            {
                constexpr auto fmt_string = "Cannot execute alter data {} with version {} because another alter {} must be executed before";
                LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.alter_version, head_alter);
            }

            return false;
        }
    }

    /// A fetched part keeps its own metadata version, so it can be ahead of this replica's table until
    /// this replica applies its own ALTER_METADATA. MergeFromLogEntryTask::prepare has the same rule.
    if (entry.type == LogEntry::MUTATE_PART && !entry.source_parts.empty())
    {
        if (auto part = data.getPartIfExists(entry.source_parts[0],
            {MergeTreeDataPartState::PreActive, MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated}))
        {
            const auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
            int32_t part_metadata_version = part->getMetadataVersion();
            int32_t table_metadata_version = metadata_snapshot->getMetadataVersion();
            if (part_metadata_version > table_metadata_version)
            {
                constexpr auto fmt_string = "Not executing log entry {} of type {} for part {} because source part {} metadata version {} "
                                            "is newer than the table metadata version {}. ALTER_METADATA is still in progress.";
                LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.typeToString(),
                          entry.new_part_name, part->name, part_metadata_version, table_metadata_version);
                return false;
            }
        }
    }

    /// DROP_RANGE, DROP_PART and REPLACE_RANGE entries remove other entries, which produce parts in the range.
    /// If such part producing operations are currently executing, then DROP/REPLACE RANGE wait them to finish.
    /// Deadlock is possible if multiple DROP/REPLACE RANGE entries are executing in parallel and wait each other.
    /// But it should not happen if ranges are disjoint.
    /// See also removePartProducingOpsInRange(...) and ReplicatedMergeTreeQueue::CurrentlyExecuting.

    if (auto drop_range = entry.getDropRange(format_version))
    {
        auto drop_range_info = MergeTreePartInfo::fromPartName(*drop_range, format_version);
        for (const auto & info : currently_executing_drop_replace_ranges)
        {
            if (drop_range_info.isDisjoint(info))
                continue;
            constexpr auto fmt_string = "Not executing log entry {} of type {} for part {} "
                "because another DROP_RANGE or REPLACE_RANGE entry with not disjoint range {} is currently executing.";
            LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name,
                      entry.typeToString(),
                      entry.new_part_name,
                      info.getPartNameForLogs());
            return false;
        }
    }

    if (entry.type == LogEntry::DROP_PART)
    {
        /// We should avoid reordering of REPLACE_RANGE and DROP_PART,
        /// because if replace_range_entry->new_part_names contains drop_range_entry->new_part_name
        /// and we execute DROP PART before REPLACE_RANGE, then DROP PART will be no-op
        /// (because part is not created yet, so there is nothing to drop;
        /// DROP_RANGE does not cover all parts of REPLACE_RANGE, so removePartProducingOpsInRange(...) will not remove anything too)
        /// and part will never be removed. Replicas may diverge due to such reordering.
        /// We don't need to do anything for other entry types, because removePartProducingOpsInRange(...) will remove them as expected.

        auto drop_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, format_version);
        for (const auto & replace_entry : queue)
        {
            if (replace_entry->type != LogEntry::REPLACE_RANGE)
                continue;

            for (const auto & new_part_name : replace_entry->replace_range_entry->new_part_names)
            {
                auto new_part_info = MergeTreePartInfo::fromPartName(new_part_name, format_version);
                if (!new_part_info.isDisjoint(drop_part_info))
                {
                    constexpr auto fmt_string = "Not executing log entry {} of type {} for part {} "
                        "because it probably depends on {} (REPLACE_RANGE).";
                    LOG_TRACE(LogToStr(out_postpone_reason, log), fmt_string, entry.znode_name, entry.typeToString(),
                              entry.new_part_name, replace_entry->znode_name);
                    return false;
                }
            }
        }

        if (isDropOfPatchPartBlocked(entry, out_postpone_reason, state_lock))
            return false;
    }

    return true;
}


Int64 ReplicatedMergeTreeQueue::getCurrentMutationVersion(
    const String & partition_id, Int64 data_version) const
{
    auto in_partition = mutations_by_partition.find(partition_id);
    if (in_partition == mutations_by_partition.end())
        return 0;

    auto it = in_partition->second.upper_bound(data_version);
    if (it == in_partition->second.begin())
        return 0;

    --it;
    return it->first;
}

Int64 ReplicatedMergeTreeQueue::getNextMutationVersion(
    const String & partition_id, Int64 data_version) const
{
    auto in_partition = mutations_by_partition.find(partition_id);
    if (in_partition == mutations_by_partition.end())
        return 0;

    auto it = in_partition->second.upper_bound(data_version);
    if (it == in_partition->second.end())
        return 0;

    return it->first;
}

ReplicatedMergeTreeQueue::CurrentlyExecuting::CurrentlyExecuting(
    const ReplicatedMergeTreeQueue::LogEntryPtr & entry_, ReplicatedMergeTreeQueue & queue_, std::unique_lock<SharedMutex> & /* state_lock */)
    : entry(entry_), queue(queue_), previous_last_attempt_time(entry_->last_attempt_time)
{
    if (auto drop_range = entry->getDropRange(queue.format_version))
    {
        auto drop_range_info = MergeTreePartInfo::fromPartName(*drop_range, queue.format_version);
        [[maybe_unused]] bool inserted = queue.currently_executing_drop_replace_ranges.emplace(drop_range_info).second;
        chassert(inserted);
    }
    entry->currently_executing = true;
    ++entry->num_tries;
    entry->last_attempt_time = time(nullptr);

    for (const String & new_part_name : entry->getVirtualPartNames(queue.format_version))
    {
        if (!queue.future_parts.emplace(new_part_name, entry).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Tagging already tagged future part {}. This is a bug. "
                                                       "It happened on attempt to execute {}: {}",
                                                       new_part_name, entry->znode_name, entry->toString());
    }
}


void ReplicatedMergeTreeQueue::CurrentlyExecuting::setActualPartName(
    ReplicatedMergeTreeQueue::LogEntry & entry,
    const String & actual_part_name,
    ReplicatedMergeTreeQueue & queue,
    std::unique_lock<SharedMutex> & state_lock,
    std::vector<LogEntryPtr> & covered_entries_to_wait)
{
    if (actual_part_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Actual part name is empty");

    if (!entry.actual_new_part_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Entry {} actual part isn't empty yet: '{}'. This is a bug.",
                        entry.znode_name, entry.actual_new_part_name);

    auto actual_part_info = MergeTreePartInfo::fromPartName(actual_part_name, queue.format_version);
    for (const auto & other_part_name : entry.replace_range_actual_new_part_names)
        if (!MergeTreePartInfo::fromPartName(other_part_name, queue.format_version).isDisjoint(actual_part_info))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Entry {} already has actual part {} non-disjoint with {}. This is a bug.",
                            entry.actual_new_part_name, other_part_name, actual_part_name);

    /// Check if it is the same (and already added) part.
    if (actual_part_name == entry.new_part_name)
        return;

    if (!queue.future_parts.emplace(actual_part_name, entry.shared_from_this()).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attaching already existing future part {}. This is a bug. "
                                                   "It happened on attempt to execute {}: {}",
                                                   actual_part_name, entry.znode_name, entry.toString());

    if (entry.type == LogEntry::REPLACE_RANGE)
        entry.replace_range_actual_new_part_names.insert(actual_part_name);
    else
        entry.actual_new_part_name = actual_part_name;

    for (LogEntryPtr & covered_entry : covered_entries_to_wait)
    {
        if (&entry == covered_entry.get())
            continue;
        LOG_TRACE(queue.log, "Waiting for {} producing {} to finish before executing {} producing not disjoint part {} (actual part {})",
                  covered_entry->znode_name, covered_entry->new_part_name, entry.znode_name, entry.new_part_name, actual_part_name);
        covered_entry->execution_complete.wait(state_lock, [&covered_entry] { return !covered_entry->currently_executing; });
    }
}


ReplicatedMergeTreeQueue::CurrentlyExecuting::~CurrentlyExecuting()
{
    std::lock_guard lock(queue.state_mutex);

    if (auto drop_range = entry->getDropRange(queue.format_version))
    {
        auto drop_range_info = MergeTreePartInfo::fromPartName(*drop_range, queue.format_version);
        [[maybe_unused]] bool removed = queue.currently_executing_drop_replace_ranges.erase(drop_range_info);
        chassert(removed);
    }
    entry->currently_executing = false;
    entry->execution_complete.notify_all();

    auto erase_and_check = [this](const String & part_name)
    {
        if (!queue.future_parts.erase(part_name))
        {
            LOG_ERROR(queue.log, "Untagging already untagged future part {}. This is a bug.", part_name);
            chassert(false);
        }
    };

    for (const String & new_part_name : entry->getVirtualPartNames(queue.format_version))
        erase_and_check(new_part_name);

    if (!entry->actual_new_part_name.empty())
        erase_and_check(entry->actual_new_part_name);

    entry->actual_new_part_name.clear();

    for (const auto & actual_part : entry->replace_range_actual_new_part_names)
        erase_and_check(actual_part);

    entry->replace_range_actual_new_part_names.clear();
}


void ReplicatedMergeTreeQueue::rollbackAttemptForRejectedEntry(const SelectedEntryPtr & selected_entry)
{
    std::lock_guard lock(state_mutex);

    auto & entry = *selected_entry->log_entry;
    chassert(entry.num_tries > 0);
    --entry.num_tries;
    entry.last_attempt_time = selected_entry->currently_executing_holder->previous_last_attempt_time;
}


ReplicatedMergeTreeQueue::SelectedEntryPtr ReplicatedMergeTreeQueue::selectEntryToProcess(MergeTreeDataMergerMutator & merger_mutator, MergeTreeData & data)
{
    LogEntryPtr entry;
    CommittingBlocks committing_blocks;

    if (storage.supportsPatchParts())
    {
        auto zookeeper = storage.getZooKeeper();
        std::optional<PartitionIdsHint> partition_ids_hint;
        committing_blocks = getCommittingBlocks(zookeeper, zookeeper_path, partition_ids_hint, /*with_data=*/ true);
    }

    const bool merges_delayed_after_startup = data.areMergesDelayedAfterStartup();

    FailPointInjection::pauseFailPoint(FailPoints::replicated_queue_pause_before_selecting_entry);

    std::unique_lock lock(state_mutex);

    /// The caller has checked that the queue is not stopped, but it can be stopped after that (`SYSTEM STOP REPLICATION QUEUES`),
    /// for example, while the committing blocks are being requested from Keeper above. The check is repeated under the lock
    /// of the queue, so an entry that gets into the queue after the queue was stopped is not selected.
    if (actions_blocker.isCancelled())
        return {};

    ReservationSharedPtr hardlink_only_reservation;

    for (auto it = queue.begin(); it != queue.end(); ++it)
    {
        if ((*it)->currently_executing)
            continue;

        ExecuteDecision decision;
        if (shouldExecuteLogEntry(
                **it, (*it)->postpone_reason, merger_mutator, data, committing_blocks, merges_delayed_after_startup, lock, &decision))
        {
            /// A mutation that only hardlinks was admitted on the strength of needing almost no space,
            /// so reserve that little space now, on the source part's own disk. Reserving here rather
            /// than when the entry runs matters: failing here only postpones the entry, whereas the
            /// reservation prepare() would otherwise make throws and fails the mutation attempt.
            if (decision.hardlink_only)
            {
                hardlink_only_reservation = MergeTreeData::tryReserveSpace(0, decision.mutation_source_part->getDataPartStorage());
                if (!hardlink_only_reservation)
                {
                    (*it)->postpone_reason = fmt::format(
                        "Not executing log entry {} for part {} because there is no space to reserve on the disk of part {}",
                        (*it)->znode_name, (*it)->new_part_name, decision.mutation_source_part->name);
                    LOG_DEBUG(LogFrequencyLimiter(log, 5), fmt::runtime((*it)->postpone_reason));

                    ++(*it)->num_postponed;
                    (*it)->last_postpone_time = time(nullptr);
                    continue;
                }
            }

            entry = *it;
            /// We gave a chance for the entry, move it to the tail of the queue, after that
            /// we move it to the end of the queue.
            queue.splice(queue.end(), queue, it);
            break;
        }

        ++(*it)->num_postponed;
        (*it)->last_postpone_time = time(nullptr);
    }

    if (entry)
        return std::make_shared<SelectedEntry>(
            entry, std::unique_ptr<CurrentlyExecuting>{new CurrentlyExecuting(entry, *this, lock)}, std::move(hardlink_only_reservation));
    return {};
}


bool ReplicatedMergeTreeQueue::processEntry(
    std::function<zkutil::ZooKeeperPtr()> get_zookeeper,
    LogEntryPtr & entry,
    std::function<bool(LogEntryPtr &)> func)
{
    std::exception_ptr saved_exception;

    try
    {
        /// We don't have any backoff for failed entries
        /// we just count amount of tries for each of them.
        if (func(entry))
            removeProcessedEntry(get_zookeeper(), entry);
    }
    catch (...)
    {
        saved_exception = std::current_exception();
    }

    if (saved_exception)
    {
        std::lock_guard lock(state_mutex);
        entry->updateLastExeption(saved_exception);
        return false;
    }

    return true;
}


ReplicatedMergeTreeQueue::OperationsInQueue ReplicatedMergeTreeQueue::countMergesAndPartMutations() const
{
    std::lock_guard lock(state_mutex);

    size_t count_merges = 0;
    size_t count_mutations = 0;
    size_t count_merges_with_ttl = 0;
    for (const auto & entry : queue)
    {
        if (entry->type == ReplicatedMergeTreeLogEntry::MERGE_PARTS)
        {
            ++count_merges;
            if (isTTLMergeType(entry->merge_type))
                ++count_merges_with_ttl;
        }
        else if (entry->type == ReplicatedMergeTreeLogEntry::MUTATE_PART)
            ++count_mutations;
    }

    return OperationsInQueue{count_merges, count_mutations, count_merges_with_ttl};
}


size_t ReplicatedMergeTreeQueue::countMutations() const
{
    std::lock_guard lock(state_mutex);
    return mutations_by_znode.size();
}

size_t ReplicatedMergeTreeQueue::countFinishedMutations() const
{
    std::lock_guard lock(state_mutex);

    size_t count = 0;
    for (const auto & [_, status] : mutations_by_znode)
    {
        if (!status.is_done)
            break;
        ++count;
    }

    return count;
}

std::map<std::string, MutationCommands> ReplicatedMergeTreeQueue::getUnfinishedMutations() const
{
    std::map<std::string, MutationCommands> result;
    std::lock_guard lock(state_mutex);

    for (const auto & [name, status] : mutations_by_znode | std::views::reverse)
    {
        if (status.is_done)
            break;
        result.emplace(name, status.entry->commands);
    }

    return result;
}

std::shared_ptr<ReplicatedMergeTreeZooKeeperMergePredicate> ReplicatedMergeTreeQueue::getMergePredicate(
    zkutil::ZooKeeperPtr & zookeeper, std::optional<PartitionIdsHint> && partition_ids_hint)
{
    return std::make_shared<ReplicatedMergeTreeZooKeeperMergePredicate>(*this, zookeeper, std::move(partition_ids_hint));
}

CursorPromotersMap ReplicatedMergeTreeQueue::buildPromoters(zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("ReplicatedMergeTreeQueue::buildPromoters");
    const Strings partition_ids = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"));

    std::vector<zkutil::ZooKeeper::FutureGetChildren> futures;
    futures.reserve(partition_ids.size());
    for (const auto & partition_id : partition_ids)
        futures.push_back(zookeeper->asyncGetChildren(zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers", partition_id)));

    std::map<String, std::set<Int64>> committing_block_numbers;
    for (size_t i = 0; i < partition_ids.size(); ++i)
    {
        const auto & partition_id = partition_ids[i];
        auto response = futures[i].get();

        if (response.error != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(response.error, zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers", partition_id));

        auto & set = committing_block_numbers[partition_id];
        for (const String & entry : response.names)
        {
            if (!startsWith(entry, "block-"))
                continue;

            set.insert(parse<Int64>(entry.substr(strlen("block-"))));
        }
    }

    /// Flush the local queue so `virtual_parts` is up to date and include committing blocks changes.
    pullLogsToQueue(zookeeper, {}, ReplicatedMergeTreeQueue::OTHER);
    std::vector<MergeTreePartInfo> virtual_infos;
    {
        std::lock_guard lock(state_mutex);
        virtual_infos = virtual_parts.getPartInfos();
    }

    std::map<String, PartBlockNumberRanges> partition_ranges;
    for (const auto & info : virtual_infos)
        partition_ranges[info.getPartitionId()].addPart(info.min_block, info.max_block);

    return constructPromoters(std::move(committing_block_numbers), std::move(partition_ranges));
}

ReplicatedMergeTreeQueue::MutationsSnapshot::MutationsSnapshot(Params params_, MutationCounters counters_, MutationsByPartititon mutations_by_partition_, DataPartsVector patches_)
    : MergeTreeData::MutationsSnapshotBase(std::move(params_), std::move(counters_), std::move(patches_))
    , mutations_by_partition(std::move(mutations_by_partition_))
{
}

namespace
{

/// CLEAR COLUMN keeps the column in the metadata, so it stays pinned like a data mutation.
MutationCommands getMetadataMutationCommands(const MutationCommands & commands)
{
    MutationCommands result;
    for (const auto & command : commands)
        if (AlterConversions::isSupportedMetadataMutation(command.type) && !command.clear)
            result.push_back(command);
    return result;
}

}

MutationCommands ReplicatedMergeTreeQueue::MutationsSnapshot::getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr & part) const
{
    auto partition_id = part->info.getOriginalPartitionId();
    auto in_partition = mutations_by_partition.find(partition_id);

    if (in_partition == mutations_by_partition.end())
        return {};

    Int64 part_data_version = part->info.getDataVersion();
    Int64 part_metadata_version = part->getMetadataVersion();

    MutationCommands result;

    /// Patch parts can have only RENAME commands to apply on-fly.
    bool seen_all_data_mutations = (!hasDataMutations() && !hasAlterMutations()) || part->info.isPatch();
    bool seen_all_metadata_mutations = part_metadata_version >= params.metadata_version;

    if (seen_all_data_mutations && seen_all_metadata_mutations)
        return {};

    /// Here we return mutation commands for part which has bigger alter version than part metadata version.
    /// Please note, we don't use getDataVersion(). It's because these alter commands are used for in-fly conversions
    /// of part's metadata.
    for (const auto & [mutation_version, entry] : in_partition->second | std::views::reverse)
    {
        if (seen_all_data_mutations && seen_all_metadata_mutations)
            break;

        auto alter_version = entry->alter_version;

        if (alter_version != -1)
        {
            if (seen_all_metadata_mutations || alter_version > params.metadata_version)
                continue;

            /// We take commands with bigger metadata version
            if (alter_version > part_metadata_version)
            {
                if (alter_version > params.min_part_metadata_version)
                    addSupportedCommands(entry->commands, mutation_version, result);
                /// A patch at metadata version 0 may have been written after the ALTER, so for it the data version decides.
                else if (part->info.isPatch()
                    && (part_metadata_version > 0 || static_cast<Int64>(part->getPatchPartIndex().getMaxDataVersion()) < mutation_version))
                    addSupportedCommands(getMetadataMutationCommands(entry->commands), mutation_version, result);
            }
            else
                seen_all_metadata_mutations = true;
        }
        else if (!seen_all_data_mutations)
        {
            if (mutation_version > part_data_version)
                addSupportedCommands(entry->commands, mutation_version, result);
            else
                seen_all_data_mutations = true;
        }
    }

    /** A command that names a partition applies to that partition alone, but the queue keys a mutation
      * entry by the partitions of *all* of its commands: `ALTER TABLE ... CLEAR COLUMN c IN PARTITION
      * '1', CLEAR COLUMN d` is a single entry, and the unscoped `CLEAR COLUMN d` puts it in every
      * partition, which used to hand the scoped `CLEAR COLUMN c` to their parts as well.
      */
    filterCommandsOutsidePartition(result, partition_id);

    std::reverse(result.begin(), result.end());
    return result;
}

NameSet ReplicatedMergeTreeQueue::MutationsSnapshot::getColumnsChangedOnFly() const
{
    NameSet res = getColumnsUpdatedInPatches();
    if (!hasDataMutations() && !hasAlterMutations() && !hasMetadataMutations())
        return res;

    for (const auto & [partition_id, mutations] : mutations_by_partition)
    {
        for (const auto & [version, entry] : mutations)
            addColumnsChangedOnFly(entry->commands, res);
    }
    return res;
}

void ReplicatedMergeTreeQueue::checkLightweightUpdateBlockNumbersAreLocked(
    const MergeTreeData::IMutationsSnapshot::Params & params, const MergeTreeData::DataPartsVector & patch_parts) const
{
    if (!params.max_mutation_versions_are_locked_by_query || !params.max_mutation_versions)
        return;

    /// A patch merge may span a block number only after its lock is gone.
    PartitionIdsHint partitions_to_check;
    for (const auto & patch : patch_parts)
    {
        auto partition_id = patch->info.getOriginalPartitionId();
        auto it = params.max_mutation_versions->find(partition_id);
        if (it == params.max_mutation_versions->end())
            continue;

        Int64 min_patch_version = patch->getPatchPartIndex().getMinDataVersion();
        Int64 max_patch_version = patch->getPatchPartIndex().getMaxDataVersion();
        if (min_patch_version <= it->second && it->second < max_patch_version)
            partitions_to_check.insert(partition_id);
    }

    if (partitions_to_check.empty())
        return;

    auto zookeeper = storage.getZooKeeper();
    /// A new session may not see yet that the locks of the expired one are removed.
    zookeeper->sync(zkutil::joinZooKeeperPath(zookeeper_path, "block_numbers"));

    std::optional<PartitionIdsHint> partition_ids_hint = partitions_to_check;
    auto committing_blocks = getCommittingBlocks(zookeeper, zookeeper_path, partition_ids_hint, /*with_data=*/ false);

    for (const auto & partition_id : partitions_to_check)
    {
        Int64 block_number = params.max_mutation_versions->at(partition_id);
        auto it = committing_blocks.find(partition_id);
        if (it == committing_blocks.end() || !it->second.contains(block_number))
            throw Exception(ErrorCodes::ABORTED,
                "The block number {} of the lightweight update in partition {} is not locked anymore, "
                "probably because the Keeper session that held it expired. Retry the query",
                block_number, partition_id);
    }
}

MergeTreeData::MutationsSnapshotPtr ReplicatedMergeTreeQueue::getMutationsSnapshot(const MutationsSnapshot::Params & params) const
{
    DataPartsVector patch_parts;
    MutationCounters mutations_snapshot_counters;
    MutationsSnapshot::MutationsByPartititon mutations_snapshot;

    if (params.need_patch_parts)
        patch_parts = storage.getPatchPartsVectorForInternalUsage();

    checkLightweightUpdateBlockNumbersAreLocked(params, patch_parts);

    /// ALTERs every base part has passed are kept for the patch parts that have not.
    Int64 min_metadata_version = std::min(params.min_part_metadata_version, params.min_patch_metadata_version);
    for (const auto & patch : patch_parts)
        min_metadata_version = std::min<Int64>(min_metadata_version, patch->getMetadataVersion());

    const bool need_metadata_mutations = min_metadata_version < params.metadata_version
        && num_metadata_mutations_in_map.load(std::memory_order_acquire) > 0;

    if (!params.need_data_mutations && !params.need_alter_mutations && !need_metadata_mutations)
        return std::make_shared<MutationsSnapshot>(params, std::move(mutations_snapshot_counters), std::move(mutations_snapshot), std::move(patch_parts));

    std::shared_lock lock(state_mutex);

    for (const auto & [partition_id, mutations] : mutations_by_partition)
    {
        if (partition_id.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
            continue;

        const int64_t min_part_data_version = MergeTreeData::IMutationsSnapshot::getMinPartDataVersionForPartition(params, partition_id);
        const int64_t max_mutation_version_to_include = MergeTreeData::IMutationsSnapshot::getMaxMutationVersionForPartition(params, partition_id);

        bool seen_all_data_mutations = !params.need_data_mutations && !params.need_alter_mutations;
        bool seen_all_metadata_mutations = min_metadata_version >= params.metadata_version;

        auto & partition_snapshot = mutations_snapshot[partition_id];
        for (const auto & [mutation_version, status] : mutations | std::views::reverse)
        {
            if (seen_all_data_mutations && seen_all_metadata_mutations)
                break;

            if (mutation_version > max_mutation_version_to_include)
                continue;

            auto alter_version = status->entry->alter_version;
            if (alter_version != -1)
            {
                if (seen_all_metadata_mutations || alter_version > params.metadata_version)
                    continue;

                /// We take commands with bigger metadata version
                if (alter_version > params.min_part_metadata_version)
                {
                    /// Copy a pointer to the whole entry to avoid extracting and copying commands.
                    /// Required commands will be copied later only for specific parts.
                    if (MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(params, status->entry->commands))
                    {
                        partition_snapshot.emplace(mutation_version, status->entry);
                        incrementMutationsCounters(mutations_snapshot_counters, status->entry->commands);
                    }
                }
                else if (alter_version > min_metadata_version)
                {
                    auto metadata_commands = getMetadataMutationCommands(status->entry->commands);
                    if (!metadata_commands.empty())
                    {
                        partition_snapshot.emplace(mutation_version, status->entry);
                        incrementMutationsCounters(mutations_snapshot_counters, metadata_commands);
                    }
                }
                else
                {
                    seen_all_metadata_mutations = true;
                }
            }
            else if (!seen_all_data_mutations)
            {
                if (mutation_version > min_part_data_version)
                {
                    /// Copy a pointer to the whole entry to avoid extracting and copying commands.
                    /// Required commands will be copied later only for specific parts.
                    if (MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(params, status->entry->commands))
                    {
                        partition_snapshot.emplace(mutation_version, status->entry);
                        incrementMutationsCounters(mutations_snapshot_counters, status->entry->commands);
                    }
                }
                else
                {
                    seen_all_data_mutations = true;
                }
            }
        }
    }

    return std::make_shared<MutationsSnapshot>(params, std::move(mutations_snapshot_counters), std::move(mutations_snapshot), std::move(patch_parts));
}

MutationCounters ReplicatedMergeTreeQueue::getMutationCounters() const
{
    std::shared_lock lock(state_mutex);
    return mutation_counters;
}

MutationCommands ReplicatedMergeTreeQueue::getMutationCommands(
    const MergeTreeData::DataPartPtr & part, Int64 desired_mutation_version, Strings & mutation_ids) const
{
    /// NOTE: If the corresponding mutation is not found, the error is logged (and not thrown as an exception)
    /// to allow recovering from a mutation that cannot be executed. This way you can delete the mutation entry
    /// from /mutations in ZK and the replicas will simply skip the mutation.

    /// NOTE: However, it's quite dangerous to skip MUTATE_PART. Replicas may diverge if one of them have executed part mutation,
    /// and then mutation was killed before execution of MUTATE_PART on remaining replicas.

    if (part->info.getDataVersion() > desired_mutation_version)
    {
        LOG_WARNING(log, "Data version of part {} is already greater than desired mutation version {}", part->name, desired_mutation_version);
        return MutationCommands{};
    }

    std::unique_lock lock(state_mutex);
    return getMutationCommandsLocked(part, desired_mutation_version, mutation_ids, lock);
}

MutationCommands ReplicatedMergeTreeQueue::getMutationCommandsLocked(
    const MergeTreeData::DataPartPtr & part, Int64 desired_mutation_version, Strings & mutation_ids,
    std::unique_lock<SharedMutex> & /* state_lock */, bool log_missing_mutation) const
{
    if (part->info.getDataVersion() > desired_mutation_version)
    {
        if (log_missing_mutation)
            LOG_WARNING(log, "Data version of part {} is already greater than desired mutation version {}", part->name, desired_mutation_version);
        return MutationCommands{};
    }

    auto in_partition = mutations_by_partition.find(part->info.getPartitionId());
    if (in_partition == mutations_by_partition.end())
    {
        if (log_missing_mutation)
            LOG_WARNING(log, "There are no mutations for partition ID {} (trying to mutate part {} to {})", part->info.getPartitionId(), part->name, toString(desired_mutation_version));
        return MutationCommands{};
    }

    auto begin = in_partition->second.upper_bound(part->info.getDataVersion());

    auto end = in_partition->second.lower_bound(desired_mutation_version);
    if (end == in_partition->second.end() || end->first != desired_mutation_version)
    {
        if (log_missing_mutation)
            LOG_WARNING(log,
                "Mutation with version {} not found in partition ID {} (trying to mutate part {})",
                desired_mutation_version,
                part->info.getPartitionId(),
                part->name);
    }
    else
        ++end;

    const bool count_affected_rows = (*storage.getSettings())[MergeTreeSetting::count_affected_rows_in_mutations];
    MutationCommands commands;
    for (auto it = begin; it != end; ++it)
    {
        /// FIXME : This was supposed to be fixed after releasing 23.5 (it fails in Upgrade check)
        /// but it's still present https://github.com/ClickHouse/ClickHouse/issues/65275
        /// chassert(mutation_pointer < it->second->entry->znode_name);
        mutation_ids.push_back(it->second->entry->znode_name);
        const auto & commands_from_entry = it->second->entry->commands;
        /// The number of the znode identifies the mutation: unlike the block number, it is the same in all partitions.
        const UInt64 mutation_znode_number = parse<UInt64>(it->second->entry->znode_name);
        for (size_t command_index = 0; command_index < commands_from_entry.size(); ++command_index)
        {
            auto & command = commands.emplace_back(commands_from_entry[command_index]);
            if (count_affected_rows)
                command.command_identifier = MutationCommandIdentifier{mutation_znode_number, command_index};
        }
    }

    return commands;
}

void ReplicatedMergeTreeQueue::addAffectedRowsToMutations(const AffectedRowsByMutationCommandsMap & affected_rows)
{
    if (affected_rows.empty())
        return;

    std::lock_guard lock(state_mutex);
    for (const auto & [command_identifier, rows] : affected_rows)
    {
        /// A mutation killed while the part was mutated is already removed from `mutations_by_znode`, its rows are skipped.
        const String znode_name = zkutil::getSequentialNodeName("", command_identifier.mutation_number);
        if (auto it = mutations_by_znode.find(znode_name); it != mutations_by_znode.end())
            addAffectedRowsToMutation(it->second.affected_rows_by_command, command_identifier.command_index, rows, znode_name, log);
    }
}


bool ReplicatedMergeTreeQueue::hasPendingRenameForPart(
    const MergeTreeData::DataPartPtr & part, Int64 desired_mutation_version) const
{
    std::unique_lock lock(state_mutex);
    return hasPendingRenameForPartLocked(part, desired_mutation_version, lock);
}

bool ReplicatedMergeTreeQueue::hasPendingRenameForPartLocked(
    const MergeTreeData::DataPartPtr & part, Int64 desired_mutation_version,
    std::unique_lock<SharedMutex> & /* state_lock */) const
{
    auto in_partition = mutations_by_partition.find(part->info.getOriginalPartitionId());
    if (in_partition == mutations_by_partition.end())
        return false;

    const Int64 part_data_version = part->info.getDataVersion();
    const Int64 part_metadata_version = part->getMetadataVersion();

    /// The walk MutationsSnapshot::getOnFlyMutationCommandsForPart does, stopping at the first rename.
    /// Bounded to the version being executed: a rename queued after it belongs to a later mutation.
    bool seen_all_data_mutations = false;
    bool seen_all_metadata_mutations = mutation_counters.num_metadata == 0;

    for (const auto & [mutation_version, status] : in_partition->second | std::views::reverse)
    {
        if (seen_all_data_mutations && seen_all_metadata_mutations)
            break;

        if (mutation_version > desired_mutation_version)
            continue;

        const auto & entry = *status->entry;
        const auto has_rename = [&]
        {
            for (const auto & command : entry.commands)
                if (command.type == MutationCommand::Type::RENAME_COLUMN)
                    return true;
            return false;
        };

        /// Both dimensions: a RENAME_COLUMN is collected as a metadata mutation whichever kind of entry
        /// carries it, so checking only the alter-versioned ones would miss it.
        if (entry.alter_version != -1)
        {
            if (seen_all_metadata_mutations)
                continue;

            if (entry.alter_version > part_metadata_version)
            {
                if (has_rename())
                    return true;
            }
            else
                seen_all_metadata_mutations = true;
        }
        else if (!seen_all_data_mutations)
        {
            if (mutation_version > part_data_version)
            {
                if (has_rename())
                    return true;
            }
            else
                seen_all_data_mutations = true;
        }
    }

    return false;
}


void ReplicatedMergeTreeQueue::markMutationDoneByPointer(const String & znode, MutationStatus & mutation, std::lock_guard<SharedMutex> & state_lock)
{
    LOG_TRACE(log, "Marking mutation {} done because it is <= mutation_pointer ({})", znode, mutation_pointer);
    mutation.is_done = true;
    /// The pointer mtime is the time the mutation it points at was finalized.
    /// For older mutations the pointer has already been overwritten, so their
    /// completion time is unknown and `finish_time` is left zero.
    if (znode == mutation_pointer)
        mutation.finish_time = mutation_pointer_mtime;
    mutation.latest_fail_reason.clear();
    mutation.latest_fail_error_code_name.clear();
    alter_sequence.finishDataAlter(mutation.entry->alter_version, state_lock);
    if (mutation.parts_to_do.size() != 0)
    {
        LOG_INFO(log, "Seems like we jumped over mutation {} when downloaded part with bigger mutation number. "
                      "It's OK, tasks for rest parts will be skipped, but probably a lot of mutations "
                      "were executed concurrently on different replicas.", znode);
        mutation.parts_to_do.clear();
    }
}

bool ReplicatedMergeTreeQueue::tryFinalizeMutations(zkutil::ZooKeeperPtr zookeeper)
{
    std::vector<ReplicatedMergeTreeMutationEntryPtr> candidates;
    {
        std::lock_guard lock(state_mutex);

        for (auto & kv : mutations_by_znode)
        {
            const String & znode = kv.first;
            MutationStatus & mutation = kv.second;

            if (mutation.is_done)
                continue;

            if (znode <= mutation_pointer)
            {
                markMutationDoneByPointer(znode, mutation, lock);
                decrementMutationsCounters(mutation_counters, mutation.entry->commands);
            }
            else if (mutation.parts_to_do.size() == 0)
            {
                /// Why it doesn't mean that mutation 100% finished? Because when we were creating part_to_do set
                /// some INSERT queries could be in progress. So we have to double-check that no affected committing block
                /// numbers exist and no new parts were surprisingly committed.
                LOG_TRACE(log, "Will check if mutation {} is done", mutation.entry->znode_name);
                candidates.emplace_back(mutation.entry);
            }
            else
            {
                /// `mutation_pointer` means that every mutation up to it is done, so mutations are finalized in order.
                break;
            }
        }
    }

    if (candidates.empty())
        return false;
    LOG_DEBUG(log, "Trying to finalize {} mutations", candidates.size());

    /// We need to check committing block numbers and new parts which could be committed.
    /// Actually we don't need most of predicate logic here but it all the code related to committing blocks
    /// and updating queue state is implemented there.
    PartitionIdsHint partition_ids_hint;
    for (const auto & candidate : candidates)
        for (const auto & partitions : candidate->block_numbers)
            if (!candidate->checked_partitions_cache.contains(partitions.first))
                partition_ids_hint.insert(partitions.first);

    auto merge_pred = getMergePredicate(zookeeper, std::move(partition_ids_hint));

    std::vector<const ReplicatedMergeTreeMutationEntry *> finished;
    for (const auto & candidate : candidates)
    {
        if (!merge_pred->isMutationFinished(candidate->znode_name, candidate->block_numbers, candidate->checked_partitions_cache))
            break;
        finished.push_back(candidate.get());
    }

    if (!finished.empty())
    {
        {
            /// As soon as the pointer is written, the cleanup thread of another replica can remove the entries
            /// of the finalized mutations, so `updateMutations` has to know about them before the write.
            std::lock_guard lock(state_mutex);
            mutation_pointer_being_written = std::max(mutation_pointer_being_written, finished.back()->znode_name);
        }

        Coordination::Stat mutation_pointer_stat;
        zookeeper->set(zkutil::joinZooKeeperPath(replica_path, "mutation_pointer"), finished.back()->znode_name, -1, &mutation_pointer_stat);

        std::lock_guard lock(state_mutex);

        mutation_pointer = finished.back()->znode_name;
        mutation_pointer_mtime = mutation_pointer_stat.mtime / 1000;

        /// The modification time of the `mutation_pointer` znode is the finish time of all
        /// mutations finalized by this update (they are marked done by the same pointer advance).
        time_t finish_time = mutation_pointer_mtime;

        for (const ReplicatedMergeTreeMutationEntry * entry : finished)
        {
            auto it = mutations_by_znode.find(entry->znode_name);
            if (it != mutations_by_znode.end())
            {
                LOG_TRACE(log, "Mutation {} is done", entry->znode_name);
                it->second.is_done = true;
                it->second.finish_time = finish_time;
                it->second.latest_fail_reason.clear();
                it->second.latest_fail_error_code_name.clear();
                if (entry->isAlterMutation())
                {
                    LOG_TRACE(log, "Finishing data alter with version {} for entry {}", entry->alter_version, entry->znode_name);
                    alter_sequence.finishDataAlter(entry->alter_version, lock);
                }
                decrementMutationsCounters(mutation_counters, entry->commands);
            }
        }
    }

    return !finished.empty();
}


ReplicatedMergeTreeQueue::Status ReplicatedMergeTreeQueue::getStatus() const
{
    std::shared_lock lock(state_mutex);

    Status res;

    res.future_parts = static_cast<UInt32>(future_parts.size());
    res.queue_size = static_cast<UInt32>(queue.size());
    res.last_queue_update = static_cast<UInt32>(last_queue_update);

    res.inserts_in_queue = 0;
    res.merges_in_queue = 0;
    res.part_mutations_in_queue = 0;
    res.metadata_alters_in_queue = 0;
    res.queue_oldest_time = 0;
    res.inserts_oldest_time = 0;
    res.merges_oldest_time = 0;
    res.part_mutations_oldest_time = 0;

    for (const LogEntryPtr & entry : queue)
    {
        if (entry->create_time && (!res.queue_oldest_time || entry->create_time < res.queue_oldest_time))
            res.queue_oldest_time = static_cast<UInt32>(entry->create_time);

        if (entry->type == LogEntry::GET_PART || entry->type == LogEntry::ATTACH_PART)
        {
            ++res.inserts_in_queue;

            if (entry->create_time && (!res.inserts_oldest_time || entry->create_time < res.inserts_oldest_time))
            {
                res.inserts_oldest_time = static_cast<UInt32>(entry->create_time);
                res.oldest_part_to_get = entry->new_part_name;
            }
        }

        if (entry->type == LogEntry::MERGE_PARTS)
        {
            ++res.merges_in_queue;

            if (entry->create_time && (!res.merges_oldest_time || entry->create_time < res.merges_oldest_time))
            {
                res.merges_oldest_time = static_cast<UInt32>(entry->create_time);
                res.oldest_part_to_merge_to = entry->new_part_name;
            }
        }

        if (entry->type == LogEntry::MUTATE_PART)
        {
            ++res.part_mutations_in_queue;

            if (entry->create_time && (!res.part_mutations_oldest_time || entry->create_time < res.part_mutations_oldest_time))
            {
                res.part_mutations_oldest_time = static_cast<UInt32>(entry->create_time);
                res.oldest_part_to_mutate_to = entry->new_part_name;
            }
        }

        if (entry->type == LogEntry::ALTER_METADATA)
        {
            ++res.metadata_alters_in_queue;
        }
    }

    return res;
}


void ReplicatedMergeTreeQueue::getEntries(LogEntriesData & res) const
{
    res.clear();
    std::shared_lock lock(state_mutex);

    res.reserve(queue.size());
    for (const auto & entry : queue)
        res.emplace_back(*entry);
}


void ReplicatedMergeTreeQueue::getInsertTimes(time_t & out_min_unprocessed_insert_time, time_t & out_max_processed_insert_time) const
{
    out_min_unprocessed_insert_time = min_unprocessed_insert_time.load(std::memory_order_relaxed);
    out_max_processed_insert_time = max_processed_insert_time.load(std::memory_order_relaxed);
}


Strings ReplicatedMergeTreeQueue::getUnfinishedClearsOfBlockColumns(const PartitionIdToMaxBlock & partitions, const StorageInMemoryMetadata & metadata) const
{
    std::set<String> result;
    std::shared_lock lock(state_mutex);

    for (const auto & [partition_id, max_block] : partitions)
    {
        auto in_partition = mutations_by_partition.find(partition_id);
        if (in_partition == mutations_by_partition.end())
            continue;

        for (const auto & [block_number, status] : in_partition->second)
        {
            if (block_number >= max_block)
                break;

            if (!status->is_done && std::ranges::any_of(status->entry->commands, [&](const MutationCommand & command) { return command.isClearOfBlockColumns(metadata); }))
                result.insert(status->entry->znode_name);
        }
    }

    return Strings(result.begin(), result.end());
}

std::optional<MergeTreeMutationStatus> ReplicatedMergeTreeQueue::getIncompleteMutationsStatus(const String & znode_name, std::set<String> * mutation_ids) const
{

    std::shared_lock lock(state_mutex);
    auto current_mutation_it = mutations_by_znode.find(znode_name);
    /// killed
    if (current_mutation_it == mutations_by_znode.end())
        return {};

    const MutationStatus & status = current_mutation_it->second;
    MergeTreeMutationStatus result
    {
        .is_done = status.is_done,
        .latest_failed_part = status.latest_failed_part,
        .latest_fail_time = status.latest_fail_time,
        .latest_fail_reason = status.latest_fail_reason,
        .latest_fail_error_code_name = status.latest_fail_error_code_name,
    };

    if (mutation_ids && !status.latest_fail_reason.empty())
    {
        const auto & latest_failed_part_info = status.latest_failed_part_info;
        auto in_partition = mutations_by_partition.find(latest_failed_part_info.getPartitionId());
        if (in_partition != mutations_by_partition.end())
        {
            const auto & version_to_status = in_partition->second;
            auto begin_it = version_to_status.upper_bound(latest_failed_part_info.getDataVersion());
            for (auto it = begin_it; it != version_to_status.end(); ++it)
            {
                /// All mutations with the same failure
                if (!it->second->is_done && it->second->latest_fail_reason == status.latest_fail_reason)
                    mutation_ids->insert(it->second->entry->znode_name);
            }
        }
    }
    return result;
}

bool ReplicatedMergeTreeQueue::isMutationKilled(const String & znode_name) const
{
    std::shared_lock lock(state_mutex);
    return killed_mutations.contains(znode_name);
}

void ReplicatedMergeTreeQueue::rememberKilledMutation(const String & znode_name)
{
    killed_mutations.insert(znode_name);
    if (killed_mutations.size() > max_remembered_killed_mutations)
        killed_mutations.erase(killed_mutations.begin());
}

bool ReplicatedMergeTreeQueue::isRemovedMutationKilled(const MutationStatus & status) const
{
    const String & znode_name = status.entry->znode_name;
    return !status.is_done && znode_name > mutation_pointer && znode_name > mutation_pointer_being_written;
}

std::vector<MergeTreeMutationStatus> ReplicatedMergeTreeQueue::getMutationsStatus() const
{
    std::shared_lock lock(state_mutex);

    std::vector<MergeTreeMutationStatus> result;
    for (const auto & pair : mutations_by_znode)
    {
        const MutationStatus & status = pair.second;
        const ReplicatedMergeTreeMutationEntry & entry = *status.entry;
        Names parts_to_mutate = status.parts_to_do.getParts();
        Names parts_in_progress = status.parts_in_progress.getParts();

        std::map<String, String> parts_postpone_reasons_map;
        if (!status.is_done)
        {
            for (const auto & [part_name, postpone_reason] : current_parts_postpone_reasons)
            {
                if (part_name == PostponeReasons::ALL_PARTS_KEY)
                {
                    chassert(current_parts_postpone_reasons.size() == 1);
                    parts_postpone_reasons_map[part_name] = postpone_reason;
                }
                else
                {
                    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
                    auto it = entry.block_numbers.find(part_info.getPartitionId());
                    if (it != entry.block_numbers.end() && part_info.getDataVersion() < it->second)
                        parts_postpone_reasons_map[part_name] = postpone_reason;
                }
            }
        }

        for (size_t command_index = 0; command_index < entry.commands.size(); ++command_index)
        {
            const MutationCommand & command = entry.commands[command_index];
            result.push_back(MergeTreeMutationStatus
            {
                entry.znode_name,
                command.ast_text,
                entry.create_time,
                status.finish_time,
                entry.block_numbers,
                parts_in_progress,
                parts_to_mutate,
                parts_postpone_reasons_map,
                status.is_done,
                status.latest_failed_part,
                status.latest_fail_time,
                status.latest_fail_reason,
                status.latest_fail_error_code_name,
                /* is_killed = */ false,
                status.affected_rows_by_command[command_index],
            });
        }
    }

    return result;
}

/// Lock ownership is transferred to the caller via the returned QueueLocks, which the
/// thread-safety analysis cannot model.
ReplicatedMergeTreeQueue::QueueLocks ReplicatedMergeTreeQueue::lockQueue() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    QueueLocks locks{
        std::unique_lock(state_mutex, std::defer_lock),
        std::unique_lock(pull_logs_to_queue_mutex, std::defer_lock),
        std::unique_lock(update_mutations_mutex, std::defer_lock)};
    std::lock(locks.state_lock, locks.pull_logs_to_queue_lock, locks.update_mutations_lock);
    return locks;
}

ReplicatedMergeTreeQueue::SubscriberHandler
ReplicatedMergeTreeQueue::addSubscriber(ReplicatedMergeTreeQueue::SubscriberCallBack && callback,
                                        std::unordered_set<String> & out_entry_names, SyncReplicaMode sync_mode,
                                        const std::unordered_set<String> & src_replicas)
{
    std::lock_guard<SharedMutex> lock(state_mutex);
    std::lock_guard lock_subscribers(subscribers_mutex);

    if (sync_mode != SyncReplicaMode::PULL)
    {
        /// We must get the list of entries to wait atomically with adding the callback
        bool lightweight_entries_only = sync_mode == SyncReplicaMode::LIGHTWEIGHT;
        static constexpr std::array lightweight_entries =
        {
            LogEntry::GET_PART,
            LogEntry::ATTACH_PART,
            LogEntry::DROP_RANGE,
            LogEntry::REPLACE_RANGE,
            LogEntry::DROP_PART
        };

        std::unordered_set<String> existing_replicas;
        if (!src_replicas.empty())
        {
            Strings unfiltered_hosts = storage.getZooKeeper()->getChildren(zookeeper_path + "/replicas");
            existing_replicas.reserve(unfiltered_hosts.size());

            for (const auto & host : unfiltered_hosts)
                existing_replicas.emplace(host);

            for (const auto & requested_replica : src_replicas)
            {
                if (!existing_replicas.contains(requested_replica))
                {
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "SYSTEM SYNC REPLICA FROM '{}' failed: replica does not exist. "
                        "Available replicas at '{}/replicas': {}",
                        requested_replica,
                        zookeeper_path,
                        fmt::join(unfiltered_hosts, ", ")
                    );
                }
            }
        }

        out_entry_names.reserve(queue.size());

        for (const auto & entry : queue)
        {
            bool entry_matches = !lightweight_entries_only || std::find(lightweight_entries.begin(), lightweight_entries.end(), entry->type) != lightweight_entries.end();
            if (!entry_matches)
                continue;

            // `src_replicas` is used for specified sets of replicas; however, we also account for
            // entries from removed or unknown replicas. This is necessary because the `source_replica`
            // field in a replication queue entry doesn't always indicate the current existence or state
            // of the part in that replica. Therefore, we include entries from replicas not listed in zookeeper.
            // The `need_wait_for_entry` condition ensures:
            // 1. Waiting for entries from both specified (`src_replicas`) and potentially removed
            //    or unknown replicas, as `source_replica` may not reflect the current part status.
            // 2. Handling cases where parts become broken (e.g., due to a hard restart) leading to
            //    changes in the source replica or empty `source_replica` fields.

            // Example Scenario:
            // - A part is added on replica1 and fetched by replica2. If the part on replica1 breaks and
            //   replica1 schedules a re-fetch from another source, a GET_PART entry with an empty
            //   `source_replica` may be created.
            // - If replica3 is added and replica2 (with the intact part) is removed, SYNC .. FROM replica2
            //   might not account for the re-fetch need from replica1, risking data inconsistencies.
            // - Therefore, `need_wait_for_entry` considers entries with specified sources, those not in
            //   zookeeper->getChildren(zookeeper_path + "/replicas"), and entries with empty `source_replica`.

            bool is_entry_from_specified_replica = src_replicas.contains(entry->source_replica);

            chassert(!existing_replicas.contains(""));
            bool is_entry_from_removed_or_unknown_replica = !existing_replicas.contains(entry->source_replica) || entry->source_replica.empty();

            bool need_wait_for_entry = src_replicas.empty() || is_entry_from_specified_replica || is_entry_from_removed_or_unknown_replica;

            if (need_wait_for_entry)
            {
                out_entry_names.insert(entry->znode_name);
            }
        }

        LOG_TRACE(log, "Waiting for {} entries to be processed: {}", out_entry_names.size(), fmt::join(out_entry_names, ", "));
    }

    auto it = subscribers.emplace(subscribers.end(), std::move(callback));

    /// Atomically notify about current size
    (*it)(queue.size(), nullptr);

    return SubscriberHandler(it, *this);
}

void ReplicatedMergeTreeQueue::notifySubscribersOnPartialShutdown()
{
    size_t queue_size = 0;
    {
        std::lock_guard<SharedMutex> lock(state_mutex);
        queue_size = queue.size();
    }
    std::lock_guard lock_subscribers(subscribers_mutex);
    for (auto & subscriber_callback : subscribers)
        subscriber_callback(queue_size, nullptr);
}

ReplicatedMergeTreeQueue::SubscriberHandler::~SubscriberHandler()
{
    std::lock_guard lock(queue.subscribers_mutex);
    queue.subscribers.erase(it);
}

void ReplicatedMergeTreeQueue::notifySubscribers(size_t new_queue_size, const String * removed_log_entry_id)
{
    std::lock_guard lock_subscribers(subscribers_mutex);
    for (auto & subscriber_callback : subscribers)
        subscriber_callback(new_queue_size, removed_log_entry_id);
}

String padIndex(Int64 index)
{
    String index_str = toString(index);
    return std::string(10 - index_str.size(), '0') + index_str;
}

void ReplicatedMergeTreeQueue::removeCurrentPartsFromMutations()
{
    std::lock_guard state_lock(state_mutex);
    for (const auto & part_name : current_parts.getParts())
        removeCoveredPartsFromMutations(part_name, /*remove_part = */ false, /*remove_covered_parts = */ true);
}

}
