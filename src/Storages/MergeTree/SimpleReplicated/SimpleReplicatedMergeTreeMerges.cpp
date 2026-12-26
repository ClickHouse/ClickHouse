#include <Storages/StorageSimpleReplicatedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/ConstructFuturePart.h>
#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/IPartsCollector.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/MemoryTracker.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 alter_sync;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsInt64 replication_wait_for_inactive_replica_timeout;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
}

namespace ErrorCodes
{
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNFINISHED;
}


/** A merge can be assigned for the parts that this replica has and that are in the common set of parts.
  * The methods are called while `state_mutex` of the storage is locked, see `selectAndAssignMerge`.
  */
class SimpleReplicatedPartsCollector final : public IPartsCollector
{
public:
    SimpleReplicatedPartsCollector(const StorageSimpleReplicatedMergeTree & storage_, Int64 metadata_version_)
        : storage(storage_), metadata_version(metadata_version_)
    {
    }

    CollectedPartsRanges grabAllPossibleRanges(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::optional<PartitionIdsHint> & partitions_hint,
        LogSeriesLimiter & series_log) const override
    {
        auto parts = filterByPartitions(storage.getDataPartsVectorForInternalUsage(), partitions_hint);
        auto partitions_stats = calculateStatisticsForParts(parts, current_time);
        auto ranges = splitRangeByPredicate(
            std::move(parts), [this](const MergeTreeDataPartPtr & part) { return canUsePart(part); }, series_log);
        return {constructPartsRanges(std::move(ranges), metadata_snapshot, storage_policy, current_time), std::move(partitions_stats)};
    }

    [[nodiscard]] std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::string & partition_id) const override TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        auto parts = filterByPartitions(storage.getDataPartsVectorForInternalUsage(), PartitionIdsHint{partition_id});

        if (auto result = checkAllPartsSatisfyPredicate(parts, [this](const MergeTreeDataPartPtr & part) { return canUsePart(part); }); !result)
            return std::unexpected(std::move(result.error()));

        /// All parts of the partition must be on this replica.
        size_t num_common_parts = 0;
        if (auto it = storage.common_parts.find(partition_id); it != storage.common_parts.end())
        {
            for (const auto & [info, name] : it->second)
                if (!StorageSimpleReplicatedMergeTree::isDropMarker(info))
                    ++num_common_parts;
        }

        if (num_common_parts != parts.size())
            return std::unexpected(PreformattedMessage::create(
                "The replica does not have all parts of the partition {} yet ({} of {})", partition_id, parts.size(), num_common_parts));

        auto ranges = constructPartsRanges({std::move(parts)}, metadata_snapshot, storage_policy, current_time);
        chassert(ranges.size() == 1);
        return std::move(ranges.front());
    }

private:
    [[nodiscard]] std::expected<void, PreformattedMessage> canUsePart(const MergeTreeDataPartPtr & part) const TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        if (!storage.hasCommonPart(part->info, part->name))
            return std::unexpected(PreformattedMessage::create(
                "Part {} is not in the common set of parts: it is replaced by a part that this replica does not have yet", part->name));

        if (part->getMetadataVersion() > metadata_version)
            return std::unexpected(PreformattedMessage::create(
                "Part {} has the metadata version {} that is newer than the metadata version of the table {}",
                part->name, part->getMetadataVersion(), metadata_version));

        if (storage.merger_mutator.merges_blocker.isCancelledForPartition(part->info.getPartitionId()))
            return std::unexpected(PreformattedMessage::create("Merges are stopped in the partition of part {}", part->name));

        return {};
    }

    const StorageSimpleReplicatedMergeTree & storage;
    const Int64 metadata_version;
};


class SimpleReplicatedMergePredicate final : public IMergePredicate
{
public:
    explicit SimpleReplicatedMergePredicate(const StorageSimpleReplicatedMergeTree & storage_)
        : storage(storage_)
    {
    }

    [[nodiscard]] std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        if (left.info.getPartitionId() != right.info.getPartitionId())
            return std::unexpected(PreformattedMessage::create("Parts {} and {} belong to different partitions", left.name, right.name));

        if (left.info.isPatch() || right.info.isPatch())
            return std::unexpected(PreformattedMessage::create("One of parts ({}, {}) is a patch part", left.name, right.name));

        if (left.is_in_volume_where_merges_avoid || right.is_in_volume_where_merges_avoid)
            return std::unexpected(
                PreformattedMessage::create("One of parts ({}, {}) lies on volume where merges should be avoided", left.name, right.name));

        if (left.projection_names != right.projection_names)
            return std::unexpected(PreformattedMessage::create(
                "Parts have different projection sets: {} in '{}' and {} in '{}'",
                left.projection_names, left.name, right.projection_names, right.name));

        /// The parts must not be separated by a mutation that is applied to the left part and is not applied to the right part.
        Int64 left_mutation_version = storage.getCurrentMutationVersion(left.info.getDataVersion());
        Int64 right_mutation_version = storage.getCurrentMutationVersion(right.info.getDataVersion());
        if (left_mutation_version != right_mutation_version)
            return std::unexpected(PreformattedMessage::create(
                "Current mutation versions of parts {} and {} differ: {} and {} respectively",
                left.name, right.name, left_mutation_version, right_mutation_version));

        /// There must be no parts of the common set between the parts:
        /// neither the parts that this replica does not have, nor the markers of removed ranges.
        if (!storage.areAdjacentInCommonSet(left.info, right.info))
            return std::unexpected(PreformattedMessage::create(
                "There are parts in the common set of parts between {} and {} that this replica does not have, or a range between them was removed recently",
                left.name, right.name));

        /// If a part between the parts was removed, but it is not deleted from disk yet,
        /// the merged part must cover it, otherwise the parts will intersect after a restart of the server.
        {
            auto parts_lock = storage.readLockParts();

            auto begin = storage.data_parts_by_info.find(left.info);
            auto end = storage.data_parts_by_info.find(right.info);
            if (begin == storage.data_parts_by_info.end() || end == storage.data_parts_by_info.end())
                return std::unexpected(PreformattedMessage::create("One of parts ({}, {}) was removed", left.name, right.name));

            UInt32 max_level = 0;
            Int64 max_mutation = 0;
            for (auto it = begin; it != end; ++it)
            {
                if (it == storage.data_parts_by_info.end())
                    return std::unexpected(PreformattedMessage::create("Parts {} and {} are in the wrong order", left.name, right.name));

                max_level = std::max(max_level, (*it)->info.level);
                max_mutation = std::max(max_mutation, (*it)->info.mutation);
            }

            if (max_level > std::max(left.info.level, right.info.level) || max_mutation > std::max(left.info.mutation, right.info.mutation))
                return std::unexpected(PreformattedMessage::create(
                    "There is an outdated part in a gap between two active parts ({}, {}) with merge level {} or mutation version {} "
                    "higher than these active parts have", left.name, right.name, max_level, max_mutation));
        }

        return {};
    }

    [[nodiscard]] PartsRange getPatchesToApplyOnMerge(const PartsRange &) const override
    {
        return {};
    }

private:
    const StorageSimpleReplicatedMergeTree & storage;
};


Int64 StorageSimpleReplicatedMergeTree::getCurrentMutationVersion(Int64 data_version) const
{
    auto it = mutations.upper_bound(data_version);
    if (it == mutations.begin())
        return 0;
    --it;
    return it->first;
}

std::expected<String, SelectMergeFailure> StorageSimpleReplicatedMergeTree::selectAndAssignMerge(
    const zkutil::ZooKeeperPtr & zookeeper,
    const StorageMetadataPtr & metadata_snapshot,
    bool aggressive,
    const String & partition_id,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    bool optimize_skip_merged_partitions)
{
    FutureMergedMutatedPartPtr future_part;
    Int32 mutations_version = -1;

    {
        /// The parts are selected while the mutex is locked, so the state does not change during the selection.
        std::lock_guard lock(state_mutex);

        if (merger_mutator.merges_blocker.isCancelledForPartition(partition_id))
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("Merges are stopped"),
            });

        if (!canEnqueueBackgroundTask())
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("Current background tasks memory usage ({}) is more than the limit ({})",
                    formatReadableSizeWithBinarySuffix(background_memory_tracker.get()),
                    formatReadableSizeWithBinarySuffix(background_memory_tracker.getSoftLimit())),
            });

        auto merge_predicate = std::make_shared<SimpleReplicatedMergePredicate>(*this);
        auto parts_collector = std::make_shared<SimpleReplicatedPartsCollector>(*this, metadata_snapshot->getMetadataVersion());

        std::expected<MergeSelectorChoices, SelectMergeFailure> select_result;

        if (partition_id.empty())
        {
            UInt64 max_source_parts_bytes_for_merge = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);
            UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(*this);
            bool merge_with_ttl_allowed = getTotalMergesWithTTLInMergeList() < (*getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool];

            if (max_source_parts_bytes_for_merge == 0)
                return std::unexpected(SelectMergeFailure{
                    .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                    .explanation = PreformattedMessage::create("Current value of max_source_parts_bytes is zero"),
                });

            select_result = merger_mutator.selectPartsToMerge(
                parts_collector,
                merge_predicate,
                MergeSelectorApplier(
                    /*merge_constraints=*/ {{max_source_parts_bytes_for_merge, max_result_part_rows}},
                    /*merge_with_ttl_allowed=*/ merge_with_ttl_allowed,
                    /*aggressive=*/ aggressive,
                    /*range_filter=*/ nullptr,
                    /*storage_id=*/ getStorageID()),
                /*partitions_hint=*/ std::nullopt);
        }
        else
        {
            select_result = merger_mutator.selectAllPartsToMergeWithinPartition(
                metadata_snapshot,
                parts_collector,
                merge_predicate,
                partition_id,
                final,
                optimize_skip_merged_partitions);
        }

        if (!select_result.has_value())
            return std::unexpected(std::move(select_result.error()));

        chassert(select_result->size() == 1);

        auto constructed_part = constructFuturePart(*this, select_result->front(), {DataPartState::Active});
        if (!constructed_part)
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("Can't construct future part from source parts ({})", constructed_part.error().text),
            });

        future_part = std::move(*constructed_part);
        mutations_version = mutations_node_version;
    }

    /// The parts are merged with the metadata as of their data version, see `getMetadataAsOfDataVersion`.
    String unfillable_column;
    const auto metadata_as_of_data_version = getMetadataAsOfDataVersion(
        metadata_snapshot, future_part->parts, future_part->part_info.getDataVersion(), /*for_merge=*/ true, &unfillable_column);

    /// The merge would write other values into a column that some of the parts do not have than the queries read from these parts now.
    /// The parts are merged after the mutations are applied to them: then they have the current structure of the table.
    if (!unfillable_column.empty())
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create(
                "Cannot merge parts from {} to {}: the mutations of ALTER queries are not applied to them yet, "
                "and the default value or the type of the column {}, which some of the parts do not have, was changed after that",
                future_part->parts.front()->name, future_part->parts.back()->name, unfillable_column),
        });

    /// If it is not the metadata of the table, the rows would be compared by the previous structure of the table,
    /// while the query is checked with the current one (and it can name the columns that the previous structure does not have).
    if (deduplicate && metadata_as_of_data_version != metadata_snapshot)
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create(
                "Cannot deduplicate the rows of parts from {} to {}: the mutations of ALTER queries are not applied to them yet, "
                "so the parts do not have the current structure of the table",
                future_part->parts.front()->name, future_part->parts.back()->name),
        });

    PartEntry entry;
    entry.type = PartEntry::Type::Merge;
    entry.create_time = time(nullptr);
    entry.creator = replica_name;
    entry.merge_type = future_part->merge_type;
    entry.deduplicate = deduplicate;
    entry.deduplicate_by_columns = deduplicate_by_columns;

    /// A merge of a whole partition that is selected by its age removes the deleted rows of `ReplacingMergeTree` if it is allowed.
    const auto storage_settings = getSettings();
    entry.cleanup = cleanup
        || (future_part->final
            && (*storage_settings)[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
            && (*storage_settings)[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
            && (*storage_settings)[MergeTreeSetting::min_age_to_force_merge_seconds]
            && (*storage_settings)[MergeTreeSetting::min_age_to_force_merge_on_partition_only]);
    entry.part_type = future_part->part_format.part_type.toString();
    entry.storage_type = future_part->part_format.storage_type.toString();
    for (const auto & part : future_part->parts)
        entry.source_parts.push_back(part->name);

    return assignMerge(zookeeper, std::move(entry), future_part->part_info, future_part->name, mutations_version);
}

std::expected<String, SelectMergeFailure> StorageSimpleReplicatedMergeTree::assignMerge(
    const zkutil::ZooKeeperPtr & zookeeper, PartEntry entry, const MergeTreePartInfo & new_part_info, const String & new_part_name, Int32 mutations_version)
{
    const String & new_partition_id = new_part_info.getPartitionId();

    /// Replace the source parts with the result part in the common set of parts.
    /// It fails if some of the source parts was changed, replaced or removed by another replica.
    Coordination::Requests ops;
    auto code = Coordination::Error::ZNONODE;
    if (prepareReplacementOfSourceParts(zookeeper, new_partition_id, entry, ops))
    {
        addCreatePartRequests(ops, getPartPath(new_partition_id, new_part_name), entry);
        /// All mutations with versions less than the data versions of the parts must be known,
        /// otherwise the parts with different sets of applied mutations could be merged.
        ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "mutations"), mutations_version));

        Coordination::Responses responses;
        code = zookeeper->tryMulti(ops, responses);
    }

    if (code != Coordination::Error::ZOK)
    {
        /// The state in memory is not up to date.
        {
            std::lock_guard lock(changes_in_keeper->mutex);
            changes_in_keeper->parts_in_partitions.insert(new_partition_id);
            changes_in_keeper->mutations = true;
        }
        sync_task->schedule();

        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create(
                "Cannot assign the merge of parts into {}, because the common set of parts or the mutations were changed concurrently: {}",
                new_part_name, Coordination::errorMessage(code)),
        });
    }

    LOG_DEBUG(log, "Assigned the merge of {} parts from {} to {} into {}",
        entry.source_parts.size(), entry.source_parts.front(), entry.source_parts.back(), new_part_name);

    {
        std::lock_guard lock(state_mutex);
        for (const auto & source_part_name : entry.source_parts)
            removeCommonPart(source_part_name);
        addCommonPart(new_part_name);

        /// A replica of `DistributedMergeTree` has only some of the parts.
        if (shouldObtainPart(new_part_info, new_part_name))
        {
            MissingPart missing_part;
            missing_part.info = new_part_info;
            missing_part.first_seen_time = time(nullptr);
            missing_part.rows_missing_since = missing_part.first_seen_time;
            missing_parts.emplace(new_part_name, std::move(missing_part));
        }
    }

    return new_part_name;
}

std::optional<String> StorageSimpleReplicatedMergeTree::selectAndAssignMutation(const zkutil::ZooKeeperPtr & zookeeper)
{
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    const Int64 metadata_version = metadata_snapshot->getMetadataVersion();
    const size_t max_ast_elements = getContext()->getSettingsRef()[Setting::max_expanded_ast_elements];

    DataPartPtr source_part;
    MergeTreePartInfo new_part_info;
    Int32 mutations_version = -1;

    {
        std::lock_guard lock(state_mutex);

        if (mutations.empty() || mutations.rbegin()->second.is_done)
            return {};

        mutations_version = mutations_node_version;

        size_t max_source_part_size = CompactionStatistics::getMaxSourcePartBytesForMutation(*this);
        if (max_source_part_size == 0)
        {
            LOG_DEBUG(log, "Not enough idle threads to apply mutations at the moment. "
                "See settings 'number_of_free_entries_in_pool_to_execute_mutation' and 'background_pool_size'");
            return {};
        }

        for (const auto & part : getDataPartsVectorForInternalUsage())
        {
            if (!hasCommonPart(part->info, part->name))
                continue;

            if (merger_mutator.merges_blocker.isCancelledForPartition(part->info.getPartitionId()))
                continue;

            auto mutations_begin = mutations.upper_bound(part->info.getDataVersion());
            if (mutations_begin == mutations.end())
                continue;

            if (part->getBytesOnDisk() > max_source_part_size)
                continue;

            /// The mutations of metadata can be applied to the part only by the replica that has applied the metadata.
            if (part->getMetadataVersion() > metadata_version)
                continue;

            /// Apply as many mutations at once as possible.
            Int64 target_version = 0;
            size_t ast_elements = 0;
            for (auto it = mutations_begin; it != mutations.end(); ++it)
            {
                const auto & mutation = it->second;

                if (mutation.alter_version > metadata_version)
                    break;

                /// The mutations before an ALTER are applied with the metadata that the table had before it,
                /// see `getMetadataAsOfDataVersion`, so the mutation of an ALTER is not applied along with the previous mutations.
                /// (The metadata of a task is not older than the metadata that the part is written with.)
                if (target_version && mutation.alter_version > part->getMetadataVersion())
                    break;

                size_t commands_size = 0;
                for (const auto & command : *mutation.commands)
                    commands_size += command.ast()->size();

                if (target_version && ast_elements + commands_size >= max_ast_elements)
                    break;

                /// A mutation with a barrier command is applied separately.
                if (mutation.commands->containBarrierCommand())
                {
                    if (!target_version)
                        target_version = it->first;
                    break;
                }

                target_version = it->first;
                ast_elements += commands_size;

                /// A dropped or renamed column is removed from the part after all other commands,
                /// so the next mutation must not be applied by the same task.
                if (std::ranges::any_of(*mutation.commands, [](const MutationCommand & command) { return command.isDropOrRename(); }))
                    break;
            }

            if (!target_version)
                continue;

            source_part = part;
            new_part_info = part->info;
            new_part_info.mutation = target_version;
            break;
        }
    }

    if (!source_part)
        return {};

    String new_part_name = source_part->getNewName(new_part_info);
    const String partition_id = new_part_info.getPartitionId();

    PartEntry entry;
    entry.type = PartEntry::Type::Mutate;
    entry.create_time = time(nullptr);
    entry.creator = replica_name;
    entry.source_parts.push_back(source_part->name);
    entry.part_type = source_part->getFormat().part_type.toString();
    entry.storage_type = source_part->getFormat().storage_type.toString();
    entry.mutations_version = mutations_version;

    Coordination::Requests ops;
    auto code = Coordination::Error::ZNONODE;
    if (prepareReplacementOfSourceParts(zookeeper, partition_id, entry, ops))
    {
        addCreatePartRequests(ops, getPartPath(partition_id, new_part_name), entry);
        /// The mutations that this replica knows must be exactly the mutations that exist: the result part gets the version
        /// of the last of them, so no mutation with a lesser version can be applied to it later. In particular, the replica could
        /// have created a mutation without knowing about a mutation that was created by another replica just before it.
        /// The version is written to the entry, so other replicas produce the part only when they know these mutations as well.
        ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "mutations"), mutations_version));

        Coordination::Responses responses;
        code = zookeeper->tryMulti(ops, responses);
    }

    if (code != Coordination::Error::ZOK)
    {
        LOG_DEBUG(log, "Cannot assign the mutation of part {} to {}, because the common set of parts or the mutations were changed concurrently: {}",
            source_part->name, new_part_name, Coordination::errorMessage(code));

        {
            std::lock_guard lock(changes_in_keeper->mutex);
            changes_in_keeper->parts_in_partitions.insert(partition_id);
            changes_in_keeper->mutations = true;
        }
        sync_task->schedule();
        return {};
    }

    LOG_DEBUG(log, "Assigned the mutation of part {} to {}", source_part->name, new_part_name);

    {
        std::lock_guard lock(state_mutex);
        removeCommonPart(source_part->name);
        addCommonPart(new_part_name);

        MissingPart missing_part;
        missing_part.info = new_part_info;
        missing_part.first_seen_time = time(nullptr);
        missing_part.rows_missing_since = missing_part.first_seen_time;
        missing_parts.emplace(new_part_name, std::move(missing_part));
    }

    return new_part_name;
}

void StorageSimpleReplicatedMergeTree::waitForPart(const String & part_name, ContextPtr query_context)
{
    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const UInt64 timeout_ms = query_context->getSettingsRef()[Setting::receive_timeout].totalMilliseconds();

    Stopwatch watch;
    std::unique_lock lock(state_mutex);

    while (true)
    {
        checkCanContinueWaiting(query_context);

        /// The part is obtained, or it is already replaced by another part that is obtained.
        if (getActiveContainingPart(info))
            return;

        /// Another replica can produce the part and replace it with a part that contains it (by a merge or a mutation)
        /// before this replica obtains it. Then this replica has neither of them, and it has to obtain the latter.
        const String common_part_name = getContainingCommonPart(info);

        /// The data of the part was removed from the table.
        if (!common_part_name.empty() && isDropMarker(MergeTreePartInfo::fromPartName(common_part_name, format_version)))
            return;

        String reason;
        if (common_part_name.empty())
        {
            /// The state in memory can be behind the state in Keeper (the partition of the part may be not listed yet,
            /// for example), so whether the data was removed is checked in Keeper.
            lock.unlock();

            if (isPartRemovedFromCommonSet(getZooKeeper(), info))
                return;

            {
                std::lock_guard changes_lock(changes_in_keeper->mutex);
                changes_in_keeper->parts_in_partitions.insert(info.getPartitionId());
            }
            sync_task->schedule();

            lock.lock();
        }
        else if (auto it = missing_parts.find(common_part_name); it != missing_parts.end())
        {
            const auto & part_state = it->second;

            if (!part_state.is_processing && part_state.num_tries > 0 && !part_state.last_exception.empty()
                && !part_state.last_failure_is_mismatch && !part_state.is_postponed)
            {
                throw Exception(ErrorCodes::UNFINISHED,
                    "Part {} is not produced yet, the last attempt has failed: {}. It will be tried again in background",
                    common_part_name, part_state.last_exception);
            }

            /// If the replica has nothing to do for the part (for example, it waits for another replica to produce it), tell why.
            if (part_state.is_postponed)
                reason = fmt::format(" ({})", part_state.last_exception);
        }
        else if (isPartProducedByOneReplica())
        {
            /// This replica does not store the part: the part is waited for until another replica has produced it.
            const auto common_info = MergeTreePartInfo::fromPartName(common_part_name, format_version);
            lock.unlock();

            PartEntryInKeeper common_entry;
            const bool is_produced = tryReadPartEntry(getZooKeeper(), getPartPath(common_info, common_part_name), common_entry)
                && common_entry.entry.isProduced();

            lock.lock();
            if (is_produced)
                return;

            reason = " (the replica does not store the part, and another replica has not produced it yet)";
        }

        if (watch.elapsedMilliseconds() >= timeout_ms)
        {
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "Timeout exceeded while waiting for the part {} to be produced by the replica{}. It will be produced in background",
                common_part_name.empty() ? part_name : common_part_name, reason);
        }

        state_changed.wait_for(lock, std::chrono::milliseconds(200));
    }
}

void StorageSimpleReplicatedMergeTree::waitForPartsOnReplicas(const Strings & part_names, bool only_active, ContextPtr query_context)
{
    auto zookeeper = getZooKeeper();
    const Int64 inactive_timeout_seconds = query_context->getSettingsRef()[Setting::replication_wait_for_inactive_replica_timeout];

    std::vector<MergeTreePartInfo> infos;
    for (const auto & part_name : part_names)
        infos.push_back(MergeTreePartInfo::fromPartName(part_name, format_version));

    /// The query waits for the replicas that exist when the wait starts, like `ReplicatedMergeTree` does:
    /// a replica that is created later can take a long time to obtain all parts, and it is not what the query asked for.
    /// It is also true for a replica that is dropped and created again with the same name, see `getReplicasToWait`.
    const ReplicasToWait replicas_to_wait = getReplicasToWait(zookeeper, query_context);

    Stopwatch watch;
    while (true)
    {
        checkCanContinueWaiting(query_context);

        /// A replica that is removed in the meantime is not waited for, it is checked after reading the state of the replicas.
        Strings replicas;
        for (const auto & [replica, _] : replicas_to_wait)
            replicas.push_back(replica);

        NameSet unfinished_replicas;

        for (const auto & info : infos)
        {
            const String partition_path = getPartitionPath(info.getPartitionId());

            /// The node of a partition is never removed while the table exists, so every error is an exception.
            const Strings names_in_partition = zookeeper->getChildren(partition_path);

            /// The part can be merged, mutated or removed while we are waiting, then the part that contains it is checked.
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

            if (containing_part.empty())
                continue;

            PartEntryInKeeper containing;
            if (!tryReadPartEntry(zookeeper, zkutil::joinZooKeeperPath(partition_path, containing_part), containing))
            {
                /// It was replaced just now, look again.
                unfinished_replicas.insert(replicas.begin(), replicas.end());
                continue;
            }

            /// For a marker of a removed range: the replicas that have removed the parts.
            for (const auto & replica : replicas)
                if (!containing.entry.hasReplica(replica))
                    unfinished_replicas.insert(replica);
        }

        if (unfinished_replicas.empty())
            return;

        NameSet active_unfinished_replicas;
        for (const auto & replica : unfinished_replicas)
            if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", replica, "is_active")))
                active_unfinished_replicas.insert(replica);

        /// The state that was read can belong to a replica that is removed, or dropped and created again with the same name, in the meantime.
        const NameSet remaining_replicas = getRemainingReplicasToWait(zookeeper, replicas_to_wait);
        std::erase_if(unfinished_replicas, [&](const String & replica) { return !remaining_replicas.contains(replica); });
        if (unfinished_replicas.empty())
            return;

        bool has_active_unfinished_replica = false;
        for (const auto & replica : unfinished_replicas)
            if (active_unfinished_replicas.contains(replica))
                has_active_unfinished_replica = true;

        if (!has_active_unfinished_replica && only_active)
            return;

        if (!has_active_unfinished_replica && inactive_timeout_seconds >= 0 && watch.elapsedSeconds() >= static_cast<double>(inactive_timeout_seconds))
            throw Exception(ErrorCodes::UNFINISHED,
                "The parts are produced by this replica, but some replicas are inactive right now: {}. They will obtain the parts when they become active",
                fmt::join(unfinished_replicas, ", "));

        sleepForMilliseconds(100);
    }
}

bool StorageSimpleReplicatedMergeTree::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSimpleReplicatedMergeTree::optimize");
    assertCanWrite();
    stopDelayingMergesAfterStartup();

    auto metadata_snapshot_handle = getInMemoryMetadataPtr(query_context, false);
    StorageMetadataPtr metadata_snapshot = metadata_snapshot_handle;
    const auto & query_settings = query_context->getSettingsRef();

    const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
    if (deduplicate && metadata_snapshot->hasProjections()
        && (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
            "Please drop all projections manually before running the query, "
            "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
            getStorageID().getTableName());

    if (cleanup)
    {
        if (merging_params.mode != MergingParams::Mode::Replacing)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE with CLEANUP table: only ReplacingMergeTree can be CLEANUP");

        if (!(*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");
    }

    auto zookeeper = getZooKeeper();

    /// Make sure that the replica knows about the current state of the table.
    {
        std::lock_guard lock(changes_in_keeper->mutex);
        changes_in_keeper->everything = true;
    }
    syncWithKeeper(zookeeper);

    auto handle_noop = [&](const PreformattedMessage & reason)
    {
        constexpr auto message = "Cannot OPTIMIZE table: {}";
        LOG_INFO(log, message, reason.text);

        if (query_settings[Setting::optimize_throw_if_noop])
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, message, reason.text);

        return false;
    };

    /// Assigns a merge in the partition (or in any partition if it is empty). Returns the name of the result part or nothing if there is nothing to merge.
    auto assign_merge = [&](const String & partition_id, bool final_in_partition) -> std::expected<std::optional<String>, PreformattedMessage>
    {
        const UInt64 timeout_ms = (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations].totalMilliseconds();
        Stopwatch watch;

        while (true)
        {
            auto result = selectAndAssignMerge(
                zookeeper, metadata_snapshot, /*aggressive=*/ true, partition_id, final_in_partition,
                deduplicate, deduplicate_by_columns, cleanup,
                query_settings[Setting::optimize_skip_merged_partitions]);

            if (result)
                return std::optional<String>(*result);

            if (result.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
                return std::optional<String>();

            /// The parts of the partition can be unavailable for a merge, because the replica is obtaining the parts that will replace them,
            /// because the state of the replica is not up to date, or (for a merge that deduplicates the rows)
            /// because the mutation of an ALTER is not applied to them yet. Wait and try again.
            if (!final_in_partition || watch.elapsedMilliseconds() >= timeout_ms)
                return std::unexpected(std::move(result.error().explanation));

            {
                std::unique_lock lock(state_mutex);
                checkCanContinueWaiting(query_context);
                state_changed.wait_for(lock, std::chrono::milliseconds(100));
            }

            syncWithKeeper(zookeeper);
        }
    };

    Strings assigned_parts;

    if (!partition && final)
    {
        /// The partitions of the common set of parts: a replica of `DistributedMergeTree` has only some of the parts.
        NameSet partition_ids;
        {
            std::lock_guard lock(state_mutex);
            for (const auto & [partition_id, parts] : common_parts)
                if (std::ranges::any_of(parts, [](const auto & elem) { return !isDropMarker(elem.first); }))
                    partition_ids.insert(partition_id);
        }

        for (const auto & partition_id : partition_ids)
        {
            auto result = assign_merge(partition_id, true);
            if (!result)
                return handle_noop(result.error());
            if (*result)
                assigned_parts.push_back(**result);
        }
    }
    else
    {
        String partition_id;
        if (partition)
            partition_id = getPartitionIDFromQuery(partition, query_context);

        auto result = assign_merge(partition_id, final);
        if (!result)
            return handle_noop(result.error());

        if (!*result)
        {
            if (!final)
                return handle_noop(PreformattedMessage::create("There is nothing to merge"));
        }
        else
            assigned_parts.push_back(**result);
    }

    background_operations_assignee.trigger();

    if (query_settings[Setting::alter_sync] != 0)
    {
        for (const auto & part_name : assigned_parts)
            waitForPart(part_name, query_context);
    }

    if (query_settings[Setting::alter_sync] >= 2)
        waitForPartsOnReplicas(assigned_parts, /*only_active=*/ query_settings[Setting::alter_sync] == 3, query_context);

    return true;
}

}
