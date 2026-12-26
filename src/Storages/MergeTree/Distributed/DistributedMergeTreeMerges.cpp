#include <Storages/StorageDistributedMergeTree.h>

#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/IPartsCollector.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/MemoryTracker.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <chrono>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
}

namespace
{

/// How often the entry of a part that could not be merged (it is not produced yet, or it is not on enough replicas) is read again
/// by the replica that assigns merges.
constexpr UInt64 MERGE_CANDIDATE_CHECK_PERIOD_MS = 500;

constexpr size_t KEEPER_BATCH_SIZE = 100;

constexpr auto PRODUCTION_LOCK_NODE = "lock";

UInt64 nowMilliseconds()
{
    return static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

/// The parts that can be merged are prepared by the storage from the common set of parts:
/// a range is a sequence of adjacent parts of a partition, each of which can be merged with its neighbours.
class DistributedMergeTreePartsCollector final : public IPartsCollector
{
public:
    DistributedMergeTreePartsCollector(PartsRanges ranges_, PartitionsStatistics partitions_stats_, NameSet partitions_with_other_parts_)
        : ranges(std::move(ranges_))
        , partitions_stats(std::move(partitions_stats_))
        , partitions_with_other_parts(std::move(partitions_with_other_parts_))
    {
    }

    CollectedPartsRanges grabAllPossibleRanges(
        const StorageMetadataPtr &,
        const StoragePolicyPtr &,
        const time_t &,
        const std::optional<PartitionIdsHint> & partitions_hint,
        LogSeriesLimiter &) const override
    {
        CollectedPartsRanges res;
        for (const auto & range : ranges)
            if (!partitions_hint || partitions_hint->contains(range.front().info.getPartitionId()))
                res.ranges.push_back(range);

        for (const auto & [partition_id, stats] : partitions_stats)
            if (!partitions_hint || partitions_hint->contains(partition_id))
                res.partitions_stats.emplace(partition_id, stats);

        return res;
    }

    [[nodiscard]] std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
        const StorageMetadataPtr &,
        const StoragePolicyPtr &,
        const time_t &,
        const std::string & partition_id) const override
    {
        if (partitions_with_other_parts.contains(partition_id))
            return std::unexpected(PreformattedMessage::create(
                "Some parts of the partition {} cannot be merged right now: they are not produced yet, they are not stored "
                "by enough replicas yet, the mutations of ALTER queries are not applied to them, or a range of the partition was removed recently",
                partition_id));

        const PartsRange * range_of_partition = nullptr;
        for (const auto & range : ranges)
        {
            if (range.front().info.getPartitionId() != partition_id)
                continue;

            /// The parts of a partition are in more than one range if a mutation is applied to some of them only.
            if (range_of_partition)
                return std::unexpected(PreformattedMessage::create(
                    "The parts of the partition {} have different sets of applied mutations", partition_id));

            range_of_partition = &range;
        }

        if (!range_of_partition)
            return PartsRange{};

        return *range_of_partition;
    }

private:
    const PartsRanges ranges;
    const PartitionsStatistics partitions_stats;
    /// The partitions that have parts that are not in `ranges`.
    const NameSet partitions_with_other_parts;
};

/// The ranges of `DistributedMergeTreePartsCollector` are already split where the parts cannot be merged.
class DistributedMergeTreeMergePredicate final : public IMergePredicate
{
public:
    [[nodiscard]] std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override
    {
        if (left.info.getPartitionId() != right.info.getPartitionId())
            return std::unexpected(PreformattedMessage::create("Parts {} and {} belong to different partitions", left.name, right.name));

        return {};
    }

    [[nodiscard]] PartsRange getPatchesToApplyOnMerge(const PartsRange &) const override
    {
        return {};
    }
};

}


bool StorageDistributedMergeTree::tryStartProducingPart(
    const zkutil::ZooKeeperPtr & zookeeper, const MergeTreePartInfo & info, const String & part_name,
    const PartEntryInKeeper & entry_in_keeper, String & reason)
{
    {
        std::lock_guard lock(production_mutex);
        if (production_locks.contains(part_name))
            return true;
    }

    /// The entry was read just before: while another replica produces the part, the replicas that wait for it
    /// check it again and again, and they do not have to ask Keeper to create the node that exists.
    /// If that replica has stopped in the meantime, the node is created at the next check.
    if (std::ranges::find(entry_in_keeper.children, PRODUCTION_LOCK_NODE) != entry_in_keeper.children.end())
    {
        reason = "Another replica is producing the part";
        return false;
    }

    const String path = zkutil::joinZooKeeperPath(getPartPath(info, part_name), PRODUCTION_LOCK_NODE);
    auto code = zookeeper->tryCreate(path, replica_name, zkutil::CreateMode::Ephemeral);

    if (code == Coordination::Error::ZNODEEXISTS)
    {
        reason = "Another replica is producing the part";
        return false;
    }

    if (code == Coordination::Error::ZNONODE)
    {
        reason = "The part is not in the common set of parts anymore";
        return false;
    }

    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, path);

    auto holder = zkutil::EphemeralNodeHolder::existing(path, *zookeeper);

    std::lock_guard lock(production_mutex);
    production_locks.emplace(part_name, std::move(holder));
    return true;
}

void StorageDistributedMergeTree::stopProducingPart(const String & part_name)
{
    /// The node is removed from Keeper here, whoever has called it.
    auto component_guard = Coordination::setCurrentComponent("StorageDistributedMergeTree::stopProducingPart");

    /// The node is removed without the mutex.
    zkutil::EphemeralNodeHolderPtr holder;
    {
        std::lock_guard lock(production_mutex);
        auto it = production_locks.find(part_name);
        if (it == production_locks.end())
            return;

        holder = std::move(it->second);
        production_locks.erase(it);
    }
}

MergeTreeData::DataPartPtr StorageDistributedMergeTree::tryGetSourcePartOfAnotherReplica(const PartEntry & entry, const String & source_part_name)
{
    RemotePartToRead part_to_read;
    part_to_read.name = source_part_name;
    part_to_read.replicas = entry.getReplicasOfSourcePart(source_part_name);

    /// A part on a disk that is shared between the replicas is read from the disk: also when its replica does not work.
    if (auto part = tryGetSharedDiskPartOfReplicas(tryGetZooKeeper(), source_part_name, part_to_read.replicas))
        return part;

    std::erase(part_to_read.replicas, replica_name);

    return getRemotePart(part_to_read);
}

bool StorageDistributedMergeTree::canReplaceSourcePart(const MergeTreePartInfo & info, const PartEntryInKeeper & entry) const
{
    const auto replicas_snapshot = getReplicas();

    /// The entry of the result tells which replicas have the source parts, and the replica that produces the result
    /// reads them from these replicas. A part that is only on a shared disk is not merged: the nodes of the disks
    /// are removed along with the node of the part.
    const bool is_on_working_replica = std::ranges::any_of(entry.entry.replicas, [&](const String & replica)
    {
        return replicas_snapshot->tryGetActive(replica) != nullptr;
    });

    return is_on_working_replica && isStoredReliably(*replicas_snapshot, info, entry.entry, /*with_this_replica=*/ true);
}

bool StorageDistributedMergeTree::isMutationAppliedToPartsOfOtherReplicas(Int64 version)
{
    /// The parts that the replica has and the parts that it obtains are counted by the replica itself, see `updateMutationsState`.
    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> other_parts;
    {
        std::lock_guard lock(state_mutex);
        auto parts_lock = readLockParts();

        for (const auto & [partition_id, parts] : common_parts)
        {
            for (const auto & [info, name] : parts)
            {
                if (isDropMarker(info) || missing_parts.contains(name) || getPartIfExistsUnlocked(info, {DataPartState::Active}, parts_lock))
                    continue;

                /// The mutation is not assigned to the part yet.
                if (info.getDataVersion() < version)
                    return false;

                other_parts.emplace_back(info, name);
            }
        }
    }

    /// The mutation is assigned to all parts. It is applied when the results are produced:
    /// until then the queries read the source parts.
    const auto entries = getEntriesOfRemoteParts(getZooKeeper(), other_parts);
    for (const auto & entry : entries)
        if (!entry || (entry->type != PartEntry::Type::Drop && !entry->isProduced()))
            return false;

    return true;
}

bool StorageDistributedMergeTree::isMergeSelectorOfPartition(const Replicas & replicas_snapshot, const String & partition_id) const
{
    /// The hash is different from the hash for the placement of the parts of the partition.
    SipHash hash;
    hash.update(std::string_view("merges of partition "));
    hash.update(partition_id);
    const UInt64 partition_hash = hash.get64();

    const Replica * best = nullptr;
    UInt64 best_score = 0;
    for (const auto * candidate : replicas_snapshot.candidates)
    {
        const UInt64 score = Placement::getScore(partition_hash, *candidate);
        if (!best || score > best_score || (score == best_score && candidate->name < best->name))
        {
            best = candidate;
            best_score = score;
        }
    }

    return best && best->name == replica_name;
}

void StorageDistributedMergeTree::updateMergeCandidates(
    const zkutil::ZooKeeperPtr & zookeeper, const Replicas & replicas_snapshot,
    const VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> & parts)
{
    const UInt64 now_ms = nowMilliseconds();

    VectorWithMemoryTracking<size_t> indexes_to_read;
    {
        std::lock_guard lock(merge_candidates_mutex);

        /// The parts that are not in the common set anymore are forgotten.
        if (merge_candidates.size() > 2 * parts.size() + 1000)
        {
            NameSet names;
            for (const auto & [_, name] : parts)
                names.insert(name);
            std::erase_if(merge_candidates, [&](const auto & elem) { return !names.contains(elem.first); });
        }

        for (size_t i = 0; i < parts.size(); ++i)
        {
            auto it = merge_candidates.find(parts[i].second);
            if (it == merge_candidates.end() || (!it->second.can_be_merged && it->second.checked_ms + MERGE_CANDIDATE_CHECK_PERIOD_MS <= now_ms))
                indexes_to_read.push_back(i);
        }
    }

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

        const auto entries = tryReadPartEntries(zookeeper, paths);

        std::lock_guard lock(merge_candidates_mutex);
        for (size_t i = batch_begin; i < batch_end; ++i)
        {
            const auto & [info, name] = parts[indexes_to_read[i]];
            const auto & entry = entries[i - batch_begin];

            /// The part is replaced or removed, and the replica does not know about it yet.
            if (!entry)
            {
                merge_candidates.erase(name);
                continue;
            }

            MergeCandidate candidate;
            candidate.rows = entry->entry.rows;
            candidate.bytes_on_disk = entry->entry.bytes_on_disk;
            candidate.create_time = entry->entry.create_time;
            candidate.can_be_merged = isStoredReliably(replicas_snapshot, info, entry->entry, /*with_this_replica=*/ true);
            candidate.checked_ms = now_ms;
            merge_candidates[name] = candidate;
        }
    }
}

std::expected<String, SelectMergeFailure> StorageDistributedMergeTree::selectAndAssignMerge(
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
    const auto replicas_snapshot = getReplicas();

    /// In background the replica assigns the merges of the partitions that it is responsible for.
    /// A query (`OPTIMIZE`) assigns a merge in its partition on any replica.
    auto is_selected_partition = [&](const String & id)
    {
        return partition_id.empty() ? isMergeSelectorOfPartition(*replicas_snapshot, id) : id == partition_id;
    };

    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> parts;
    {
        std::lock_guard lock(state_mutex);
        for (const auto & [id, parts_in_partition] : common_parts)
        {
            if (!is_selected_partition(id))
                continue;

            for (const auto & [info, name] : parts_in_partition)
                if (!isDropMarker(info))
                    parts.emplace_back(info, name);
        }
    }

    if (parts.empty())
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::NOTHING_TO_MERGE,
            .explanation = PreformattedMessage::create("There are no parts in the partitions that this replica assigns merges in"),
        });

    updateMergeCandidates(zookeeper, *replicas_snapshot, parts);

    /// The merges of a partition are assigned by one replica, and the selection looks at all parts of the partition:
    /// with many replicas that insert, one merge per selection is not enough to keep up with them.
    /// Several merges are selected at once, as many as an eighth of the replicas that store parts can take.
    struct MergeToAssign
    {
        PartEntry entry;
        MergeTreePartInfo new_part_info;
    };
    VectorWithMemoryTracking<MergeToAssign> merges_to_assign;
    Int32 mutations_version = -1;

    constexpr size_t max_merges_per_selection = 128;
    const size_t num_merges_to_select = partition_id.empty()
        ? std::clamp<size_t>(replicas_snapshot->candidates.size() / 8, 1, max_merges_per_selection)
        : 1;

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

        /// A part that the mutation of an `ALTER` is not applied to is merged with the metadata that the table had before that `ALTER`,
        /// see `getMetadataAsOfDataVersion`, and the replica that assigns the merge has to look at the columns of the source parts
        /// for it. This replica does not have the parts, so such parts are merged after the mutation is applied to them.
        auto has_mutation_of_alter = [&](Int64 data_version)
        {
            for (auto it = mutations.upper_bound(data_version); it != mutations.end(); ++it)
                if (it->second.alter_version != -1)
                    return true;
            return false;
        };

        const time_t now = time(nullptr);

        PartsRanges ranges;
        PartitionsStatistics partitions_stats;
        NameSet partitions_with_other_parts;

        {
            std::lock_guard candidates_lock(merge_candidates_mutex);

            for (const auto & [id, parts_in_partition] : common_parts)
            {
                if (!is_selected_partition(id))
                    continue;

                const bool merges_are_stopped = merger_mutator.merges_blocker.isCancelledForPartition(id);

                PartsRange range;
                Int64 mutation_version_of_range = 0;

                auto finish_range = [&]
                {
                    if (range.empty())
                        return;

                    PartsRange finished_range;
                    finished_range.swap(range);
                    ranges.push_back(std::move(finished_range));
                };

                for (const auto & [info, name] : parts_in_partition)
                {
                    /// The parts are not merged over the marker of a removed range.
                    if (isDropMarker(info))
                    {
                        finish_range();
                        partitions_with_other_parts.insert(id);
                        continue;
                    }

                    auto it = merge_candidates.find(name);
                    if (it == merge_candidates.end() || !it->second.can_be_merged || merges_are_stopped || has_mutation_of_alter(info.getDataVersion()))
                    {
                        finish_range();
                        partitions_with_other_parts.insert(id);
                        continue;
                    }

                    const auto & candidate = it->second;

                    auto & stats = partitions_stats[id];
                    stats.part_count += 1;
                    stats.min_age = std::min(stats.min_age, now - candidate.create_time);
                    stats.total_size += candidate.bytes_on_disk;

                    /// The parts must not be separated by a mutation that is applied to one of them and is not applied to another.
                    const Int64 mutation_version = getCurrentMutationVersion(info.getDataVersion());
                    if (!range.empty() && mutation_version != mutation_version_of_range)
                        finish_range();
                    mutation_version_of_range = mutation_version;

                    range.push_back(PartProperties{
                        .name = name,
                        .info = info,
                        .all_ttl_calculated_if_any = true,
                        .size = candidate.bytes_on_disk,
                        .age = now - candidate.create_time,
                        .rows = candidate.rows,
                    });
                }

                finish_range();
            }
        }

        auto parts_collector = std::make_shared<DistributedMergeTreePartsCollector>(
            std::move(ranges), std::move(partitions_stats), std::move(partitions_with_other_parts));
        auto merge_predicate = std::make_shared<DistributedMergeTreeMergePredicate>();

        std::expected<MergeSelectorChoices, SelectMergeFailure> select_result;

        if (partition_id.empty())
        {
            const UInt64 max_source_parts_bytes_for_merge = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);
            const UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(*this);

            if (max_source_parts_bytes_for_merge == 0)
                return std::unexpected(SelectMergeFailure{
                    .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                    .explanation = PreformattedMessage::create("Current value of max_source_parts_bytes is zero"),
                });

            /// The merges with TTL are selected by what the parts tell about their TTL, and this replica does not have the parts.
            select_result = merger_mutator.selectPartsToMerge(
                parts_collector,
                merge_predicate,
                MergeSelectorApplier(
                    /*merge_constraints=*/ std::vector<MergeConstraint>(num_merges_to_select, MergeConstraint{max_source_parts_bytes_for_merge, max_result_part_rows}),
                    /*merge_with_ttl_allowed=*/ false,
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

        chassert(!select_result->empty());
        const auto storage_settings = getSettings();

        for (const auto & choice : *select_result)
        {
            PartEntry entry;

            UInt32 max_level = 0;
            Int64 max_mutation = 0;
            for (const auto & part : choice.range)
            {
                max_level = std::max(max_level, part.info.level);
                max_mutation = std::max(max_mutation, part.info.mutation);
                entry.source_parts.push_back(part.name);
            }

            const MergeTreePartInfo new_part_info(
                choice.range.front().info.getPartitionId(), choice.range.front().info.min_block, choice.range.back().info.max_block, max_level + 1, max_mutation);

            const bool is_full_partition = choice.merge_coverage == MergeCoverage::FullPartition;

            entry.type = PartEntry::Type::Merge;
            entry.create_time = now;
            entry.creator = replica_name;
            entry.merge_type = choice.merge_type;
            entry.deduplicate = deduplicate;
            entry.deduplicate_by_columns = deduplicate_by_columns;

            /// A merge of a whole partition that is selected by its age removes the deleted rows of `ReplacingMergeTree` if it is allowed.
            entry.cleanup = cleanup
                || (is_full_partition
                    && (*storage_settings)[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
                    && (*storage_settings)[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
                    && (*storage_settings)[MergeTreeSetting::min_age_to_force_merge_seconds]
                    && (*storage_settings)[MergeTreeSetting::min_age_to_force_merge_on_partition_only]);

            /// The format of the result is chosen by the replica that produces it: it is the only one, and it has the source parts.

            merges_to_assign.push_back(MergeToAssign{.entry = std::move(entry), .new_part_info = new_part_info});
        }

        mutations_version = mutations_node_version;
    }

    /// The merges are of different parts, so they are assigned independently: if one cannot be assigned
    /// (a part of it was removed in the meantime), the others are.
    std::optional<String> first_assigned_part;
    std::optional<SelectMergeFailure> first_failure;

    for (auto & merge : merges_to_assign)
    {
        auto result = assignMerge(zookeeper, std::move(merge.entry), merge.new_part_info, merge.new_part_info.getPartNameV1(), mutations_version);
        if (result)
        {
            if (!first_assigned_part)
                first_assigned_part = std::move(*result);
        }
        else if (!first_failure)
            first_failure = std::move(result.error());
    }

    if (first_assigned_part)
        return *first_assigned_part;

    return std::unexpected(std::move(*first_failure));
}

}
