#pragma once

#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/IPartsCollector.h>
#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>

#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/MutateTask.h>

#include <expected>
#include <optional>

namespace DB
{

struct SelectMergeFailure
{
    enum class Reason : uint8_t
    {
        CANNOT_SELECT = 0,
        NOTHING_TO_MERGE = 1,
    };

    Reason reason = Reason::CANNOT_SELECT;
    PreformattedMessage explanation = {};
};

/** Can select parts for background processes and do them.
 * Currently helps with merges, mutations and moves
 */
class MergeTreeDataMergerMutator
{
    void updateTTLMergeTimes(const MergeSelectorChoices & choices, const MergeTreeSettingsPtr & settings, time_t current_time);

    /// Collect the parts ranges and the partition statistics, with the times of the TTL merges kept in memory.
    /// Every selection must use it, so that the TTL merge selectors postpone the partitions correctly.
    CollectedPartsRanges collectRangesAndStatistics(
        const PartsCollectorPtr & parts_collector,
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const MergeTreeSettings & settings,
        time_t current_time,
        const std::optional<PartitionIdsHint> & partitions_hint,
        LogSeriesLimiter & series_log) const;

public:
    /// Undo the TTL merge time that `updateTTLMergeTimes` advanced for a TTL merge that was selected but
    /// discarded before it could run (`StorageMergeTree::merge` does that when no executor slot is
    /// free). Only restores the time if it is still exactly the value that selection installed,
    /// so an advance made by a later selection is never overwritten.
    void rollbackTTLMergeTime(const String & partition_id, MergeType merge_type);

    explicit MergeTreeDataMergerMutator(MergeTreeData & data_);

    /** Useful to quickly get a list of partitions that contain parts that we may want to merge.
      * Used to reduce ZooKeeper requests during merge predicate construction for RMT.
      */
    PartitionIdsHint getPartitionsThatMayBeMerged(
        const PartsCollectorPtr & parts_collector,
        const MergePredicatePtr & merge_predicate,
        const MergeSelectorApplier & selector) const;

    /** Selects which parts to merge. Uses a lot of heuristics.
      *
      * can_merge - a function that determines if it is possible to merge a pair of adjacent parts.
      *  This function must coordinate merge with inserts and other merges, ensuring that
      *  - Parts between which another part can still appear can not be merged. Refer to METR-7001.
      *  - A part that already merges with something in one place, you can not start to merge into something else in another place.
      */
    std::expected<MergeSelectorChoices, SelectMergeFailure> selectPartsToMerge(
        const PartsCollectorPtr & parts_collector,
        const MergePredicatePtr & merge_predicate,
        const MergeSelectorApplier & selector,
        const std::optional<PartitionIdsHint> & partitions_hint);

    /** Select all the parts in the specified partition for merge, if possible.
      * force_full_partition_merge - choose to merge even a single part - that is, allow to merge one part "with itself",
      * but if skip_merged_partition is true than single part with level > 0
      * and without expired TTL won't be merged with itself.
      */
    std::expected<MergeSelectorChoices, SelectMergeFailure> selectAllPartsToMergeWithinPartition(
        const StorageMetadataPtr & metadata_snapshot,
        const PartsCollectorPtr & parts_collector,
        const MergePredicatePtr & merge_predicate,
        const String & partition_id,
        bool force_full_partition_merge,
        bool skip_merged_partition);

    /** Creates a task to merge parts.
      * If `reservation != nullptr`, now and then reduces the size of the reserved space
      *  is approximately proportional to the amount of data already written.
      *
      * time_of_merge - the time when the merge was assigned.
      * Important when using ReplicatedGraphiteMergeTree to provide the same merge on replicas.
      *
      * data_settings - the MergeTree settings snapshot the merge must run with, frozen by the caller when it
      * priced the merge's up-front memory reservation (see CompactionStatistics::estimateNeededMemoryForMerge):
      * MergeTask uses it instead of re-reading the live settings, so a concurrent ALTER ... MODIFY SETTING
      * cannot change the merge's writer decisions after the admission gate accepted it at the old price.
      *
      * mutations_snapshot - if not null, the snapshot of pending mutations the caller priced the reservation
      * against, built with the same parameters MergeTask would use; the merge applies exactly these mutations,
      * so an ALTER / RENAME COLUMN registered later is not applied on the fly without being priced.
      */
    MergeTaskPtr mergePartsToTemporaryPart(
        FutureMergedMutatedPartPtr future_part,
        StorageMetadataPtr metadata_snapshot,
        MergeTreeSettingsPtr data_settings,
        MergeListEntry * merge_entry,
        std::unique_ptr<MergeListElement> projection_merge_list_element,
        TableLockHolder & table_lock_holder,
        time_t time_of_merge,
        ContextPtr context,
        ReservationSharedPtr space_reservation,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        MergeTreeData::MergingParams merging_params,
        MergeTreeTransactionPtr txn,
        MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
        ProjectionDescriptionRawPtr projection = nullptr,
        IMergeTreeDataPart * parent_part = nullptr,
        const String & suffix = "");

    /** Mutate a single data part with the specified commands. Will create and return a temporary part.
      */
    MutateTaskPtr mutatePartToTemporaryPart(
        FutureMergedMutatedPartPtr future_part,
        StorageMetadataPtr metadata_snapshot,
        MutationCommandsConstPtr commands,
        MergeListEntry * merge_entry,
        time_t time_of_mutation,
        ContextMutablePtr context,
        const MergeTreeTransactionPtr & txn,
        ReservationSharedPtr space_reservation,
        TableLockHolder & table_lock_holder);

    MergeTreeData::DataPartPtr renameMergedTemporaryPart(
        MergeTreeData::MutableDataPartPtr & new_data_part,
        const MergeTreeData::DataPartsVector & parts,
        const MergeTreeTransactionPtr & txn,
        MergeTreeData::Transaction & out_transaction);

    /** Is used to cancel all merges and mutations. On cancel() call all currently running actions will throw exception soon.
      * All new attempts to start a merge or mutation will throw an exception until all 'LockHolder' objects will be destroyed.
      */
    PartitionActionBlocker merges_blocker;
    ActionBlocker ttl_merges_blocker;

private:
    MergeTreeData & data;

    LoggerPtr log;

    /// Time of the last TTL delete merge selected in each partition; lost on restart, see `persist_ttl_merge_times`.
    PartitionIdToTTLs delete_ttl_merge_times_by_partition;

    /// Time of the last TTL `GROUP BY` merge selected in each partition; lost on restart, see `persist_ttl_merge_times`.
    PartitionIdToTTLs group_by_ttl_merge_times_by_partition;

    /// Time of the last TTL recompress merge selected in each partition; lost on restart, see `persist_ttl_merge_times`.
    PartitionIdToTTLs recompress_ttl_merge_times_by_partition;

    /// The time advance of the last TTL merge selection of a partition, kept so that a
    /// discarded selection can be undone. See `rollbackTTLMergeTime`.
    struct TTLMergeTimeAdvance
    {
        time_t installed = 0;
        std::optional<time_t> previous;
    };
    std::unordered_map<String, TTLMergeTimeAdvance> last_delete_ttl_merge_time_advance;
    std::unordered_map<String, TTLMergeTimeAdvance> last_group_by_ttl_merge_time_advance;
    std::unordered_map<String, TTLMergeTimeAdvance> last_recompress_ttl_merge_time_advance;
    /// Performing TTL merges independently for each partition guarantees that
    /// there is only a limited number of TTL merges and no partition stores data, that is too stale
};

std::string convertMergeConstraintsToString(const MergeConstraints & constraints);

std::expected<void, PreformattedMessage> canMergeAllParts(const PartsRange & range, const MergePredicatePtr & merge_predicate);
std::unordered_map<String, PartitionStatistics> calculateStatisticsForPartitions(const PartsRanges & ranges);

String getBestPartitionToOptimizeEntire(
    size_t max_total_size_to_merge,
    size_t max_parts_to_merge,
    const ContextPtr & context,
    const MergeTreeSettingsPtr & settings,
    const std::unordered_map<String, PartitionStatistics> & stats,
    const LoggerPtr & log);

PartsRanges grabAllPossibleRanges(
    const PartsCollectorPtr & parts_collector,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const time_t & current_time,
    const std::optional<PartitionIdsHint> & partitions_hint,
    LogSeriesLimiter & series_log);

MergeSelectorChoices chooseMergesFrom(
    const MergeSelectorApplier & selector,
    const IMergePredicate & predicate,
    const PartsRanges & ranges,
    const PartitionsStatistics & partitions_stats,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettingsPtr & data_settings,
    bool can_use_ttl_merges,
    time_t current_time,
    const LoggerPtr & log);

std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
    const PartsCollectorPtr & parts_collector,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const time_t & current_time,
    const std::string & partition_id);

}
