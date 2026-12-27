#include <cstddef>
#include <limits>
#include <utility>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ThreadStatus.h>
#include <Common/quoteString.h>
#include <Common/WeightedRandomSampling.h>
#include <Common/formatReadable.h>

#include <Interpreters/Context.h>

#include <base/insertAtEnd.h>
#include <fmt/ranges.h>

namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
}

namespace ProfileEvents
{
    extern const Event MergerMutatorsGetPartsForMergeElapsedMicroseconds;
    extern const Event MergerMutatorPrepareRangesForMergeElapsedMicroseconds;
    extern const Event MergerMutatorRangesForMergeCount;
    extern const Event MergerMutatorPartsInRangesForMergeCount;
    extern const Event MergerMutatorSelectPartsForMergeElapsedMicroseconds;
    extern const Event MergerMutatorSelectRangePartsCount;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ABORTED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsInt64 merge_with_ttl_timeout;
    extern const MergeTreeSettingsBool persist_ttl_merge_times;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsBool enable_max_bytes_limit_for_min_age_to_force_merge;
    extern const MergeTreeSettingsUInt64 number_of_free_entries_in_pool_to_execute_optimize_entire_partition;
    extern const MergeTreeSettingsBool apply_patches_on_merge;
}

namespace
{

PartsRanges checkRanges(PartsRanges && ranges)
{
#ifndef NDEBUG
    /// If some range was generated -- it should not be empty.
    for (const auto & range : ranges)
        chassert(!range.empty());
#endif

    return ranges;
}

size_t calculatePartsCount(const PartsRanges & ranges)
{
    size_t count = 0;

    for (const auto & range : ranges)
        count += range.size();

    return count;
}

PartsRanges splitByMergePredicate(PartsRange && range, const MergePredicatePtr & merge_predicate, LogSeriesLimiter & series_log)
{
    const auto & build_next_range = [&](PartsRange::iterator & current_it)
    {
        PartsRange mergeable_range = {*current_it};
        ++current_it;

        while (current_it != range.end())
        {
            PartProperties & prev_part = mergeable_range.back();
            PartProperties & current_part = *current_it;

            /// If we cannot merge with previous part we need to close this range.
            if (auto result = merge_predicate->canMergeParts(prev_part, current_part); !result.has_value())
            {
                LOG_TRACE(series_log, "Can't merge parts {} and {}. Reason: {}", prev_part.name, current_part.name, result.error().text);
                return mergeable_range;
            }

            /// Check for consistency of data parts. If assertion is failed, it requires immediate investigation.
            if (current_part.info.contains(prev_part.info))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} contains previous part {}", current_part.name, prev_part.name);

            if (!current_part.info.isDisjoint(prev_part.info))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} intersects previous part {}", current_part.name, prev_part.name);

            mergeable_range.push_back(std::move(current_part));
            ++current_it;
        }

        return mergeable_range;
    };

    PartsRanges mergeable_ranges;
    for (auto current_it = range.begin(); current_it != range.end();)
        if (auto next_mergeable_range = build_next_range(current_it); !next_mergeable_range.empty())
            mergeable_ranges.push_back(std::move(next_mergeable_range));

    return mergeable_ranges;
}

PartsRanges splitByMergePredicate(PartsRanges && ranges, const MergePredicatePtr & merge_predicate, LogSeriesLimiter & series_log)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergerMutatorPrepareRangesForMergeElapsedMicroseconds);

    PartsRanges mergeable_ranges;
    for (auto && range : ranges)
    {
        auto split_range_by_predicate = splitByMergePredicate(std::move(range), merge_predicate, series_log);
        insertAtEnd(mergeable_ranges, std::move(split_range_by_predicate));
    }

    LOG_TRACE(series_log, "Split parts into {} mergeable ranges using merge predicate", mergeable_ranges.size());
    ProfileEvents::increment(ProfileEvents::MergerMutatorPartsInRangesForMergeCount, calculatePartsCount(mergeable_ranges));
    ProfileEvents::increment(ProfileEvents::MergerMutatorRangesForMergeCount, mergeable_ranges.size());

    return checkRanges(std::move(mergeable_ranges));
}

std::unordered_map<String, PartsRanges> combineByPartitions(PartsRanges && ranges)
{
    std::unordered_map<String, PartsRanges> ranges_by_partitions;

    for (auto && range : ranges)
    {
        chassert(!range.empty());
        ranges_by_partitions[range.front().info.getPartitionId()].push_back(std::move(range));
    }

    return ranges_by_partitions;
}

}

std::string convertMergeConstraintsToString(const MergeConstraints & constraints)
{
    std::string res = "[";
    for (size_t i = 0; i < constraints.size(); ++i)
    {
        if (i != 0)
            res += ", ";
        res += fmt::format("(max bytes: {}, max rows: {}", constraints[i].max_size_bytes, constraints[i].max_size_rows);
        if (constraints[i].max_parts != std::numeric_limits<size_t>::max())
            res += fmt::format(", max parts: {}", constraints[i].max_parts);
        res += ")";
    }
    res += "]";
    return res;
}

MergeTreeDataMergerMutator::MergeTreeDataMergerMutator(MergeTreeData & data_)
    : data(data_)
    , log(getLogger(data.getLogName() + " (MergerMutator)"))
{
}

namespace
{

std::optional<time_t> getTTLMergeTime(const PartitionIdToTTLs & times, const String & partition_id)
{
    auto it = times.find(partition_id);
    if (it == times.end())
        return {};
    return it->second;
}

}

void MergeTreeDataMergerMutator::updateTTLMergeTimes(const MergeSelectorChoices & choices, const MergeTreeSettingsPtr & settings, time_t current_time)
{
    for (const auto & choice : choices)
    {
        chassert(!choice.range.empty());
        const String & partition_id = choice.range.front().info.getPartitionId();

        switch (choice.merge_type)
        {
            case MergeType::Regular:
            case MergeType::TTLDrop:
            {
                /// Do not update anything for regular and drop merges.
                break;
            }
            case MergeType::TTLDelete:
            {
                last_delete_ttl_merge_time_advance[partition_id]
                    = {.installed = current_time, .previous = getTTLMergeTime(delete_ttl_merge_times_by_partition, partition_id)};
                delete_ttl_merge_times_by_partition[partition_id] = current_time;

                const auto & storage = data.getStorageID();
                LOG_TRACE(log, "For table {} under database {}, the next TTLDelete merge in partition '{}' is postponed for {} seconds.",
                               backQuote(storage.table_name),
                               backQuote(storage.database_name),
                               partition_id,
                               (*settings)[MergeTreeSetting::merge_with_ttl_timeout].value);
                break;
            }
            case MergeType::TTLGroupBy:
            {
                last_group_by_ttl_merge_time_advance[partition_id]
                    = {.installed = current_time, .previous = getTTLMergeTime(group_by_ttl_merge_times_by_partition, partition_id)};
                group_by_ttl_merge_times_by_partition[partition_id] = current_time;
                break;
            }
            case MergeType::TTLRecompress:
            {
                last_recompress_ttl_merge_time_advance[partition_id]
                    = {.installed = current_time, .previous = getTTLMergeTime(recompress_ttl_merge_times_by_partition, partition_id)};
                recompress_ttl_merge_times_by_partition[partition_id] = current_time;
                break;
            }
        }
    }
}

void MergeTreeDataMergerMutator::rollbackTTLMergeTime(const String & partition_id, MergeType merge_type)
{
    const auto restore = [&partition_id](PartitionIdToTTLs & times, std::unordered_map<String, TTLMergeTimeAdvance> & advances)
    {
        auto advance = advances.find(partition_id);
        if (advance == advances.end())
            return;

        /// A later selection of the same partition advanced the due time further; it owns the value now.
        if (getTTLMergeTime(times, partition_id) != std::optional<time_t>(advance->second.installed))
            return;

        if (advance->second.previous.has_value())
            times[partition_id] = *advance->second.previous;
        else
            times.erase(partition_id);

        advances.erase(advance);
    };

    switch (merge_type)
    {
        case MergeType::Regular:
        case MergeType::TTLDrop:
            break;
        case MergeType::TTLDelete:
            restore(delete_ttl_merge_times_by_partition, last_delete_ttl_merge_time_advance);
            break;
        case MergeType::TTLGroupBy:
            restore(group_by_ttl_merge_times_by_partition, last_group_by_ttl_merge_time_advance);
            break;
        case MergeType::TTLRecompress:
            restore(recompress_ttl_merge_times_by_partition, last_recompress_ttl_merge_time_advance);
            break;
    }
}

CollectedPartsRanges MergeTreeDataMergerMutator::collectRangesAndStatistics(
    const PartsCollectorPtr & parts_collector,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const MergeTreeSettings & settings,
    time_t current_time,
    const std::optional<PartitionIdsHint> & partitions_hint,
    LogSeriesLimiter & series_log) const
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergerMutatorsGetPartsForMergeElapsedMicroseconds);
    auto collected = parts_collector->grabAllPossibleRanges(metadata_snapshot, storage_policy, current_time, partitions_hint, series_log);

    applyInMemoryTTLMergeTimes(
        collected.partitions_stats,
        delete_ttl_merge_times_by_partition,
        group_by_ttl_merge_times_by_partition,
        recompress_ttl_merge_times_by_partition,
        /*use_stored_times=*/settings[MergeTreeSetting::persist_ttl_merge_times]);

    return collected;
}

PartitionIdsHint MergeTreeDataMergerMutator::getPartitionsThatMayBeMerged(
    const PartsCollectorPtr & parts_collector,
    const MergePredicatePtr & merge_predicate,
    const MergeSelectorApplier & selector) const
{
    const auto context = data.getContext();
    const auto settings = data.getSettings();
    const auto metadata_snapshot = data.getInMemoryMetadataPtr(context, false);
    const auto storage_policy = data.getStoragePolicy();
    const time_t current_time = std::time(nullptr);
    const bool can_use_ttl_merges = !ttl_merges_blocker.isCancelled();
    LogSeriesLimiter series_log(log, 1, /*interval_s_=*/60 * 30);

    auto collected = collectRangesAndStatistics(parts_collector, metadata_snapshot, storage_policy, *settings, current_time, std::nullopt, series_log);
    if (collected.ranges.empty())
        return {};

    auto ranges = splitByMergePredicate(std::move(collected.ranges), merge_predicate, series_log);
    if (ranges.empty())
        return {};

    const auto & partitions_stats = collected.partitions_stats;
    const auto ranges_by_partitions = combineByPartitions(std::move(ranges));

    PartitionIdsHint partitions_hint;
    for (const auto & [partition, ranges_in_partition] : ranges_by_partitions)
    {
        chassert(!ranges_in_partition.empty());
        chassert(!ranges_in_partition.front().empty());

        auto merge_choices = chooseMergesFrom(
            selector, *merge_predicate,
            ranges_in_partition, partitions_stats, metadata_snapshot, settings,
            can_use_ttl_merges, current_time, log);

        const String & partition_id = ranges_in_partition.front().front().info.getPartitionId();

        if (!merge_choices.empty())
            partitions_hint.insert(partition_id);
        else
            LOG_TEST(log, "Nothing to merge in partition {} with merge_constraints = {} (looked up {} ranges)",
                partition_id, convertMergeConstraintsToString(selector.merge_constraints), ranges_in_partition.size());
    }

    if (auto best = getBestPartitionToOptimizeEntire(selector.merge_constraints[0].max_size_bytes, selector.merge_constraints[0].max_parts, context, settings, partitions_stats, log); !best.empty())
        partitions_hint.insert(std::move(best));

    LOG_TRACE(log,
            "Checked {} partitions, found {} partitions with parts that may be merged: [{}] "
            "(max_total_size_to_merge={}, merge_with_ttl_allowed={}, can_use_ttl_merges={})",
            ranges_by_partitions.size(), partitions_hint.size(), fmt::join(partitions_hint, ", "),
            convertMergeConstraintsToString(selector.merge_constraints), selector.merge_with_ttl_allowed, can_use_ttl_merges);

    return partitions_hint;
}

std::expected<MergeSelectorChoices, SelectMergeFailure> MergeTreeDataMergerMutator::selectPartsToMerge(
    const PartsCollectorPtr & parts_collector,
    const MergePredicatePtr & merge_predicate,
    const MergeSelectorApplier & selector,
    const std::optional<PartitionIdsHint> & partitions_hint)
{
    const auto context = data.getContext();
    const auto settings = data.getSettings();
    const auto metadata_snapshot = data.getInMemoryMetadataPtr(context, false);
    const auto storage_policy = data.getStoragePolicy();
    const time_t current_time = std::time(nullptr);
    const bool can_use_ttl_merges = !ttl_merges_blocker.isCancelled();
    LogSeriesLimiter series_log(log, 1, /*interval_s_=*/60 * 30);

    auto collected = collectRangesAndStatistics(parts_collector, metadata_snapshot, storage_policy, *settings, current_time, partitions_hint, series_log);
    if (collected.ranges.empty())
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("There are no parts that can be merged. (Collector returned empty ranges set)"),
        });
    }

    auto ranges = splitByMergePredicate(std::move(collected.ranges), merge_predicate, series_log);
    if (ranges.empty())
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("No parts satisfy preconditions for merge"),
        });
    }

    const auto & partitions_stats = collected.partitions_stats;
    auto merge_choices = chooseMergesFrom(
        selector, *merge_predicate,
        ranges, partitions_stats, metadata_snapshot, settings,
        can_use_ttl_merges, current_time, log);

    if (!merge_choices.empty())
    {
        updateTTLMergeTimes(merge_choices, settings, current_time);
        return merge_choices;
    }

    if (auto best = getBestPartitionToOptimizeEntire(selector.merge_constraints[0].max_size_bytes, selector.merge_constraints[0].max_parts, context, settings, partitions_stats, log); !best.empty())
    {
        return selectAllPartsToMergeWithinPartition(
            metadata_snapshot,
            parts_collector,
            merge_predicate,
            /*partition_id=*/best,
            /*force_full_partition_merge=*/true,
            /*skip_merged_partition=*/true);
    }

    return std::unexpected(SelectMergeFailure{
        .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
        .explanation = PreformattedMessage::create("There is no need to merge parts according to merge selector algorithm"),
    });
}

std::expected<MergeSelectorChoices, SelectMergeFailure> MergeTreeDataMergerMutator::selectAllPartsToMergeWithinPartition(
    const StorageMetadataPtr & metadata_snapshot,
    const PartsCollectorPtr & parts_collector,
    const MergePredicatePtr & merge_predicate,
    const String & partition_id,
    bool force_full_partition_merge,
    bool skip_merged_partition)
{
    /// time is not important in this context, since the parts will not be passed through the merge selector.
    const time_t current_time = std::time(nullptr);
    const auto storage_policy = data.getStoragePolicy();

    auto collect_result = grabAllPartsInsidePartition(parts_collector, metadata_snapshot, storage_policy, current_time, partition_id);
    if (!collect_result)
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = std::move(collect_result.error()),
        });
    }

    auto parts = std::move(collect_result.value());

    if (parts.empty())
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("There are no parts inside partition"),
        });
    }

    if (!force_full_partition_merge && parts.size() == 1)
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create("There is only one part inside partition"),
        });
    }

    /// If force_full_partition_merge, skip_merged_partition is true and we have only one part in partition with level > 0
    /// than we don't select it to merge. But if there are some expired TTL then merge is needed
    if (force_full_partition_merge && skip_merged_partition && parts.size() == 1)
    {
        const PartProperties & part = parts.front();

        /// FIXME? Probably we should check expired ttls here, not only calculated.
        if (part.info.level > 0 && (!metadata_snapshot->hasAnyTTL() || part.all_ttl_calculated_if_any))
        {
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::NOTHING_TO_MERGE,
                .explanation = PreformattedMessage::create("Partition skipped due to optimize_skip_merged_partitions"),
            });
        }
    }

    if (auto result = canMergeAllParts(parts, merge_predicate); !result.has_value())
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = std::move(result.error()),
        });
    }

    /// Enough disk space to cover the new merge with a margin.
    const auto required_disk_space = CompactionStatistics::estimateAtLeastAvailableSpace(parts);
    const auto available_disk_space = data.getStoragePolicy()->getMaxUnreservedFreeSpace();
    if (available_disk_space <= required_disk_space)
    {
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create(
                "Not enough free space to merge parts from {} to {}. Has {} free and unreserved, {} required now",
                parts.front().name, parts.back().name, ReadableSize(available_disk_space), ReadableSize(required_disk_space)),
        });
    }

    const UInt64 max_result_part_rows = CompactionStatistics::getMaxResultPartRowsCount(data);

    if (max_result_part_rows != std::numeric_limits<UInt64>::max())
    {
        const UInt64 result_rows_count = CompactionStatistics::estimateResultPartRowsCount(parts);

        if (result_rows_count > max_result_part_rows)
        {
            return std::unexpected(SelectMergeFailure{
                .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
                .explanation = PreformattedMessage::create("Result part will have {} rows, which is greater than max allowed rows in part ({})",
                result_rows_count, max_result_part_rows),
            });
        }
    }

    bool apply_patch_parts = (*data.getSettings())[MergeTreeSetting::apply_patches_on_merge];
    auto patch_parts = apply_patch_parts ? merge_predicate->getPatchesToApplyOnMerge(parts) : PartsRange{};

    LOG_TRACE(log, "Selected {} parts from {} to {}. Will apply {} patch parts", parts.size(), parts.front().name, parts.back().name, patch_parts.size());
    return MergeSelectorChoices{{std::move(parts), std::move(patch_parts), MergeType::Regular, MergeCoverage::FullPartition}};
}

/// parts should be sorted.
MergeTaskPtr MergeTreeDataMergerMutator::mergePartsToTemporaryPart(
    FutureMergedMutatedPartPtr future_part,
    StorageMetadataPtr metadata_snapshot,
    MergeTreeSettingsPtr data_settings,
    MergeList::Entry * merge_entry,
    std::unique_ptr<MergeListElement> projection_merge_list_element,
    TableLockHolder & holder,
    time_t time_of_merge,
    ContextPtr context,
    ReservationSharedPtr space_reservation,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    MergeTreeData::MergingParams merging_params,
    MergeTreeTransactionPtr txn,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    ProjectionDescriptionRawPtr projection,
    IMergeTreeDataPart * parent_part,
    const String & suffix)
{
    if (future_part->isResultPatch())
    {
        merging_params = MergeTreeData::getMergingParamsForPatchParts();

        /** The synthetic metadata of a patch part describes only the patch's own structure and is shared by every
          * patch of that structure, so it carries no metadata version, and the merged patch would be written at
          * version 0: behind every metadata mutation there has ever been. `ReplicatedMergeTree` applies a pending
          * `RENAME COLUMN` on read to every part whose metadata version predates it, so the merged patch would be
          * looked up under the column's old name and the updates it carries would become invisible again until the
          * rename materialized, which is the bug `updateLightweightImpl` avoids for a freshly written patch by
          * stamping it with the table's version.
          *
          * The merged patch keeps the structure of its sources: a rename of a column that the patch stores puts
          * patches written before and after it in different partitions, so all the sources are on the same side of
          * every such rename, and so is any version between theirs. The lowest one is what the mutations snapshot
          * of this merge takes for `min_part_metadata_version`, so the result carries exactly what its sources did.
          *
          * The exception is a name reused by `RENAME COLUMN a TO b, ADD COLUMN a`: patches of the old and of the new
          * `a` of the same type share a partition. That case is already wrong for ordinary parts, because a pending
          * rename does not fence its source name the way `DROP COLUMN` does in `AlterConversions`, and it is no worse
          * here than with the version 0 the merged patch had before.
          */
        int32_t metadata_version = std::numeric_limits<int32_t>::max();
        for (const auto & part : future_part->parts)
            metadata_version = std::min(metadata_version, part->getMetadataVersion());

        auto patch_metadata = std::make_shared<StorageInMemoryMetadata>(*future_part->parts.front()->getMetadataSnapshot());
        patch_metadata->setMetadataVersion(metadata_version);
        metadata_snapshot = std::move(patch_metadata);
        /// The caller's snapshot was taken against the table's metadata version, not the patch's.
        mutations_snapshot = nullptr;
    }

    /// Root merges only: a projection sub-merge re-enters this under a running merge whose group is already
    /// attached, and an attach copies `shared_data` once, so a write here would not reach its threads.
    if (!projection_merge_list_element)
    {
        auto entry_context = (*merge_entry)->thread_group->query_context.lock();
        if (!entry_context)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Merge list entry for part {} has no query context: every caller keeps it alive for the "
                "whole merge",
                future_part->name);

        /// `optimizeDryRun` runs the task inline under a user query's group, whose cancellation already applies.
        if (entry_context->isBackgroundContext())
        {
            /// Latched, because a blocker released between two independent polls must not resurrect the read.
            auto merge_cancelled = [&blocker = merges_blocker,
                                 &ttl_blocker = ttl_merges_blocker,
                                 is_ttl_merge = isTTLMergeType(future_part->merge_type),
                                 merge_entry,
                                 partition_id = future_part->part_info.getPartitionId()]
            {
                if ((*merge_entry)->is_cancelled.load(std::memory_order_relaxed))
                    return true;

                const bool removes_expired_values
                    = is_ttl_merge || (*merge_entry)->is_removing_expired_values.load(std::memory_order_relaxed);

                if (blocker.isCancelledForPartition(partition_id) || (removes_expired_values && ttl_blocker.isCancelled()))
                {
                    (*merge_entry)->is_cancelled.store(true, std::memory_order_relaxed);
                    return true;
                }

                return false;
            };

            /// Installed before the first attach: `MergeTask::prepare` replaces it only at its end, after its first reads.
            (*merge_entry)->thread_group->setQueryCancellationPredicates(
                merge_cancelled,
                [merge_cancelled]
                {
                    if (merge_cancelled())
                        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");
                });
        }
    }

    return std::make_shared<MergeTask>(
        std::move(future_part),
        std::move(metadata_snapshot),
        merge_entry,
        std::move(projection_merge_list_element),
        time_of_merge,
        context,
        holder,
        space_reservation,
        deduplicate,
        deduplicate_by_columns,
        cleanup,
        std::move(merging_params),
        projection,
        parent_part,
        nullptr,
        suffix,
        std::move(txn),
        &data,
        this,
        &merges_blocker,
        &ttl_merges_blocker,
        std::move(data_settings),
        std::move(mutations_snapshot));
}

MutateTaskPtr MergeTreeDataMergerMutator::mutatePartToTemporaryPart(
    FutureMergedMutatedPartPtr future_part,
    StorageMetadataPtr metadata_snapshot,
    MutationCommandsConstPtr commands,
    MergeListEntry * merge_entry,
    time_t time_of_mutation,
    ContextMutablePtr context,
    const MergeTreeTransactionPtr & txn,
    ReservationSharedPtr space_reservation,
    TableLockHolder & holder)
{
    /// Building the mutation pipeline can run nested blocking pipelines via `CompletedPipelineExecutor` -
    /// most notably `KeyCondition::buildOrderedSetInplace` materializing the right side of `x IN (subquery)`
    /// to use it for primary-key / skip-index analysis. Such a build observes cancellation only through the
    /// query context's interactive-cancel callback, so without one it blocks server shutdown and
    /// `KILL MUTATION` until the subquery finishes (issue #51586). `context` is this mutation's query context
    /// (`makeQueryContextForMutate`), which the reading context resolves via `getQueryContext`.
    /// A nested pipeline that is only stopped returns without an exception, so its caller cannot
    /// distinguish a cancelled build from a completed one.
    const String partition_id = future_part->part_info.getPartitionId();
    context->setInteractiveCancelCallback(
        [&blocker = merges_blocker, merge_entry, partition_id]()
        {
            /// Persisted for the IO layer, which polls rarely and may miss a short-lived blocker.
            if (blocker.isCancelledForPartition(partition_id) || (*merge_entry)->is_cancelled)
            {
                (*merge_entry)->is_cancelled.store(true, std::memory_order_relaxed);
                throw Exception(ErrorCodes::ABORTED, "Cancelled mutating parts");
            }
            return false;
        });

    return std::make_shared<MutateTask>(
        future_part,
        metadata_snapshot,
        commands,
        merge_entry,
        time_of_mutation,
        context,
        space_reservation,
        holder,
        txn,
        data,
        *this,
        merges_blocker);
}

MergeTreeData::DataPartPtr MergeTreeDataMergerMutator::renameMergedTemporaryPart(
    MergeTreeData::MutableDataPartPtr & new_data_part,
    const MergeTreeData::DataPartsVector & parts,
    const MergeTreeTransactionPtr & txn,
    MergeTreeData::Transaction & out_transaction)
{
    /// Some of source parts was possibly created in transaction, so non-transactional merge may break isolation.
    if (data.transactions_enabled.load(std::memory_order_relaxed) && !txn)
        throw Exception(ErrorCodes::ABORTED,
            "Cancelling merge, because it was done without starting transaction, "
            "but transactions were enabled for this table");

    /// Rename new part, add to the set and remove original parts.
    auto replaced_parts = data.renameTempPartAndReplace(new_data_part, out_transaction, /*rename_in_transaction=*/true);

    /// Explicitly rename part while still holding the lock for tmp folder to avoid cleanup
    out_transaction.renameParts();

    /// Let's check that all original parts have been deleted and only them.
    if (replaced_parts.size() != parts.size())
    {
        /** This is normal, although this happens rarely.
         *
         * The situation - was replaced 0 parts instead of N can be, for example, in the following case
         * - we had A part, but there was no B and C parts;
         * - A, B -> AB was in the queue, but it has not been done, because there is no B part;
         * - AB, C -> ABC was in the queue, but it has not been done, because there are no AB and C parts;
         * - we have completed the task of downloading a B part;
         * - we started to make A, B -> AB merge, since all parts appeared;
         * - we decided to download ABC part from another replica, since it was impossible to make merge AB, C -> ABC;
         * - ABC part appeared. When it was added, old A, B, C parts were deleted;
         * - AB merge finished. AB part was added. But this is an obsolete part. The log will contain the message `Obsolete part added`,
         *   then we get here.
         *
         * When M > N parts could be replaced?
         * - new block was added in ReplicatedMergeTreeSink;
         * - it was added to working dataset in memory and renamed on filesystem;
         * - but ZooKeeper transaction that adds it to reference dataset in ZK failed;
         * - and it is failed due to connection loss, so we don't rollback working dataset in memory,
         *   because we don't know if the part was added to ZK or not
         *   (see ReplicatedMergeTreeSink)
         * - then method selectPartsToMerge selects a range and sees, that EphemeralLock for the block in this part is unlocked,
         *   and so it is possible to merge a range skipping this part.
         *   (NOTE: Merging with part that is not in ZK is not possible, see checks in 'createLogEntryToMergeParts'.)
         * - and after merge, this part will be removed in addition to parts that was merged.
         */
        LOG_WARNING(log,
            "Unexpected number of parts removed when adding {}: {} instead of {}\n"
            "Replaced parts:\n{}\n"
            "Parts:\n{}\n",
            new_data_part->name,
            replaced_parts.size(),
            parts.size(),
            fmt::join(getPartsNames(replaced_parts), "\n"),
            fmt::join(getPartsNames(parts), "\n"));
    }
    else
    {
        for (size_t i = 0; i < parts.size(); ++i)
            if (parts[i]->name != replaced_parts[i]->name)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Unexpected part removed when adding {}: {} instead of {}",
                    new_data_part->name, replaced_parts[i]->name, parts[i]->name);
    }

    LOG_TRACE(log, "Merged {} parts: [{}, {}] -> {}", parts.size(), parts.front()->name, parts.back()->name, new_data_part->name);
    return new_data_part;
}

std::expected<void, PreformattedMessage> canMergeAllParts(const PartsRange & range, const MergePredicatePtr & merge_predicate)
{
    for (size_t i = 1; i < range.size(); ++i)
    {
        const auto & prev_part = range[i - 1];
        const auto & current_part = range[i];

        if (auto can_merge_result = merge_predicate->canMergeParts(prev_part, current_part); !can_merge_result)
            return can_merge_result;
    }

    return {};
}

std::unordered_map<String, PartitionStatistics> calculateStatisticsForPartitions(const PartsRanges & ranges)
{
    std::unordered_map<String, PartitionStatistics> stats;

    for (const auto & range : ranges)
    {
        chassert(!range.empty());
        PartitionStatistics & partition_stats = stats[range.front().info.getPartitionId()];

        partition_stats.part_count += range.size();

        for (const auto & part : range)
        {
            partition_stats.min_age = std::min(partition_stats.min_age, part.age);
            partition_stats.total_size += part.size;
        }
    }

    return stats;
}

String getBestPartitionToOptimizeEntire(
    size_t max_total_size_to_merge,
    size_t max_parts_to_merge,
    const ContextPtr & context,
    const MergeTreeSettingsPtr & settings,
    const std::unordered_map<String, PartitionStatistics> & stats,
    const LoggerPtr & log)
{
    if (!(*settings)[MergeTreeSetting::min_age_to_force_merge_on_partition_only])
        return {};

    if (!(*settings)[MergeTreeSetting::min_age_to_force_merge_seconds])
        return {};

    size_t occupied = CurrentMetrics::values[CurrentMetrics::BackgroundMergesAndMutationsPoolTask].load(std::memory_order_relaxed);
    size_t max_tasks_count = context->getMergeMutateExecutor()->getMaxTasksCount();
    if (occupied > 1 && max_tasks_count - occupied < (*settings)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_optimize_entire_partition])
    {
        LOG_INFO(log,
            "Not enough idle threads to execute optimizing entire partition. See settings "
            "'number_of_free_entries_in_pool_to_execute_optimize_entire_partition' and 'background_pool_size'");
        return {};
    }

    const auto is_partition_invalid = [&](const PartitionStatistics & partition)
    {
        if (partition.part_count == 1)
            return true;

        /// The width cap is derived from the memory limit (see `merge_memory_estimate_per_source_part_column`): merging
        /// more parts than that at once is expected to fail with `MEMORY_LIMIT_EXCEEDED` and to be selected again and again.
        if (partition.part_count > max_parts_to_merge)
            return true;

        if (!max_total_size_to_merge || !(*settings)[MergeTreeSetting::enable_max_bytes_limit_for_min_age_to_force_merge])
            return false;

        return partition.total_size > max_total_size_to_merge;
    };

    auto best_partition_it = std::max_element(
        stats.begin(),
        stats.end(),
        [&](const auto & e1, const auto & e2)
        {
            if (is_partition_invalid(e1.second))
                return true;
            if (is_partition_invalid(e2.second))
                return false;
            return e1.second.min_age < e2.second.min_age;
        });

    chassert(best_partition_it != stats.end());

    if (std::cmp_less(best_partition_it->second.min_age, (*settings)[MergeTreeSetting::min_age_to_force_merge_seconds].value)
        || is_partition_invalid(best_partition_it->second))
        return {};

    return best_partition_it->first;
}

PartsRanges grabAllPossibleRanges(
    const PartsCollectorPtr & parts_collector,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const time_t & current_time,
    const std::optional<PartitionIdsHint> & partitions_hint,
    LogSeriesLimiter & series_log)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergerMutatorsGetPartsForMergeElapsedMicroseconds);
    return parts_collector->grabAllPossibleRanges(metadata_snapshot, storage_policy, current_time, partitions_hint, series_log).ranges;
}

MergeSelectorChoices chooseMergesFrom(
    const MergeSelectorApplier & selector,
    const IMergePredicate & predicate,
    const PartsRanges & ranges,
    const PartitionsStatistics & partitions_stats,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettingsPtr & data_settings,
    bool can_use_ttl_merges,
    time_t current_time,
    const LoggerPtr & log)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergerMutatorSelectPartsForMergeElapsedMicroseconds);

    auto choices = selector.chooseMergesFrom(
        ranges, partitions_stats, predicate, metadata_snapshot,
        data_settings, can_use_ttl_merges, current_time);

    if (!choices.empty())
    {
        LOG_TRACE(log, "Selected {} merge ranges. Merge selecting phase took: {}ms", choices.size(), watch.elapsed() / 1000);

        for (size_t i = 0; i < choices.size(); ++i)
        {
            const auto & merge_type = choices[i].merge_type;
            const auto & range = choices[i].range;
            const auto & range_patches = choices[i].range_patches;
            ProfileEvents::increment(ProfileEvents::MergerMutatorSelectRangePartsCount, range.size());
            LOG_TRACE(log, "Merge #{} type {} with {} parts from {} to {} with {} patches", i, merge_type, range.size(), range.front().name, range.back().name, range_patches.size());
        }
    }

    return choices;
}

std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
    const PartsCollectorPtr & parts_collector,
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const time_t & current_time,
    const std::string & partition_id)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::MergerMutatorsGetPartsForMergeElapsedMicroseconds);
    return parts_collector->grabAllPartsInsidePartition(metadata_snapshot, storage_policy, current_time, partition_id);
}

}
