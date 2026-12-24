#pragma once
#include <mutex>
#include <Storages/MergeTree/AlwaysTrueConditionsAnalyzer.h>
#include <Storages/MergeTree/MergeTreeReadRangesRefiner.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/PartPrewhere.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/IMergeTreeReadPool.h>
#include <Storages/MergeTree/PatchParts/RangesInPatchParts.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class UncompressedCache;
using UncompressedCachePtr = std::shared_ptr<UncompressedCache>;
class ColumnsCache;
using ColumnsCachePtr = std::shared_ptr<ColumnsCache>;

class MergeTreeReadPoolBase : public IMergeTreeReadPool, protected WithContext
{
public:
    using MutationsSnapshotPtr = MergeTreeData::MutationsSnapshotPtr;

    struct PoolSettings
    {
        size_t threads = 0;
        size_t sum_marks = 0;
        size_t min_marks_for_concurrent_read = 0;
        /// The size of the tasks that `MergeTreeReadPool` cuts at the end of the read (see
        /// `MergeTreeReadPool::adjustTaskSizeToReadEnd`), or zero when the end of the read is cut like the
        /// rest. The caller guarantees that it is below `min_marks_for_concurrent_read` and not below
        /// `merge_tree_min_read_task_size`.
        size_t min_marks_per_task_at_read_end = 0;
        size_t preferred_block_size_bytes = 0;

        bool use_uncompressed_cache = false;
        bool use_columns_cache = false;
        bool do_not_steal_tasks = false;
        bool use_const_size_tasks_for_remote_reading = false;
        /// Upper bound for `min_marks_per_task`, 0 means no bound.
        size_t max_min_marks_per_task = 0;

        // Not the same as the similar field in `ParallelReadingExtension`. Accounts for `max_parallel_replicas`.
        const size_t total_query_nodes{};
    };

    MergeTreeReadPoolBase(
        RangesInDataParts && parts_,
        MutationsSnapshotPtr mutations_snapshot_,
        VirtualFields shared_virtual_fields_,
        const IndexReadTasks & index_read_tasks_,
        const StorageSnapshotPtr & storage_snapshot_,
        const FilterDAGInfoPtr & row_level_filter_,
        const PrewhereInfoPtr & prewhere_info_,
        const ExpressionActionsSettings & actions_settings_,
        const MergeTreeReaderSettings & reader_settings_,
        const Names & column_names_,
        const PoolSettings & settings_,
        const MergeTreeReadTask::BlockSizeParams & params_,
        const ContextPtr & context_);

    /// Simplified c'tor for MergeTreeReadPoolProjectionIndex
    MergeTreeReadPoolBase(
        MutationsSnapshotPtr mutations_snapshot_,
        const StorageSnapshotPtr & storage_snapshot_,
        const PrewhereInfoPtr & prewhere_info_,
        const ExpressionActionsSettings & actions_settings_,
        const MergeTreeReaderSettings & reader_settings_,
        const Names & column_names_,
        const PoolSettings & pool_settings_,
        const MergeTreeReadTask::BlockSizeParams & block_size_params_,
        const ContextPtr & context_);

    Block getHeader() const override { return header; }

    /// Build the descriptions list for the initial parallel-replicas announcement: same as
    /// `parts_ranges.getDescriptions()` but with per-part `min_marks_per_task` filled in from
    /// `per_part_infos`. The caller (ReadFromMergeTree) sends the announcement via the
    /// `ParallelReadingExtension` it constructed before passing into the pool.
    RangesInDataPartsDescription buildAnnouncementDescriptions() const;

    const RangesInDataParts & getPartsRanges() const { return parts_ranges; }

    /// Must be called before the pipeline starts to call getTask. Not every pool applies the
    /// refiner: see refineReadRanges calls in getTask of the concrete pools.
    void setReadRangesRefiner(MergeTreeReadRangesRefinerPtr refiner) { ranges_refiner = std::move(refiner); }

    void computeTextIndexColumnsInTask(MergeTreeReadTask & task, const NameSet & columns) override;

protected:
    /// Initialized in constructor
    const StorageSnapshotPtr storage_snapshot;
    const RangesInDataParts parts_ranges;
    const MutationsSnapshotPtr mutations_snapshot;
    const VirtualFields shared_virtual_fields;
    const IndexReadTasks index_read_tasks;
    const FilterDAGInfoPtr row_level_filter;
    const PrewhereInfoPtr prewhere_info;
    const ExpressionActionsSettings actions_settings;
    const MergeTreeReaderSettings reader_settings;
    const Names column_names;
    const PoolSettings pool_settings;
    const MergeTreeReadTask::BlockSizeParams block_size_params;
    const MarkCachePtr owned_mark_cache;
    const UncompressedCachePtr owned_uncompressed_cache;
    const ColumnsCachePtr owned_columns_cache;
    const PatchJoinCachePtr patch_join_cache;
    const Block header;

    /// `alter_conversions` are computed if null; `part_prewhere` replaces the PREWHERE of the pool if set.
    MergeTreeReadTaskInfo buildReadTaskInfo(
        const RangesInDataPart & part_with_ranges,
        const Settings & settings,
        AlterConversionsPtr alter_conversions = nullptr,
        PartPrewherePtr part_prewhere = nullptr) const;

    AlterConversionsPtr getAlterConversionsForPart(const DataPartPtr & data_part) const;

    /// Returns null if the PREWHERE cannot be rewritten, then the part is read with the PREWHERE of the pool.
    std::shared_ptr<PartPrewhere> buildPartPrewhere(PartPrewhereRewriter && rewriter, IndexReadTasks part_index_read_tasks) const;

    /// Stage the columns cache write estimate of one part - the uncompressed size of the columns
    /// its readers can write to the cache (result, prewhere, mutation and patch-part columns),
    /// scaled to the selected mark ranges. Called per part after the read task info is built.
    /// The estimate is only accumulated here; `commitColumnsCacheWriteEstimate` charges the
    /// pool's total against the query-wide budget.
    void stageColumnsCacheWriteEstimate(
        const RangesInDataPart & part_with_ranges, const MergeTreeReadTaskInfo & read_task_info, const Settings & settings);

    /// Charge the staged estimate of this pool against the query-wide budget and disable cache
    /// writes for the query once the budget is exceeded. Runs once, from `createTask`, so that
    /// it happens before any task is handed out but after the caller has installed the read
    /// ranges refiner (see `setReadRangesRefiner`): a pool that has one cannot be gated on the
    /// estimate at all, because the refiner decides how many of the selected marks are really
    /// read only when a task is cut.
    void commitColumnsCacheWriteEstimate() const;

    /// Adds `estimated_bytes` to the query-wide estimate, see above.
    void chargeColumnsCacheWriteEstimate(size_t estimated_bytes, size_t estimate_budget) const;

    void fillPerPartInfos(const Settings & settings);
    std::vector<size_t> getPerPartSumMarks() const;

    MergeTreeReadTaskPtr createTask(
        MergeTreeReadTaskInfoPtr read_info,
        MergeTreeReadTask::Readers task_readers,
        MarkRanges ranges,
        std::vector<MarkRanges> patches_ranges,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater = nullptr) const;

    /// `read_request_map` narrows the part's map, e.g. to the assignment of parallel replicas.
    MergeTreeReadTaskPtr createTask(
        MergeTreeReadTaskInfoPtr read_info,
        MarkRanges ranges,
        std::vector<MarkRanges> patches_ranges,
        MergeTreeReadTask * previous_task,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater = nullptr,
        const MarkRangesPtr & read_request_map = nullptr) const;

    MergeTreeReadTaskPtr createTask(
        MergeTreeReadTaskInfoPtr read_info,
        MarkRanges ranges,
        MergeTreeReadTask * previous_task,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater = nullptr,
        const MarkRangesPtr & read_request_map = nullptr) const;

    MergeTreeReadTask::Extras getExtras() const;

    /// Applies the refiner (if any) to ranges cut from a part right before creating a read task.
    /// May block (see IMergeTreeReadRangesRefiner), do not call under the pool scheduling mutex.
    MarkRanges refineReadRanges(const MergeTreeReadTaskInfo & info, MarkRanges ranges) const;

    /// The initial map without the ranges that the refiner has dropped so far. The initial map is `replica_map`
    /// for a parallel replica's task, or the part's map from the index analysis when `replica_map` is null.
    MarkRangesPtr getActualReadRequestMap(const MergeTreeReadTaskInfo & info, const MarkRangesPtr & replica_map) const;

    /// The read request maps of the patch parts for `actual_map`. Empty when `actual_map` is the part's map
    /// from the index analysis, because the task info already holds the patch maps for it.
    std::vector<MarkRangesPtr> getActualPatchReadRequestMaps(const MergeTreeReadTaskInfo & info, const MarkRangesPtr & actual_map) const;

    MergeTreeReadRangesRefinerPtr ranges_refiner;

    /// Uncompressed bytes the selected mark ranges of this pool are estimated to read into the
    /// columns cache, and the budget they are compared against. Filled by
    /// `stageColumnsCacheWriteEstimate`, consumed once by `commitColumnsCacheWriteEstimate`.
    /// A budget of 0 means half of the size limit the cache has when the estimate is charged.
    size_t staged_columns_cache_estimate_bytes = 0;
    size_t columns_cache_estimate_budget = 0;
    /// `call_once` rather than a flag: a second thread that reaches `createTask` first must
    /// wait for the gate to be decided, otherwise its task could be handed out - and its rows
    /// written to the cache - while the first thread is still charging the estimate.
    mutable std::once_flag columns_cache_estimate_committed;

    std::vector<MergeTreeReadTaskInfoPtr> per_part_infos;
    RangesInPatchParts ranges_in_patch_parts;
    std::vector<bool> is_part_on_remote_disk;

    ReadBufferFromFileBase::ProfileCallback profile_callback;

private:
    /// Cached narrowed maps of a part, so that its tasks share one map until it changes.
    struct PartReadRequestMaps
    {
        /// Held, not only compared, so that a new assignment cannot reuse its address.
        MarkRangesPtr initial_map;
        /// Appended as the refiner drops them; each new batch is sorted in place when it is applied.
        MarkRanges dropped;
        /// `actual_map` is `initial_map` without the first `dropped_in_map` entries of `dropped`.
        size_t dropped_in_map = 0;
        MarkRangesPtr actual_map;
        /// `actual_patch_maps` come from `patch_maps_source`.
        MarkRangesPtr patch_maps_source;
        std::vector<MarkRangesPtr> actual_patch_maps;
    };

    /// The uncompressed size of the columns that the readers of the part can write to the columns cache.
    size_t estimateColumnsCacheWriteBytes(
        const RangesInDataPart & part_with_ranges, const MergeTreeReadTaskInfo & read_task_info, const Settings & settings) const;

    std::shared_ptr<PartPrewhere> makePartPrewhere(
        PrewhereInfoPtr part_prewhere_info, Names part_column_names, IndexReadTasks part_index_read_tasks) const;

    /// The conjuncts of the PREWHERE that are true for all rows of the part.
    AlwaysTrueConditionsAnalyzer::Mask proveAlwaysTrueConditions(const IMergeTreeDataPart & part, const AlterConversions & alter_conversions) const;

    /// The PREWHERE without the conjuncts `always_true_conditions`, where the virtual columns `computed_columns` of text indexes
    /// are computed by their predicates. Returns null if the conjuncts cannot be removed.
    std::shared_ptr<PartPrewhere> rewritePrewhere(
        AlwaysTrueConditionsAnalyzer::Mask always_true_conditions, const NameSet & computed_columns) const;
    /// The same, cached, but keeps the conjuncts that cannot be removed. Returns null if nothing is rewritten.
    PartPrewherePtr getPartPrewhere(AlwaysTrueConditionsAnalyzer::Mask always_true_conditions, const NameSet & computed_columns);

    void reportAlwaysTrueConditions(const IMergeTreeDataPart & part, AlwaysTrueConditionsAnalyzer::Mask always_true_conditions) const;
    void reportTextIndexPredicates(const IMergeTreeDataPartInfoForReader & part_info, const NameSet & columns) const;

    /// The info to create readers with: `read_info` or the one that `computeTextIndexColumnsInTask` replaced it with.
    MergeTreeReadTaskInfoPtr getActualInfo(const MergeTreeReadTaskInfoPtr & read_info) const;

    /// Null if no conjunct of the PREWHERE can be proven true for all rows of a part.
    AlwaysTrueConditionsAnalyzerPtr prewhere_always_true_conditions;

    mutable std::mutex part_prewheres_mutex;
    /// Results of `rewritePrewhere` by its arguments, the names of columns are sorted.
    using PartPrewhereKey = std::pair<AlwaysTrueConditionsAnalyzer::Mask, Names>;
    MapWithMemoryTracking<PartPrewhereKey, PartPrewherePtr> part_prewheres TSA_GUARDED_BY(part_prewheres_mutex);
    /// Infos of `computeTextIndexColumnsInTask` by the position of the part in the pool.
    UnorderedMapWithMemoryTracking<size_t, MergeTreeReadTaskInfoPtr> infos_with_text_index_predicates TSA_GUARDED_BY(part_prewheres_mutex);

    void recordDroppedRanges(const MergeTreeReadTaskInfo & info, MarkRanges cut, MarkRanges refined) const;

    mutable std::mutex part_read_request_maps_mutex;
    mutable std::unordered_map<const MergeTreeReadTaskInfo *, PartReadRequestMaps> part_read_request_maps TSA_GUARDED_BY(part_read_request_maps_mutex);
};

}
