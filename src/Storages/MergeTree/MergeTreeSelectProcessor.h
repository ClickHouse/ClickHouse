#pragma once

#include <Storages/MergeTree/IMergeTreeReadPool.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/MergeTreeSelectAlgorithms.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Processors/Chunk.h>
#include <Interpreters/SetSpillable.h>
#include <Interpreters/Cache/IQueryConditionCacheSink.h>

#include <mutex>
#include <unordered_set>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

struct PrewhereExprInfo;

struct LazilyReadInfo;
using LazilyReadInfoPtr = std::shared_ptr<LazilyReadInfo>;

struct ChunkAndProgress
{
    Chunk chunk;
    size_t num_read_rows = 0;
    size_t num_read_bytes = 0;
    /// Explicitly indicate that we have read all data.
    /// This is needed to occasionally return empty chunk to indicate the progress while the rows are filtered out in PREWHERE.
    bool is_finished = false;
    /// Mark ranges that were read in this call (used for per-block virtual row generation).
    MarkRanges read_mark_ranges;
    /// See `MergeTreeReadTask::BlockAndProgress::result_rows_per_mark`.
    std::vector<std::pair<size_t, size_t>> result_rows_per_mark;
};

class ParallelReadingExtension
{
public:
    ParallelReadingExtension(
        MergeTreeAllRangesCallback all_callback_,
        MergeTreeReadTaskCallback callback_,
        size_t number_of_current_replica_,
        size_t total_nodes_count_,
        String stream_id_
    );

    std::optional<InitialAllRangesAnnouncementResponse> sendInitialRequest(
        CoordinationMode mode,
        RangesInDataPartsDescription description,
        size_t mark_segment_size,
        size_t min_marks_per_request,
        bool wants_analyzed_ranges) const;

    std::optional<ParallelReadResponse> sendReadRequest(CoordinationMode mode, size_t min_marks_per_request) const;

    std::optional<ParallelReadResponse> sendReadInOrderRequest(
        CoordinationMode mode, size_t min_marks_per_request, const RangesInDataPartsDescription & description) const;

    size_t getTotalNodesCount() const { return total_nodes_count; }
    size_t getNumberOfCurrentReplica() const { return number_of_current_replica; }
    MergeTreeAllRangesCallback getAllRangesCallback() const { return all_callback; }
    MergeTreeReadTaskCallback getReadTaskCallback() const { return callback; }

private:
    MergeTreeAllRangesCallback all_callback;
    MergeTreeReadTaskCallback callback;
    const size_t number_of_current_replica;
    const size_t total_nodes_count;
    const String stream_id;
};

/// Per-part inputs for read-time skip-index filtering; the part itself comes from the read task.
struct SkipIndexReadInput
{
    MarkRanges ranges;
    RangesInDataPartReadHints read_hints;
    size_t part_starting_offset_in_query = 0;
};
using RangesByIndex = std::unordered_map<size_t, SkipIndexReadInput>;
using ProjectionRangesByIndex = UnorderedMapWithMemoryTracking<size_t, RangesInDataParts>;
class MergeTreeIndexReadResultPool;
using MergeTreeIndexReadResultPoolPtr = std::shared_ptr<MergeTreeIndexReadResultPool>;

/// A simple wrapper to allow atomic counters to be mutated even when accessed through a const map.
struct MutableAtomicSizeT
{
    mutable std::atomic_size_t value;
};

using PartRemainingMarks = std::unordered_map<size_t, MutableAtomicSizeT>;

/// Provides shared context needed to build filtering indexes (e.g., skip indexes or projection indexes) during data reads.
struct MergeTreeIndexBuildContext
{
    /// For each part, stores all ranges need to be read.
    RangesByIndex read_ranges;

    /// Set on a parallel replicas follower that skipped its own index analysis and has a read-time skip-index reader
    /// (`use_skip_indexes_on_data_read`, the join runtime filter or the top-K primary key pruning): the reader would
    /// evaluate over `read_ranges`, which are whole parts until `addAnalyzedReadRanges` replaces them with the ranges
    /// analyzed on the initiator.
    bool needs_analyzed_ranges = false;

    /// Set on a read by parallel replicas: a task evaluates the skip indexes over its own ranges instead
    /// of waiting for one thread to evaluate them over the whole part. The coordinator hands all threads of a replica
    /// pieces of the same part, so a build per part would run the evaluation of the parts one after another. Only for
    /// plain skip indexes and no projection index. With an index whose granule spans several marks, only in parts whose
    /// tasks have at least `min_marks_to_evaluate_skip_indexes_per_task` marks (see `PartEvaluatedPerTask`): in a smaller
    /// task most of the granules it reads would be read by other tasks too.
    bool evaluate_skip_indexes_per_task = false;
    size_t min_marks_to_evaluate_skip_indexes_per_task = 0;

    /// With `min_marks_to_evaluate_skip_indexes_per_task`, for each part: whether its tasks evaluate the indexes
    /// themselves. Otherwise the result of the part is built once, over the whole part, and every task of the part takes
    /// it. All tasks of a part but the last ones are about the same size, so the first task of the part decides: a
    /// decision per task would make the last ones build the result of the part in one thread, while the others wait.
    /// A read in order starts every part with smaller tasks, so its pool decides before the read when its later tasks
    /// are large enough (`setPartsEvaluatedPerTask`). A smaller task of a part evaluated per task evaluates its own
    /// ranges.
    struct PartEvaluatedPerTask
    {
        std::once_flag decided;
        bool per_task = false;
    };
    /// By `part_index_in_query`: one entry per part of `read_ranges`, made before the read starts, so that the tasks look
    /// up their part without locking the map.
    UnorderedMapWithMemoryTracking<size_t, std::unique_ptr<PartEvaluatedPerTask>> parts_evaluated_per_task;

    /// Parts whose `read_ranges` were replaced by `addAnalyzedReadRanges`.
    std::unordered_set<size_t> parts_with_analyzed_ranges;

    /// For each part, stores a set of read ranges grouped by projection.
    const ProjectionRangesByIndex projection_read_ranges;

    /// Thread-safe shared pool for reading and building index filters. Must not be null (enforced in constructor).
    const MergeTreeIndexReadResultPoolPtr index_reader_pool;

    /// Tracks how many marks are still being processed for each part during the execution phase. Once the count reaches
    /// zero for a part, its cached index can be released to free resources.
    const PartRemainingMarks part_remaining_marks;

    MergeTreeIndexBuildContext(
        RangesByIndex read_ranges_,
        ProjectionRangesByIndex projection_read_ranges_,
        MergeTreeIndexReadResultPoolPtr index_reader_pool_,
        PartRemainingMarks part_remaining_marks_);

    [[nodiscard]] MergeTreeIndexReadResultPtr getPreparedIndexReadResult(const MergeTreeReadTask & task) const;

    /// Decides before the read that the tasks of `parts` evaluate the indexes over their own ranges, for the parts in
    /// `parts_evaluated_per_task` no task has decided for yet.
    void setPartsEvaluatedPerTask(const RangesInDataParts & parts);

    /// Replaces the whole-part ranges the skip indexes of a part are evaluated over with the analyzed ones. Later calls
    /// for the same part extend them: an in-order read splits a part between streams that share this context, and each
    /// stream receives only its own ranges. Must be called before the first read task exists.
    void addAnalyzedReadRanges(size_t part_index, const MarkRanges & ranges);
};

using MergeTreeIndexBuildContextPtr = std::shared_ptr<MergeTreeIndexBuildContext>;

struct LazyMaterializingRows;
using LazyMaterializingRowsPtr = std::shared_ptr<LazyMaterializingRows>;

/// Base class for MergeTreeThreadSelectAlgorithm and MergeTreeSelectAlgorithm
class MergeTreeSelectProcessor : private boost::noncopyable
{
public:
    MergeTreeSelectProcessor(
        MergeTreeReadPoolPtr pool_,
        MergeTreeSelectAlgorithmPtr algorithm_,
        const FilterDAGInfoPtr & row_level_filter_,
        const PrewhereInfoPtr & prewhere_info_,
        const IndexReadTasks & index_read_tasks_,
        const ExpressionActionsSettings & actions_settings_,
        const MergeTreeReaderSettings & reader_settings_,
        MergeTreeIndexBuildContextPtr merge_tree_index_build_context_ = {},
        LazyMaterializingRowsPtr lazy_materializing_rows_ = {});

    ~MergeTreeSelectProcessor();

    String getName() const;
    std::span<ISpillable * const> getSpillables() const { return set_spillables.get(); }

    static Block transformHeader(
        Block block,
        const FilterDAGInfoPtr & row_level_filter,
        const PrewhereInfoPtr & prewhere_info);

    Block getHeader() const { return result_header; }

    /// Whether this is the second pass of lazy materialization over rows that the main read has already counted.
    bool readsCountedRows() const;

    /// Reads a single MergeTreeReadTask in a stateless manner.
    /// Can be called concurrently and is used, for example, by SingleProjectionIndexReader.
    ChunkAndProgress readCurrentTask(MergeTreeReadTask & current_task, IMergeTreeSelectAlgorithm & task_algorithm) const;

    /// Reads using the standard task-based algorithm, managing task state internally.
    /// Not thread-safe: must not be called concurrently on the same MergeTreeSelectProcessor instance.
    ChunkAndProgress read();

    void cancel() noexcept;

    const MergeTreeReaderSettings & getSettings() const { return reader_settings; }

    static PrewhereExprInfo getPrewhereActions(
        const FilterDAGInfoPtr & row_level_filter,
        const PrewhereInfoPtr & prewhere_info,
        const IndexReadTasks & index_read_tasks,
        const ExpressionActionsSettings & actions_settings,
        bool enable_multiple_prewhere_read_steps,
        bool force_short_circuit_execution,
        bool read_ahead_prewhere_columns);

    /// The substring search conditions of PREWHERE to push down into the column scan (`MergeTreeReaderSettings::string_value_filters`).
    static StringValueFiltersPtr getStringValueFilters(
        const PrewhereInfoPtr & prewhere_info, const FilterDAGInfoPtr & row_level_filter, bool has_patch_parts, const Settings & settings);

    void addPartLevelToChunk(bool add_part_level_) { add_part_level = add_part_level_; }

    /// Enable per-block virtual row generation for read-in-order optimization.
    /// When set, after each block read, a virtual row carrying the next mark's PK boundary
    /// is emitted so that MergingSortedTransform can reprioritize sources.
    void setVirtualRowConversions(ExpressionActionsPtr virtual_row_conversions_, Block pk_block_header_, bool read_in_reverse_order_);

    void onFinish() const;

    /// Records the query condition cache entries of borrowed parts, which have no storage, into `sink` keyed by
    /// `table_uuid`, and the granules PREWHERE filters out under `prewhere_condition` (none if empty). A stateless
    /// worker sends them to the coordinator, which computed `prewhere_condition`.
    void setQueryConditionCacheSink(
        QueryConditionCacheSinkPtr sink, const UUID & table_uuid, std::optional<std::pair<UInt64, String>> prewhere_condition);

    /// The key under which the granules PREWHERE filters out entirely are recorded in the query condition cache,
    /// without the key of a runtime-filtered PREWHERE (`MergeTreeReaderSettings::query_condition_cache_key_for_runtime_filtered_prewhere`).
    static std::optional<std::pair<UInt64, String>> getPrewhereConditionForQueryConditionCache(
        const PrewhereInfoPtr & prewhere_info, const MergeTreeReaderSettings & reader_settings);

private:
    friend class SingleProjectionIndexReader;

    const MergeTreeReadPoolPtr pool;
    const MergeTreeSelectAlgorithmPtr algorithm;

    const FilterDAGInfoPtr row_level_filter;
    const PrewhereInfoPtr prewhere_info;
    const ExpressionActionsSettings actions_settings;
    const PrewhereExprInfo prewhere_actions;
    SetSpillables set_spillables;

    const LazilyReadInfoPtr lazily_read_info;

    const MergeTreeReaderSettings reader_settings;
    const MergeTreeReadTask::BlockSizeParams block_size_params;

    /// Whether the PREWHERE holds the top-K `__topKFilter` as a conjunct and its query condition cache entry is
    /// salted with the top-K plan, see `MergeTreeReadTask::readersChainCanSkipMarksBeforePrewhere`.
    const bool prewhere_filters_by_top_k_threshold;

    /// Cache key and human-readable condition under which granules fully filtered out by PREWHERE
    /// are recorded in the query condition cache. Computed once at construction from the hash of
    /// the PREWHERE condition if it is deterministic (or only contains `__topKFilter` of a TopK read
    /// with a TopK salt), or the hash of the deterministic condition derived from it when it involves
    /// the current time (issue #115504), salted the same way as the consult side. Empty when none
    /// applies; then PREWHERE results are not cached.
    std::optional<std::pair<UInt64, String>> prewhere_condition_for_query_condition_cache;

    /// The key above is the WHERE key of a runtime-filtered PREWHERE: record only the granules its query conjuncts empty.
    bool prewhere_query_condition_cache_records_dropped_marks = false;

    /// Current task to read from.
    MergeTreeReadTaskPtr task;
    /// A result of getHeader(). A chunk which this header is returned from read().
    Block result_header;

    ReadStepsPerformanceCounters read_steps_performance_counters;

    /// Should we add part level to produced chunk. Part level is useful for next steps if query has FINAL
    bool add_part_level = false;

    /// Shared context used for building indexes during query execution.
    MergeTreeIndexBuildContextPtr merge_tree_index_build_context;

    LazyMaterializingRowsPtr lazy_materializing_rows;

    StorageID storage_id = StorageID::createEmpty();
    size_t prewhere_step_offset = 0;

    /// Null for the global query condition cache. See `setQueryConditionCacheSink`.
    QueryConditionCacheSinkPtr query_condition_cache_sink;
    UUID query_condition_cache_table_uuid = UUIDHelpers::Nil;

    /// The table UUID that keys the query condition cache entries of a part; `Nil` when they are not recorded.
    UUID getQueryConditionCacheTableUUID(const IMergeTreeDataPartInfoForReader & data_part_info) const;

    void logPredicateStatistics() const;

    /// For per-block virtual row generation (read-in-order optimization).
    ExpressionActionsPtr virtual_row_conversions;
    /// Precomputed header with PK column names/types; cloned and filled from index per block.
    Block pk_block_header;
    bool read_in_reverse_order = false;
    std::optional<ChunkAndProgress> pending_virtual_row;

    ChunkAndProgress buildVirtualRowFromIndex(const MergeTreeReadTask & current_task, const MarkRanges & read_mark_ranges) const;

    /// For a TopK read, the best value of the sort column (the one that sorts first) among the rows of each granule
    /// read, checked against the final threshold when the processor is destroyed, see `TopKFinalThresholdWrites`.
    struct PendingTopKGranules
    {
        UUID table_uuid;
        String part_name;
        size_t marks_count = 0;
        bool has_final_mark = false;
        /// Non-decreasing: reading a part out of mark order starts a new entry.
        std::vector<size_t> marks;
        MutableColumnPtr best_values;
    };
    std::vector<PendingTopKGranules> pending_top_k_granules;
    /// Position of the sort column in `result_header`.
    std::optional<size_t> top_k_column_position;
    size_t reserved_top_k_bytes = 0;
    bool top_k_gave_up = false;
    /// Set once `read` found no more tasks, unlike a cancelled or failed read.
    bool all_tasks_read = false;

    void recordTopKBestValues(const MergeTreeReadTask & current_task, const ChunkAndProgress & result);
    void giveUpTopKBestValues();
    void writeTopKQueryConditionCacheEntries() noexcept;

    LoggerPtr log = getLogger("MergeTreeSelectProcessor");
    std::atomic<bool> is_cancelled{false};
};

}
