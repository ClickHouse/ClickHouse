#pragma once

#include <map>
#include <vector>
#include <Core/NamesAndTypes.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeReadersChain.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/StorageSnapshot.h>
#include <boost/core/noncopyable.hpp>

namespace DB
{

class UncompressedCache;
class ColumnsCache;
class MarkCache;

struct MergeTreeBlockSizePredictor;
using MergeTreeBlockSizePredictorPtr = std::shared_ptr<MergeTreeBlockSizePredictor>;

class IMergeTreeDataPart;
using DataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
using MergeTreeReaderPtr = std::unique_ptr<IMergeTreeReader>;

class DeserializationPrefixesCache;
using DeserializationPrefixesCachePtr = std::shared_ptr<DeserializationPrefixesCache>;

class IMergedPartOffsets;
using MergedPartOffsetsPtr = std::shared_ptr<IMergedPartOffsets>;

struct PartPrewhere;
using PartPrewherePtr = std::shared_ptr<const PartPrewhere>;

struct MergeTreeIndexReadResult;
struct SkipIndexReadersOfPart;
using MergeTreeIndexReadResultPtr = std::shared_ptr<MergeTreeIndexReadResult>;

struct MergeTreeIndexBuildContext;
using MergeTreeIndexBuildContextPtr = std::shared_ptr<MergeTreeIndexBuildContext>;

struct LazyMaterializingRows;
using LazyMaterializingRowsPtr = std::shared_ptr<LazyMaterializingRows>;

class RuntimeDataflowStatisticsCacheUpdater;
using RuntimeDataflowStatisticsCacheUpdaterPtr = std::shared_ptr<RuntimeDataflowStatisticsCacheUpdater>;

class ActionsDAG;

struct TextSearchQuery;
using TextSearchQueryPtr = std::shared_ptr<TextSearchQuery>;

enum class MergeTreeReadType : uint8_t
{
    /// By default, read will use MergeTreeReadPool and return pipe with num_streams outputs.
    /// If num_streams == 1, will read without pool, in order specified in parts.
    Default,
    /// Read in sorting key order.
    /// Returned pipe will have the number of ports equals to parts.size().
    /// Parameter num_streams_ is ignored in this case.
    /// User should add MergingSorted itself if needed.
    InOrder,
    /// The same as InOrder, but in reverse order.
    /// For every part, read ranges and granules from end to begin. Also add ReverseTransform.
    InReverseOrder,
    /// A special type of reading where every replica
    /// talks to a remote coordinator (which is located on the initiator node)
    /// and who spreads marks and parts across them.
    ParallelReplicas,
};

/// Read task for index.
/// Some indexes (e.g. inverted text index) may read special virtual columns.
struct IndexReadTask
{
    /// A virtual column filled by the index reader and the text search query it is filled from.
    /// Default expression is evaluated by the main reader in parts where the index is not materialized.
    struct Column
    {
        String name;
        DataTypePtr type;
        TextSearchQueryPtr search_query;
        ASTPtr default_expression;
        /// Computes an `Exact` column from the table columns: the only output has the name and the type of the column.
        /// Null for a hint, which is always true where the index cannot be used.
        std::shared_ptr<const ActionsDAG> predicate;
    };

    std::vector<Column> columns;
    MergeTreeIndexWithCondition index;

    [[nodiscard]] NamesAndTypesList getNamesAndTypesList() const;
};

/// Ordered map to ensure deterministic iteration order.
/// `IndexReadTasks` may be copied (e.g. into `MergeTreeReadPoolBase`) and then
/// iterated independently in `getPrewhereActions` / `getReadTaskColumns`.
/// `std::unordered_map` does not guarantee the same iteration order after copy,
/// which leads to mismatched prewhere readers and actions.
using IndexReadTasks = std::map<String, IndexReadTask>;

/// Returns the read task of the index, or nullptr if there is none.
const IndexReadTask * tryGetIndexReadTask(const IndexReadTasks & index_read_tasks, const String & index_name);

struct MergeTreeReadTaskColumns
{
    /// Column names to read during WHERE
    NamesAndTypesList columns;
    /// Column names to read during each PREWHERE step
    NamesAndTypesLists pre_columns;
    /// Column names to read from patch parts.
    NamesAndTypesLists patch_columns;
    /// Per patch part: subcolumns it does not store, computed from their columns read from it.
    NamesAndTypesLists patch_subcolumns_to_extract;

    [[nodiscard]] String dump() const;
    [[nodiscard]] Names getAllColumnNames() const;
    void moveAllColumnsFromPrewhere();
};

struct MergeTreeReadTaskInfo
{
    /// Part (owned or borrowed) to read while performing this task.
    /// Owned parts wrap a concrete IMergeTreeDataPart (LoadedMergeTreeDataPartInfoForReader);
    /// stateless-worker parts use BorrowedMergeTreeDataPartInfoForReader.
    MergeTreeDataPartInfoForReaderPtr data_part_info;
    /// Parent part of the projection part (projections are coordinator-only)
    DataPartPtr parent_part;
    /// Position of the part in the read pool.
    size_t part_index_in_pool{};
    /// For `part_index` virtual column
    size_t part_index_in_query{};
    /// For `part_starting_offset` virtual column
    size_t part_starting_offset_in_query{};
    /// Alter converversionss that should be applied on-fly for part.
    AlterConversionsPtr alter_conversions;
    /// `_part_offset` mapping used to merge projections with `_part_offset`.
    MergedPartOffsetsPtr merged_part_offsets;
    /// Prewhere steps that should be applied to execute on-fly mutations for part.
    PrewhereExprSteps mutation_steps;
    /// The PREWHERE of this part, or null if it is the PREWHERE of the query.
    PartPrewherePtr part_prewhere;
    /// Whether `mutation_steps` holds steps for on-fly mutations, as opposed to only the step that
    /// applies an already materialized lightweight-delete mask.
    bool has_on_fly_mutation_steps = false;
    /// Patches that should be applied for part.
    PatchPartsForReader patch_parts;
    /// Column names to read during PREWHERE and WHERE
    MergeTreeReadTaskColumns task_columns;
    /// Shared initialized size predictor. It is copied for each new task.
    MergeTreeBlockSizePredictorPtr shared_size_predictor;
    /// Shared constant fields for virtual columns.
    VirtualFields const_virtual_fields;
    /// Index read tasks.
    IndexReadTasks index_read_tasks;
    /// The amount of data to read per task based on size of the queried columns.
    size_t min_marks_per_task = 0;
    size_t approx_size_of_mark = 0;
    /// Cache of the columns prefixes for this part.
    DeserializationPrefixesCachePtr deserialization_prefixes_cache;
    /// Extra info for optimizations - exact row processing, calculated virtual columns.
    RangesInDataPartReadHints read_hints;
    /// All mark ranges the query reads from this part.
    MarkRangesPtr read_request_map;
    /// The same for each of `patch_parts`; empty = the whole patch parts.
    std::vector<MarkRangesPtr> patch_read_request_maps;

    /// Rows the reader drops from this part before PREWHERE; non-empty, or null to drop none.
    ConstDeleteBitmapPtr delete_bitmap;
};

using MergeTreeReadTaskInfoPtr = std::shared_ptr<const MergeTreeReadTaskInfo>;

/// A batch of work for MergeTreeSelectProcessor
struct MergeTreeReadTask : private boost::noncopyable
{
public:
    /// Extra params that required for creation of reader.
    struct Extras
    {
        UncompressedCache * uncompressed_cache = nullptr;
        ColumnsCache * columns_cache = nullptr;
        MarkCache * mark_cache = nullptr;
        PatchJoinCache * patch_join_cache = nullptr;
        MergeTreeReaderSettings reader_settings;
        StorageSnapshotPtr storage_snapshot{};
        ValueSizeMap value_size_map{};
        ReadBufferFromFileBase::ProfileCallback profile_callback{};
    };

    struct Readers
    {
        MergeTreeReaderPtr main;
        std::vector<MergeTreeReaderPtr> prewhere;
        MergeTreePatchReaders patches;
        MergeTreeReaderPtr prepared_index;
        /// With `MergeTreeIndexBuildContext::evaluate_skip_indexes_per_task`: the readers of the skip indexes over the part,
        /// which the next tasks of the part on this thread take over with the other readers.
        std::shared_ptr<SkipIndexReadersOfPart> skip_index_readers;

        void updateAllMarkRanges(const MarkRanges & ranges, const std::vector<MarkRanges> & patches_ranges);
        void updateReadRequestMap(const MarkRangesPtr & request_map, const std::vector<MarkRangesPtr> & patch_request_maps);
    };

    struct BlockSizeParams
    {
        UInt64 max_block_size_rows = DEFAULT_BLOCK_SIZE;
        UInt64 preferred_block_size_bytes = 1000000;
        UInt64 preferred_max_column_in_block_size_bytes = 0;
        double min_filtration_ratio = 0.00001;
    };

    /// The result of reading from task.
    struct BlockAndProgress
    {
        Block block;
        MarkRanges read_mark_ranges;
        /// Per-granule unmatched marks: marks where all rows were filtered out by PREWHERE.
        /// Populated only when use_query_condition_cache is enabled.
        /// Superset of what addPrewhereUnmatchedMarks recorded with the old coarse approach,
        /// because it captures individual filtered-out granules even in partially-passing batches.
        MarkRanges unmatched_mark_ranges;
        /// Granules the query PREWHERE emptied on its own, see `MergeTreeReadersChain::takePrewhereDroppedMarks`.
        MarkRanges prewhere_dropped_mark_ranges;
        size_t row_count = 0;
        size_t num_read_rows = 0;
        size_t num_read_bytes = 0;
    };

    MergeTreeReadTask(
        MergeTreeReadTaskInfoPtr info_,
        Readers readers_,
        MarkRanges mark_ranges_,
        std::vector<MarkRanges> patches_mark_ranges_,
        const BlockSizeParams & block_size_params_,
        MergeTreeBlockSizePredictorPtr size_predictor_,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_);

    /// Evaluates the skip indexes and passes the granules of text indexes to their readers. Called before `initializeReadersChain`.
    MergeTreeIndexReadResultPtr readIndexes(const MergeTreeIndexBuildContextPtr & index_build_context);

    /// The virtual columns that the text index readers of the task cannot fill, because the index does not answer their queries.
    [[nodiscard]] NameSet getTextIndexColumnsToCompute(const MergeTreeIndexReadResultPtr & index_read_result);

    /// Replaces the info by another one of the same part before `initializeReadersChain`. Keeps the readers of the same columns,
    /// because they may have started to read.
    void changeInfo(MergeTreeReadTaskInfoPtr new_info, Extras extras);

    /// `prewhere_actions` are the steps of the PREWHERE of the query.
    void initializeReadersChain(
        const PrewhereExprInfo & prewhere_actions,
        MergeTreeIndexReadResultPtr index_read_result,
        LazyMaterializingRowsPtr lazy_materializing_rows,
        const ReadStepsPerformanceCounters & read_steps_performance_counters,
        bool collect_predicate_statistics);

    BlockAndProgress read();
    [[nodiscard]] bool isFinished() const { return mark_ranges.empty() && readers_chain.isCurrentRangeFinished(); }

    [[nodiscard]] const MergeTreeReadTaskInfo & getInfo() const { return *info; }
    [[nodiscard]] const MergeTreeReadersChain & getReadersChain() const { return readers_chain; }
    [[nodiscard]] const IMergeTreeReader & getMainReader() const { return *readers.main; }

    void addPrewhereUnmatchedMarks(const MarkRanges & mark_ranges_);
    const MarkRanges & getPrewhereUnmatchedMarks() { return prewhere_unmatched_marks; }

    /// Returns true if a reader earlier in the chain than PREWHERE can skip whole marks based on
    /// secondary indexes (skip-index or projection-index). When true, marks that appear in
    /// `read_mark_ranges` with `row_count == 0` may have been filtered before PREWHERE evaluated
    /// them, so they must not be attributed to the PREWHERE predicate in the QueryConditionCache.
    /// See Issue #104781.
    /// With `prewhere_filters_by_top_k_threshold`, the PREWHERE holds the `__topKFilter` of the read as a conjunct, and
    /// the marks skipped by the primary key against the same top-K threshold do not count.
    [[nodiscard]] bool readersChainCanSkipMarksBeforePrewhere(bool prewhere_filters_by_top_k_threshold) const;

    /// Returns true if on-fly mutations or patch parts are applied earlier in the readers chain
    /// than PREWHERE (and therefore than the downstream WHERE filter too). When true, a mark may be
    /// fully filtered by the mutation rather than by the predicate, so it must not be attributed to
    /// the PREWHERE or WHERE predicate in the QueryConditionCache.
    [[nodiscard]] bool appliesMutationsBeforePrewhere() const;

    Readers releaseReaders() { return std::move(readers); }
    [[nodiscard]] SkipIndexReadersOfPart * getSkipIndexReaders() const { return readers.skip_index_readers.get(); }

    [[nodiscard]] size_t getNumMarksToRead() const { return mark_ranges.getNumberOfMarks(); }
    [[nodiscard]] const MarkRanges & getMarkRanges() const { return mark_ranges; }

    /// Readers created for `info`, which can be moved to another set of readers over the same ranges of the same part.
    struct ReusableReaders
    {
        const MergeTreeReadTaskInfo & info;
        Readers & readers;

        /// Returns null if there is no reader of exactly these columns.
        MergeTreeReaderPtr tryTake(const NamesAndTypesList & columns, bool is_index_reader);
    };

    /// `read_request_map` narrows the part's map; `patch_read_request_maps` then holds the matching patch maps.
    static Readers createReaders(
        const MergeTreeReadTaskInfoPtr & read_info,
        const Extras & extras,
        const MarkRanges & ranges,
        const std::vector<MarkRanges> & patches_ranges,
        const MarkRangesPtr & read_request_map = nullptr,
        const std::vector<MarkRangesPtr> & patch_read_request_maps = {},
        ReusableReaders * reusable_readers = nullptr);

    static MergeTreeReadersChain createReadersChain(
        const Readers & readers,
        const PrewhereExprInfo & prewhere_actions,
        const ReadStepsPerformanceCounters & read_steps_performance_counters,
        bool collect_predicate_statistics);

private:
    [[nodiscard]] UInt64 estimateNumRows() const;
    void setReadRangesRegistry();

    /// Shared information required for reading.
    MergeTreeReadTaskInfoPtr info;

    /// Readers for data_part of this task.
    /// May be reused and released to the next task.
    Readers readers;

    /// Range readers chain to read mark_ranges from data_part.
    MergeTreeReadersChain readers_chain;

    /// Ranges to read from data_part.
    MarkRanges mark_ranges;

    /// Ranges to read from patch parts.
    std::vector<MarkRanges> patches_mark_ranges;

    /// Tracks which mark ranges are not matched by PREWHERE (needed for query condition cache)
    MarkRanges prewhere_unmatched_marks;

    BlockSizeParams block_size_params;

    /// Used to satistfy preferred_block_size_bytes limitation
    MergeTreeBlockSizePredictorPtr size_predictor;

    RuntimeDataflowStatisticsCacheUpdaterPtr updater;
};

using MergeTreeReadTaskPtr = std::unique_ptr<MergeTreeReadTask>;

}
