#pragma once

#include <Processors/QueryPlan/Profiling/Capture/PlanIndexStats.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Processors/QueryPlan/MergeTreeFinalMerge.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Storages/MergeTree/ParallelReplicasReadingCoordinator.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeReadPool.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/PartitionPruner.h>
#include <Processors/TopKThresholdTracker.h>
#include <Parsers/ASTFunction.h>
#include <base/defines.h>

#include <mutex>

namespace DB
{

class Pipe;
class ParallelReadingExtension;
class DistributedExecutionFormatsVersion;

using MergeTreeReadTaskCallback = std::function<std::optional<ParallelReadResponse>(ParallelReadRequest)>;

using PartitionIdToMaxBlock = UnorderedMapWithMemoryTracking<String, Int64>;
using PartitionIdToMaxBlockPtr = std::shared_ptr<const PartitionIdToMaxBlock>;

class LazilyReadFromMergeTree;
class RuntimeFilterReadRangesRefiner;
struct QueryIdHolder;
struct QueryConditionCacheReadRanges;
using QueryConditionCacheReadRangesPtr = std::shared_ptr<const QueryConditionCacheReadRanges>;

struct MergeTreeDataSelectSamplingData
{
    bool use_sampling = false;
    bool read_nothing = false;
    Float64 used_sample_factor = 1.0;
    boost::intrusive_ptr<ASTFunction> filter_function;
    std::shared_ptr<const ActionsDAG> filter_expression;
};

struct UsefulSkipIndexes
{
    [[nodiscard]] bool empty() const { return useful_indices.empty() && !skip_index_for_top_k_filtering; }

    VectorWithMemoryTracking<MergeTreeIndexWithCondition> useful_indices;
    MergeTreeIndexPtr skip_index_for_top_k_filtering{nullptr};
    TopKThresholdTrackerPtr threshold_tracker{nullptr};
};

/// The order in which the useful skip indexes are applied to a single part: cheapest and coarsest first.
using SkipIndexOrder = std::shared_ptr<const VectorWithMemoryTracking<size_t>>;

/// Memoizes `SkipIndexOrder` per part for one `ReadFromMergeTree::Indexes` object.
/// The order is derived from the part's index formats and file sizes, so it is stable for a given part,
/// and computing it walks that metadata. The walk is done lazily, for the parts that survive pruning
/// (see `filterPartsByPrimaryKeyAndSkipIndexes`), and its result is reused when the same read step is
/// analyzed again - estimation, parallel replicas and then the executed read all share one `Indexes`.
struct SkipIndexOrderCache
{
    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, SkipIndexOrder> orders TSA_GUARDED_BY(mutex);

    /// The key must be unique within the table: a projection part is named after the projection,
    /// which repeats in every parent part, so it is qualified with the parent part name.
    static String makeKey(const IMergeTreeDataPart & part);
};
using SkipIndexOrderCachePtr = std::shared_ptr<SkipIndexOrderCache>;

/// Mark counts per part found by `hasFewerMarksToReadThan` with the key condition of one `ReadFromMergeTree::Indexes`.
struct PrimaryKeyProbeCache
{
    struct Entry
    {
        MarkRanges ranges;
        size_t key_condition_transformations = 0;
        size_t marks = 0;
    };

    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, Entry> marks TSA_GUARDED_BY(mutex);
};
using PrimaryKeyProbeCachePtr = std::shared_ptr<PrimaryKeyProbeCache>;

/// Contains parts each from different projection index
using ProjectionIndexReadRangesByIndex = UnorderedMapWithMemoryTracking<size_t, RangesInDataParts>;

struct ProjectionIndexReadInfo
{
    ProjectionDescriptionRawPtr projection;
    PrewhereInfoPtr prewhere_info;
};
using ProjectionIndexReadInfos = VectorWithMemoryTracking<ProjectionIndexReadInfo>;

struct ProjectionIndexReadDescription
{
    ProjectionIndexReadRangesByIndex read_ranges;
    ProjectionIndexReadInfos read_infos;
};

struct MergeTreeIndexBuildContext;
using MergeTreeIndexBuildContextPtr = std::shared_ptr<MergeTreeIndexBuildContext>;

struct TopKFilterInfo
{
    String column_name;
    DataTypePtr data_type;
    size_t num_sort_columns;
    size_t limit_n;
    int direction; /// 1 = ASC, -1 = DESC
    bool where_clause;
    TopKThresholdTrackerPtr threshold_tracker;

    /// Deterministic hash over the parameters that describe the TopK filter at planning time:
    /// `(column_name, type_name, limit_n, direction, num_sort_columns)`. Used as part of the
    /// query condition cache key so that QCC entries written under a TopK plan are partitioned
    /// by the TopK parameters and don't bleed across plans with different LIMIT, sort key, etc.
    UInt64 condition_hash = 0;

    /// `tryOptimizeTopK` requested the `__topKFilter` PREWHERE condition and `installTopKDynamicFilter` has not run yet.
    bool dynamic_filter_pending = false;

    /// Set once `__topKFilter` drops the rows equal to the threshold. Only for `ORDER BY` of a single `String` column:
    /// for `GROUP BY key LIMIT n`, the later rows of the group on the boundary still count in its aggregates.
    std::shared_ptr<std::atomic<bool>> rows_equal_to_threshold_dropped = nullptr;

    /// The same filter as planned: the state shared at run time is left out.
    bool operator==(const TopKFilterInfo & other) const
    {
        return column_name == other.column_name && num_sort_columns == other.num_sort_columns && limit_n == other.limit_n
            && direction == other.direction && where_clause == other.where_clause;
    }
};

/// Whether the skip index `index` can select the top-K granules for `top_k_filter_info`.
/// The caller checks `use_skip_indexes_for_top_k`.
bool canSkipIndexBeUsedForTopKFiltering(const IndexDescription & index, const TopKFilterInfo & top_k_filter_info);

/// throws if a filter input has another type than the table column of that name
void checkFilterInputsMatchTable(const ActionsDAG & actions, const StorageSnapshot & storage_snapshot, const StorageID & table_id);

namespace QueryPlanOptimizations
{
/// The PREWHERE that `installTopKDynamicFilter` gives a read whose current PREWHERE is `existing_prewhere_info`
/// (may be null): `__topKFilter` merged into it as the first conjunct. Null when the filter cannot share it.
/// The query condition cache consults a read that still waits for the filter under this PREWHERE, because
/// the executed read writes its entries under it.
PrewhereInfoPtr buildTopKDynamicFilterPrewhere(const PrewhereInfoPtr & existing_prewhere_info, const TopKFilterInfo & top_k_filter_info);

/// True if the actions depend on the block they run on, which the threshold filter shrinks: they have a
/// block-dependent function (`blockSize`, `rowNumberInBlock`, see `ActionsDAG::hasBlockDependentFunctions`),
/// also inside the body of a lambda (`arrayMap(x -> rowNumberInBlock(), arr)`).
/// This check is broader than the property: a function that is not deterministic within a query
/// (`rand`, but not `today`) counts as well, although it is not block-dependent.
bool dependsOnItsBlock(const ActionsDAG & actions);
}

struct LazyMaterializingRows;
using LazyMaterializingRowsPtr = std::shared_ptr<LazyMaterializingRows>;

/// `DistributedReadBucket` and `buildDistributedFinalPipe` live in `MergeTreeFinalMerge.h`.

struct HypotheticalProjection;

/// This step is created to read from MergeTree* table.
/// For now, it takes a list of parts and creates source from it.
class ReadFromMergeTree final : public SourceStepWithFilter
{
public:
    using IndexType = PlanIndexType;
    using DistributedIndexStat = PlanDistributedIndexStat;
    using IndexStat = PlanIndexStat;
    using IndexStats = PlanIndexStats;

    /// Information about used projections.
    using ProjectionStat = PlanProjectionStat;

    using ProjectionStats = PlanProjectionStats;

    using ReadType = MergeTreeReadType;

    /// Automatic parallel replicas hand the analysis of a read to the matching read of another plan
    /// (`transplantAnalysisToAllReads`), if `differenceInAnalysisInputs` finds no difference between the reads. Every field
    /// here that determines what the read will actually read must be accounted for in `differenceInAnalysisInputs`, unless
    /// the transplant replaces it with the read's own value, as it does for `column_names_to_read`.
    struct AnalysisResult
    {
        RangesInDataParts parts_with_ranges;
        SplitPartsByRanges split_parts;
        MergeTreeDataSelectSamplingData sampling;
        IndexStats index_stats;
        ProjectionStats projection_stats;
        Names column_names_to_read;
        ReadType read_type = ReadType::Default;
        UInt64 total_parts = 0;
        UInt64 parts_before_pk = 0;
        UInt64 selected_parts = 0;
        UInt64 selected_ranges = 0;
        UInt64 selected_marks = 0;
        UInt64 selected_marks_pk = 0;
        UInt64 total_marks_pk = 0;
        UInt64 selected_rows = 0;
        bool has_exact_ranges = false;
        /// `ranges` exclude `exact_ranges`: their rows are counted from the primary key without being read.
        bool exact_ranges_excluded = false;
        /// Set only on a parallel replicas follower: it kept every part, and the coordinator chooses its ranges
        /// from the analysis done on the initiator.
        bool index_analysis_was_already_done_on_initiator = false;
        /// Set only with parallel replicas: the ranges this replica's query condition cache narrowed. The coordinator
        /// assigns ranges from another replica's analysis, so the read pool drops the granules outside of them.
        QueryConditionCacheReadRangesPtr query_condition_cache_read_ranges;
        /// The filter constrains the primary key of the analyzed parts (the same criterion the
        /// `force_primary_key` check uses). A projection whose own key is not used may not serve
        /// the read.
        bool pk_condition_useful = false;
        /// Some of the parts were written before the sorting key of the table was changed by ALTER: they are sorted
        /// by a previous sorting key and their primary index is for a previous primary key.
        /// It is kept here because `parts_with_ranges` are moved out when the pipeline is built.
        bool has_parts_with_previous_sorting_key = false;
        /// The number of leading columns of the sorting key of the table that the rows of every one of the parts are sorted by:
        /// a part with a previous sorting key is sorted by the leading columns that the two keys have in common
        /// (by the whole current key if only the primary key was changed, or if the sorting key lost its last columns).
        /// Without parts with previous sorting keys, it is not limited.
        size_t sorted_prefix_size_of_sorting_key = std::numeric_limits<size_t>::max();
        std::atomic<bool> exceeded_row_limits = false;

        AnalysisResult() = default;

        AnalysisResult(const AnalysisResult & other)
            : parts_with_ranges(other.parts_with_ranges)
            , split_parts(other.split_parts)
            , sampling(other.sampling)
            , index_stats(other.index_stats)
            , projection_stats(other.projection_stats)
            , column_names_to_read(other.column_names_to_read)
            , read_type(other.read_type)
            , total_parts(other.total_parts)
            , parts_before_pk(other.parts_before_pk)
            , selected_parts(other.selected_parts)
            , selected_ranges(other.selected_ranges)
            , selected_marks(other.selected_marks)
            , selected_marks_pk(other.selected_marks_pk)
            , total_marks_pk(other.total_marks_pk)
            , selected_rows(other.selected_rows)
            , has_exact_ranges(other.has_exact_ranges)
            , exact_ranges_excluded(other.exact_ranges_excluded)
            , index_analysis_was_already_done_on_initiator(other.index_analysis_was_already_done_on_initiator)
            , query_condition_cache_read_ranges(other.query_condition_cache_read_ranges)
            , pk_condition_useful(other.pk_condition_useful)
            , has_parts_with_previous_sorting_key(other.has_parts_with_previous_sorting_key)
            , sorted_prefix_size_of_sorting_key(other.sorted_prefix_size_of_sorting_key)
            , exceeded_row_limits(other.exceeded_row_limits.load())
        {}

        AnalysisResult(AnalysisResult && other) noexcept
            : parts_with_ranges(std::move(other.parts_with_ranges))
            , split_parts(std::move(other.split_parts))
            , sampling(std::move(other.sampling))
            , index_stats(std::move(other.index_stats))
            , projection_stats(std::move(other.projection_stats))
            , column_names_to_read(std::move(other.column_names_to_read))
            , read_type(other.read_type)
            , total_parts(other.total_parts)
            , parts_before_pk(other.parts_before_pk)
            , selected_parts(other.selected_parts)
            , selected_ranges(other.selected_ranges)
            , selected_marks(other.selected_marks)
            , selected_marks_pk(other.selected_marks_pk)
            , total_marks_pk(other.total_marks_pk)
            , selected_rows(other.selected_rows)
            , has_exact_ranges(other.has_exact_ranges)
            , exact_ranges_excluded(other.exact_ranges_excluded)
            , index_analysis_was_already_done_on_initiator(other.index_analysis_was_already_done_on_initiator)
            , query_condition_cache_read_ranges(std::move(other.query_condition_cache_read_ranges))
            , pk_condition_useful(other.pk_condition_useful)
            , has_parts_with_previous_sorting_key(other.has_parts_with_previous_sorting_key)
            , sorted_prefix_size_of_sorting_key(other.sorted_prefix_size_of_sorting_key)
            , exceeded_row_limits(other.exceeded_row_limits.load())
        {}

        bool readFromProjection() const { return !parts_with_ranges.empty() && parts_with_ranges.front().data_part->isProjectionPart(); }

        /// Check query limits: max_partitions_to_read, max_concurrent_queries.
        /// Also, return QueryIdHolder. If not null, we should keep it until query finishes.
        std::shared_ptr<QueryIdHolder>
        checkLimits(const Context & context_, const MergeTreeData & data_, const MergeTreeSettings & data_settings_) const;

        bool isUsable() const { return !exceeded_row_limits; }
    };

    using AnalysisResultPtr = std::shared_ptr<AnalysisResult>;

    /// Admits a read of `marks` marks to `max_concurrent_queries` of the table. If not null, keep the holder until the query finishes.
    static std::shared_ptr<QueryIdHolder>
    admitToConcurrentQueries(const Context & context_, const MergeTreeData & data_, const MergeTreeSettings & data_settings_, UInt64 marks);

    ReadFromMergeTree(
        RangesInDataPartsPtr parts_,
        MergeTreeData::MutationsSnapshotPtr mutations_snapshot_,
        Names all_column_names_,
        const MergeTreeData & data_,
        MergeTreeSettingsPtr data_settings_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context_,
        size_t max_block_size_,
        size_t num_streams_,
        PartitionIdToMaxBlockPtr max_block_numbers_to_read_,
        LoggerPtr log_,
        AnalysisResultPtr analyzed_result_ptr_,
        bool enable_parallel_reading_,
        std::optional<MergeTreeAllRangesCallback> all_ranges_callback_ = std::nullopt,
        std::optional<MergeTreeReadTaskCallback> read_task_callback_ = std::nullopt,
        std::optional<size_t> number_of_current_replica_ = std::nullopt);

    ReadFromMergeTree(const ReadFromMergeTree &) = default;
    ReadFromMergeTree(ReadFromMergeTree &&) noexcept = default;

    std::unique_ptr<ReadFromMergeTree> createLocalParallelReplicasReadingStep(
        ContextPtr & context_,
        AnalysisResultPtr analyzed_result_ptr_,
        MergeTreeAllRangesCallback all_ranges_callback_,
        MergeTreeReadTaskCallback read_task_callback_,
        size_t replica_number);

    static constexpr auto name = "ReadFromMergeTree";
    String getName() const override { return name; }

    QueryPlanStepPtr clone() const override;

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeIndexes(FormatSettings & format_settings) const override;
    void describeProjections(FormatSettings & format_settings) const override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeIndexes(JSONBuilder::JSONMap & map) const override;

    const IndexStats & getIndexStats() const;
    const ProjectionStats & getProjectionStats() const;
    void describeProjections(JSONBuilder::JSONMap & map) const override;

    const Names & getAllColumnNames() const { return all_column_names; }

    /// Direct reads from a text index (see `createReadTasksForTextIndex`). The tasks are self-contained,
    /// so the get/set pair lets another step reading the same table (e.g. one built by lazy FINAL) reproduce them.
    const IndexReadTasks & getIndexReadTasks() const { return index_read_tasks; }
    void setIndexReadTasks(IndexReadTasks index_read_tasks_) { index_read_tasks = std::move(index_read_tasks_); }

    /// True if a coordinator-side snapshot boundary is pinned (e.g. select_sequential_consistency).
    /// Such a read cannot be distributed: a worker reads from its own snapshot and cannot reproduce it.
    bool hasPinnedBlockNumbers() const { return max_block_numbers_to_read != nullptr; }

    StorageID getStorageID() const { return data.getStorageID(); }
    UInt64 getSelectedParts() const { return selected_parts; }
    UInt64 getSelectedRows() const { return selected_rows; }
    UInt64 getSelectedMarks() const { return selected_marks; }

    struct Indexes
    {
        explicit Indexes(ConditionTemplate<KeyCondition>::Ptr key_condition_)
            : key_condition(std::move(key_condition_))
            , use_skip_indexes(false)
            , use_skip_indexes_for_disjunctions(false)
            , use_skip_indexes_if_final_exact_mode(false)
            , use_skip_indexes_on_data_read(false)
        {}

        ConditionTemplate<KeyCondition>::Ptr key_condition;
        ConditionTemplate<KeyCondition>::Ptr key_condition_rpn_template; /// skeleton of the key condition without resolved columns

        /// The key condition for the data parts that were written with a previous version of the sorting key
        /// (see `StorageInMemoryMetadata::previous_sorting_keys`), with the metadata that has the keys of that version.
        /// The primary index of such a part is built for another primary key, so `key_condition` cannot be applied to it.
        struct KeyConditionForSortingKeyVersion
        {
            StorageMetadataPtr metadata;
            ConditionTemplate<KeyCondition>::Ptr key_condition;
            /// The positions of the columns of the partition key in the primary key of that version,
            /// see `MergeTreeDataSelectExecutor::buildPrimaryKeyToMinMaxSlotMapping`.
            std::vector<std::optional<size_t>> pk_to_minmax_slot; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- the type that `buildPrimaryKeyToMinMaxSlotMapping` returns and the index analysis takes
        };

        /// By the version of the sorting key, for the versions of the parts to read except the version of the table.
        /// A version without an entry here means that the primary index of its parts is not used.
        std::unordered_map<UInt32, KeyConditionForSortingKeyVersion> key_conditions_for_previous_sorting_keys; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- a few entries built once per query
        ConditionTemplate<KeyCondition>::Ptr minmax_idx_condition;
        ConditionTemplate<KeyCondition>::Ptr part_offset_condition;
        ConditionTemplate<KeyCondition>::Ptr total_offset_condition;
        std::optional<PartitionPruner> partition_pruner;
        UsefulSkipIndexes skip_indexes;
        /// Shared by every index analysis of this step, see `SkipIndexOrderCache`.
        SkipIndexOrderCachePtr skip_index_orders = std::make_shared<SkipIndexOrderCache>();
        PrimaryKeyProbeCachePtr primary_key_probe_cache = std::make_shared<PrimaryKeyProbeCache>();
        bool use_skip_indexes;
        bool use_skip_indexes_for_disjunctions;
        bool use_skip_indexes_if_final_exact_mode;
        bool use_skip_indexes_on_data_read;
        std::optional<std::unordered_set<String>> part_values; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- returned by `MergeTreeDataSelectExecutor::filterPartsByVirtualColumns`
    };

    void addJoinRuntimeFilterIndexAnalysisOnDataRead(const RuntimeFilterIndexAnalysisDescriptor & descriptor);
    const VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> & getJoinRuntimeFiltersForIndexAnalysis() const
    {
        return join_runtime_filters_for_index_analysis;
    }

    /// What the JOIN runtime filters of a read prune at read time, in the form `MergeTreeSkipIndexReader` takes: the
    /// parts by column statistics and granules by the primary key, the `minmax`, `set` and `bloom_filter` skip
    /// indexes on the join keys, and the global row index.
    struct RuntimeFilterPruning
    {
        /// The predicate on the join keys, for the primary key, column statistics and skip indexes.
        std::function<const ActionsDAG::Node *(ActionsDAG &)> key_predicate_builder;
        bool prune_primary_key = false;
        bool prune_statistics = false;
        MergeTreeIndices skip_indexes;
        std::function<bool(const IMergeTreeIndex &)> skip_index_filter;
        /// The predicate on the global row index, for `MergeTreeSkipIndexReader::setGlobalRowIndexPruning`. Unset if
        /// not pruned this way.
        std::function<const ActionsDAG::Node *(ActionsDAG &)> global_row_index_predicate_builder;
        /// For `MergeTreeSkipIndexReader::setRuntimeFiltersReadyCheck`: whether all the filters that prune are ready.
        /// Unset if nothing is pruned.
        std::function<bool()> filters_ready;

        [[nodiscard]] bool prunesAnything() const
        {
            return prune_primary_key || prune_statistics || !skip_indexes.empty() || global_row_index_predicate_builder;
        }
    };

    /// The pruning by the JOIN runtime filters `descriptors` of `lookup`. Prunes by the primary key only with
    /// `use_primary_key`, by the skip indexes only with `use_skip_indexes`, and by the global row index only with
    /// `part_starting_offsets_known`. The caller checks that the indexes describe the values the query reads (no pending
    /// mutations, patch parts or masking policies).
    static RuntimeFilterPruning makeRuntimeFilterPruning(
        const RuntimeFilterLookupPtr & lookup,
        const VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> & descriptors,
        const StorageMetadataPtr & metadata,
        const MergeTreeSettings & storage_settings,
        bool use_primary_key,
        bool use_skip_indexes,
        bool part_starting_offsets_known,
        const ContextPtr & local_context,
        bool use_statistics = false);

    /// A new parameter that comes from the read, not from the table, the parts or the settings, has to be compared in
    /// `differenceInAnalysisInputs`, or automatic parallel replicas may hand the result to a read it does not fit.
    static AnalysisResultPtr selectRangesToRead(
        const RangesInDataParts & parts,
        MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
        const std::optional<VectorSearchParameters> & vector_search_parameters,
        const std::optional<TopKFilterInfo> & top_k_filter_info,
        const StorageMetadataPtr & metadata_snapshot,
        const SelectQueryInfo & query_info,
        ContextPtr context,
        size_t num_streams,
        PartitionIdToMaxBlockPtr max_block_numbers_to_read,
        const MergeTreeData & data,
        const MergeTreeSettingsPtr & data_settings_,
        const Names & all_column_names,
        LoggerPtr log,
        std::optional<Indexes> & indexes,
        const IndexReadTasks & index_read_tasks,
        bool find_exact_ranges,
        bool is_parallel_reading_from_replicas_,
        bool allow_query_condition_cache_,
        bool allow_top_k_prewhere_query_condition_cache_,
        bool supports_skip_indexes_on_data_read,
        bool check_row_limits,
        bool skip_ranges_analysis,
        bool report_index_usage,
        bool stop_at_first_match,
        /// The given ranges are already the result of the index analysis: keep them.
        bool index_analysis_already_done = false);


    AnalysisResultPtr selectRangesToRead(bool find_exact_ranges = false) const;
    /// Analyze ranges only for an intermediate cardinality estimate, without enforcing row limits,
    /// memoizing the result or reporting the index usage. The executed read analyzes again after its final mode is known.
    /// `allow_query_condition_cache_ = false` also bypasses the query condition cache: an estimate runs
    /// before `tryOptimizeTopK`, so the `use_query_condition_cache_for_top_k` gate is not yet known.
    AnalysisResultPtr selectRangesToReadForEstimation(bool allow_query_condition_cache_) const;
    /// The ranges to read with the skip indexes applied to the granules here, as they are where they cannot be while
    /// the granules are read, for a read that takes the ranges and reads them otherwise. Not memoized either: this read
    /// still reads as it would.
    AnalysisResultPtr selectRangesToReadApplyingSkipIndexes() const;

    /// Range analysis charges whole granules, so an estimate must not enforce a throwing read row limit.
    bool hasThrowingReadRowLimit() const;

    /// How many compressed bytes this step reads off disk, based on index analysis (which is run here
    /// if it has not run yet, and memoized as usual). Where a per-column estimate cannot be made
    /// conservatively (e.g. a partial read of a compact part, which does not track per-column sizes),
    /// it charges every selected part in full rather than giving up, so the answer errs high. Returns
    /// nullopt only when the ranges to read cannot be analyzed at all.
    std::optional<size_t> estimateCompressedBytesToRead() const;

    StorageMetadataPtr getStorageMetadata() const { return storage_snapshot->metadata; }

    /// The query condition cache is keyed by (table UUID, part name, condition hash), so it must not
    /// see filters whose value can change while that key stays the same: non-deterministic virtual
    /// columns (query-wide part numbering, catalog names, disk placement).
    static bool filterDependsOnNonDeterministicVirtuals(const VirtualColumnsDescription & virtuals, const SelectQueryInfo & query_info_);

    /// The query takes no row from this read, so `selectRangesToRead` does not analyze its ranges.
    void setNoRowsNeeded() { no_rows_needed = true; }

    /// Returns `false` if requested reading cannot be performed.
    bool requestReadingInOrder(size_t prefix_size, int direction, size_t read_limit, size_t query_limit = 0);

    /// True if some of the data parts of the step were written with another version of the sorting key than
    /// the metadata of the step has, see `StorageInMemoryMetadata::previous_sorting_keys`. The rows of such a part
    /// may be not sorted by the sorting key of the table, and its primary index is built for another primary key.
    /// So nothing can compare the parts by their primary index then, and the primary index of every part is analyzed
    /// with the key of the part. Whether the order of rows can be relied on is another question, see below.
    bool hasPartsWithPreviousSortingKey() const;
    /// The same for an optimization of the plan that is done when the filters of the query are in the step already.
    /// Before the parts to read are chosen, the answer above is about all the parts of the table, and the parts
    /// with previous sorting keys can be pruned (for example, they are in a partition that the query does not read).
    /// So if the answer is "yes", the parts are chosen first, as these optimizations do anyway when they go on.
    bool hasPartsToReadWithPreviousSortingKey() const;
    /// The number of leading columns of the sorting key (the one that the metadata of the step has) that the rows of every
    /// data part of the step are sorted by. A part with a previous sorting key is sorted by the leading columns that
    /// the two keys have in common: by the whole current key if `ALTER` has changed only the primary key, or has removed
    /// the last columns of the sorting key. A read in the order of more columns than that is not requested:
    /// the table is read as if it had no such order. Without parts with previous sorting keys, the number is not limited.
    size_t getSortedPrefixSizeOfSortingKey() const;
    /// Whether `requestReadingInOrder` accepts a reverse direction. With `FINAL`, only the engines whose merge
    /// does not depend on the direct order of rows can read in reverse order.
    bool canReadInReverseOrder() const;
    /// Whether `requestReadingInOrder` accepts `prefix_size`: it must not exceed the sorting key of this table.
    bool canReadInOrderWithPrefix(size_t prefix_size) const;
    bool setVirtualRowConversions(ActionsDAG virtual_row_conversion_);
    void copyVirtualRowConversions(const ReadFromMergeTree & other)
    {
        virtual_row_conversion = other.virtual_row_conversion;
    }
    void resetVirtualRowConversions() { virtual_row_conversion = nullptr; }
    /// Whether the read in order emits a virtual row after every block.
    bool emitsVirtualRowPerBlock() const;

    /// Whether every part surviving pruning has the value of its virtual row in the index.
    /// Loads only those parts' primary indexes; returns false if part filters are unavailable.
    bool everyPartHasVirtualRowBound(bool read_in_reverse) const;
    bool readsInOrder() const;
    const InputOrderInfoPtr & getInputOrder() const { return query_info.input_order_info; }
    SortDescription getSortDescription() const override { return result_sort_description; }

    void updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value) override;
    bool isQueryWithSampling() const;

    /// Special stuff for vector search - replace vector column in read list with virtual "_distance" column
    void replaceVectorColumnWithDistanceColumn(const String & vector_column);
    bool isVectorColumnReplaced() const;

    /// Add one more column (or subcolumn) to the read list, recomputing the output header. Used by the brute-force
    /// vector-search rewrite to additionally read the quantized-codes subcolumn of a vector column.
    void addReadColumn(const String & column);

    /// Returns true if the optimization is applicable (and applies it then).
    bool requestOutputEachPartitionThroughSeparatePortForAggregation();
    bool requestOutputEachPartitionThroughSeparatePortForLimitBy();
    void requestOutputEachPartitionThroughSeparatePortForDistinct();
    void requestOutputEachPartitionThroughSeparatePortForWindow();
    /// Whether `requestOutputEachPartitionThroughSeparatePortForWindow` would apply, without applying it.
    bool canOutputEachPartitionThroughSeparatePortForWindow() const;
    bool requestOutputEachPartitionThroughSeparatePortForCreatingSet();

    bool willOutputEachPartitionThroughSeparatePort() const { return output_each_partition_through_separate_port; }

    void setQueryTaskSizeLimit(UInt64 query_task_size_limit_) { query_task_size_limit = query_task_size_limit_; }
    UInt64 getQueryTaskSizeLimit() const { return query_task_size_limit; }

    /// Cost heuristic for per-partition (independent) processing, shared by GROUP BY, DISTINCT and
    /// window functions.
    enum class ProcessorKind : uint8_t { Aggregation, Distinct, Window };
    bool isPartitionIndependentProcessingProfitable(ProcessorKind kind) const;

    AnalysisResultPtr getAnalyzedResult() const { return analyzed_result_ptr; }
    /// The last result of `selectRangesToReadForEstimation`. It is never the analysis of the executed read; the probe
    /// plan of automatic parallel replicas estimates its joins from it to choose what this plan chose.
    AnalysisResultPtr getAnalyzedResultForEstimation() const { return analyzed_result_for_estimation_ptr; }
    void setAnalyzedResult(AnalysisResultPtr analyzed_result_ptr_) { analyzed_result_ptr = std::move(analyzed_result_ptr_); }
    /// What makes the index analysis of `other` unfit for this read, or `nullptr`: the inputs of `selectRangesToRead`
    /// besides the conditions, which the caller compares, and the parts, which the two reads share. Update it when
    /// `selectRangesToRead` takes a new input from the read, or when a step changes the analysis of a read it has
    /// already chosen, such as the count of an aggregate projection that leaves out the exactly counted ranges.
    const char * differenceInAnalysisInputs(const ReadFromMergeTree & other) const;

    /// Set on a read of projection parts when `read` reads the other parts of the same read of the table
    void setSplitFrom(const ReadFromMergeTree & read) { split_from = &read; }
    const ReadFromMergeTree * getSplitFrom() const { return split_from; }

    /// About how many tasks the read of the given parts by `replicas` replicas with `streams` streams each has.
    /// A task is the fewest marks a stream takes at a time, and a replica asks the coordinator for a task per stream
    /// at once. Out of order every mark is in a task. In order a request to a pool takes marks of every part of the
    /// pool at once (see `InOrderCoordinator::handleRequest`), so parts read together do not add to the number of
    /// tasks: a pool has them for as long as a part lasts. The parts of such a read are taken as equal.
    size_t getTasksForParallelReplicas(const RangesInDataParts & parts_with_ranges, size_t streams, size_t replicas) const;

    /// Adopt from another read of the same table, for the same query, everything that
    /// `optimizePrimaryKeyConditionAndLimit` and `applyFilters` would have produced. A plan optimized
    /// without that pass has none of it, and a read handed an analysis result never builds it later
    /// either: `selectRangesToRead` returns the analysis it was given and stops. The ranges are not
    /// enough on their own, because each of these is consumed separately while reading:
    ///   - `indexes`, or `supportsSkipIndexesOnDataRead` is false and skip indexes are not applied to
    ///     granules at all;
    ///   - the filter actions, or the reader has no condition to record, so the query condition cache is
    ///     never populated and every later query over the same predicate misses it;
    ///   - `limit`, which nothing in `ReadFromMergeTree` reads today - the ordered read takes its bound
    ///     from `query_info.input_order_info` - but which the pass does produce, so a read that skipped
    ///     the pass is missing it and would diverge here the moment that changes.
    /// They are adopted together rather than one at a time as each turns out to be needed.
    /// Taken over wholesale rather than only where this read has nothing: it is called together with
    /// `setAnalyzedResult`, which replaces the ranges outright, and these are the conditions those ranges
    /// were selected by. Keeping anything of this read's own would pair one read's ranges with another's
    /// conditions. Nothing here is built by a plan optimized without the pass named above, so in practice
    /// there is nothing to replace; this makes that independent of whether something prefilled it.
    void adoptFiltersFrom(const ReadFromMergeTree & other)
    {
        indexes = other.indexes;

        filter_actions_dag = other.filter_actions_dag;
        query_info.filter_actions_dag = filter_actions_dag;
        filter_actions_dag_conditions = other.filter_actions_dag_conditions;

        limit = other.limit;
        no_rows_needed = other.no_rows_needed;

        /// `FINAL` defers the row policy and `PREWHERE` past deduplication, and what does it is part of
        /// `applyFilters`, so a read of a plan optimized without that pass applies them during reading
        /// instead - before the rows they filter have been deduplicated. No caller reaches this with a
        /// `FINAL` read today: `supportsDataflowStatisticsCollection` is false for one, and automatic
        /// parallel replicas requires every step of the plan to support it. Redone here rather than
        /// adopted from the other read, which would hold only as long as the two plans split the `WHERE`
        /// into a `PREWHERE` the same way: a deferred filter is this read's own
        /// `query_info.prewhere_info` or `query_info.row_level_filter` under another name.
        deferFiltersAfterFinalIfNeeded();
    }

    /// selectRangesToRead() will always re-analyze
    AnalysisResultPtr getOrCreateAnalyzedResult() const { return analyzed_result_ptr ? analyzed_result_ptr : selectRangesToRead(); }

    const RangesInDataParts & getParts() const { return analyzed_result_ptr ? analyzed_result_ptr->parts_with_ranges : *prepared_parts; }
    /// Whether the read was built over projection parts: by the projection optimizers or `mergeTreeProjection`.
    /// Known from construction on, since a later analysis may select no parts at all.
    bool readsProjectionParts() const { return reads_projection_parts; }
    MergeTreeData::MutationsSnapshotPtr getMutationsSnapshot() const { return mutations_snapshot; }

    const MergeTreeData & getMergeTreeData() const { return data; }
    const MergeTreeSettingsPtr & getDataSettings() const { return data_settings; }
    const MergeTreeReaderSettings & getReaderSettings() const { return reader_settings; }
    size_t getMaxBlockSize() const { return block_size.max_block_size_rows; }
    size_t getNumStreams() const { return requested_num_streams; }
    /// The number of the output ports of the read: its streams may be merged into fewer ports (see `output_streams_limit`).
    [[nodiscard]] size_t getNumOutputStreams() const
    {
        return output_streams_limit ? std::min(output_streams_limit, requested_num_streams) : requested_num_streams;
    }
    bool isParallelReadingEnabled() const { return read_task_callback != std::nullopt; }

    void applyFilters(ActionDAGNodes added_filter_nodes) override;

    void setVectorSearchParameters(std::optional<VectorSearchParameters> && vector_search_parameters_) { vector_search_parameters = vector_search_parameters_; }
    std::optional<VectorSearchParameters> getVectorSearchParameters() const { return vector_search_parameters; }

    bool isParallelReadingFromReplicas() const { return is_parallel_reading_from_replicas; }
    void disableQueryConditionCache() { allow_query_condition_cache = false; }
    void disableSpreadingSmallRead() { allow_spreading_small_read = false; }

    /// After projection optimization, ReadFromMergeTree may be replaced with a new reading step, and the ParallelReadingExtension must be forwarded to the new step.
    /// Meanwhile, the ParallelReadingExtension originally in ReadFromMergeTree might be clear.
    void clearParallelReadingExtension();
    std::shared_ptr<ParallelReadingExtension> getParallelReadingExtension();

    /// Announce an empty read set to the parallel-replicas coordinator (what initializePipeline() sends
    /// when there are no ranges). Callable from the projection optimizer when it replaces this step and
    /// initializePipeline() will not run. No-op unless this is the initiator local plan; returns whether
    /// an announcement was sent. `mode` overrides the coordination mode the read order implies.
    bool announceEmptyReadRangesToCoordinatorIfInitiator(std::optional<CoordinationMode> mode = {});

    bool isParallelReplicasLocalPlanForInitiator() const;
    bool isParallelReplicasLocalPlanForFollower() const;

    /// A non-storage filter above this read, such as a join runtime `__applyFilter`, can affect the
    /// dynamic TopK threshold without participating in the PREWHERE query condition cache key.
    /// Keep the regular query condition cache enabled, but do not read or write TopK PREWHERE entries.
    void disableTopKPrewhereQueryConditionCache() { allow_top_k_prewhere_query_condition_cache = false; }

    /// Mark a (non-executed) read as a parallel-replicas read purely so that serialization records it.
    /// No callbacks are attached: the read is only serialized on the initiator and shipped to replicas,
    /// where deserialize rebuilds it in parallel-reading mode and resolves the callbacks from the context.
    /// A deserialized read knows only its storage, so the initiator's own copy is coordinated under the
    /// storage name too, also when it reads through a table function.
    void enableParallelReadingFromReplicasForSerialization()
    {
        is_parallel_reading_from_replicas = true;
        query_info.parallel_replicas_coordinated_under_storage_name = true;
    }

    /// Coordinate the read as its own stream: the name of the table with `#read_<read_number>`.
    void setParallelReplicasReadSuffix(size_t read_number);

    bool supportsDataflowStatisticsCollection() const override { return !isQueryWithFinal(); }

    /// Sets the read tasks for text indexes and adds their virtual columns for reading.
    /// Removes physical text columns that were eliminated by direct read from text index.
    void createReadTasksForTextIndex(IndexReadTasks text_index_read_tasks, const Names & removed_columns);

    const std::optional<Indexes> & getIndexes() const { return indexes; }
    struct PartsForPrewhere
    {
        RangesInDataParts parts;
        /// Whether the read is large enough for statistics to pay off, see `min_marks_per_part_to_load_statistics`.
        bool use_statistics = true;
    };

    /// A temporary part snapshot for PREWHERE costs; does not publish range analysis.
    /// `selectivity_estimator_columns` are the columns whose statistics would order the conditions,
    /// or nullptr if statistics are not used for that.
    PartsForPrewhere getPartsForPrewhere(const Names * selectivity_estimator_columns) const;

    /// What `optimizePrewhere` ordered the conditions of this read by: the sizes of the columns and the
    /// statistics, over the parts its index analysis left at that time. A read of the probe plan of automatic parallel
    /// replicas has no index analysis of its own, so it orders its conditions by those of the single-node read it
    /// stands for, and both plans put them in the same order.
    struct PrewhereSizing
    {
        UnorderedMapWithMemoryTracking<String, UInt64> column_compressed_sizes;
        UnorderedMapWithMemoryTracking<String, UInt64> column_uncompressed_sizes;
        ConditionSelectivityEstimatorPtr selectivity_estimator;
    };
    void setPrewhereSizing(std::shared_ptr<const PrewhereSizing> sizing) { prewhere_sizing = std::move(sizing); }
    const std::shared_ptr<const PrewhereSizing> & getPrewhereSizing() const { return prewhere_sizing; }

    IStorage::ColumnSizeByName getColumnSizesForPrewhere(const Names & columns, const RangesInDataParts & parts) const;
    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimator(const Names & required_columns, const RangesInDataParts & parts) const;
    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimator(const Names & required_columns) const;
    /// Compose statistics over the part set of the given partition/PK analysis result
    /// instead of all prepared parts. Passing nullptr falls back to getParts().
    /// With `allow_without_column_statistics`, a read none of whose columns has statistics still gets an estimator
    /// that knows its rows, see `MergeTreeData::getConditionSelectivityEstimatorWithoutColumnStatistics`.
    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimator(
        const Names & required_columns, const AnalysisResultPtr & analyzed_result, bool allow_without_column_statistics = false) const;

    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimatorForPrewhere(
        const Names & required_columns, const ActionsDAG::Node * predicate) const;

    static RangesInDataParts filterPartsForStatistics(
        const RangesInDataParts & parts,
        const ActionsDAG::Node * predicate,
        const MergeTreeData & data,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & query_context,
        bool skip_partition_pruning_ = false);

    static void buildIndexes(
        std::optional<ReadFromMergeTree::Indexes> & indexes,
        const ActionsDAG * filter_actions_dag_,
        const MergeTreeData & data,
        const RangesInDataParts & parts,
        const std::optional<VectorSearchParameters> & vector_search_parameters,
        const std::optional<TopKFilterInfo> & top_k_filter_info,
        const ContextPtr & query_context,
        const SelectQueryInfo & query_info_,
        const StorageMetadataPtr & metadata_snapshot,
        bool skip_partition_pruning_ = false);

    /// The filter the conditions of one `Indexes` share, with its folding mode.
    struct IndexAnalysisFilter
    {
        std::shared_ptr<ActionsDAGWithInversionPushDown> dag;
        bool skip_constant_folding = true;
    };

    /// Builds the filter for the phases below, narrowed for `Graphite` FINAL.
    static IndexAnalysisFilter prepareIndexAnalysisFilter(
        const ActionsDAG * filter_actions_dag_,
        const MergeTreeData::MergingParams & merging_params,
        const StorageInMemoryMetadata & metadata,
        bool is_final,
        const ContextPtr & query_context,
        bool skip_partition_pruning);

    /// Builds the primary-key condition and the RPN template of a filter into `indexes`.
    static void buildKeyConditions(
        std::optional<ReadFromMergeTree::Indexes> & indexes,
        const IndexAnalysisFilter & filter,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & query_context);

    /// Builds the offset, skip-index conditions and derived flags into `indexes`; needs `buildKeyConditions` first (reads `key_condition_rpn_template`).
    static void buildOffsetAndSkipIndexConditions(
        ReadFromMergeTree::Indexes & indexes,
        const IndexAnalysisFilter & filter,
        const StorageMetadataPtr & metadata_snapshot,
        const MergeTreeSettings & data_settings,
        const std::optional<VectorSearchParameters> & vector_search_parameters,
        const std::optional<TopKFilterInfo> & top_k_filter_info,
        const ContextPtr & query_context,
        bool is_final);

    /// The primary-key condition of `buildIndexes`.
    static ConditionTemplate<KeyCondition>::Ptr buildPrimaryKeyCondition(
        const IndexAnalysisFilter & filter,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & query_context);

    void setTopKColumn(const TopKFilterInfo & top_k_filter_info_);
    bool isSkipIndexAvailableForTopK(const String & sort_column) const;

    /// Gate this read on the seal of a join marked with enableSealGatedProbeReading: nothing
    /// is read until the seal arrives, and the given filters (covering a primary key prefix)
    /// then prune mark ranges at task-cut time (see RuntimeFilterReadRangesRefiner).
    /// Ungatable shapes (FINAL, parallel replicas, sharded joins) ignore the mark and fall
    /// back to ungated reading; see the gating decision in initializePipeline.
    void enableSealGatedReading(VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> pk_prefix_filters)
    {
        seal_gated_reading = SealGatedReading{std::move(pk_prefix_filters)};
    }

    const ProjectionIndexReadDescription & getProjectionIndexReadDescription() const { return projection_index_read_desc; }
    ProjectionIndexReadDescription & getProjectionIndexReadDescription() { return projection_index_read_desc; }
    /// In distributed query plan, this step will be executed in a distributed manner - shards will be read in parallel.
    void setDistributedRead(size_t bucket_count);
    /// Ceiling for the tasks of one distributed read (lanes per task are unbounded).
    static constexpr size_t max_distributed_read_buckets = 256;

    /// Splits the analyzed marks into up to `target_buckets` distributed-read buckets: mark-balanced
    /// slices for a plain read, primary-key-range layers grouped into the buckets for `FINAL`. Returns
    /// the bucket count, or 0 (read serially) when a `FINAL` read cannot be split safely.
    size_t setupDistributedReadBuckets(size_t target_buckets, size_t max_total_buckets);
    /// Serializes each bucket (its marks, the merge flag, and a merge layer's borders + index) into a
    /// per-bucket blob shipped as the per-read bucket task parameter; empty unless this is a distributed read.
    VectorWithMemoryTracking<String> serializeDistributedReadBuckets(const DistributedExecutionFormatsVersion & formats) const;
    /// Makes a list of shards to read in parallel in distributed query plan
    Strings getShardsForDistributedRead() const;

    bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    ReplacedColumns
    replaceColumnsWithSubcolumns(
        const ColumnsToSubcolumns & needed,
        const VectorWithMemoryTracking<ReplacedColumns> & replaced,
        const SharedHeaders & new_input_headers) override;

    bool isSelectedForTopKFilterOptimization() const { return top_k_filter_info.has_value(); }
    const std::optional<TopKFilterInfo> & getTopKFilterInfo() const { return top_k_filter_info; }

    /// a hypothetical projection that the projection optimization also weighs
    void setHypotheticalProjection(std::shared_ptr<HypotheticalProjection> projection) { hypothetical_projection = std::move(projection); }
    const std::shared_ptr<HypotheticalProjection> & getHypotheticalProjection() const { return hypothetical_projection; }
    bool isTopKPrewhereQueryConditionCacheAllowed() const { return allow_top_k_prewhere_query_condition_cache; }
    bool isQueryConditionCacheAllowed() const { return allow_query_condition_cache; }

    /// Whether a read of `parts` may record granules without matches in the query condition cache: the gates
    /// `initializePipeline` applies. A read shipped to stateless workers takes the same decision on the coordinator.
    bool canRecordInQueryConditionCache(const RangesInDataParts & parts, bool use_sampling) const;

    bool hasPendingTopKDynamicFilter() const
    {
        return top_k_filter_info.has_value() && top_k_filter_info->dynamic_filter_pending;
    }
    void clearPendingTopKDynamicFilter()
    {
        if (top_k_filter_info.has_value())
            top_k_filter_info->dynamic_filter_pending = false;
    }

    bool filterActionsDAGWasBuiltFrom(const String & filter_column_name) const
    {
        return filter_actions_dag_conditions.contains(filter_column_name);
    }

    /// Carries the TopK stamp and the query condition cache gate over from a read step that this
    /// step replaces (e.g. the projection read built by `optimizeUseNormalProjections`; `clone` and
    /// `createLocalParallelReplicasReadingStep` do the same for the steps they rebuild internally).
    /// `condition_hash` already has the part-set salt folded in by `setTopKColumn`, and the gate has
    /// already been derived from the settings there, so both are copied as is; calling
    /// `setTopKColumn` again would fold the part-set salt in twice.
    void copyTopKFilterInfoAndQueryConditionCacheGate(const ReadFromMergeTree & replaced_step)
    {
        top_k_filter_info = replaced_step.top_k_filter_info;
        allow_query_condition_cache = replaced_step.allow_query_condition_cache;
        allow_top_k_prewhere_query_condition_cache = replaced_step.allow_top_k_prewhere_query_condition_cache;
    }

    /// Carries the join runtime filter descriptors for the second-pass index analysis over from a read
    /// step that this step replaces: the projection read built by `optimizeUseNormalProjections`, and the
    /// steps `clone` and `createLocalParallelReplicasReadingStep` rebuild, which are not always optimized
    /// again afterwards. `registerLeftSideIndexAnalysisSecondPass` runs before the projection rewrite, so
    /// the descriptors are attached to the base-table read and would be lost otherwise. Every descriptor
    /// is registered anew through `addJoinRuntimeFilterIndexAnalysisOnDataRead`, so it is kept only if the
    /// key column is prunable through this step's own metadata (the projection's primary key or skip
    /// indexes).
    void copyJoinRuntimeFilterIndexAnalysisDescriptors(const ReadFromMergeTree & replaced_step);

    std::unique_ptr<LazilyReadFromMergeTree> keepOnlyRequiredColumnsAndCreateLazyReadStep(const NameSet & required_outputs);
    /// The columns `keepOnlyRequiredColumnsAndCreateLazyReadStep` would move to the lazy read, without moving
    /// them: the read keeps more than it is asked to, such as the inputs of PREWHERE and virtual columns.
    Names getLazilyReadColumns(const NameSet & required_outputs) const;

    /// The output positions a lazy read can read, after `removeUnusedColumns` with `unneeded_output_positions`: the
    /// storage columns that are not virtual, and that no part fills from a non-deterministic default. Some of them the
    /// main read reads as well - something below the `LIMIT` needs them, FINAL merges by them, PREWHERE or the row policy
    /// reads them - so a lazy read reads them a second time, with the same values: those are in `read_twice` as well. A read
    /// that computes columns again with a non-deterministic expression has no lazy read (see
    /// `recomputesColumnsNonDeterministically` and `canReadLazily` of lazy materialization over joins).
    struct LazilyReadablePositions
    {
        VectorWithMemoryTracking<size_t> positions;
        VectorWithMemoryTracking<size_t> read_twice;
    };
    LazilyReadablePositions getLazilyReadablePositions(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const;
    /// `removeUnusedColumns`, and a lazy read of the columns at `lazy_output_positions`, which are among the ones
    /// `getLazilyReadablePositions` returns for `unneeded_output_positions`. The read still outputs the ones it reads twice
    /// and does not drop as unneeded. Without them, it is `removeUnusedColumns`.
    std::pair<RemoveUnusedColumnsResult, std::unique_ptr<LazilyReadFromMergeTree>> removeUnusedColumnsAndCreateLazyReadStep(
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<size_t> & lazy_output_positions);

    /// Whether the read computes a column again with a non-deterministic expression, so that two reads of the same rows
    /// differ: a data mutation applied on the fly, or a masking policy, which is applied the same way, computes again the
    /// `MATERIALIZED` columns computed from the columns it changes, also the ones the read needs only to compute others. The
    /// expressions of the changes are deterministic - `AlterConversions` does not apply others on the fly - but they, their
    /// predicates and the `MATERIALIZED` columns can read a column the read fills from a non-deterministic default.
    bool recomputesColumnsNonDeterministically() const;

    /// Whether two runs of the read over the same parts can return different values: for a column that the read computes
    /// again as described above, or for one that it fills from a non-deterministic `DEFAULT` in some part.
    bool computesColumnsNonDeterministically() const;

    /// Whether the read fills the column of storage from its default in some of its parts.
    bool fillsColumnFromDefaultInSomePart(const String & column_name) const;

    /// Whether some columns of this read were moved to a lazy read, which addresses the rows of this one by their part
    /// offsets. The read puts the parts it reads where the lazy read reads them from, when it builds its pipeline.
    bool hasLazilyReadColumns() const { return !columns_read_lazily.empty(); }
    /// The columns the lazy read reads for the rows of this one.
    const Names & getColumnsReadLazily() const { return columns_read_lazily; }
    /// Makes this read, which replaces `other` or serves some of its parts, put its parts where the lazy read of `other`
    /// reads them from.
    void shareLazyReadOf(const ReadFromMergeTree & other);
    /// The rows the lazy read of the columns this read leaves out reads, or null without such a lazy read.
    const LazyMaterializingRowsPtr & getLazyReadRows() const { return lazy_read_rows; }

    /// The columns `addStartingPartOffsetAndPartOffset` reads, where they are in the output header, and whether it added
    /// them. The columns the output header had keep their order.
    struct PartOffsetColumns
    {
        size_t part_starting_offset_position = 0;
        size_t part_offset_position = 0;
        bool added_part_starting_offset = false;
        bool added_part_offset = false;
    };
    PartOffsetColumns addStartingPartOffsetAndPartOffset();

    void setLazyMaterializingRows(LazyMaterializingRowsPtr lazy_materializing_rows_) { lazy_materializing_rows = std::move(lazy_materializing_rows_); }

    void deferFiltersAfterFinalIfNeeded();

    /// Whether PREWHERE (present or moved from WHERE later) is applied after FINAL instead of during reading
    bool isPrewhereDeferredAfterFinal() const;
    bool canReadColumnsAhead(const Names & column_names, const RangesInDataParts & parts) const;
    bool canReadPrewhereColumnsAhead(const RangesInDataParts & parts) const;

    const FilterDAGInfoPtr & getDeferredRowLevelFilter() const { return deferred_row_level_filter; }
    const PrewhereInfoPtr & getDeferredPrewhereInfo() const { return deferred_prewhere_info; }
    size_t getDistributedReadBucketCount() const { return distributed_read_bucket_count; }
    /// The task-parameter key under which this read's bucket marks travel. Unique per read so several
    /// bucketed reads can share one worker fragment (e.g. a broadcast join's partitioned probe side and
    /// its replicated build side) without their bucket blobs colliding in the shared parameter map.
    const String & getDistributedReadParamName() const { return distributed_read_param_name; }
    void setDistributedReadParamName(String param_name) { distributed_read_param_name = std::move(param_name); }
    bool getEnableVerticalFinal() const { return enable_vertical_final; }

    /// Whether a FINAL read must merge parts within each partition independently instead of globally
    /// (the `do_not_merge_across_partitions_select_final` rule, which may also be decided automatically).
    bool doNotMergePartsAcrossPartitionsFinal() const;

    /// The computed SAMPLE filter (predicate over the sampling key) when this read uses sampling, else empty.
    /// A distributed read ships it to the worker, which reapplies it after reading parts like the local path.
    std::optional<FilterDAGInfo> getSamplingFilter() const;

    /// Throws if this is a bucketed distributed read using a feature it cannot reproduce from pinned
    /// marks (read-in-order, deferred FINAL filters, a projection, or direct text index tasks).
    void verifyBucketedReadSupported() const;

    /// Whether this read can be split into distributed read buckets. False when it uses a feature a
    /// bucketed read cannot reproduce on the receiving node (read-in-order, deferred FINAL filters,
    /// a projection, or direct text index tasks); such a read stays serial.
    bool supportsBucketedRead() const;

    void serialize(Serialization & ctx) const override;
    bool isSerializable() const override { return true; }
    static std::unique_ptr<IQueryPlanStep> deserialize(Deserialization & ctx);

private:
    /// The name this read is coordinated under, which every replica must announce identically.
    String getParallelReplicasStreamId() const;

    /// `ClusterProxy::getReplicasCountForParallelReplicas`, cached: it may read Keeper.
    size_t getReplicasCountForParallelReading();

    /// Whether the conditions of this read may be estimated from the statistics of its parts.
    bool canEstimateFromStatistics() const;

    /// What removing the columns at `unneeded_output_positions` comes to, worked out without changing anything.
    struct ColumnPruning
    {
        /// The output positions that go away.
        VectorWithMemoryTracking<size_t> dropped_output_positions;
        /// The output positions of the row policy filter, which PREWHERE reads, that nothing needs.
        VectorWithMemoryTracking<size_t> unneeded_row_level_output_positions;
        /// The positions in `all_column_names` the read stops reading, sorted.
        VectorWithMemoryTracking<size_t> dropped_storage_positions;
        /// For each output position, the position in `all_column_names` of the column it is, unchanged, if it is one.
        VectorWithMemoryTracking<std::optional<size_t>> storage_position_of_output;
    };
    ColumnPruning pruneColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const;
    LazilyReadablePositions getLazilyReadablePositions(const ColumnPruning & pruning) const;
    /// Prunes the filters and the columns of this read as `pruning` says.
    RemoveUnusedColumnsResult applyColumnPruning(const ColumnPruning & pruning);

    static void buildPartitionPruningIndexes(
        Indexes & indexes,
        const std::shared_ptr<ActionsDAGWithInversionPushDown> & filter_dag_ptr,
        const MergeTreeData & data,
        const ContextPtr & query_context,
        const StorageMetadataPtr & metadata_snapshot,
        bool skip_partition_pruning_,
        bool require_ready_sets = false);

    MergeTreeSettingsPtr data_settings;
    MergeTreeReaderSettings reader_settings;

    RangesInDataPartsPtr prepared_parts;
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot;
    bool reads_projection_parts = false;

    Names all_column_names;

    const MergeTreeData & data;
    ExpressionActionsSettings actions_settings;

    const MergeTreeReadTask::BlockSizeParams block_size;

    SortDescription result_sort_description;

    size_t requested_num_streams;
    size_t output_streams_limit = 0;

    /// Used for aggregation optimization (see DB::QueryPlanOptimizations::tryAggregateEachPartitionIndependently).
    bool output_each_partition_through_separate_port = false;

    PartitionIdToMaxBlockPtr max_block_numbers_to_read;

    /// Pre-computed value, needed to trigger sets creating for PK
    mutable std::optional<Indexes> indexes;

    /// Names of the filter conditions `filter_actions_dag` was built from, as of the call that built it.
    UnorderedSetWithMemoryTracking<String> filter_actions_dag_conditions;

    /// Used for granule pruning in JOINs (enable_join_runtime_filters_index_analysis).
    /// Populated post-construction by addJoinRuntimeFilterIndexAnalysisOnDataRead during query-plan
    /// optimization, and carried over by copyJoinRuntimeFilterIndexAnalysisDescriptors whenever the step
    /// is rebuilt - a projection read, a clone, a parallel-replicas read - because a rebuilt step is not
    /// always optimized again afterwards. Not serialized: a replica that receives a plan packet attaches
    /// its own while optimizing it. A read that ends up without them reads its share unpruned, which is
    /// what still happens with `make_distributed_plan`, and is pinned by
    /// `05153_join_runtime_filters_index_analysis_modes`.
    VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> join_runtime_filters_for_index_analysis;

    /// Row policy / prewhere deferred to after FINAL, if needed
    FilterDAGInfoPtr deferred_row_level_filter;
    PrewhereInfoPtr deferred_prewhere_info;
    bool skip_partition_pruning = false;

    LoggerPtr log;
    UInt64 selected_parts = 0;
    UInt64 selected_rows = 0;
    UInt64 selected_marks = 0;

    /// When query has WHERE and LIMIT we cannot stop reading after reaching the limit,
    /// because we can read many rows that do not satisfy the condition.
    /// But we still use this estimation to get smaller task size for reading in order
    /// in case filter is not selective and to avoid reading too many rows in first task.
    UInt64 query_task_size_limit = 0;

    std::optional<VectorSearchParameters> vector_search_parameters;

    using PoolSettings = MergeTreeReadPoolBase::PoolSettings;

    Pipe read(
        RangesInDataParts parts_with_range,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        Names required_columns,
        ReadType read_type,
        size_t max_streams,
        size_t min_marks_for_concurrent_read,
        bool use_uncompressed_cache,
        size_t min_marks_per_task_at_read_end = 0);

    Pipe readFromPool(
        RangesInDataParts parts_with_range,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        Names required_columns,
        PoolSettings pool_settings);

    Pipe readFromPoolParallelReplicas(
        RangesInDataParts parts_with_range,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        Names required_columns,
        PoolSettings pool_settings);

    /// Sets `MergeTreeIndexBuildContext::evaluate_skip_indexes_per_task` for a pool of parallel replicas, if
    /// `parallel_replicas_evaluate_skip_indexes_per_task` allows it for this read, and returns whether it does.
    bool setEvaluateSkipIndexesPerTask(const MergeTreeIndexBuildContextPtr & index_build_context) const;

    Pipe readInOrder(
        RangesInDataParts parts_with_ranges,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        Names required_columns,
        PoolSettings pool_settings,
        ReadType read_type,
        UInt64 limit,
        /// Index of this split when reading in-order with parallel replicas; nullopt means
        /// a single pool reads the whole table (no splitting).
        std::optional<size_t> split_index = std::nullopt,
        /// If set, the rows of every part with a previous sorting key are sorted in this order of the current one.
        const InputOrderInfoPtr & order_for_parts_with_previous_sorting_key = nullptr);

    /// Whether the `FINAL` merges of this read can be followed by a virtual row (see `spreadMarkRangesAmongStreamsFinal`).
    bool canUseVirtualRowWithFinal() const;

    /// The columns of a virtual row: the leading primary key columns the conversions read.
    Block makeVirtualRowHeader() const;

    Pipe spreadMarkRanges(
        RangesInDataParts && parts_with_ranges,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        size_t num_streams,
        AnalysisResult & result,
        std::optional<ActionsDAG> & result_projection);

    Pipe groupStreamsByPartition(
        AnalysisResult & result,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        std::optional<ActionsDAG> & result_projection);


    Pipe readByLayers(
        const RangesInDataParts & parts_with_ranges,
        SplitPartsByRanges split_parts,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        const Names & column_names,
        const InputOrderInfoPtr & input_order_info);

    /// A pipe of `num_streams` `NullSource`s, used when there is nothing to read.
    Pipe createEmptyPipe(size_t num_streams) const;

    /// How many output ports this step must produce when there is nothing to read. Normally one, but
    /// when the parts are pre-split into primary-key layers by `optimizeJoinByShards`, the number of
    /// ports is a part of the plan: the JOIN above consumes exactly one port per layer and pairs the
    /// ports of its two sides positionally (see `QueryPipelineBuilder::joinPipelinesYShapedByShards`).
    size_t getNumStreamsWhenNothingToRead(const AnalysisResult & result) const;

    Pipe spreadMarkRangesAmongStreams(
        RangesInDataParts && parts_with_ranges,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        size_t num_streams,
        const Names & column_names);

    Pipe spreadMarkRangesAmongStreamsWithOrder(
        RangesInDataParts && parts_with_ranges,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        size_t num_streams,
        const Names & column_names,
        std::optional<ActionsDAG> & out_projection,
        const InputOrderInfoPtr & input_order_info);

    bool isRowPolicyDeferredAfterFinal() const;

    Pipe spreadMarkRangesAmongStreamsFinal(
        RangesInDataParts && parts,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        size_t num_streams,
        const Names & origin_column_names,
        const Names & column_names,
        std::optional<ActionsDAG> & out_projection);

    /// Reads non-intersecting primary-key ranges (each owned by a single deduplicated part) without a
    /// merge, applying only the filter the merge would have applied (drop negative-sign rows for
    /// `Collapsing`, `is_deleted` rows for `Replacing` with an is-deleted column; other engines need none).
    Pipe readNonIntersectingWithEngineFilter(
        RangesInDataParts && parts,
        const MergeTreeIndexBuildContextPtr & index_build_context,
        size_t num_streams,
        const Names & origin_column_names);

    ReadFromMergeTree::AnalysisResult & getAnalysisResultImpl() const;
    const ReadFromMergeTree::AnalysisResult & getAnalysisResult() const { return getAnalysisResultImpl(); }
    ReadFromMergeTree::AnalysisResult & getAnalysisResult() { return getAnalysisResultImpl(); }

    void logPredicateStatistics(const AnalysisResult & result) const;

    int getSortDirection() const;
    void updateSortDescription();

    bool supportsSkipIndexesOnDataRead() const;

    mutable AnalysisResultPtr analyzed_result_ptr;
    mutable AnalysisResultPtr analyzed_result_for_estimation_ptr;
    /// See `hasPartsWithPreviousSortingKey` and `getSortedPrefixSizeOfSortingKey`.
    mutable std::optional<bool> has_parts_with_previous_sorting_key;
    mutable std::optional<size_t> sorted_prefix_size_of_sorting_key;
    /// only compared with other steps, never dereferenced
    const ReadFromMergeTree * split_from = nullptr;
    VirtualFields shared_virtual_fields;
    IndexReadTasks index_read_tasks;

    bool is_parallel_reading_from_replicas;
    std::optional<MergeTreeAllRangesCallback> all_ranges_callback;
    std::optional<MergeTreeReadTaskCallback> read_task_callback;
    bool enable_vertical_final = false;
    bool allow_query_condition_cache = true;
    bool allow_top_k_prewhere_query_condition_cache = true;
    bool allow_spreading_small_read = true;
    bool no_rows_needed = false;

    std::shared_ptr<const PrewhereSizing> prewhere_sizing;

    LazyMaterializingRowsPtr lazy_materializing_rows;

    /// The rows the lazy read of the columns this read leaves out reads, and those columns. See `hasLazilyReadColumns`.
    LazyMaterializingRowsPtr lazy_read_rows;
    Names columns_read_lazily;

    ExpressionActionsPtr virtual_row_conversion;

    std::optional<size_t> number_of_current_replica;
    std::optional<size_t> replicas_count_for_parallel_reading;

    std::optional<TopKFilterInfo> top_k_filter_info;
    std::shared_ptr<HypotheticalProjection> hypothetical_projection;

    /// See enableSealGatedReading.
    struct SealGatedReading
    {
        /// Runtime filters covering a prefix of the primary key, in the key order.
        VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> pk_prefix_filters;
    };
    std::optional<SealGatedReading> seal_gated_reading;

    /// The refiner turning the runtime filter delivered by the seal into primary key pruning
    /// of every task cut. Created by initializePipeline once it is known that the chosen
    /// reading paths support gating, installed on their read pools, and fed by the
    /// SealGatedReadTransforms they build. Null means the read is not gated.
    std::shared_ptr<RuntimeFilterReadRangesRefiner> seal_gate_refiner;

    /// Taken from the analysis result by initializePipeline, see `AnalysisResult::query_condition_cache_read_ranges`.
    QueryConditionCacheReadRangesPtr query_condition_cache_read_ranges;

    ProjectionIndexReadDescription projection_index_read_desc;
    /// Number of tasks when this leaf read is distributed; each worker reads the lanes described by its
    /// per-read bucket parameter.
    size_t distributed_read_bucket_count = 0;
    /// Per-read task-parameter key for this read's bucket marks (see getDistributedReadParamName).
    String distributed_read_param_name;
    /// Initiator side: every virtual bucket across all tasks; `serializeDistributedReadBuckets` groups
    /// `distributed_read_lanes_per_task` of them into each task's bucket parameter. Empty on a worker.
    VectorWithMemoryTracking<DistributedReadBucket> distributed_read_buckets;
    size_t distributed_read_lanes_per_task = 1;
    /// Worker side: the virtual buckets (lanes) of this worker's task, filled from its bucket
    /// parameter. A FINAL worker builds one merge/non-merge pipe per lane and unites them.
    VectorWithMemoryTracking<DistributedReadBucket> distributed_read_task_buckets;

    /// Worker side: fills `distributed_read_task_buckets` from this read's bucket parameter.
    void readDistributedReadTaskBuckets(const BuildQueryPipelineSettings & settings);
    /// Worker side, before the index analysis: pins `prepared_parts` to the marks of this task's bucket,
    /// so the analysis covers only this task's share of the table. A read with sampling, from a table with
    /// `max_concurrent_queries` admission, or with FINAL and `max_partitions_to_read`, is not pinned.
    /// Returns whether it pinned them.
    bool pinPartsToReceivedMarks();
    /// Worker side: whether its own index analysis can prune the received marks further than the
    /// coordinator's analysis did.
    bool workerIndexAnalysisCanPruneReceivedMarks() const;
    /// Worker side: the received marks are already the result of the index analysis the worker would run,
    /// because the coordinator ran the same analysis to select them. The worker does not repeat it.
    bool index_analysis_done_by_coordinator = false;
};

}
