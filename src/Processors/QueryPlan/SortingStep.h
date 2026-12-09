#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/Transforms/ChunkCoalescer.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/TopKThresholdTracker.h>
#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <QueryPipeline/SizeLimits.h>
#include <Interpreters/TemporaryDataOnDisk.h>

namespace DB
{

class QueryPipelineProcessorsCollector;

/// Sort data stream
class SortingStep : public ITransformingStep
{
public:

    enum class SortingStage : uint8_t
    {
        Scatter = 0,
        Sort = 1,
        MergeStreams = 2,
        FinishSort = 3,
        /// The sort of every input stream before the scatter of a sorting partitioned for a `LIMIT BY`.
        SortBeforeScatter = 4,
    };

    enum class Type : uint8_t
    {
        /// Performs a complete sorting operation and returns a single fully ordered data stream
        Full,

        /// Completes the sorting process for partially sorted data.
        FinishSorting,

        /// Applies FinishSorting for partitioned partially sorted data.
        /// The sorting is applied within each partition separately without merging them.
        PartitionedFinishSorting,

        /// Merges multiple sorted streams into a single sorted output.
        MergingSorted,
    };

    struct Settings
    {
        size_t max_block_size;
        SizeLimits size_limits;
        size_t max_bytes_before_remerge = 0;
        float remerge_lowered_memory_bytes_ratio = 0;

        double max_bytes_ratio_before_external_sort = 0.;
        size_t max_bytes_in_block_before_external_sort = 0;
        size_t max_bytes_in_query_before_external_sort = 0;

        size_t max_external_merge_fan_in = 64;
        size_t min_free_disk_space = 0;
        size_t max_block_bytes = 0;
        size_t read_in_order_use_buffering = 0;
        bool read_in_order_use_virtual_row_per_block = false;
        size_t temporary_files_buffer_size = 0;
        String temporary_files_codec = {};

        explicit Settings(const DB::Settings & settings);
        explicit Settings(size_t max_block_size_);
        explicit Settings(const QueryPlanSerializationSettings & settings);

        void updatePlanSettings(QueryPlanSerializationSettings & settings, UInt64 version) const;

        bool operator==(const Settings & other) const = default;
    };

    /// Full
    SortingStep(
        const SharedHeader & input_header,
        SortDescription description_,
        UInt64 limit_,
        const Settings & settings_,
        bool is_sorting_for_merge_join_ = false);

    /// Full with partitioning
    SortingStep(
        const SharedHeader & input_header,
        const SortDescription & description_,
        const SortDescription & partition_by_description_,
        UInt64 limit_,
        const Settings & settings_);

    /// FinishSorting
    SortingStep(
        const SharedHeader & input_header,
        SortDescription prefix_description_,
        SortDescription result_description_,
        const Settings & settings_,
        UInt64 limit_);

    /// MergingSorted
    SortingStep(
        const SharedHeader & input_header,
        SortDescription sort_description_,
        const Settings & settings_,
        UInt64 limit_ = 0,
        bool always_read_till_end_ = false);

    [[nodiscard]] String getName() const override { return "Sorting"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] UInt64 getLimit() const { return limit; }
    /// Add limit or change it to lower value.
    void updateLimit(size_t limit_);

    [[nodiscard]] const SortDescription & getSortDescription() const override { return result_description; }

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;

    [[nodiscard]] bool hasPartitions() const { return !partition_by_description.empty(); }
    [[nodiscard]] const SortDescription & getPartitionByDescription() const { return partition_by_description; }
    [[nodiscard]] Names getPartitionByColumnNames() const;

    [[nodiscard]] size_t getScatterPartitions() const { return scatter_partitions; }

    /// Do not reshuffle the input by the hash of the partition columns before sorting: the input streams
    /// already carry disjoint sets of the partition key values, so sorting each stream independently is
    /// enough to keep every partition contiguous and sorted.
    void skipScatterByPartition() { skip_scatter_by_partition = true; }

    [[nodiscard]] bool isSortingForMergeJoin() const { return is_sorting_for_merge_join; }

    /// The sorting before a `WindowStep`. `partition_by_description` does not tell it: the planners leave it empty
    /// for a window without `PARTITION BY` and for keys that cannot be hash-scattered.
    [[nodiscard]] bool isWindowSorting() const { return is_window_sorting; }
    void setWindowSorting() { is_window_sorting = true; }

    [[nodiscard]] bool isPartialTopN() const { return is_partial_top_n; }
    void setPartialTopN() { is_partial_top_n = true; }

    /// Switch a sort below an ordered `LIMIT BY` to sort every input stream, scatter the sorted rows by the
    /// hash of the `LIMIT BY` columns `partition_by_description_`, and merge every partition separately,
    /// producing one sorted stream per partition without a final merge (see `fullSort`). The `LIMIT BY` above
    /// limits every partition on its own, and a `MergingSorted` step merges the partitions afterwards (see
    /// `partitionSortingForLimitBy`). `group_limit_end` is the number of first rows of every group that the
    /// `LIMIT BY` reads, its offset plus its limit.
    ///
    /// A sort that finishes the order of an input read in order becomes a full sort, whose streams need no
    /// sort before the scatter. Every partition merges its sorted pieces with the merge of a full sort, which
    /// consumes all of its input: a merge that pulls from its inputs selectively would deadlock against a
    /// scatter that must push to all its outputs (see `transformPipeline`). The per-stream `LIMIT BY` hint (see
    /// `pushLimitByIntoSort`) limits the sorted streams before the scatter, and not the partitions, which the
    /// `LIMIT BY` above limits exactly. The caller guarantees a full sort or a sort that finishes the order,
    /// without partitions and without a limit, a reading below that adds no virtual rows, and a nonzero
    /// `group_limit_end`.
    void convertToPartitionedSortForLimitBy(SortDescription partition_by_description_, UInt64 group_limit_end);

    /// The sorting below an ordered `LIMIT BY`, scattered by the `LIMIT BY` columns.
    [[nodiscard]] bool isPartitionedForLimitBy() const { return limit_by_group_limit_end != 0; }

    [[nodiscard]] bool hasLimitByHint() const { return !limit_by_columns.empty(); }

    void convertToFinishSorting(SortDescription prefix_description, bool use_buffering_, bool apply_virtual_row_conversions_);

    void enableBuffering() { use_buffering = true; }
    [[nodiscard]] bool getUseBuffering() const { return use_buffering; }

    [[nodiscard]] Type getType() const { return type; }
    [[nodiscard]] const Settings & getSettings() const { return sort_settings; }

    void convertToPartitionedFinishSorting() { type = Type::PartitionedFinishSorting; }

    /// Switch to a full sort that scatters the input by the hash of the sort key into exactly
    /// `partitions` independent partitions and sorts each partition separately, producing one sorted
    /// stream per partition (no final merge). Unlike the partition-by-window-frame scatter, the partition
    /// count is fixed (not the pipeline's thread count), so both sides of a join scatter into the same
    /// number of shards regardless of how many streams each side reads. Used by
    /// `parallel_full_sorting_merge` to feed a hash-sharded merge join.
    void convertToScatteredFullSort(size_t partitions)
    {
        partition_by_description = result_description;
        type = Type::Full;
        scatter_partitions = partitions;
    }

    /// Sorts the main streams, or only the totals stream if `sort_totals` is set.
    static void fullSortStreams(
        QueryPipelineBuilder & pipeline,
        const Settings & sort_settings,
        const SortDescription & result_sort_desc,
        UInt64 limit_,
        bool skip_partial_sort = false,
        TopKThresholdTrackerPtr threshold_tracker = nullptr,
        bool sort_totals = false);

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    /// `scatter_partitions != 0` means a fixed-shard-count scatter (`convertToScatteredFullSort`, used by
    /// `parallel_full_sorting_merge`); `scatter_partitions` is not on the wire, so such a sort must stay
    /// unserializable rather than have a worker silently rebuild it as an ordinary partitioned sort.
    [[nodiscard]] bool isSerializable() const override
    {
        return (type == Type::Full || type == Type::FinishSorting) && scatter_partitions == 0;
    }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }
    void setTopKThresholdTracker(TopKThresholdTrackerPtr threshold_tracker_) { threshold_tracker = threshold_tracker_; }
    [[nodiscard]] bool hasTopKThresholdTracker() const { return threshold_tracker != nullptr; }

    void updateLimitByHint(
        Names limit_by_columns_,
        UInt64 limit_by_length_,
        UInt64 limit_by_offset_,
        UInt64 limit_by_outer_limit_,
        bool limit_by_always_read_till_end_);

    /// True when `transformPipeline` will attach the per-stream `LIMIT BY` pre-filter for the
    /// order this step currently has. A `FinishSorting` that still has to sort a suffix skips the
    /// pre-filter, because applying `LIMIT BY` before the final order is known could drop the
    /// wrong rows. See `addPerStreamLimitByIfNeeded` and `transformPipeline`.
    [[nodiscard]] bool willAddPerStreamLimitBy() const
    {
        if (limit_by_columns.empty())
            return false;
        if (type == Type::FinishSorting)
            return prefix_description.size() >= result_description.size();
        return true;
    }

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    void describePipeline(FormatSettings & settings) const override;

private:
    /// The number of partitions that `scatterByPartitionIfNeeded` scatters the input streams into, or 0 when
    /// it does not scatter them.
    [[nodiscard]] size_t numScatterPartitions(const QueryPipelineBuilder & pipeline) const;
    /// `limit_by_coalesce` is how the scatter of a sorting partitioned for a `LIMIT BY` holds back the rows
    /// that it keeps (see `ChunkCoalescer`).
    void scatterByPartitionIfNeeded(QueryPipelineBuilder& pipeline, ChunkCoalescer::Target limit_by_coalesce = {});
    void updateOutputHeader() override;

    /// Where a sorting partitioned for a `LIMIT BY` drops rows with a `RecentKeysFilter` when it scatters its
    /// streams (see `fullSort`). The pipeline and `EXPLAIN` both take it from `recentKeysFilters`, so they
    /// agree.
    struct RecentKeysFilters
    {
        /// Before the sort of every stream, comparing the rows of a key by the order inside the groups: the
        /// streams do not come in the whole sort order, and the filter supports the keys and that order.
        bool before_sort = false;
        /// In the scatter, counting the first rows of every key on its sorted stream, unless the per-stream
        /// `LIMIT BY` hint keeps only these rows already.
        bool in_scatter = false;
    };
    [[nodiscard]] RecentKeysFilters recentKeysFilters() const;

    /// Whether a sorting partitioned for a `LIMIT BY` sorts its input streams before the scatter, because
    /// they do not come in the whole sort order (see `limit_by_input_order`).
    [[nodiscard]] bool sortsStreamsBeforeScatter() const { return limit_by_input_order.size() < result_description.size(); }

    /// Adds the recent-keys filter in front of the sort of every input stream of a sorting partitioned for a
    /// `LIMIT BY`, which holds back the rows that it keeps until they reach `coalesce`. The caller guarantees
    /// `recentKeysFilters().before_sort`.
    void addRecentKeysFilterBeforeSort(QueryPipelineBuilder & pipeline, ChunkCoalescer::Target coalesce) const;

    /// Adds a per-stream `LimitByTransform` before sorted streams are merged into one.
    /// This reduces rows processed by the final merge and later pipeline steps.
    /// It is applied only when `LIMIT BY` keys are a prefix of `stream_sort_desc`.
    void addPerStreamLimitByIfNeeded(QueryPipelineBuilder & pipeline, const SortDescription & stream_sort_desc);

    /// Adds the transform of the per-stream `LIMIT BY` hint, which keeps the first rows of every group on
    /// every stream. The caller guarantees that the streams are sorted by `sort_prefix`, which holds the
    /// `LIMIT BY` columns.
    void addPerStreamLimitBy(QueryPipelineBuilder & pipeline, const SortDescription & sort_prefix);

    static void mergeSorting(
        QueryPipelineBuilder & pipeline,
        const Settings & sort_settings,
        const SortDescription & result_sort_desc,
        UInt64 limit_, TopKThresholdTrackerPtr threshold_tracker, bool sort_totals);

    void mergingSorted(
        QueryPipelineBuilder & pipeline,
        const SortDescription & result_sort_desc,
        UInt64 limit_,
        UInt64 read_ahead_limit);
    void finishSorting(
        QueryPipelineBuilder & pipeline,
        const SortDescription & input_sort_desc,
        const SortDescription & result_sort_desc,
        UInt64 limit_);
    void fullSort(
        QueryPipelineBuilder & pipeline,
        const SortDescription & result_sort_desc,
        UInt64 limit_,
        QueryPipelineProcessorsCollector & collector,
        const BuildQueryPipelineSettings & build_settings,
        bool skip_partial_sort = false);

    Type type;

    SortDescription prefix_description;
    const SortDescription result_description;

    SortDescription partition_by_description;
    /// When > 0, `scatterByPartitionIfNeeded` scatters into exactly this many partitions (instead of the
    /// pipeline's thread count), so both sides of a hash-sharded merge join get the same shard count.
    size_t scatter_partitions = 0;
    bool skip_scatter_by_partition = false;

    /// See `findQueryForParallelReplicas`
    bool is_sorting_for_merge_join = false;

    /// See `isWindowSorting`. It only tells the optimizer what the sort is for, but it is serialized: a worker
    /// optimizes its deserialized fragment again and must restrict reading in order the same way.
    bool is_window_sorting = false;

    /// The rows of every group that the `LIMIT BY` above reads, when the sorting is partitioned for it, and 0
    /// otherwise (see `convertToPartitionedSortForLimitBy`). The optimization that sets it does not run while
    /// a distributed plan is built, so it is not serialized.
    UInt64 limit_by_group_limit_end = 0;
    /// The order in which every input stream arrives, when the sorting is partitioned for the `LIMIT BY`
    /// above and only finished the order of a read in order: the prefix of the sort order that the read
    /// gives, and empty for a full sort. Streams in the whole sort order need no sort before the scatter, and
    /// streams in a shorter prefix only sort the rows that tie on it (see `fullSort`). Not serialized, as
    /// `limit_by_group_limit_end`.
    SortDescription limit_by_input_order;

    /// A distributed plan can split a top-N sort in two stages: each node keeps its local
    /// top `limit` rows, and a limit above keeps the global top `limit` of the merged result.
    /// This flag marks the first stage. It only tells the optimizer what the sort is for (like
    /// `is_sorting_for_merge_join`); the executed sort is the same, so it is not serialized.
    bool is_partial_top_n = false;

    UInt64 limit;
    bool always_read_till_end = false;
    bool use_buffering = false;
    bool apply_virtual_row_conversions = false;

    TopKThresholdTrackerPtr threshold_tracker;

    Settings sort_settings;

    /// See `pushLimitByIntoSort`. Empty means no hint.
    Names limit_by_columns;
    UInt64 limit_by_group_length = 0;
    UInt64 limit_by_group_offset = 0;
    UInt64 limit_by_outer_limit = 0;
    bool limit_by_always_read_till_end = false;

    Processors sort_before_scatter_stage;
    Processors scatter_stage;
    Processors sorting_stage;
    Processors merge_streams;
    Processors finalizing;

};

}
