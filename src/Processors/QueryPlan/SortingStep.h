#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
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
        size_t min_bytes_in_block_before_external_sort = 0;

        size_t max_external_merge_fan_in = 64;
        size_t min_free_disk_space = 0;
        size_t max_block_bytes = 0;
        size_t read_in_order_use_buffering = 0;
        size_t read_in_order_max_bytes_to_prefetch = 0;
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
        const SortDescription & description_,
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
        const SortDescription & prefix_description_,
        const SortDescription & result_description_,
        const Settings & settings_,
        UInt64 limit_);

    /// MergingSorted
    SortingStep(
        const SharedHeader & input_header,
        const SortDescription & sort_description_,
        const Settings & settings_,
        UInt64 limit_ = 0,
        bool always_read_till_end_ = false);

    [[nodiscard]] String getName() const override { return "Sorting"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] UInt64 getLimit() const { return limit; }
    [[nodiscard]] UInt64 getLimitWithTies() const { return limit_with_ties; }
    /// Add limit or change it to lower value.
    void updateLimit(size_t limit_);
    /// the step above needs only the first rows and the rows equal to the last of them
    void setLimitWithTies(UInt64 limit_with_ties_);

    [[nodiscard]] SortDescription getSortDescription() const override;
    [[nodiscard]] const PositionalSortDescription & getPositionalSortDescription() const { return result_description.columns; }

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;

    [[nodiscard]] bool canRemoveUnusedColumns() const override { return type == Type::Full; }
    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] bool hasPartitions() const { return !partition_by_description.columns.empty(); }
    [[nodiscard]] SortDescription getPartitionByDescription() const;
    void setPartitionByDescription(const SortDescription & partition_by_description_);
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

    [[nodiscard]] bool hasLimitByHint() const { return !limit_by_columns.empty(); }

    void convertToFinishSorting(const SortDescription & prefix_description_, bool use_buffering_, bool apply_virtual_row_conversions_);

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

    /// `LIMIT group_length BY columns LIMIT limit` above the sort, which has no limit of its own.
    struct TopKLimitBy
    {
        TopKThresholdTrackerPtr threshold_tracker;
        Names columns;
        UInt64 group_length;
        UInt64 limit;
    };

    /// Sorts the main streams, or only the totals stream if `sort_totals` is set.
    static void fullSortStreams(
        QueryPipelineBuilder & pipeline,
        const Settings & sort_settings,
        const PositionalSortDescription & result_sort_desc,
        UInt64 limit_,
        bool skip_partial_sort = false,
        TopKThresholdTrackerPtr threshold_tracker = nullptr,
        bool sort_totals = false,
        bool with_ties = false,
        const TopKLimitBy * top_k_limit_by = nullptr);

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
    [[nodiscard]] bool hasTopKThresholdTracker() const { return threshold_tracker != nullptr || top_k_limit_by.has_value(); }

    /// Publishes to the tracker the first sort column value of the last row that the `LIMIT` returns.
    void setTopKLimitBy(TopKLimitBy top_k_limit_by_) { top_k_limit_by = std::move(top_k_limit_by_); }

    /// The input streams, in their order, are consecutive ranges of one data part, so their concatenation is sorted.
    /// See `useConcatForReadInOrderOfSinglePart`.
    void setInputStreamsAreConsecutiveRanges(bool value) { input_streams_are_consecutive_ranges = value; }

    void updateLimitByHint(
        const Names & limit_by_columns_,
        UInt64 limit_by_length_,
        UInt64 limit_by_offset_,
        UInt64 limit_by_outer_limit_,
        bool limit_by_always_read_till_end_);

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    void describePipeline(FormatSettings & settings) const override;

private:
    /// only a plain full sort without a limit of its own keeps ties
    [[nodiscard]] bool usesLimitWithTies() const
    {
        return type == Type::Full && limit == 0 && limit_with_ties != 0 && !hasPartitions() && limit_by_columns.empty();
    }

    /// Positions of the columns that the sort reads.
    [[nodiscard]] UnorderedSetWithMemoryTracking<size_t> getReadPositions() const;

    void scatterByPartitionIfNeeded(QueryPipelineBuilder& pipeline);
    void updateOutputHeader() override;

    /// Adds a per-stream `LimitByTransform` before sorted streams are merged into one.
    /// This reduces rows processed by the final merge and later pipeline steps.
    /// It is applied only when `LIMIT BY` keys are a prefix of `result_description`.
    void addPerStreamLimitByIfNeeded(QueryPipelineBuilder & pipeline);

    static void mergeSorting(
        QueryPipelineBuilder & pipeline,
        const Settings & sort_settings,
        const PositionalSortDescription & result_sort_desc,
        UInt64 limit_, TopKThresholdTrackerPtr threshold_tracker, bool sort_totals, bool with_ties);

    void mergingSorted(
        QueryPipelineBuilder & pipeline,
        const PositionalSortDescription & result_sort_desc,
        UInt64 limit_,
        UInt64 read_ahead_limit);
    void finishSorting(
        QueryPipelineBuilder & pipeline,
        const PositionalSortDescription & input_sort_desc,
        const PositionalSortDescription & result_sort_desc,
        UInt64 limit_);
    void fullSort(
        QueryPipelineBuilder & pipeline,
        const PositionalSortDescription & result_sort_desc,
        UInt64 limit_,
        QueryPipelineProcessorsCollector & collector,
        bool skip_partial_sort = false);

    /// A sort description with positions in the input header. The sort does not use `WITH FILL`, which `FillingStep` does,
    /// but `EXPLAIN` and the serialized plan have it.
    struct Description
    {
        struct Fill
        {
            String alias;
            FillColumnDescription description;
        };

        PositionalSortDescription columns;
        /// Indexes in `columns` of the columns with `WITH FILL`.
        MapWithMemoryTracking<size_t, Fill> fills;

        Description() = default;
        Description(const SortDescription & description, const Block & header);

        [[nodiscard]] SortDescription getNamed(const Block & header) const;
    };

    [[nodiscard]] const Block & getHeader() const { return *input_headers.front(); }

    Type type;

    Description prefix_description;
    Description result_description;
    Description partition_by_description;
    /// When > 0, `scatterByPartitionIfNeeded` scatters into exactly this many partitions (instead of the
    /// pipeline's thread count), so both sides of a hash-sharded merge join get the same shard count.
    size_t scatter_partitions = 0;
    bool skip_scatter_by_partition = false;

    /// See `findQueryForParallelReplicas`
    bool is_sorting_for_merge_join = false;

    /// See `isWindowSorting`. It only tells the optimizer what the sort is for, but it is serialized: a worker
    /// optimizes its deserialized fragment again and must restrict reading in order the same way.
    bool is_window_sorting = false;

    /// A distributed plan can split a top-N sort in two stages: each node keeps its local
    /// top `limit` rows, and a limit above keeps the global top `limit` of the merged result.
    /// This flag marks the first stage. It only tells the optimizer what the sort is for (like
    /// `is_sorting_for_merge_join`); the executed sort is the same, so it is not serialized.
    bool is_partial_top_n = false;

    UInt64 limit;
    UInt64 limit_with_ties = 0;
    bool always_read_till_end = false;
    bool use_buffering = false;
    bool apply_virtual_row_conversions = false;

    TopKThresholdTrackerPtr threshold_tracker;
    std::optional<TopKLimitBy> top_k_limit_by;

    /// Not copied by `clone` and not serialized: without it the sorting merges the streams.
    bool input_streams_are_consecutive_ranges = false;

    Settings sort_settings;

    /// See `pushLimitByIntoSort`. Empty means no hint.
    /// Positions in the input header.
    ColumnNumbers limit_by_columns;
    UInt64 limit_by_group_length = 0;
    UInt64 limit_by_group_offset = 0;
    UInt64 limit_by_outer_limit = 0;
    bool limit_by_always_read_till_end = false;

    Processors scatter_stage;
    Processors sorting_stage;
    Processors merge_streams;
    Processors finalizing;

};

}
