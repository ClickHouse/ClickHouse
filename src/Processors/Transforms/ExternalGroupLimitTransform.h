#pragma once

#include <Core/Names.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/IProcessor.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/Transforms/DistinctSetMemoryTracker.h>
#include <Processors/Transforms/GroupLimitSpillLayout.h>
#include <Processors/Transforms/SeenGroupExtractor.h>
#include <Processors/Transforms/SortingTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/RemoteStreamBoundedness.h>
#include <QueryPipeline/SizeLimits.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>

#include <optional>
#include <variant>

namespace DB
{

class AdaptiveDistinctKeyCounter;
class BufferingToFileSink;

/// Parameters of a group limit: rows with equal keys form a group, and each group keeps the rows whose
/// arrival rank falls into a window: `[m, m + n)` for `LIMIT n OFFSET m BY keys`, `[0, 1)` for `DISTINCT`.
struct GroupLimitParams
{
    /// Key column names. `DISTINCT` treats an empty list as every column.
    Names key_columns;
    UInt64 group_offset = 0;
    /// Exclusive end of the kept window: the offset plus the length, saturated at the maximum `UInt64`.
    UInt64 group_limit_end = 1;
    /// Stops reading once this many result rows are produced; zero disables it.
    UInt64 limit_hint = 0;
    /// Limits on the in-memory state, and on result rows once spilled (`max_rows_in_distinct`,
    /// `max_bytes_in_distinct`).
    SizeLimits size_limits{};
    /// The number of transforms that split the groups of the operator between them, one per disjoint input
    /// stream. Each transform holds about `1 / num_streams` of the state, so it applies that share of the
    /// spill floor.
    size_t num_streams = 1;
    /// The reports of the streams on the data path of the input that other servers send: spilling starts only
    /// after each of them has reported that its stream ends.
    RemoteStreamsBoundedness remote_streams{};
};

/// The hash-based group limit (`DISTINCT` or `LIMIT BY`) that spills to disk. `Traits` supplies the in-memory
/// filter of the operator, the processor names shown to users, the operator name used in log messages, and
/// the operator's profile events.
///
/// The transform streams the rows of each group's window until tracked query memory exceeds its spill
/// threshold, projected growth and spill workspace exceed the remaining threshold budget, or the memory
/// scheduler requests a spill (see `spill`). The threshold triggers no spill while the state of the operator
/// stays below a run's worth of bytes (see `isBelowSpillFloor`), and nothing starts a spill before every
/// stream that another server sends has reported that it ends (see `GroupLimitParams::remote_streams`). The
/// spill runs compare the keys that its filter retains, or their 128-bit fingerprints where the filter has no
/// key to sort: the `hashed` set of `DISTINCT` keeps only the fingerprint, and `LIMIT BY` keeps one for a key
/// without a reliable order (see `LimitByGroupFilter`).
///
/// At the first spill, the filter's groups become sorted seen runs carrying the number of input rows seen per
/// group. Extraction prepares one run at a time with a soft byte target and waits for its file to finish.
/// The extractor owns the retained grouping state and releases it as extraction finishes. A filter that
/// retains fingerprints can release its hash table before extracting them. Further input becomes sorted
/// runs that keep at most the window end of rows per group, and output waits until all input is consumed.
/// `GroupLimitSpillLayout` owns the column conversions.
///
/// Before merging, a conservative reader and output-workspace estimate determines how much of the
/// tail can stay in memory. Whole chunks are spilled in arrival order until the remaining suffix fits
/// the estimate or no tail remains.
/// `ExternalMergeSource` merges the run files and the in-memory tail, reading at most
/// `max_external_merge_fan_in_` files at once. Above that limit, intermediate merges first combine files of one kind
/// into a file of that kind: seen runs keep all their rows, and input runs keep the first
/// `group_limit_end` rows of each group, because a later row cannot fall into the window. The final merge,
/// `GroupLimitSortedTransform`, orders the rows by key and then by the seen count descending, placing seen rows
/// first in each group so that their counts start the rank of the group.
///
/// When input order must be preserved, `MergeSortingTransform` sorts the merged rows back into it and can
/// itself spill. It sorts by the columns of the input order when the caller provides them, the spilled rows
/// carry them and they have no collation, and otherwise by arrival numbers that `GroupLimitSpillLayout`
/// attaches to spilled rows. The merges take the files in no particular order, so they rank the input rows
/// of a group by the same order, which keeps the earliest rows. Rows that tie on the sort columns can then
/// come out in a different order than in memory, which the sort order allows. Without the order requirement,
/// a group keeps any rows of its window, and rows follow the spill comparison order, which is fingerprint
/// order for the keys that the spill compares by fingerprint.
/// Scheduler requests write their runs synchronously and release their memory before returning.
template <typename Traits>
class ExternalGroupLimitTransform final : public IProcessor
{
    using Filter = typename Traits::Filter;

public:
    /// `max_bytes_before_external_` is the spill threshold of query memory; zero leaves spilling to the
    /// memory scheduler's requests. A non-null `shared_filter_bytes_` reports memory snapshots to
    /// `DistinctLimitsCheckingTransform`, which enforces the limits across all streams of a parallel
    /// `DISTINCT`. In that mode, `params_.size_limits` must be unlimited. A non-null `estimated_keys_` sums
    /// the distinct keys of the transforms sharing it, which hold disjoint keys (exact while hashing,
    /// estimated after a spill), and holds the row limit of `key_limits_` against that sum. Only `DISTINCT`
    /// passes it: its window `[0, 1)` keeps one result row per key. A non-empty `input_sort_description_` is
    /// the order of the input rows. With `preserve_input_order_`, a spill sorts its rows back by it when they
    /// carry its columns and it has no collation, and by arrival numbers otherwise. `max_external_merge_fan_in_`
    /// bounds the files that a merge of the spilled runs reads at once; zero leaves it unbounded.
    ExternalGroupLimitTransform(
        SharedHeader header_,
        const GroupLimitParams & params_,
        size_t max_bytes_before_external_,
        TemporaryDataOnDiskScopePtr tmp_data_,
        size_t min_free_disk_space_,
        size_t max_external_merge_fan_in_,
        size_t max_block_size_rows_,
        size_t preferred_block_bytes_,
        bool preserve_input_order_,
        DistinctSetMemoryTracker::SharedCounter shared_filter_bytes_ = nullptr,
        const SizeLimits & key_limits_ = {},
        DistinctSetMemoryTracker::SharedCounter estimated_keys_ = nullptr,
        SortDescription input_sort_description_ = {});

    ~ExternalGroupLimitTransform() override;

    [[nodiscard]] String getName() const override { return String(Traits::transform_name); }

    Status prepare() override;
    void work() override;
    void updatePipeline(PipelineUpdate & update) override;

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_at_least.swap(counter); }

    std::span<ISpillable * const> getSpillables() override { return {&spillable_ptr, 1}; }
    [[nodiscard]] ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);
    [[nodiscard]] const TemporaryDataOnDiskScope * getSpillScope() const { return tmp_data.get(); }

private:
    SpillableAdapter<ExternalGroupLimitTransform> spillable{*this};
    ISpillable * const spillable_ptr = &spillable;

    struct Hashing
    {
        Hashing(const Block & header, const GroupLimitParams & limit_params, const IProcessor & owner)
            : filter(Traits::createFilter(header, limit_params, owner))
        {
        }

        /// Memory charged to the global `max_bytes_in_distinct` check. A filter without groups counts as empty,
        /// like in a serial `DISTINCT` that checks limits only after inserting keys: otherwise the
        /// preallocated hash table of a transform that spills before hashing would exceed tiny limits.
        [[nodiscard]] size_t getRetainedFilterBytes() const { return filter.getTotalRowCount() ? filter.getTotalByteCount() : 0; }

        Filter filter;
        /// EOF is observed in `prepare`, but releasing the filter belongs to `work`.
        bool input_finished = false;
    };

    struct ExtractingSeenGroups
    {
        std::unique_ptr<SeenGroupExtractor> extractor;
    };

    /// Exhausting the merger and handing off its last chunk completes the producer, not the file.
    struct RunWriteProgress
    {
        std::unique_ptr<MergeSorter> merger;
        Chunk chunk;
        size_t max_block_bytes = 0;
    };

    struct PreparedRun
    {
        RunWriteProgress progress;
        std::shared_ptr<BufferingToFileSink> sink;
    };

    /// A run whose writer is connected: `output` carries the blocks of the run to the writer, which finishes
    /// `completion` once it has finished the file.
    struct WritingRun
    {
        RunWriteProgress progress;
        OutputPort & output;
        InputPort & completion;
        std::shared_ptr<BufferingToFileSink> sink;
    };

    struct ConnectingSeenRun
    {
        PreparedRun run;
        std::unique_ptr<SeenGroupExtractor> extractor;
    };

    struct WritingSeenRun
    {
        WritingRun run;
        std::unique_ptr<SeenGroupExtractor> extractor;
    };

    struct SortingUnit
    {
        Chunks chunks;
        size_t rows = 0;
        size_t allocated_bytes = 0;
    };

    struct CollectingInput
    {
        SortingUnit pending;
        Chunks sorted_chunks;
        size_t sorted_bytes = 0;
        size_t sorted_rows = 0;
    };

    struct ConnectingInputRun
    {
        PreparedRun run;
    };

    struct WritingInputRun
    {
        WritingRun run;
    };

    struct PreparingTail
    {
        CollectingInput collecting;
    };

    struct ConnectingTailRun
    {
        PreparedRun run;
        CollectingInput remaining;
    };

    struct WritingTailRun
    {
        WritingRun run;
        CollectingInput remaining;
    };

    struct ConnectingMerge
    {
        Pipe pipe;
    };

    struct Merging
    {
        InputPort & input;
        Chunk chunk;
    };

    struct Finishing
    {
    };

    /// Connection states hand processors prepared by `work` to `updatePipeline`. Each writing state waits for
    /// its file to be finished, hands it to the runs of its kind in `updatePipeline`, and determines its own
    /// continuation.
    using State = std::variant<
        Hashing,
        ExtractingSeenGroups,
        ConnectingSeenRun,
        WritingSeenRun,
        CollectingInput,
        ConnectingInputRun,
        WritingInputRun,
        PreparingTail,
        ConnectingTailRun,
        WritingTailRun,
        ConnectingMerge,
        Merging,
        Finishing>;

    Status prepareInput();
    CollectingInput * getCollectingInput();
    [[nodiscard]] const CollectingInput * getCollectingInput() const;
    Status prepareCollectingInput(CollectingInput & collecting);
    Status prepareRunWrite(WritingRun & run);
    Status prepareMergedOutput(Merging & merging);
    Status prepareFinish();
    Status finish();

    void consumeHashing(Hashing & hashing);
    void startSpilling(Hashing & hashing);
    void extractSeenRun(ExtractingSeenGroups & extracting);
    void collectInput(CollectingInput & collecting);
    void flushSortingUnit(CollectingInput & collecting);
    [[nodiscard]] bool canAppendToSortingUnit(const SortingUnit & unit, size_t rows, size_t bytes) const;
    [[nodiscard]] bool canStartCoalescing(size_t rows, size_t bytes) const;
    [[nodiscard]] bool fitsSortingBudget(size_t rows, size_t column_bytes, size_t additional_input_bytes = 0) const;
    [[nodiscard]] size_t maxRowsInSortingUnit() const;
    void readRun(RunWriteProgress & progress);
    void prepareTail(PreparingTail & tail);
    [[nodiscard]] size_t estimateRunWriteMemory(size_t rows, size_t allocated_bytes) const;
    /// Estimates the reader of a temporary file that is still to be written, whose blocks hold `block_rows`
    /// rows.
    [[nodiscard]] size_t estimateNewFileReadMemory(size_t block_rows) const;
    [[nodiscard]] size_t maxRowsInIntermediateMergeBlock() const;
    /// Returns the temporary-file memory of merging `num_files` files whose reader estimates sum to
    /// `files_read_memory`, the largest being `max_read_memory` (see `ExternalMergeSource::estimateFileMemory`). The
    /// output blocks of an intermediate merge are no larger than those of the final merge, which the caller budgets.
    [[nodiscard]] size_t estimateMergeFileMemory(size_t num_files, size_t files_read_memory, size_t max_read_memory) const;
    [[nodiscard]] size_t selectTailSpillPrefix(const CollectingInput & collecting) const;
    void consumeMerged(Merging & merging);
    /// Counts result rows toward the hint, the size limits, and `rows_before_limit_at_least`.
    void addResultRows(size_t rows);
    void countKeys(const Chunk & chunk, const Block & header);
    void checkEstimatedKeys(UInt64 own_keys);

    PreparedRun prepareRun(
        SharedHeader header, Chunks chunks, size_t bytes, const SortDescription & description, MergeSorter::Mode mode);
    /// Takes the run files and merges them with the in-memory `tail`, restoring the input order when it must be
    /// preserved.
    Pipe createMergePipe(Chunks tail);
    /// Connects the writer of `prepared` through new ports of the transform and appends the writer to `processors`.
    WritingRun connectRun(PreparedRun prepared, Processors & processors);
    /// Takes the finished file of `run` into `runs`, removes the ports of the run, and hands its writer to
    /// `update.to_remove`.
    void finishRunWrite(WritingRun & run, VectorWithMemoryTracking<TemporaryBlockStreamHolder> & runs, PipelineUpdate & update);
    /// Drains an unconnected run on the calling thread and adds its finished file to `runs`.
    void spillRun(PreparedRun run, VectorWithMemoryTracking<TemporaryBlockStreamHolder> & runs);
    /// The number of finished run files.
    [[nodiscard]] size_t numRunFiles() const { return seen_runs.size() + input_runs.size(); }
    /// Returns the minimum run size, also used by the sort that restores input order and as the spill floor.
    [[nodiscard]] size_t minBytesInRun() const;
    /// Whether a filter state of `state_bytes`, grown by `growth_bytes`, stays below this transform's share
    /// of the spill floor: `minBytesInRun`, divided among the transforms that split the groups of the
    /// operator. Spilling such a state frees almost nothing when other operators hold the query memory, but
    /// holds back the results until the input ends, which also defeats an early `LIMIT`.
    [[nodiscard]] bool isBelowSpillFloor(size_t state_bytes, size_t growth_bytes) const;
    /// Whether spilled rows carry arrival numbers, which restore the input order when they do not carry its
    /// columns.
    [[nodiscard]] bool attachesArrivalNumbers() const { return preserve_input_order && input_order_description.empty(); }
    /// Whether every stream on the data path of the input that another server sends has reported that it
    /// ends. No spill starts before then: a spilled transform returns its rows only at the end of its input,
    /// which a stream that never ends does not reach.
    [[nodiscard]] bool remoteStreamsEnd() const;

    const GroupLimitParams params;
    /// The streams before this position have reported that they end, which is final.
    mutable size_t reported_streams = 0;
    /// Outlives the state that owns the filter and its seen-group extractor.
    DistinctSetMemoryTracker filter_memory;
    DistinctSetMemoryTracker estimated_keys;
    State state;
    const SizeLimits key_limits;
    /// Estimates the distinct keys after a spill: first the seen keys, then those of each input chunk.
    std::unique_ptr<AdaptiveDistinctKeyCounter> key_counter;
    /// Set when the estimate reaches the row limit in the 'break' mode: reading stops and the merge starts.
    bool key_limit_reached = false;
    const size_t max_bytes_before_external;
    TemporaryDataOnDiskScopePtr tmp_data;
    const size_t min_free_disk_space;
    const size_t max_external_merge_fan_in;
    const size_t max_block_size_rows;
    const size_t preferred_block_bytes;
    const bool preserve_input_order;
    /// The order of the input by columns that spilled rows carry and merges can compare, which restores it after a
    /// spill. Empty when arrival numbers restore it, or when the order does not matter.
    const SortDescription input_order_description;
    /// Created at the first spill from the representation selected by the initialized filter.
    std::optional<GroupLimitSpillLayout> spill_layout;

    /// The finished files of the seen runs and of the input runs, merged by `createMergePipe`.
    VectorWithMemoryTracking<TemporaryBlockStreamHolder> seen_runs;
    VectorWithMemoryTracking<TemporaryBlockStreamHolder> input_runs;
    /// Reader memory of the run files, estimated from each run's output blocks, summed over all files and
    /// at its largest. `estimateMergeFileMemory` derives the memory of merging the files from both.
    size_t estimated_file_read_memory = 0;
    size_t max_file_read_memory = 0;
    /// Largest average row width observed before or after the group limit, including the seen count.
    size_t max_average_row_bytes = 0;
    /// Largest block written to a run. The final merge can forward such a block whole while its reader
    /// decodes the next one.
    size_t max_run_block_bytes = 0;

    /// Counts accepted input rows and provides the next arrival number.
    UInt64 consumed_rows = 0;
    /// Counts rows admitted to the result, before the pending output is pushed to its port.
    size_t result_rows = 0;
    RowsBeforeStepCounterPtr rows_before_limit_at_least;

    /// Unprocessed input, including a partially hashed chunk's suffix, remains here until seen-key
    /// extraction finishes.
    Chunk input_chunk;
    /// Both hashing and merging produce results here, independently of spill-writing progress.
    Chunk output_chunk;

    LoggerPtr log = getLogger(String(Traits::transform_name));
};

}
