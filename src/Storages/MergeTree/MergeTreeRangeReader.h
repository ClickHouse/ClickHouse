#pragma once
#include <Common/Logger.h>
#include <Core/Block.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/FilterDescription.h>
#include <Storages/MergeTree/MarkRange.h>

#include <mutex>
#include <span>

namespace DB
{

template <typename T>
class ColumnVector;
using ColumnUInt8 = ColumnVector<UInt8>;
using ColumnUInt64 = ColumnVector<UInt64>;

class IMergeTreeReader;
class MergeTreeIndexGranularity;
struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

struct PrewhereExprStep
{
    enum Type
    {
        None,
        Filter,
        Expression,
    };

    Type type = Type::None;
    ExpressionActionsPtr actions;
    String filter_column_name;

    bool remove_filter_column = false;
    bool need_filter = false;

    /// Some PREWHERE steps should be executed without conversions (e.g. early mutation steps)
    /// A step without alter conversion cannot be executed after step with alter conversions.
    bool perform_alter_conversions = false;

    /// Columns the on-fly mutation chain will overwrite. They are exempt from
    /// per-step alter conversion. See `MergeTreeReadersChain::executeActionsBeforePrewhere`
    /// for usage. Empty when `perform_alter_conversions == true`.
    NameSet columns_overwritten_by_chain;

    /// Version of mutation if step is a part of on-fly mutation.
    std::optional<UInt64> mutation_version;

    /// Whether `actions` were built to project their inputs (an on-fly mutation step): after the step, the block holds
    /// only the outputs of the actions, and every other column, including the ones read in this step, is gone.
    bool project_inputs = false;

    /// Set for every step `AlterConversions::getMutationSteps` builds; not all of them have a `mutation_version`.
    bool is_mutation_step = false;

    /// True only for a step that evaluates the query's `PREWHERE` predicate. A `Filter` step may instead
    /// be a row-level-security filter, a lightweight-delete `_row_exists` mask, or an on-fly mutation
    /// (`UPDATE`/`DELETE`) filter, all of which look identical here. The PREWHERE effect ProfileEvents
    /// count only these steps, so that a query without `PREWHERE` reports nothing and filtering by
    /// mutations/policies is not attributed to `PREWHERE`.
    bool is_query_prewhere = false;

    /// True for a step that carries a synthesized dynamic filter of the query predicate -- a top-K
    /// threshold filter (`__topKFilter` of `ORDER BY ... LIMIT`) or a join runtime filter (`__applyFilter`),
    /// possibly fused with a user predicate. Mutually exclusive with `is_query_prewhere`. The PREWHERE
    /// granule stats treat such a step as a contaminant: a granule it thins can no longer be shown to be
    /// emptied by the user predicate alone, so it is not attributed to `PREWHERE`. Unlike row-level
    /// policies and mutations (which run before `PREWHERE` and are excluded via the entering snapshot),
    /// a dynamic filter may run anywhere in the query-predicate chain, including before the first user step.
    bool is_synthesized_dynamic_filter = false;
};

using PrewhereExprStepPtr = std::shared_ptr<PrewhereExprStep>;
using PrewhereExprSteps = std::vector<PrewhereExprStepPtr>;

/// The same as PrewhereInfo, but with ExpressionActions instead of ActionsDAG
struct PrewhereExprInfo
{
    PrewhereExprSteps steps;

    [[nodiscard]] std::string dump() const;
    [[nodiscard]] std::string dumpConditions() const;
};

struct ReadStepPerformanceCounters
{
    std::atomic<UInt64> rows_read = 0;
    std::atomic<UInt64> rows_passed_filter = 0;
};

using ReadStepPerformanceCountersPtr = std::shared_ptr<ReadStepPerformanceCounters>;

/// Thread-safe, logically const container for read performance counters of multiple steps.
///
/// Design Notes:
/// 1. All public methods are `const`, so the object can be used in const contexts.
/// 2. Internal state is mutable and lazily initialized. This allows caching and on-demand creation of counters
///    while still presenting a logically const interface to the caller.
/// 3. Thread safety:
///    - Access to the internal vector or the index counter pointer is protected by a mutex.
///    - Individual counters themselves are atomic and can be updated concurrently without locking.
/// 4. This class maintains state: it's not purely stateless; it stores the step counters and index counter.
///    The const interface ensures the object can be passed around as const without preventing internal updates.
/// 5. Use Cases:
///    - MergeTreeSelectProcessor::readCurrentTask can safely access step counters concurrently.
///    - Provides a clear and const-correct API for reading/updating performance counters.
class ReadStepsPerformanceCounters final
{
public:
    ReadStepPerformanceCountersPtr getCountersForStep(size_t step) const
    {
        std::lock_guard lock{mutex};
        if (step >= performance_counters.size())
            performance_counters.resize(step + 1);
        if (!performance_counters[step])
            performance_counters[step] = std::make_shared<ReadStepPerformanceCounters>();
        return performance_counters[step];
    }

    ReadStepPerformanceCountersPtr getCounterForIndexStep() const
    {
        std::lock_guard lock{mutex};
        if (!index_performance_counter)
            index_performance_counter = std::make_shared<ReadStepPerformanceCounters>();
        return index_performance_counter;
    }

    std::vector<ReadStepPerformanceCountersPtr> getCounters() const
    {
        std::lock_guard lock{mutex};
        return performance_counters;
    }

    ReadStepPerformanceCountersPtr getIndexCounter() const
    {
        std::lock_guard lock{mutex};
        return index_performance_counter;
    }

private:
    mutable std::mutex mutex;
    mutable std::vector<ReadStepPerformanceCountersPtr> performance_counters TSA_GUARDED_BY(mutex);
    mutable ReadStepPerformanceCountersPtr index_performance_counter TSA_GUARDED_BY(mutex);
};

class FilterWithCachedCount
{
    ConstantFilterDescription const_description;  /// TODO: ConstantFilterDescription only checks always true/false for const columns
                                                  /// think how to handle when the column in not const but has all 0s or all 1s
    /// The filter as a full `UInt8` column. A sparse filter builds it on first use.
    mutable ColumnPtr column = nullptr;
    mutable std::optional<IColumn::FilterView> data;
    mutable size_t cached_count_bytes = -1;

    ColumnPtr sparse_column;
    ColumnPtr sparse_indices_holder;
    const ColumnUInt64 * sparse_indices = nullptr;
    size_t num_rows = 0;

    void materialize(const ColumnPtr & filter_column) const;

public:
    explicit FilterWithCachedCount() = default;

    explicit FilterWithCachedCount(const ColumnPtr & column_);

    bool present() const { return column || sparse_column; }

    bool alwaysTrue() const { return const_description.always_true; }
    bool alwaysFalse() const { return const_description.always_false; }

    ColumnPtr getColumn() const
    {
        if (!column && sparse_column)
            materialize(sparse_column);
        return column;
    }

    IColumn::FilterView getData() const
    {
        if (!column && sparse_column)
            materialize(sparse_column);
        return *data;
    }

    bool isSparse() const { return sparse_indices != nullptr; }
    const ColumnUInt64 * getSparseIndices() const { return sparse_indices; }

    size_t size() const { return num_rows; }

    size_t countBytesInFilter() const
    {
        if (cached_count_bytes == size_t(-1))
            cached_count_bytes = sparse_indices ? sparse_indices->size() : DB::countBytesInFilter(*data);
        return cached_count_bytes;
    }
};

/// `getLogger` locks a process-global mutex and looks the logger up by name, while range readers are
/// constructed once per read step for every read task, so the lookup is cached in a function-local
/// static (defined in the .cpp, so that the cache is not duplicated per shared object).
LoggerPtr getMergeTreeRangeReaderLogger();

/// MergeTreeReader iterator which allows sequential reading for arbitrary number of rows between pairs of marks in the same part.
/// Stores reading state, which can be inside granule. Can skip rows in current granule and start reading from next mark.
/// Used generally for reading number of rows less than index granularity to decrease cache misses for fat blocks.
class MergeTreeRangeReader
{
public:
    MergeTreeRangeReader(
        IMergeTreeReader * merge_tree_reader_,
        Block prev_reader_header_,
        const PrewhereExprStep * prewhere_info_,
        ReadStepPerformanceCountersPtr performance_counters_,
        bool main_reader_,
        bool can_read_incomplete_granules_);

    MergeTreeRangeReader() = default;

    size_t numReadRowsInCurrentGranule() const;
    size_t numPendingRowsInCurrentGranule() const;
    size_t numRowsInCurrentGranule() const;
    size_t currentMark() const;
    bool isCurrentRangeFinished() const;

    /// Names of virtual columns that are filled in RangeReader.
    static const NameSet virtuals_to_fill;

private:
    /// Accumulates sequential read() requests to perform a large read instead of multiple small reads
    class DelayedStream
    {
    public:
        DelayedStream() = default;
        DelayedStream(size_t from_mark, size_t current_range_last_mark_, IMergeTreeReader * merge_tree_reader);

        /// Read @num_rows rows from @from_mark starting from @offset row
        /// Returns the number of rows added to block.
        /// NOTE: have to return number of rows because block has broken invariant:
        ///       some columns may have different size (for example, default columns may be zero size).
        size_t read(MutableColumns & columns, Columns & shared_columns, size_t from_mark, size_t offset, size_t num_rows);

        [[nodiscard]] size_t numDelayedRows() const { return num_delayed_rows; }

        /// Skip extra rows to current_offset and perform actual reading
        size_t finalize(MutableColumns & columns, Columns & shared_columns);

        [[nodiscard]] bool isFinished() const { return is_finished; }

    private:
        size_t current_mark = 0;
        /// Offset from current mark in rows
        size_t current_offset = 0;
        /// Num of rows we have to read
        size_t num_delayed_rows = 0;
        /// End mark of the contiguous mark range being read. Bounds caching of
        /// deserialized columns in the reader (see IMergeTreeReader::readRows).
        size_t current_range_last_mark = 0;

        /// Actual reader of data from disk
        IMergeTreeReader * merge_tree_reader = nullptr;
        const MergeTreeIndexGranularity * index_granularity = nullptr;
        bool continue_reading = false;
        bool is_finished = true;

        /// Current position from the beginning of file in rows
        [[nodiscard]] size_t position() const;
        size_t readRows(MutableColumns & columns, Columns & shared_columns, size_t num_rows);
    };

    /// Very thin wrapper for DelayedStream
    /// Check bounds of read ranges and make steps between marks
    class Stream
    {
    public:
        Stream() = default;
        Stream(size_t from_mark, size_t to_mark, IMergeTreeReader * merge_tree_reader);

        /// Returns the number of rows added to block.
        size_t read(MutableColumns & columns, Columns & shared_columns, size_t num_rows, bool skip_remaining_rows_in_current_granule);
        size_t finalize(MutableColumns & columns, Columns & shared_columns);
        void skip(size_t num_rows);

        void finish() { current_mark = last_mark; }
        [[nodiscard]] bool isFinished() const { return current_mark >= last_mark; }

        [[nodiscard]] size_t numReadRowsInCurrentGranule() const { return offset_after_current_mark; }
        [[nodiscard]] size_t numPendingRowsInCurrentGranule() const
        {
            return current_mark_index_granularity - numReadRowsInCurrentGranule();
        }
        [[nodiscard]] size_t numPendingGranules() const { return last_mark - current_mark; }
        [[nodiscard]] size_t numPendingRows() const;
        [[nodiscard]] size_t currentMark() const { return current_mark; }
        [[nodiscard]] UInt64 currentPartOffset() const;
        [[nodiscard]] UInt64 lastPartOffset() const;

        IMergeTreeReader * merge_tree_reader = nullptr;
        const MergeTreeIndexGranularity * index_granularity = nullptr;
        DelayedStream stream;
        size_t current_mark = 0;
        size_t current_mark_index_granularity = 0;

        /// Invariant: offset_after_current_mark <= current_mark_index_granularity
        size_t offset_after_current_mark = 0;

        /// Last mark in current range.
        size_t last_mark = 0;

        void checkNotFinished() const;
        void checkEnoughSpaceInCurrentGranule(size_t num_rows) const;
        void checkNoDelayedRows() const;

        size_t readRows(MutableColumns & columns, Columns & shared_columns, size_t num_rows);
        void toNextMark();
        [[nodiscard]] size_t ceilRowsToCompleteGranules(size_t rows_num) const;
        [[nodiscard]] size_t alignRowsToColumnsCacheStripes(
            size_t rows_num, size_t stripe_marks, size_t max_stripe_block_rows, std::span<IMergeTreeReader * const> columns_cache_readers) const;
        [[nodiscard]] size_t alignRowsToColumnsCacheStripesImpl(size_t rows_num, size_t stripe_marks) const;
    };

public:
    /// Statistics after next reading step.
    class ReadResult
    {
    public:
        Columns columns;
        size_t num_rows = 0;

        /// All read marks.
        MarkRanges read_mark_ranges;

        /// The number of rows were added to block as a result of reading chain.
        size_t numReadRows() const { return num_read_rows; }
        /// The number of bytes read from disk.
        size_t numBytesRead() const { return num_bytes_read; }

        /// Compute mark ranges for granules where all rows were filtered out by PREWHERE.
        /// Provides fine-grained QueryConditionCache updates: captures individual filtered-out
        /// granules even when other granules in the same batch pass the filter.
        /// Safe to call only when use_query_condition_cache is enabled, because that flag
        /// forces complete-granule reads (via ceilRowsToCompleteGranules), ensuring that
        /// rows_per_granule[i] == 0 reliably means the full granule was read and filtered.
        MarkRanges computeUnmatchedMarkRanges() const;

    private:
        friend class MergeTreeRangeReader;
        friend class MergeTreeReadersChain;
        friend class MergeTreePatchReaderMerge;

        using NumRows = std::vector<size_t>;

        struct GranuleOffset
        {
            UInt64 starting_offset;  /// Granule starting offset within the part
            UInt64 granule_offset;   /// Granule index within the part
        };
        using GranuleOffsets = std::vector<GranuleOffset>;

        struct RangeInfo
        {
            size_t num_granules_read_before_start;
            MarkRange range;
        };

        using RangesInfo = std::vector<RangeInfo>;

        explicit ReadResult(LoggerPtr log_) : log(log_) {}

        /// Populate @rows_per_granule and @granule_offsets. See comments below.
        void addGranule(size_t num_rows_, GranuleOffset granule_offset);
        void adjustLastGranule();

        void addRows(size_t rows) { num_read_rows += rows; }

        /// Populate @started_ranges. See comments below.
        void addRange(const MarkRange & range) { started_ranges.push_back({rows_per_granule.size(), range}); }

        /// For query condition cache.
        void addReadRange(MarkRange mark_range) { read_mark_ranges.push_back(std::move(mark_range)); }

        /// Add current step filter to the result and then for each granule calculate the number of filtered rows at the end.
        /// Remove them and update filter.
        /// Apply the filter to the columns and update num_rows if required
        void optimize(const FilterWithCachedCount & current_filter, bool can_read_incomplete_granules_, bool must_apply_filter);

        /// Remove all rows from granules.
        void clear();

        void setFilterConstTrue();

        void addNumBytesRead(size_t count) { num_bytes_read += count; }

        /// Shrinks columns according to the diff between current and previous rows_per_granule.
        void shrink(Columns & old_columns, const NumRows & rows_per_granule_previous) const;
        void shrink(Block & old_block, const NumRows & rows_per_granule_previous) const;

        /// Applies the filter to the columns and updates num_rows.
        void applyFilter(const FilterWithCachedCount & filter);

        /// The number of rows that survived all filtering steps applied so far, per granule, parallel to
        /// `rows_per_granule`. Unlike `rows_per_granule`, which holds the raw rows read for a granule whose
        /// filtering is still deferred (an incomplete trailing granule, or a block not yet shrunk), this is
        /// always the post-filter survivor count, taken from `final_filter`. A granule is fully dropped by
        /// PREWHERE iff its entry here is 0.
        [[nodiscard]] NumRows survivingRowsPerGranule() const;

        /// Calls `callback(mark, granule_index)` once for every granule the caller gates in, in non-decreasing
        /// mark order, where `mark` is the granule's mark number in the part and `granule_index` indexes the
        /// per-granule vectors (`rows_per_granule`, `survivingRowsPerGranule()`, ...). `visit[i] == 0` omits
        /// granule `i`. The caller decides what to visit -- granules PREWHERE read and, for contamination
        /// tracking, granules a dynamic filter emptied before the user step -- and reads whatever per-granule
        /// state it needs by `granule_index`. Uses the same mark mapping as `computeUnmatchedMarkRanges`. A
        /// granule split across read blocks appears in each block it spans, so the caller must combine the
        /// pieces (see `MergeTreeReadersChain` PREWHERE granule stats).
        template <typename Callback>
        void forEachGranuleMark(const NumRows & visit, Callback && callback) const
        {
            if (rows_per_granule.empty())
                return;

            /// The first i_start entries come from the in-progress range carried over from the previous
            /// read; their marks start at in_progress_start_mark. The rest belong to started_ranges.
            const size_t i_start = started_ranges.empty() ? rows_per_granule.size() : started_ranges[0].num_granules_read_before_start;

            if (in_progress_start_mark.has_value())
                for (size_t i = 0; i < i_start; ++i)
                    if (visit[i] != 0)
                        callback(*in_progress_start_mark + i, i);

            size_t range_idx = 0;
            for (size_t i = i_start; i < rows_per_granule.size(); ++i)
            {
                while (range_idx + 1 < started_ranges.size() && started_ranges[range_idx + 1].num_granules_read_before_start <= i)
                    ++range_idx;

                if (visit[i] == 0)
                    continue;

                const size_t offset = i - started_ranges[range_idx].num_granules_read_before_start;
                callback(started_ranges[range_idx].range.begin + offset, i);
            }
        }

        /// Verifies that columns and filter sizes match.
        /// The checks might be non-trivial so it make sense to have the only in debug builds.
        void checkInternalConsistency() const;

        std::string dumpInfo() const;

        /// Contains columns that are not included into result but might be needed for default values calculation.
        Block additional_columns;

        /// Contains virtual columns from original block required for applying patch parts.
        Block columns_for_patches;

        /// Row offsets of the rows read by this step, for applying patch parts when a column of the table hides `_part_offset`.
        ColumnPtr part_offsets_for_patches;

        /// Contains columns with data versions for each column updated by patch parts.
        Block patch_versions_block;

        /// Names of the columns the part does not store whose value is, so far, the one their
        /// `DEFAULT` expression gave. A column leaves the set when a patch part overwrites it or a
        /// chain step's action recomputes it. After every pass that applies patches, the ones whose
        /// `DEFAULT` reads a patched column are evaluated again, so that they see the patched value.
        /// See `MergeTreeReadersChain::reevaluateDefaultsAfterPatches`.
        NameSet columns_filled_by_defaults;

        /// For a column of `columns_filled_by_defaults` in some rows of which a patch part wrote a value:
        /// a `UInt8` column with its name, with 1 in the rows that still hold the value of its `DEFAULT`.
        /// Only those rows are evaluated again; a column absent here holds its `DEFAULT` in every row.
        Block rows_filled_by_defaults;

        /// The columns the part does not store that were evaluated from their `DEFAULT`, including the unrequested
        /// ones a requested `DEFAULT` reads, e.g. `b` of `b DEFAULT rand64()` read by `z DEFAULT a + b` and by
        /// a sort-key column `k DEFAULT b`. Kept only when a patch part may overwrite a column a missing `DEFAULT`
        /// reads, or when the defaults were evaluated early to fill a missing sort-key column for the patches: when `z`
        /// is evaluated again after a patch to `a`, or `b` is evaluated by a later step, it reads or gets this value of `b`
        /// rather than a new one, and so agrees with the columns that keep their values. A column leaves it when a column its `DEFAULT` reads is patched or
        /// recomputed by a step. See `MergeTreeReadersChain::forgetDefaultIntermediatesDependingOn`.
        Block default_intermediates;

        /// For a column of `default_intermediates` evaluated only in some rows: a `UInt8` column with its name, with 1
        /// in the rows that hold a value of its `DEFAULT`. A column evaluated again after patches is evaluated only in
        /// the rows the columns reading it need (its expression must not be executed on the values of the other rows),
        /// and is kept with those rows, so that a column evaluated by a later step reads the same value in them.
        /// The other rows are evaluated when a column needs them. A column absent here holds a value in every row.
        Block default_intermediates_rows;

        /// For a column of `columns_filled_by_defaults` in some rows of which a patch part wrote a value: its values
        /// before the first such patch, i.e. the ones its `DEFAULT` gave. A later step that evaluates for the first time
        /// a `DEFAULT` reading it, e.g. `z DEFAULT intDiv(100, a)` after `a` was read and patched by a `PREWHERE` step,
        /// evaluates it from these values, as if both columns were evaluated in the same step before the patches.
        /// The step then evaluates it again from the patched value in its rows that still hold its `DEFAULT`.
        /// So a row whose `z` a patch overwrote never executes the expression on the patched `a`, and a sort-key column
        /// keeps the value its `DEFAULT` gave before the patches, whichever step reads it.
        /// A column leaves it when a chain step's action recomputes it.
        Block values_before_patches;

        /// Track newly initiated granule ranges during startReadingChain. Does not contain the range started in previous read.
        /// Used to compute _part_offset and align continueReadingChain streams accordingly.
        RangesInfo started_ranges;

        /// When startReadingChain begins with an unfinished stream (a continued read), this holds
        /// the stream's current mark at that point. The first
        /// started_ranges[0].num_granules_read_before_start entries in rows_per_granule come
        /// from that in-progress range; their marks are in_progress_start_mark + i. Set only
        /// when the stream was unfinished at entry; absent when the stream was already done.
        std::optional<size_t> in_progress_start_mark;

        /// Number of rows intended to be read per granule during the reading chain.
        ///
        /// Filled in `startReadingChain` based on initial granule layout and expected row counts.
        /// May be further filtered in `optimize` when `PREWHERE` filters prune rows early.
        /// Used by `continueReadingChain` to guide how many rows to fetch from each granule.
        ///
        /// Example:
        ///                 startReadingChain         optimize   continueReadingChain   optimize       ...
        ///
        /// Granule i       8192                      4000       4000                   4000
        /// Granule i+1     8192                      3000       3000                   0 (filtered)
        /// Granule i+2     8192                      3000       3000                   1000
        /// Granule i+3     1000 (last incomplete)    1000       1000                   1000
        NumRows rows_per_granule;
        /// Rows physically read per granule by the reader, parallel to `rows_per_granule`, as passed to
        /// `addGranule` and never reduced by filtering. It is 0 only for a mark that was skipped before
        /// PREWHERE evaluated it (pruned by a skip index or the query condition cache via `canSkipMark`),
        /// which `rows_per_granule` cannot distinguish from a granule PREWHERE read and fully dropped.
        NumRows raw_rows_per_granule;
        /// Stores starting row offset and granule index for each granule.
        /// Used to generate _part_offset and _part_granule_offset columns.
        GranuleOffsets granule_offsets;
        /// Sum(rows_per_granule)
        size_t total_rows_per_granule = 0;
        /// The number of rows read at the first step. A step that materializes no on-disk column
        /// contributes its granule-derived row count, so this is zero only when no granule was read.
        size_t num_read_rows = 0;

        /// Diagnostic counters for debugging adjustLastGranule assertions.
        /// These track where addRows() increments came from in startReadingChain().
        size_t debug_rows_from_read_in_loop = 0;       /// rows from stream.read() inside the loop
        size_t debug_rows_from_finalize_in_loop = 0;    /// rows from stream.finalize() at range boundaries
        size_t debug_rows_from_finalize_post_loop = 0;  /// rows from stream.finalize() after the loop
        size_t debug_max_rows = 0;                      /// max_rows parameter passed to startReadingChain
        size_t debug_num_ranges_processed = 0;          /// number of ranges processed
        size_t debug_skipped_marks = 0;                 /// marks skipped via canSkipMark
        bool debug_use_query_condition_cache = false;
        bool debug_can_read_incomplete_granules = false;
        /// The number of rows was removed from last granule after clear or optimize.
        size_t num_rows_to_skip_in_last_granule = 0;
        /// Without any filtration.
        size_t num_bytes_read = 0;
        /// Min part offset if _part_offset column is filled.
        std::optional<UInt64> min_part_offset;
        /// Max part offset if _part_offset column is filled.
        std::optional<UInt64> max_part_offset;

        /// This filter has the size of total_rows_per_granule. This means that it can be applied to newly read columns.
        /// The result of applying this filter is that only rows that pass all previous filtering steps will remain.
        FilterWithCachedCount final_filter;

        /// This flag is true when prewhere column can be returned without filtering.
        /// It's true when it contains 0s from all filtering steps (not just the step when it was calculated).
        /// NOTE: If we accumulated the final_filter for several steps without applying it then prewhere column calculated at the last step
        /// will not contain 0s from all previous steps.
        bool can_return_prewhere_column_without_filtering = true;

        /// Checks if result columns have current final_filter applied.
        bool filterWasApplied() const { return !final_filter.present() || final_filter.countBytesInFilter() == num_rows; }

        /// Builds updated filter by cutting zeros in granules tails
        void collapseZeroTails(IColumn::FilterView filter, const NumRows & rows_per_granule_previous, IColumn::Filter & new_filter) const;
        size_t countZeroTails(IColumn::FilterView filter, NumRows & zero_tails, bool can_read_incomplete_granules_) const;
        size_t countZeroTailsFromSparse(const ColumnUInt64 & sparse_indices, NumRows & zero_tails, bool can_read_incomplete_granules_) const;
        static size_t numZerosInTail(const UInt8 * begin, const UInt8 * end);

        LoggerPtr log;
    };

    /// A block that is a whole stripe of the columns cache can have more rows than `max_rows`, but at most twice
    /// `max_stripe_block_rows`. 0 if blocks are not extended to whole stripes.
    /// `columns_cache_readers` are the readers of the chain that read columns, which decide together how its blocks
    /// are aligned with the stripes of the columns cache; only this reader if empty.
    ReadResult startReadingChain(
        size_t max_rows, MarkRanges & ranges, size_t max_stripe_block_rows = 0, std::span<IMergeTreeReader * const> columns_cache_readers = {});
    Columns continueReadingChain(ReadResult & result, size_t & num_rows);

    const Block & getSampleBlock() const { return result_sample_block; }
    const Block & getReadSampleBlock() const { return read_sample_block; }

    /// `actions_failed` is set while the step's actions run, so it stays set if they throw.
    void executePrewhereActionsAndFilterColumns(
        ReadResult & result, const Block & previous_header, bool keep_additional_columns, bool & actions_failed) const;

    IMergeTreeReader * getReader() const { return merge_tree_reader; }
    const PrewhereExprStep * getPrewhereInfo() const { return prewhere_info; }

    static void filterColumns(Columns & columns, const FilterWithCachedCount & filter);
    static void filterBlock(Block & block, const FilterWithCachedCount & filter);

    void setNeedPartOffsetsForPatches() { need_part_offsets_for_patches = true; }

private:
    void fillVirtualColumns(Columns & columns, ReadResult & result);
    ColumnPtr createPartOffsetColumn(ReadResult & result);
    ColumnPtr createPartGranuleOffsetColumn(ReadResult & result);

    void updatePerformanceCounters(size_t num_rows_read);

    /// Special logic for vector search: fills a virtual column "_distance" and fills a filter on part offsets returned by vector index
    void fillDistanceColumnAndFilterForVectorSearch(Columns & columns, ReadResult & result, ColumnPtr & part_offsets_auto_column);

    IMergeTreeReader * merge_tree_reader = nullptr;
    const MergeTreeIndexGranularity * index_granularity = nullptr;
    const PrewhereExprStep * prewhere_info{};

    Stream stream;

    Block read_sample_block;    /// Block with columns that are actually read from disk + non-const virtual columns that are filled at this step.

    /// Positions in `read_sample_block` of the virtual columns that may be filled by this reader.
    /// They are found once, so that a lookup by name is not needed for every block.
    std::optional<size_t> part_offset_position;
    std::optional<size_t> block_offset_position;
    std::optional<size_t> part_granule_offset_position;
    std::optional<size_t> distance_position;
    bool table_has_part_offset_column = false;
    bool need_part_offsets_for_patches = false;
    Block result_sample_block;  /// Block with columns that are returned by this step.

    FilterWithCachedCount part_offsets_filter_for_vector_search;

    ReadStepPerformanceCountersPtr performance_counters;
    bool main_reader = false; /// Whether it is the main reader or one of the readers for prewhere steps
    bool can_read_incomplete_granules = false; /// Combined flag: true only if ALL readers in the chain support incomplete granules

    LoggerPtr log = getMergeTreeRangeReaderLogger();
};

}
