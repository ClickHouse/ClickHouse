#pragma once

#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Processors/Transforms/ChunkRowRange.h>
#include <base/defines.h>
#include <Common/PODArray.h>


namespace DB
{

/// General `LIMIT BY` transform for input where equal grouping keys are not
/// guaranteed to be contiguous.
///
/// Example:
///     SELECT number, number % 3 AS g
///     FROM numbers(15)
///     ORDER BY number
///     LIMIT 2 BY g
///
/// Rows are processed in input order while keeping a running count for each
/// group across chunks with help of a HashTable. Within one chunk, equal-group rows
/// are handled as contiguous runs. For each run, the current count for that group tells
/// which rows are still skipped by `OFFSET` and which following rows can still be
/// emitted by `LIMIT`.
///
/// Extra memory: O(number of distinct groups seen so far).
class LimitByTransform final : public ISimpleTransform
{
public:
    LimitByTransform(
        SharedHeader header,
        UInt64 group_length_,
        UInt64 group_offset_,
        const Names & column_names,
        bool always_read_till_end_ = false);

    String getName() const override { return "LimitByTransform"; }

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_at_least.swap(counter); }

protected:
    void transform(Chunk & chunk) override;

private:
    /// Once a group has filled its window every later run for it is a no-op, so keep that test at the
    /// call site: the call costs more than the work. It must be inlined into the row loop of `consumeImpl`:
    /// as an out-of-line call, clang 23 on AArch64 pairs the callee-saved register that holds the
    /// loop-invariant hash-table pointer with the one that holds the group index just loaded from the table
    /// in a single `stp`, which makes the next row's bucket address depend on the previous row's lookup.
    ALWAYS_INLINE void processRun(UInt64 run_start_row, UInt64 run_row_count, size_t group_idx)
    {
        chassert(group_idx < group_counts.size());
        const UInt64 group_rows_seen_before_run = group_counts[group_idx];
        if (group_rows_seen_before_run < group_limit_end)
            processRunInsideWindow(run_start_row, run_row_count, group_idx, group_rows_seen_before_run);
    }

    NO_INLINE void
    processRunInsideWindow(UInt64 run_start_row, UInt64 run_row_count, size_t group_idx, UInt64 group_rows_seen_before_run);

    NO_INLINE void appendOutputSliceWithGrowth(ChunkRowRange slice, size_t group_idx, UInt64 group_rows_seen_after_run);

    template <typename Method>
    requires MapAggregationMethod<Method>
    void consumeImpl(Method & hash_method, const ColumnRawPtrs & grouping_key_columns, UInt64 row_count);

    /// LimitBy keeps a group index in the cell's mapped slot, so it cannot use a set method. This overload
    /// exists only because the dispatch macro is generated over every `AggregatedDataVariants::Type`,
    /// including the set ones that `GROUP BY` without aggregate functions uses.
    template <typename Method>
    requires SetAggregationMethod<Method>
    void consumeImpl(Method & hash_method, const ColumnRawPtrs & grouping_key_columns, UInt64 row_count);

    /// Positions of the non-constant grouping key columns in the chunk header.
    VectorWithMemoryTracking<size_t> grouping_key_positions;

    /// Kept per-group interval is `[group_offset, group_limit_end)`.
    const UInt64 group_offset;
    const UInt64 group_limit_end;
    const bool always_read_till_end;

    AggregatedDataVariants data;
    ColumnsHashing::HashMethodContextPtr hash_method_context;

    /// The total number of input rows already seen for that group. This is useful to
    /// determine if the next row for that group should be outputted or not.
    VectorWithMemoryTracking<UInt64> group_counts;

    /// The number of group indices given to keys. One more than `group_counts.size()` only after `push_back` threw for the
    /// key that got the last index; `transform` appends that count before the next chunk.
    size_t num_assigned_groups = 0;

    /// Slices from the current chunk that will be emitted to output.
    PODArray<ChunkRowRange> output_slices;

    RowsBeforeStepCounterPtr rows_before_limit_at_least;
};


/// Sorted-stream variant: runs when the input is already sorted by the `LIMIT BY` key
/// (or a prefix of it), e.g.
///
/// Example:
///     SELECT number, number % 3 AS g
///     FROM numbers(15)
///     ORDER BY g, number
///     LIMIT 2 BY g
///
/// Rows are processed in input order while keeping a running count only for the
/// current group. Because equal-group rows are contiguous, each chunk can be
/// split into contiguous same-group runs by comparing neighboring rows and by
/// checking whether row 0 continues the previous chunk's last group. For each
/// run, the current count for that group tells which rows are still skipped by
/// `OFFSET` and which following rows can still be emitted by `LIMIT`.
///
/// Extra memory: O(1).
class LimitBySortedStreamTransform final : public ISimpleTransform
{
public:
    LimitBySortedStreamTransform(
        SharedHeader header,
        UInt64 group_length_,
        UInt64 group_offset_,
        const SortDescription & sorted_columns_descr,
        bool always_read_till_end_ = false,
        UInt64 outer_limit_ = 0,
        UInt64 final_limit_by_offset_ = 0);

    String getName() const override { return "LimitBySortedStreamTransform"; }

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_at_least.swap(counter); }

protected:
    void transform(Chunk & chunk) override;

private:
    /// Return whether row 0 continues the same logical group as the previous
    /// chunk's last row.
    bool firstRowContinuesPreviousChunkGroup(const Columns & chunk_columns) const;

    void rememberLastGroupingKey(const Columns & chunk_columns, UInt64 row_idx);

    void processRun(UInt64 run_start_row, UInt64 run_row_count);

    void finishGroup();

    /// The rows that the final `LIMIT BY` returns from a group of which this stream has `group_rows` rows.
    UInt64 rowsReturnedByFinalLimitBy(UInt64 group_rows) const;

    /// Positions of the non-constant grouping key columns in the chunk header, in physical sort order so
    /// that every column probed by `getEqualRangeEndAssumeSorted` is contiguous within the range.
    VectorWithMemoryTracking<size_t> grouping_key_positions;

    /// Kept per-group interval is `[group_offset, group_limit_end)`.
    const UInt64 group_offset;
    const UInt64 group_limit_end;
    const bool always_read_till_end;

    /// Stop once the final `LIMIT BY`, whose offset is `final_limit_by_offset`, returns `outer_limit` rows of this stream. 0 disables it.
    const UInt64 outer_limit;
    const UInt64 final_limit_by_offset;

    MutableColumns previous_chunk_last_grouping_key_columns;

    /// Number of rows already seen for the current logical group.
    UInt64 current_group_rows_seen = 0;

    /// `rowsReturnedByFinalLimitBy` summed over the groups whose last row has already been seen.
    UInt64 finished_groups_rows_returned = 0;

    /// Slices from the current chunk that will be emitted to output.
    PODArray<ChunkRowRange> output_slices;

    RowsBeforeStepCounterPtr rows_before_limit_at_least;
};

}
