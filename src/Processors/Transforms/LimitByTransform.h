#pragma once

#include <Columns/IColumn.h>
#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Processors/Transforms/ChunkRowRange.h>
#include <Processors/Transforms/LimitByGroupFilter.h>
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
/// emitted by `LIMIT`. `LimitByGroupFilter` holds this state.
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
        bool always_read_till_end_ = false,
        const StatsCollectingParams & stats_collecting_params_ = {});

    String getName() const override { return "LimitByTransform"; }

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_at_least.swap(counter); }

protected:
    void transform(Chunk & chunk) override;

    Status prepareOnOutputFinished() override
    {
        output_finished_first = true;
        return ISimpleTransform::prepareOnOutputFinished();
    }

    /// Only a filter that counted its whole input knows the number of groups of the query, so a transform whose
    /// output was finished first, by a consumer that needs no more rows, records nothing.
    void onFinish() override
    {
        if (!output_finished_first)
            filter.updateStatistics();
    }

private:
    LimitByGroupFilter filter;
    const bool always_read_till_end;
    bool preallocation_checked = false;
    bool output_finished_first = false;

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
    ColumnNumbers grouping_key_positions;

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
