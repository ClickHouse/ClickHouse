#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Core/SortCursor.h>
#include <Core/SortDescription.h>
#include <Processors/Merges/Algorithms/IMergingAlgorithm.h>
#include <Processors/Merges/Algorithms/RowRef.h>

namespace DB
{

class IMergingAlgorithmWithDelayedChunk : public IMergingAlgorithm
{
public:
    IMergingAlgorithmWithDelayedChunk(SharedHeader header_, size_t num_inputs, PositionalSortDescription description_);

    size_t prev_unequal_column = 0;

protected:
    /// The batch queue identifies how many consecutive rows can be taken from the front
    /// cursor in one go (see `SortingQueueImpl::updateBatchSize`), so consuming rows one by
    /// one with `next(1)` restructures the queue once per batch instead of once per row.
    SortingQueueForCursor<SortCursor, SortingQueueStrategy::Batch> queue;
    PositionalSortDescription description;

    /// Previous row. May refer to last_chunk_sort_columns or row from source_chunks.
    detail::RowRef last_key;

    ColumnRawPtrs last_chunk_sort_columns; /// Point to last_chunk if valid.

    void initializeQueue(Inputs inputs);
    void updateCursor(Input & input, size_t source_num);
    [[nodiscard]] bool skipLastRowFor(size_t input_number) const { return current_inputs[input_number].skip_last_row; }
    void setRowRef(detail::RowRef & row, SortCursor & cursor) { row.set(cursor); }
    bool rowsHaveDifferentSortColumns(const detail::RowRef & lhs, const detail::RowRef & rhs)
    {
        /// By the time this method is called, `inputs_origin_merge_tree_part_level[lhs.source_stream_index]` must have been
        /// initialized in either `initializeQueue` or `updateCursor`
        if (lhs.source_stream_index == rhs.source_stream_index && sourceHasUniqueKeys(lhs.source_stream_index))
            return true;

        auto first_non_equal = lhs.firstNonEqualSortColumnsWith(prev_unequal_column, rhs);

        if (first_non_equal < lhs.num_columns)
        {
            prev_unequal_column = first_non_equal;
            return true;
        }

        return false;
    }

    SharedHeader header;

    /// Set by a derived algorithm before `initializeQueue` if it takes the batches from sources with unique keys whole.
    bool uses_batches_of_unique_keys = false;

    bool has_long_batches_of_unique_keys = false;

    static constexpr size_t min_batch_size_to_take = 8;
    /// At most 1 / `max_share_of_rows_to_check` of the rows is sampled.
    static constexpr size_t max_share_of_rows_to_check = 8;

    /// Whether at the beginning of the only non-empty source most rows have a key different from the next row.
    [[nodiscard]] bool singleSourceHasMostlyDistinctKeys() const;

    /// Whether the current chunk of the source comes from a part without duplicate keys: a part with a non-zero level.
    [[nodiscard]] bool sourceHasUniqueKeys(size_t source_num) const { return inputs_origin_merge_tree_part_level[source_num] > 0; }

private:
    /// Whether most rows at the beginning of the merge come in batches of at least `min_batch_size_to_take` rows.
    [[nodiscard]] bool sourcesHaveLongBatchesOfUniqueKeys() const;

    /// Inputs currently being merged.
    Inputs current_inputs;
    SortCursorImpls cursors;

    VectorWithMemoryTracking<size_t> inputs_origin_merge_tree_part_level;

    /// In merging algorithm, we need to compare current sort key with the last one.
    /// So, sorting columns for last row needed to be stored.
    /// In order to do it, we extend lifetime of last chunk and it's sort columns (from corresponding sort cursor).
    Chunk last_chunk;
};

}
