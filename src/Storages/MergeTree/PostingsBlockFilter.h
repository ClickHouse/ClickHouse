#pragma once
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Common/PODArray.h>
#include <optional>
#include <span>

namespace DB
{

/// Selects the packed blocks of a posting list segment to decode, see `SegmentedPostingListCodec::decodeSelectedBlocks`:
/// the blocks that have a row in `ranges` (empty means all rows) and, if `rows` is set, one of `rows`.
/// It does not own `ranges`, so they must outlive the filter.
class PostingsBlockFilter
{
public:
    PostingsBlockFilter(std::span<const RowsRange> ranges_, std::optional<PaddedPODArray<UInt32>> rows_)
        : ranges(ranges_)
        , rows(std::move(rows_))
    {
    }

    /// Returns false if no row id in the closed range [first_row_id, last_row_id] is needed.
    /// It must be called for the blocks of a segment in increasing order of row ids.
    bool needBlock(UInt32 first_row_id, UInt32 last_row_id)
    {
        bool need_block = (ranges.empty() || intersectsRanges(first_row_id, last_row_id))
            && (!rows || intersectsRows(first_row_id, last_row_id));

        if (need_block)
            ++num_selected_blocks;
        else
            ++num_skipped_blocks;

        return need_block;
    }

    [[nodiscard]] size_t getNumSelectedBlocks() const { return num_selected_blocks; }
    [[nodiscard]] size_t getNumSkippedBlocks() const { return num_skipped_blocks; }

private:
    bool intersectsRanges(UInt32 first_row_id, UInt32 last_row_id)
    {
        /// Blocks come in increasing order of row ids, so a range that ends before this block cannot hold rows of later blocks.
        while (next_range < ranges.size() && ranges[next_range].end < first_row_id)
            ++next_range;

        return next_range < ranges.size() && ranges[next_range].begin <= last_row_id;
    }

    bool intersectsRows(UInt32 first_row_id, UInt32 last_row_id)
    {
        /// A cursor instead of a bitmap lookup per block: the lookup costs a third of decoding the block.
        while (next_row < rows->size() && (*rows)[next_row] < first_row_id)
            ++next_row;

        return next_row < rows->size() && (*rows)[next_row] <= last_row_id;
    }

    /// Closed, sorted and disjoint ranges of rows.
    std::span<const RowsRange> ranges;
    /// The first range that does not end before the last checked block.
    size_t next_range = 0;
    /// Sorted rows, and the first of them not before the last checked block.
    std::optional<PaddedPODArray<UInt32>> rows;
    size_t next_row = 0;
    size_t num_selected_blocks = 0;
    size_t num_skipped_blocks = 0;
};

}
