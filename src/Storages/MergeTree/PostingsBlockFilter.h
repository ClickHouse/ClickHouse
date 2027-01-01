#pragma once
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Common/GallopingSearch.h>
#include <Common/PODArray.h>
#include <optional>
#include <span>

namespace DB
{

/// Selects the packed blocks of a posting list segment to decode, see `SegmentedPostingListCodec::decodeSelectedBlocks`:
/// the blocks that have a row in `ranges` (empty means all rows) and, if `rows` is set, one of `rows`.
/// Rows here are the stored values of the posting list, which are ids of blocks of rows for a coarse index.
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

    /// Drops the row ids of a selected block that are not in `rows`, if it is set, and returns the rest.
    /// A block with more than `MAX_ROWS_TO_SEARCH` of `rows` is returned whole.
    /// It must be called right after `needBlock` has returned true for the block. It does not check `ranges`.
    std::span<UInt32> filterRowIds(std::span<UInt32> row_ids)
    {
        if (!rows)
            return row_ids;

        const UInt32 last_row_id = row_ids.back();
        if (next_row + MAX_ROWS_TO_SEARCH < rows->size() && (*rows)[next_row + MAX_ROWS_TO_SEARCH] <= last_row_id)
            return row_ids;

        const UInt32 * it = row_ids.data();
        const UInt32 * end = it + row_ids.size();
        size_t num_found = 0;

        for (; next_row < rows->size() && (*rows)[next_row] <= last_row_id; ++next_row)
        {
            const UInt32 row = (*rows)[next_row];
            it = gallopingLowerBound(it, end, row);

            /// The found row ids are written before `it` or in its place, so the search does not see them.
            if (*it == row)
            {
                row_ids[num_found] = row;
                ++num_found;
            }
        }

        return row_ids.first(num_found);
    }

    /// Whether the filter has left all row ids of all blocks.
    [[nodiscard]] bool isWholeListSelected() const { return !rows && num_skipped_blocks == 0; }
    [[nodiscard]] size_t getNumSelectedBlocks() const { return num_selected_blocks; }
    [[nodiscard]] size_t getNumSkippedBlocks() const { return num_skipped_blocks; }

private:
    /// With more rows in a block, the searches cost more than they save on the bitmap.
    static constexpr size_t MAX_ROWS_TO_SEARCH = 4;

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
