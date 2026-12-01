#include <Processors/Transforms/Window/Partition.h>

#include <algorithm>

namespace DB
{

Partition::Partition()
    : partition_bounds{.start = RowNumber{0, 0}, .end = RowNumber{0, 0}, .rows_count = 0, .start_visible = true, .end_visible = true}
{
}

void Partition::beginAt(const SlidingBlocks & blocks, RowNumber first_row)
{
    partition_bounds.start = first_row;
    partition_bounds.end = blocks.next(first_row);
    partition_bounds.rows_count = 1;
    partition_bounds.start_visible = true;
    partition_bounds.end_visible = false;

    /// With a unique `PARTITION BY` key every partition is a single row, and this runs once per row.
    /// When the next row starts a partition, finish here instead of calling `advance`.
    const RowNumber & end = partition_bounds.end;
    if (end < blocks.end() && blocks.blockAt(end.block).index.partition_starts[end.row])
    {
        finish();
        return;
    }

    advance(blocks);
}

void Partition::advance(const SlidingBlocks & blocks)
{
    /// Rows tested one by one before `std::find`: a short partition ends sooner than the call to `std::find` pays off.
    constexpr size_t rows_to_test_one_by_one = 16;

    RowNumber & end = partition_bounds.end;
    while (!partition_bounds.end_visible && end < blocks.end())
    {
        const VectorWithMemoryTracking<bool> & partition_starts = blocks.blockAt(end.block).index.partition_starts;

        size_t next_start = static_cast<size_t>(end.row);
        const size_t one_by_one_end = std::min(partition_starts.size(), next_start + rows_to_test_one_by_one);
        while (next_start < one_by_one_end && !partition_starts[next_start])
            ++next_start;

        /// `std::find` on a vector of bools tests a whole word of rows at a time.
        if (next_start == one_by_one_end && next_start < partition_starts.size())
            next_start = static_cast<size_t>(std::find(partition_starts.begin() + next_start, partition_starts.end(), true) - partition_starts.begin());

        const int64_t rows_passed = static_cast<int64_t>(next_start) - end.row;
        partition_bounds.rows_count += rows_passed;
        end = blocks.move(end, rows_passed);
        if (next_start < partition_starts.size())
            finish();
    }
}

void Partition::finish()
{
    partition_bounds.end_visible = true;
}

const PartitionBounds & Partition::bounds() const
{
    return partition_bounds;
}

}
