#include <Processors/Transforms/Window/Partition.h>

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
    advance(blocks);
}

void Partition::advance(const SlidingBlocks & blocks)
{
    RowNumber & end = partition_bounds.end;
    while (!partition_bounds.end_visible && end < blocks.end())
    {
        const SlidingBlock & block = blocks.blockAt(end.block);
        const auto next_start = static_cast<int64_t>(block.index.findPartitionStart(static_cast<size_t>(end.row), static_cast<size_t>(block.rows_count)));

        partition_bounds.rows_count += next_start - end.row;
        if (next_start < block.rows_count)
        {
            end.row = next_start;
            finish();
        }
        else
            end = RowNumber{end.block + 1, 0};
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
