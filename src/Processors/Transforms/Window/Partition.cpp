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
        const VectorWithMemoryTracking<int64_t> & partition_starts = block.index.partition_starts;

        size_t index = next_start_block == end.block ? next_start_index : 0;
        while (index < partition_starts.size() && partition_starts[index] < end.row)
            ++index;

        next_start_block = end.block;
        next_start_index = index;

        if (index < partition_starts.size())
        {
            partition_bounds.rows_count += partition_starts[index] - end.row;
            end.row = partition_starts[index];
            finish();
        }
        else
        {
            partition_bounds.rows_count += block.rows_count - end.row;
            end = RowNumber{end.block + 1, 0};
        }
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
