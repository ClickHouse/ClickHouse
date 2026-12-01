#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Transforms/Window/WindowTransformParams.h>

#include <bit>
#include <cstdint>
#include <optional>
#include <vector>

namespace DB
{

struct SlidingIndex
{
    /// Bit `row % 64` of `partition_starts[row / 64]` is set if a partition starts at `row` of the block.
    VectorWithMemoryTracking<uint64_t> partition_starts;
    VectorWithMemoryTracking<int64_t> peer_group_indexes;

    /// The first row in [row, rows_count) where a partition starts, or rows_count if there is none.
    [[nodiscard]] size_t findPartitionStart(size_t row, size_t rows_count) const
    {
        size_t word = row / 64;
        if (word >= partition_starts.size())
            return rows_count;

        uint64_t bits = partition_starts[word] & (~uint64_t{0} << (row % 64));
        while (bits == 0)
        {
            if (++word == partition_starts.size())
                return rows_count;
            bits = partition_starts[word];
        }

        return word * 64 + static_cast<size_t>(std::countr_zero(bits));
    }
};

class SlidingIndexes
{
public:
    explicit SlidingIndexes(const WindowTransformParams & params_);

    SlidingIndex calculate(const Columns & materialized_columns, int64_t rows_count);

private:
    const WindowTransformParams & params;
    std::optional<Columns> last_partition_key;
    std::optional<Columns> last_order_key;
    int64_t last_peer_group_index = -1;
};

}
