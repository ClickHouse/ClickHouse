#pragma once

#include <boost/dynamic_bitset.hpp> // IWYU pragma: keep
#include <Processors/Chunk.h>
#include <Common/PODArray_fwd.h>
#include <Common/PaddedSpan.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Block extension to support delayed defaults.
/// AddingDefaultsTransform uses it to replace missing values with column defaults.
class BlockMissingValues
{
public:
    using RowsBitMask = boost::dynamic_bitset<>; /// a bit per row for a column
    BlockMissingValues() = default;
    explicit BlockMissingValues(size_t num_columns) : rows_mask_by_column_id(num_columns) {}
    void init(size_t num_columns);

    /// Get mask for column, column_idx is index inside corresponding block
    [[nodiscard]] const RowsBitMask & getDefaultsBitmask(size_t column_idx) const;
    /// Check that we have to replace default value at least in one of columns
    [[nodiscard]] bool hasDefaultBits(size_t column_idx) const;
    /// Set bit for a specified row in a single column.
    void setBit(size_t column_idx, size_t row_idx);
    /// Set bits for all rows in a single column.
    void setBits(size_t column_idx, size_t rows);
    void setBitsFromNullMap(size_t column_idx, PaddedSpan<const UInt8> null_map);

    void clear();
    [[nodiscard]] bool empty() const;
    [[nodiscard]] size_t getNumColumns() const;

private:
    using RowsMaskByColumnId = VectorWithMemoryTracking<RowsBitMask>;

    /// If rows_mask_by_column_id[column_id][row_id] is true related value in Block should be replaced with column default.
    /// It could contain less rows than related block.
    RowsMaskByColumnId rows_mask_by_column_id;
};

/// The same as above but can be used as a chunk info.
class ChunkMissingValues : public BlockMissingValues, public ChunkInfoCloneable<ChunkMissingValues>
{
};

}
