#pragma once

#include <cstring>

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Columns/IColumn_fwd.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

/// The comparison of two rows of a block by the bytes of their aggregate arguments, by which a frozen
/// producer combines the repeats of a row when its row selection compares arguments (see
/// `AdaptiveRowSelection`).

namespace DB
{

class ColumnSparse;
class IDataType;

/// The compared arguments of a block's rows under a row selection that compares arguments (see
/// `AdaptiveRowSelection`): a row repeats another when every compared argument has the same bytes in both.
/// The kernel adds the argument columns of the block as its aggregate instructions hold them, which are full
/// columns or, for an aggregate of one argument, a `Sparse` column (see
/// `Aggregator::prepareAggregateInstructions`). Fixed-size values, strings, and `Nullable` and `Tuple`
/// columns of them compare by their bytes. The values of a `Sparse` column compare through the index of each
/// row's value, which `prepareUpTo` finds.
class AdaptiveRowArguments
{
public:
    /// Whether the columns of `type`, as the aggregate instructions of a keyed aggregation hold them, compare
    /// by their bytes: a fixed-size value or a string, or a `Nullable` or `Tuple` of them. The instructions
    /// hold a `LowCardinality` argument as a full column of its dictionary type.
    [[nodiscard]] static bool comparesType(const IDataType & type);

    /// Starts a block whose rows from `row_begin` to `row_end` the kernel compares, before its compared
    /// argument columns are added.
    void startBlock(size_t row_begin_, size_t row_end_)
    {
        parts.clear();
        sparse_parts.clear();
        added_columns.clear();
        used_sparse_rows = 0;
        row_begin = row_begin_;
        row_end = row_end_;
        prepared_end = row_end;
    }

    /// Adds a compared argument column of the block. The caller guarantees that the column outlives the block
    /// and that its type compares (see `comparesType`).
    void addColumn(const IColumn & column);

    /// All arguments in query order, including aliases, for comparing rows across blocks.
    [[nodiscard]] const ColumnRawPtrs & columns() const { return added_columns; }

    /// Prepares the rows of the block before `end` for `equal`. Only a block with a `Sparse` column has
    /// anything to prepare: the index of each row's value. A kernel prepares the rows chunk by chunk as it
    /// compares them, and the watch of closed tails prepares them all (see `AdaptiveRecordRepeats`), so a
    /// block whose misses compare no rows prepares none.
    void ALWAYS_INLINE prepareUpTo(size_t end)
    {
        if (end > prepared_end)
            prepareSparseRows(end);
    }

    void ALWAYS_INLINE prepareAll() { prepareUpTo(row_end); }

    /// Sets `marks[i - begin]` to whether row `i` has the same bytes as row `i - 1` in every compared
    /// argument, for the rows from `begin` to `end`. It compares column by column, so the loops over
    /// fixed-size values vectorize. The first row of the block has no previous row, so its mark is 0. The
    /// caller guarantees that the rows before `end` are prepared (see `prepareUpTo`).
    void markRepeatedRows(size_t begin, size_t end, UInt8 * marks) const;

    /// Whether rows `a` and `b` of the block have the same bytes in every compared argument. The caller
    /// guarantees that both are prepared (see `prepareUpTo`).
    [[nodiscard]] bool ALWAYS_INLINE equal(size_t a, size_t b) const
    {
        for (const Part & part : parts)
        {
            if (!part.equal(a, b))
                return false;
        }
        for (const SparsePart & part : sparse_parts)
        {
            if (!part.values.equal(part.value_rows[a], part.value_rows[b]))
                return false;
        }
        return true;
    }

private:
    /// The bytes of a row in one column: a fixed-size value of `width` bytes at `data + row * width`, or,
    /// with `offsets`, a string of the bytes of `data` from `offsets[row - 1]` to `offsets[row]`. The offsets
    /// of a `ColumnString` have a zero before the first one, so the first row needs no special case.
    struct Part
    {
        const char * data = nullptr;
        size_t width = 0;
        const UInt64 * offsets = nullptr;

        [[nodiscard]] bool ALWAYS_INLINE equal(size_t a, size_t b) const
        {
            if (offsets)
            {
                const UInt64 a_begin = offsets[static_cast<ssize_t>(a) - 1];
                const UInt64 b_begin = offsets[static_cast<ssize_t>(b) - 1];
                const UInt64 size = offsets[a] - a_begin;
                return offsets[b] - b_begin == size && memcmp(data + a_begin, data + b_begin, size) == 0;
            }
            const char * a_value = data + a * width;
            const char * b_value = data + b * width;
            switch (width)
            {
                case 1:
                    return *a_value == *b_value;
                case 2:
                    return unalignedLoad<UInt16>(a_value) == unalignedLoad<UInt16>(b_value);
                case 4:
                    return unalignedLoad<UInt32>(a_value) == unalignedLoad<UInt32>(b_value);
                case 8:
                    return unalignedLoad<UInt64>(a_value) == unalignedLoad<UInt64>(b_value);
                default:
                    return memcmp(a_value, b_value, width) == 0;
            }
        }
    };

    /// A part of the values of a `Sparse` column: row `r` of the block has the value `value_rows[r]` of the
    /// part. The parts of the other columns stay apart, so that their loop in `equal` does not change.
    struct SparsePart
    {
        Part values;
        const UInt32 * value_rows = nullptr;
    };

    /// The index of each row's value in a `Sparse` column, 0 for a row of the default (see
    /// `ColumnSparse::getValueIndex`), for the rows of the block before `prepared_end`.
    struct SparseRows
    {
        const ColumnSparse * column = nullptr;
        PaddedPODArray<UInt32> value_rows;
    };

    /// Adds the parts of `column`, whose rows are those of `value_rows` when it holds the values of a
    /// `Sparse` column.
    void addParts(const IColumn & column, const UInt32 * value_rows);
    void addPart(const Part & part, const UInt32 * value_rows);

    void prepareSparseRows(size_t end);

    VectorWithMemoryTracking<Part> parts;
    VectorWithMemoryTracking<SparsePart> sparse_parts;
    /// The first `used_sparse_rows` belong to the block's `Sparse` columns. The others keep their memory for
    /// the next blocks.
    VectorWithMemoryTracking<SparseRows> sparse_rows;
    size_t used_sparse_rows = 0;

    /// `serializeKeysToPoolContiguous` takes this list. Local comparisons share the parts of aliases.
    ColumnRawPtrs added_columns;
    size_t row_begin = 0;
    size_t row_end = 0;
    size_t prepared_end = 0;
};

}
