#pragma once

#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Chunk.h>
#include <base/defines.h>
#include <base/types.h>

#include <optional>


namespace DB
{

/// Bounds of the values of an integer-like column: `min <= v <= max` for every value `v`.
/// The bounds are a guarantee, not an estimation, but they are not necessarily tight.
/// The values are kept as 64-bit two's complement bits and ordered as signed or unsigned numbers.
/// The arithmetic on them wraps on purpose: the difference of two numbers is the same for both orders.
struct IntegerRangeHint
{
    bool is_signed = false;
    UInt64 min = 0;
    UInt64 max = 0;

    [[nodiscard]] bool less(UInt64 a, UInt64 b) const { return is_signed ? static_cast<Int64>(a) < static_cast<Int64>(b) : a < b; }

    void extend(const IntegerRangeHint & other)
    {
        if (less(other.min, min))
            min = other.min;
        if (less(max, other.max))
            max = other.max;
    }

    /// The number of the values in the range minus one.
    [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 width() const { return max - min; }
};

/** Hints of a chunk: properties of its data that are known without looking at the data.
  *
  * A source attaches what it knows for free (e.g. `MergeTree` knows the bounds of the column values from the
  * statistics of the data part), and an operator downstream can choose a faster algorithm for the chunk:
  * e.g. the aggregation uses a lookup table instead of a hash table if the bounds of the keys are narrow.
  *
  * The hints are guarantees: an operator may rely on them without checking the data. This is why a hint is
  * about a column object, not about a column name or a position: it holds wherever this object is, and for
  * nothing else. A transform that passes the column as it is keeps the hint without knowing about it, and a
  * transform that makes another column out of it (adds rows, changes values) loses the hint without knowing
  * about it either. A transform that only removes rows may bind the hint to the new column: the bounds of
  * the values hold for a subset of the rows (see `ChunkHints::Bound`).
  *
  * The hints own the column: a shared column is not modified in place, and its address is not reused.
  * So the hints should not travel far: a source attaches them only if an operator of the query asks for them.
  *
  * A hint is optional, and a chunk without hints is processed as usual: the operators calculate the
  * properties they need from the data, when this is cheaper than what they save.
  */
class ChunkHints : public ChunkInfo
{
public:
    struct ColumnHints
    {
        /// The column the hints are about.
        ColumnPtr column;
        std::optional<IntegerRangeHint> range;
    };

    /// There are few columns with hints, and the hints are looked up once per chunk.
    VectorWithMemoryTracking<ColumnHints> columns;

    [[nodiscard]] const ColumnHints * tryGet(const IColumn & column) const
    {
        for (const auto & hints : columns)
            if (hints.column.get() == &column)
                return &hints;
        return nullptr;
    }

    [[nodiscard]] ChunkInfo::Ptr clone() const override { return std::make_shared<ChunkHints>(*this); }

    /// The columns of merged chunks are new ones, and nothing is known about them.
    [[nodiscard]] ChunkInfo::Ptr merge(const ChunkInfo::Ptr & right) const override;

    /// The hints that hold for a subset of the rows of a column, by the position of the column.
    struct Bound
    {
        size_t position = 0;
        IntegerRangeHint range;
    };
    using Bounds = VectorWithMemoryTracking<Bound>;

    /// Takes the hints out of the chunk. Returns what holds for the subsets of the rows of `columns`.
    static Bounds extractBounds(Chunk & chunk, const Columns & columns);

    /// Attaches the hints to the chunk, about the columns at the positions of `bounds`.
    static void attachBounds(Chunk & chunk, const Bounds & bounds, const Columns & columns);
};

}
