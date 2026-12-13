#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Chunk.h>
#include <base/types.h>

#include <optional>
#include <string>
#include <utility>


namespace DB
{

class ActionsDAG;

/// Bounds of the values of an integer-like column: `min <= v <= max` for every value `v`.
/// The bounds are a guarantee, not an estimation, but they are not necessarily tight.
/// The values are kept as 64-bit two's complement bits and ordered as signed or unsigned numbers.
struct IntegerRangeHint
{
    bool is_signed = false;
    UInt64 min = 0;
    UInt64 max = 0;

    bool less(UInt64 a, UInt64 b) const { return is_signed ? static_cast<Int64>(a) < static_cast<Int64>(b) : a < b; }

    void extend(const IntegerRangeHint & other)
    {
        if (less(other.min, min))
            min = other.min;
        if (less(max, other.max))
            max = other.max;
    }

    /// The number of the values in the range minus one.
    UInt64 width() const { return max - min; }
};

/** Hints of a chunk: properties of its data that are known without looking at the data.
  *
  * A source attaches what it knows for free (e.g. `MergeTree` knows the bounds of the column values from the
  * statistics of the data part), and an operator downstream can choose a faster algorithm for the chunk:
  * e.g. the aggregation uses a lookup table instead of a hash table if the bounds of the keys are narrow.
  *
  * The hints are guarantees: an operator may rely on them without checking the data. They hold for the
  * rows of the chunk, so they survive everything that only removes rows or keeps a column as it is.
  * The columns are found by their names in the header of the port, so a transform that changes the
  * columns has to pass the hints of the columns that it keeps (see `ChunkHintsMapping`) or to drop them.
  * A hint is optional, and a chunk without hints is processed as usual: the operators calculate the
  * properties they need from the data, when this is cheaper than what they save.
  */
class ChunkHints : public ChunkInfo
{
public:
    struct ColumnHints
    {
        std::optional<IntegerRangeHint> range;
    };

    /// There are few columns with hints, and the hints are looked up once per chunk.
    VectorWithMemoryTracking<std::pair<String, ColumnHints>> columns;

    const ColumnHints * tryGet(const String & name) const
    {
        for (const auto & [column_name, hints] : columns)
            if (column_name == name)
                return &hints;
        return nullptr;
    }

    ChunkInfo::Ptr clone() const override { return std::make_shared<ChunkHints>(*this); }

    /// The hints of the rows of both chunks.
    ChunkInfo::Ptr merge(const ChunkInfo::Ptr & right) const override;
};

/// Which hints of the input chunks of an expression hold for its output chunks:
/// the hints of the columns that the expression passes as they are, possibly renamed.
class ChunkHintsMapping
{
public:
    explicit ChunkHintsMapping(const ActionsDAG & actions);

    /// Replaces the hints of the chunk with the hints of the output columns.
    void apply(Chunk & chunk);

private:
    /// The names of the passed columns in the input and in the output.
    VectorWithMemoryTracking<std::pair<String, String>> passed_columns;

    /// The chunks of a data part share the hints, and so do the mapped ones.
    std::shared_ptr<const ChunkHints> last_input;
    std::shared_ptr<ChunkHints> last_output;
};

}
