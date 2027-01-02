#pragma once

#include <algorithm>
#include <memory>
#include <optional>

#include <base/types.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TypeId.h>
#include <Interpreters/AggregateDescription.h>

/// The aggregations whose aggregate functions depend on only some rows of their groups, which lets a frozen
/// producer combine several misses of a key into one record (see `AdaptiveRowSelection`): which aggregates
/// qualify, and the ranks by which the producer finds the best of their rows. A selection that compares
/// arguments compares the rows with `AdaptiveRowArguments`.

namespace DB
{

class IColumn;

/// The most ordering groups whose best rows a record keeps (see `AdaptiveRowSelection`). The kernel compares
/// the ranks of every row that combines in every group, and an aggregation that selects the best row by more
/// columns or directions compares the aggregates of the further ones. A record's divergence byte has a bit for
/// each sharing slot, a slot of a set other than its base (see `AdaptiveArgumentLayout`), and the slots of a
/// set other than its base are at most one fewer than the groups, so 9 groups fill the byte (see
/// `Aggregator::Aggregator`).
inline constexpr size_t adaptive_max_ordering_groups = 9;

/// The rows of their groups on which the aggregate functions of an aggregation depend, which lets a frozen
/// producer combine the misses of a key into the tail of its partition (see `AdaptivePartitionTails`) instead
/// of staging a record per miss. A record keeps a row of the misses it stands for in each of its slots, one
/// per ordering group or one when there is none, and, when the aggregation has a `count`, their number, its
/// multiplicity (see `AdaptiveArgumentLayout::multiplicity_offset`). An aggregate of an ordering group reads
/// the row of its group's slot, and every other aggregate any row of the record: the one that the fields of
/// its arguments hold (see `AdaptiveArgumentLayout`). Each aggregate decides on its own whether a record may
/// take another miss of its key, by the rows its function depends on (see
/// `IAggregateFunction::getRowSelection`), and the record takes the miss when every aggregate agrees. So for
/// every aggregate, adding the row of its slot, and for a `count` the multiplicity, gives the state that
/// adding every row of the record gives:
///
/// - A `count` counts the miss in the multiplicity.
/// - An aggregate that depends on any one row of its group, such as `any`, takes any miss.
/// - An aggregate of an ordering group, which selects the best row of its group by the group's ordering
///   column and direction, takes any miss, and the group's slot moves to the miss's row when that row is
///   better.
/// - A compared aggregate takes a miss only when its arguments have the bytes of the record's rows: a
///   function that ignores the repeats of a row, such as `uniq`, and a function that selects the best row by
///   a column without an integer rank, or beyond `adaptive_max_ordering_groups` groups.
///
/// For example, under `argMax(a, t), argMin(b, t), uniq(x), count()` the misses A(t=5, x=1), A(t=9, x=1),
/// A(t=3, x=1) stage one record of the multiplicity 3, whose slot of `argMax` holds the row with `t = 9` and
/// whose slot of `argMin` holds the row with `t = 3`, and a miss A(t=7, x=2) then stages a record of its own.
/// A compared aggregate compares all its arguments, so every row of a record has the same bytes in the
/// compared arguments, and a compared function that selects the best row keeps the earlier row on a tie. See
/// `Aggregator::executeFrozenImpl`.
struct AdaptiveRowSelection
{
    /// The aggregates that select the best row of their group by one ordering column in one direction:
    /// `argMax(x, ts)` and `max(ts)` keep the row with the largest `ts`, and `argMin(x, ts)` and `min(ts)`
    /// the row with the smallest. The earlier row stays on a tie, as in `argMax`.
    struct OrderingGroup
    {
        /// An aggregate of the group and its argument that reads the ordering column.
        size_t aggregate = 0;
        size_t argument = 0;
        /// Whether the best row has the largest ordering value, or the smallest.
        bool largest = true;
        /// The ordering column whose ranks the group reads (see `ordering_columns`), and whether it reads
        /// them complemented, because its direction is not that of the column's ranks.
        size_t column = 0;
        bool complemented = false;
    };

    /// A column by which ordering groups select their best rows: one of the largest values, one of the
    /// smallest, or both, which share its ranks (see `AdaptiveRowSelectionRanks`). An aggregate argument that
    /// reads it, its type, and the direction of its ranks, that of its first group.
    struct OrderingColumn
    {
        size_t aggregate = 0;
        size_t argument = 0;
        TypeIndex type = TypeIndex::Nothing;
        bool largest = true;
    };

    /// The ordering groups, at most `adaptive_max_ordering_groups`, in the query order of their first
    /// aggregates. Group `g` owns slot `g` of the records.
    VectorWithMemoryTracking<OrderingGroup> ordering_groups;
    /// The ordering columns, in the order of their first groups. Group 0 is the first group of column 0, so
    /// it reads the ranks as they are.
    VectorWithMemoryTracking<OrderingColumn> ordering_columns;
    /// The slot of each aggregate of an ordering group, its group's, and none for the other aggregates.
    VectorWithMemoryTracking<std::optional<size_t>> aggregate_slots;
    /// The `count` aggregates, in query order.
    VectorWithMemoryTracking<size_t> count_aggregates;
    /// The aggregates whose arguments a miss repeats to combine, in query order.
    VectorWithMemoryTracking<size_t> compared_aggregates;
    /// Whether adding a row to the states takes as many comparisons as combining it.
    bool updates_by_comparison = true;

    /// The comparisons that combining a row takes, or 0 when they save more work than they cost.
    [[nodiscard]] size_t comparisonsPerRow(bool key_is_fixed_width) const
    {
        /// Repeated rows of a fixed-width key are found in a vectorized loop (see `AdaptiveMissCombiner::collapsesRepeats`).
        const bool marks_repeated_rows = key_is_fixed_width && ordering_groups.empty() && !countsRows();
        return updates_by_comparison && !marks_repeated_rows ? ordering_groups.size() + compared_aggregates.size() : 0;
    }

    /// Whether a record carries the number of rows it stands for, which a `count` needs.
    [[nodiscard]] bool countsRows() const { return !count_aggregates.empty(); }

    /// Whether a miss combines only into a record whose rows it repeats in the compared arguments.
    [[nodiscard]] bool compares() const { return !compared_aggregates.empty(); }

    /// Whether aggregate `aggregate` is compared.
    [[nodiscard]] bool compares(size_t aggregate) const
    {
        return std::ranges::find(compared_aggregates, aggregate) != compared_aggregates.end();
    }
};

/// The row selection of `aggregates`, or null when an aggregate depends on every row of its group or compares
/// arguments of a type that does not compare by its bytes (see `AdaptiveRowArguments::comparesType`). An
/// ordering group is the pair of an ordering column and a direction by which an aggregate selects the best
/// row, when the column has a type stored as an integer of up to 64 bits: an integer, `Enum`, `IPv4`, date,
/// time, interval, `Decimal32` or `Decimal64`. Each aggregate function states which rows its result depends
/// on (see `IAggregateFunction::getRowSelection`), so another function joins by stating it. The caller
/// guarantees that every aggregate has its arguments.
std::unique_ptr<const AdaptiveRowSelection> adaptiveRowSelectionOf(const BoundAggregates & aggregates);

bool isRowSelectionOrderingType(TypeIndex type);

/// Fills `images[i]` with the value of `column`, of type `type`, at `rows[i]`, or at `i` when `rows` is null, as an
/// `Int64` in the same order. The caller guarantees that `isRowSelectionOrderingType(type)` holds.
void fillOrderedImages(TypeIndex type, const IColumn & column, const UInt32 * rows, size_t size, Int64 * images);

Int64 orderedImageAt(TypeIndex type, const IColumn & column, size_t row);

/// The ranks of a block's rows in one ordering column of a row selection, which its ordering groups share
/// (see `AdaptiveRowSelection::ordering_columns`), filled as far as a kernel asks for them. A block whose
/// misses neither look the tails of their partitions up nor repeat the previous miss compares no rows, so it
/// needs no ranks and allocates none (see `AdaptiveRunCombiner`). A block that goes through the tails only
/// for its first rows needs only theirs, and a block whose repeats are rare only the chunks of its repeats.
/// So a block ranks a prefix of its rows while its tails are open (see `rankUpTo`) and then, once they close,
/// the chunks of later rows (see `rankChunkOf`). The tails close within a block and open only at the start of
/// one, so no prefix follows a chunk.
///
/// The rank of a row is its value of the column, mapped to an `Int64` that is larger for the row that the
/// column's ranks prefer. The ranks follow the values for a column of the largest and run against them for
/// a column of the smallest, and equal values get equal ranks, so the best of several rows is their first
/// row of the largest rank. For example, the values 5, 9, 9 of `max` rank as 5, 9, 9, so the best row is the
/// second; of `min`, as -6, -10, -10, so the best row is the first. The complement reverses the order
/// exactly, so the column's group of the other direction reads the ranks complemented (see
/// `AdaptiveRowSelection::OrderingGroup::complemented`). The column may be `Sparse`, because an aggregate of
/// one argument, such as `max(ts)`, keeps a sparse argument as it is.
class AdaptiveRowSelectionRanks
{
public:
    /// The rows of a chunk that `rankChunkOf` ranks: the block's rows fall into chunks of this many rows,
    /// counted from row 0.
    static constexpr size_t chunk_rows = 1024;

    /// Starts a block: the ranks are those of the rows from `row_begin_` to `row_end_` of `column_`, an
    /// instance of `ordering_`. The caller guarantees that both outlive the block.
    void startBlock(const AdaptiveRowSelection::OrderingColumn & ordering_, const IColumn & column_, size_t row_begin_, size_t row_end_)
    {
        ordering = &ordering_;
        column = &column_;
        row_end = row_end_;
        ranked_end = row_begin_;
        ranked_chunks.clear();
    }

    /// Ranks the rows of the block before `end` that are not ranked yet.
    void rankUpTo(size_t end)
    {
        if (ranked_end < end)
        {
            chassert(ranked_chunks.empty());
            fill(ranked_end, end);
            ranked_end = end;
        }
    }

    /// Ranks all the rows of the block that are not ranked yet.
    void rankAll() { rankUpTo(row_end); }

    /// Ranks the rows of the chunk that holds `row` that are not ranked yet.
    void rankChunkOf(size_t row)
    {
        if (row < ranked_end)
            return;
        const size_t chunk = row / chunk_rows;
        if (chunk < ranked_chunks.size() && ranked_chunks[chunk])
            return;
        rankChunk(chunk);
    }

    /// The ranks, indexed by row, which hold the ranks of the rows that are ranked. The pointer is valid
    /// once a row of the block is ranked, and stays the same through the block.
    [[nodiscard]] const Int64 * data() const { return ranks.data(); }

private:
    /// Ranks the rows of chunk `chunk` that are not ranked yet, and marks the chunk ranked.
    void rankChunk(size_t chunk);
    /// Ranks the rows from `begin` to `end`.
    void fill(size_t begin, size_t end);

    const AdaptiveRowSelection::OrderingColumn * ordering = nullptr;
    const IColumn * column = nullptr;
    size_t row_end = 0;
    /// The rows of the block before `ranked_end` are ranked, and so are the rows of the chunks that
    /// `ranked_chunks` marks.
    size_t ranked_end = 0;
    PaddedPODArray<UInt8> ranked_chunks;
    PaddedPODArray<Int64> ranks;
};

}
