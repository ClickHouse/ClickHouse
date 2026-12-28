#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/Range.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/VectorWithMemoryTracking.h>

#include <array>
#include <optional>

namespace DB
{

/// Evaluates a `KeyCondition` on many single marks of the primary index at once.
///
/// The result for a mark is the one `KeyCondition::checkInRange` (the sparse overload) gives for the range between the index
/// rows of this mark and of the next one. That function compares `Field`s, which costs about 100 ns per mark. Here every atom
/// is a loop over the native values of the index column. Debug builds compare the results, see `markRangesFromPKRange`.
///
/// Only conditions made of ranges and sets over native integer columns (also `Date`, `DateTime`, `Enum`, ...) are supported.
/// The columns of the key that the condition does not use can have any type.
class KeyConditionOnMarks
{
public:
    /// With at most this many marks, it costs less to check all of them than to split the range and check the subranges.
    static constexpr size_t max_marks = 512;

    /// `index_columns` are the columns of the primary index loaded in memory, up to the last one the condition uses.
    /// `used_key_indices` are the key columns the condition uses that are loaded or have known bounds, `key_types` the types of
    /// all key columns.
    /// `key_bounds` are the known bounds of the key columns, see `KeyCondition::checkInRange`.
    /// Returns nullopt if the condition is not supported.
    static std::optional<KeyConditionOnMarks> tryCreate(
        const KeyCondition & condition,
        Columns index_columns,
        const std::vector<size_t> & used_key_indices,
        const DataTypes & key_types,
        const Hyperrectangle & key_bounds);

    /// Fills one byte per mark, for `count` marks from `first_mark`. The index must have the row `first_mark + count`.
    /// Without `need_can_be_false`, the values of `can_be_false` have no meaning.
    void check(size_t first_mark, size_t count, bool need_can_be_false, UInt8 * can_be_true, UInt8 * can_be_false) const;

private:
    static constexpr size_t block_size = 64;

    /// Wide enough for any native integer, one more or less than it, and the infinities.
    using Value = Int128;
    using Mask = std::array<UInt8, block_size>;

    enum class ElementKind : UInt8
    {
        Range,
        Set,
        Constant,
        Not,
        And,
        Or,
    };

    /// An element of the RPN. A negated atom is an atom and `Not`.
    struct Element
    {
        ElementKind kind = ElementKind::Constant;
        size_t key_column = 0;
        /// The closed range of `Range`.
        Value min = 0;
        Value max = 0;
        /// The sorted elements of `Set`, possibly with duplicates.
        ColumnPtr set_elements = nullptr;
        /// The atom cannot prove that all rows match.
        bool relaxed = false;
        /// The mask of `Constant`.
        BoolMask mask = {};
    };

    /// One end of the range of a key column: a constant, or the value in the index row of the mark or of the next mark.
    struct Bound
    {
        enum class Source : UInt8
        {
            Constant,
            ThisMark,
            NextMark,
        };
        Source source = Source::Constant;
        /// Added to the value of the index row: an open end is the closed one at the next integer inside of the range.
        Int8 shift = 0;
        Value constant = 0;
    };

    struct ColumnRange
    {
        Bound left;
        Bound right;
    };

    /// A part of the decomposition of a mark range, see `forAnySparseHyperrectangle`. The marks differ in the values only,
    /// so all marks whose boundaries share a prefix of the same length have the same hyperrectangles.
    using ColumnRanges = VectorWithMemoryTracking<ColumnRange>;

    struct Masks
    {
        Mask can_be_true;
        Mask can_be_false;
    };

    /// The state of the evaluation of up to `block_size` marks.
    struct Block
    {
        size_t first_mark = 0;
        size_t count = 0;
        UInt8 * can_be_true = nullptr;
        UInt8 * can_be_false = nullptr;
        /// `prefix_equal[k][i]`: whether the boundaries of the mark `i` have the same values in the first `k` columns.
        VectorWithMemoryTracking<Mask> prefix_equal;
        VectorWithMemoryTracking<Masks> stack;
        ColumnRanges ranges;
    };

    KeyConditionOnMarks() = default;

    void checkBlock(Block & block) const;
    /// Removes the marks for which `block.ranges[key_column]` has no values.
    void excludeEmptyRanges(const Block & block, size_t key_column, Mask & applicable) const;
    /// Adds the masks of the condition in `block.ranges` to the result of the applicable marks.
    void checkInHyperrectangle(Block & block, const Mask & applicable) const;

    Columns columns;
    size_t num_key_columns = 0;
    /// The known bounds of every key column.
    ColumnRanges universe;
    /// Per key column: whether it is one of `used_key_indices`.
    VectorWithMemoryTracking<UInt8> used_columns;
    VectorWithMemoryTracking<Element> elements;
};

}
