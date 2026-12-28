#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/Range.h>
#include <Storages/MergeTree/GenericExclusionSearch.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/VectorWithMemoryTracking.h>

#include <array>
#include <optional>

namespace DB
{

/// Evaluates a `KeyCondition` for many single marks of the primary index at once, with loops over the native values of the
/// index. `KeyCondition::checkInRange` compares `Field`s, which costs about 100 ns per mark.
/// Only comparisons and `IN` for native integer columns (also `Date`, `DateTime`, `Enum`, ...) are supported.
class KeyConditionOnMarks
{
public:
    static constexpr size_t max_marks = max_marks_to_check;

    /// `index_columns` are the loaded columns of the primary index, up to the last one the condition uses, and `key_bounds`
    /// are the known bounds of the key columns. Returns nullopt if the condition is not supported.
    static std::optional<KeyConditionOnMarks>
    tryCreate(const KeyCondition & condition, Columns index_columns, const Hyperrectangle & key_bounds);

    /// Writes 0 or 1 for each of up to `max_marks` marks. The index must have the row `first_mark + count`.
    void check(size_t first_mark, size_t count, UInt8 * can_be_true, UInt8 * can_be_false);

private:
    /// Values are mapped to `Int64` in the same order.
    using Values = std::array<Int64, max_marks + 1>;
    using Mask = std::array<UInt8, max_marks>;

    struct Element
    {
        KeyCondition::RPNElement::Function function;
        size_t key_column = 0;
        /// The closed range of an atom, or its sorted set.
        Int64 min = 0;
        Int64 max = 0;
        ColumnPtr set = nullptr;
        bool relaxed = false;
    };

    struct UsedColumn
    {
        Values bound_min;
        Values bound_max;
        /// The values in the index rows, and the next larger and smaller integers (the ends of open ranges).
        Values values;
        Values next;
        Values previous;
    };

    /// The closed range of a key column for every mark.
    struct ColumnRange
    {
        const Int64 * min = nullptr;
        const Int64 * max = nullptr;
    };
    using ColumnRanges = VectorWithMemoryTracking<ColumnRange>;

    struct Masks
    {
        Mask can_be_true;
        Mask can_be_false;
    };

    /// Adds the masks of the condition in the hyperrectangle to the result of the marks in `applicable`.
    void checkInHyperrectangle(
        const ColumnRanges & ranges, const Mask & applicable, size_t count, UInt8 * can_be_true, UInt8 * can_be_false);

    Columns columns;
    size_t num_key_columns = 0;
    VectorWithMemoryTracking<Element> elements;
    /// Per loaded key column, only set if an atom uses it.
    VectorWithMemoryTracking<std::optional<UsedColumn>> used_columns;
    VectorWithMemoryTracking<Masks> stack;
};

}
