#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Interpreters/JoinUtils.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashSet.h>
#include <Common/PODArray.h>

namespace DB
{

/// Whether two values of `type` with equal bytes in the columns of `appendColumnsToCompare` give equal results in every
/// deterministic function. Types with a nested structure are excluded: they may hold values that their bytes do not show.
bool canCompareRowsByBytes(const DataTypePtr & type);

/// Appends the columns whose bytes identify the values of `column`. A `Nullable` column gives its null map and its nested
/// column: the serialization of a NULL has no nested value, but functions such as `assumeNotNull` read it.
void appendColumnsToCompare(const ColumnPtr & column, Columns & columns);

/// Groups the rows of `selector` that have the same bytes in all `columns`, for `StoredBlock::next_group_member`. Returns the
/// mask of the rows to insert into the hash table: the first row of each group. The rows that `join_mask` or `null_map` keep
/// out of the hash table are not grouped and stay out. Returns nullptr, and leaves `next_group_member` empty, when the block
/// has no equal rows, or when a random sample of a large block has none. The filter columns among `columns` must come from
/// `appendColumnsToCompare`.
ColumnPtr groupEqualRows(
    const ColumnRawPtrs & columns,
    const ScatteredBlock::Selector & selector,
    size_t block_rows,
    ConstNullMapPtr null_map,
    const JoinCommon::JoinMask & join_mask,
    PODArray<UInt32> & next_group_member);

/// Finds the left rows of a block that are equal to an earlier row: the same match word, so the same right rows, and the same
/// bytes in all `columns`. The `columns` must come from `appendColumnsToCompare`.
class FirstEqualRows
{
public:
    explicit FirstEqualRows(Columns columns_) : columns(std::move(columns_)) {}

    /// Whether no earlier call had the same `match_word` and the same bytes of `columns` in its row.
    bool isFirst(UInt64 match_word, size_t row);

private:
    Columns columns;
    Arena arena;
    HashSetWithSavedHash<std::string_view> seen_rows;
};

}
