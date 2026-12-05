#include <Interpreters/HashJoin/GroupEqualRows.h>

#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashMap.h>

#include <cstring>

namespace DB
{

bool canCompareRowsByBytes(const DataTypePtr & type)
{
    const DataTypePtr value_type = removeLowCardinalityAndNullable(type);
    return value_type->isValueRepresentedByNumber() || isStringOrFixedString(value_type);
}

void appendColumnsToCompare(const ColumnPtr & column, Columns & columns)
{
    ColumnPtr full_column = removeSpecialRepresentations(column->convertToFullColumnIfConst())->convertToFullColumnIfLowCardinality();
    if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(full_column.get()))
    {
        columns.push_back(nullable_column->getNullMapColumnPtr());
        columns.push_back(nullable_column->getNestedColumnPtr());
        return;
    }
    columns.push_back(std::move(full_column));
}

ColumnPtr groupEqualRows(
    const ColumnRawPtrs & columns,
    const ScatteredBlock::Selector & selector,
    size_t block_rows,
    ConstNullMapPtr null_map,
    const JoinCommon::JoinMask & join_mask,
    PODArray<UInt32> & next_group_member)
{
    auto insert_mask = ColumnUInt8::create(block_rows, static_cast<UInt8>(0));
    auto & insert_flags = insert_mask->getData();
    PODArray<UInt32> next_member(block_rows, StoredBlock::NO_GROUP_MEMBER);

    /// Equal bytes give equal results in every deterministic filter. A comparison of values would not be enough: `-0.` and
    /// `0.` are equal values, but `1 / x > 0` is true only for one of them.
    Arena arena;
    HashMapWithSavedHash<std::string_view, UInt32> first_rows;
    size_t grouped_rows = 0;
    for (const size_t row : selector)
    {
        if (join_mask.isRowFiltered(row) || (null_map && (*null_map)[row]))
            continue;

        ++grouped_rows;

        const char * begin = nullptr;
        size_t size = 0;
        for (const IColumn * column : columns)
            size += column->serializeValueIntoArena(row, arena, begin, /*settings=*/nullptr).size();

        HashMapWithSavedHash<std::string_view, UInt32>::LookupResult group = nullptr;
        bool inserted = false;
        first_rows.emplace(std::string_view(begin, size), group, inserted);
        if (inserted)
        {
            group->getMapped() = static_cast<UInt32>(row);
            insert_flags[row] = 1;
        }
        else
        {
            arena.rollback(size);
            const UInt32 first_row = group->getMapped();
            next_member[row] = next_member[first_row];
            next_member[first_row] = static_cast<UInt32>(row);
        }
    }

    if (first_rows.size() == grouped_rows)
        return nullptr;

    next_group_member = std::move(next_member);
    return insert_mask;
}

bool FirstEqualRows::isFirst(UInt64 match_word, size_t row)
{
    const char * begin = nullptr;
    char * word_place = arena.allocContinue(sizeof(match_word), begin);
    memcpy(word_place, &match_word, sizeof(match_word));
    size_t size = sizeof(match_word);
    for (const auto & column : columns)
        size += column->serializeValueIntoArena(row, arena, begin, /*settings=*/nullptr).size();

    HashSetWithSavedHash<std::string_view>::LookupResult found = nullptr;
    bool inserted = false;
    seen_rows.emplace(std::string_view(begin, size), found, inserted);
    if (!inserted)
        arena.rollback(size);
    return inserted;
}

}
