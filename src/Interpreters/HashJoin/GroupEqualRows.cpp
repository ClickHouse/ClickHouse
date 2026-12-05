#include <Interpreters/HashJoin/GroupEqualRows.h>

#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/Arena.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/RowRefs.h>

#include <pcg_random.hpp>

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

namespace
{

/// Grouping costs about as much as inserting the rows into the hash table, so a large block is grouped only when a sample of
/// this many rows finds equal rows.
constexpr size_t sample_rows = 1024;

/// The value sizes of `columns` when all of them have a fixed size and fit into a `UInt128` together.
std::optional<Sizes> fixedKeySizes(const ColumnRawPtrs & columns)
{
    Sizes sizes;
    size_t total = 0;
    for (const IColumn * column : columns)
    {
        if (!column->isFixedAndContiguous())
            return {};
        sizes.push_back(column->sizeOfValueIfFixed());
        total += sizes.back();
    }
    if (total > sizeof(UInt128))
        return {};
    return sizes;
}

}

template <>
class EqualRowGroups::BlockKeys<UInt128>
{
public:
    BlockKeys(const ColumnRawPtrs & columns_, Sizes sizes_) : columns(columns_), sizes(std::move(sizes_)) {}
    UInt128 key(size_t row) { return packFixed<UInt128>(row, columns.size(), columns, sizes); }

private:
    const ColumnRawPtrs & columns;
    Sizes sizes;
};

template <>
class EqualRowGroups::BlockKeys<std::string_view>
{
public:
    explicit BlockKeys(const ColumnRawPtrs & columns_) : columns(columns_) {}
    /// Points into an arena of the block. A group copies the bytes of its first row to its own arena.
    std::string_view key(size_t row)
    {
        const char * begin = nullptr;
        size_t size = 0;
        for (const IColumn * column : columns)
            size += column->serializeValueIntoArena(row, arena, begin, /*settings=*/nullptr).size();
        return {begin, size};
    }

private:
    const ColumnRawPtrs & columns;
    Arena arena;
};

EqualRowGroups::AddedBlock EqualRowGroups::addBlock(
    const ColumnRawPtrs & columns,
    const ScatteredBlock::Selector & selector,
    size_t block_rows,
    UInt32 block_no,
    ConstNullMapPtr null_map,
    const JoinCommon::JoinMask & join_mask,
    PODArray<UInt64> & next_member)
{
    if (auto sizes = fixedKeySizes(columns))
    {
        std::call_once(fixed_once, [this] { fixed_groups = std::make_unique<Groups<UInt128>>(); });
        BlockKeys<UInt128> keys(columns, std::move(*sizes));
        return addBlockImpl(*fixed_groups, keys, selector, block_rows, block_no, null_map, join_mask, next_member);
    }
    std::call_once(serialized_once, [this] { serialized_groups = std::make_unique<Groups<std::string_view>>(); });
    BlockKeys<std::string_view> keys(columns);
    return addBlockImpl(*serialized_groups, keys, selector, block_rows, block_no, null_map, join_mask, next_member);
}

template <typename Key>
EqualRowGroups::AddedBlock EqualRowGroups::addBlockImpl(
    Groups<Key> & groups,
    BlockKeys<Key> & keys,
    const ScatteredBlock::Selector & selector,
    size_t block_rows,
    UInt32 block_no,
    ConstNullMapPtr null_map,
    const JoinCommon::JoinMask & join_mask,
    PODArray<UInt64> & next_member)
{
    std::vector<Row<Key>> rows;
    const auto add_row = [&](size_t row)
    {
        if (join_mask.isRowFiltered(row) || (null_map && (*null_map)[row]))
            return;
        const Key key = keys.key(row);
        rows.push_back({key, typename Groups<Key>::Hash()(key), static_cast<UInt32>(row)});
    };

    AddedBlock result;
    if (selector.size() > 4 * sample_rows)
    {
        /// A prefix of the block would not do: in sorted rows the first rows can all differ while most rows of the block have
        /// an equal row. A fixed seed, so a query groups the same blocks on every run.
        pcg64 random(selector.size());
        rows.reserve(sample_rows);
        for (size_t i = 0; i < sample_rows; ++i)
            add_row(selector[random() % selector.size()]);
        if (!hasEqualRows(groups, rows, block_no, result.added_bytes))
            return result;
        rows.clear();
    }

    rows.reserve(selector.size());
    for (const size_t row : selector)
        add_row(row);

    /// Allocated before the rows start groups: a later block adds its rows to the groups through it.
    next_member.assign(block_rows, NO_MEMBER);
    result.added_bytes += next_member.allocated_bytes();
    auto insert_mask = ColumnUInt8::create(block_rows, static_cast<UInt8>(0));
    if (addRows(groups, rows, block_no, next_member, insert_mask->getData(), result.added_bytes) != 0)
        result.insert_mask = std::move(insert_mask);
    return result;
}

template <typename Key>
bool EqualRowGroups::hasEqualRows(Groups<Key> & groups, const std::vector<Row<Key>> & rows, UInt32 block_no, size_t & added_bytes)
{
    /// The sample can take a row twice.
    HashMapWithSavedHash<Key, UInt32> sampled_rows;
    for (const auto & row : rows)
    {
        typename HashMapWithSavedHash<Key, UInt32>::LookupResult sampled = nullptr;
        bool inserted = false;
        sampled_rows.emplace(row.key, sampled, inserted, row.hash);
        if (inserted)
            sampled->getMapped() = row.row;
        else if (sampled->getMapped() != row.row)
            return true;
    }

    /// A row equal to a row of an earlier block. The rows of the sample are kept for the next blocks, which find equal rows
    /// this way when no block has equal rows of its own.
    bool found = false;
    forEachShard(rows, [&](auto & shard, const Row<Key> & row)
    {
        typename Groups<Key>::Map::LookupResult group = nullptr;
        bool inserted = false;
        emplace(shard, row, group, inserted);
        if (inserted)
            group->getMapped() = {.first_row = RowRef(block_no, row.row).encode(), .next = nullptr};
        else
            found |= refWordBlockNo(group->getMapped().first_row) != block_no;
    }, groups, added_bytes);
    return found;
}

template <typename Key>
size_t EqualRowGroups::addRows(
    Groups<Key> & groups,
    const std::vector<Row<Key>> & rows,
    UInt32 block_no,
    PODArray<UInt64> & next_member,
    IColumn::Filter & insert_flags,
    size_t & added_bytes)
{
    size_t members = 0;
    forEachShard(rows, [&](auto & shard, const Row<Key> & row)
    {
        const UInt64 ref = RowRef(block_no, row.row).encode();
        typename Groups<Key>::Map::LookupResult group = nullptr;
        bool inserted = false;
        emplace(shard, row, group, inserted);
        Group & mapped = group->getMapped();
        /// A row of a sample has no place in `next_member`, so an equal row of a grouped block starts the group instead.
        if (inserted || !mapped.next)
        {
            mapped = {.first_row = ref, .next = &next_member[row.row]};
            insert_flags[row.row] = 1;
            return;
        }
        /// Other build streams write to the `next_member` of the first row only under the lock of this shard.
        next_member[row.row] = *mapped.next;
        *mapped.next = ref;
        ++members;
    }, groups, added_bytes);
    return members;
}

template <typename Key, typename Func>
void EqualRowGroups::forEachShard(const std::vector<Row<Key>> & rows, Func && func, Groups<Key> & groups, size_t & added_bytes)
{
    std::array<std::vector<UInt32>, NUM_SHARDS> shard_rows;
    for (size_t i = 0; i < rows.size(); ++i)
        shard_rows[shardOf(rows[i].hash)].push_back(static_cast<UInt32>(i));

    for (size_t shard_index = 0; shard_index < NUM_SHARDS; ++shard_index)
    {
        if (shard_rows[shard_index].empty())
            continue;
        auto & shard = groups.shards[shard_index];
        std::lock_guard lock(shard.mutex);
        const size_t bytes_before = shard.arena.allocatedBytes() + shard.groups.getBufferSizeInBytes();
        for (const UInt32 i : shard_rows[shard_index])
            func(shard, rows[i]);
        added_bytes += shard.arena.allocatedBytes() + shard.groups.getBufferSizeInBytes() - bytes_before;
    }
}

template <typename Key>
void EqualRowGroups::emplace(
    typename Groups<Key>::Shard & shard,
    const Row<Key> & row,
    typename Groups<Key>::Map::LookupResult & group,
    bool & inserted)
{
    if constexpr (std::is_same_v<Key, std::string_view>)
        shard.groups.emplace(ArenaKeyHolder{row.key, shard.arena}, group, inserted, row.hash);
    else
        shard.groups.emplace(row.key, group, inserted, row.hash);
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
