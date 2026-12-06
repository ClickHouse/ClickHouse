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

/// The value sizes of `columns` when all of them have a size that the packed key layout supports, and their sum.
std::optional<std::pair<Sizes, size_t>> fixedKeySizes(const ColumnRawPtrs & columns)
{
    Sizes sizes;
    size_t total = 0;
    for (const IColumn * column : columns)
    {
        if (!column->isFixedAndContiguous())
            return {};
        const size_t size = column->sizeOfValueIfFixed();
        if (size != 1 && size != 2 && size != 4 && size != 8 && size != 16)
            return {};
        sizes.push_back(size);
        total += size;
    }
    return std::pair{std::move(sizes), total};
}

/// The rows of `selector` that go into the hash table, in ascending order.
PODArray<UInt32> keptRows(const ScatteredBlock::Selector & selector, ConstNullMapPtr null_map, const JoinCommon::JoinMask & join_mask)
{
    PODArray<UInt32> rows;
    rows.reserve(selector.size());
    const auto keep = [&](size_t row)
    {
        if (!join_mask.isRowFiltered(row) && !(null_map && (*null_map)[row]))
            rows.push_back(static_cast<UInt32>(row));
    };
    if (selector.isContinuousRange())
    {
        const auto [begin, end] = selector.getRange();
        for (size_t row = begin; row < end; ++row)
            keep(row);
    }
    else
    {
        for (const auto row : selector.getIndexes().getData())
            keep(row);
    }
    return rows;
}

}

/// Packed keys, laid out as `packFixedBatch` lays them out, so a key of one row equals the key of the same values from a
/// whole block.
template <typename Key>
class EqualRowGroups::BlockKeys
{
public:
    BlockKeys(const ColumnRawPtrs & columns_, Sizes sizes_) : columns(columns_), sizes(std::move(sizes_)) {}

    [[nodiscard]] Key key(size_t row) const { return packFixedLongestFirst<Key>(row, columns.size(), columns, sizes); }

    /// The keys of the ascending `rows`, at the same positions.
    std::span<const Key> keys(std::span<const UInt32> rows)
    {
        packFixedBatch(columns.size(), columns, sizes, block_keys);
        /// Ascending rows of the block, as many as the block has, are all of its rows.
        if (rows.size() == block_keys.size())
            return block_keys;
        row_keys.resize(rows.size());
        for (size_t i = 0; i < rows.size(); ++i)
            row_keys[i] = block_keys[rows[i]];
        return row_keys;
    }

private:
    const ColumnRawPtrs & columns;
    Sizes sizes;
    PaddedPODArray<Key> block_keys;
    PaddedPODArray<Key> row_keys;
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

    std::span<const std::string_view> keys(std::span<const UInt32> rows)
    {
        row_keys.resize(rows.size());
        for (size_t i = 0; i < rows.size(); ++i)
            row_keys[i] = key(rows[i]);
        return row_keys;
    }

private:
    const ColumnRawPtrs & columns;
    Arena arena;
    PaddedPODArray<std::string_view> row_keys;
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
    auto fixed = fixedKeySizes(columns);
    if (fixed && fixed->second <= sizeof(UInt64))
    {
        std::call_once(packed64_once, [this] { packed64_groups = std::make_unique<Groups<UInt64>>(); });
        BlockKeys<UInt64> keys(columns, std::move(fixed->first));
        return addBlockImpl(*packed64_groups, keys, selector, block_rows, block_no, null_map, join_mask, next_member);
    }
    if (fixed && fixed->second <= sizeof(UInt128))
    {
        std::call_once(packed128_once, [this] { packed128_groups = std::make_unique<Groups<UInt128>>(); });
        BlockKeys<UInt128> keys(columns, std::move(fixed->first));
        return addBlockImpl(*packed128_groups, keys, selector, block_rows, block_no, null_map, join_mask, next_member);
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
    AddedBlock result;
    if (selector.size() > 4 * sample_rows)
    {
        /// A prefix of the block would not do: in sorted rows the first rows can all differ while most rows of the block have
        /// an equal row. A fixed seed, so a query groups the same blocks on every run.
        pcg64 random(selector.size());
        std::vector<UInt32> sample;
        std::vector<Key> sample_keys;
        sample.reserve(sample_rows);
        sample_keys.reserve(sample_rows);
        for (size_t i = 0; i < sample_rows; ++i)
        {
            const size_t row = selector[random() % selector.size()];
            if (join_mask.isRowFiltered(row) || (null_map && (*null_map)[row]))
                continue;
            sample.push_back(static_cast<UInt32>(row));
            sample_keys.push_back(keys.key(row));
        }
        if (!hasEqualRows(groups, std::span<const UInt32>(sample), std::span<const Key>(sample_keys), block_no, result.shared_bytes))
            return result;
    }

    const PODArray<UInt32> rows = keptRows(selector, null_map, join_mask);
    const std::span<const Key> row_keys = keys.keys(rows);

    /// Allocated before the rows start groups: a later block adds its rows to the groups through it.
    next_member.assign(block_rows, NO_MEMBER);
    result.block_bytes = next_member.allocated_bytes();
    auto insert_mask = ColumnUInt8::create(block_rows, static_cast<UInt8>(0));
    if (addRows(groups, rows, row_keys, block_no, next_member, insert_mask->getData(), result.shared_bytes) != 0)
        result.insert_mask = std::move(insert_mask);
    return result;
}

template <typename Key>
bool EqualRowGroups::hasEqualRows(
    Groups<Key> & groups, std::span<const UInt32> rows, std::span<const Key> keys, UInt32 block_no, size_t & shared_bytes)
{
    /// The sample can take a row twice.
    HashMapWithSavedHash<Key, UInt32> sampled_rows;
    for (size_t i = 0; i < rows.size(); ++i)
    {
        typename HashMapWithSavedHash<Key, UInt32>::LookupResult sampled = nullptr;
        bool inserted = false;
        sampled_rows.emplace(keys[i], sampled, inserted);
        if (inserted)
            sampled->getMapped() = rows[i];
        else if (sampled->getMapped() != rows[i])
            return true;
    }

    /// A row equal to a row of an earlier block. The rows of the sample are kept for the next blocks, which find equal rows
    /// this way when no block has equal rows of its own.
    bool found = false;
    forEachShard(keys, [&](auto & shard, size_t i, size_t hash)
    {
        typename Groups<Key>::Map::LookupResult group = nullptr;
        bool inserted = false;
        emplace(shard, keys[i], hash, group, inserted);
        if (inserted)
            group->getMapped() = {.first_row = RowRef(block_no, rows[i]).encode(), .next = nullptr};
        else
            found |= refWordBlockNo(group->getMapped().first_row) != block_no;
    }, groups, shared_bytes);
    return found;
}

template <typename Key>
size_t EqualRowGroups::addRows(
    Groups<Key> & groups,
    std::span<const UInt32> rows,
    std::span<const Key> keys,
    UInt32 block_no,
    PODArray<UInt64> & next_member,
    IColumn::Filter & insert_flags,
    size_t & shared_bytes)
{
    size_t members = 0;
    forEachShard(keys, [&](auto & shard, size_t i, size_t hash)
    {
        const UInt32 row = rows[i];
        const UInt64 ref = RowRef(block_no, row).encode();
        typename Groups<Key>::Map::LookupResult group = nullptr;
        bool inserted = false;
        emplace(shard, keys[i], hash, group, inserted);
        Group & mapped = group->getMapped();
        /// A row of a sample has no place in `next_member`, so an equal row of a grouped block starts the group instead.
        if (inserted || !mapped.next)
        {
            mapped = {.first_row = ref, .next = &next_member[row]};
            insert_flags[row] = 1;
            return;
        }
        /// Other build streams write to the `next_member` of the first row only under the lock of this shard.
        next_member[row] = *mapped.next;
        *mapped.next = ref;
        ++members;
    }, groups, shared_bytes);
    return members;
}

template <typename Key, typename Func>
void EqualRowGroups::forEachShard(std::span<const Key> keys, Func && func, Groups<Key> & groups, size_t & shared_bytes) const
{
    using Hash = typename Groups<Key>::Hash;
    const auto for_shard = [&](size_t shard_index, auto && for_each_key)
    {
        auto & shard = groups.shards[shard_index];
        std::lock_guard lock(shard.mutex);
        const size_t bytes_before = shard.arena.allocatedBytes() + shard.groups.getBufferSizeInBytes();
        for_each_key([&](size_t i, size_t hash) { func(shard, i, hash); });
        shared_bytes += shard.arena.allocatedBytes() + shard.groups.getBufferSizeInBytes() - bytes_before;
    };

    if (num_shards == 1)
    {
        for_shard(0, [&](auto && call)
        {
            for (size_t i = 0; i < keys.size(); ++i)
                call(i, Hash()(keys[i]));
        });
        return;
    }

    PODArray<size_t> hashes(keys.size());
    std::array<PODArray<UInt32>, MAX_SHARDS> shard_keys;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        hashes[i] = Hash()(keys[i]);
        shard_keys[shardOf(hashes[i])].push_back(static_cast<UInt32>(i));
    }
    for (size_t shard_index = 0; shard_index < num_shards; ++shard_index)
    {
        if (!shard_keys[shard_index].empty())
            for_shard(shard_index, [&](auto && call) { for (const UInt32 i : shard_keys[shard_index]) call(i, hashes[i]); });
    }
}

template <typename Key>
void EqualRowGroups::emplace(
    typename Groups<Key>::Shard & shard,
    const Key & key,
    size_t hash,
    typename Groups<Key>::Map::LookupResult & group,
    bool & inserted)
{
    if constexpr (!Groups<Key>::packed)
        shard.groups.emplace(ArenaKeyHolder{key, shard.arena}, group, inserted, hash);
    else
        shard.groups.emplace(key, group, inserted, hash);
}

bool FirstEqualRows::isFirst(UInt64 match_word, size_t row)
{
    if (!found_equal_rows && checks >= checks_without_equal_rows)
        return true;
    ++checks;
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
    {
        arena.rollback(size);
        found_equal_rows = true;
    }
    return inserted;
}

}
