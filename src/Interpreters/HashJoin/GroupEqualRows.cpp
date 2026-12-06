#include <Interpreters/HashJoin/GroupEqualRows.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/Arena.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/SipHash.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/RowRefs.h>

#include <pcg_random.hpp>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

bool canCompareRowsByBytes(const DataTypePtr & type)
{
    const DataTypePtr value_type = removeLowCardinalityAndNullable(type);
    return value_type->isValueRepresentedByNumber() || isStringOrFixedString(value_type);
}

RowsToCompare::RowsToCompare(const ColumnRawPtrs & columns)
{
    for (const IColumn * column : columns)
        add(*column, nullptr);
    value_hashes.resize(values.size());
}

namespace
{

/// The rows of the values for each row of the block, when `rows` maps the rows of the block to the rows of a column and
/// `inner_rows` maps the rows of that column to the rows of its values. Nullptr means that the rows are the same.
ColumnPtr composeRows(const ColumnPtr & rows, const ColumnPtr & inner_rows)
{
    if (!rows)
        return inner_rows;
    if (!inner_rows)
        return rows;
    return inner_rows->index(*rows, 0);
}

}

void RowsToCompare::add(const IColumn & column, ColumnPtr rows)
{
    if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
    {
        add(const_column->getDataColumn(), composeRows(rows, ColumnUInt8::create(const_column->size(), static_cast<UInt8>(0))));
    }
    else if (const auto * replicated = typeid_cast<const ColumnReplicated *>(&column))
    {
        add(*replicated->getNestedColumn(), composeRows(rows, replicated->getIndexesColumn()));
    }
    else if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
    {
        add(*low_cardinality->getDictionary().getNestedColumn(), composeRows(rows, low_cardinality->getIndexesPtr()));
    }
    else if (const auto * sparse = typeid_cast<const ColumnSparse *>(&column))
    {
        auto value_rows = ColumnUInt64::create(sparse->size());
        auto & data = value_rows->getData();
        for (size_t row = 0; row < data.size(); ++row)
            data[row] = sparse->getValueIndex(row);
        add(sparse->getValuesColumn(), composeRows(rows, std::move(value_rows)));
    }
    else if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        add(nullable->getNullMapColumn(), rows);
        add(nullable->getNestedColumn(), rows);
    }
    else
    {
        values.push_back({.column = &column, .rows = std::move(rows)});
    }
}

std::optional<std::pair<Sizes, size_t>> RowsToCompare::fixedSizes() const
{
    Sizes sizes;
    size_t total = 0;
    for (const auto & value : values)
    {
        if (!value.column->isFixedAndContiguous())
            return {};
        const size_t size = value.column->sizeOfValueIfFixed();
        if (size != 1 && size != 2 && size != 4 && size != 8 && size != 16)
            return {};
        sizes.push_back(size);
        total += size;
    }
    return std::pair{std::move(sizes), total};
}

const ColumnRawPtrs & RowsToCompare::fixedColumns()
{
    if (fixed_columns.empty())
    {
        for (const auto & value : values)
        {
            if (!value.rows)
            {
                fixed_columns.push_back(value.column);
                continue;
            }
            own_columns.push_back(value.column->index(*value.rows, 0));
            fixed_columns.push_back(own_columns.back().get());
        }
    }
    return fixed_columns;
}

UInt128 RowsToCompare::hash(size_t row)
{
    /// The hash of each value first, so that a value has the same hash in every representation of its column.
    SipHash hash;
    for (size_t i = 0; i < values.size(); ++i)
    {
        const IColumn & column = *values[i].column;
        if (!values[i].rows)
        {
            SipHash value_hash;
            column.updateHashWithValue(row, value_hash);
            hash.update(value_hash.get128());
            continue;
        }
        auto & hashes = value_hashes[i];
        if (hashes.empty())
        {
            hashes.resize(column.size());
            for (size_t value_row = 0; value_row < hashes.size(); ++value_row)
            {
                SipHash value_hash;
                column.updateHashWithValue(value_row, value_hash);
                hashes[value_row] = value_hash.get128();
            }
        }
        hash.update(hashes[values[i].rows->getUInt(row)]);
    }
    return hash.get128();
}

size_t RowsToCompare::serializeInto(size_t row, Arena & arena, const char *& begin) const
{
    size_t size = 0;
    for (size_t i = 0; i < values.size(); ++i)
        size += values[i].column->serializeValueIntoArena(valueRow(i, row), arena, begin, /*settings=*/nullptr).size();
    return size;
}

std::string_view RowsToCompare::serialize(size_t row, Arena & arena) const
{
    const char * begin = nullptr;
    const size_t size = serializeInto(row, arena, begin);
    return {begin, size};
}

bool RowsToCompare::equal(size_t row, size_t other_row)
{
    /// One range, which `Arena::rollback` can free: the arena can move a range to a new chunk while it grows.
    const char * begin = nullptr;
    const size_t size = serializeInto(row, compare_arena, begin);
    const size_t other_size = serializeInto(other_row, compare_arena, begin);
    const bool result = std::string_view(begin, size) == std::string_view(begin + size, other_size);
    compare_arena.rollback(size + other_size);
    return result;
}

bool RowsToCompare::equal(size_t row, std::string_view other_bytes)
{
    const char * begin = nullptr;
    const size_t size = serializeInto(row, compare_arena, begin);
    const bool result = std::string_view(begin, size) == other_bytes;
    compare_arena.rollback(size);
    return result;
}

namespace
{

/// Grouping costs about as much as inserting the rows into the hash table, so a large block is grouped only when a sample of
/// this many rows finds equal rows.
constexpr size_t sample_rows = 1024;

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

/// Whether two different rows of a sample have equal keys. The sample can take a row twice. Equal keys are enough here: the
/// sample only decides whether to group the block.
template <typename Key, typename Hash>
bool sampleHasEqualKeys(std::span<const UInt32> rows, std::span<const Key> keys)
{
    HashMapWithSavedHash<Key, UInt32, Hash> sampled_rows;
    for (size_t i = 0; i < rows.size(); ++i)
    {
        typename HashMapWithSavedHash<Key, UInt32, Hash>::LookupResult sampled = nullptr;
        bool inserted = false;
        sampled_rows.emplace(keys[i], sampled, inserted);
        if (inserted)
            sampled->getMapped() = rows[i];
        else if (sampled->getMapped() != rows[i])
            return true;
    }
    return false;
}

}

/// Packed keys, laid out as `packFixedBatch` lays them out, so a key of one row equals the key of the same values from a
/// whole block. A packed key holds all the bytes of its values, so rows with equal keys are equal.
template <typename Key>
class EqualRowGroups::PackedKeys
{
public:
    PackedKeys(const ColumnRawPtrs & columns_, Sizes sizes_) : columns(columns_), sizes(std::move(sizes_)) {}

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

    static void remember(Group &, size_t, Arena &) { }
    static bool isRowOf(const Group &, size_t) { return true; }

private:
    const ColumnRawPtrs & columns;
    Sizes sizes;
    PaddedPODArray<Key> block_keys;
    PaddedPODArray<Key> row_keys;
};

/// 128-bit hashes of the values. A group keeps the bytes of its first row, and a row with an equal hash joins the group only
/// when it has the same bytes.
class EqualRowGroups::HashedKeys
{
public:
    explicit HashedKeys(RowsToCompare & rows_) : rows(rows_) {}

    [[nodiscard]] UInt128 key(size_t row) const { return rows.hash(row); }

    std::span<const UInt128> keys(std::span<const UInt32> block_rows)
    {
        row_keys.resize(block_rows.size());
        for (size_t i = 0; i < block_rows.size(); ++i)
            row_keys[i] = rows.hash(block_rows[i]);
        return row_keys;
    }

    /// Keeps the bytes of `row`, the first row of `group`, in the arena of the groups.
    void remember(Group & group, size_t row, Arena & arena) const { group.bytes = rows.serialize(row, arena); }
    bool isRowOf(const Group & group, size_t row) const { return rows.equal(row, group.bytes); }

private:
    RowsToCompare & rows;
    PaddedPODArray<UInt128> row_keys;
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
    RowsToCompare rows(columns);
    auto fixed = rows.fixedSizes();
    const KeyKind kind = !fixed || fixed->second > sizeof(UInt128) ? KeyKind::Hashed
        : fixed->second <= sizeof(UInt64)                         ? KeyKind::Packed64
                                                                  : KeyKind::Packed128;
    std::call_once(groups_once, [&]
    {
        key_kind = kind;
        if (kind == KeyKind::Packed64)
            group_maps.emplace<Groups<UInt64>>();
        else
            group_maps.emplace<Groups<UInt128>>();
    });
    if (kind != key_kind)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The rows of a block of the join have other key sizes than the rows of the first block");

    const auto add = [&](auto & kind_groups, auto & keys)
    {
        return addBlockImpl(kind_groups, keys, selector, block_rows, block_no, null_map, join_mask, next_member);
    };
    switch (kind)
    {
        case KeyKind::Packed64:
        {
            PackedKeys<UInt64> keys(rows.fixedColumns(), std::move(fixed->first));
            return add(std::get<Groups<UInt64>>(group_maps), keys);
        }
        case KeyKind::Packed128:
        {
            PackedKeys<UInt128> keys(rows.fixedColumns(), std::move(fixed->first));
            return add(std::get<Groups<UInt128>>(group_maps), keys);
        }
        case KeyKind::Hashed:
        {
            HashedKeys keys(rows);
            return add(std::get<Groups<UInt128>>(group_maps), keys);
        }
    }
    UNREACHABLE();
}

template <typename Key, typename Keys>
EqualRowGroups::AddedBlock EqualRowGroups::addBlockImpl(
    Groups<Key> & groups,
    Keys & keys,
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
        const std::span<const UInt32> sample_span(sample);
        const std::span<const Key> sample_keys_span(sample_keys);
        if (!sampleHasEqualKeys<Key, typename Groups<Key>::Hash>(sample_span, sample_keys_span)
            && !addSampleRows(groups, keys, sample_span, sample_keys_span, block_no, result.shared_bytes))
            return result;
    }

    const PODArray<UInt32> rows = keptRows(selector, null_map, join_mask);
    const std::span<const Key> row_keys = keys.keys(rows);

    /// Allocated before the rows start groups: a later block adds its rows to the groups through it.
    next_member.assign(block_rows, NO_MEMBER);
    auto insert_mask = ColumnUInt8::create(block_rows, static_cast<UInt8>(0));
    if (addRows(groups, keys, rows, row_keys, block_no, next_member, insert_mask->getData(), result.shared_bytes) != 0)
        result.insert_mask = std::move(insert_mask);
    return result;
}

template <typename Key, typename Keys>
bool EqualRowGroups::addSampleRows(
    Groups<Key> & groups,
    Keys & block_keys,
    std::span<const UInt32> rows,
    std::span<const Key> keys,
    UInt32 block_no,
    size_t & shared_bytes)
{
    /// The next blocks find equal rows through the added rows also when no block has equal rows of its own.
    bool found = false;
    forEachShard(keys, [&](auto & shard, size_t i, size_t hash)
    {
        typename Groups<Key>::Map::LookupResult group = nullptr;
        bool inserted = false;
        shard.groups.emplace(keys[i], group, inserted, hash);
        Group & mapped = group->getMapped();
        if (inserted)
        {
            mapped.first_row = RowRef(block_no, rows[i]).encode();
            mapped.next = nullptr;
            block_keys.remember(mapped, rows[i], shard.arena);
        }
        else
            found |= refWordBlockNo(mapped.first_row) != block_no;
    }, groups, shared_bytes);
    return found;
}

template <typename Key, typename Keys>
size_t EqualRowGroups::addRows(
    Groups<Key> & groups,
    Keys & block_keys,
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
        shard.groups.emplace(keys[i], group, inserted, hash);
        Group & mapped = group->getMapped();
        if (inserted)
        {
            block_keys.remember(mapped, row, shard.arena);
        }
        else if (!block_keys.isRowOf(mapped, row))
        {
            /// Other values with an equal hash: the row goes into the hash table alone.
            insert_flags[row] = 1;
            return;
        }
        /// A row of a sample has no place in `next_member`, so an equal row of a grouped block starts the group instead.
        if (inserted || !mapped.next)
        {
            mapped.first_row = ref;
            mapped.next = &next_member[row];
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

FirstEqualRows::FirstEqualRows(Columns columns_)
    : columns(std::move(columns_))
    , rows([this]
        {
            ColumnRawPtrs raw_columns;
            for (const auto & column : columns)
                raw_columns.push_back(column.get());
            return raw_columns;
        }())
{
}

bool FirstEqualRows::isFirst(UInt64 match_word, size_t row)
{
    if (!found_equal_rows && checks >= checks_without_equal_rows)
        return true;
    ++checks;
    SipHash hash;
    hash.update(match_word);
    hash.update(rows.hash(row));

    HashMap<UInt128, SeenRow, UInt128TrivialHash>::LookupResult seen = nullptr;
    bool inserted = false;
    seen_rows.emplace(hash.get128(), seen, inserted);
    if (inserted)
    {
        seen->getMapped() = {.match_word = match_word, .row = static_cast<UInt32>(row)};
        return true;
    }
    /// Other values with an equal hash: the row is not skipped.
    if (seen->getMapped().match_word != match_word || !rows.equal(row, seen->getMapped().row))
        return true;
    found_equal_rows = true;
    return false;
}

}
