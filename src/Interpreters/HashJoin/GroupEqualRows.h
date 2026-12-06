#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Interpreters/JoinUtils.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/PODArray.h>
#include <base/types.h>

#include <array>
#include <span>
#include <atomic>
#include <mutex>

namespace DB
{

/// Whether two values of `type` with equal bytes in the columns of `appendColumnsToCompare` give equal results in every
/// deterministic function. Types with a nested structure are excluded: they may hold values that their bytes do not show.
bool canCompareRowsByBytes(const DataTypePtr & type);

/// Appends the columns whose bytes identify the values of `column`. A `Nullable` column gives its null map and its nested
/// column: the serialization of a NULL has no nested value, but functions such as `assumeNotNull` read it.
void appendColumnsToCompare(const ColumnPtr & column, Columns & columns);

/// Groups the right rows of a hash join that have the same bytes in the compared columns, over all the blocks of the build.
/// Only the first row of a group goes into the hash table, and the other rows of the group get its join result. The rows of a
/// group are a chain in `StoredBlock::next_group_member`, from the first row. Several build streams can add blocks at the
/// same time. The probe reads the chains only after the build.
class EqualRowGroups
{
public:
    static constexpr UInt64 NO_MEMBER = std::numeric_limits<UInt64>::max();

    /// With one build stream no other call adds rows at the same time, so the groups are not split into shards.
    explicit EqualRowGroups(size_t num_build_streams) : num_shards(num_build_streams > 1 ? MAX_SHARDS : 1) {}

    struct AddedBlock
    {
        /// The rows to insert into the hash table: the rows that start a group. Nullptr when all rows go into the hash table.
        ColumnPtr insert_mask;
        /// How many bytes `next_member` of the block took. They are bytes of the stored block.
        size_t block_bytes = 0;
        /// How many bytes the groups, shared by all blocks, grew by.
        size_t shared_bytes = 0;
    };

    /// Adds the rows of `selector` of a stored block, except the rows that `join_mask` or `null_map` keep out of the hash
    /// table. `next_member` is the `StoredBlock::next_group_member` of the block, and it must not move while the join exists.
    /// A large block is grouped only when a random sample of its rows has two equal rows, or a row equal to a row of an
    /// earlier block. Otherwise `next_member` stays empty, and the rows of the block do not start groups.
    AddedBlock addBlock(
        const ColumnRawPtrs & columns,
        const ScatteredBlock::Selector & selector,
        size_t block_rows,
        UInt32 block_no,
        ConstNullMapPtr null_map,
        const JoinCommon::JoinMask & join_mask,
        PODArray<UInt64> & next_member);

private:
    static constexpr size_t MAX_SHARDS = 16;

    struct Group
    {
        /// The ref word of the first row.
        UInt64 first_row;
        /// The place of the first row in `next_member` of its block. The members of the group are added after it. Nullptr for
        /// a row of a sample of a block that is not grouped: such a row has no group yet.
        UInt64 * next;
    };

    /// The groups by the compared bytes of their rows: packed into a `UInt64` or a `UInt128` when they have a fixed size and
    /// fit, otherwise serialized.
    template <typename Key>
    struct Groups
    {
        static constexpr bool packed = !std::is_same_v<Key, std::string_view>;
        using Hash = std::conditional_t<
            std::is_same_v<Key, UInt128>,
            UInt128HashCRC32,
            std::conditional_t<packed, HashCRC32<UInt64>, DefaultHash<std::string_view>>>;
        /// A packed key is cheap to compare, so its cell does not keep the hash.
        using Map = std::conditional_t<packed, HashMap<Key, Group, Hash>, HashMapWithSavedHash<std::string_view, Group>>;

        struct Shard
        {
            std::mutex mutex;
            Arena arena;
            Map groups;
        };
        std::array<Shard, MAX_SHARDS> shards;
    };

    /// Computes the keys of the rows of a block for `Groups<Key>`.
    template <typename Key>
    class BlockKeys;

    template <typename Key>
    AddedBlock addBlockImpl(
        Groups<Key> & groups,
        BlockKeys<Key> & keys,
        const ScatteredBlock::Selector & selector,
        size_t block_rows,
        UInt32 block_no,
        ConstNullMapPtr null_map,
        const JoinCommon::JoinMask & join_mask,
        PODArray<UInt64> & next_member);

    /// Whether two rows of the sample are equal, or a row is equal to a row of an earlier block. `keys[i]` is the key of
    /// `rows[i]`.
    template <typename Key>
    bool hasEqualRows(
        Groups<Key> & groups, std::span<const UInt32> rows, std::span<const Key> keys, UInt32 block_no, size_t & shared_bytes);

    /// Adds each row to the group of its key, or starts a group with it. Sets `insert_flags` of the rows that start a group.
    /// Returns how many rows joined a group.
    template <typename Key>
    size_t addRows(
        Groups<Key> & groups,
        std::span<const UInt32> rows,
        std::span<const Key> keys,
        UInt32 block_no,
        PODArray<UInt64> & next_member,
        IColumn::Filter & insert_flags,
        size_t & shared_bytes);

    /// Calls `func(shard, i, hash)` for each position `i` of `keys`, under the lock of the shard of the key.
    template <typename Key, typename Func>
    void forEachShard(std::span<const Key> keys, Func && func, Groups<Key> & groups, size_t & shared_bytes) const;

    template <typename Key>
    static void emplace(
        typename Groups<Key>::Shard & shard,
        const Key & key,
        size_t hash,
        typename Groups<Key>::Map::LookupResult & group,
        bool & inserted);

    /// The CRC32 hashes of packed keys have 32 bits, so the shard comes from the high bits of the low 32, as the bucket of
    /// `TwoLevelHashTable` does. The hash table of a shard starts from the low bits.
    [[nodiscard]] size_t shardOf(size_t hash) const { return (hash >> 28) % num_shards; }

    const size_t num_shards;

    /// Allocated at the first use: a hash map allocates its first buffer at once, and a join uses one kind of key.
    std::once_flag packed64_once;
    std::unique_ptr<Groups<UInt64>> packed64_groups;
    std::once_flag packed128_once;
    std::unique_ptr<Groups<UInt128>> packed128_groups;
    std::once_flag serialized_once;
    std::unique_ptr<Groups<std::string_view>> serialized_groups;
};

/// Finds the left rows of a block that are equal to an earlier row: the same match word, so the same right rows, and the same
/// bytes in all `columns`. The `columns` must come from `appendColumnsToCompare`.
class FirstEqualRows
{
public:
    explicit FirstEqualRows(Columns columns_) : columns(std::move(columns_)) {}

    /// Whether no earlier call had the same `match_word` and the same bytes of `columns` in its row. Once many calls found no
    /// equal row, all later calls say yes without a check: a check costs about as much as testing a few pairs.
    bool isFirst(UInt64 match_word, size_t row);

private:
    static constexpr size_t checks_without_equal_rows = 256;
    size_t checks = 0;
    bool found_equal_rows = false;
    Columns columns;
    Arena arena;
    HashSetWithSavedHash<std::string_view> seen_rows;
};

}
