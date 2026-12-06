#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Interpreters/JoinUtils.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashMap.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <optional>
#include <vector>

#include <array>
#include <mutex>
#include <span>
#include <variant>

namespace DB
{

using Sizes = std::vector<size_t>;

/// Whether two values of `type` with equal bytes in `RowsToCompare` give equal results in every deterministic function. Types
/// with a nested structure are excluded: they may hold values that their bytes do not show.
bool canCompareRowsByBytes(const DataTypePtr & type);

/// The values of the rows of a block in some columns, read without expanding a column that keeps its values apart from its
/// rows: a constant, `LowCardinality`, replicated or sparse column. Two rows are equal when their values have equal bytes.
/// A `Nullable` column gives its null map and its nested column: the serialization of a NULL has no nested value, but
/// functions such as `assumeNotNull` read it. The hash and the bytes of a value do not depend on how its column keeps it.
class RowsToCompare
{
public:
    explicit RowsToCompare(const ColumnRawPtrs & columns);

    /// The value sizes when all values have a size that the packed key layout supports, and their sum.
    std::optional<std::pair<Sizes, size_t>> fixedSizes() const;
    /// Columns with the values of each row of the block, for `fixedSizes`. A value of a column that keeps its values apart
    /// is copied for each of its rows, but a row takes at most 16 bytes.
    const ColumnRawPtrs & fixedColumns();

    UInt128 hash(size_t row);
    /// The bytes of the values of `row`, as one piece of `arena`.
    std::string_view serialize(size_t row, Arena & arena) const;
    bool equal(size_t row, size_t other_row);
    /// Whether `row` has the bytes `other_bytes` of `serialize`.
    bool equal(size_t row, std::string_view other_bytes);

private:
    struct Values
    {
        const IColumn * column;
        /// The row of `column` for each row of the block. Nullptr when they are the same.
        ColumnPtr rows;
    };

    void add(const IColumn & column, ColumnPtr rows);
    /// Appends the bytes of the values of `row` to the range of `arena` that starts at `begin`. Returns how many.
    size_t serializeInto(size_t row, Arena & arena, const char *& begin) const;
    size_t valueRow(size_t i, size_t row) const { return values[i].rows ? values[i].rows->getUInt(row) : row; }

    VectorWithMemoryTracking<Values> values;
    /// The hashes of the values of `values[i]` that has `rows`, computed at the first use.
    VectorWithMemoryTracking<PaddedPODArray<UInt128>> value_hashes;
    ColumnRawPtrs fixed_columns;
    /// The columns that this object made.
    Columns own_columns;
    Arena compare_arena;
};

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
        /// How many bytes the groups, shared by all blocks, grew by. The bytes of `next_member` belong to the stored block.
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
        /// a row that `addSampleRows` added: its block has no `next_member`, so the row has no group yet.
        UInt64 * next;
        /// The bytes of the first row when the key is a hash of the values, otherwise empty.
        std::string_view bytes;
    };

    /// The groups by the compared bytes of their rows: packed into a `UInt64` or a `UInt128` when they have a fixed size and
    /// fit, otherwise a 128-bit hash of the values. Rows with equal hashes and other bytes do not make a group.
    template <typename Key>
    struct Groups
    {
        using Hash = std::conditional_t<std::is_same_v<Key, UInt128>, UInt128HashCRC32, HashCRC32<UInt64>>;
        using Map = HashMap<Key, Group, Hash>;

        struct Shard
        {
            std::mutex mutex;
            Arena arena;
            Map groups;
        };
        std::array<Shard, MAX_SHARDS> shards;
    };

    /// The keys of the rows of a block for `Groups<Key>`: packed values, or hashes of the values.
    template <typename Key>
    class PackedKeys;
    class HashedKeys;

    template <typename Key, typename Keys>
    AddedBlock addBlockImpl(
        Groups<Key> & groups,
        Keys & keys,
        const ScatteredBlock::Selector & selector,
        size_t block_rows,
        UInt32 block_no,
        ConstNullMapPtr null_map,
        const JoinCommon::JoinMask & join_mask,
        PODArray<UInt64> & next_member);

    /// Adds the rows of a sample of a block with new keys to the groups as rows without a group yet, so that later blocks find
    /// their equal rows. Returns whether a row is equal to a row of an earlier block. `keys[i]` is the key of `rows[i]`.
    template <typename Key, typename Keys>
    bool addSampleRows(
        Groups<Key> & groups,
        Keys & block_keys,
        std::span<const UInt32> rows,
        std::span<const Key> keys,
        UInt32 block_no,
        size_t & shared_bytes);

    /// Adds each row to the group of its key, or starts a group with it. Sets `insert_flags` of the rows that start a group.
    /// Returns how many rows joined a group.
    template <typename Key, typename Keys>
    size_t addRows(
        Groups<Key> & groups,
        Keys & block_keys,
        std::span<const UInt32> rows,
        std::span<const Key> keys,
        UInt32 block_no,
        PODArray<UInt64> & next_member,
        IColumn::Filter & insert_flags,
        size_t & shared_bytes);

    /// Calls `func(shard, i, hash)` for each position `i` of `keys`, under the lock of the shard of the key.
    template <typename Key, typename Func>
    void forEachShard(std::span<const Key> keys, Func && func, Groups<Key> & groups, size_t & shared_bytes) const;

    /// The CRC32 hashes of packed keys have 32 bits, so the shard comes from the high bits of the low 32, as the bucket of
    /// `TwoLevelHashTable` does. The hash table of a shard starts from the low bits.
    [[nodiscard]] size_t shardOf(size_t hash) const { return (hash >> 28) % num_shards; }

    const size_t num_shards;

    /// The values packed into a `UInt64` or a `UInt128`, or a 128-bit hash of the values. The column types decide it, so all
    /// blocks of a join have the same kind.
    enum class KeyKind : UInt8
    {
        Packed64,
        Packed128,
        Hashed,
    };
    /// Set by the first block: a hash map allocates its first buffer at once.
    std::once_flag groups_once;
    KeyKind key_kind = KeyKind::Hashed;
    std::variant<std::monostate, Groups<UInt64>, Groups<UInt128>> group_maps;
};

/// Finds the left rows of a block that are equal to an earlier row: the same match word, so the same right rows, and equal
/// values in all `columns`, see `RowsToCompare`.
class FirstEqualRows
{
public:
    explicit FirstEqualRows(Columns columns_);

    /// Whether no earlier call had the same `match_word` and the same bytes of `columns` in its row. Once many calls found no
    /// equal row, all later calls say yes without a check: a check costs about as much as testing a few pairs.
    bool isFirst(UInt64 match_word, size_t row);

private:
    static constexpr size_t checks_without_equal_rows = 256;
    size_t checks = 0;
    bool found_equal_rows = false;
    struct SeenRow
    {
        UInt64 match_word;
        UInt32 row;
    };
    Columns columns;
    RowsToCompare rows;
    /// By a hash of the match word and the values.
    HashMap<UInt128, SeenRow, UInt128TrivialHash> seen_rows;
};

}
