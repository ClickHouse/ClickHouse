#pragma once

#include <base/sanitizer_defs.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/HashSet.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>


/// A hash set split into partitions, each a `HashSetTable` with cells of its own. The caller names the
/// partition of every key, both when it fills the set and when it looks a key up, for example by the top bits
/// of a hash (`topHashBits`). The table of the partition places the key by the low bits of `Hash`, so the two
/// must come from different bits. Different threads can fill different partitions at the same time, and a
/// partition that is small enough fits the cache of the thread that fills it.
///
/// It is used in three steps:
/// - `getPartition(p)` returns the table of partition `p` to fill, one thread at a time.
/// - `finishFill`, once, collects the cells and the mask of every partition into one array of 16 bytes per
///   partition. Lookups read that array instead of the `HashTable` objects, because the grower of an object
///   takes a cache line of its own, so the objects of thousands of partitions do not fit the first-level
///   cache. From then on the set is immutable, and `size`, `getBufferSizeInBytes` and `hasZero` describe it.
/// - `locate(p, key)` returns where the key would be, `prefetch` loads that cell ahead, and
///   `hasNonZero(place, key)` searches it. `hasZero` answers for the zero key instead.
///
/// Every partition keeps a chain of collisions in the order of the home cells of its keys (the Robin Hood
/// mode, see `HashTableGrowerWithPrecalculationAndRobinHood`). So the lookup of an absent key ends at the
/// first key that is closer to its home than the looked-up key would be, before the empty cell behind the
/// chain. For example, when the cells 5 to 8 hold keys with the homes 5, 5, 6 and 8, the lookup of an absent
/// key with the home 6 ends in cell 8: the key there is at its home, and the looked-up key would be two cells
/// from its own.
///
/// Unlike the buckets of `TwoLevelHashTable`, the number of partitions is chosen at runtime, the caller names
/// the partition from a hash of its own, and lookups read one dense array instead of the tables.
template <typename Key, typename Hash, size_t max_load_factor_percent, typename Allocator = HashTableAllocator>
class PartitionedHashSet
{
    /// Every size is above the `robin_hood_size_degree` of 0, so a table is in the Robin Hood mode from the
    /// start. It starts with the fewest cells, 2, because the thread that fills a partition reserves its
    /// cells (`HashTable::reserveCells`).
    using Grower = HashTableGrowerWithPrecalculationAndRobinHood<1, 23, 0, max_load_factor_percent>;

public:
    using Cell = HashTableCell<Key, Hash>;
    using Table = HashSetTable<Key, Cell, Hash, Grower, Allocator>;

    explicit PartitionedHashSet(size_t num_partitions)
        : partitions(num_partitions)
    {
    }

    /// Returns the table of `partition` to fill. The caller guarantees that one thread at a time fills a
    /// partition, and that nothing looks up the set before `finishFill`.
    Table & getPartition(size_t partition) { return partitions[partition]; }

    /// Call once, after the last partition is filled.
    void finishFill()
    {
        lookup_cells.reserve_exact(partitions.size());
        for (const Table & table : partitions)
        {
            lookup_cells.push_back(PartitionCells{table.buf, table.getBufferSizeInCells() - 1});
            total_size += table.size();
            total_bytes += table.getBufferSizeInBytes();
            has_zero |= table.hasZero();
        }
    }

    [[nodiscard]] size_t size() const { return total_size; }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return total_bytes; }

    /// Whether the set has the zero key, which `hasNonZero` does not look up.
    [[nodiscard]] bool hasZero() const { return has_zero; }

    /// Where a key would be: the cells of its partition, their mask, and its home cell.
    struct Place
    {
        const Cell * cells;
        size_t mask;
        size_t home;
    };

    /// Returns the place of `key` in `partition`. A batch of lookups locates a key when it prefetches its
    /// cells, ahead of the lookup, and keeps the place until the lookup, so the lookup does not read the
    /// array of the partitions again.
    [[nodiscard]] Place ALWAYS_INLINE locate(size_t partition, const Key & key) const
    {
        const PartitionCells & partition_cells = lookup_cells[partition];
        return {partition_cells.cells, partition_cells.mask, Hash()(key) & partition_cells.mask};
    }

    /// Prefetches the home cell of `place`. A lookup often reads the cell after the home cell too, which is
    /// on the next cache line for the last home cell of every line. With four cells or fewer per line, that
    /// is often enough to always prefetch the line of the next cell too, which is the line of the home cell
    /// for the other lookups: a branch on it would be taken for lookups in no order, and mispredicted.
    static void ALWAYS_INLINE prefetch(const Place & place)
    {
        __builtin_prefetch(place.cells + place.home);
        if constexpr (DB::CH_CACHE_LINE_SIZE / sizeof(Cell) <= 4)
            __builtin_prefetch(place.cells + ((place.home + 1) & place.mask));
    }

    /// Returns whether the set has `key`, whose place is `place` (see `locate`). The caller guarantees that
    /// `key` is not the zero key (see `hasZero`).
    ///
    /// Most lookups end in the home cell, with the key or with an empty cell. One branch tests both, and the
    /// answer is the comparison with the key, so no branch has to guess whether the key is found: in lookups
    /// of keys of which a large part is not in the set, a branch for each outcome is mispredicted for many of
    /// them. With `check_two_cells_first`, the branch tests the home cell and the next one, where most
    /// lookups end in a set at most about half full. That pays when reading the next cell is cheap, that is,
    /// when the cells fit a cache.
    template <bool check_two_cells_first>
    [[nodiscard]] static bool ALWAYS_INLINE hasNonZero(const Place & place, const Key & key)
    {
        const Cell * const cells = place.cells;
        const size_t mask = place.mask;
        const size_t home = place.home;
        const typename Cell::State state{};
        const Cell & first = cells[home];

        /// The branch is marked unpredictable, because the compiler splits it into a branch for each
        /// condition otherwise. Integer operations combine the conditions, because the compiler turns `&&`
        /// and `||` into branches. The rest of the chain is walked by a call that takes its start as
        /// arguments, so this function assigns no variable on the way to it: the compiler would turn such
        /// assignments into selects and drop the mark from the branch.
        if constexpr (check_two_cells_first)
        {
            const Cell & second = cells[(home + 1) & mask];
            /// A key is never stored behind an empty home cell, so a second cell that holds the key has a
            /// first one that is not empty.
            const UInt8 in_first_two = UInt8(first.keyEquals(key)) | UInt8(second.keyEquals(key));
            if (__builtin_unpredictable(in_first_two | UInt8(first.isZero(state)) | UInt8(second.isZero(state))))
                return in_first_two;
            return walkChain(cells, mask, (home + 1) & mask, 1, key);
        }
        else
        {
            const UInt8 in_home = UInt8(first.keyEquals(key));
            if (__builtin_unpredictable(in_home | UInt8(first.isZero(state))))
                return in_home;
            return walkChain(cells, mask, home, 0, key);
        }
    }

    /// Calls `func(key)` for every key of the set.
    template <typename Func>
    void forEachValue(Func && func) const
    {
        for (const Table & table : partitions)
            for (const auto & cell : table)
                func(cell.getKey());
    }

private:
    struct PartitionCells
    {
        const Cell * cells;
        size_t mask;
    };

    /// Returns whether the chain from `position`, `distance` cells from the home of `key`, holds `key`. The
    /// caller guarantees that the cell at `position` neither holds the key nor is empty. The distances wrap
    /// around the end of the cells and are taken modulo the mask.
    static bool ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW
    walkChain(const Cell * cells, size_t mask, size_t position, size_t distance, const Key & key)
    {
        const typename Cell::State state{};
        const Hash hasher{};
        while (true)
        {
            /// The key in the home cell of the looked-up key cannot be closer to its own home, so it is not
            /// hashed.
            if (distance && ((position - cells[position].getHash(hasher)) & mask) < distance)
                return false;
            position = (position + 1) & mask;
            ++distance;
            const Cell & resident = cells[position];
            if (resident.isZero(state))
                return false;
            if (resident.keyEquals(key))
                return true;
        }
    }

    DB::VectorWithMemoryTracking<Table> partitions;
    /// The cells and the mask of each partition, which `finishFill` collects.
    DB::PODArray<PartitionCells> lookup_cells;
    size_t total_size = 0;
    size_t total_bytes = 0;
    bool has_zero = false;
};
