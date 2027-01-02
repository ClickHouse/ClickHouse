#pragma once

#include <Interpreters/HashJoin/AmacRing.h>
#include <Interpreters/RowRefs.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/HashTable.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <numeric>
#include <type_traits>

namespace DB::JoinPartitionedBuild
{

/// Small batches can spend more time filling and draining the ring than they save by overlapping cache misses.
constexpr size_t insert_ring_min_rows = 256;

/// `emplaceIfZero` can increase the size past the fill limit without triggering growth.
template <typename Map>
ALWAYS_INLINE size_t roomBeforeGrowth(Map & map)
{
    const size_t max_fill = map.getGrower().maxFill();
    return max_fill > map.size() ? max_fill - map.size() : 0;
}

/// Inserts the keys of rows into a bucket under linear probing, see `JoinBucket`. `key_at(i)` is the key of row `i`, and
/// `store(i, cell, inserted)` stores its row reference. Equal keys follow the same probe chain, and advancing one cell per
/// pass preserves their input order.
template <typename Map, typename KeyAt, typename Store>
struct PartitionInsertPolicy
{
    using Cell = typename Map::cell_type;
    static constexpr HashTableNoState no_state{};

    /// Cell positions can exceed 32 bits. Row offsets are relative to `first` and fit in 32 bits.
    struct Ring
    {
        std::array<size_t, amac_ring_size> pos{};
        std::array<UInt32, amac_ring_size> row{};
    };

    Map & map;
    Cell * cells;
    size_t mask;
    size_t first;
    KeyAt key_at;
    Store store;

    static ALWAYS_INLINE void prefetchCell(const Cell * cell)
    {
        const char * address = reinterpret_cast<const char *>(cell);
#if defined(__aarch64__)
        /// Keep the address in a register to avoid a scaled prefetch on AArch64. See `prefetchAddress`.
        __asm__("" : "+r"(address));
#endif
        /// Locality 3 requests an L1 write prefetch on AArch64.
        __builtin_prefetch(address, 1, 3);

        /// Only duplicate rows in `MapsAll` need to read the existing mapped value.
        constexpr size_t read_bytes
            = std::is_same_v<typename Cell::mapped_type, RowRefList> ? sizeof(Cell) : sizeof(typename Cell::key_type);
        /// In a cache-line-aligned buffer, cell offsets within a line are multiples of the GCD of the cell and line sizes.
        constexpr bool reads_cross_lines = read_bytes > std::gcd(sizeof(Cell), CH_CACHE_LINE_SIZE);
        if constexpr (reads_cross_lines)
            __builtin_prefetch(address + sizeof(Cell) - 1, 1, 3);
    }

    ALWAYS_INLINE bool start(Ring & ring, size_t s, size_t r)
    {
        const size_t i = first + r;
        const auto key = key_at(i);
        const size_t hash_value = map.hash(key);
        typename Map::LookupResult it;
        bool inserted = false;
        if (map.emplaceIfZero(key, it, inserted, hash_value)) [[unlikely]]
        {
            store(i, it, inserted);
            return false;
        }
        const size_t pos = hash_value & mask;
        ring.pos[s] = pos;
        ring.row[s] = static_cast<UInt32>(r);
        prefetchCell(cells + pos);
        return true;
    }

    ALWAYS_INLINE AmacStepResult step(Ring & ring, size_t s)
    {
        const size_t i = first + ring.row[s];
        Cell * cell = cells + ring.pos[s];
        const auto key = key_at(i);
        if (cell->isZero(no_state))
        {
            map.claimEmptyCell(cell, key);
            store(i, cell, true);
            return AmacStepResult::Done;
        }
        if (cell->keyEquals(key))
        {
            store(i, cell, false);
            return AmacStepResult::Done;
        }
        const size_t pos = (ring.pos[s] + 1) & mask;
        ring.pos[s] = pos;
        prefetchCell(cells + pos);
        return AmacStepResult::Advance;
    }
};

/// Inserts the rows [i, end) with the ring while the bucket has room for a run of rows without growing, and with
/// `emplace_row`, which may grow the bucket, otherwise. It leaves the rows from `i` on to the caller once the bucket is in
/// the Robin Hood mode. Returns false when `emplace_row` did, with `i` at the row it refused. `store` clears `complete`
/// when it refuses a row, and no run starts after that.
template <typename Map, typename KeyAt, typename Store, typename EmplaceRow>
ALWAYS_INLINE bool insertWithRing(
    Map & map, size_t & i, size_t end, const KeyAt & key_at, const Store & store, EmplaceRow && emplace_row, const bool & complete)
{
    chassert(end - i < (1uz << 32));
    while (i < end && complete && !map.isRobinHood())
    {
        /// Each row adds at most one key, so limiting the run to the available room keeps cell addresses valid.
        if (const size_t room = roomBeforeGrowth(map); room >= insert_ring_min_rows)
        {
            const size_t n = std::min(room, end - i);
            PartitionInsertPolicy<Map, KeyAt, Store> policy{
                .map = map, .cells = map.cells(), .mask = map.getBufferSizeInCells() - 1, .first = i, .key_at = key_at, .store = store};
            [[clang::always_inline]] amacRun(policy, n);
            i += n;
            continue;
        }
        for (; i < end && roomBeforeGrowth(map) < insert_ring_min_rows; ++i)
            if (!emplace_row(i))
                return false;
    }
    return true;
}

}
