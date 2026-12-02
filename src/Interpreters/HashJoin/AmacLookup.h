#pragma once

#include <Interpreters/HashJoin/AmacRing.h>
#include <Interpreters/HashJoin/LookupMethod.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <array>
#include <concepts>
#include <type_traits>
#include <utility>

namespace DB::JoinProbe
{

template <typename Cell>
struct AmacFound
{
    const Cell * cell;
    size_t offset;

    static constexpr bool isFound() { return true; }
    [[nodiscard]] decltype(auto) getMapped() const { return cell->getMapped(); }
    [[nodiscard]] size_t getOffset() const { return offset; }
};

template <typename Cell>
struct AmacNotFound
{
    static constexpr bool isFound() { return false; }
    [[nodiscard]] decltype(std::declval<const Cell &>().getMapped()) getMapped() const { UNREACHABLE(); }
    static constexpr size_t getOffset() { return 0; }
};

template <typename KeyGetter, typename Map, bool robin_hood, bool fast_path, bool row_list, typename OnRow, bool prefetch_used_flags>
struct AmacFindPolicy
{
    using Cell = typename Map::cell_type;
    using Bucket = typename Map::BucketCells;
    static constexpr bool one_bucket = Map::NUM_BUCKETS == 1;
    static constexpr bool store_hash = requires(const Cell & cell) { cell.saved_hash; };
    static constexpr bool prefetch_asof = std::is_same_v<typename Map::mapped_type, AsofRowRefs>;
    static constexpr HashTableNoState no_state{};
    /// Split into chunks so the slot row index fits in `UInt16`; any size up to 65536 works.
    static constexpr size_t chunk_rows_max = 1uz << 13;
    static_assert(Map::NUM_BUCKETS <= 256);
    static_assert(!robin_hood || !one_bucket, "Only the buckets of a map of several buckets switch to the Robin Hood mode");

    using StoredKey = typename Map::key_type;
    static_assert(std::is_trivially_copyable_v<StoredKey>);
    static constexpr bool reads_ready_keys = BuildsKeys<KeyGetter>;
    struct NoKeyGetter
    {
    };

    struct RingBase
    {
        std::array<const Cell *, amac_ring_size> cell{};
        std::array<UInt16, amac_ring_size> row{};
        alignas(64) std::array<StoredKey, amac_ring_size> key{};
    };
    struct RingWithHash : RingBase
    {
        std::array<size_t, amac_ring_size> hash{};
    };
    using TableRing = std::conditional_t<store_hash, RingWithHash, RingBase>;

    struct BucketRing : TableRing
    {
        std::array<UInt8, amac_ring_size> bucket{};
    };

    /// Buckets in the Robin Hood mode: how many cells the slot has walked from the home cell of its key.
    struct RobinHoodRing : BucketRing
    {
        std::array<UInt32, amac_ring_size> distance{};
    };

    using WalkRing = std::conditional_t<
        one_bucket,
        TableRing,
        std::conditional_t<robin_hood, RobinHoodRing, BucketRing>>;

    struct FlagRing : WalkRing
    {
        /// A nonzero offset identifies the cell whose used flag we prefetched.
        std::array<size_t, amac_ring_size> pending_offsets{};
    };
    /// Hit stages for `ASOF`: prefetch the lookup vector, then its search root, before matching.
    enum class AsofStage : UInt8
    {
        FindKey,
        PrefetchSearch,
        Match,
    };
    struct AsofRing : WalkRing
    {
        std::array<AsofStage, amac_ring_size> stage{};
    };
    using Ring = std::conditional_t<prefetch_asof, AsofRing, std::conditional_t<prefetch_used_flags, FlagRing, WalkRing>>;

    using KeyGetterField = std::conditional_t<
        reads_ready_keys,
        NoKeyGetter,
        std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &>>;
    KeyGetterField key_getter;
    const Map & map;
    const Bucket * buckets = nullptr;
    Bucket table{};
    size_t first = 0;
    const UInt64 * list = nullptr;
    size_t position_base = 0;
    const UInt8 * skip_data = nullptr; /// indexed by the block row, not by the chunk
    const StoredKey * ready_keys = nullptr;
    Arena & pool;
    OnRow on_row;
    const UInt8 * used_flags = nullptr;

    [[nodiscard]] ALWAYS_INLINE const Bucket & bucketAt(size_t bucket [[maybe_unused]]) const
    {
        if constexpr (one_bucket)
            return table;
        else
            return buckets[bucket];
    }

    [[nodiscard]] ALWAYS_INLINE const Bucket & bucketOf(const Ring & ring [[maybe_unused]], size_t s [[maybe_unused]]) const
    {
        if constexpr (one_bucket)
            return table;
        else
            return buckets[ring.bucket[s]];
    }

    [[nodiscard]] ALWAYS_INLINE size_t hashOf(const Cell & cell) const
    {
        if constexpr (store_hash)
            return cell.saved_hash;
        else
            return map.hash(cell.getKey());
    }

    [[nodiscard]] ALWAYS_INLINE size_t indexAt(size_t i) const
    {
        if constexpr (row_list)
            return list[i];
        else
            return first + i;
    }

    ALWAYS_INLINE decltype(auto) keyHolderAt(size_t i [[maybe_unused]], size_t ind [[maybe_unused]])
    {
        if constexpr (reads_ready_keys)
            return ready_keys[i];
        else
            return key_getter.getKeyHolder(ind, pool);
    }

    ALWAYS_INLINE void miss(const Ring & ring, size_t s)
    {
        const size_t i = ring.row[s];
        on_row(position_base + i, indexAt(i), AmacNotFound<Cell>{});
    }

    /// A nonzero key's offset is its one-based cell index across all buckets.
    [[nodiscard]] ALWAYS_INLINE size_t cellOffset(const Ring & ring, size_t s, const Cell * cell) const
    {
        const Bucket & bucket = bucketOf(ring, s);
        size_t offset = static_cast<size_t>(cell - bucket.cells) + 1;
        if constexpr (!one_bucket)
            offset += bucket.prefix;
        return offset;
    }

    ALWAYS_INLINE AmacStepResult emitHit(const Ring & ring, size_t s, const Cell * cell, size_t offset)
    {
        const size_t i = ring.row[s];
        on_row(position_base + i, indexAt(i), AmacFound<Cell>{cell, offset});
        return AmacStepResult::Done;
    }

    ALWAYS_INLINE bool start(Ring & ring, size_t s, size_t i)
    {
        const size_t ind = indexAt(i);
        if constexpr (!fast_path)
        {
            if (skip_data && skip_data[ind])
            {
                on_row(position_base + i, ind, AmacNotFound<Cell>{});
                return false;
            }
        }
        auto && key_holder = keyHolderAt(i, ind);
        const auto & key = keyHolderGetKey(key_holder);
        if (Cell::isZero(key, no_state)) [[unlikely]]
        {
            /// The zero key lives outside the cell buffer, so resolve it synchronously.
            const Cell * cell = map.find(key);
            if (cell)
                on_row(position_base + i, ind, AmacFound<Cell>{cell, map.offsetInternal(cell)});
            else
                on_row(position_base + i, ind, AmacNotFound<Cell>{});
            return false;
        }
        const size_t hash = map.hash(key);
        ring.key[s] = key;
        size_t bucket_no = 0;
        if constexpr (!one_bucket)
        {
            bucket_no = Map::getBucketFromHash(hash);
            ring.bucket[s] = static_cast<UInt8>(bucket_no);
        }
        if constexpr (robin_hood)
            ring.distance[s] = 0;
        const Bucket & bucket = bucketAt(bucket_no);
        const Cell * cell = bucket.cells + (hash & bucket.mask);
        ring.cell[s] = cell;
        ring.row[s] = static_cast<UInt16>(i);
        if constexpr (store_hash)
            ring.hash[s] = hash;
        prefetchCell(cell);
        return true;
    }

    static ALWAYS_INLINE void prefetchCell(const Cell * cell)
    {
        /// Locality 3: on AArch64, locality 1 compiles to `prfm pldl3keep` and stops at L3.
        __builtin_prefetch(cell, 0, 3);
        /// In an array of 40-byte cells, half of the cells cross a cache line, so for a cell wider than 24 bytes the last
        /// byte is prefetched too.
        if constexpr (sizeof(Cell) > 24)
            __builtin_prefetch(reinterpret_cast<const char *>(cell) + sizeof(Cell) - 1, 0, 3);
    }

    ALWAYS_INLINE AmacStepResult step(Ring & ring, size_t s)
    {
        const Cell * cell = ring.cell[s];
        if constexpr (prefetch_asof)
        {
            switch (ring.stage[s])
            {
                case AsofStage::PrefetchSearch:
                    cell->getMapped()->prefetchSearch();
                    ring.stage[s] = AsofStage::Match;
                    return AmacStepResult::Advance;
                case AsofStage::Match:
                    ring.stage[s] = AsofStage::FindKey;
                    return emitHit(ring, s, cell, cellOffset(ring, s, cell));
                case AsofStage::FindKey:
                    break;
            }
        }
        else if constexpr (prefetch_used_flags)
        {
            if (const size_t offset = ring.pending_offsets[s])
            {
                ring.pending_offsets[s] = 0;
                return emitHit(ring, s, cell, offset);
            }
        }
        if (cell->isZero(no_state))
        {
            miss(ring, s);
            return AmacStepResult::Done;
        }
        const StoredKey & key = ring.key[s];
        size_t hash = 0;
        if constexpr (store_hash)
            hash = ring.hash[s];
        if (cell->keyEquals(key, hash, no_state))
        {
            if constexpr (prefetch_asof)
            {
                __builtin_prefetch(cell->getMapped().get(), 0, 3);
                ring.stage[s] = AsofStage::PrefetchSearch;
                return AmacStepResult::Advance;
            }
            else if constexpr (prefetch_used_flags)
            {
                const size_t offset = cellOffset(ring, s, cell);
                if (!used_flags)
                    return emitHit(ring, s, cell, offset);
                __builtin_prefetch(used_flags + offset, 0, 3);
                ring.pending_offsets[s] = offset;
                return AmacStepResult::Advance;
            }
            else
                return emitHit(ring, s, cell, cellOffset(ring, s, cell));
        }
        const Bucket & bucket = bucketOf(ring, s);
        if constexpr (robin_hood)
        {
            /// Robin Hood miss rule (`HashTable::findCellRobinHood`): absent once a cell past home is closer to its own home.
            const size_t place = static_cast<size_t>(cell - bucket.cells);
            const size_t distance = ring.distance[s];
            if (distance && (common::subIgnoreOverflow(place, hashOf(*cell)) & bucket.mask) < distance)
            {
                miss(ring, s);
                return AmacStepResult::Done;
            }
            ring.distance[s] = static_cast<UInt32>(distance + 1);
        }
        if (++cell == bucket.cells_end) [[unlikely]]
            cell = bucket.cells;
        ring.cell[s] = cell;
        prefetchCell(cell);
        return AmacStepResult::Advance;
    }
};

template <typename Map>
concept AmacWalkableMap = requires(const Map & map)
{
    { map.bucket_cells.data() } -> std::same_as<const typename Map::BucketCells *>;
};

template <typename Map>
constexpr bool amac_buckets_switch_to_robin_hood = false;
template <AmacWalkableMap Map>
constexpr bool amac_buckets_switch_to_robin_hood<Map> = GrowerWithRobinHood<typename Map::Impl::grower_type>;

/// `LowCardinality` stays on `PrefetchingLookup` so lookups deduplicate per dictionary index.
template <typename KeyGetter, typename Map, bool robin_hood>
constexpr bool amac_probe_supported = AmacWalkableMap<Map> && (!robin_hood || amac_buckets_switch_to_robin_hood<Map>)
    && !is_low_cardinality_join_key_getter<KeyGetter>;

/// Requires a frozen table whose bucket mode matches `robin_hood`, and pre-built keys for `BuildsKeys` getters.
template <bool robin_hood, bool prefetch_used_flags = false>
struct AmacLookup
{
    static constexpr bool retires_rows_in_order = false;

    template <HashJoin::Type TYPE, typename Maps>
    static constexpr bool supports = amac_probe_supported<
        typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type, JoinMapOf<TYPE, Maps>, robin_hood>;

    template <typename Policy, typename KeyGetter, bool is_asof_join>
    ALWAYS_INLINE static decltype(auto) keyGetterFor(const FindKeysArgs & args [[maybe_unused]])
    {
        if constexpr (Policy::reads_ready_keys)
            return typename Policy::NoKeyGetter{};
        else
            return keyGetterOf<KeyGetter, is_asof_join>(args);
    }

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using Cell = typename Map::cell_type;
        using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
        using Policy = AmacFindPolicy<KeyGetter, Map, robin_hood, fast_path, row_list, std::decay_t<OnRow>, prefetch_used_flags>;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
        static_assert(std::is_void_v<decltype(on_row(0uz, 0uz, AmacNotFound<Cell>{}))>, "The ring cannot stop at a row");

        chassert(row_list == (args.rows.rows != nullptr));
        const Map & map = args.table.mapOf<TYPE, Maps>();
        chassert(map.bucket_cells.size() == Map::NUM_BUCKETS, "The table was not frozen");
        chassert(map.robin_hood_buckets == (robin_hood ? Map::RobinHoodBuckets::All : Map::RobinHoodBuckets::None));
        decltype(auto) key_getter = keyGetterFor<Policy, KeyGetter, is_asof_join>(args);

        const size_t size = args.rows.size;
        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
        {
            if (size)
                skip_data = skipBytesOf(args);
        }
        Arena pool;
        const auto * ready_keys = static_cast<const typename Policy::StoredKey *>(args.disjunct.ready_keys);
        chassert(!Policy::reads_ready_keys || ready_keys || !size, "The prepare step of the rows did not run");

        for (size_t chunk_begin = 0; chunk_begin < size; chunk_begin += Policy::chunk_rows_max)
        {
            const size_t chunk_rows = std::min(Policy::chunk_rows_max, size - chunk_begin);
            Policy policy{
                .key_getter = key_getter,
                .map = map,
                .buckets = map.bucket_cells.data(),
                .table = map.bucket_cells.front(),
                .first = args.rows.first + chunk_begin,
                .list = row_list ? args.rows.rows + chunk_begin : nullptr,
                .position_base = chunk_begin,
                .skip_data = skip_data,
                .ready_keys = Policy::reads_ready_keys ? ready_keys + chunk_begin : nullptr,
                .pool = pool,
                .on_row = on_row,
                .used_flags = args.used_flags};
            /// Inlined, so that what `on_row` captured by reference stays in registers, like the fields of the frame-local policy.
            [[clang::always_inline]] amacRun(policy, chunk_rows);
        }
        return size;
    }
};

extern template FindKeysFn selectFindKeys<HashJoin::MapsOne, AmacLookup<false>>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsOne, AmacLookup<true>>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsAll, AmacLookup<false>>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsAll, AmacLookup<true>>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsSet, AmacLookup<false>>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsSet, AmacLookup<true>>(HashJoin::Type, FindKeysMode, bool);

}
