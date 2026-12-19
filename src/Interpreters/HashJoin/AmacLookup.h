#pragma once

#include <Interpreters/HashJoin/LookupMethod.h>
#include <base/arithmeticOverflow.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/PartitionedFixedHashTable.h>

#include <array>
#include <bit>
#include <limits>
#include <type_traits>
#include <utility>

namespace DB::JoinProbe
{

template <typename KeyGetter>
concept BuildsKeys = detail::PacksKeysIntoBlob<KeyGetter> || PreparedKeyGetter<KeyGetter>;

/// Returns the keys of `args.rows` at `[0, args.rows.size)`. The pointer stays valid until the next
/// call on `args.disjunct`. Skipped rows get unspecified keys.
template <HashJoin::Type TYPE, typename Maps>
NO_INLINE const typename JoinMapOf<TYPE, Maps>::key_type * prepareKeys(const FindKeysArgs & args, const UInt8 * skip)
{
    using Map = JoinMapOf<TYPE, Maps>;
    using Key = typename Map::key_type;
    using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
    static_assert(BuildsKeys<KeyGetter>);
    static_assert(std::is_trivially_copyable_v<Key> && alignof(Key) <= alignof(UInt64));

    KeyGetter & key_getter = keptKeyGetter<KeyGetter, is_asof_join>(args);
    const size_t first = args.rows.first;
    const size_t size = args.rows.size;

    if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
    {
        if (!key_getter.prepared_keys.empty())
            return key_getter.prepared_keys.data() + first;
    }

    auto & buffer = args.disjunct.ready_keys_buffer;
    if (const size_t words = (size * sizeof(Key) + sizeof(UInt64) - 1) / sizeof(UInt64); buffer.size() < words)
        buffer.resize(words);
    Key * const keys = reinterpret_cast<Key *>(buffer.data());
    if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
    {
        Arena pool;
        for (size_t i = 0; i < size; ++i)
        {
            if (skip && skip[first + i])
                continue;
            auto key_holder = key_getter.getKeyHolder(first + i, pool);
            keys[i] = keyHolderGetKey(key_holder);
        }
    }
    else
        key_getter.buildKeys(first, first + size, keys, key_getter.skipOrAllSelected(skip));
    return keys;
}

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

/// A ring slot stores its position in a search batch in a `UInt16`.
constexpr size_t max_amac_batch_rows = 1uz << 16;

/// AMAC (asynchronous memory access chaining) overlaps cache misses by prefetching the next step of each lookup.
/// The size matches the cache misses one core can keep in flight. CPUs do not report that limit, so one constant serves every CPU.
constexpr size_t amac_ring_size = 32;
static_assert(amac_ring_size <= 64, "`amacRun` keeps active slots in a 64-bit mask");

enum class AmacStepResult : UInt8
{
    Advance,
    Done,
};

/// `start` fills a slot, or returns `false` if it handled the row synchronously.
/// `finish` runs once after the last `step`.
/// `amacRun` copies `policy_arg`, so `Policy` must write outputs through pointers or references.
template <typename Policy>
void amacRun(Policy & policy_arg, size_t rows)
{
    /// A local copy keeps `Policy` fields in registers. Pointer stores in `start` or `step` could otherwise alias `policy_arg`.
    Policy policy = policy_arg;

    typename Policy::Ring ring{};
    size_t next = 0;
    UInt64 active = 0;

    auto refill = [&](size_t s, size_t & next_row) ALWAYS_INLINE -> bool
    {
        while (next_row < rows)
        {
            const size_t row = next_row++;
            if (policy.start(ring, s, row))
                return true;
        }
        return false;
    };

    for (size_t s = 0; s < amac_ring_size && refill(s, next); ++s)
        active |= UInt64{1} << s;

    /// `refill` leaves a slot inactive only after exhausting the input, so every slot is active when each pass starts.
    while (next < rows)
    {
        for (size_t s = 0; s < amac_ring_size; ++s)
        {
            if (policy.step(ring, s) == AmacStepResult::Advance)
                continue;
            if (!refill(s, next))
                active &= ~(UInt64{1} << s);
        }
    }

    while (active)
    {
        for (UInt64 mask = active; mask; mask &= mask - 1)
        {
            const size_t s = std::countr_zero(mask);
            if (policy.step(ring, s) == AmacStepResult::Done)
                active &= ~(UInt64{1} << s);
        }
    }

    policy.finish(ring);
}

template <typename KeyGetter, typename Map, bool robin_hood, bool fast_path, typename OnRow, bool prefetch_used_flags>
struct AmacFindPolicy
{
    using Cell = typename Map::cell_type;
    using Bucket = typename Map::BucketCells;
    static constexpr bool one_bucket = Map::NUM_BUCKETS == 1;
    static constexpr bool store_hash = requires(const Cell & cell) { cell.saved_hash; };
    static constexpr bool prefetch_asof = std::is_same_v<typename Map::mapped_type, AsofRowRefs>;
    static constexpr HashTableNoState no_state{};
    static_assert(Map::NUM_BUCKETS <= 256);
    static_assert(!robin_hood || !one_bucket, "Only the buckets of a map of several buckets switch to the Robin Hood mode");

    using StoredKey = typename Map::key_type;
    static_assert(std::is_trivially_copyable_v<StoredKey>);
    static constexpr bool reads_ready_keys = BuildsKeys<KeyGetter>;
    struct NoKeyGetter
    {
    };

    /// On an `ASOF` hit, prefetch the lookup vector, then the midpoint of the search.
    enum class AsofStage : UInt8
    {
        FindKey,
        PrefetchSearch,
        Match,
    };

    template <size_t>
    struct Empty
    {
    };
    template <size_t tag, bool present, typename T>
    using RingArray = std::conditional_t<present, std::array<T, amac_ring_size>, Empty<tag>>;

    /// A match whose used flag is being prefetched (see `deferHit`).
    static constexpr bool defers_hits = prefetch_used_flags && !prefetch_asof;
    struct DeferredHit
    {
        const Cell * cell;
        size_t offset;
        size_t row;
    };

    struct Ring
    {
        std::array<const Cell *, amac_ring_size> cell{};
        std::array<UInt16, amac_ring_size> row{};
        alignas(64) std::array<StoredKey, amac_ring_size> key{};
        [[no_unique_address]] RingArray<0, store_hash, size_t> hash{};
        [[no_unique_address]] RingArray<1, !one_bucket, UInt8> bucket{};
        /// Starting at `INT32_MIN` keeps the distance negative and disables the Robin Hood miss rule for linear buckets.
        [[no_unique_address]] RingArray<2, robin_hood, Int32> distance{};
        [[no_unique_address]] RingArray<3, defers_hits, DeferredHit> deferred{};
        [[no_unique_address]] RingArray<4, prefetch_asof, AsofStage> stage{};
        /// The number of matches ever deferred. The last `amac_ring_size` of them are waiting in `deferred`.
        [[no_unique_address]] std::conditional_t<defers_hits, size_t, Empty<5>> deferred_count{};
    };

    using KeyGetterField = std::conditional_t<
        reads_ready_keys,
        NoKeyGetter,
        std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &>>;
    KeyGetterField key_getter;
    const Map & map;
    const Bucket * buckets = nullptr;
    Bucket table{};
    size_t first = 0;
    const UInt8 * skip_data = nullptr; /// indexed by the block row, not by the position
    const StoredKey * ready_keys = nullptr;
    Arena & pool;
    OnRow on_row;
    const UInt8 * used_flags = nullptr;
    const bool * bucket_is_robin_hood = nullptr;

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

    ALWAYS_INLINE decltype(auto) keyHolderAt(size_t i)
    {
        if constexpr (reads_ready_keys)
            return ready_keys[i];
        else
            return key_getter.getKeyHolder(first + i, pool);
    }

    ALWAYS_INLINE AmacStepResult miss(const Ring & ring, size_t s)
    {
        const size_t i = ring.row[s];
        on_row(i, first + i, AmacNotFound<Cell>{});
        return AmacStepResult::Done;
    }

    /// `Map::offsetInternal` for a nonzero cell, using the slot's bucket instead of rehashing.
    [[nodiscard]] ALWAYS_INLINE size_t cellOffset(const Ring & ring, size_t s, const Cell * cell) const
    {
        const Bucket & bucket = bucketOf(ring, s);
        size_t offset = static_cast<size_t>(cell - bucket.cells) + 1;
        if constexpr (!one_bucket)
            offset += bucket.prefix;
        return offset;
    }

    ALWAYS_INLINE AmacStepResult hit(const Ring & ring, size_t s, const Cell * cell, size_t offset)
    {
        const size_t i = ring.row[s];
        on_row(i, first + i, AmacFound<Cell>{cell, offset});
        return AmacStepResult::Done;
    }

    /// Prefetches the used flag of a match and frees the slot. The match waits in `ring.deferred` and is handled
    /// `amac_ring_size` matches later, when the flag has arrived. Parking the slot for another step instead would make
    /// the slot's next step unpredictable: whether it handles a match or searches.
    ALWAYS_INLINE AmacStepResult deferHit(Ring & ring, size_t s, const Cell * cell, size_t offset)
    {
        __builtin_prefetch(used_flags + offset, 0, 3);
        DeferredHit & entry = ring.deferred[ring.deferred_count % amac_ring_size];
        if (ring.deferred_count >= amac_ring_size)
            on_row(entry.row, first + entry.row, AmacFound<Cell>{entry.cell, entry.offset});
        entry = {cell, offset, ring.row[s]};
        ++ring.deferred_count;
        return AmacStepResult::Done;
    }

    /// Handles the matches still waiting in `ring.deferred`, oldest first.
    ALWAYS_INLINE void finish(Ring & ring)
    {
        if constexpr (defers_hits)
        {
            const size_t count = ring.deferred_count;
            for (size_t k = count > amac_ring_size ? count - amac_ring_size : 0; k < count; ++k)
            {
                const DeferredHit & entry = ring.deferred[k % amac_ring_size];
                on_row(entry.row, first + entry.row, AmacFound<Cell>{entry.cell, entry.offset});
            }
        }
    }

    ALWAYS_INLINE bool start(Ring & ring, size_t s, size_t i)
    {
        const size_t ind = first + i;
        if constexpr (!fast_path)
        {
            if (skip_data && skip_data[ind])
            {
                on_row(i, ind, AmacNotFound<Cell>{});
                return false;
            }
        }
        auto && key_holder = keyHolderAt(i);
        const auto & key = keyHolderGetKey(key_holder);
        if (Cell::isZero(key, no_state)) [[unlikely]]
        {
            /// The zero key lives outside the cell buffer, so resolve it synchronously.
            const Cell * cell = map.find(key);
            if (cell)
                on_row(i, ind, AmacFound<Cell>{cell, map.offsetInternal(cell)});
            else
                on_row(i, ind, AmacNotFound<Cell>{});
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
            ring.distance[s] = bucket_is_robin_hood[bucket_no] ? 0 : std::numeric_limits<Int32>::min();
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
        /// Half of the 40-byte cells straddle a 64-byte cache line.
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
                    return hit(ring, s, cell, cellOffset(ring, s, cell));
                case AsofStage::FindKey:
                    break;
            }
        }
        if (cell->isZero(no_state))
            return miss(ring, s);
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
                    return hit(ring, s, cell, offset);
                return deferHit(ring, s, cell, offset);
            }
            else
                return hit(ring, s, cell, cellOffset(ring, s, cell));
        }
        const Bucket & bucket = bucketOf(ring, s);
        if constexpr (robin_hood)
        {
            /// A resident key closer to home than the probe rules out a match (`HashTable::findCellRobinHood`).
            const size_t place = static_cast<size_t>(cell - bucket.cells);
            const Int32 distance = ring.distance[s];
            if (distance > 0 && (common::subIgnoreOverflow(place, hashOf(*cell)) & bucket.mask) < static_cast<size_t>(distance))
                return miss(ring, s);
            ring.distance[s] = distance + 1;
        }
        if (++cell == bucket.cells_end) [[unlikely]]
            cell = bucket.cells;
        ring.cell[s] = cell;
        prefetchCell(cell);
        return AmacStepResult::Advance;
    }
};

/// Requires a frozen table and at most `max_amac_batch_rows` contiguous rows. `robin_hood` must be true exactly when some
/// bucket of the table is in the Robin Hood mode.
template <bool robin_hood, bool prefetch_used_flags = false>
struct AmacLookup
{
    /// `LowCardinality` stays on `PrefetchingLookup` so lookups deduplicate per dictionary index.
    template <HashJoin::Type TYPE, typename Maps>
    static constexpr bool supports = []
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
        if constexpr (!is_partitioned_fixed_table<Map>)
            return (!robin_hood || GrowerWithRobinHood<typename Map::Impl::grower_type>) && !is_low_cardinality_join_key_getter<KeyGetter>;
        return false;
    }();

    template <typename Policy, typename KeyGetter, bool is_asof_join>
    ALWAYS_INLINE static decltype(auto) keyGetterFor(const FindKeysArgs & args [[maybe_unused]])
    {
        if constexpr (Policy::reads_ready_keys)
            return typename Policy::NoKeyGetter{};
        else
            return keyGetterOf<KeyGetter, is_asof_join>(args);
    }

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, typename OnRow>
    ALWAYS_INLINE static void run(const FindKeysArgs & args, OnRow && on_row, const UInt8 * used_flags = nullptr)
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using Cell = typename Map::cell_type;
        using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
        using Policy = AmacFindPolicy<KeyGetter, Map, robin_hood, fast_path, std::decay_t<OnRow>, prefetch_used_flags>;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
        static_assert(std::is_void_v<decltype(on_row(0uz, 0uz, AmacNotFound<Cell>{}))>, "The ring cannot stop at a row");

        chassert(!args.rows.rows);
        const Map & map = args.table.mapOf<TYPE, Maps>();
        chassert(map.bucket_cells.size() == Map::NUM_BUCKETS, "The table was not frozen");
        chassert(args.table.hasRobinHoodBuckets() == robin_hood);

        const size_t size = args.rows.size;
        chassert(size <= max_amac_batch_rows);
        if (!size)
            return;

        decltype(auto) key_getter = keyGetterFor<Policy, KeyGetter, is_asof_join>(args);
        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
            skip_data = skipBytesOf(args);
        Arena pool;
        const typename Policy::StoredKey * ready_keys = nullptr;
        if constexpr (Policy::reads_ready_keys)
            ready_keys = prepareKeys<TYPE, Maps>(args, skip_data);

        Policy policy{
            .key_getter = key_getter,
            .map = map,
            .buckets = map.bucket_cells.data(),
            .table = map.bucket_cells.front(),
            .first = args.rows.first,
            .skip_data = skip_data,
            .ready_keys = ready_keys,
            .pool = pool,
            .on_row = on_row,
            .used_flags = used_flags,
            .bucket_is_robin_hood = args.table.bucketIsRobinHood()};
        /// Force-inline `amacRun` so locals that `on_row` captures by reference stay in registers.
        [[clang::always_inline]] amacRun(policy, size);
    }
};

/// Returns the `MapsAll` search for a mixed `ON` clause, or null for unsupported key types.
/// The search finishes the batch in which the number of candidate pairs reaches `max_output_rows`.
FindKeysFn selectMixedAmacKeys(HashJoin::Type key_type, bool robin_hood, bool fast_path, bool records_key_offsets);
}
