#pragma once

#include <Interpreters/HashJoin/AmacRing.h>
#include <Interpreters/HashJoin/JoinPartitionView.h>
#include <Interpreters/HashJoin/PrepareKeys.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <base/arithmeticOverflow.h>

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

template <typename KeyGetter, typename Map, bool robin_hood, bool fast_path, typename OnRow, bool prefetch_used_flags>
struct AmacFindPolicy
{
    using Cell = typename Map::cell_type;
    static constexpr bool one_partition = !is_join_partitioned_view<Map>;
    static constexpr bool store_hash = requires(const Cell & cell) { cell.saved_hash; };
    static constexpr bool prefetch_asof = std::is_same_v<typename Map::mapped_type, AsofRowRefs>;
    static constexpr HashTableNoState no_state{};
    /// The slot row index is `UInt16`.
    static constexpr size_t max_rows = 1uz << 16;
    static_assert(!robin_hood || !one_partition, "Only the maps of a partitioned view switch to the Robin Hood mode");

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

    struct PartitionRing : TableRing
    {
        std::array<UInt16, amac_ring_size> partition{};
    };

    /// Partitions in the Robin Hood mode: how many cells the slot has walked from the home cell of its key.
    struct RobinHoodRing : PartitionRing
    {
        std::array<UInt32, amac_ring_size> distance{};
    };

    using WalkRing = std::conditional_t<
        one_partition,
        TableRing,
        std::conditional_t<robin_hood, RobinHoodRing, PartitionRing>>;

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
    const Cell * const * cell_bases = nullptr;
    size_t shift = 0;
    size_t cell_bits = 0;
    JoinPartitionDesc<Cell> table{};
    size_t first = 0;
    const UInt8 * skip_data = nullptr; /// indexed by the block row, not by the position
    const StoredKey * ready_keys = nullptr;
    Arena & pool;
    OnRow on_row;
    const UInt8 * used_flags = nullptr;

    [[nodiscard]] ALWAYS_INLINE const Cell * cellsOf(const Ring & ring [[maybe_unused]], size_t s [[maybe_unused]]) const
    {
        if constexpr (one_partition)
            return table.cells;
        else
            return cell_bases[ring.partition[s]];
    }

    [[nodiscard]] ALWAYS_INLINE size_t hashOf(const Cell & cell) const
    {
        if constexpr (store_hash)
            return cell.saved_hash;
        else
            return map.hash(cell.getKey());
    }

    ALWAYS_INLINE decltype(auto) keyHolderAt(size_t i [[maybe_unused]], size_t ind [[maybe_unused]])
    {
        if constexpr (reads_ready_keys)
            return ready_keys[i];
        else
            return key_getter.getKeyHolder(ind, pool);
    }

    ALWAYS_INLINE AmacStepResult miss(const Ring & ring, size_t s)
    {
        const size_t i = ring.row[s];
        on_row(i, first + i, AmacNotFound<Cell>{});
        return AmacStepResult::Done;
    }

    /// A nonzero key's offset is its one-based cell index across all partitions.
    [[nodiscard]] ALWAYS_INLINE size_t cellOffset(const Ring & ring, size_t s, const Cell * cell) const
    {
        size_t offset = static_cast<size_t>(cell - cellsOf(ring, s)) + 1;
        if constexpr (!one_partition)
            offset += size_t{ring.partition[s]} << cell_bits;
        return offset;
    }

    ALWAYS_INLINE AmacStepResult hit(const Ring & ring, size_t s, const Cell * cell, size_t offset)
    {
        const size_t i = ring.row[s];
        on_row(i, first + i, AmacFound<Cell>{cell, offset});
        return AmacStepResult::Done;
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
        auto && key_holder = keyHolderAt(i, ind);
        const auto & key = keyHolderGetKey(key_holder);
        if (Cell::isZero(key, no_state)) [[unlikely]]
        {
            /// The zero key lives outside the cell buffer, so resolve it synchronously.
            const Cell * cell = map.find(key);
            if (cell)
                on_row(i, ind, AmacFound<Cell>{cell, 0});
            else
                on_row(i, ind, AmacNotFound<Cell>{});
            return false;
        }
        const size_t hash = map.hash(key);
        ring.key[s] = key;
        if constexpr (!one_partition)
            ring.partition[s] = static_cast<UInt16>(static_cast<UInt32>(hash) >> shift);
        if constexpr (robin_hood)
            ring.distance[s] = 0;
        const Cell * cell = cellsOf(ring, s) + (hash & table.mask);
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
                    return hit(ring, s, cell, cellOffset(ring, s, cell));
                case AsofStage::FindKey:
                    break;
            }
        }
        else if constexpr (prefetch_used_flags)
        {
            if (const size_t offset = ring.pending_offsets[s])
            {
                ring.pending_offsets[s] = 0;
                return hit(ring, s, cell, offset);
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
                __builtin_prefetch(used_flags + offset, 0, 3);
                ring.pending_offsets[s] = offset;
                return AmacStepResult::Advance;
            }
            else
                return hit(ring, s, cell, cellOffset(ring, s, cell));
        }
        const Cell * cells = cellsOf(ring, s);
        if constexpr (robin_hood)
        {
            /// Robin Hood miss rule (`HashTable::findCellRobinHood`): absent once a cell past home is closer to its own home.
            const size_t place = static_cast<size_t>(cell - cells);
            const size_t distance = ring.distance[s];
            if (distance && (common::subIgnoreOverflow(place, hashOf(*cell)) & table.mask) < distance)
                return miss(ring, s);
            ring.distance[s] = static_cast<UInt32>(distance + 1);
        }
        if (++cell == cells + table.mask + 1) [[unlikely]]
            cell = cells;
        ring.cell[s] = cell;
        prefetchCell(cell);
        return AmacStepResult::Advance;
    }
};

template <typename Map>
concept AmacWalkableMap = requires(const Map & map)
{
    { map.desc(0) } -> std::convertible_to<JoinPartitionDesc<typename Map::cell_type>>;
    requires sizeof(typename Map::key_type) > 2;
};

/// `LowCardinality` stays on `PrefetchingLookup` so lookups deduplicate per dictionary index.
template <typename KeyGetter, typename Map, bool robin_hood>
constexpr bool amac_probe_supported = AmacWalkableMap<Map> && (!robin_hood || is_join_partitioned_view<Map>)
    && !is_low_cardinality_join_key_getter<KeyGetter>;

/// Requires a frozen table whose Robin Hood mode is `robin_hood`, and at most `AmacFindPolicy::max_rows` rows.
template <bool robin_hood, bool prefetch_used_flags = false>
struct AmacLookup
{
    static constexpr bool retires_rows_in_order = false;

    template <HashJoin::Type TYPE, typename Maps>
    using KeyGetterOf = typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type;

    template <HashJoin::Type TYPE, typename Maps>
    static constexpr bool supports = amac_probe_supported<KeyGetterOf<TYPE, Maps>, JoinMapOf<TYPE, Maps>, robin_hood>
        || amac_probe_supported<KeyGetterOf<TYPE, Maps>, JoinPartitionedFormOf<TYPE, Maps>, robin_hood>;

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
        return args.table.visitForm<TYPE, Maps>([&]<typename Form>(const Form & map) ALWAYS_INLINE -> size_t
        {
            if constexpr (!amac_probe_supported<KeyGetterOf<TYPE, Maps>, Form, robin_hood>)
                UNREACHABLE();
            else
                return runOn<TYPE, Maps, fast_path, row_list>(args, map, on_row);
        });
    }

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename Map, typename OnRow>
    ALWAYS_INLINE static size_t runOn(const FindKeysArgs & args, const Map & map, OnRow && on_row)
    {
        using Cell = typename Map::cell_type;
        using KeyGetter = KeyGetterOf<TYPE, Maps>;
        using Policy = AmacFindPolicy<KeyGetter, Map, robin_hood, fast_path, std::decay_t<OnRow>, prefetch_used_flags>;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
        static_assert(std::is_void_v<decltype(on_row(0uz, 0uz, AmacNotFound<Cell>{}))>, "The ring cannot stop at a row");

        static_assert(!row_list, "The ring looks up a range of rows, not a row list");
        chassert(map.isFrozen(), "The table was not frozen");
        if constexpr (is_join_partitioned_view<Map>)
            chassert(map.isRobinHood() == robin_hood);
        decltype(auto) key_getter = keyGetterFor<Policy, KeyGetter, is_asof_join>(args);

        const size_t size = args.rows.size;
        chassert(size <= Policy::max_rows);
        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
        {
            if (size)
                skip_data = skipBytesOf(args);
        }
        Arena pool;
        const typename Policy::StoredKey * ready_keys = nullptr;
        if constexpr (Policy::reads_ready_keys)
            ready_keys = prepareKeys<TYPE, Maps>(args, skip_data);

        Policy policy{
            .key_getter = key_getter,
            .map = map,
            .table = map.desc(0),
            .first = args.rows.first,
            .skip_data = skip_data,
            .ready_keys = ready_keys,
            .pool = pool,
            .on_row = on_row,
            .used_flags = args.used_flags};
        if constexpr (is_join_partitioned_view<Map>)
        {
            policy.cell_bases = map.cellBases();
            policy.cell_bits = map.cellBits();
            policy.shift = map.partitionShift();
        }
        /// Inlined, so that what `on_row` captured by reference stays in registers, like the fields of the frame-local policy.
        [[clang::always_inline]] amacRun(policy, size);
        return size;
    }
};

}
