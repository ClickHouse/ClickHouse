#pragma once

#include <Columns/ColumnLowCardinality.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/RowRefs.h>
#include <Common/ProfileEvents.h>
#include <base/scope_guard.h>

#include <array>
#include <atomic>
#include <cmath>
#include <optional>
#include <type_traits>

namespace ProfileEvents
{
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

/// The build insert of the hash join: the emplace step, `insertKeys`, which stores each row that the emplace step emplaces,
/// and the part of `HashJoinTable::insert` that depends on the key type.
namespace DB::JoinBuild
{

/// The rows of one insert: the range `[first, first + size)`, or, with `rows` set, the increasing rows `rows[0..size)`.
struct BuildRows
{
    size_t first = 0;
    const UInt64 * rows = nullptr;
    size_t size = 0;
};

/// One insert into one map: what it reads besides the map and the key getter, and where it writes. No other insert into the
/// map runs meanwhile.
struct InsertKeysArgs
{
    BuildRows rows;
    std::optional<NullMapView> null_map;
    const JoinCommon::JoinMask & join_mask;
    Arena & pool;
    bool enable_prefetch = false;
    /// The insert adds its count of new keys here, also when it throws: the keys added before the throw stay in the map.
    std::atomic<size_t> & num_keys;
    /// For a key getter that builds many keys at once (`PreparedJoinKeys`): the skip bytes of the block, and, if set, the
    /// keys that the slot scatter of the parallel layout built for every row of the block that it routed (`buildAllKeys`).
    const UInt8 * skip = nullptr;
    const PaddedPODArray<UInt128> * prebuilt_keys = nullptr;
    /// Set when the rows may fill a bucket that must not grow, see `JoinGrowthStop`.
    const JoinGrowthStop * growth_stop = nullptr;

    /// What storing a row reads. The `ASOF` fields are set only for `MapsAsof`.
    UInt32 block_no = 0;
    bool any_take_last_row = false;
    const IColumn * asof_column = nullptr;
    TypeIndex asof_type{};
    ASOFJoinInequality asof_inequality{};
};

/// A two-level map skips the size check of `shouldUseJoinPrefetch`: summing its buckets would race with the resizes that
/// other threads do under their own slot locks.
template <typename KeyGetter, typename Map>
bool insertPrefetches(bool enable_prefetch, const Map & map)
{
    if constexpr (join_prefetch_supported<KeyGetter, Map>)
        return Map::NUM_BUCKETS > 1 ? enable_prefetch : shouldUseJoinPrefetch(enable_prefetch, &map);
    else
        return false;
}

/// Emplaces the selected rows in order, skipping NULL keys and rows excluded by the ON mask. Each call to `store` must
/// finish before the next emplace, which may move cells. Returns whether a NULL key was skipped.
/// Stops after the row that sets `args.growth_stop->growth_refused`.
/// Inline the loop so the values that `store` captures from `insertKeys` can stay in registers.
template <typename Maps, bool row_list, typename Map, typename KeyGetter, typename Store>
ALWAYS_INLINE bool emplaceWithPrefetch(Map & map, KeyGetter & key_getter_, const InsertKeysArgs & args, Store && store)
{
    /// Copy the getter when that is cheap: the loop reloads a getter behind a reference after every out-of-line `RowRefList::insert`.
    std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &> key_getter = key_getter_;

    /// Locals, so that the stores in the loop do not make it reload them.
    const size_t size = args.rows.size;
    const size_t first [[maybe_unused]] = args.rows.first;
    const UInt64 * const list [[maybe_unused]] = args.rows.rows;
    const std::optional<NullMapView> null_map = args.null_map;
    const JoinCommon::JoinMask & join_mask = args.join_mask;
    Arena & pool = args.pool;
    const JoinGrowthStop * const growth_stop = args.growth_stop;
    const auto row_of = [&](size_t i) __attribute__((always_inline)) -> size_t
    {
        if constexpr (row_list)
            return list[i];
        else
            return first + i;
    };

    constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;
    const bool use_prefetch = insertPrefetches<KeyGetter>(args.enable_prefetch, map);

    bool skipped_null_key = false;

    /// A prepared key getter builds the keys of many rows at once, and builds no key for a row that the skip bytes of the
    /// block mark. Its keys are prepared before the prefetcher is created, so that the prefetcher times only the lookups
    /// when it calibrates its look-ahead. A row list is in ascending order.
    constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
    [[maybe_unused]] const UInt8 * const skip = args.skip;
    if constexpr (prepared)
    {
        if (args.prebuilt_keys && size)
            key_getter.usePrebuiltKeys(*args.prebuilt_keys, row_of(0));
        else if constexpr (row_list)
            key_getter.prepareAscendingRows({list, size}, skip);
        else
            key_getter.prepareRange({first, first + size}, skip);

        /// The loop below skips the rows with a NULL key by the skip bytes. As with the other key getters, such a row still
        /// keeps the block. ALL and ASOF maps keep every block anyway.
        if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        {
            UInt8 any_null = 0;
            if (null_map)
                for (size_t i = 0; i < size; ++i)
                    any_null |= (*null_map)[row_of(i)];
            skipped_null_key = any_null != 0;
        }
    }

    auto prefetcher = makeJoinPrefetcher(
        use_prefetch,
        size,
        [&](size_t k) __attribute__((always_inline))
        {
            if constexpr (can_prefetch)
            {
                const size_t row = row_of(k);
                if (prepared && skip[row])
                    return;
                map.prefetch(key_getter.getKeyHolder(row, pool));
            }
        });

    for (size_t i = 0; i < size; ++i)
    {
        if constexpr (can_prefetch)
            prefetcher.prefetchAt(i);

        const size_t ind = row_of(i);

        if constexpr (prepared)
        {
            if (skip[ind])
                continue;
        }
        else
        {
            chassert(!null_map || ind < null_map->size());
            if (null_map && (*null_map)[ind])
            {
                skipped_null_key = true;
                continue;
            }

            if (join_mask.isRowFiltered(ind))
                continue;
        }

        auto emplace_result = key_getter.emplaceKey(map, ind, pool);
        const bool inserted = emplace_result.isInserted();
        store(ind, emplace_result);

        /// Only a new key can find its bucket full.
        if (inserted && growth_stop && unlikely(growth_stop->growth_refused))
            break;
    }
    return skipped_null_key;
}

/// Inserts the rows `args.rows` into `map`, and stores each row right after the emplace of its key. The `is_inserted` it returns
/// comes from these rows only. The result has `capacity_limit_reached` if the insert stopped after a row that set
/// `args.growth_stop->growth_refused`.
///
/// Kept out of line: with the libc++ 23 headers the inliner folds the loop into its caller, which then overlaps fewer of its
/// independent cache misses with join software prefetch on (TPC-H Q9 1.3x slower at 4 to 16 threads on aarch64).
template <typename Maps, bool row_list, typename Map, typename KeyGetter>
NO_INLINE BuildResult insertKeys(Map & map, KeyGetter & key_getter, const InsertKeysArgs & args)
{
    using Mapped = typename Maps::MappedType;

    /// Locals, so that the stores and calls of the loop do not make it reload them from `args`.
    [[maybe_unused]] const UInt32 block_no = args.block_no;
    [[maybe_unused]] const bool any_take_last_row = args.any_take_last_row;
    [[maybe_unused]] Arena & pool = args.pool;
    [[maybe_unused]] const IColumn * const asof_column = args.asof_column;
    [[maybe_unused]] const TypeIndex asof_type = args.asof_type;
    [[maybe_unused]] const ASOFJoinInequality asof_inequality = args.asof_inequality;

    /// The store writes `result` only for a key that is already in the map. The loop has no register left for it, so a write on
    /// every row would cost a load and a store.
    BuildResult result;
    /// Also counts the keys inserted before a throw, as the caller does for the bytes.
    size_t new_keys = 0;
    SCOPE_EXIT({ args.num_keys.fetch_add(new_keys, std::memory_order_relaxed); });

    const bool skipped_null_key = emplaceWithPrefetch<Maps, row_list>(
        map,
        key_getter,
        args,
        [&]([[maybe_unused]] size_t ind, auto & emplace_result) __attribute__((always_inline))
        {
            new_keys += emplace_result.isInserted();

            if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
            {
                Mapped * time_series_map = &emplace_result.getMapped();
                if (emplace_result.isInserted())
                    time_series_map = new (time_series_map) Mapped(createAsofRowRef(asof_type, asof_inequality));
                (*time_series_map)->insert(*asof_column, block_no, ind);
            }
            else if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
            {
                if (emplace_result.isInserted())
                    new (&emplace_result.getMapped()) Mapped(block_no, ind);
                else if (any_take_last_row)
                {
                    new (&emplace_result.getMapped()) Mapped(block_no, ind);
                    result.is_inserted = true;
                }
            }
            else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
            {
                if (emplace_result.isInserted())
                    new (&emplace_result.getMapped()) Mapped(block_no, ind);
                else
                {
                    /// A single ref is stored inline in the value of the hash table; the first duplicate
                    /// switches the value to a pointer to an arena-allocated list of refs.
                    emplace_result.getMapped().insert(RowRef(block_no, ind).encode(), pool);
                    result.all_values_unique = false;
                }
            }
            else
            {
                /// A set map holds no reference to a right row, so there is nothing to do beyond adding the key.
                /// The key is still counted: `~HashJoin` statistics and the runtime filter read the key count.
                static_assert(SetJoinMaps<Maps>);
            }
        });
    if constexpr (std::is_same_v<Maps, HashJoin::MapsOne> || SetJoinMaps<Maps>)
        result.is_inserted |= new_keys != 0;
    /// NULL keys are not inserted into the hash table; their block is kept for RIGHT and FULL joins. A set map is never used by
    /// one of those.
    if constexpr (!SetJoinMaps<Maps>)
        result.is_inserted |= skipped_null_key;
    result.capacity_limit_reached = args.growth_stop && args.growth_stop->growth_refused;
    return result;
}

}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

template <typename Maps>
BuildResult HashJoinTable::insert(
    const InsertSettings & settings,
    const InsertRows & rows,
    size_t stream,
    absl::FunctionRef<void(size_t, bool)> add_bytes,
    absl::FunctionRef<bool(size_t)> reserve_arena)
{
    /// Rehashing a bucket invalidates the cell pointers cached by `freezeForProbing`.
    chassert(amac_support == AmacSupport::Unsupported, "insert must not run after freezeForProbing");
    return dispatchType([&]<Type TYPE>() { return insertTyped<TYPE, Maps>(settings, rows, arena(stream), add_bytes, reserve_arena); });
}

template <HashJoin::Type TYPE, typename Maps>
BuildResult HashJoinTable::insertTyped(
    const InsertSettings & settings,
    const InsertRows & rows,
    Arena & arena,
    absl::FunctionRef<void(size_t, bool)> add_bytes,
    absl::FunctionRef<bool(size_t)> reserve_arena)
{
    using Map = JoinMapOf<TYPE, Maps>;
    using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

    Map & map = typedMap<TYPE, Maps>(*this);

    std::vector<ScatteredBlock::Selector> scattered;
    std::span<const ScatteredBlock::Selector> per_slot(&rows.selector, 1);
    /// If the key getter can build its keys ahead, the scatter builds them here once, for the inserts of all slots.
    PaddedPODArray<UInt128> prebuilt_keys;
    [[maybe_unused]] std::optional<std::array<UInt32, Map::NUM_BUCKETS>> bucket_rows_array;
    UInt32 * bucket_rows = nullptr;
    /// Only the parallel layout has more than one slot, and only its maps have more than one bucket.
    if constexpr (Map::NUM_BUCKETS > 1)
    {
        if (slots.size() > 1 && rows.selector.size())
        {
            /// Only `rowsFitInRound` reads them, in a round that refuses the growth.
            if (round_refuses_growth)
                bucket_rows = bucket_rows_array.emplace().data();
            scattered = scatterBySlot<TYPE, is_asof_join>(map, rows, prebuilt_keys, bucket_rows);
            per_slot = scattered;
        }
    }
    else
        chassert(slots.size() == 1);
    if constexpr (!PreparedKeyGetter<KeyGetter>)
        chassert(prebuilt_keys.empty(), "Join keys were built ahead for a key getter that does not read them");
    if (!prebuilt_keys.empty() && prebuilt_keys.size() != rows.key_columns.at(0)->size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "{} join keys were built ahead for a block of {} rows",
            prebuilt_keys.size(),
            rows.key_columns.at(0)->size());

    const bool prefetches = JoinBuild::insertPrefetches<KeyGetter>(settings.enable_software_prefetch, map);
    /// Parallel slot inserts touch a fraction of the block, and prefetching scattered rows jumps wider than one chunk.
    if constexpr (!std::is_same_v<ColumnsHashing::SparseState<KeyGetter>, KeyGetter>)
    {
        if (per_slot.size() > 1 || (prefetches && !rows.selector.isContinuousRange()))
        {
            auto key_getter = createJoinKeyGetter<ColumnsHashing::SparseState<KeyGetter>, is_asof_join>(
                rows.key_columns, key_sizes, {}, {.skips_rows = true});
            return insertWithGetter<TYPE, Maps>(
                settings, rows, arena, add_bytes, reserve_arena, map, per_slot, prebuilt_keys, bucket_rows, key_getter);
        }
    }
    KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(
        rows.key_columns, key_sizes, {}, joinKeyRows<KeyGetter>(rows.null_map, rows.join_mask, rows.selector, prefetches));
    return insertWithGetter<TYPE, Maps>(
        settings, rows, arena, add_bytes, reserve_arena, map, per_slot, prebuilt_keys, bucket_rows, key_getter);
}

template <HashJoin::Type TYPE, typename Maps, typename Map, typename KeyGetter>
BuildResult HashJoinTable::insertWithGetter(
    const InsertSettings & settings,
    const InsertRows & rows,
    Arena & arena,
    absl::FunctionRef<void(size_t, bool)> add_bytes,
    absl::FunctionRef<bool(size_t)> reserve_arena,
    Map & map,
    std::span<const ScatteredBlock::Selector> per_slot,
    const PaddedPODArray<UInt128> & prebuilt_keys,
    const UInt32 * bucket_rows,
    KeyGetter & key_getter)
{
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

    JoinBuild::InsertKeysArgs args{
        .rows = {},
        .null_map = rows.null_map,
        .join_mask = rows.join_mask,
        .pool = arena,
        .enable_prefetch = settings.enable_software_prefetch,
        .num_keys = num_keys,
        .prebuilt_keys = prebuilt_keys.empty() ? nullptr : &prebuilt_keys,
        .block_no = rows.stored_block_no,
        .any_take_last_row = settings.any_take_last_row,
    };
    if constexpr (is_asof_join)
    {
        args.asof_column = rows.key_columns.back();
        args.asof_type = *settings.asof_type;
        args.asof_inequality = settings.asof_inequality;
    }
    /// The skip bytes of the block, for the inserts of all slots.
    if constexpr (PreparedKeyGetter<KeyGetter>)
        args.skip = key_getter.skipOrAllSelected(buildRowSkipData(rows.null_map, rows.join_mask, key_getter.skip_buffer));

    /// No other call allocates in `arena` meanwhile. The guard also counts what was allocated before a throw, as the slots do below.
    const size_t arena_bytes_before = arena.allocatedBytes();
    SCOPE_EXIT({ add_bytes(arena.allocatedBytes() - arena_bytes_before, /*buffers=*/false); });

    BuildResult result;
    if constexpr (!SetJoinMaps<Maps>)
        result.is_inserted = !std::is_same_v<Maps, HashJoin::MapsOne>;

    /// What a row can add to the arena: a row-list node, see `RowRefList::insert`, aligned after a string, and its new string
    /// key, copied whole. Each row counts the average bytes per row of the key columns. A `LowCardinality` column leaves a
    /// shared dictionary out of its bytes, so its rows count the average value of its dictionary instead.
    constexpr size_t node_bytes = std::is_same_v<Maps, HashJoin::MapsAll> ? sizeof(RowRefList::Batch) + alignof(RowRefList::Batch) - 1 : 0;
    constexpr bool copies_keys = copiesKeysToArena(TYPE);
    double key_bytes_per_row = 0;
    if constexpr (copies_keys)
    {
        for (const auto * column : rows.key_columns)
        {
            const IColumn * values = column;
            if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column))
                values = low_cardinality->getDictionary().getNestedNotNullableColumn().get();
            if (const size_t num_values = values->size())
                key_bytes_per_row += static_cast<double>(values->byteSize()) / static_cast<double>(num_values);
        }
    }
    const auto arena_bytes_of = [&](size_t num_rows)
    { return num_rows * node_bytes + static_cast<size_t>(std::ceil(static_cast<double>(num_rows) * key_bytes_per_row)); };

    auto insert_slot = [&](size_t slot) -> bool
    {
        const ScatteredBlock::Selector & selector = per_slot[slot];
        const size_t bytes_before = slots.slotBytes(map, slot);
        /// Under the slot lock so a concurrent limit check cannot miss this slot. Also when an insert throws: the
        /// rows before it stay in the map, and `StorageJoin` keeps serving them.
        SCOPE_EXIT({ add_bytes(slots.slotBytes(map, slot) - bytes_before, /*buffers=*/true); });

        /// The slots of a block are inserted one after another, so they can share `args`.
        args.growth_stop = nullptr;
        if (round_sized)
        {
            slots.applyRoundBucketSize(map, slot);
            const auto & stop = slots.growthStop(slot);
            /// Another insert of this round filled a bucket of the slot above its limit: each key more takes a free cell that a
            /// key search needs.
            if (stop.growth_refused)
                return false;
            if (stop.growth_disabled && !rowsFitInRound(map, slot, bucket_rows, selector.size()))
                args.growth_stop = &stop;
        }
        else
            slots.reserveOnFirstInsert(map, slot);

        auto insert_part = [&](size_t begin, size_t end)
        {
            if (selector.isContinuousRange())
            {
                args.rows = {.first = selector.getRange().first + begin, .size = end - begin};
                return JoinBuild::insertKeys<Maps, /*row_list=*/false>(map, key_getter, args);
            }
            args.rows = {.rows = selector.getIndexes().getData().data() + begin, .size = end - begin};
            return JoinBuild::insertKeys<Maps, /*row_list=*/true>(map, key_getter, args);
        };

        /// While the spill budget cannot hold what the arena may grow by, the part shrinks to half its rows, or to the rows that
        /// still fit in the current chunk if they are fewer: those need no new chunk. A part of keys longer than the average can
        /// grow the arena by more than it reserved: `add_bytes` counts the actual growth after the insert, and a round that
        /// checks the budget stops after the block if the budget is then exhausted.
        const size_t slot_rows = selector.size();
        size_t begin = 0;
        while (begin < slot_rows)
        {
            size_t part_rows = slot_rows - begin;
            if (arena_bytes_of(1))
            {
                const auto max_growth
                    = [&] { return arena.allocatedBytes() - arena_bytes_before + arenaGrowthBound(arena, arena_bytes_of(part_rows)); };
                while (!reserve_arena(max_growth()))
                {
                    if (part_rows == 1)
                        return false;
                    const size_t fit_rows = arena.remainingSpaceInCurrentMemoryChunk() / arena_bytes_of(1);
                    part_rows = std::max<size_t>(1, std::min(part_rows / 2, fit_rows));
                }
            }
            const BuildResult part_result = insert_part(begin, begin + part_rows);
            begin += part_rows;

            result.is_inserted |= part_result.is_inserted;
            result.all_values_unique &= part_result.all_values_unique;
            if (part_result.capacity_limit_reached)
                return false;
        }
        return true;
    };

    if (rows.selector.size())
        result.capacity_limit_reached = !slots.insert(per_slot, insert_slot);

    /// `emplaceWithPrefetch` takes a key getter that is not trivially copyable by reference, so these counts cover all slots.
    if constexpr (requires { key_getter.hashed_keys; })
    {
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, key_getter.emplaced_keys - key_getter.hashed_keys);
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, key_getter.hashed_keys);
    }
    if constexpr (SetJoinMaps<Maps>)
        result.is_inserted &= settings.must_keep_right_blocks;
    return result;
}

}
