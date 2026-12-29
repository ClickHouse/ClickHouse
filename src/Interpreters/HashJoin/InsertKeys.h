#pragma once

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/RowRefs.h>
#include <Interpreters/joinDispatch.h>
#include <Common/ProfileEvents.h>
#include <base/scope_guard.h>

#include <atomic>
#include <type_traits>
#include <utility>

namespace ProfileEvents
{
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

namespace DB
{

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

/// Keeping this loop out of line preserves the overlap of cache misses with software prefetch.
template <typename Maps, bool row_list, typename Map, typename KeyGetter>
bool HashJoinTable::InsertContext::insert(
    Map & map, KeyGetter & getter, const JoinGrowthStop & stop, const UInt8 * skip_data, std::atomic<size_t> & key_count,
    std::span<const UInt32> indexes)
{
    using Mapped = typename Maps::MappedType;

    /// A local copy avoids reloading the getter after an out-of-line list insertion.
    std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &> key_getter = getter;

    const size_t size = row_list ? indexes.size() : keys.join_mask_column.getSize();
    const auto row_of = [&](size_t i) __attribute__((always_inline)) { return row_list ? indexes[i] : i; };
    constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;
    const bool use_prefetch = insertPrefetches<KeyGetter>(enable_software_prefetch, map);

    /// The parallel scatter already prepared every key. A serial insert prepares them in order.
    constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
    if constexpr (prepared && !row_list)
        key_getter.prepareRange({0, size}, skip_data);
    /// `skip_data` includes the `ON` filter only for a prepared getter. For the others the loop reads the filter in place,
    /// because a merged copy takes a byte per row.
    const UInt8 * const filter = prepared || row_list ? nullptr : keys.join_mask_column.getRawDataOrNull();

    auto prefetcher = makeJoinPrefetcher(
        use_prefetch,
        size,
        [&](size_t k) __attribute__((always_inline))
        {
            if constexpr (can_prefetch)
            {
                const size_t row = row_of(k);
                if (prepared && !row_list && skip_data[row])
                    return;
                map.prefetch(key_getter.getKeyHolder(row, pool));
            }
        });

    size_t reported = stop.grown_cells;
    auto table_growth = [&]
    {
        const size_t cells = stop.grown_cells;
        return (cells - std::exchange(reported, cells)) * sizeof(typename Map::cell_type);
    };
    size_t new_keys = 0;
    bool unique = true;
    /// Count keys inserted before an exception too. A `Join` table keeps them.
    SCOPE_EXIT({
        key_count.fetch_add(new_keys, std::memory_order_relaxed);
        all_values_unique &= unique;
        referenced |= new_keys != 0 || !unique;
    });

    for (size_t i = 0; i < size; ++i)
    {
        if constexpr (can_prefetch)
            prefetcher.prefetchAt(i);

        const size_t ind = row_of(i);

        if (!row_list && ((skip_data && skip_data[ind]) || (filter && !filter[ind])))
            continue;

        if constexpr (join_map_copies_key<Map>)
        {
            if (checked)
            {
                auto holder = key_getter.getKeyHolder(ind, pool);
                const auto key = keyHolderGetKey(holder);
                /// Only a new key copies bytes into the arena.
                /// The zero cell stores an empty string without calling `keyHolderPersistKey`.
                const size_t growth = key.empty() ? 0 : pool.allocationGrowth(key.size());
                if (unlikely(growth) && !map.find(key) && !reserveChunk(growth, table_growth()))
                    return false;
            }
        }

        auto emplace_result = key_getter.emplaceKey(map, ind, pool);
        new_keys += emplace_result.isInserted();

        if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
        {
            Mapped * time_series_map = &emplace_result.getMapped();
            if (emplace_result.isInserted())
                time_series_map = new (time_series_map) Mapped(createAsofRowRef(*asof_type, asof_inequality));
            (*time_series_map)->insert(*keys.key_columns.back(), block_no, ind);
        }
        else if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        {
            if (emplace_result.isInserted())
                new (&emplace_result.getMapped()) Mapped(block_no, ind);
            else if (any_take_last_row)
            {
                new (&emplace_result.getMapped()) Mapped(block_no, ind);
                referenced = true;
            }
        }
        else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
        {
            if (emplace_result.isInserted())
                new (&emplace_result.getMapped()) Mapped(block_no, ind);
            else
            {
                auto allocate = [&]() -> RowRefList::Batch *
                {
                    using Batch = RowRefList::Batch;
                    if (checked)
                    {
                        const size_t growth = pool.allocationGrowth(sizeof(Batch), alignof(Batch));
                        if (unlikely(growth) && !reserveChunk(growth, table_growth()))
                            return nullptr;
                    }
                    return pool.alloc<Batch>();
                };
                if (!emplace_result.getMapped().tryInsert(RowRef(block_no, ind).encode(), allocate))
                    return false;
                unique = false;
            }
        }
        else
        {
            /// A set map holds no reference to a right row, so there is nothing to do beyond adding the key.
            /// The key is still counted: `~HashJoin` statistics and the runtime filter read the key count.
            static_assert(SetJoinMaps<Maps>);
        }

        if (emplace_result.isInserted() && unlikely(stop.growth_refused))
            return false;
    }
    if (const size_t bytes = table_growth())
        reportAllocation(bytes);
    return true;
}

template <typename Maps>
bool HashJoinTable::insertImpl(InsertContext & context)
{
    /// Rehashing a bucket invalidates the cell pointers cached by `freezeForProbing`.
    chassert(amac_support == AmacSupport::Unsupported, "insert must not run after freezeForProbing");
    return dispatchType([&]<Type TYPE>() { return insertTyped<TYPE, Maps>(context); });
}

template <HashJoin::Type TYPE, typename Maps>
bool HashJoinTable::insertTyped(InsertContext & context)
{
    const auto & keys = context.keys;
    using Map = JoinMapOf<TYPE, Maps>;
    using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

    Map & map = typedMap<TYPE, Maps>(*this);

    const auto & filter = keys.join_mask_column;
    const size_t num_rows = filter.getKind() == JoinCommon::JoinMask::Kind::AllFalse ? 0 : filter.getSize();
    const bool scatters = Map::NUM_BUCKETS > 1 && slots.size() > 1 && num_rows;
    if constexpr (Map::NUM_BUCKETS == 1)
        chassert(slots.size() == 1);

    auto insert_rows = [&]<typename Getter>(Getter key_getter) -> bool
    {
        PODArray<UInt32> indexes;
        VectorWithMemoryTracking<std::span<const UInt32>> per_slot;
        IColumn::Filter mask;
        const UInt8 * skip = nullptr;
        if (PreparedKeyGetter<Getter> || scatters)
            skip = keys.buildRowSkipData(mask);
        else if (keys.null_map)
            skip = keys.null_map->data();
        if constexpr (PreparedKeyGetter<Getter>)
            skip = key_getter.skipOrAllSelected(skip);

        if constexpr (Map::NUM_BUCKETS > 1)
            if (scatters)
                per_slot = scatterBySlot(map, key_getter, num_rows, skip, indexes);

        auto insert_slot = [&](size_t slot) -> bool
        {
            if (const size_t growth = slots.prepareSlot(map, slot))
                context.reportAllocation(growth);
            const auto & stop = slots.growthStop(slot);
            /// Another worker may have filled this slot. A lookup still needs a free cell.
            if (stop.growth_refused)
                return false;
            if constexpr (Map::NUM_BUCKETS > 1)
                if (!per_slot.empty())
                    return context.insert<Maps, true>(map, key_getter, stop, skip, num_keys, per_slot[slot]);
            return context.insert<Maps, false>(map, key_getter, stop, skip, num_keys);
        };

        const bool complete = !num_rows || (per_slot.empty() ? insert_slot(0) : slots.insert(per_slot, insert_slot));

        if constexpr (requires { key_getter.hashed_keys; })
        {
            /// The slot loops update this getter by reference, so the counts cover all slots.
            static_assert(!std::is_trivially_copyable_v<Getter>);
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, key_getter.emplaced_keys - key_getter.hashed_keys);
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, key_getter.hashed_keys);
        }
        if constexpr (is_asof_join || std::is_same_v<Maps, HashJoin::MapsAll>)
            context.referenced = true;
        return complete;
    };

    /// Each slot of a parallel build inserts a fraction of the block, and packing its keys in chunks would jump past them.
    if constexpr (Map::NUM_BUCKETS > 1 && !std::is_same_v<ColumnsHashing::SparseState<KeyGetter>, KeyGetter>)
        if (scatters)
            return insert_rows(createJoinKeyGetter<ColumnsHashing::SparseState<KeyGetter>, is_asof_join>(
                keys.key_columns, key_sizes, {}, {.skips_rows = true}));

    const bool prefetches = insertPrefetches<KeyGetter>(context.enable_software_prefetch, map);
    return insert_rows(createJoinKeyGetter<KeyGetter, is_asof_join>(
        keys.key_columns, key_sizes, {},
        joinKeyRows<KeyGetter>(keys.null_map, keys.join_mask_column, ScatteredBlock::Selector(num_rows), prefetches)));
}

}
