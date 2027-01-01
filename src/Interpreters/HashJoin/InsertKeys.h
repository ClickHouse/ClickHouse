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

/// A two-level map skips the size check of `shouldUseJoinPrefetch`: it would add up the sizes of all the buckets for
/// every block.
template <typename KeyGetter, typename Map>
bool insertPrefetches(bool enable_prefetch, const Map & map)
{
    if constexpr (join_prefetch_supported<KeyGetter, Map>)
        return Map::NUM_BUCKETS > 1 ? enable_prefetch : shouldUseJoinPrefetch(enable_prefetch, &map);
    else
        return false;
}

/// Keeping this loop out of line preserves the overlap of cache misses with software prefetch.
template <typename Maps, typename Map, typename KeyGetter>
bool HashJoinTable::InsertContext::insert(
    Map & map, KeyGetter & getter, const JoinGrowthStop & stop, const UInt8 * skip_data, std::atomic<size_t> & key_count)
{
    using Mapped = typename Maps::MappedType;

    /// A local copy avoids reloading the getter after an out-of-line list insertion.
    std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &> key_getter = getter;

    const size_t size = keys.join_mask_column.getSize();
    constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;
    const bool use_prefetch = insertPrefetches<KeyGetter>(enable_software_prefetch, map);

    constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
    if constexpr (prepared)
        key_getter.prepareRange({0, size}, skip_data);

    auto prefetcher = makeJoinPrefetcher(
        use_prefetch,
        size,
        [&](size_t k) __attribute__((always_inline))
        {
            if constexpr (can_prefetch)
            {
                if (prepared && skip_data[k])
                    return;
                map.prefetch(key_getter.getKeyHolder(k, pool));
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

    for (size_t ind = 0; ind < size; ++ind)
    {
        if constexpr (can_prefetch)
            prefetcher.prefetchAt(ind);

        if (skip_data && skip_data[ind])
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

    const size_t num_rows = keys.join_mask_column.getSize();
    chassert(slots.size() == 1);

    const bool prefetches = insertPrefetches<KeyGetter>(context.enable_software_prefetch, map);
    auto key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(
        keys.key_columns, key_sizes, {},
        joinKeyRows<KeyGetter>(keys.null_map, keys.join_mask_column, ScatteredBlock::Selector(num_rows), prefetches));

    IColumn::Filter mask;
    const UInt8 * skip = keys.buildRowSkipData(mask);
    if constexpr (PreparedKeyGetter<KeyGetter>)
        skip = key_getter.skipOrAllSelected(skip);

    bool complete = true;
    if (num_rows)
    {
        if (const size_t growth = slots.prepareSlot(map, 0))
            context.reportAllocation(growth);
        const auto & stop = slots.growthStop(0);
        /// An earlier block may have filled the slot. A lookup still needs a free cell.
        complete = !stop.growth_refused && context.insert<Maps>(map, key_getter, stop, skip, num_keys);
    }

    if constexpr (requires { key_getter.hashed_keys; })
    {
        /// The insert loop updates this getter by reference.
        static_assert(!std::is_trivially_copyable_v<KeyGetter>);
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, key_getter.emplaced_keys - key_getter.hashed_keys);
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, key_getter.hashed_keys);
    }
    if constexpr (is_asof_join || std::is_same_v<Maps, HashJoin::MapsAll>)
        context.referenced = true;
    return complete;
}

}
