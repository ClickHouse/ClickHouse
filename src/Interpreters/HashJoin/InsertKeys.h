#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/RowRefs.h>
#include <Common/ProfileEvents.h>
#include <base/scope_guard.h>

#include <atomic>
#include <type_traits>

namespace ProfileEvents
{
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

namespace DB::JoinBuild
{

/// The rows of one insert: the range `[first, first + size)`, or, with `rows` set, the increasing rows `rows[0..size)`.
struct BuildRows
{
    size_t first = 0;
    const UInt64 * rows = nullptr;
    size_t size = 0;
};

struct InsertKeysArgs
{
    BuildRows rows;
    ConstNullMapPtr null_map = nullptr;
    const JoinCommon::JoinMask & join_mask;
    Arena & pool;
    bool enable_prefetch = false;
    std::atomic<size_t> & num_keys;
    const UInt8 * skip = nullptr;

    UInt32 block_no = 0;
    bool any_take_last_row = false;
    bool must_keep_right_blocks = false;
    const IColumn * asof_column = nullptr;
    TypeIndex asof_type{};
    ASOFJoinInequality asof_inequality{};
};

template <typename Maps, bool row_list, typename Map, typename KeyGetter>
NO_INLINE BuildResult insertKeys(Map & map, KeyGetter & key_getter_, const InsertKeysArgs & args)
{
    using Mapped = typename Maps::MappedType;
    /// Locals, and a copy of the getter when it is trivially copyable, so that the loop does not reload them after its stores and calls.
    std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &> key_getter = key_getter_;

    const size_t size = args.rows.size;
    const size_t first [[maybe_unused]] = args.rows.first;
    const UInt64 * const list [[maybe_unused]] = args.rows.rows;
    const ConstNullMapPtr null_map = args.null_map;
    const JoinCommon::JoinMask & join_mask = args.join_mask;
    Arena & pool = args.pool;
    [[maybe_unused]] const UInt32 block_no = args.block_no;
    [[maybe_unused]] const bool any_take_last_row = args.any_take_last_row;
    [[maybe_unused]] const IColumn * const asof_column = args.asof_column;
    [[maybe_unused]] const TypeIndex asof_type = args.asof_type;
    [[maybe_unused]] const ASOFJoinInequality asof_inequality = args.asof_inequality;
    const auto row_of = [&](size_t i) ALWAYS_INLINE -> size_t
    {
        if constexpr (row_list)
            return list[i];
        else
            return first + i;
    };

    BuildResult result;
    size_t new_keys = 0;
    SCOPE_EXIT({ args.num_keys.fetch_add(new_keys, std::memory_order_relaxed); });

    constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;
    bool use_prefetch = false;
    if constexpr (can_prefetch)
        use_prefetch = shouldUseJoinPrefetch(args.enable_prefetch, &map);

    /// Prepare keys before creating the prefetcher so look-ahead calibration times only the lookups.
    constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
    [[maybe_unused]] const UInt8 * const skip = args.skip;
    if constexpr (prepared)
    {
        if constexpr (row_list)
            key_getter.prepareAscendingRows({list, size}, skip);
        else
            key_getter.prepareRange({first, first + size}, skip);

        /// `NULL` keys are skipped via `skip`, but still keep the block for `RIGHT` and `FULL` joins.
        if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        {
            UInt8 any_null = 0;
            if (null_map)
                for (size_t i = 0; i < size; ++i)
                    any_null |= (*null_map)[row_of(i)];
            result.is_inserted |= any_null != 0;
        }
    }

    auto prefetcher = makeJoinPrefetcher(
        use_prefetch,
        size,
        [&](size_t k) ALWAYS_INLINE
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
                /// `NULL` keys are not inserted, but their block is kept for `RIGHT` and `FULL` joins.
                if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
                    result.is_inserted = true;
                continue;
            }

            if (join_mask.isRowFiltered(ind))
                continue;
        }

        auto emplace_result = key_getter.emplaceKey(map, ind, pool);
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
                emplace_result.getMapped().insert(RowRef(block_no, ind).encode(), pool);
                result.all_values_unique = false;
            }
        }
        else
            static_assert(SetJoinMaps<Maps>);
    }

    if constexpr (SetJoinMaps<Maps>)
        result.is_inserted = args.must_keep_right_blocks && new_keys != 0;
    else if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        result.is_inserted |= new_keys != 0;
    else
        result.is_inserted = true;
    return result;
}

}

namespace DB
{

template <typename Maps>
BuildResult
HashJoinTable::insert(const InsertSettings & settings, const InsertRows & rows, size_t stream, absl::FunctionRef<void(size_t)> add_bytes)
{
    /// An insert may move the cells of a bucket, and the AMAC lookup reads them from where `freezeForProbing` listed them.
    chassert(
        amac_support == AmacSupport::Unsupported,
        "A hash join table that the AMAC lookup may take got an insert after `freezeForProbing`");
    return dispatchType([&]<Type TYPE>() { return insertTyped<TYPE, Maps>(settings, rows, arena(stream), add_bytes); });
}

template <HashJoin::Type TYPE, typename Maps>
BuildResult HashJoinTable::insertTyped(
    const InsertSettings & settings, const InsertRows & rows, Arena & arena, absl::FunctionRef<void(size_t)> add_bytes)
{
    if constexpr (!std::is_void_v<JoinPartitionedFormOf<TYPE, Maps>>)
    {
        if (isPartitioned())
            return insertInto<TYPE, Maps>(partitionedView<TYPE, Maps>(), settings, rows, arena, add_bytes);
    }
    return insertInto<TYPE, Maps>(singleView<TYPE, Maps>(), settings, rows, arena, add_bytes);
}

template <HashJoin::Type TYPE, typename Maps, typename Map>
BuildResult HashJoinTable::insertInto(
    Map & map, const InsertSettings & settings, const InsertRows & rows, Arena & arena, absl::FunctionRef<void(size_t)> add_bytes)
{
    using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

    KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);

    JoinBuild::InsertKeysArgs args{
        .rows = {},
        .null_map = rows.null_map,
        .join_mask = rows.join_mask,
        .pool = arena,
        .enable_prefetch = settings.enable_software_prefetch,
        .num_keys = num_keys,
        .block_no = rows.stored_block_no,
        .any_take_last_row = settings.any_take_last_row,
        .must_keep_right_blocks = settings.must_keep_right_blocks,
    };
    if constexpr (is_asof_join)
    {
        args.asof_column = rows.key_columns.back();
        args.asof_type = *settings.asof_type;
        args.asof_inequality = settings.asof_inequality;
    }
    if constexpr (PreparedKeyGetter<KeyGetter>)
        args.skip = key_getter.skipOrAllSelected(buildRowSkipData(rows.null_map, rows.join_mask, key_getter.skip_buffer));

    const size_t arena_bytes_before = arena.allocatedBytes();
    const size_t buffer_bytes_before = map.getBufferSizeInBytes();
    SCOPE_EXIT({
        const size_t buffer_bytes = map.getBufferSizeInBytes();
        add_bytes(arena.allocatedBytes() - arena_bytes_before + buffer_bytes - buffer_bytes_before);
        if constexpr (is_join_partitioned_view<Map>)
            publishPartitionCapacity(map.commonCapacity(), buffer_bytes, map.isRobinHood());
    });

    const ScatteredBlock::Selector & selector = rows.selector;
    BuildResult result;
    if (selector.isContinuousRange())
    {
        const auto range = selector.getRange();
        args.rows = {.first = range.first, .size = range.second - range.first};
        result = JoinBuild::insertKeys<Maps, /*row_list=*/false>(map, key_getter, args);
    }
    else
    {
        const auto & indexes = selector.getIndexes().getData();
        args.rows = {.rows = indexes.data(), .size = indexes.size()};
        result = JoinBuild::insertKeys<Maps, /*row_list=*/true>(map, key_getter, args);
    }

    if constexpr (requires { key_getter.hashed_keys; })
    {
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, key_getter.emplaced_keys - key_getter.hashed_keys);
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, key_getter.hashed_keys);
    }
    return result;
}

}
