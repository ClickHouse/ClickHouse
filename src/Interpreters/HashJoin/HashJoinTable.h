#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/BuildSlots.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <Interpreters/JoinUtils.h>
#include <Columns/IColumn.h>
#include <Common/Arena.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <base/scope_guard.h>

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <any>
#include <array>
#include <bit>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <thread>
#include <unordered_set>

namespace ProfileEvents
{
extern const Event HashJoinPreallocatedElementsInHashTables;
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
extern const Event JoinProbePreAggregationRowsChecked;
extern const Event JoinProbePreAggregationGroups;
}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
}

/// Prefetching doesn't make sense for small hash tables, because they fit in caches entirely.
/// Returns the threshold (in bytes) above which prefetching is enabled in JOIN.
size_t getMinBytesForPrefetchInJoin();

/// Inserting an element into a hash table of the form `key -> reference to a row`, which will then be used by JOIN.
template <typename HashMap, typename KeyGetter>
struct Inserter
{
    /// `any_take_last_row` is read from the join once, before the loop that calls this. Reading it here
    /// costs a load per row: the map this writes to lives inside the join object, so the compiler cannot
    /// prove that the write leaves the flag alone and has to reload it.
    static ALWAYS_INLINE bool insertOne(
        bool any_take_last_row, HashMap & map, KeyGetter & key_getter, UInt32 stored_block_no, size_t i, Arena & pool, size_t & new_keys)
    {
        auto emplace_result = key_getter.emplaceKey(map, i, pool);
        new_keys += emplace_result.isInserted();

        const bool store_row = emplace_result.isInserted() || any_take_last_row;
        if (store_row)
            new (&emplace_result.getMapped()) typename HashMap::mapped_type(stored_block_no, i);
        return store_row;
    }

    /// A set map holds no reference to a right row, so there is nothing to do beyond adding the key.
    /// The key is still counted: `~HashJoin` statistics and the runtime filter read the key count.
    static ALWAYS_INLINE void insertKeyOnly(HashMap & map, KeyGetter & key_getter, size_t i, Arena & pool, size_t & new_keys)
    {
        new_keys += key_getter.emplaceKey(map, i, pool).isInserted();
    }

    /// Returns whether the map now refers to this row, so its block has to be kept.
    static ALWAYS_INLINE bool
    insertCount(HashMap & map, KeyGetter & key_getter, UInt32 stored_block_no, size_t i, Arena & pool, size_t & new_keys)
    {
        constexpr bool with_ref = std::is_same_v<typename HashMap::mapped_type, RowRefWithCount>;
        auto emplace_result = key_getter.emplaceKey(map, i, pool);
        const bool inserted = emplace_result.isInserted();
        if (inserted)
        {
            if constexpr (with_ref)
                new (&emplace_result.getMapped()) RowRefWithCount{RowRef(stored_block_no, i), 0};
            else
                new (&emplace_result.getMapped()) RowCount{};
            ++new_keys;
        }
        ++emplace_result.getMapped().remaining;
        return with_ref && inserted;
    }

    static ALWAYS_INLINE bool
    insertAll(HashMap & map, KeyGetter & key_getter, UInt32 stored_block_no, size_t i, Arena & pool, size_t & new_keys)
    {
        auto emplace_result = key_getter.emplaceKey(map, i, pool);
        new_keys += emplace_result.isInserted();

        if (emplace_result.isInserted())
            new (&emplace_result.getMapped()) typename HashMap::mapped_type(stored_block_no, i);
        else
        {
            /// A single ref is stored inline in the value of the hash table; the first duplicate
            /// switches the value to a pointer to an arena-allocated list of refs.
            emplace_result.getMapped().insert(RowRef(stored_block_no, i).encode(), pool);
        }
        return emplace_result.isInserted();
    }

    /// `asof_type` and `asof_inequality` are read from the join once, before the loop, for the reason
    /// given above `insertOne`: reading them here would be a load per row, and the type is behind an
    /// `std::optional` that was dereferenced on every row even though only an insert needs it.
    static ALWAYS_INLINE bool insertAsof(
        TypeIndex asof_type,
        ASOFJoinInequality asof_inequality,
        HashMap & map,
        KeyGetter & key_getter,
        UInt32 stored_block_no,
        size_t i,
        Arena & pool,
        size_t & new_keys,
        const IColumn & asof_column)
    {
        auto emplace_result = key_getter.emplaceKey(map, i, pool);
        new_keys += emplace_result.isInserted();
        typename HashMap::mapped_type * time_series_map = &emplace_result.getMapped();

        if (emplace_result.isInserted())
            time_series_map = new (time_series_map) typename HashMap::mapped_type(createAsofRowRef(asof_type, asof_inequality));
        (*time_series_map)->insert(asof_column, stored_block_no, i);
        return emplace_result.isInserted();
    }
};

/// Check if the hash table type supports the prefetch interface.
template <typename Map, typename KeyHolder>
concept HasPrefetchMemberFunc = requires
{
    {std::declval<Map>().prefetch(std::declval<KeyHolder>())};
};

/// True when software prefetch in the JOIN probe loop is feasible for the given key
/// getter / map combination: the key getter must compute keys cheaply and the map
/// must expose a `prefetch` member that takes the key holder produced by the getter.
template <typename KeyGetter, typename Map>
constexpr bool join_prefetch_supported = KeyGetter::has_cheap_key_calculation
    && HasPrefetchMemberFunc<
        std::remove_const_t<Map>,
        decltype(std::declval<KeyGetter &>().getKeyHolder(std::declval<size_t>(), std::declval<Arena &>()))>;

/// Decide at runtime whether prefetching should actually fire for a given map: the user
/// must have it enabled and the map must be large enough that we expect non-trivial
/// cache misses to amortize the prefetch cost.
template <typename Map>
ALWAYS_INLINE bool shouldUseJoinPrefetch(bool enable_prefetch, const Map * map)
{
    return enable_prefetch && map != nullptr
        && map->getBufferSizeInBytes() > getMinBytesForPrefetchInJoin();
}

template <typename Selector>
ALWAYS_INLINE size_t selectorIndexAt(const Selector & selector, size_t k)
{
    if constexpr (std::is_same_v<std::decay_t<Selector>, ScatteredBlock::Indexes>)
        return selector.getData()[k];
    else
        return selector.first + k;
}

/// Drives the adaptive software prefetch logic in the hash join probe loop.
template <typename PrefetchAction>
struct JoinPrefetcher
{
    bool use_prefetch = false;
    size_t total = 0;
    PrefetchAction prefetch_action;
    PrefetchingHelper prefetching{};
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    ALWAYS_INLINE void prefetchAt(size_t i)
    {
        if (!use_prefetch)
            return;

        /// Estimate optimal look-ahead distance once we have measured iteration latency.
        if (i == PrefetchingHelper::iterationsToMeasure())
            prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

        const size_t prefetch_idx = i + prefetch_look_ahead;
        if (prefetch_idx < total)
            prefetch_action(prefetch_idx);
    }
};

template <typename PrefetchAction>
ALWAYS_INLINE auto makeJoinPrefetcher(bool use_prefetch, size_t total, PrefetchAction && prefetch_action)
{
    return JoinPrefetcher<std::decay_t<PrefetchAction>>{
        use_prefetch, total, std::forward<PrefetchAction>(prefetch_action)};
}

/// Counts the map lookups of a sample of the probe rows of a multi-disjunct join. A row looks the maps up in order, and
/// a join that stops at the first match may never reach the later maps. Prefetching a map that few rows look up costs
/// more than it saves. So after every `period_samples` sampled rows the probe prefetches only the leading maps that at
/// least a quarter of those rows looked up. One row in every `sample_stride` is sampled, at an offset that cycles through
/// the stride, so data that repeats every few rows does not bias the sample.
class MultiMapLookupSampler
{
public:
    explicit MultiMapLookupSampler(size_t num_maps) : lookups(num_maps) {}

    static size_t nextSampledRow(size_t row)
    {
        const size_t stride_idx = row / sample_stride + 1;
        return stride_idx * sample_stride + stride_idx % sample_stride;
    }

    void countLookup(size_t map_idx) { ++lookups[map_idx]; }

    /// Returns true when this sampled row ends a period.
    bool sampleDone() { return ++samples % period_samples == 0; }

    /// Returns the number of maps to prefetch, at most `max_maps`, and starts a new period.
    NO_INLINE size_t takeLimit(size_t max_maps)
    {
        size_t limit = 1;
        while (limit < max_maps && lookups[limit] >= min_lookups)
            ++limit;
        std::ranges::fill(lookups, 0);
        return limit;
    }

private:
    static constexpr size_t sample_stride = 16;
    static constexpr size_t period_samples = 128;
    static constexpr size_t min_lookups = period_samples / 4;

    std::vector<UInt32> lookups;
    size_t samples = 0;
};

/// For a direct-addressed map: the minimum key and the range size from the minimum to the maximum key.
struct JoinKeyRange
{
    UInt64 min_key = 0;
    UInt64 size = 0;
};

template <typename KeyGetter, bool is_asof_join>
KeyGetter createJoinKeyGetter(const ColumnRawPtrs & key_columns, const Sizes & key_sizes, JoinKeyRange key_range = {})
{
    KeyGetter getter = [&]()
    {
        if constexpr (is_asof_join)
        {
            auto key_column_copy = key_columns;
            auto key_size_copy = key_sizes;
            key_column_copy.pop_back();
            key_size_copy.pop_back();
            return KeyGetter(key_column_copy, key_size_copy, nullptr);
        }
        else
            return KeyGetter(key_columns, key_sizes, nullptr);
    }();

    if constexpr (ColumnsHashing::IsHashMethodInRange<KeyGetter>::value)
    {
        getter.min_key = static_cast<decltype(getter.min_key)>(key_range.min_key);
        getter.range_size = static_cast<decltype(getter.range_size)>(key_range.size);
    }

    return getter;
}

template <HashJoin::Type TYPE, typename Maps>
using JoinMapOf = typename std::remove_cvref_t<decltype(std::declval<Maps &>().template mapOf<TYPE>())>::element_type;

namespace detail
{

/// The bytes of one key column inside a packed map key, and the output column they go to.
struct PackedKeyColumn
{
    size_t output_pos;
    size_t offset;
    size_t width;
};

/// How the key columns are recovered from a map key. A map of one key column gives the whole key. A map that packs all the
/// key columns into one fixed-width blob gives one byte range per column.
struct KeyLayout
{
    std::optional<size_t> whole_key_pos;
    std::vector<PackedKeyColumn> packed;
};

/// The order in which the key columns occupy bytes of a packed key. `packed_sizes` is what
/// `HashMethodKeysFixed::shuffleKeyColumns` reports: the widths in packed order, or nothing for the order of the clause.
/// `shuffleKeyColumns` keeps columns of one width in the order of the clause, so the mapping is unique.
std::vector<size_t> packedKeyOrder(const Sizes & clause_sizes, const std::optional<Sizes> & packed_sizes);

/// `HashMethodKeysFixed` is the only join key getter that packs key columns into one blob, and the only one that declares
/// `shuffleKeyColumns`, so this selects exactly the `keysN` maps.
template <typename KeyGetter>
concept PacksKeysIntoBlob = requires(std::vector<IColumn *> & columns, const Sizes & sizes) {
    { KeyGetter::shuffleKeyColumns(columns, sizes) } -> std::same_as<std::optional<Sizes>>;
};

template <typename Key>
std::string_view keyBytes(const Key & key)
{
    if constexpr (std::is_same_v<Key, std::string_view>)
    {
        /// An empty string must have a non-null pointer, because `ColumnNullable::insertData` treats nullptr as `NULL`. The empty
        /// `std::string_view` of the zero key of a hash table has `data() == nullptr`, but it is an empty string, not a `NULL`.
        return key.data() ? key : std::string_view("");
    }
    else
        return {reinterpret_cast<const char *>(&key), sizeof(Key)};
}

void insertKey(MutableColumns & columns, const KeyLayout & layout, std::string_view key, size_t times);

template <
    typename KeyGetter,
    typename Map,
    bool fast_path,
    bool stops_at_first_match,
    bool prefetch_later_maps,
    typename RowState,
    bool lazy_row_filter,
    typename OnMatch,
    typename OnRowEnd>
NO_INLINE size_t probeAllRows(
    std::vector<KeyGetter> && key_getter_vector,
    const std::vector<const Map *> & mapv,
    std::span<const JoinOnKeyColumns> keys,
    const ScatteredBlock::Selector::Range & selector,
    bool enable_prefetch,
    IColumn::Offset max_offset,
    IColumn::Offset & offset,
    OnMatch on_match,
    OnRowEnd on_row_end)
{
    static_assert(
        !lazy_row_filter || (!fast_path && !stops_at_first_match), "`lazy_row_filter` excludes `fast_path` and `stops_at_first_match`");

    size_t rows = ScatteredBlock::Selector::size(selector);
    const size_t num_clauses = keys.size();

    /// Per-clause skip bytes, prepared once per call (see `JoinOnKeyColumns::buildRowSkipData`).
    std::vector<const UInt8 *> skip_datas;
    std::vector<IColumn::Filter> skip_buffers;
    if constexpr (!fast_path && !lazy_row_filter)
    {
        skip_datas.resize(num_clauses);
        skip_buffers.resize(num_clauses);
        for (size_t d = 0; d < num_clauses; ++d)
            skip_datas[d] = keys[d].buildRowSkipData(skip_buffers[d], selector.first, rows);
    }

    Arena pool;

    /// Raw pointers: a hardened `operator[]` computes the vector size on every lookup, which takes registers this memory-bound loop needs.
    chassert(mapv.size() == num_clauses && key_getter_vector.size() == num_clauses);
    const Map * const * maps = mapv.data();
    KeyGetter * key_getters = key_getter_vector.data();
    /// A prepared key getter builds no key for a row that its skip bytes mark, so it always has skip bytes: also on the fast
    /// path, and with `lazy_row_filter`, whose loop still checks each row itself.
    constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
    if constexpr (prepared)
    {
        skip_datas.resize(num_clauses);
        for (size_t d = 0; d < num_clauses; ++d)
        {
            if constexpr (lazy_row_filter)
                skip_datas[d] = keys[d].buildRowSkipData(key_getters[d].skip_buffer, selector.first, rows);
            skip_datas[d] = key_getters[d].skipOrAllSelected(skip_datas[d]);
        }
    }
    const UInt8 * const * skip_data = skip_datas.data();

    /// Software prefetch for multi-map variant. A one-bucket map prefetches only the first map. With `prefetch_later_maps`, a
    /// two-level map also prefetches the later maps that are not cache-resident and that `MultiMapLookupSampler` allows, because
    /// a lookup there loads the bucket header before the cell. A sampled limit starts at one map: `PrefetchingHelper` sets the
    /// look-ahead from the first rows, and a look-ahead measured while prefetching more maps is too short once the limit drops.
    chassert(!mapv.empty());
    constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;

    bool use_prefetch = false;
    size_t max_prefetched_maps = 1;
    if constexpr (can_prefetch)
    {
        use_prefetch = shouldUseJoinPrefetch(enable_prefetch, mapv[0]);
        /// A later map of a two-level layout counts only when it does not fit in the cache.
        if constexpr (prefetch_later_maps && Map::NUM_BUCKETS > 1)
            while (use_prefetch && max_prefetched_maps < mapv.size()
                   && mapv[max_prefetched_maps]->getBufferSizeInBytes() > getMinBytesForPrefetchInJoin())
                ++max_prefetched_maps;
    }
    const bool samples_lookups = stops_at_first_match && max_prefetched_maps > 1;
    size_t num_prefetched_maps = samples_lookups ? 1 : max_prefetched_maps;
    MultiMapLookupSampler sampler(samples_lookups ? num_clauses : 0);
    size_t next_sampled_row = samples_lookups ? 0 : rows;

    /// Before the prefetcher is created, see `PreparedJoinKeys::prepareRows`: the first map, and the other maps that are
    /// prefetched from the start. The maps that a sampled limit adds later are prepared then. With `lazy_row_filter` the loop
    /// looks up every row that it does not skip in every map, so the keys of every map are prepared.
    if constexpr (prepared)
    {
        const size_t num_prepared_maps = lazy_row_filter ? num_clauses : num_prefetched_maps;
        for (size_t map_idx = 0; map_idx < num_prepared_maps; ++map_idx)
            key_getters[map_idx].prepareRows(selector, skip_data[map_idx]);
    }

    auto prefetcher = makeJoinPrefetcher(use_prefetch, rows,
        [&](size_t k) __attribute__((always_inline))
        {
            if constexpr (can_prefetch)
            {
                const size_t row = selectorIndexAt(selector, k);
                constexpr bool check_skip = prepared && !fast_path;
                if (!check_skip || !skip_data[0][row])
                    maps[0]->prefetch(key_getters[0].getKeyHolder(row, pool));
                if constexpr (Map::NUM_BUCKETS > 1)
                    for (size_t map_idx = 1; map_idx < num_prefetched_maps; ++map_idx)
                        if (!check_skip || !skip_data[map_idx][row])
                            maps[map_idx]->prefetch(key_getters[map_idx].getKeyHolder(row, pool));
            }
        });

    IColumn::Offset current_offset = offset;
    size_t i = 0;
    for (; i < rows && current_offset < max_offset; ++i)
    {
        if constexpr (can_prefetch)
            prefetcher.prefetchAt(i);

        const size_t ind = selectorIndexAt(selector, i);

        bool right_row_found = false;
        RowState row_state;
        size_t onexpr_idx = 0;
        for (; onexpr_idx < num_clauses; ++onexpr_idx)
        {
            bool skip_row = false;
            if constexpr (lazy_row_filter)
                skip_row = (keys[onexpr_idx].null_map && (*keys[onexpr_idx].null_map)[ind]) || keys[onexpr_idx].isRowFiltered(ind);
            else if constexpr (!fast_path)
                skip_row = (prepared || skip_data[onexpr_idx]) && skip_data[onexpr_idx][ind];

            if (!skip_row)
            {
                auto find_result = key_getters[onexpr_idx].findKey(*maps[onexpr_idx], ind, pool);

                if (find_result.isFound())
                {
                    right_row_found = true;
                    on_match(i, ind, find_result, onexpr_idx + 1 == num_clauses, row_state, current_offset);

                    if constexpr (stops_at_first_match)
                        break;
                }
            }
        }

        if constexpr (stops_at_first_match && Map::NUM_BUCKETS > 1)
        {
            if (i == next_sampled_row) [[unlikely]]
            {
                /// The row looked up every map up to the one it stopped at, except where its key is skipped.
                const size_t reached_maps = std::min(onexpr_idx + 1, num_clauses);
                for (size_t map_idx = 0; map_idx < reached_maps; ++map_idx)
                {
                    if constexpr (!fast_path)
                        if (skip_data[map_idx] && skip_data[map_idx][ind])
                            continue;
                    sampler.countLookup(map_idx);
                }
                if (sampler.sampleDone())
                {
                    const size_t limit = sampler.takeLimit(max_prefetched_maps);
                    /// The prefetch reads the keys of the maps that it prefetches, so the keys of an added map are prepared
                    /// from the next row on. A dropped map builds each key where it is read again, because few rows read it.
                    if constexpr (prepared)
                    {
                        for (size_t map_idx = num_prefetched_maps; map_idx < limit; ++map_idx)
                            key_getters[map_idx].prepareRange({ind + 1, selector.second}, skip_data[map_idx]);
                        for (size_t map_idx = limit; map_idx < num_prefetched_maps; ++map_idx)
                            key_getters[map_idx].prepareRange({}, nullptr);
                    }
                    num_prefetched_maps = limit;
                }
                next_sampled_row = MultiMapLookupSampler::nextSampledRow(i);
            }
        }

        on_row_end(i, right_row_found, current_offset);
    }

    offset = current_offset;
    return i;
}

/// The number of rows of each key of a block, for a probe stream of `INTERSECT ALL` and `EXCEPT ALL`.
template <typename Key>
struct SetOperationPreAggregationTable final : public SetOperationProbeState::PreAggregationTable
{
    /// When the table is full, it is emptied.
    static constexpr size_t max_keys = 4096;
    /// Pre-aggregation pays off only when the rows have at most this many distinct keys per row.
    static constexpr double max_keys_per_row = 2.0 / 3.0;
    /// When it does not pay off, it is skipped for this many rows per row it checked.
    static constexpr UInt64 rows_to_skip_per_checked_row = 32;

    using Map = ClearableHashMap<Key, UInt32, DefaultHash<Key>, ClearableHashMapCell<Key, UInt32, DefaultHash<Key>>,
        HashTableGrowerWithPrecalculation<std::bit_width(2 * max_keys - 1)>>;

    Map map;
    UInt64 clears = 0;

    void reset()
    {
        /// Emptying bumps a 32-bit version, so the table is made anew before the version wraps.
        if (++clears == std::numeric_limits<UInt32>::max() - 1)
        {
            map = Map();
            clears = 0;
        }
        else
            map.clear();
    }
};

}

/// The hash table of one `ON` disjunct of a `HashJoin`. All the tables of a join have one key type. `probe` and `probeAll` take
/// that type as a template argument, so `HashJoin` switches on it once per block. The other methods switch on the stored type.
class HashJoinTable
{
public:
    using Type = HashJoin::Type;
    /// Where a walk over the cells resumes.
    using Cursor = std::any;

    /// `key_class` is the key type of a one-bucket map. A two-level `layout` turns it into the two-level type.
    /// `robin_hood_allowed` is the setting `enable_robin_hood_hash_for_joins`: a two-level map may switch to the Robin Hood mode
    /// when it grows large.
    HashJoinTable(
        Type key_class,
        Sizes key_sizes_,
        JoinKind kind,
        JoinStrictness strictness,
        JoinMapsKind maps_kind,
        const HashJoinBuildLayout & layout,
        bool robin_hood_allowed);

    /// The key type of the maps. Only `tryConvertToFixedHashMap` changes it.
    Type type() const { return key_type; }

    /// The key range of a direct-addressed map. Only `tryConvertToFixedHashMap` sets it.
    const JoinKeyRange & keyRange() const { return key_range; }

    /// The number of keys inserted so far. Other threads may be inserting.
    size_t keys() const { return num_keys.load(std::memory_order_relaxed); }

    template <typename Maps>
    bool holds() const { return std::holds_alternative<Maps>(maps); }

    /// The arena of build stream `stream`. No other call may use it at the same time.
    Arena & arena(size_t stream) { return *arenas[stream]; }
    size_t arenaBytes() const;
    /// Moves out the arenas that hold memory. They are freed when the caller drops the result.
    std::vector<std::unique_ptr<Arena>> releaseArenas();

    /// The rows of a stored block to insert.
    struct InsertRows
    {
        const ColumnRawPtrs & key_columns;
        const ScatteredBlock::Selector & selector;
        UInt32 stored_block_no;
        ConstNullMapPtr null_map;
        const JoinCommon::JoinMask & join_mask;
    };

    /// What `insert` reads from the join.
    struct InsertSettings
    {
        bool any_take_last_row;
        bool enable_software_prefetch;
        bool must_keep_right_blocks;
        std::optional<TypeIndex> asof_type;
        ASOFJoinInequality asof_inequality;
    };

    /// Routes `rows` over the slots and inserts the rows of each slot under its lock. Keys and row lists go to the arena of
    /// build stream `stream`, which no other call uses at the same time. Calls `add_bytes` under the lock with the growth of
    /// the slot's buffers, and again after the insert with the growth of the arena.
    template <typename Maps>
    BuildResult insert(const InsertSettings & settings, const InsertRows & rows, size_t stream, absl::FunctionRef<void(size_t)> add_bytes)
    {
        return dispatchType([&]<Type TYPE>() { return insertTyped<TYPE, Maps>(settings, rows, arena(stream), add_bytes); });
    }

    /// Each slot reserves its share of `keys_to_reserve` at its first insert.
    void reserve(size_t keys_to_reserve) { slots.setReserve(keys_to_reserve); }

    /// Scans for the non-joined rows of a join with a used flag per cell. Walks the buckets `b` with `b % num_shares == share`
    /// from `cursor`. Appends to `words` the refs of the cells whose flag is unset, and stops once `max_rows` rows are appended.
    /// Skips the walk when every key of these buckets is used. Returns the rows appended.
    template <typename Maps>
    size_t scanNotJoined(
        Cursor & cursor,
        size_t share,
        size_t num_shares,
        const JoinStuff::JoinUsedFlags & used_flags,
        size_t max_rows,
        PaddedPODArray<UInt64> & words) const;

    /// Calls `f(key, mapped)` for each cell from `cursor` on, until `f` has returned `max_rows` rows in total, and returns that total.
    template <typename Maps, typename F>
    size_t forEachCell(Cursor & cursor, size_t max_rows, F && f) const
    {
        return dispatchType([&]<Type TYPE>() { return forEachCellTyped<TYPE, Maps>(cursor, max_rows, std::forward<F>(f)); });
    }

    /// Like `forEachCell`, but the callback gets only the mapped value. `f(mapped)` returns a row count, and the table appends
    /// the key of the cell to `columns` that many times. `key_outputs[k]` is the position in `columns` of the `k`-th key column
    /// of the clause, if it is read. Throws `UNSUPPORTED_JOIN_KEYS` for a key type that cannot be recovered from the map, such
    /// as the hash of the keys.
    template <typename Maps, typename F>
    size_t readCells(
        Cursor & cursor, size_t max_rows, std::span<const std::optional<size_t>> key_outputs, MutableColumns & columns, F && f) const
    {
        switch (key_type)
        {
#define M(TYPE) \
    case Type::TYPE: \
        return readCellsTyped<Type::TYPE, Maps>(cursor, max_rows, key_outputs, columns, f);
            APPLY_FOR_JOIN_VARIANTS_LIMITED(M)
#undef M

            default:
                throwKeysNotRecoverable(key_type);
        }
    }

    template <typename Maps, typename F>
    void forEachMapped(F && f)
    {
        dispatchType([&]<Type TYPE>() { typedMap<TYPE, Maps>(*this).forEachMapped(std::forward<F>(f)); });
    }

    /// Computes the cell prefix sums and the min/max bounds of a direct-addressed map. Call it after the last insert.
    void freezeForProbing();

    size_t bufferBytes() const;
    size_t bufferSizeInCells() const;
    size_t cellSize() const;

    /// Replaces the map of a `key32` or `key64` table with a direct-addressed one if its keys span a small enough range. That
    /// map reads keys relative to the key range. Sets the key type and the key range of the table, and returns whether it did.
    bool tryConvertToFixedHashMap(bool is_signed);

    /// For a direct-addressed map, returns a function that tells which values of a column are keys of the map, for a
    /// `SharedFixedHashTableRuntimeFilter`. For any other map, returns an empty function.
    std::function<ColumnPtr(const ColumnWithTypeAndName &)> makeSharedRuntimeFilter(bool build_signed) const;

    /// The buckets and keys that `clearInParallel` splits. An `ASOF` cell owns a heap lookup, so a large `ASOF` map is worth
    /// clearing in parallel. Zero for any other map, and for a map whose buckets share one buffer.
    struct ParallelClearWork
    {
        size_t buckets = 0;
        size_t keys = 0;
    };
    ParallelClearWork parallelClearWork() const;

    /// Clears the buckets of an `ASOF` map in `num_jobs` jobs and passes them to `schedule`.
    /// `schedule` must run them before the table is destroyed.
    void clearInParallel(size_t num_jobs, absl::FunctionRef<void(std::function<void()>)> schedule);

    /// Frees the maps. The table stays, so that a concurrent `keys` stays valid.
    void releaseMaps();

    /// Looks up the key of every row of `selector`. For each row, calls `on_row(i, ind, find_result, offset)` with the position `i`,
    /// the row `ind`, and the output offset. The loop keeps the offset so that it stays in a register. A row with a `NULL` key
    /// or one the `ON`-section mask filters out gets a result that is not found; `fast_path` assumes there is none. `TYPE` is `type()`.
    template <Type TYPE, typename Maps, bool fast_path, typename OnRow>
    ALWAYS_INLINE void probe(
        const JoinOnKeyColumns & keys,
        const ScatteredBlock::Selector::Range & selector,
        bool enable_prefetch,
        IColumn::Offset & offset,
        OnRow && on_row) const
    {
        using Map = const JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
        using FindResult = typename KeyGetter::FindResult;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        chassert(key_type == TYPE);
        const Map & map = typedMap<TYPE, Maps>(*this);
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(keys.key_columns, key_sizes, key_range);

        size_t rows = ScatteredBlock::Selector::size(selector);

        /// The skip pointer is a local so that it can stay in a register across the calls in
        /// the loop body (see `JoinOnKeyColumns::buildRowSkipData`).
        const UInt8 * skip_data = nullptr;
        IColumn::Filter skip_buffer;
        if constexpr (!fast_path)
            skip_data = keys.buildRowSkipData(skip_buffer, selector.first, rows);

        Arena pool;

        /// Software prefetch during the probe phase.
        constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;

        bool use_prefetch = false;
        if constexpr (can_prefetch)
            use_prefetch = shouldUseJoinPrefetch(enable_prefetch, &map);

        constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
        /// Before the prefetcher is created, see `PreparedJoinKeys::prepareRows`.
        if constexpr (prepared)
        {
            skip_data = key_getter.skipOrAllSelected(skip_data);
            key_getter.prepareRows(selector, skip_data);
        }

        auto prefetcher = makeJoinPrefetcher(use_prefetch, rows,
            [&](size_t k) __attribute__((always_inline))
            {
                if constexpr (can_prefetch)
                {
                    const size_t row = selectorIndexAt(selector, k);
                    if (prepared && !fast_path && skip_data[row])
                        return;
                    map.prefetch(key_getter.getKeyHolder(row, pool));
                }
            });

        for (size_t i = 0; i < rows; ++i)
        {
            if constexpr (can_prefetch)
                prefetcher.prefetchAt(i);

            const size_t ind = selectorIndexAt(selector, i);

            bool skip_row = false;
            if constexpr (!fast_path)
                skip_row = (prepared || skip_data) && skip_data[ind];

            on_row(i, ind, skip_row ? FindResult() : key_getter.findKey(map, ind, pool), offset);
        }
    }

    /// The probe of `INTERSECT ALL` and `EXCEPT ALL`. Each row of `selector` takes one of the right rows of its key that are not
    /// used up yet, if one is left. The rows are looked up in groups of rows with one key. For each group, in the order of their
    /// first rows, calls `on_group(row, rows, matches)` with the first row of the group, its number of rows, and how many of them
    /// took a right row. `bucket_locks` serialize the updates of the probe streams that run it at the same time. `TYPE` is `type()`.
    template <Type TYPE, typename Maps, typename OnGroup>
    void probeSetOperation(
        const JoinOnKeyColumns & keys,
        const ScatteredBlock::Selector::Range & selector,
        SetOperationProbeState * probe_state,
        RowsSkipBudget & pre_aggregation_skip_budget,
        HashJoin::RightTableData::SetOperationBucketLock * bucket_locks,
        OnGroup && on_group) const
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
        using Key = typename Map::key_type;
        using Table = detail::SetOperationPreAggregationTable<Key>;

        chassert(key_type == TYPE);
        const Map & map = typedMap<TYPE, Maps>(*this);
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, /*is_asof_join=*/ false>(keys.key_columns, key_sizes, key_range);

        const size_t block_row_begin = selector.first;
        const size_t num_rows = ScatteredBlock::Selector::size(selector);

        if (num_rows >= std::numeric_limits<UInt32>::max()) [[unlikely]]
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Too many rows in left table block for HashJoin: {}", num_rows);

        if constexpr (PreparedKeyGetter<KeyGetter>)
            key_getter.prepareRows(selector, key_getter.skipOrAllSelected(nullptr));

        Arena pool;

        /// The rows of the block with one key, which take their copies from the map with a single lookup.
        struct KeyGroup
        {
            Key key;
            /// How many of the rows took a right row, set by the lookup. Next to `key`, it takes the padding of a key of up to 4 bytes.
            UInt32 matches;
            size_t hash;
            /// How many rows of the block have the key.
            UInt32 num_rows;
            /// One row of the group stands for all of them in the result.
            UInt32 representative_row;
        };

        PODArray<KeyGroup> groups(num_rows);
        size_t num_groups = 0;

        static constexpr size_t num_buckets = NUM_HASH_TABLE_BUCKETS;
        /// The groups of a bucket, as the range [begin, end) of `groups_by_bucket`.
        struct BucketGroups
        {
            UInt32 begin = 0;
            UInt32 end = 0;
        };
        /// Until the groups are sorted, `end` counts the groups of the bucket.
        std::array<BucketGroups, num_buckets> buckets{};

        auto bucket_of = [](const Key & key, size_t hash) ALWAYS_INLINE -> size_t
        {
            /// A one-level map has no buckets, so its keys are split by their hash.
            if constexpr (Map::NUM_BUCKETS > 1)
                return getBucketOfKey<Map>(key, hash);
            else
                return (hash >> 24) & (num_buckets - 1);
        };

        auto add_group = [&](const Key & key, size_t hash, UInt32 group_num_rows, UInt32 representative_row) ALWAYS_INLINE
        {
            groups[num_groups]
                = KeyGroup{.key = key, .matches = 0, .hash = hash, .num_rows = group_num_rows, .representative_row = representative_row};
            ++buckets[bucket_of(key, hash)].end;
            ++num_groups;
        };

        /// The rows [0, pre_aggregated_end) are grouped by key, the remaining rows are groups of size one.
        size_t pre_aggregated_end = 0;
        const bool sample = probe_state && !pre_aggregation_skip_budget.consume(num_rows);
        if (sample)
        {
            auto & table_ptr = probe_state->pre_aggregation_table;
            if (!table_ptr)
                table_ptr = std::make_unique<Table>();
            auto & table = assert_cast<Table &>(*table_ptr);
            table.reset();

            /// Gives the groups of the keys in the table their number of rows, and empties the table.
            size_t first_group_in_table = num_groups;
            auto evict_table_groups = [&]() ALWAYS_INLINE
            {
                for (size_t g = first_group_in_table; g < num_groups; ++g)
                    groups[g].num_rows = table.map.find(groups[g].key, groups[g].hash)->getMapped();
                first_group_in_table = num_groups;
                table.reset();
            };

            auto pre_aggregate_rows = [&](size_t begin, size_t end) ALWAYS_INLINE
            {
                for (size_t i = begin; i < end;)
                {
                    /// A run of rows that still fits in the table.
                    const size_t run_end = i + std::min(end - i, Table::max_keys - (num_groups - first_group_in_table));
                    for (; i < run_end; ++i)
                    {
                        auto key_holder = key_getter.getKeyHolder(block_row_begin + i, pool);
                        const auto & key = keyHolderGetKey(key_holder);
                        const size_t hash = map.hash(key);

                        typename Table::Map::LookupResult cell = nullptr;
                        bool inserted = false;
                        table.map.emplace(key, cell, inserted, hash);
                        if (inserted)
                        {
                            cell->getMapped() = 1;
                            add_group(key, hash, 0, static_cast<UInt32>(i));
                        }
                        else
                            ++cell->getMapped();
                    }
                    if (num_groups - first_group_in_table == Table::max_keys)
                        evict_table_groups();
                }
            };

            auto pays_off = [](size_t num_distinct_keys, size_t num_checked_rows)
            {
                return static_cast<double>(num_distinct_keys) <= Table::max_keys_per_row * static_cast<double>(num_checked_rows);
            };

            const size_t sample_end = std::min(num_rows, Table::max_keys);
            pre_aggregate_rows(0, sample_end);
            const bool pays_off_on_sample = pays_off(num_groups, sample_end);

            pre_aggregated_end = pays_off_on_sample ? num_rows : sample_end;
            if (pays_off_on_sample)
                pre_aggregate_rows(sample_end, num_rows);
            evict_table_groups();

            if (!pays_off(num_groups, pre_aggregated_end))
                pre_aggregation_skip_budget.replenish(pre_aggregated_end, Table::rows_to_skip_per_checked_row);

            ProfileEvents::increment(ProfileEvents::JoinProbePreAggregationRowsChecked, pre_aggregated_end);
            ProfileEvents::increment(ProfileEvents::JoinProbePreAggregationGroups, num_groups);
        }

        for (size_t i = pre_aggregated_end; i < num_rows; ++i)
        {
            auto key_holder = key_getter.getKeyHolder(block_row_begin + i, pool);
            const auto & key = keyHolderGetKey(key_holder);
            add_group(key, map.hash(key), 1, static_cast<UInt32>(i));
        }

        size_t num_buckets_to_probe = 0;
        UInt32 position = 0;
        for (auto & bucket : buckets)
        {
            num_buckets_to_probe += bucket.end != 0;
            bucket.begin = position;
            position += bucket.end;
            bucket.end = bucket.begin;
        }

        /// Each group goes to the end of its bucket, which moves `end` from `begin` to the end of the range.
        PODArray<UInt32> groups_by_bucket(num_groups);
        for (size_t g = 0; g < num_groups; ++g)
            groups_by_bucket[buckets[bucket_of(groups[g].key, groups[g].hash)].end++] = static_cast<UInt32>(g);

        while (num_buckets_to_probe > 0)
        {
            bool probed_any = false;
            for (size_t bucket = 0; bucket < num_buckets; ++bucket)
            {
                if (buckets[bucket].begin == buckets[bucket].end)
                    continue;

                std::unique_lock lock(bucket_locks[bucket].mutex, std::try_to_lock);
                if (!lock.owns_lock())
                    continue;

                for (size_t k = buckets[bucket].begin; k < buckets[bucket].end; ++k)
                {
                    const UInt32 g = groups_by_bucket[k];
                    auto & group = groups[g];
                    UInt32 matches = 0;
                    if (const auto * cell = map.find(group.key, group.hash))
                    {
                        auto & remaining = cell->getMapped().remaining;
                        matches = static_cast<UInt32>(std::min<Int64>(remaining, group.num_rows));
                        remaining -= matches;
                    }
                    group.matches = matches;
                }

                /// Probed, so its range is emptied.
                buckets[bucket].begin = buckets[bucket].end;
                --num_buckets_to_probe;
                probed_any = true;
            }

            if (!probed_any)
                std::this_thread::yield();
        }

        for (size_t g = 0; g < num_groups; ++g)
            on_group(groups[g].representative_row, groups[g].num_rows, groups[g].matches);
    }

    /// Looks up the key of every row of `selector` in `tables`, in order. For each table that has the key, calls
    /// `on_match(i, ind, find_result, is_last_disjunct, row_state, offset)`, where `row_state` is a `RowState` made for the row.
    /// Then calls `on_row_end(i, found, offset)`. Skips the `NULL` and masked keys as `probe` does. With `stops_at_first_match`, a
    /// row stops at its first match. The loop stops before a row once `offset` reaches `max_offset`, and returns the rows processed.
    /// It prefetches the first table. With `prefetch_later_maps` it also prefetches the two-level tables after the first, up to
    /// the first one that fits in the cache. With `stops_at_first_match` it prefetches only as many as `MultiMapLookupSampler` allows.
    /// `lazy_row_filter` checks the `NULL` key and the mask of each row when the loop visits it, instead of building skip bytes
    /// for all of `selector`. That is cheaper when a call visits few rows, as a join with a residual condition does, and costs
    /// two checks per row otherwise. A key getter that builds its keys ahead (the `hashed` and packed `String` keys) still gets
    /// the skip bytes of all of `selector`. `lazy_row_filter` excludes `fast_path`, which has nothing to check, and
    /// `stops_at_first_match`, whose sampler reads the prepared bytes. `TYPE` is the `type()` of every table.
    template <
        Type TYPE,
        typename Maps,
        bool fast_path,
        bool stops_at_first_match,
        bool prefetch_later_maps,
        typename RowState,
        bool lazy_row_filter = false,
        typename OnMatch,
        typename OnRowEnd>
    static ALWAYS_INLINE size_t probeAll(
        std::span<const std::unique_ptr<HashJoinTable>> tables,
        std::span<const JoinOnKeyColumns> keys,
        const ScatteredBlock::Selector::Range & selector,
        bool enable_prefetch,
        IColumn::Offset max_offset,
        IColumn::Offset & offset,
        OnMatch on_match,
        OnRowEnd on_row_end)
    {
        using Map = const JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;

        chassert(std::ranges::all_of(tables, [](const auto & table) { return table->key_type == TYPE; }));
        std::vector<const Map *> mapv;
        std::vector<KeyGetter> key_getter_vector;
        prepareProbeAll<TYPE, Maps>(tables, keys, mapv, key_getter_vector);
        return detail::probeAllRows<KeyGetter, Map, fast_path, stops_at_first_match, prefetch_later_maps, RowState, lazy_row_filter>(
            std::move(key_getter_vector), mapv, keys, selector, enable_prefetch, max_offset, offset, std::move(on_match),
            std::move(on_row_end));
    }

private:
    template <Type TYPE, typename Maps, typename Self>
    static auto & typedMap(Self & self)
    {
        return *std::get<Maps>(self.maps).template mapOf<TYPE>();
    }

    /// Calls `f.template operator()<TYPE>()` with the key type of the table.
    template <typename F>
    decltype(auto) dispatchType(F && f) const
    {
        switch (key_type)
        {
#define M(TYPE) \
    case Type::TYPE: \
        return f.template operator()<Type::TYPE>();
            APPLY_FOR_JOIN_VARIANTS(M)
#undef M
        }
        UNREACHABLE();
    }

    [[noreturn]] static void throwKeysNotRecoverable(Type type);

    /// Kept out of line: with the libc++ 23 headers the inliner folds every instantiation into `insertFromBlockImpl`
    /// (5 KB to 43 KB), and the build loop then overlaps fewer of its independent cache misses with join software
    /// prefetch on (TPC-H Q9 1.3x slower at 4 to 16 threads on aarch64). The call runs once per block.
    template <Type TYPE, typename Maps>
    NO_INLINE BuildResult insertTyped(
        const InsertSettings & settings, const InsertRows & rows, Arena & arena, absl::FunctionRef<void(size_t)> add_bytes)
    {
        using HashMap = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        [[maybe_unused]] constexpr bool mapped_one = std::is_same_v<typename Maps::MappedType, RowRef>;
        constexpr bool is_set = SetJoinMaps<Maps>;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        HashMap & map = typedMap<TYPE, Maps>(*this);

        std::vector<ScatteredBlock::Selector> scattered;
        std::span<const ScatteredBlock::Selector> per_slot(&rows.selector, 1);
        /// If the key getter can build its keys ahead, the scatter builds them here once, for the inserts of all slots.
        PaddedPODArray<UInt128> prebuilt_keys;
        /// Only the parallel layout has more than one slot, and only its maps have more than one bucket.
        if constexpr (HashMap::NUM_BUCKETS > 1)
        {
            if (slots.size() > 1)
            {
                scattered = scatterBySlot<TYPE, is_asof_join>(map, rows, prebuilt_keys);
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

        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);

        /// The skip bytes of the block, for the inserts of all slots.
        const UInt8 * skip = nullptr;
        if constexpr (PreparedKeyGetter<KeyGetter>)
            skip = key_getter.skipOrAllSelected(
                buildRowSkipData(rows.null_map, rows.join_mask, key_getter.skip_buffer, 0, key_getter.num_rows));

        /// No other call allocates in `arena` meanwhile. The guard also counts what was allocated before a throw, as the slots do below.
        const size_t arena_bytes_before = arena.allocatedBytes();
        SCOPE_EXIT({ add_bytes(arena.allocatedBytes() - arena_bytes_before); });

        BuildResult result;
        /// For ALL and ASOF join always insert values. The other maps keep the block only if a slot needs it. A count map
        /// also keeps every block that another algorithm may take back, because each of its rows adds to a count.
        if constexpr (CountJoinMaps<Maps>)
            result.is_inserted = settings.must_keep_right_blocks;
        else if constexpr (!is_set)
            result.is_inserted = !mapped_one || is_asof_join;
        auto insert_slot = [&](size_t slot)
        {
            const ScatteredBlock::Selector & selector = per_slot[slot];
            const size_t bytes_before = slots.slotBytes(map, slot);
            /// Under the slot lock so a concurrent limit check cannot miss this slot. Also when an insert throws: the
            /// rows before it stay in the map, and `StorageJoin` keeps serving them.
            SCOPE_EXIT({ add_bytes(slots.slotBytes(map, slot) - bytes_before); });

            if (const size_t reserved = slots.reserveOnFirstInsert(map, slot))
                ProfileEvents::increment(ProfileEvents::HashJoinPreallocatedElementsInHashTables, reserved);

            auto insert_rows = [&](const auto & slot_rows)
            {
                return insertSlotRows<Maps>(
                    settings,
                    map,
                    key_getter,
                    rows.key_columns,
                    rows.stored_block_no,
                    slot_rows,
                    rows.null_map,
                    rows.join_mask,
                    arena,
                    prebuilt_keys.empty() ? nullptr : &prebuilt_keys,
                    skip);
            };
            const BuildResult slot_result
                = selector.isContinuousRange() ? insert_rows(selector.getRange()) : insert_rows(selector.getIndexes());

            result.is_inserted |= slot_result.is_inserted;
            result.all_values_unique &= slot_result.all_values_unique;
        };

        slots.insert(per_slot, insert_slot);

        /// `insertSlotRows` takes a key getter that is not trivially copyable by reference, so these counts cover all slots.
        if constexpr (requires { key_getter.hashed_keys; })
        {
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, key_getter.emplaced_keys - key_getter.hashed_keys);
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, key_getter.hashed_keys);
        }
        return result;
    }

    /// Inserts the rows of one slot. The `is_inserted` it returns comes from these rows only.
    /// If set, `prebuilt_keys[row]` is the key of each row that the slot scatter routed, built with the key getter's
    /// `buildAllKeys`. `skip` is the skip bytes of the block for a prepared key getter.
    template <typename Maps, typename KeyGetter, typename HashMap, typename Selector>
    BuildResult insertSlotRows(
        const InsertSettings & settings,
        HashMap & map,
        KeyGetter & key_getter_,
        const ColumnRawPtrs & key_columns,
        UInt32 stored_block_no,
        const Selector & selector,
        ConstNullMapPtr null_map,
        const JoinCommon::JoinMask & join_mask,
        Arena & pool,
        [[maybe_unused]] const PaddedPODArray<UInt128> * prebuilt_keys,
        [[maybe_unused]] const UInt8 * skip)
    {
        [[maybe_unused]] constexpr bool mapped_one = std::is_same_v<typename Maps::MappedType, RowRef>;
        constexpr bool is_set = SetJoinMaps<Maps>;
        constexpr bool is_count = CountJoinMaps<Maps>;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
        constexpr bool prepared = PreparedKeyGetter<KeyGetter>;

        /// Copy the getter when that is cheap: the loop reloads a getter behind a reference after every out-of-line `RowRefList::insert`.
        std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &> key_getter = key_getter_;

        const IColumn * asof_column [[maybe_unused]] = nullptr;
        [[maybe_unused]] TypeIndex asof_type{};
        [[maybe_unused]] ASOFJoinInequality asof_inequality{};
        if constexpr (is_asof_join)
        {
            asof_column = key_columns.back();
            /// Hoisted out of the loop below, see `Inserter::insertAsof`.
            asof_type = *settings.asof_type;
            asof_inequality = settings.asof_inequality;
        }

        const size_t rows = ScatteredBlock::Selector::size(selector);
        /// Hoisted out of the loop below, see `Inserter::insertOne`.
        [[maybe_unused]] const bool any_take_last_row = settings.any_take_last_row;

        BuildResult result;
        /// Also counts the keys inserted before a throw, as the caller does for the bytes.
        size_t new_keys = 0;
        SCOPE_EXIT({ num_keys.fetch_add(new_keys, std::memory_order_relaxed); });

        /// Software prefetch during the build phase.
        constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, HashMap>;

        /// A two-level map always prefetches here: summing its buckets would race with the resizes other threads do under
        /// their own slot locks.
        bool use_prefetch = false;
        if constexpr (can_prefetch)
            use_prefetch = HashMap::NUM_BUCKETS > 1 ? settings.enable_software_prefetch
                                                    : shouldUseJoinPrefetch(settings.enable_software_prefetch, &map);

        if constexpr (prepared)
        {
            /// Before the prefetcher is created, see `PreparedJoinKeys::prepareRows`.
            if (prebuilt_keys && rows)
                key_getter.usePrebuiltKeys(*prebuilt_keys, selectorIndexAt(selector, 0));
            else
                key_getter.prepareRows(selector, skip);

            /// The loop below skips the rows with a `NULL` key. As with the other key getters, such a row still keeps the block.
            /// ALL and ASOF maps keep every block anyway.
            if constexpr (mapped_one && !is_asof_join)
            {
                UInt8 any_null = 0;
                if (null_map)
                    for (size_t i = 0; i < rows; ++i)
                        any_null |= (*null_map)[selectorIndexAt(selector, i)];
                result.is_inserted = any_null != 0;
            }
        }

        auto prefetcher = makeJoinPrefetcher(use_prefetch, rows,
            [&](size_t k) __attribute__((always_inline))
            {
                if constexpr (can_prefetch)
                {
                    const size_t row = selectorIndexAt(selector, k);
                    if (prepared && skip[row])
                        return;
                    map.prefetch(key_getter.getKeyHolder(row, pool));
                }
            });

        for (size_t i = 0; i < rows; ++i)
        {
            if constexpr (can_prefetch)
                prefetcher.prefetchAt(i);

            const size_t ind = selectorIndexAt(selector, i);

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
                    /// A row with a `NULL` key is not inserted, but `RIGHT` and `FULL` joins output it, so its block is kept.
                    /// A set map is never used by those joins, and the keys of a count map are never `NULL`.
                    if constexpr (!is_set && !is_count)
                        result.is_inserted = true;
                    continue;
                }

                /// Check condition for right table from ON section
                if (join_mask.isRowFiltered(ind))
                    continue;
            }

            if constexpr (is_asof_join)
                Inserter<HashMap, KeyGetter>::insertAsof(
                    asof_type, asof_inequality, map, key_getter, stored_block_no, ind, pool, new_keys, *asof_column);
            else if constexpr (is_set)
                Inserter<HashMap, KeyGetter>::insertKeyOnly(map, key_getter, ind, pool, new_keys);
            else if constexpr (is_count)
                result.is_inserted |= Inserter<HashMap, KeyGetter>::insertCount(map, key_getter, stored_block_no, ind, pool, new_keys);
            else if constexpr (mapped_one)
                result.is_inserted |= Inserter<HashMap, KeyGetter>::insertOne(
                    any_take_last_row, map, key_getter, stored_block_no, ind, pool, new_keys);
            else
                result.all_values_unique
                    &= Inserter<HashMap, KeyGetter>::insertAll(map, key_getter, stored_block_no, ind, pool, new_keys);
        }

        /// A set map needs the block only for another algorithm, and only when the block added a key.
        if constexpr (is_set)
            result.is_inserted = new_keys != 0 && settings.must_keep_right_blocks;
        return result;
    }

    /// Routes each row the way `map` places its key: by `map.hash` and `getBucketOfKey`.
    template <Type TYPE, bool is_asof_join, typename Map>
    std::vector<ScatteredBlock::Selector> scatterBySlot(
        const Map & map, const InsertRows & rows, [[maybe_unused]] PaddedPODArray<UInt128> & prebuilt_keys) const
    {
        using KeyGetter = KeyGetterForType<TYPE, Map>::Type;

        if constexpr (requires { KeyGetter::has_pre_computed_hashes; })
            static_assert(!KeyGetter::has_pre_computed_hashes, "Bucket routing assumes the map computes the hash it places by");

        const auto & key_columns = rows.key_columns;
        const auto & selector = rows.selector;

        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(key_columns, key_sizes);

        /// The rows are routed by these keys below, and the slot inserts read them too.
        if constexpr (PreparedKeyGetter<KeyGetter>)
            key_getter.buildAllKeys(selector, prebuilt_keys);

        /// Nothing here outlives the call: the key holders are read for their hash, never persisted.
        Arena scratch_pool;

        const size_t num_rows = selector.size();
        const size_t num_slots = slots.size();

        PODArray<UInt32> row_to_slot(num_rows);
        std::vector<size_t> counts(num_slots, 0);
        for (size_t i = 0; i < num_rows; ++i)
        {
            auto key_holder = key_getter.getKeyHolder(selector[i], scratch_pool);
            const auto & key = keyHolderGetKey(key_holder);

            const size_t bucket = getBucketOfKey<Map>(key, map.hash(key));
            /// The slot count is a power of two, so this is `bucket % num_slots`.
            const auto slot = static_cast<UInt32>(bucket & (num_slots - 1));
            row_to_slot[i] = slot;
            ++counts[slot];
        }

        std::vector<ScatteredBlock::Selector::IndexesPtr> indexes;
        indexes.reserve(num_slots);
        for (size_t slot = 0; slot < num_slots; ++slot)
        {
            auto column = ScatteredBlock::Selector::Indexes::create();
            column->getData().reserve(counts[slot]);
            indexes.push_back(std::move(column));
        }

        for (size_t i = 0; i < num_rows; ++i)
            indexes[row_to_slot[i]]->getData().push_back(selector[i]);

        std::vector<ScatteredBlock::Selector> result;
        result.reserve(num_slots);
        for (auto & column : indexes)
            result.emplace_back(std::move(column));

        return result;
    }

    template <Type TYPE, typename Maps>
    size_t scanNotJoinedTyped(
        Cursor & cursor,
        size_t share,
        size_t num_shares,
        const JoinStuff::JoinUsedFlags & used_flags,
        size_t max_rows,
        PaddedPODArray<UInt64> & words) const;

    template <Type TYPE, typename Maps, typename F>
    size_t forEachCellTyped(Cursor & cursor, size_t max_rows, F && f) const
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using Iterator = typename Map::const_iterator;

        const auto & map_ptr = std::get<Maps>(maps).template mapOf<TYPE>();
        if (!map_ptr)
            return 0;
        const Map & map = *map_ptr;

        if (!cursor.has_value())
            cursor = std::make_any<Iterator>(map.begin());
        Iterator & it = std::any_cast<Iterator &>(cursor);

        size_t rows = 0;
        for (auto end = map.end(); it != end;)
        {
            rows += f(it->getKey(), it->getMapped());
            ++it;
            if (rows >= max_rows)
                break;
        }
        return rows;
    }

    template <Type TYPE, typename Maps>
    detail::KeyLayout makeKeyLayout(std::span<const std::optional<size_t>> key_outputs) const
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, std::remove_cvref_t<Map>>::Type;

        if (key_outputs.size() != key_sizes.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "StorageJoin has {} key names but {} key sizes", key_outputs.size(), key_sizes.size());

        detail::KeyLayout layout;
        /// `key32` and `keys32` (likewise `key64` and `keys64`) share one map type, so `TYPE` chooses the key getter: only the
        /// `keysN` ones pack several key columns into the map key.
        if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
        {
            /// Aggregation reports the packed order the same way (`Aggregator.cpp`: `shuffleKeyColumns` feeding the sizes to
            /// `insertKeyIntoColumns`), so the two cannot disagree about the layout.
            std::vector<IColumn *> unused_columns(key_sizes.size(), nullptr);
            const auto order = detail::packedKeyOrder(key_sizes, KeyGetter::shuffleKeyColumns(unused_columns, key_sizes));

            size_t offset = 0;
            std::unordered_set<size_t> emitted;
            for (size_t slot : order)
            {
                /// A key name repeated in the engine arguments (`Join(ALL, INNER, a, a, b)`) occupies one slot per argument,
                /// all holding the same value, but has one output column.
                if (key_outputs[slot] && emitted.insert(*key_outputs[slot]).second)
                    layout.packed.push_back({*key_outputs[slot], offset, key_sizes[slot]});
                offset += key_sizes[slot];
            }

            if (offset > sizeof(typename Map::key_type))
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "StorageJoin keys occupy {} bytes but the map key holds {}",
                    offset,
                    sizeof(typename Map::key_type));
        }
        else
            layout.whole_key_pos = key_outputs[0];
        return layout;
    }

    template <Type TYPE, typename Maps, typename F>
    size_t readCellsTyped(
        Cursor & cursor, size_t max_rows, std::span<const std::optional<size_t>> key_outputs, MutableColumns & columns, F && f) const
    {
        const detail::KeyLayout layout = makeKeyLayout<TYPE, Maps>(key_outputs);
        return forEachCellTyped<TYPE, Maps>(
            cursor,
            max_rows,
            [&](const auto & key, const auto & mapped) -> size_t
            {
                const size_t rows = f(mapped);
                detail::insertKey(columns, layout, detail::keyBytes(key), rows);
                return rows;
            });
    }

    /// The map pointers and the key getters of `probeAll`. Out of line, so that the callers of one key type share one copy.
    template <Type TYPE, typename Maps>
    static NO_INLINE void prepareProbeAll(
        std::span<const std::unique_ptr<HashJoinTable>> tables,
        std::span<const JoinOnKeyColumns> keys,
        std::vector<const JoinMapOf<TYPE, Maps> *> & mapv,
        std::vector<typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type> & key_getter_vector)
    {
        using KeyGetter = typename KeyGetterForType<TYPE, const JoinMapOf<TYPE, Maps>>::Type;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        mapv.resize(keys.size());
        for (size_t d = 0; d < keys.size(); ++d)
        {
            mapv[d] = &typedMap<TYPE, Maps>(*tables[d]);
            key_getter_vector.push_back(
                createJoinKeyGetter<KeyGetter, is_asof_join>(keys[d].key_columns, tables[d]->key_sizes, tables[d]->key_range));
        }
    }

    template <bool is_signed, typename Key, typename Maps>
    bool tryConvertToFixedHashMapImpl(Maps & maps_);

    Type key_type;
    JoinKeyRange key_range;
    Sizes key_sizes;
    HashJoin::MapsVariant maps;
    /// One arena per build stream, for the strings of string keys and the nodes of the row ref lists. `Arena` is unsynchronized,
    /// and calls of one stream never overlap. Neither kind of allocation needs contiguity or rollback, so a key and its list can
    /// be in different arenas. The arenas are behind pointers so that `releaseArenas` can move them out and free them alone.
    std::vector<std::unique_ptr<Arena>> arenas;
    BuildSlots slots;
    std::atomic<size_t> num_keys = 0;
};

}
