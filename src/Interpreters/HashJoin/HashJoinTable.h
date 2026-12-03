#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/BuildSlots.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <Interpreters/JoinUtils.h>
#include <Columns/IColumn.h>
#include <Common/Arena.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/scope_guard.h>

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <any>
#include <functional>
#include <optional>
#include <span>
#include <unordered_set>

namespace ProfileEvents
{
extern const Event HashJoinPreallocatedElementsInHashTables;
extern const Event HashJoinRoundAllocateMicroseconds;
extern const Event HashJoinRoundScatterMicroseconds;
extern const Event HashJoinRoundInsertMicroseconds;
extern const Event HashJoinRoundResizes;
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

/// Prefetching doesn't make sense for small hash tables, because they fit in caches entirely.
/// Returns the threshold (in bytes) above which prefetching is enabled in JOIN.
size_t getMinBytesForPrefetchInJoin();

/// Inserting an element into a hash table of the form `key -> reference to a row`, which will then be used by JOIN.
/// With `with_hashes`, `map_hashes[i]` is the map's hash of the key of row `i`, see `ArrivedRows::hashes`.
template <typename HashMap, typename KeyGetter>
struct Inserter
{
    template <bool with_hashes>
    static ALWAYS_INLINE auto emplace(HashMap & map, KeyGetter & key_getter, size_t i, Arena & pool, const UInt64 * map_hashes)
    {
        if constexpr (with_hashes)
            return key_getter.emplaceKeyWithHash(map, i, pool, map_hashes[i]);
        else
            return key_getter.emplaceKey(map, i, pool);
    }

    /// `any_take_last_row` is read from the join once, before the loop that calls this. Reading it here
    /// costs a load per row: the map this writes to lives inside the join object, so the compiler cannot
    /// prove that the write leaves the flag alone and has to reload it.
    template <bool with_hashes>
    static ALWAYS_INLINE bool insertOne(
        bool any_take_last_row,
        HashMap & map,
        KeyGetter & key_getter,
        UInt32 stored_block_no,
        size_t i,
        Arena & pool,
        size_t & new_keys,
        const UInt64 * map_hashes)
    {
        auto emplace_result = emplace<with_hashes>(map, key_getter, i, pool, map_hashes);
        new_keys += emplace_result.isInserted();

        const bool store_row = emplace_result.isInserted() || any_take_last_row;
        if (store_row)
            new (&emplace_result.getMapped()) typename HashMap::mapped_type(stored_block_no, i);
        return store_row;
    }

    /// A set map holds no reference to a right row, so there is nothing to do beyond adding the key.
    /// The key is still counted: `~HashJoin` statistics and the runtime filter read the key count.
    template <bool with_hashes>
    static ALWAYS_INLINE void
    insertKeyOnly(HashMap & map, KeyGetter & key_getter, size_t i, Arena & pool, size_t & new_keys, const UInt64 * map_hashes)
    {
        new_keys += emplace<with_hashes>(map, key_getter, i, pool, map_hashes).isInserted();
    }

    template <bool with_hashes>
    static ALWAYS_INLINE bool insertAll(
        HashMap & map,
        KeyGetter & key_getter,
        UInt32 stored_block_no,
        size_t i,
        Arena & pool,
        size_t & new_keys,
        const UInt64 * map_hashes)
    {
        auto emplace_result = emplace<with_hashes>(map, key_getter, i, pool, map_hashes);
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

/// Whether the arrival of a block in a two-phase build keeps the map's hash of each row for its round, see `ArrivedRows`: for
/// the keys that are not numbers. The map hashes a number in a few cycles, faster than a stored hash is read back.
constexpr bool arrivalKeepsMapHash(HashJoin::Type type)
{
    using enum HashJoin::Type;
    switch (type)
    {
        case key_string:
        case key_fixed_string:
        case keys128:
        case keys256:
        case hashed:
        case low_cardinality_key_string:
        case low_cardinality_key_fixed_string:
        case two_level_key_string:
        case two_level_key_fixed_string:
        case two_level_keys128:
        case two_level_keys256:
        case two_level_hashed:
        case two_level_key_packed_string:
        case key_packed_string:
            return true;
        default:
            return false;
    }
}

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

    /// The rows of a stored block to insert. `key_columns` is empty when the arrival of the block built all its keys ahead, see
    /// `ArrivedRows::prebuilt_keys`.
    struct InsertRows
    {
        const ColumnRawPtrs & key_columns;
        const ScatteredBlock::Selector & selector;
        UInt32 stored_block_no;
        ConstNullMapPtr null_map;
        const JoinCommon::JoinMask & join_mask;
        /// The rows of the block, also those that the selector does not list.
        size_t num_rows;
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
    /// build stream `stream`, which no other call uses at the same time. Calls `add_bytes(bytes, true)` under the lock with
    /// the growth of the slot's buffers, and `add_bytes(bytes, false)` after the insert with the growth of the arena.
    /// `arrived` is set in a two-phase build, by a round or an insert on arrival: what `arrive` prepared for these rows. Unless
    /// `setRoundSize` or `leaveRoundUnsized` let the buckets grow, the insert stops before the first new key that does not fit in
    /// its bucket, and sets `BuildResult::full`.
    template <typename Maps>
    BuildResult insert(
        const InsertSettings & settings,
        const InsertRows & rows,
        size_t stream,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        const ArrivedRows * arrived)
    {
        return dispatchType([&]<Type TYPE>() { return insertTyped<TYPE, Maps>(settings, rows, arena(stream), add_bytes, arrived); });
    }

    /// Each slot reserves its share of `keys_to_reserve` at its first insert.
    void reserve(size_t keys_to_reserve) { slots.setReserve(keys_to_reserve); }

    /// The arrival of a block in a two-phase build: one pass over the keys of `rows` that fills `arrived` for the insert of the
    /// block in a later round, or in an insert on arrival. If `sketch` is set, adds to it the keys of the rows that the insert
    /// takes, so not those with a `NULL` key or filtered out by the `ON` mask.
    template <typename Maps>
    void arrive(const InsertRows & rows, ArrivedRows & arrived, JoinKeySketch * sketch) const
    {
        dispatchType([&]<Type TYPE>() { arriveTyped<TYPE, Maps>(rows, arrived, sketch); });
    }

    /// Whether a row of `rows` that the insert would take has a key that the map does not hold. `arrived` is what `arrive` kept
    /// for the same rows. Reads each bucket under the lock of its slot: other build streams may insert on arrival meanwhile.
    template <typename Maps>
    bool hasNewKeys(const InsertRows & rows, const ArrivedRows & arrived) const
    {
        return dispatchType([&]<Type TYPE>() { return hasNewKeysTyped<TYPE, Maps>(rows, arrived); });
    }

    /// The buckets that a round sizes, zero for a map that has all its cells from the start.
    size_t roundBuckets() const;

    /// The buckets of the next round get at least `cells` cells each, see `BuildSlots::setRoundSize`. Unless `may_grow`, the
    /// inserts of the round never grow a bucket.
    void setRoundSize(size_t cells, bool may_grow)
    {
        slots.setRoundSize(cells, roundMaxFillPercent(cells));
        round_may_grow = may_grow;
        round_unsized = false;
    }

    /// The inserts of the next round do not size the buckets: each gets the smallest reserve of an insert without rounds, and
    /// grows as the keys come.
    void leaveRoundUnsized()
    {
        slots.setReserve(0);
        round_may_grow = true;
        round_unsized = true;
    }

    /// Whether a round that sizes a bucket to `cells` cells puts it in the Robin Hood mode, see `enable_robin_hood_hash_for_joins`.
    bool robinHoodBucket(size_t cells) const
    {
        return robin_hood_buckets && cells >= HashJoin::JoinTwoLevelHashTableGrower::robin_hood_min_buffer_size;
    }

    /// The fill above which an insert of a round grows a bucket of `cells` cells.
    size_t roundMaxFillPercent(size_t cells) const
    {
        return robinHoodBucket(cells) ? HashJoin::JoinTwoLevelHashTableGrower::robin_hood_max_fill_percent
                                      : BuildSlots::round_max_fill_percent;
    }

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
        const InsertSettings & settings,
        const InsertRows & rows,
        Arena & arena,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        const ArrivedRows * arrived)
    {
        using HashMap = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        [[maybe_unused]] constexpr bool mapped_one = std::is_same_v<typename Maps::MappedType, RowRef>;
        constexpr bool is_set = SetJoinMaps<Maps>;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        HashMap & map = typedMap<TYPE, Maps>(*this);

        std::vector<ScatteredBlock::Selector> scattered;
        VectorWithMemoryTracking<UInt32> scattered_bucket_rows;
        std::span<const ScatteredBlock::Selector> per_slot(&rows.selector, 1);
        /// If the key getter can build its keys ahead, the scatter builds them here once, for the inserts of all slots.
        PaddedPODArray<UInt128> scattered_keys;
        /// Only the parallel layout has more than one slot, and only its maps have more than one bucket.
        if constexpr (HashMap::NUM_BUCKETS > 1)
        {
            if (arrived)
            {
                ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinRoundScatterMicroseconds);
                if constexpr (arrivalKeepsMapHash(TYPE))
                    scattered = scatterByBucket(
                        [hashes = arrived->hashes.data()](size_t row) { return HashMap::getBucketFromHash(hashes[row]); },
                        arrived->hashes.size(), rows.selector, scattered_bucket_rows);
                else
                    scattered = scatterByBucket(
                        [buckets = arrived->buckets.data()](size_t row) { return buckets[row]; },
                        arrived->buckets.size(), rows.selector, scattered_bucket_rows);
                if (slots.size() > 1)
                    per_slot = scattered;
            }
            else if (slots.size() > 1)
            {
                scattered = scatterBySlot<TYPE, is_asof_join>(map, rows, scattered_keys);
                per_slot = scattered;
            }
        }
        else
            chassert(slots.size() == 1);
        const PaddedPODArray<UInt128> & prebuilt_keys = arrived ? arrived->prebuilt_keys : scattered_keys;
        if constexpr (!PreparedKeyGetter<KeyGetter>)
            chassert(prebuilt_keys.empty(), "Join keys were built ahead for a key getter that does not read them");
        else
            chassert(!arrived || !prebuilt_keys.empty(), "A round would build again the join keys that the arrival built");
        if (!prebuilt_keys.empty() && prebuilt_keys.size() != rows.num_rows)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "{} join keys were built ahead for a block of {} rows",
                prebuilt_keys.size(),
                rows.num_rows);
        const UInt64 * map_hashes = nullptr;
        if constexpr (arrivalKeepsMapHash(TYPE))
        {
            if (arrived)
            {
                if (arrived->hashes.size() != rows.num_rows)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "{} join key hashes were kept for a block of {} rows",
                        arrived->hashes.size(),
                        rows.num_rows);
                map_hashes = arrived->hashes.data();
            }
        }

        KeyGetter key_getter = makeKeyGetter<KeyGetter, is_asof_join>(rows);

        /// The skip bytes of the block, for the inserts of all slots.
        const UInt8 * skip = nullptr;
        if constexpr (PreparedKeyGetter<KeyGetter>)
            skip = key_getter.skipOrAllSelected(
                buildRowSkipData(rows.null_map, rows.join_mask, key_getter.skip_buffer, 0, key_getter.num_rows));

        /// No other call allocates in `arena` meanwhile. The guard also counts what was allocated before a throw, as the slots do below.
        const size_t arena_bytes_before = arena.allocatedBytes();
        SCOPE_EXIT({ add_bytes(arena.allocatedBytes() - arena_bytes_before, /*buffers=*/false); });

        BuildResult result;
        /// For ALL and ASOF join always insert values. The other maps keep the block only if a slot needs it.
        if constexpr (!is_set)
            result.is_inserted = !mapped_one || is_asof_join;
        auto insert_slot = [&](size_t slot)
        {
            /// A full slot ends the round, the rest of the block stays out.
            if (result.full)
                return;
            const ScatteredBlock::Selector & selector = per_slot[slot];
            const size_t bytes_before = slots.slotBytes(map, slot);
            /// Under the slot lock so a concurrent limit check cannot miss this slot. Also when an insert throws: the
            /// rows before it stay in the map, and `StorageJoin` keeps serving them.
            SCOPE_EXIT({ add_bytes(slots.slotBytes(map, slot) - bytes_before, /*buffers=*/true); });

            bool may_fill = false;
            std::optional<Stopwatch> insert_watch;
            size_t sized_bytes = 0;
            if (arrived)
            {
                {
                    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::HashJoinRoundAllocateMicroseconds);
                    if (round_unsized)
                        slots.reserveOnFirstInsert(map, slot);
                    else
                        slots.sizeForRound(map, slot);
                }
                if (!round_may_grow)
                    may_fill = !rowsFitInRound(map, slot, scattered_bucket_rows, selector.size());
                sized_bytes = slots.slotBytes(map, slot);
                insert_watch.emplace();
            }
            else if (const size_t reserved = slots.reserveOnFirstInsert(map, slot))
                ProfileEvents::increment(ProfileEvents::HashJoinPreallocatedElementsInHashTables, reserved);

            auto insert_rows = [&]<bool check_fill>(const auto & slot_rows)
            {
                auto insert = [&]<bool with_hashes>()
                {
                    return insertSlotRows<Maps, check_fill, with_hashes>(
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
                        map_hashes,
                        skip);
                };
                if constexpr (arrivalKeepsMapHash(TYPE))
                    if (map_hashes)
                        return insert.template operator()<true>();
                return insert.template operator()<false>();
            };
            BuildResult slot_result;
            if (may_fill)
                slot_result = selector.isContinuousRange() ? insert_rows.template operator()<true>(selector.getRange())
                                                           : insert_rows.template operator()<true>(selector.getIndexes());
            else
                slot_result = selector.isContinuousRange() ? insert_rows.template operator()<false>(selector.getRange())
                                                           : insert_rows.template operator()<false>(selector.getIndexes());

            if (insert_watch)
            {
                ProfileEvents::increment(ProfileEvents::HashJoinRoundInsertMicroseconds, insert_watch->elapsedMicroseconds());
                if (slots.slotBytes(map, slot) > sized_bytes)
                    ProfileEvents::increment(ProfileEvents::HashJoinRoundResizes);
                result.max_fill_percent = std::max(result.max_fill_percent, slots.maxFillPercent(map, slot));
            }

            result.is_inserted |= slot_result.is_inserted;
            result.all_values_unique &= slot_result.all_values_unique;
            result.full |= slot_result.full;
        };

        slots.forEachLocked(per_slot, insert_slot);

        /// `insertSlotRows` takes a key getter that is not trivially copyable by reference, so these counts cover all slots.
        if constexpr (requires { key_getter.hashed_keys; })
        {
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, key_getter.emplaced_keys - key_getter.hashed_keys);
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, key_getter.hashed_keys);
        }
        return result;
    }

    /// Inserts the rows of one slot. The `is_inserted` it returns comes from these rows only.
    /// If set, `prebuilt_keys[row]` is the key of each row that the block's selector lists, built with the key getter's
    /// `buildAllKeys` by the slot scatter or by `arrive`. With `with_hashes`, `map_hashes[row]` is the map's hash of that key,
    /// kept by `arrive`: the inserts and the prefetch take it instead of hashing the key. `skip` is the skip bytes of the block
    /// for a prepared key getter. With `check_fill`, a row whose key is new and would fill its bucket past the limit of the
    /// round stops the insert, and the result is `full`.
    template <typename Maps, bool check_fill, bool with_hashes, typename KeyGetter, typename HashMap, typename Selector>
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
        [[maybe_unused]] const UInt64 * map_hashes,
        [[maybe_unused]] const UInt8 * skip)
    {
        [[maybe_unused]] constexpr bool mapped_one = std::is_same_v<typename Maps::MappedType, RowRef>;
        constexpr bool is_set = SetJoinMaps<Maps>;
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

        /// Software prefetch during the build phase. A kept hash lets any key prefetch.
        constexpr bool can_prefetch = with_hashes || join_prefetch_supported<KeyGetter, HashMap>;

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
                    if constexpr (with_hashes)
                        map.prefetchByHash(map_hashes[row]);
                    else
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
                    /// nulls are not inserted into hash table,
                    /// keep them for RIGHT and FULL joins - a set map is never used by one of those
                    if constexpr (!is_set)
                        result.is_inserted = true;
                    continue;
                }

                /// Check condition for right table from ON section
                if (join_mask.isRowFiltered(ind))
                    continue;
            }

            if constexpr (check_fill && !is_partitioned_fixed_table<HashMap>)
            {
                if (!keyFitsInRound(map, key_getter, ind, with_hashes ? map_hashes : nullptr))
                {
                    result.full = true;
                    break;
                }
            }

            if constexpr (is_asof_join)
                Inserter<HashMap, KeyGetter>::insertAsof(
                    asof_type, asof_inequality, map, key_getter, stored_block_no, ind, pool, new_keys, *asof_column);
            else if constexpr (is_set)
                Inserter<HashMap, KeyGetter>::template insertKeyOnly<with_hashes>(map, key_getter, ind, pool, new_keys, map_hashes);
            else if constexpr (mapped_one)
                result.is_inserted |= Inserter<HashMap, KeyGetter>::template insertOne<with_hashes>(
                    any_take_last_row, map, key_getter, stored_block_no, ind, pool, new_keys, map_hashes);
            else
                result.all_values_unique &= Inserter<HashMap, KeyGetter>::template insertAll<with_hashes>(
                    map, key_getter, stored_block_no, ind, pool, new_keys, map_hashes);
        }

        /// A set map needs the block only for another algorithm, and only when the block added a key.
        if constexpr (is_set)
            result.is_inserted = new_keys != 0 && settings.must_keep_right_blocks;
        return result;
    }

    /// Whether each bucket of `slot` takes its new keys without growing: `bucket_rows[b]` of them in bucket `b`, or `slot_rows`
    /// in every bucket if `bucket_rows` is empty. Call under the slot lock.
    template <typename Map>
    bool rowsFitInRound(const Map & map, size_t slot, const VectorWithMemoryTracking<UInt32> & bucket_rows, size_t slot_rows) const
    {
        if constexpr (is_partitioned_fixed_table<Map>)
            return true;
        else
        {
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
                if ((bucket_rows.empty() ? slot_rows : bucket_rows[bucket]) > map.impls[bucket].keysBeforeResize())
                    return false;
            return true;
        }
    }

    /// The key getter of `rows`, or one without columns for the keys that the arrival built ahead.
    template <typename KeyGetter, bool is_asof_join>
    KeyGetter makeKeyGetter(const InsertRows & rows) const
    {
        if constexpr (PreparedKeyGetter<KeyGetter>)
            if (rows.key_columns.empty())
                return KeyGetter(rows.num_rows);
        return createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);
    }

    /// Whether the key of row `row` is in the map already, or its bucket takes one more key without growing. `map_hashes`
    /// holds the hash of the key, if the arrival kept it. Out of line: it runs only for the rows of a slot near the limit of
    /// a bucket, and inlined it would grow the insert loop of every row.
    template <typename Map, typename KeyGetter>
    NO_INLINE bool keyFitsInRound(const Map & map, KeyGetter & key_getter, size_t row, const UInt64 * map_hashes) const
    {
        Arena scratch_pool;
        auto key_holder = key_getter.getKeyHolder(row, scratch_pool);
        const auto & key = keyHolderGetKey(key_holder);
        const size_t hash = map_hashes ? map_hashes[row] : map.hash(key);
        const auto & bucket = map.impls[getBucketOfKey<Map>(key, hash)];
        return bucket.keysBeforeResize() || bucket.find(key, hash);
    }

    /// Like `scatterBySlot`, with the buckets from what `arrive` kept: `bucket_of(row)` is the bucket of a row, and `kept_rows`
    /// the rows it kept them for. Sets `bucket_rows` to the rows of each bucket. With one slot it only counts them.
    template <typename BucketOf>
    std::vector<ScatteredBlock::Selector> scatterByBucket(
        BucketOf && bucket_of,
        size_t kept_rows,
        const ScatteredBlock::Selector & selector,
        VectorWithMemoryTracking<UInt32> & bucket_rows) const
    {
        const size_t num_rows = selector.size();
        const size_t num_slots = slots.size();
        if (kept_rows < num_rows)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The buckets of {} rows were kept for a block of {} rows", kept_rows, num_rows);

        bucket_rows.assign(NUM_HASH_TABLE_BUCKETS, 0);
        for (size_t i = 0; i < num_rows; ++i)
            ++bucket_rows[bucket_of(selector[i])];
        if (num_slots == 1)
            return {};
        VectorWithMemoryTracking<size_t> counts(num_slots, 0);
        for (size_t bucket = 0; bucket < NUM_HASH_TABLE_BUCKETS; ++bucket)
            counts[bucket & (num_slots - 1)] += bucket_rows[bucket];

        VectorWithMemoryTracking<ScatteredBlock::Selector::IndexesPtr> indexes;
        indexes.reserve(num_slots);
        for (size_t slot = 0; slot < num_slots; ++slot)
        {
            auto column = ScatteredBlock::Selector::Indexes::create();
            column->getData().resize(counts[slot]);
            indexes.push_back(std::move(column));
        }

        VectorWithMemoryTracking<UInt64 *> next(num_slots);
        for (size_t slot = 0; slot < num_slots; ++slot)
            next[slot] = indexes[slot]->getData().data();
        for (size_t i = 0; i < num_rows; ++i)
        {
            const size_t row = selector[i];
            *next[bucket_of(row) & (num_slots - 1)]++ = row;
        }

        std::vector<ScatteredBlock::Selector> result;
        result.reserve(num_slots);
        for (auto & column : indexes)
            result.emplace_back(std::move(column));
        return result;
    }

    template <Type TYPE, typename Maps>
    NO_INLINE bool hasNewKeysTyped(const InsertRows & rows, const ArrivedRows & arrived) const
    {
        using HashMap = const JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        if (!rows.selector.size())
            return false;
        const HashMap & map = typedMap<TYPE, Maps>(*this);
        /// Routed by what the arrival kept, as the inserts route them, so that each bucket is read under the lock that guards it.
        std::vector<ScatteredBlock::Selector> scattered;
        std::span<const ScatteredBlock::Selector> per_slot(&rows.selector, 1);
        if constexpr (HashMap::NUM_BUCKETS > 1)
        {
            if (slots.size() > 1)
            {
                VectorWithMemoryTracking<UInt32> bucket_rows;
                if constexpr (arrivalKeepsMapHash(TYPE))
                    scattered = scatterByBucket(
                        [hashes = arrived.hashes.data()](size_t row) { return HashMap::getBucketFromHash(hashes[row]); },
                        arrived.hashes.size(), rows.selector, bucket_rows);
                else
                    scattered = scatterByBucket(
                        [buckets = arrived.buckets.data()](size_t row) { return buckets[row]; },
                        arrived.buckets.size(), rows.selector, bucket_rows);
                per_slot = scattered;
            }
        }
        else
            chassert(slots.size() == 1);

        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes, key_range);
        IColumn::Filter skip_buffer;
        const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer, 0, rows.num_rows);
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            skip = key_getter.skipOrAllSelected(skip);
            key_getter.usePrebuiltKeys(arrived.prebuilt_keys, rows.selector[0]);
        }

        bool has_new_keys = false;
        Arena pool;
        slots.forEachLocked(
            per_slot,
            [&](size_t slot)
            {
                if (has_new_keys)
                    return;
                for (size_t row : per_slot[slot])
                {
                    if (skip && skip[row])
                        continue;
                    /// Not `findKey`: it also numbers the cell, and a two-level map numbers its cells only in `freezeForProbing`.
                    auto key_holder = key_getter.getKeyHolder(row, pool);
                    bool found;
                    if constexpr (arrivalKeepsMapHash(TYPE))
                        found = map.find(keyHolderGetKey(key_holder), arrived.hashes[row]);
                    else
                        found = map.find(keyHolderGetKey(key_holder));
                    if (!found)
                    {
                        has_new_keys = true;
                        return;
                    }
                }
            });
        return has_new_keys;
    }

    template <Type TYPE, typename Maps>
    NO_INLINE void arriveTyped(const InsertRows & rows, ArrivedRows & arrived, JoinKeySketch * sketch) const
    {
        if (sketch)
            arriveRows<TYPE, Maps, /*with_sketch=*/true>(rows, arrived, sketch);
        else
            arriveRows<TYPE, Maps, /*with_sketch=*/false>(rows, arrived, sketch);
    }

    template <Type TYPE, typename Maps, bool with_sketch>
    void arriveRows(const InsertRows & rows, ArrivedRows & arrived, [[maybe_unused]] JoinKeySketch * sketch) const
    {
        using HashMap = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
        constexpr bool keeps_hash = arrivalKeepsMapHash(TYPE);
        /// With one slot the insert still counts the rows of each bucket by them, for the fill limits of the round.
        constexpr bool store_buckets = HashMap::NUM_BUCKETS > 1;
        [[maybe_unused]] const HashMap & map = typedMap<TYPE, Maps>(*this);
        const auto & selector = rows.selector;
        const size_t num_rows = selector.size();
        const size_t block_rows = rows.num_rows;
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            key_getter.buildAllKeys(selector, arrived.prebuilt_keys);
            /// The round reads only these keys, without the key columns.
            if (num_rows)
                key_getter.checkPrebuiltKey(arrived.prebuilt_keys, selector[0]);
        }

        IColumn::Filter skip_buffer;
        const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer, 0, block_rows);

        [[maybe_unused]] UInt8 * buckets = nullptr;
        [[maybe_unused]] UInt64 * map_hashes = nullptr;
        if constexpr (keeps_hash)
        {
            arrived.hashes.resize_fill(block_rows, 0);
            map_hashes = arrived.hashes.data();
        }
        else if constexpr (store_buckets)
        {
            arrived.buckets.resize_fill(block_rows, 0);
            buckets = arrived.buckets.data();
        }

        /// Nothing to do per row: an insert on arrival into a map of one bucket, with a number key.
        if constexpr (!keeps_hash && !store_buckets && !with_sketch)
            return;

        /// The hashes of a chunk of rows go into the sketch after the chunk, so that the register updates do not each wait
        /// for a hash and can overlap.
        static constexpr size_t chunk_rows = 256;
        [[maybe_unused]] UInt64 sketch_hashes[chunk_rows];
        Arena scratch_pool;
        for (size_t begin = 0; begin < num_rows; begin += chunk_rows)
        {
            const size_t end = std::min(num_rows, begin + chunk_rows);
            [[maybe_unused]] size_t taken = 0;
            for (size_t i = begin; i < end; ++i)
            {
                const size_t row = selector[i];
                if (skip && skip[row])
                    continue;
                auto key_holder = key_getter.getKeyHolder(row, scratch_pool);
                const auto & key = keyHolderGetKey(key_holder);
                if constexpr (keeps_hash)
                {
                    const size_t hash = map.hash(key);
                    map_hashes[row] = hash;
                    if constexpr (with_sketch)
                    {
                        /// A packed `String` of 16 bytes or more is its SipHash, which needs no other hash.
                        if constexpr (TYPE == Type::key_packed_string || TYPE == Type::two_level_key_packed_string)
                            sketch_hashes[taken++] = JoinKeySketchHash::hash(
                                (key.items[1] & PackedStringJoinKey::hashed_flag) ? key.items[0] : hash);
                        else
                            sketch_hashes[taken++] = JoinKeySketchHash::hash(hash);
                    }
                }
                else
                {
                    if constexpr (store_buckets)
                        buckets[row] = static_cast<UInt8>(getBucketOfKey<HashMap>(key, map.hash(key)));
                    if constexpr (with_sketch)
                        sketch_hashes[taken++] = JoinKeySketchHash::hash(key);
                }
            }
            if constexpr (with_sketch)
                for (size_t k = 0; k < taken; ++k)
                    sketch->insert(sketch_hashes[k]);
        }
        if constexpr (with_sketch)
            sketch->markChanged();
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
    /// Whether the inserts of the current round may grow a bucket past its limit. Set while no insert runs.
    bool round_may_grow = false;
    /// Whether the current round leaves the buckets unsized, see `leaveRoundUnsized`. Set while no insert runs.
    bool round_unsized = false;
    /// Whether the buckets of the maps may switch to the Robin Hood mode when they grow large.
    bool robin_hood_buckets = false;
    std::atomic<size_t> num_keys = 0;
};

}
