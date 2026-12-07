#pragma once

#include <Columns/IColumn.h>
#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/BuildSlots.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <Interpreters/JoinUtils.h>
#include <Common/Arena.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/VectorWithMemoryTracking.h>

#include <absl/functional/function_ref.h>

#include <any>
#include <concepts>
#include <functional>
#include <optional>
#include <span>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

/// Prefetching doesn't make sense for small hash tables, because they fit in caches entirely.
/// Returns the threshold (in bytes) above which prefetching is enabled in JOIN.
size_t getMinBytesForPrefetchInJoin();

/// Whether `saveKeys` can keep `map.hash` per row in `SavedKeys::hashes`: only for unpacked `String` and `FixedString`
/// keys. Fixed-width keys hash in a few instructions, `LowCardinality` keys use dictionary `saved_hash`, and
/// `PreparedKeyGetter` keys store `SavedKeys::prebuilt_keys`.
constexpr bool savesMapHash(HashJoin::Type type)
{
    using enum HashJoin::Type;
    switch (type)
    {
        case key_string:
        case key_fixed_string:
        case two_level_key_string:
        case two_level_key_fixed_string: return true;
        default: return false;
    }
}

/// Whether a map copies a new key of this type into its arena: an unpacked `String` or `FixedString` key, plain or `LowCardinality`.
constexpr bool copiesKeysToArena(HashJoin::Type type)
{
    return savesMapHash(type) || type == HashJoin::Type::low_cardinality_key_string
        || type == HashJoin::Type::low_cardinality_key_fixed_string;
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

}

/// The hash table of one `ON` disjunct of a `HashJoin`. All the tables of a join have one key type. `mapOf` takes that type
/// as a template argument, so the probe switches on it once per block. The other methods switch on the stored type.
class HashJoinTable
{
public:
    using Type = HashJoin::Type;
    /// Where a walk over the cells resumes.
    using Cursor = std::any;

    /// `key_class` is the key type of a one-bucket map. A two-level `layout` turns it into the two-level type.
    /// `robin_hood_mode` says when a two-level map may switch to the Robin Hood mode.
    /// In the mode `OnMemoryPressure` the buckets ask `growth_budget`, which must outlive the table.
    HashJoinTable(
        Type key_class,
        Sizes key_sizes_,
        JoinKind kind,
        JoinStrictness strictness,
        JoinMapsKind maps_kind,
        const HashJoinBuildLayout & layout,
        RobinHoodMode robin_hood_mode,
        HashTableGrowthBudget * growth_budget);

    /// The key type of the maps. Only `tryConvertToFixedHashMap` changes it.
    Type type() const { return key_type; }

    /// The key range of a direct-addressed map. Only `tryConvertToFixedHashMap` sets it.
    const JoinKeyRange & keyRange() const { return key_range; }

    /// The sizes of the key columns, the `ASOF` column last.
    const Sizes & keySizes() const { return key_sizes; }

    /// The number of keys inserted so far. Other threads may be inserting.
    size_t keys() const { return num_keys.load(std::memory_order_relaxed); }

    template <typename Maps>
    bool holds() const { return std::holds_alternative<Maps>(maps); }

    /// The arena of build stream `stream`. No other call may use it at the same time.
    Arena & arena(size_t stream) { return *arenas[stream]; }
    size_t arenaBytes() const;
    /// Sets the size up to which the arena chunks double, see `arena_chunk_bytes`. Call it before the first insert.
    void setArenaChunkBytes(size_t bytes);
    /// Moves out the arenas that hold memory. They are freed when the caller drops the result.
    std::vector<std::unique_ptr<Arena>> releaseArenas();

    /// The rows of a stored block to insert. `key_columns` is empty when all its keys were built ahead, see
    /// `SavedKeys::prebuilt_keys`.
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
    /// the growth of the slot's buffers, and `add_bytes(bytes, false)` after the insert with the growth of the arena. Before it
    /// inserts rows that can allocate in the arena, it calls `reserve_arena(bytes)` with the most the arena can have grown by
    /// during this insert once they are in. If that returns false, it tries fewer rows, and stops before a row that does not fit.
    /// `saved_keys` is what `saveKeys` prepared for these rows. Unless `setRoundSize` or `leaveRoundUnsized` let the buckets
    /// grow, the insert stops after the row whose key fills a bucket to its limit. Either stop sets `BuildResult::full`.
    /// Defined in `InsertKeys.h` and instantiated in `InsertKeysMaps*.cpp`, one file per map.
    template <typename Maps>
    BuildResult insert(
        const InsertSettings & settings,
        const InsertRows & rows,
        size_t stream,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        absl::FunctionRef<bool(size_t)> reserve_arena,
        const SavedKeys & saved_keys);

    /// Fills `saved_keys` for a later `insert` or `hasNewKeys`: the prebuilt keys of a key type that builds them, if `keep_keys`,
    /// or the hashes of a key type that keeps them. It keeps only what takes at most `max_saved_bytes`. If `sketch` is set, adds
    /// to it the keys of the rows that `insert` takes, skipping those with a `NULL` key or filtered out by the `ON` mask.
    template <typename Maps>
    void saveKeys(const InsertRows & rows, SavedKeys & saved_keys, JoinKeySketch * sketch, size_t max_saved_bytes, bool keep_keys) const
    {
        dispatchType(
            [&]<Type TYPE>()
            {
                using KeyGetter = typename KeyGetterForType<TYPE, JoinMapOf<TYPE, Maps>>::Type;
                if (sketch)
                    saveKeysTyped<TYPE, Maps, /*with_sketch=*/true>(rows, saved_keys, sketch, max_saved_bytes, keep_keys);
                else if constexpr (!std::is_same_v<Maps, HashJoin::MapsOne> && !std::is_same_v<Maps, HashJoin::MapsSet>)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Only a map that keeps one row per key inserts without a round");
                else if constexpr (PreparedKeyGetter<KeyGetter> || savesMapHash(TYPE))
                    saveKeysTyped<TYPE, Maps, /*with_sketch=*/false>(rows, saved_keys, nullptr, max_saved_bytes, keep_keys);
            });
    }

    /// Whether a row of `rows` that the insert would take has a key that the map does not hold. `saved_keys` is what `saveKeys` saved
    /// for the same rows. The keys it did not save are built for the whole block if they take at most `max_built_bytes`. Reads
    /// each bucket under the lock of its slot: other build streams may insert directly meanwhile.
    template <typename Maps>
    bool hasNewKeys(const InsertRows & rows, const SavedKeys & saved_keys, size_t max_built_bytes) const
    {
        if constexpr (std::is_same_v<Maps, HashJoin::MapsOne> || std::is_same_v<Maps, HashJoin::MapsSet>)
            return dispatchType([&]<Type TYPE>() { return hasNewKeysTyped<TYPE, Maps>(rows, saved_keys, max_built_bytes); });
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only a map that keeps one row per key drops blocks without new keys");
    }

    /// The buckets that a round sizes, zero for a map that has all its cells from the start.
    size_t roundBuckets() const;

    /// The buckets of the next round get at least `cells` cells each, see `BuildSlots::setRoundSize`, in the Robin Hood mode if
    /// `robin_hood` or `robinHoodBucket`. Unless `may_grow`, the inserts of the round never grow a bucket.
    void setRoundSize(size_t cells, bool robin_hood, bool may_grow)
    {
        slots.setRoundSize(cells, roundMaxFillPercent(cells, robin_hood), robin_hood, may_grow);
        round_unsized = false;
        round_refuses_growth = !may_grow;
    }

    /// The inserts of the next round do not size the buckets: they grow as the keys come.
    void leaveRoundUnsized()
    {
        slots.allowGrowth();
        round_unsized = true;
        round_refuses_growth = false;
    }

    /// Whether a round puts a bucket of `cells` cells in the Robin Hood mode for its size alone, see `enable_robin_hood_hash_for_joins`.
    bool robinHoodBucket(size_t cells) const
    {
        return robin_hood_buckets == RobinHoodMode::Always && cells >= HashJoin::JoinTwoLevelHashTableGrower::robin_hood_min_buffer_size;
    }

    /// Whether a round may size the buckets in the Robin Hood mode to stay within its budget, see
    /// `enable_robin_hood_hash_under_memory_pressure`.
    bool robinHoodOnMemoryPressure() const { return robin_hood_buckets == RobinHoodMode::OnMemoryPressure; }

    /// A bucket that a round sized grows only once it is filled above this, unless it is in the Robin Hood mode.
    static constexpr size_t round_max_fill_percent = 75;

    /// The fill above which an insert of a round grows a bucket of `cells` cells, in the Robin Hood mode if `robin_hood`.
    size_t roundMaxFillPercent(size_t cells, bool robin_hood) const
    {
        return robin_hood || robinHoodBucket(cells) ? HashJoin::JoinTwoLevelHashTableGrower::robin_hood_max_fill_percent
                                                    : round_max_fill_percent;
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
    /// `bufferSizeInCells` while other threads may insert, see `BuildSlots::bufferSizeInCells`.
    size_t bufferSizeInCellsLocked() const;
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

    /// The map of the key type `TYPE`, which must be `type()`.
    template <Type TYPE, typename Maps>
    const JoinMapOf<TYPE, Maps> & mapOf() const
    {
        chassert(key_type == TYPE);
        return typedMap<TYPE, Maps>(*this);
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

    template <Type TYPE, typename KeyGetter>
    static const UInt64 * bindSavedKeys(const InsertRows & rows, const SavedKeys & saved_keys, KeyGetter & key_getter)
    {
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            /// Keys not built ahead are built from the key columns.
            if (!saved_keys.prebuilt_keys.empty() || rows.key_columns.empty())
            {
                if (saved_keys.prebuilt_keys.size() != rows.num_rows)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "{} join keys were built ahead for a block of {} rows",
                        saved_keys.prebuilt_keys.size(),
                        rows.num_rows);
                if (rows.selector.size())
                    key_getter.usePrebuiltKeys(saved_keys.prebuilt_keys, rows.selector[0]);
            }
        }

        if constexpr (savesMapHash(TYPE))
        {
            /// Hashes not kept are computed from the key columns.
            if (saved_keys.hashes.empty())
                return nullptr;
            if (saved_keys.hashes.size() != rows.num_rows)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "{} join key hashes were kept for a block of {} rows",
                    saved_keys.hashes.size(),
                    rows.num_rows);
            return saved_keys.hashes.data();
        }
        else
            return nullptr;
    }

    /// Does `insert` for the key type `TYPE`, which must be `type()`. Keys and row lists go to `arena`.
    template <Type TYPE, typename Maps>
    BuildResult insertTyped(
        const InsertSettings & settings,
        const InsertRows & rows,
        Arena & arena,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        absl::FunctionRef<bool(size_t)> reserve_arena,
        const SavedKeys & saved_keys);

    /// The most that `arena` grows by for allocations of `bytes` in total, each at most 1/32 of its smallest chunk or larger than a chunk.
    size_t arenaGrowthBound(const Arena & arena, size_t bytes) const;

    /// Whether each bucket of `slot` takes its new keys without growing: `bucket_rows[b]` of them in bucket `b`, or `slot_rows`
    /// in every bucket if `bucket_rows` is `nullptr`. Call under the slot lock.
    template <typename Map>
    bool rowsFitInRound(const Map & map, size_t slot, const UInt32 * bucket_rows, size_t slot_rows) const
    {
        if constexpr (is_partitioned_fixed_table<Map>)
            return true;
        else
        {
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
                if (map.impls[bucket].getGrower().overflow((bucket_rows ? bucket_rows[bucket] : slot_rows) + map.impls[bucket].size()))
                    return false;
            return true;
        }
    }

    /// The key getter of `rows`, or one without columns for the keys built ahead.
    template <typename KeyGetter, bool is_asof_join>
    KeyGetter makeKeyGetter(const InsertRows & rows) const
    {
        if constexpr (PreparedKeyGetter<KeyGetter>)
            if (rows.key_columns.empty())
                return KeyGetter(rows.num_rows);
        return createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes, key_range);
    }

    template <Type TYPE, typename Maps>
    NO_INLINE bool hasNewKeysTyped(const InsertRows & rows, const SavedKeys & saved_keys, size_t max_built_bytes) const
    {
        using HashMap = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        constexpr bool keeps_hash = savesMapHash(TYPE);

        if (!rows.selector.size())
            return false;
        const HashMap & map = typedMap<TYPE, Maps>(*this);
        KeyGetter key_getter = makeKeyGetter<KeyGetter, /*is_asof_join=*/false>(rows);
        IColumn::Filter skip_buffer;
        const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer);
        [[maybe_unused]] const UInt64 * map_hashes = bindSavedKeys<TYPE>(rows, saved_keys, key_getter);
        const bool scatters = HashMap::NUM_BUCKETS > 1 && slots.size() > 1;
        chassert(HashMap::NUM_BUCKETS > 1 || slots.size() == 1);

        /// Keys not built ahead are built in batches, which is faster than one key per row: for the whole block if they fit,
        /// else in chunks for one pass over the rows in order. The scatter reads the keys of the rows that the lookups skip too.
        [[maybe_unused]] PaddedPODArray<UInt128> built_keys;
        [[maybe_unused]] const bool built_in_chunks
            = PreparedKeyGetter<KeyGetter> && saved_keys.prebuilt_keys.empty() && rows.num_rows * sizeof(UInt128) > max_built_bytes;
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            if (built_in_chunks)
                key_getter.prepareSelectedRows(rows.selector, scatters ? nullptr : skip);
            else if (saved_keys.prebuilt_keys.empty())
                key_getter.buildAllKeys(rows.selector, built_keys);
        }

        /// Routed as the inserts route them, so that each bucket is read under the lock that guards it.
        VectorWithMemoryTracking<ScatteredBlock::Selector> scattered;
        std::span<const ScatteredBlock::Selector> per_slot(&rows.selector, 1);
        if constexpr (HashMap::NUM_BUCKETS > 1)
        {
            if (scatters)
            {
                if (map_hashes)
                    scattered = scatterBySlot<keeps_hash>(map, key_getter, rows.selector, map_hashes, /*bucket_rows=*/nullptr);
                else
                    scattered = scatterBySlot<false>(map, key_getter, rows.selector, nullptr, /*bucket_rows=*/nullptr);
                per_slot = scattered;
                /// The slot lookups read rows behind the last chunk that the scatter prepared, so they build each key where they read it.
                if constexpr (PreparedKeyGetter<KeyGetter>)
                    if (built_in_chunks)
                        key_getter.prepareRange({0, 0}, nullptr);
            }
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
                    bool found = false;
                    if constexpr (keeps_hash)
                        found = map_hashes ? map.find(keyHolderGetKey(key_holder), map_hashes[row]) : map.find(keyHolderGetKey(key_holder));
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

    template <Type TYPE, typename Maps, bool with_sketch>
    NO_INLINE void saveKeysTyped(
        const InsertRows & rows,
        [[maybe_unused]] SavedKeys & saved_keys,
        [[maybe_unused]] JoinKeySketch * sketch,
        [[maybe_unused]] size_t max_saved_bytes,
        [[maybe_unused]] bool keep_keys) const
    {
        using HashMap = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        constexpr bool keeps_hash = savesMapHash(TYPE);
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        const auto & selector = rows.selector;
        const size_t num_rows = selector.size();
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            if (keep_keys && rows.num_rows * sizeof(UInt128) <= max_saved_bytes)
            {
                /// Exactly the checked bytes: a plain `resize` rounds them up to a power of two.
                saved_keys.prebuilt_keys.reserve_exact(rows.num_rows);
                key_getter.buildAllKeys(selector, saved_keys.prebuilt_keys);
                if (num_rows)
                    key_getter.usePrebuiltKeys(saved_keys.prebuilt_keys, selector[0]);
            }
        }

        if constexpr (keeps_hash || with_sketch)
        {
            const size_t block_rows = rows.num_rows;
            [[maybe_unused]] UInt64 * map_hashes = nullptr;
            if constexpr (keeps_hash)
            {
                if (block_rows * sizeof(UInt64) <= max_saved_bytes)
                {
                    saved_keys.hashes.reserve_exact(block_rows);
                    saved_keys.hashes.resize_fill(block_rows, 0);
                    map_hashes = saved_keys.hashes.data();
                }
                else if constexpr (!with_sketch)
                    return;
            }

            if (!num_rows)
                return;

            [[maybe_unused]] const HashMap & map = typedMap<TYPE, Maps>(*this);
            IColumn::Filter skip_buffer;
            const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer);
            /// Keys not kept are built in chunks, which is faster than one key per row and needs no buffer for the block.
            if constexpr (PreparedKeyGetter<KeyGetter>)
                if (saved_keys.prebuilt_keys.empty())
                    key_getter.prepareSelectedRows(selector, skip);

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
                        const UInt64 hash = map.hash(key);
                        if (map_hashes)
                            map_hashes[row] = hash;
                        if constexpr (with_sketch)
                            sketch_hashes[taken++] = joinKeySketchHash(hash);
                    }
                    else if constexpr (with_sketch)
                    {
                        /// A packed `String` of 16 bytes or more is its SipHash, which needs no other hash.
                        if constexpr (TYPE == Type::key_packed_string || TYPE == Type::two_level_key_packed_string)
                            sketch_hashes[taken++] = joinKeySketchHash(
                                (key.items[1] & PackedStringJoinKey::hashed_flag) ? key.items[0] : static_cast<UInt64>(map.hash(key)));
                        else if constexpr (std::unsigned_integral<std::decay_t<decltype(key)>>)
                            sketch_hashes[taken++] = joinKeySketchHash(key);
                        else
                            sketch_hashes[taken++] = joinKeySketchHash(map.hash(key));
                    }
                }
                if constexpr (with_sketch)
                    for (size_t k = 0; k < taken; ++k)
                        sketch->insert(sketch_hashes[k]);
            }
            if constexpr (with_sketch)
                sketch->markChanged();
        }
    }

    /// Routes the rows of `selector` to slots the way `map` places their keys: by `map_hashes` when `with_hashes`, else by
    /// `map.hash` and `getBucketOfKey`. If `bucket_rows` is set, adds the routed row count of each bucket to it.
    template <bool with_hashes, typename Map, typename KeyGetter>
    VectorWithMemoryTracking<ScatteredBlock::Selector> scatterBySlot(
        [[maybe_unused]] const Map & map,
        [[maybe_unused]] KeyGetter & key_getter,
        const ScatteredBlock::Selector & selector,
        [[maybe_unused]] const UInt64 * map_hashes,
        UInt32 * bucket_rows) const
    {
        if constexpr (!with_hashes && requires { KeyGetter::has_pre_computed_hashes; })
            static_assert(!KeyGetter::has_pre_computed_hashes, "Bucket routing assumes the map computes the hash it places by");

        /// Nothing here outlives the call: the key holders are read for their hash, never persisted.
        [[maybe_unused]] Arena scratch_pool;

        const size_t num_rows = selector.size();
        const size_t num_slots = slots.size();

        PaddedPODArray<UInt32> row_to_slot(num_rows);
        VectorWithMemoryTracking<size_t> counts(num_slots, 0);
        for (size_t i = 0; i < num_rows; ++i)
        {
            const size_t row = selector[i];
            size_t bucket = 0;
            if constexpr (with_hashes)
                bucket = Map::getBucketFromHash(map_hashes[row]);
            else
            {
                auto key_holder = key_getter.getKeyHolder(row, scratch_pool);
                const auto & key = keyHolderGetKey(key_holder);
                bucket = getBucketOfKey<Map>(key, map.hash(key));
            }
            if (bucket_rows)
                ++bucket_rows[bucket];

            /// The slot count is a power of two, so this is `bucket % num_slots`.
            const auto slot = static_cast<UInt32>(bucket & (num_slots - 1));
            row_to_slot[i] = slot;
            ++counts[slot];
        }

        VectorWithMemoryTracking<ScatteredBlock::Selector::IndexesPtr> indexes;
        indexes.reserve(num_slots);
        VectorWithMemoryTracking<UInt64 *> next(num_slots, nullptr);
        for (size_t slot = 0; slot < num_slots; ++slot)
        {
            auto column = ScatteredBlock::Selector::Indexes::create();
            column->getData().resize(counts[slot]);
            next[slot] = column->getData().data();
            indexes.push_back(std::move(column));
        }

        for (size_t i = 0; i < num_rows; ++i)
            *next[row_to_slot[i]]++ = selector[i];

        VectorWithMemoryTracking<ScatteredBlock::Selector> result;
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
    /// The arena chunks double from `initial_arena_chunk_bytes` up to `arena_chunk_bytes`, a power of two so that the doubling
    /// stops at it, as `arenaGrowthBound` assumes. An arena frees its chunks by recursion, and an unchecked round can grow it far
    /// past the budget, so `arena_chunk_bytes` is at least `min_arena_chunk_bytes`.
    static constexpr size_t initial_arena_chunk_bytes = 4096;
    static constexpr size_t min_arena_chunk_bytes = 64 * 1024;
    static constexpr size_t max_arena_chunk_bytes = 4 * 1024 * 1024;
    size_t arena_chunk_bytes = 0;
    BuildSlots slots;
    /// Whether the current round leaves the buckets unsized, see `leaveRoundUnsized`, and whether it refuses their growth, see
    /// `setRoundSize`. Set while no insert runs.
    bool round_unsized = false;
    bool round_refuses_growth = false;
    /// When the buckets of the maps switch to the Robin Hood mode.
    RobinHoodMode robin_hood_buckets = RobinHoodMode::Never;
    std::atomic<size_t> num_keys = 0;
};

}
