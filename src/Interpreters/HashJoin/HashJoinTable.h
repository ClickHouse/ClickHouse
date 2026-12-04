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

/// Whether `arrive` can keep `map.hash` per row in `ArrivedRows::hashes`: only for unpacked `String` and `FixedString`
/// keys. Fixed-width keys hash in a few instructions, `LowCardinality` keys use dictionary `saved_hash`, and
/// `PreparedKeyGetter` keys store `ArrivedRows::prebuilt_keys`.
constexpr bool arrivalKeepsMapHash(HashJoin::Type type)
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

    /// The sizes of the key columns, the `ASOF` column last.
    const Sizes & keySizes() const { return key_sizes; }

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
    /// its bucket, and sets `BuildResult::full`. Defined in `InsertKeys.h` and instantiated in `InsertKeysMaps*.cpp`, one file
    /// per map.
    template <typename Maps>
    BuildResult insert(
        const InsertSettings & settings,
        const InsertRows & rows,
        size_t stream,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        const ArrivedRows * arrived);

    /// Each slot reserves its share of `keys_to_reserve` at its first insert.
    void reserve(size_t keys_to_reserve) { slots.setReserve(keys_to_reserve); }

    /// The arrival of a block in a two-phase build: fills `arrived` where the key type keeps prebuilt keys or hashes for a
    /// later `insert` or `hasNewKeys`, if they take at most `max_kept_bytes`. If `sketch` is set, adds to it the keys of the
    /// rows that `insert` takes, skipping those with a `NULL` key or filtered out by the `ON` mask.
    template <typename Maps>
    void arrive(const InsertRows & rows, ArrivedRows & arrived, JoinKeySketch * sketch, size_t max_kept_bytes) const
    {
        dispatchType(
            [&]<Type TYPE>()
            {
                using KeyGetter = typename KeyGetterForType<TYPE, JoinMapOf<TYPE, Maps>>::Type;
                if (sketch)
                    arriveRows<TYPE, Maps, /*with_sketch=*/true>(rows, arrived, sketch, max_kept_bytes);
                else if constexpr (PreparedKeyGetter<KeyGetter> || arrivalKeepsMapHash(TYPE))
                    arriveRows<TYPE, Maps, /*with_sketch=*/false>(rows, arrived, nullptr, max_kept_bytes);
            });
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
        slots.setRoundSize(cells, roundMaxFillPercent(cells), may_grow);
        round_may_grow = may_grow;
        round_unsized = false;
    }

    /// The inserts of the next round do not size the buckets: each gets the smallest reserve of an insert without rounds, and
    /// grows as the keys come.
    void leaveRoundUnsized()
    {
        slots.setReserve(0);
        slots.allowGrowth();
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
    static const UInt64 * bindArrivedRows(const InsertRows & rows, const ArrivedRows & arrived, KeyGetter & key_getter)
    {
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            /// Keys not built ahead are built from the key columns.
            if (!arrived.prebuilt_keys.empty() || rows.key_columns.empty())
            {
                if (arrived.prebuilt_keys.size() != rows.num_rows)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "{} join keys were built ahead for a block of {} rows",
                        arrived.prebuilt_keys.size(),
                        rows.num_rows);
                if (rows.selector.size())
                    key_getter.usePrebuiltKeys(arrived.prebuilt_keys, rows.selector[0]);
            }
        }
        else
        {
            chassert(arrived.prebuilt_keys.empty(), "Join keys were built ahead for a key getter that does not read them");
        }

        if constexpr (arrivalKeepsMapHash(TYPE))
        {
            /// Hashes not kept are computed from the key columns.
            if (arrived.hashes.empty())
                return nullptr;
            if (arrived.hashes.size() != rows.num_rows)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "{} join key hashes were kept for a block of {} rows", arrived.hashes.size(), rows.num_rows);
            return arrived.hashes.data();
        }
        else
        {
            chassert(arrived.hashes.empty(), "Join key hashes were kept for a map that hashes keys itself");
            return nullptr;
        }
    }

    /// Does `insert` for the key type `TYPE`, which must be `type()`. Keys and row lists go to `arena`.
    template <Type TYPE, typename Maps>
    BuildResult insertTyped(
        const InsertSettings & settings,
        const InsertRows & rows,
        Arena & arena,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        const ArrivedRows * arrived);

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
                if ((bucket_rows ? bucket_rows[bucket] : slot_rows) > map.impls[bucket].keysBeforeResize())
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
        return createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes, key_range);
    }

    template <Type TYPE, typename Maps>
    NO_INLINE bool hasNewKeysTyped(const InsertRows & rows, const ArrivedRows & arrived) const
    {
        using HashMap = const JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
        constexpr bool keeps_hash = arrivalKeepsMapHash(TYPE);

        if (!rows.selector.size())
            return false;
        const HashMap & map = typedMap<TYPE, Maps>(*this);
        KeyGetter key_getter = makeKeyGetter<KeyGetter, is_asof_join>(rows);
        IColumn::Filter skip_buffer;
        const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer);
        [[maybe_unused]] const UInt64 * map_hashes = bindArrivedRows<TYPE>(rows, arrived, key_getter);

        /// Routed as the inserts route them, so that each bucket is read under the lock that guards it.
        VectorWithMemoryTracking<ScatteredBlock::Selector> scattered;
        std::span<const ScatteredBlock::Selector> per_slot(&rows.selector, 1);
        if constexpr (HashMap::NUM_BUCKETS > 1)
        {
            if (slots.size() > 1)
            {
                if (map_hashes)
                    scattered = scatterBySlot<keeps_hash>(map, key_getter, rows.selector, skip, map_hashes, /*bucket_rows=*/nullptr);
                else
                    scattered = scatterBySlot<false>(map, key_getter, rows.selector, skip, nullptr, /*bucket_rows=*/nullptr);
                per_slot = scattered;
            }
        }
        else
            chassert(slots.size() == 1);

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
    NO_INLINE void arriveRows(
        [[maybe_unused]] const InsertRows & rows,
        [[maybe_unused]] ArrivedRows & arrived,
        [[maybe_unused]] JoinKeySketch * sketch,
        [[maybe_unused]] size_t max_kept_bytes) const
    {
        using HashMap = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, HashMap>::Type;
        constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
        constexpr bool keeps_hash = arrivalKeepsMapHash(TYPE);

        if constexpr (!prepared && !keeps_hash && !with_sketch)
            return;
        else
        {
            constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;
            const auto & selector = rows.selector;
            const size_t num_rows = selector.size();
            KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);
            if constexpr (prepared)
            {
                /// Only keys smaller than their columns and `max_kept_bytes` are built ahead. Otherwise the block keeps the key columns.
                size_t key_column_bytes = 0;
                for (const auto * column : rows.key_columns)
                    key_column_bytes += column->byteSize();
                const size_t keys_bytes = rows.num_rows * sizeof(UInt128);
                if (keys_bytes < key_column_bytes && keys_bytes <= max_kept_bytes)
                {
                    /// Exactly the checked bytes: a plain `resize` rounds them up to a power of two.
                    arrived.prebuilt_keys.reserve_exact(rows.num_rows);
                    key_getter.buildAllKeys(selector, arrived.prebuilt_keys);
                    /// The round reads only these keys, without the key columns.
                    if (num_rows)
                        key_getter.checkPrebuiltKey(arrived.prebuilt_keys, selector[0]);
                }
            }

            if constexpr (!keeps_hash && !with_sketch)
                return;
            else
            {
                const size_t block_rows = rows.num_rows;
                [[maybe_unused]] UInt64 * map_hashes = nullptr;
                if constexpr (keeps_hash)
                {
                    if (block_rows * sizeof(UInt64) <= max_kept_bytes)
                    {
                        arrived.hashes.reserve_exact(block_rows);
                        arrived.hashes.resize_fill(block_rows, 0);
                        map_hashes = arrived.hashes.data();
                    }
                    else if constexpr (!with_sketch)
                        return;
                }

                if (!num_rows)
                    return;

                [[maybe_unused]] const HashMap & map = typedMap<TYPE, Maps>(*this);
                IColumn::Filter skip_buffer;
                const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer);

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
                                sketch_hashes[taken++] = JoinKeySketchHash::hash(hash);
                        }
                        else if constexpr (with_sketch)
                        {
                            /// A packed `String` of 16 bytes or more is its SipHash, which needs no other hash.
                            if constexpr (TYPE == Type::key_packed_string || TYPE == Type::two_level_key_packed_string)
                                sketch_hashes[taken++] = JoinKeySketchHash::hash(
                                    (key.items[1] & PackedStringJoinKey::hashed_flag) ? key.items[0] : static_cast<UInt64>(map.hash(key)));
                            else if constexpr (std::unsigned_integral<std::decay_t<decltype(key)>>)
                                sketch_hashes[taken++] = JoinKeySketchHash::hash(key);
                            else
                                sketch_hashes[taken++] = JoinKeySketchHash::hash(map.hash(key));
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
    }

    /// Routes the non-skipped rows of `selector` to slots the way `map` places their keys: by `map_hashes` when `with_hashes`,
    /// else by `map.hash` and `getBucketOfKey`. If `bucket_rows` is set, adds the routed row count of each bucket to it.
    template <bool with_hashes, typename Map, typename KeyGetter>
    VectorWithMemoryTracking<ScatteredBlock::Selector> scatterBySlot(
        [[maybe_unused]] const Map & map,
        [[maybe_unused]] KeyGetter & key_getter,
        const ScatteredBlock::Selector & selector,
        const UInt8 * skip,
        [[maybe_unused]] const UInt64 * map_hashes,
        UInt32 * bucket_rows) const
    {
        using NonConstMap = std::remove_const_t<Map>;

        if constexpr (!with_hashes && requires { KeyGetter::has_pre_computed_hashes; })
            static_assert(!KeyGetter::has_pre_computed_hashes, "Bucket routing assumes the map computes the hash it places by");

        /// Nothing here outlives the call: the key holders are read for their hash, never persisted.
        [[maybe_unused]] Arena scratch_pool;

        const size_t num_rows = selector.size();
        const size_t num_slots = slots.size();
        const size_t slot_mask = num_slots - 1;
        const auto skipped_slot = static_cast<UInt32>(num_slots);

        PaddedPODArray<UInt32> row_to_slot(num_rows);
        VectorWithMemoryTracking<size_t> counts(num_slots, 0);
        for (size_t i = 0; i < num_rows; ++i)
        {
            const size_t row = selector[i];
            if (skip && skip[row])
            {
                row_to_slot[i] = skipped_slot;
                continue;
            }

            size_t bucket = 0;
            if constexpr (with_hashes)
                bucket = NonConstMap::getBucketFromHash(map_hashes[row]);
            else
            {
                auto key_holder = key_getter.getKeyHolder(row, scratch_pool);
                const auto & key = keyHolderGetKey(key_holder);
                bucket = getBucketOfKey<NonConstMap>(key, map.hash(key));
            }
            if (bucket_rows)
                ++bucket_rows[bucket];

            /// The slot count is a power of two, so this is `bucket % num_slots`.
            const auto slot = static_cast<UInt32>(bucket & slot_mask);
            row_to_slot[i] = slot;
            ++counts[slot];
        }

        VectorWithMemoryTracking<ScatteredBlock::Selector::IndexesPtr> indexes;
        indexes.reserve(num_slots);
        VectorWithMemoryTracking<UInt64 *> next(num_slots, nullptr);
        for (size_t slot = 0; slot < num_slots; ++slot)
        {
            auto column = ScatteredBlock::Selector::Indexes::create();
            if (counts[slot])
            {
                column->getData().resize(counts[slot]);
                next[slot] = column->getData().data();
            }
            indexes.push_back(std::move(column));
        }

        if (skip)
        {
            for (size_t i = 0; i < num_rows; ++i)
                if (const UInt32 slot = row_to_slot[i]; slot < skipped_slot)
                    *next[slot]++ = selector[i];
        }
        else
        {
            for (size_t i = 0; i < num_rows; ++i)
                *next[row_to_slot[i]]++ = selector[i];
        }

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
