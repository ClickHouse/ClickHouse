#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/BuildSlots.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KeyGetter.h>
#include <Interpreters/HashJoin/PackedIntegerJoinKeys.h>
#include <Interpreters/JoinUtils.h>
#include <Columns/IColumn.h>
#include <Common/Arena.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/VectorWithMemoryTracking.h>

#include <absl/functional/function_ref.h>

#include <any>
#include <array>
#include <functional>
#include <optional>
#include <span>
#include <unordered_set>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

class JoinKeySketch;

/// Prefetching doesn't make sense for small hash tables, because they fit in caches entirely.
/// Returns the threshold (in bytes) above which prefetching is enabled in JOIN.
size_t getMinBytesForPrefetchInJoin();

/// Whether the inserts copy each new key into the arena: the unpacked `String` and `FixedString` keys, and the keys of the
/// `LowCardinality` maps.
constexpr bool copiesKeysToArena(HashJoin::Type type)
{
    using enum HashJoin::Type;
    switch (type)
    {
        case key_string:
        case key_fixed_string:
        case two_level_key_string:
        case two_level_key_fixed_string:
        case low_cardinality_key_string:
        case low_cardinality_key_fixed_string: return true;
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
KeyGetter createJoinKeyGetter(
    const ColumnRawPtrs & key_columns, const Sizes & key_sizes, JoinKeyRange key_range = {}, ColumnsHashing::RowRange rows = {})
{
    auto make = [&](const ColumnRawPtrs & columns, const Sizes & sizes)
    {
        if constexpr (std::is_constructible_v<KeyGetter, const ColumnRawPtrs &, const Sizes &, std::nullptr_t, ColumnsHashing::RowRange>)
            return KeyGetter(columns, sizes, nullptr, rows);
        else
            return KeyGetter(columns, sizes, nullptr);
    };
    KeyGetter getter = [&]()
    {
        if constexpr (is_asof_join)
        {
            auto key_column_copy = key_columns;
            auto key_size_copy = key_sizes;
            key_column_copy.pop_back();
            key_size_copy.pop_back();
            return make(key_column_copy, key_size_copy);
        }
        else
            return make(key_columns, key_sizes);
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

ColumnsHashing::RowRange joinKeyRows(
    std::optional<NullMapView> null_map,
    const JoinCommon::JoinMask & join_mask,
    const ScatteredBlock::Selector & selector,
    bool count_asked_rows);

}

/// Software prefetch calls `getKeyHolder` for skipped rows too, so only an unprefetched loop asks about few rows.
template <typename KeyGetter>
ColumnsHashing::RowRange joinKeyRows(
    std::optional<NullMapView> null_map,
    const JoinCommon::JoinMask & join_mask,
    const ScatteredBlock::Selector & selector,
    bool prefetches)
{
    if constexpr (!detail::PacksKeysIntoBlob<KeyGetter>)
        return {};
    else
        return detail::joinKeyRows(null_map, join_mask, selector, KeyGetter::packs_in_chunks && !prefetches);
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
        HashTableGrowthBudget * growth_budget_);

    /// The key type of the maps. Only `usePackedIntegerKeys` and `tryConvertToFixedHashMap` change it.
    Type type() const { return key_type; }

    /// The key range of a direct-addressed map. Only `tryConvertToFixedHashMap` sets it.
    const JoinKeyRange & keyRange() const { return key_range; }

    /// The sizes of the key columns, the `ASOF` column last. For a table of packed integer keys, the size of the packed column.
    const Sizes & keySizes() const { return key_sizes; }

    /// Replaces the map of an empty table with a `key64` one, whose keys are the key columns packed by `packing`. From then on
    /// the key columns of an insert or a lookup are the one column that `packing` makes of them.
    void usePackedIntegerKeys(PackedIntegerJoinKeys packing);
    const std::optional<PackedIntegerJoinKeys> & packedIntegerKeys() const { return packed_integer_keys; }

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

    /// The rows of a stored block to insert.
    struct InsertRows
    {
        const ColumnRawPtrs & key_columns;
        const ScatteredBlock::Selector & selector;
        UInt32 stored_block_no;
        std::optional<NullMapView> null_map;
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
    /// build stream `stream`, which no other call uses at the same time. Calls `add_bytes(bytes, true)` under the lock with
    /// the growth of the slot's buffers, and `add_bytes(bytes, false)` after the insert with the growth of the arena. Before it
    /// inserts rows that can allocate in the arena, it calls `reserve_arena(bytes)` with what the arena can have grown by during
    /// this insert once they are in, estimated from the average key bytes per row of the block. If that returns false, it tries
    /// fewer rows. A failed one-row reservation or a slot with refused bucket growth sets `BuildResult::capacity_limit_reached`.
    /// Defined in `InsertKeys.h` and instantiated in `InsertKeysMaps*.cpp`, one file per map.
    template <typename Maps>
    BuildResult insert(
        const InsertSettings & settings,
        const InsertRows & rows,
        size_t stream,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        absl::FunctionRef<bool(size_t)> reserve_arena);

    /// The buckets of the next round get at least `cells` cells each, see `BuildSlots::setRoundBucketSize`, in the Robin Hood mode if
    /// `robin_hood` or `robinHoodBucket`. Unless `may_grow`, the inserts of the round never grow a bucket. Call it while no insert runs.
    void setRoundBucketSize(size_t cells, bool robin_hood, bool may_grow)
    {
        slots.setRoundBucketSize(cells, roundMaxFillPercent(cells, robin_hood), robin_hood, may_grow);
        round_sized = true;
        round_refuses_growth = !may_grow;
    }

    /// The inserts of the next round do not size the buckets: they grow as the keys come, up to `max_cells` cells if it is set,
    /// see `JoinGrowthStop`.
    void leaveRoundUnsized(size_t max_cells = 0)
    {
        slots.allowGrowth(max_cells, max_cells ? roundMaxFillPercent(max_cells, /*robin_hood=*/false) : 0);
        round_sized = false;
        round_refuses_growth = false;
    }

    /// Whether a round puts a bucket of `cells` cells in the Robin Hood mode for its size alone, see `enable_robin_hood_hash_for_joins`.
    bool robinHoodBucket(size_t cells) const
    {
        return robin_hood_buckets == RobinHoodMode::Always && cells >= HashJoin::JoinTwoLevelHashTableGrower::robin_hood_min_buffer_size;
    }

    /// Whether a round may size the buckets in the Robin Hood mode to fit in the spill budget or in the memory that the query
    /// has left, see `enable_robin_hood_hash_under_memory_pressure`.
    bool robinHoodOnMemoryPressure() const { return robin_hood_buckets == RobinHoodMode::OnMemoryPressure; }

    /// The fill above which an insert of a round grows a bucket of `cells` cells, in the Robin Hood mode if `robin_hood`.
    size_t roundMaxFillPercent(size_t cells, bool robin_hood) const
    {
        return robin_hood || robinHoodBucket(cells) ? HashJoin::JoinTwoLevelHashTableGrower::robin_hood_max_fill_percent
                                                    : round_max_fill_percent;
    }

    /// The buckets that a round sizes, 0 for a map that has all its cells from the start.
    size_t roundBuckets() const;

    /// Estimates routing and selector bytes for `rows` selected rows, plus prepared keys and skip masks for `block_rows` source rows.
    /// Returns zero without scatter. Excludes packed `keysN` arrays and temporary buffers used to hash composite keys.
    size_t scatterBytes(size_t rows, size_t block_rows) const;

    /// The cells that a bucket grows to while `keys` keys come, from the reserve at its first insert, see
    /// `BuildSlots::reserveOnFirstInsert`. 0 if it ends in the Robin Hood mode.
    size_t grownBucketCells(size_t keys) const;

    /// At most the cells of a bucket before its last growth on the way to `cells`, where it stops, see
    /// `JoinHashTableGrower::increaseSize`. 0 if it has `cells` already.
    size_t bucketCellsBeforeGrowingTo(size_t cells) const;

    /// Adds to `sketch` the keys of the rows that `insert` takes, skipping those with a `NULL` key or filtered out by the
    /// `ON` mask. The sketch belongs to the caller's build stream.
    void sketchKeys(const InsertRows & rows, JoinKeySketch & sketch) const;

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

    /// Computes bucket cell ranges and prefix sums, direct-addressed min/max bounds, and AMAC support. Call after the last `insert`.
    void freezeForProbing();
    /// Computes the bucket prefixes of a two-level map, which number its cells for a lookup of the probe, without the rest of
    /// `freezeForProbing`. Call it after a round, while no insert runs.
    void computeBucketPrefixes();

    bool shouldUseAmacLookup(HashJoinAmacMode mode) const
    {
        if (mode == HashJoinAmacMode::OFF)
            return false;
        if (mode == HashJoinAmacMode::ON)
            return amac_support != AmacSupport::Unsupported;
        return amac_support == AmacSupport::LargeTable;
    }

    bool hasRobinHoodBuckets() const { return has_robin_hood_buckets; }
    /// Whether each bucket is in the Robin Hood mode, indexed by the bucket number.
    const bool * bucketIsRobinHood() const { return bucket_is_robin_hood.data(); }

    size_t bufferBytes() const;
    size_t bufferSizeInCells() const;
    size_t cellSize() const;
    /// Size in bytes of the stored key type. Maps that store a `std::string_view` report the size of the view.
    size_t mapKeySize() const;

    /// Replaces the map of a `key32` or `key64` table with a direct-addressed one if its keys span a small enough range. That
    /// map reads keys relative to the key range. Sets the key type and the key range of the table, and returns whether it did.
    bool tryConvertToFixedHashMap(bool is_signed);

    /// For a single-level direct-addressed map, returns a function that tells which values of a column are keys of the map, for a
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

    static constexpr bool isPackedStringType(Type type)
    {
        return type == Type::key_packed_string || type == Type::two_level_key_packed_string;
    }

    /// Throws `LOGICAL_ERROR` for a direct-addressed map, which has no bucket tables.
    /// Call after the last `insert` and keep the table unchanged while walking the ranges.
    /// Splits concatenated buckets into ranges of about `keys_per_range` keys, assuming even occupancy within each bucket.
    /// Each bucket reserves its first offset for the zero-key cell, even when the key is absent.
    VectorWithMemoryTracking<std::pair<size_t, size_t>> getCellRanges(size_t keys_per_range) const;

    struct KeyHashesWritten
    {
        size_t count;
        /// Offset of the first key that did not fit, or `end` when all keys fit.
        size_t resume_offset;
    };

    /// A direct-addressed map finds a key by its value: it checks the key range and at most one cell, without hashing the key.
    static constexpr bool isDirectAddressed(Type type)
    {
        using enum HashJoin::Type;
        return type == key8 || type == key16 || type == two_level_key8 || type == two_level_key16 || type == range8_key32
            || type == range16_key32 || type == range17_key32 || type == range18_key32 || type == range8_key64 || type == range16_key64
            || type == range17_key64 || type == range18_key64;
    }

    /// False for the maps that `writeRuntimeBloomFilterHashes` cannot walk: a direct-addressed map, which has no bucket tables,
    /// and a hash-only map, which does not store the original keys.
    static constexpr bool canWriteRuntimeBloomFilterHashes(Type type)
    {
        return !isDirectAddressed(type) && type != Type::hashed && type != Type::two_level_hashed;
    }

    /// Writes runtime Bloom filter hashes of `ON` column `key_position` for occupied cells in `[begin, end)`.
    /// The range uses the bucket offsets defined by `getCellRanges`.
    /// Requires `canWriteRuntimeBloomFilterHashes(type())`, and throws `LOGICAL_ERROR` otherwise.
    KeyHashesWritten writeRuntimeBloomFilterHashes(size_t begin, size_t end, size_t key_position, std::span<UInt64> hashes) const;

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

    /// Does `insert` for the key type `TYPE`, which must be `type()`. Keys and row lists go to `arena`.
    template <Type TYPE, typename Maps>
    BuildResult insertTyped(
        const InsertSettings & settings,
        const InsertRows & rows,
        Arena & arena,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        absl::FunctionRef<bool(size_t)> reserve_arena);

    /// Bounds arena growth after `setArenaChunkBytes`. Include alignment padding in `bytes` and in the size of each allocation.
    /// The bound assumes every allocation since setup fits in 1/32 of the smallest chunk. Larger ones can leave longer unused tails.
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

    /// The rest of `insertTyped`, with the key getter it picked for the block.
    template <Type TYPE, typename Maps, typename Map, typename KeyGetter>
    BuildResult insertWithGetter(
        const InsertSettings & settings,
        const InsertRows & rows,
        Arena & arena,
        absl::FunctionRef<void(size_t, bool)> add_bytes,
        absl::FunctionRef<bool(size_t)> reserve_arena,
        Map & map,
        std::span<const ScatteredBlock::Selector> per_slot,
        const PaddedPODArray<UInt128> & prebuilt_keys,
        const UInt32 * bucket_rows,
        KeyGetter & key_getter);

    /// Routes each row the way `map` places its key: by `map.hash` and `getBucketOfKey`. If `bucket_rows` is set, adds the
    /// routed row count of each bucket to it.
    template <Type TYPE, bool is_asof_join, typename Map>
    std::vector<ScatteredBlock::Selector> scatterBySlot(
        const Map & map, const InsertRows & rows, PaddedPODArray<UInt128> & prebuilt_keys, UInt32 * bucket_rows) const
    {
        using KeyGetter = KeyGetterForType<TYPE, Map>::Type;

        if constexpr (requires { KeyGetter::has_pre_computed_hashes; })
            static_assert(!KeyGetter::has_pre_computed_hashes, "Bucket routing assumes the map computes the hash it places by");

        const auto & key_columns = rows.key_columns;
        const auto & selector = rows.selector;

        /// The scatter hashes every row in `selector`, including rows that the slot inserts skip.
        KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(
            key_columns, key_sizes, {}, joinKeyRows<KeyGetter>(std::nullopt, JoinCommon::JoinMask(true, selector.size()), selector, false));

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
            if (bucket_rows)
                ++bucket_rows[bucket];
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
    KeyHashesWritten writeRuntimeBloomFilterHashesTyped(
        const Maps & typed_maps, size_t begin, size_t end, size_t key_position, std::span<UInt64> hashes) const;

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

    template <Type TYPE, typename Maps>
    void sketchKeysTyped(const InsertRows & rows, JoinKeySketch & sketch) const;

    Type key_type;
    JoinKeyRange key_range;
    Sizes key_sizes;
    std::optional<PackedIntegerJoinKeys> packed_integer_keys;
    HashTableGrowthBudget * growth_budget;
    HashJoin::MapsVariant maps;
    /// One arena per build stream, for the strings of string keys and the nodes of the row ref lists. `Arena` is unsynchronized,
    /// and calls of one stream never overlap. Neither kind of allocation needs contiguity or rollback, so a key and its list can
    /// be in different arenas. The arenas are behind pointers so that `releaseArenas` can move them out and free them alone.
    std::vector<std::unique_ptr<Arena>> arenas;
    /// After `setArenaChunkBytes`, the arena chunks double from `initial_arena_chunk_bytes` up to `arena_chunk_bytes`, a power
    /// of two so that the doubling stops at it, as `arenaGrowthBound` assumes. An arena frees its chunks by recursion, and an
    /// unchecked round can grow it far past the budget, so `arena_chunk_bytes` is at least `min_arena_chunk_bytes`. Until
    /// then it is zero, and the arenas grow as a default `Arena` does. Only a round that checks a limited spill budget relies
    /// on `arenaGrowthBound`, and `HashJoin::setSpillBudget` sets the size for such a budget.
    static constexpr size_t initial_arena_chunk_bytes = 4096;
    static constexpr size_t min_arena_chunk_bytes = 64 * 1024;
    static constexpr size_t max_arena_chunk_bytes = 4 * 1024 * 1024;
    size_t arena_chunk_bytes = 0;
    BuildSlots slots;
    /// A bucket that a round sized grows only once it is filled above this, unless it is in the Robin Hood mode.
    static constexpr size_t round_max_fill_percent = 75;
    /// Set by `setRoundBucketSize` and `leaveRoundUnsized` while no insert runs.
    bool round_sized = false;
    bool round_refuses_growth = false;
    /// When the buckets of the maps switch to the Robin Hood mode.
    RobinHoodMode robin_hood_buckets = RobinHoodMode::Never;
    std::atomic<size_t> num_keys = 0;
    enum class AmacSupport : uint8_t
    {
        Unsupported,
        SmallTable,
        LargeTable,
    };
    AmacSupport amac_support = AmacSupport::Unsupported;
    bool has_robin_hood_buckets = false;
    std::array<bool, NUM_HASH_TABLE_BUCKETS> bucket_is_robin_hood{};
};

}
