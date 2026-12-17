#pragma once

#include <Columns/IColumn.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Interpreters/KeysNullMap.h>
#include <Common/HashTable/Prefetching.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <cstring>
#include <limits>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace ColumnsHashing
{

struct HashMethodContextSettings
{
    size_t max_threads{};

    /// Whether software prefetching of hash-table buckets is enabled for this run.
    /// Controls the precomputed-hash prefetch path in `HashMethodSerialized<prealloc=true>`
    /// (mirrors `enable_software_prefetch_in_aggregation`).
    bool enable_prefetch = true;
    /// Threshold on the hash table's buffer size below which prefetching is skipped
    /// because the table fits into caches. Zero disables the threshold.
    size_t min_bytes_for_prefetch = 0;
    /// Whether the aggregation is a lone `count()` with its counter kept in the hash-table mapped
    /// slot instead of a state. Caches that copy a mapped value are invalid in that mode.
    bool simple_count = false;
};

/// Generic context for HashMethod. Context is shared between multiple threads, all methods must be thread-safe.
/// Is used for caching.
class HashMethodContext
{
public:
    virtual ~HashMethodContext() = default;

    using Settings = HashMethodContextSettings;
};

using HashMethodContextPtr = std::shared_ptr<HashMethodContext>;

struct LastElementCacheStats
{
    UInt64 hits = 0;
    UInt64 misses = 0;

    void update(size_t num_tries, size_t num_misses)
    {
        chassert(num_misses <= num_tries);
        hits += num_tries - num_misses;
        misses += num_misses;
    }
};

/// The rows of the block a hashing state will be asked about. A `SubRangeState` skips whole-column
/// precomputation outside them, so a caller building one state per sub-range of a block does not pay
/// whole-block work per sub-range; a state that hashes rows ahead of the asked ones stops at `end`;
/// other states ignore it. `end` defaults to the whole block.
struct RowRange
{
    size_t begin = 0;
    size_t end = std::numeric_limits<size_t>::max();
    /// Some rows of the range are never asked about (e.g. the rows with a NULL key), so no state hashes rows ahead of the asked ones.
    bool skips_rows = false;
    /// Fewer than one row in `max_rows_per_asked_row` of the range is asked about, so a state that packs its keys in chunks, or
    /// its sparse state, packs the asked rows one by one.
    bool asks_few_rows = false;
};

/// The state type to build over a sub-range of a block. It differs from `State` only where `State` does
/// whole-block work in its constructor, so whole-block callers keep a key path that never checks a range.
template <typename State>
struct SubRangeStateOf
{
    using Type = State;
};

template <typename State>
using SubRangeState = typename SubRangeStateOf<State>::Type;

/// A `SubRangeState` packs the keys of its sub-range into an array ahead of the lookups only when the sub-range holds
/// at least this many rows. It packs the rows of a shorter one one by one: the array would cost more to allocate and
/// fill than the rows it saves packing.
constexpr size_t min_rows_to_batch_pack_sub_range = 256;

/// The bytes of keys that a state packs or serializes ahead of its lookups at a time, so that they are still in the
/// cache when they are read.
inline size_t maxBytesInKeyChunk()
{
    return std::clamp<size_t>(getL2CacheSize() / 8, 64 * 1024, 1024 * 1024);
}

/// The state type for a caller that asks about few of the rows of its block.
template <typename State>
struct SparseStateOf
{
    using Type = State;
};

template <typename State>
using SparseState = typename SparseStateOf<State>::Type;

/// The state type that packs the keys of its block one cache-sized chunk at a time, for a state that packs the whole
/// block at once. `key_bytes` is the size of a packed key.
template <typename State>
struct ChunkedStateOf
{
    using Type = State;
    static constexpr size_t key_bytes = 0;
};

template <typename State>
using ChunkedState = typename ChunkedStateOf<State>::Type;

/// Whether the keys of `rows` rows that a `State` would pack at once take more than half the L2, so that its
/// `ChunkedState` packs them.
template <typename State>
bool keysOutgrowCache(size_t rows)
{
    return rows * ChunkedStateOf<State>::key_bytes > getL2CacheSize() / 2;
}

/// A caller that asks about fewer than one row in this many of its block gets the asked rows packed one by one: a
/// `SparseState`, or `RowRange::asks_few_rows`. Chosen from 2, 3, 4, 6 and 8 by the worst ratio of times to master
/// over `IN` probes and set builds with 40% to 99% NULL keys (2: 1.07, 3: 1.09, 4: 1.03, 6: 1.00, 8: 1.02).
constexpr size_t max_rows_per_asked_row = 6;

inline bool asksAboutFewRows(size_t asked_rows, size_t rows)
{
    return asked_rows < rows / max_rows_per_asked_row;
}

/// Calls `run.template operator()<S>(asks_few_rows)` with the state type `S` for a caller that asks about the `rows` of
/// its block, or, if it skips rows, about the `count_asked_rows()` of them. `asks_few_rows` is whether that is fewer than
/// one row in `max_rows_per_asked_row`, for `RowRange::asks_few_rows`. `S` is `SparseState<State>` for few rows, else
/// `ChunkedState<State>` when the keys outgrow the cache, else `State`. The rows are counted only for those two.
template <typename State, typename CountAskedRows, typename Run>
ALWAYS_INLINE void withStateForAskedRows(size_t rows, bool skips_rows, CountAskedRows && count_asked_rows, Run && run)
{
    constexpr bool has_sparse_state = !std::is_same_v<SparseState<State>, State>;
    constexpr bool has_chunked_state = !std::is_same_v<ChunkedState<State>, State>;
    static_assert(!(has_sparse_state && has_chunked_state));
    if constexpr (has_sparse_state)
    {
        if (skips_rows && asksAboutFewRows(count_asked_rows(), rows))
        {
            run.template operator()<SparseState<State>>(true);
            return;
        }
    }
    if constexpr (has_chunked_state)
    {
        if (keysOutgrowCache<State>(rows))
        {
            run.template operator()<ChunkedState<State>>(skips_rows && asksAboutFewRows(count_asked_rows(), rows));
            return;
        }
    }
    run.template operator()<State>(false);
}

namespace columns_hashing_impl
{

struct LastElementCacheBase
{
    bool empty = true;
    bool found = false;
    UInt64 misses = 0;

    void onNewValue(bool is_found)
    {
        empty = false;
        found = is_found;
        ++misses;
    }

    [[nodiscard]] bool hasOnlyOneValue() const { return found && misses == 1; }
};

template <typename Value, bool nullable> struct LastElementCache;

template <typename Value>
struct LastElementCache<Value, true> : public LastElementCacheBase
{
    Value value{};
    bool is_null = false;

    template <typename Key>
    [[nodiscard]] bool check(const Key & key) const { return !is_null && value.first == key; }

    [[nodiscard]] bool check(const Value & rhs) const { return !is_null && value == rhs; }
};

template <typename Value>
struct LastElementCache<Value, false> : public LastElementCacheBase
{
    Value value{};

    template <typename Key>
    [[nodiscard]] bool check(const Key & key) const { return value.first == key; }

    [[nodiscard]] bool check(const Value & rhs) const { return value == rhs; }
};

template <typename Mapped, typename Value>
class EmplaceResultImpl
{
    using Key = std::decay_t<decltype(std::declval<Value>().first)>;

    Mapped & value;
    Mapped & cached_value;
    bool inserted;
    Key key;

public:
    EmplaceResultImpl(Mapped & value_, Mapped & cached_value_, bool inserted_, Key key_ = {})
        : value(value_)
        , cached_value(cached_value_)
        , inserted(inserted_)
        , key(std::move(key_))
    {
    }

    [[nodiscard]] bool isInserted() const { return inserted; }
    [[nodiscard]] auto & getMapped() const { return value; }
    [[nodiscard]] const Key & getKey() const { return key; }

    void setMapped(const Mapped & mapped)
    {
        cached_value = mapped;
        value = mapped;
    }
};

template <typename Value>
class EmplaceResultImpl<void, Value>
{
    /// A set cell's value is the key itself.
    using Key = std::decay_t<Value>;

    bool inserted;
    Key key;

public:
    explicit EmplaceResultImpl(bool inserted_, Key key_ = {}) : inserted(inserted_), key(std::move(key_)) {}
    [[nodiscard]] bool isInserted() const { return inserted; }
    [[nodiscard]] const Key & getKey() const { return key; }
};

/// FindResult optionally may contain pointer to value and offset in hashtable buffer.
/// Only bool found is required.
/// So we will have 4 different specializations for FindResultImpl
class FindResultImplBase
{
    bool found;

public:
    explicit FindResultImplBase(bool found_) : found(found_) {}
    [[nodiscard]] bool isFound() const { return found; }
};

template <bool need_offset = false>
class FindResultImplOffsetBase
{
public:
    constexpr static bool has_offset = need_offset;
    explicit FindResultImplOffsetBase(size_t /* off */) {}
};

template <>
class FindResultImplOffsetBase<true>
{
    size_t offset;
public:
    constexpr static bool has_offset = true;

    explicit FindResultImplOffsetBase(size_t off) : offset(off) {}
    [[nodiscard]] ALWAYS_INLINE size_t getOffset() const { return offset; }
};

template <typename Mapped, bool need_offset = false>
class FindResultImpl : public FindResultImplBase, public FindResultImplOffsetBase<need_offset>
{
    Mapped * value;

public:
    FindResultImpl()
        : FindResultImplBase(false), FindResultImplOffsetBase<need_offset>(0) // NOLINT(clang-analyzer-optin.cplusplus.UninitializedObject)  intentionally allow uninitialized value here
    {}

    FindResultImpl(Mapped * value_, bool found_, size_t off)
        : FindResultImplBase(found_), FindResultImplOffsetBase<need_offset>(off), value(value_) {}
    [[nodiscard]] Mapped & getMapped() const { return *value; }  /// NOLINT(clang-analyzer-core.uninitialized.UndefReturn)
};

template <bool need_offset>
class FindResultImpl<void, need_offset> : public FindResultImplBase, public FindResultImplOffsetBase<need_offset>
{
public:
    FindResultImpl() : FindResultImplBase(false), FindResultImplOffsetBase<need_offset>(0) {}

    FindResultImpl(bool found_, size_t off) : FindResultImplBase(found_), FindResultImplOffsetBase<need_offset>(off) {}
};

template <typename Derived, typename Value, typename Mapped, bool consecutive_keys_optimization, bool need_offset = false, bool nullable = false>
class HashMethodBase
{
public:
    using EmplaceResult = EmplaceResultImpl<Mapped, Value>;
    using FindResult = FindResultImpl<Mapped, need_offset>;
    static constexpr bool has_mapped = !std::is_same_v<Mapped, void>;
    using Cache = LastElementCache<Value, nullable>;
    static constexpr bool has_range_check = false;
    static constexpr bool has_pre_computed_hashes = false;

    static HashMethodContextPtr createContext(const HashMethodContextSettings &) { return nullptr; }

    /// Whether borrowed key bytes survive later `getKeyHolder` calls and key discards within this block.
    /// Methods that reuse serialization scratch or roll back key allocations override this contract.
    [[nodiscard]] bool keyViewsAreBlockStable() const { return true; }

    template <typename Data>
    ALWAYS_INLINE EmplaceResult emplaceKey(Data & data, size_t row, Arena & pool)
    {
        if constexpr (nullable)
        {
            /// Per-block fast path: if a one-time scan of the null map at construction proved that the block
            /// contains no nulls, the compiler can fold this branch away entirely. Otherwise we
            /// load the cached `null_map_data` directly, avoiding the virtual `IColumn::getBool`.
            if (!block_has_no_nulls && null_map_data[row]) [[unlikely]]
            {
                if constexpr (consecutive_keys_optimization)
                    cacheNullKey();

                bool has_null_key = data.hasNullKeyData();
                data.hasNullKeyData() = true;

                if constexpr (has_mapped)
                    return EmplaceResult(data.getNullKeyData(), data.getNullKeyData(), !has_null_key);
                else
                    return EmplaceResult(!has_null_key);
            }
        }

        auto & derived = static_cast<Derived &>(*this);
        auto key_holder = derived.getKeyHolder(row, pool);
        if constexpr (Derived::has_pre_computed_hashes)
        {
            /// Single gate in the hot path: `precomputed_hashes_initialized` is set to `true`
            /// after the first call (regardless of whether hashes were actually computed), so
            /// subsequent rows only do the one `can_precompute_hashes` check below.
            if (!derived.precomputed_hashes_initialized) [[unlikely]]
                derived.initPrecomputedHashes(data, row);

            if (derived.can_precompute_hashes)
            {
                if (row == derived.calibration_row)
                    derived.prefetch_look_ahead = derived.prefetching->calcPrefetchLookAhead();
                derived.prefetchByPrecomputedHash(data, row + derived.prefetch_look_ahead);
                return emplaceImpl<false>(key_holder, data, derived.getPrecomputedHash(data, row));
            }
        }
        return emplaceImpl<true>(key_holder, data, 0);
    }

    /// Inserts the key of `key_holder`, which the caller built with `getKeyHolder`, for example ahead of
    /// its row to prefetch its cell (see `KeptLookAheadKeys`). It does what this class's `emplaceKey` does
    /// after building the key. The caller guarantees that the state does not override `emplaceKey`, as
    /// `HashMethodSingleLowCardinalityColumn`, `HashMethodSerialized` and `HashMethodHashed` do: this method
    /// would skip the override.
    template <typename Data, typename KeyHolder>
    ALWAYS_INLINE EmplaceResult emplaceKeyHolder(Data & data, KeyHolder & key_holder)
    {
        static_assert(!nullable && !Derived::has_pre_computed_hashes);
        return emplaceImpl<true>(key_holder, data, 0);
    }

    template <typename Data>
    ALWAYS_INLINE FindResult findKey(Data & data, size_t row, Arena & pool)
    {
        if constexpr (nullable)
        {
            /// See note in `emplaceKey` about `block_has_no_nulls` and the cached `null_map_data`.
            if (!block_has_no_nulls && null_map_data[row]) [[unlikely]]
            {
                bool has_null_key = data.hasNullKeyData();

                if constexpr (consecutive_keys_optimization)
                {
                    if (!cache.is_null)
                    {
                        cache.onNewValue(has_null_key);
                        cache.is_null = true;
                    }
                }

                if constexpr (has_mapped)
                    return FindResult(&data.getNullKeyData(), has_null_key, 0);
                else
                    return FindResult(has_null_key, 0);
            }
        }

        auto & derived = static_cast<Derived &>(*this);
        if constexpr (Derived::has_pre_computed_hashes)
        {
            /// See note in `emplaceKey`: single gate via `precomputed_hashes_initialized`.
            if (!derived.precomputed_hashes_initialized) [[unlikely]]
                derived.initPrecomputedHashes(data, row);

            if (derived.can_precompute_hashes)
            {
                if (row == derived.calibration_row)
                    derived.prefetch_look_ahead = derived.prefetching->calcPrefetchLookAhead();
                derived.prefetchByPrecomputedHash(data, row + derived.prefetch_look_ahead);

                if (data.isEmptyCell(derived.getPrecomputedHash(data, row)))
                {
                    if constexpr (has_mapped)
                        return FindResult(nullptr, false, 0);
                    else
                        return FindResult(false, 0);
                }
            }
        }

        if constexpr (Derived::has_range_check)
        {
            auto [key_holder, in_range] = static_cast<const Derived &>(*this).getKeyHolderInRange(row, pool);
            if (!in_range)
            {
                if constexpr (has_mapped)
                    return FindResult(nullptr, false, 0);
                else
                    return FindResult(false, 0);
            }
            return findKeyImpl(keyHolderGetKey(key_holder), data);
        }
        else
        {
            auto key_holder = static_cast<Derived &>(*this).getKeyHolder(row, pool);
            auto result = findKeyImpl(keyHolderGetKey(key_holder), data);
            /// A lookup inserts nothing, so a key that the holder serialized into the arena is released at once.
            keyHolderDiscardKey(key_holder);
            return result;
        }
    }

    /// Like `emplaceKey` for a key in the table; a new key is reported as not found and leaves the state unchanged.
    /// It repeats `emplaceKey` of this class, so it serves only a state without an `emplaceKey` of its own.
    template <typename Data>
    ALWAYS_INLINE FindResult findKnownKey(Data & data, size_t row, Arena & pool)
    {
        static_assert(!FindResult::has_offset && !Derived::has_pre_computed_hashes);
        static_assert(std::is_same_v<
            decltype(&Derived::template emplaceKey<Data>), decltype(&HashMethodBase::template emplaceKey<Data>)>);

        if constexpr (nullable)
        {
            if (!block_has_no_nulls && null_map_data[row]) [[unlikely]]
            {
                if (!data.hasNullKeyData())
                    return notFound();
                if constexpr (consecutive_keys_optimization)
                    cacheNullKey();
                if constexpr (has_mapped)
                    return FindResult(&data.getNullKeyData(), true, 0);
                else
                    return FindResult(true, 0);
            }
        }

        auto key_holder = static_cast<Derived &>(*this).getKeyHolder(row, pool);
        if constexpr (consecutive_keys_optimization)
        {
            if (cache.found && cache.check(keyHolderGetKey(key_holder)))
            {
                keyHolderDiscardKey(key_holder);
                return getCachedFindResult();
            }
        }

        auto it = data.find(keyHolderGetKey(key_holder));
        keyHolderDiscardKey(key_holder);
        if (!it)
            return notFound();
        if constexpr (consecutive_keys_optimization)
            cacheFoundCell(it);
        if constexpr (has_mapped)
            return FindResult(&it->getMapped(), true, 0);
        else
            return FindResult(true, 0);
    }

    template <typename Data>
    ALWAYS_INLINE size_t getHash(const Data & data, size_t row, Arena & pool)
    {
        auto key_holder = static_cast<Derived &>(*this).getKeyHolder(row, pool);
        return data.hash(keyHolderGetKey(key_holder));
    }

    ALWAYS_INLINE void resetCache()
    {
        if constexpr (consecutive_keys_optimization)
        {
            cache.empty = true;
            cache.found = false;
            cache.misses = 0;
            if constexpr (nullable)
                cache.is_null = false;
        }
    }

    [[nodiscard]] ALWAYS_INLINE bool hasOnlyOneValueSinceLastReset() const
    {
        if constexpr (consecutive_keys_optimization)
            return cache.hasOnlyOneValue();
        return false;
    }

    [[nodiscard]] ALWAYS_INLINE UInt64 getCacheMissesSinceLastReset() const
    {
        if constexpr (consecutive_keys_optimization)
            return cache.misses;
        return 0;
    }

    [[nodiscard]] ALWAYS_INLINE bool isNullAt(size_t row) const
    {
        if constexpr (nullable)
        {
            /// Use the cached raw pointer; avoids the virtual `IColumn::getBool` per call.
            return !block_has_no_nulls && null_map_data[row];
        }
        else
        {
            return false;
        }
    }

    /// Whether a row of the block may have the NULL key, which `isNullAt` tells row by row. False means that
    /// no row has it, so a caller can skip the check of every row.
    [[nodiscard]] ALWAYS_INLINE bool mayHaveNullRows() const
    {
        if constexpr (nullable)
            return !block_has_no_nulls;
        else
            return false;
    }

protected:
    Cache cache;
    /// Cached raw pointer to the null map bytes for the current block. Each element is 0/1.
    /// Bypasses the virtual `IColumn` dispatch on the per-row hot path in `emplaceKey` / `findKey`.
    const UInt8 * null_map_data = nullptr;
    /// Per-block flag set by a single scan of the null map at construction time. When true, every row in the
    /// block has a zero null-map byte, so the per-row null check can be statically skipped.
    bool block_has_no_nulls = true;
    bool has_null_data = false;

    /// column argument only for nullable column
    explicit HashMethodBase(const IColumn * column = nullptr)
    {
        if constexpr (consecutive_keys_optimization)
        {
            if constexpr (has_mapped)
            {
                /// Init PairNoInit elements.
                cache.value.second = Mapped();
                cache.value.first = {};
            }
            else
                cache.value = Value();
        }

        if constexpr (nullable)
        {
            /// A column without a null map has no NULLs.
            if (auto null_map_container = checkAndGetColumn<ColumnNullable>(*column).tryGetNullMapData())
            {
                null_map_data = null_map_container->data();
                /// Scan the null map once per block. Any non-zero byte means NULL (some deserializers
                /// keep the stored byte as is), so check that the whole null map is zero. The scan is
                /// vectorized and amortizes well for blocks of the usual aggregation size
                /// (`max_block_size` = 65505). For tiny blocks the cost is dominated by the
                /// function-call overhead, but the per-row payload saves a virtual call and a branch,
                /// so the break-even is small.
                block_has_no_nulls = memoryIsZero(null_map_data, 0, null_map_container->size());
            }
            else
            {
                block_has_no_nulls = true;
            }
        }
    }

    /// Build results from the consecutive-keys cache without touching the hash table.
    /// The caller must ensure the cache holds the result for the sought key: `!cache.empty`
    /// for `getCachedFindResult`, `cache.found` for `getCachedEmplaceResult` (an emplace can
    /// reuse the cache only when the key is known to be in the table already).
    /// Also used by derived methods that can prove key equality with the cached entry without
    /// calculating the key (see the raw-bytes shortcut in `HashMethodHashed`).
    ALWAYS_INLINE EmplaceResult getCachedEmplaceResult()
    {
        static_assert(consecutive_keys_optimization);
        if constexpr (has_mapped)
            return EmplaceResult(cache.value.second, cache.value.second, false);
        else
            return EmplaceResult(false);
    }

    ALWAYS_INLINE FindResult getCachedFindResult()
    {
        static_assert(consecutive_keys_optimization);
        if constexpr (has_mapped)
            return FindResult(&cache.value.second, cache.found, 0);
        else
            return FindResult(cache.found, 0);
    }

    ALWAYS_INLINE void cacheNullKey()
    {
        if (!cache.is_null)
        {
            cache.onNewValue(true);
            cache.is_null = true;
        }
    }

    template <typename LookupResult>
    ALWAYS_INLINE void cacheFoundCell(LookupResult it)
    {
        cache.onNewValue(true);
        if constexpr (nullable)
            cache.is_null = false;
        if constexpr (has_mapped)
        {
            /// The cache stores the internal key type; the parameterless `getKey` may return
            /// a converted external representation (e.g. `std::string_view` for `PackedStringRef`).
            cache.value.first = it->getKey(it->getValue());
            cache.value.second = it->getMapped();
        }
        else
            cache.value = it->getValue();
    }

    static ALWAYS_INLINE FindResult notFound()
    {
        if constexpr (has_mapped)
            return FindResult(nullptr, false, 0);
        else
            return FindResult(false, 0);
    }

    template <bool compute_hash, typename Data, typename KeyHolder>
    ALWAYS_INLINE EmplaceResult emplaceImpl(KeyHolder & key_holder, Data & data, [[maybe_unused]] size_t hash_value)
    {
        if constexpr (consecutive_keys_optimization)
        {
            if (cache.found && cache.check(keyHolderGetKey(key_holder)))
                return getCachedEmplaceResult();
        }

        typename Data::LookupResult it;
        bool inserted = false;
        auto key = keyHolderGetKey(key_holder);

        if constexpr (compute_hash)
            data.emplace(key_holder, it, inserted);
        else
            data.emplace(key_holder, it, inserted, hash_value);

        [[maybe_unused]] Mapped * cached = nullptr;
        if constexpr (has_mapped)
            cached = &it->getMapped();

        if constexpr (has_mapped)
        {
            if (inserted)
            {
                new (&it->getMapped()) Mapped();
            }
        }

        if constexpr (consecutive_keys_optimization)
        {
            cacheFoundCell(it);
            if constexpr (has_mapped)
                cached = &cache.value.second;
        }

        if constexpr (has_mapped)
            return EmplaceResult(it->getMapped(), *cached, inserted, std::move(key));
        else
            return EmplaceResult(inserted, std::move(key));
    }

    template <typename Data, typename Key>
    ALWAYS_INLINE FindResult findKeyImpl(Key key, Data & data)
    {
        if constexpr (consecutive_keys_optimization)
        {
            /// It's possible to support such combination, but code will became more complex.
            /// Now there's not place where we need this options enabled together
            static_assert(!FindResult::has_offset, "`consecutive_keys_optimization` and `has_offset` are conflicting options");
            if (likely(!cache.empty) && cache.check(key))
                return getCachedFindResult();
        }

        auto it = data.find(key);

        if constexpr (consecutive_keys_optimization)
        {
            cache.onNewValue(it != nullptr);

            if constexpr (nullable)
                cache.is_null = false;

            if constexpr (has_mapped)
            {
                cache.value.first = key;
                if (it)
                    cache.value.second = it->getMapped();
            }
            else
            {
                cache.value = key;
            }
        }

        size_t offset = 0;
        if constexpr (FindResult::has_offset)
            offset = it ? data.offsetInternal(it) : 0;

        if constexpr (has_mapped)
            return FindResult(it ? &it->getMapped() : nullptr, it != nullptr, offset);
        else
            return FindResult(it != nullptr, offset);
    }
};

template <typename T>
struct MappedCache : public PaddedPODArray<T> {};

template <>
struct MappedCache<void> {};


/// This class is designed to provide the functionality that is required for
/// supporting nullable keys in HashMethodKeysFixed. If there are
/// no nullable keys, this class is merely implemented as an empty shell.
template <typename Key, bool has_nullable_keys>
class BaseStateKeysFixed;

/// Case where nullable keys are supported.
template <typename Key>
class BaseStateKeysFixed<Key, true>
{
protected:
    explicit BaseStateKeysFixed(const ColumnRawPtrs & key_columns)
    {
        null_maps.reserve(key_columns.size());
        actual_columns.reserve(key_columns.size());

        for (const auto & col : key_columns)
        {
            if (const auto * nullable_col = checkAndGetColumn<ColumnNullable>(col))
            {
                actual_columns.push_back(&nullable_col->getNestedColumn());
                /// nullptr if the column has no null map, which means it has no NULLs.
                null_maps.push_back(nullable_col->tryGetNullMapColumn());
            }
            else
            {
                actual_columns.push_back(col);
                null_maps.push_back(nullptr);
            }
        }
    }

    /// Return the columns which actually contain the values of the keys.
    /// For a given key column, if it is nullable, we return its nested
    /// column. Otherwise we return the key column itself.
    [[nodiscard]] const ColumnRawPtrs & getActualColumns() const
    {
        return actual_columns;
    }

    [[nodiscard]] const ColumnRawPtrs & getNullMaps() const
    {
        return null_maps;
    }

    /// Create a bitmap that indicates whether, for a particular row,
    /// a key column bears a null value or not.
    [[nodiscard]] KeysNullMap<Key> createBitmap(size_t row) const
    {
        KeysNullMap<Key> bitmap{};

        for (size_t k = 0; k < null_maps.size(); ++k)
        {
            if (null_maps[k] != nullptr)
            {
                const auto & null_map = assert_cast<const ColumnUInt8 &>(*null_maps[k]).getData();
                /// Any nonzero byte of the null map means NULL.
                if (null_map[row] != 0)
                {
                    size_t bucket = k / 8;
                    size_t offset = k % 8;
                    bitmap[bucket] |= UInt8(1) << offset;
                }
            }
        }

        return bitmap;
    }

private:
    ColumnRawPtrs actual_columns;
    ColumnRawPtrs null_maps;
};

/// Case where nullable keys are not supported.
template <typename Key>
class BaseStateKeysFixed<Key, false>
{
protected:
    explicit BaseStateKeysFixed(const ColumnRawPtrs & columns) : actual_columns(columns) {}

    [[nodiscard]] const ColumnRawPtrs & getActualColumns() const { return actual_columns; }

    [[nodiscard]] KeysNullMap<Key> createBitmap(size_t) const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Internal error: calling createBitmap() for non-nullable keys is forbidden");
    }

private:
    ColumnRawPtrs actual_columns;
};

}

}

}
