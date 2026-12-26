#pragma once

#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/NullableFixedKey.h>
#include <Common/HashTable/StringHashTable.h>
#include <Common/HashTable/TwoLevelHashTable.h>

#include <base/arithmeticOverflow.h>

#include <boost/noncopyable.hpp>

#include <bit>
#include <cstring>
#include <limits>
#include <utility>
#include <type_traits>


template <typename Narrow, typename TMapped, typename NarrowHash, typename Allocator, size_t bits_for_bucket>
class TwoLevelNullableFixedKeysHashTable;


/// `UInt256HashCRC32` of the 32-byte `nullable_keys256` key (null bitmap in 4 bytes, then the values that are not NULL),
/// computed from the narrow form. So a key takes the same two-level bucket as with `nullable_keys256`, and servers of
/// either method merge each other's two-level blocks.
struct NullableKeys256CompatibleHash
{
    static constexpr bool key_class_aware = true;

    UInt8 key_class = 0;

    void setKeyClass(UInt8 key_class_) { key_class = key_class_; }

    size_t ALWAYS_INLINE operator()(const UInt128 & narrow) const { return hashOf(narrow, key_class); }

    static size_t ALWAYS_INLINE hashOf(const UInt128 & narrow, UInt8 has_null)
    {
        UInt64 lo = 0;
        UInt64 hi = 0;
        memcpy(&lo, &narrow, 8);
        memcpy(&hi, reinterpret_cast<const char *>(&narrow) + 8, 8);
        UInt256 wide;
        if constexpr (std::endian::native == std::endian::little)
        {
            /// The bitmap byte: the last byte of the narrow form, the first byte of the 32-byte key.
            const UInt64 bitmap = has_null ? hi >> 56 : 0;
            wide.items[0] = (lo << 32) | bitmap;
            wide.items[1] = (lo >> 32) | (hi << 32);
            /// A 32-bit mask: a 64-bit one compiles to `bzhi`, whose index write waits for the previous probe.
            wide.items[2] = (hi >> 32) & (has_null ? 0x00FFFFFFULL : 0xFFFFFFFFULL);
            wide.items[3] = 0;
        }
        else
        {
            char bytes[32] = {};
            memcpy(bytes + 4, &narrow, sizeof(narrow));
            if (has_null)
            {
                bytes[0] = bytes[4 + sizeof(narrow) - 1];
                bytes[4 + sizeof(narrow) - 1] = 0;
            }
            memcpy(&wide, bytes, sizeof(wide));
        }
        return UInt256HashCRC32{}(wide);
    }
};


/// A hash table keyed by `NullableFixedKey<Narrow>`, a set when `TMapped` is `VoidMapped`. Like
/// `KeysAndPackedStringHashTable`, it keeps two sub-tables of `Narrow` keys, the keys without a NULL and the keys with
/// one; within a sub-table the narrow form identifies the key. The operations that take a saved hash expect `hash`.
template <
    typename Narrow,
    typename TMapped,
    typename NarrowHash,
    typename Grower = HashTableGrowerWithPrecalculation<>,
    typename Allocator = HashTableAllocator>
class NullableFixedKeysHashTable : private boost::noncopyable
{
public:
    using Key = NullableFixedKey<Narrow>;
    using key_type = Key;
    using mapped_type = TMapped;

    static constexpr bool is_set = std::is_same_v<TMapped, VoidMapped>;
    /// The preallocation takes the number of keys with a NULL apart (see `AggregatedDataVariants::SizeHint`).
    static constexpr bool keeps_keys_with_null_apart = true;

    using T0 = std::conditional_t<
        is_set,
        HashSetTable<Narrow, HashTableCell<Narrow, NarrowHash>, NarrowHash, Grower, Allocator>,
        HashMapTable<Narrow, HashMapCell<Narrow, TMapped, NarrowHash>, NarrowHash, Grower, Allocator>>;

    static constexpr size_t initial_buffer_bytes = 2 * T0::initial_buffer_bytes;

    /// Whether the hash of a narrow form depends on the class of its key (see `NullableKeys256CompatibleHash`).
    static constexpr bool key_class_aware_hash = requires { NarrowHash::key_class_aware; };

    static size_t ALWAYS_INLINE hashOfKey(const Key & key)
    {
        if constexpr (key_class_aware_hash)
            return NarrowHash::hashOf(key.narrow, key.has_null);
        else
            return NarrowHash{}(key.narrow);
    }

    /// A sub-table that tells a class-aware hash which key class it holds.
    struct SubTable : public T0
    {
        void setKeyClass([[maybe_unused]] UInt8 sub_table_class)
        {
            if constexpr (key_class_aware_hash)
                static_cast<NarrowHash &>(*this).setKeyClass(sub_table_class);
        }
    };

    /// The whole key, not the stored narrow form: the top-K of `GROUP BY ... LIMIT` keeps emplaced keys as
    /// `value_type` and iterated keys as the key type of `cell_type::getKey`.
    using value_type = std::conditional_t<is_set, Key, PairNoInit<Key, TMapped>>;
    /// A sub-table cell (the prefetch thresholds scale with its size); `getKey` is declared for its type only.
    struct cell_type : public T0::cell_type
    {
        [[nodiscard]] Key getKey() const;
    };

    using LookupResult = std::conditional_t<is_set, const void *, StringHashTableLookupResult<TMapped>>;
    using ConstLookupResult = std::conditional_t<is_set, const void *, StringHashTableLookupResult<const TMapped>>;

    /// The key class of a key stored by a staged record: the narrow form, then `has_null` (see `StagedFixedKey`).
    static size_t ALWAYS_INLINE keyClassOfStoredKey(const char * stored_key) { return stored_key[sizeof(Narrow)] != 0; }

protected:
    template <typename, typename, typename, typename, size_t>
    friend class TwoLevelNullableFixedKeysHashTable;

    /// The keys without a NULL, then the keys with a NULL.
    SubTable subs[2];

    void initKeyClasses()
    {
        subs[0].setKeyClass(0);
        subs[1].setKeyClass(1);
    }

    struct SubmapHash
    {
        size_t ALWAYS_INLINE operator()(const Key & key) const { return hashOfKey(key); }
    };

    /// Calls `func(sub_table, narrow, hash)` with `hash = hash_of(key)` and the sub-table that
    /// `resolver(has_null, hash)` returns. The key holder is discarded.
    template <typename Resolver, typename KeyHolder, typename HashOf, typename Func>
    static auto ALWAYS_INLINE dispatchOnKeyClass(Resolver && resolver, KeyHolder && key_holder, HashOf && hash_of, Func && func)
    {
        const Key key = keyHolderGetKey(key_holder);
        keyHolderDiscardKey(key_holder);
        const size_t hash_value = hash_of(key);
        return func(resolver(key.has_null, hash_value), key.narrow, hash_value);
    }

    template <typename Table, typename KeyHolder, typename Func>
    static auto ALWAYS_INLINE dispatch(Table & table, KeyHolder && key_holder, Func && func)
    {
        return dispatchOnKeyClass(
            [&](size_t key_class, size_t) -> auto & { return table.subs[key_class]; },
            std::forward<KeyHolder>(key_holder),
            SubmapHash{},
            std::forward<Func>(func));
    }

    template <typename Table, typename KeyHolder, typename Func>
    static auto ALWAYS_INLINE dispatchWithHash(Table & table, KeyHolder && key_holder, size_t hash_value, Func && func)
    {
        return dispatchOnKeyClass(
            [&](size_t key_class, size_t) -> auto & { return table.subs[key_class]; },
            std::forward<KeyHolder>(key_holder),
            [hash_value](const auto &) { return hash_value; },
            std::forward<Func>(func));
    }

    struct EmplaceCallable
    {
        LookupResult & it;
        bool & inserted;

        template <typename Map, typename KeyHolder>
        void ALWAYS_INLINE operator()(Map & map, KeyHolder && key_holder, size_t hash_value)
        {
            typename Map::LookupResult result;
            map.emplace(key_holder, result, inserted, hash_value);
            if constexpr (is_set)
                it = result;
            else
                it = &result->getMapped();
        }
    };

    struct FindCallable
    {
        template <typename Map, typename SubKey>
        auto ALWAYS_INLINE operator()(Map & map, const SubKey & key, size_t hash_value)
        {
            auto it = map.find(key, hash_value);
            if constexpr (is_set)
                return static_cast<const void *>(it);
            else
            {
                if (!it)
                    return decltype(&it->getMapped()){};
                return &it->getMapped();
            }
        }
    };

    struct PrefetchCallable
    {
        template <typename Map, typename KeyHolder>
        void ALWAYS_INLINE operator()(Map & map, KeyHolder && key_holder, size_t hash_value)
        {
            map.prefetchByHash(hash_value);
            keyHolderDiscardKey(key_holder);
        }
    };

    struct EraseCallable
    {
        template <typename Map, typename SubKey>
        bool ALWAYS_INLINE operator()(Map & map, const SubKey & key, size_t hash_value)
        {
            return map.erase(key, hash_value);
        }
    };

public:
    NullableFixedKeysHashTable() { initKeyClasses(); }

    NullableFixedKeysHashTable(size_t size_hint, size_t size_hint_with_null)
    {
        initKeyClasses();
        reserve(size_hint, size_hint_with_null);
    }

    NullableFixedKeysHashTable(NullableFixedKeysHashTable && rhs) noexcept
        : subs{std::move(rhs.subs[0]), std::move(rhs.subs[1])}
    {
        initKeyClasses();
    }

    NullableFixedKeysHashTable & operator=(NullableFixedKeysHashTable && rhs) noexcept
    {
        if (this == &rhs)
            return *this;

        subs[0] = std::move(rhs.subs[0]);
        subs[1] = std::move(rhs.subs[1]);
        initKeyClasses();
        return *this;
    }

    /// The hash that `emplace` and `find` compute for the key; it depends on the key alone, not on the table.
    static size_t ALWAYS_INLINE hash(const Key & key)
    {
        return hashOfKey(key);
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted)
    {
        dispatch(*this, key_holder, EmplaceCallable{it, inserted});
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted, size_t hash_value)
    {
        dispatchWithHash(*this, key_holder, hash_value, EmplaceCallable{it, inserted});
    }

    LookupResult ALWAYS_INLINE find(const Key & key) { return dispatch(*this, key, FindCallable{}); }
    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(const Key & key) const { return dispatch(*this, key, FindCallable{}); }

    LookupResult ALWAYS_INLINE find(const Key & key, size_t hash_value)
    {
        return dispatchWithHash(*this, key, hash_value, FindCallable{});
    }

    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(const Key & key, size_t hash_value) const
    {
        return dispatchWithHash(*this, key, hash_value, FindCallable{});
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE prefetch(KeyHolder && key_holder) const
    {
        dispatch(*this, std::forward<KeyHolder>(key_holder), PrefetchCallable{});
    }

    /// Prefetches by a saved hash and the key class (see `keyClassOfStoredKey`), before the key is built.
    void ALWAYS_INLINE prefetchByHash(size_t hash_value, size_t key_class) const { subs[key_class].prefetchByHash(hash_value); }

    bool ALWAYS_INLINE erase(const Key & key) { return dispatch(*this, key, EraseCallable{}); }

    template <typename Func>
    void ALWAYS_INLINE forEachValue(Func && func)
    {
        for (auto & cell : subs[0])
        {
            if constexpr (is_set)
                func(iteratedKey<0>(cell));
            else
                func(iteratedKey<0>(cell), cell.getMapped());
        }
        for (auto & cell : subs[1])
        {
            if constexpr (is_set)
                func(iteratedKey<1>(cell));
            else
                func(iteratedKey<1>(cell), cell.getMapped());
        }
    }

    /// A resumable traversal of a map in `forEachValue` order. The table must stay alive and unchanged while it is used.
    class ConstValueCursor
    {
    public:
        /// Calls `func(const Key &, const TMapped &)` until it returns false; returns whether the traversal reached the end.
        template <typename Func>
        requires (!is_set)
        bool visit(Func && func)
        {
            if (visitCells<0>(it0, func))
                visitCells<1>(it1, func);
            return it0 == table.subs[0].end() && it1 == table.subs[1].end();
        }

    private:
        friend class NullableFixedKeysHashTable;

        explicit ConstValueCursor(const NullableFixedKeysHashTable & table_)
            : table(table_)
            , it0(table.subs[0].begin())
            , it1(table.subs[1].begin())
        {
        }

        template <size_t key_class, typename Func>
        bool visitCells(typename T0::const_iterator & it, Func & func)
        {
            const auto end = table.subs[key_class].end();
            while (it != end)
            {
                const bool keep_going = func(iteratedKey<key_class>(*it), it->getMapped());
                ++it;
                if (!keep_going)
                    return false;
            }
            return true;
        }

        const NullableFixedKeysHashTable & table;
        typename T0::const_iterator it0;
        typename T0::const_iterator it1;
    };

    [[nodiscard]] ConstValueCursor valueCursor() const { return ConstValueCursor(*this); }

    /// Whether the new keys have a NULL is unknown, so each sub-table is assumed to receive all of them.
    [[nodiscard]] size_t estimateGrowthMemory(size_t additional_keys) const noexcept
    {
        size_t total = 0;
        if (common::addOverflow(subs[0].estimateGrowthMemory(additional_keys), subs[1].estimateGrowthMemory(additional_keys), total))
            return std::numeric_limits<size_t>::max();
        return total;
    }

    template <typename Func>
    void ALWAYS_INLINE forEachValueWithHash(Func && func)
    {
        forEachCellWithHash([&](auto key_class, auto & cell, size_t hash)
        {
            if constexpr (is_set)
                func(iteratedKey<decltype(key_class)::value>(cell), hash);
            else
                func(iteratedKey<decltype(key_class)::value>(cell), cell.getMapped(), hash);
        });
    }

    template <typename Func>
    void ALWAYS_INLINE forEachMapped([[maybe_unused]] Func && func)
    {
        if constexpr (is_set)
            return;
        else if constexpr (std::is_same_v<decltype(func(std::declval<TMapped &>())), bool>)
        {
            for (auto & cell : subs[0])
                if (!func(cell.getMapped()))
                    return;
            for (auto & cell : subs[1])
                if (!func(cell.getMapped()))
                    return;
        }
        else
        {
            subs[0].forEachMapped(func);
            subs[1].forEachMapped(func);
        }
    }

    template <typename Func, bool prefetch = false>
    requires(!is_set)
    void ALWAYS_INLINE mergeToViaEmplace(NullableFixedKeysHashTable & that, Func && func)
    {
        subs[0].template mergeToViaEmplace<std::remove_reference_t<Func> &, prefetch>(that.subs[0], func);
        subs[1].template mergeToViaEmplace<std::remove_reference_t<Func> &, prefetch>(that.subs[1], func);
    }

    template <bool prefetch = false>
    requires is_set
    void ALWAYS_INLINE mergeToViaEmplace(NullableFixedKeysHashTable & that)
    {
        subs[0].template mergeToViaEmplace<prefetch>(that.subs[0]);
        subs[1].template mergeToViaEmplace<prefetch>(that.subs[1]);
    }

    template <typename Func>
    requires(!is_set)
    void ALWAYS_INLINE mergeToViaFind(NullableFixedKeysHashTable & that, Func && func)
    {
        subs[0].mergeToViaFind(that.subs[0], func);
        subs[1].mergeToViaFind(that.subs[1], func);
    }

    template <typename Func>
    static void forEachSubMapPair(NullableFixedKeysHashTable & lhs, NullableFixedKeysHashTable & rhs, Func && func)
    {
        func(lhs.subs[0], rhs.subs[0]);
        func(lhs.subs[1], rhs.subs[1]);
    }

    /// The key classes in `forEachCellWithHash` order: the keys without a NULL, then the keys with one.
    static constexpr size_t NUM_SUBMAPS = 2;

    template <size_t key_class>
    using SubmapCell = typename T0::cell_type;

    /// `key_class` is a `std::integral_constant`, and `hash` is what `hash` computes for the cell's key.
    template <typename Func>
    void ALWAYS_INLINE forEachCellWithHash(Func && func)
    {
        for (auto it = subs[0].begin(), end = subs[0].end(); it != end; ++it)
            func(std::integral_constant<size_t, 0>{}, *it, it.getHash());
        for (auto it = subs[1].begin(), end = subs[1].end(); it != end; ++it)
            func(std::integral_constant<size_t, 1>{}, *it, it.getHash());
    }

    template <size_t key_class>
    static Key ALWAYS_INLINE iteratedKey(const SubmapCell<key_class> & cell)
    {
        return Key{SubmapCell<key_class>::getKey(cell.getValue()), static_cast<UInt8>(key_class)};
    }

    void ALWAYS_INLINE emplaceIteratedKey(const Key & key, LookupResult & it, bool & inserted, size_t hash_value)
    {
        emplace(key, it, inserted, hash_value);
    }

    [[nodiscard]] size_t size() const { return subs[0].size() + subs[1].size(); }
    [[nodiscard]] size_t sizeWithNull() const { return subs[1].size(); }
    [[nodiscard]] bool empty() const { return subs[0].empty() && subs[1].empty(); }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return subs[0].getBufferSizeInBytes() + subs[1].getBufferSizeInBytes(); }

    /// Grows the sub-tables to hold `size_hint` keys, `size_hint_with_null` of them with a NULL.
    void reserve(size_t size_hint, size_t size_hint_with_null)
    {
        size_hint_with_null = std::min(size_hint_with_null, size_hint);
        subs[0].reserve(size_hint - size_hint_with_null);
        subs[1].reserve(size_hint_with_null);
    }

    /// Splits `size_hint` between the sub-tables in the proportion of the stored keys; an empty table is left as it is.
    void reserve(size_t size_hint)
    {
        const size_t stored = size();
        if (stored == 0)
            return;
        const double share_with_null = static_cast<double>(subs[1].size()) / static_cast<double>(stored);
        reserve(size_hint, static_cast<size_t>(share_with_null * static_cast<double>(size_hint)));
    }

    void clear()
    {
        subs[0].clear();
        subs[1].clear();
    }

    void clearAndShrink()
    {
        subs[0].clearAndShrink();
        subs[1].clearAndShrink();
    }
};


/// The two-level form of `NullableFixedKeysHashTable`: every key is stored in the bucket of its hash.
template <
    typename Narrow,
    typename TMapped,
    typename NarrowHash,
    typename Allocator = HashTableAllocator,
    size_t bits_for_bucket = DEFAULT_BITS_FOR_BUCKET>
class TwoLevelNullableFixedKeysHashTable : private boost::noncopyable
{
public:
    using Impl = NullableFixedKeysHashTable<Narrow, TMapped, NarrowHash, TwoLevelHashTableGrower<>, Allocator>;

    using Key = typename Impl::Key;
    using key_type = typename Impl::key_type;
    using mapped_type = typename Impl::mapped_type;
    using value_type = typename Impl::value_type;
    using cell_type = typename Impl::cell_type;
    using LookupResult = typename Impl::LookupResult;
    using ConstLookupResult = typename Impl::ConstLookupResult;

    static constexpr UInt32 NUM_BUCKETS = 1ULL << bits_for_bucket;
    static constexpr UInt32 MAX_BUCKET = NUM_BUCKETS - 1;
    static constexpr bool keeps_keys_with_null_apart = true;

    Impl impls[NUM_BUCKETS];

    TwoLevelNullableFixedKeysHashTable() = default;

    TwoLevelNullableFixedKeysHashTable(size_t size_hint, size_t size_hint_with_null)
    {
        for (auto & impl : impls)
            impl.reserve(size_hint / NUM_BUCKETS, size_hint_with_null / NUM_BUCKETS);
    }

    /// From a single-level table. The constraint keeps an integer argument from choosing this constructor.
    template <typename Source>
    requires(!std::is_arithmetic_v<Source>)
    explicit TwoLevelNullableFixedKeysHashTable(const Source & src)
    {
        for (size_t key_class = 0; key_class < 2; ++key_class)
        {
            const auto & src_sub = src.subs[key_class];
            auto it = src_sub.begin();
            /// The zero key comes first; it lives in the zero-value storage, which only `insert` fills.
            if (src_sub.hasZero())
            {
                impls[getBucketFromHash(it.getHash())].subs[key_class].insert(it->getValue());
                ++it;
            }

            for (; it != src_sub.end(); ++it)
            {
                const size_t hash_value = it.getHash();
                impls[getBucketFromHash(hash_value)].subs[key_class].insertUniqueNonZero(it.getPtr(), hash_value);
            }
        }
    }

    static size_t ALWAYS_INLINE hash(const Key & key) { return Impl::hash(key); }

    /// NOTE Bad for hash tables with more than 2^32 cells.
    static size_t getBucketFromHash(size_t hash_value) { return (hash_value >> (32 - bits_for_bucket)) & MAX_BUCKET; }

    template <typename Table, typename KeyHolder, typename Func>
    static auto ALWAYS_INLINE dispatch(Table & table, KeyHolder && key_holder, Func && func)
    {
        return Impl::dispatchOnKeyClass(
            [&](size_t key_class, size_t hash_value) -> auto & { return table.impls[getBucketFromHash(hash_value)].subs[key_class]; },
            std::forward<KeyHolder>(key_holder),
            typename Impl::SubmapHash{},
            std::forward<Func>(func));
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted)
    {
        dispatch(*this, key_holder, typename Impl::EmplaceCallable{it, inserted});
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted, size_t hash_value)
    {
        impls[getBucketFromHash(hash_value)].emplace(std::forward<KeyHolder>(key_holder), it, inserted, hash_value);
    }

    LookupResult ALWAYS_INLINE find(const Key & key) { return dispatch(*this, key, typename Impl::FindCallable{}); }
    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(const Key & key) const
    {
        return dispatch(*this, key, typename Impl::FindCallable{});
    }

    LookupResult ALWAYS_INLINE find(const Key & key, size_t hash_value)
    {
        return impls[getBucketFromHash(hash_value)].find(key, hash_value);
    }

    [[nodiscard]] ConstLookupResult ALWAYS_INLINE find(const Key & key, size_t hash_value) const
    {
        return impls[getBucketFromHash(hash_value)].find(key, hash_value);
    }

    template <typename KeyHolder>
    void ALWAYS_INLINE prefetch(KeyHolder && key_holder) const
    {
        dispatch(*this, std::forward<KeyHolder>(key_holder), typename Impl::PrefetchCallable{});
    }

    void ALWAYS_INLINE prefetchByHash(size_t hash_value, size_t key_class) const
    {
        impls[getBucketFromHash(hash_value)].prefetchByHash(hash_value, key_class);
    }

    bool ALWAYS_INLINE erase(const Key & key) { return dispatch(*this, key, typename Impl::EraseCallable{}); }

    template <typename Func>
    void ALWAYS_INLINE forEachMapped(Func && func)
    {
        for (auto & impl : impls)
            impl.forEachMapped(func);
    }

    [[nodiscard]] size_t size() const
    {
        size_t res = 0;
        for (const auto & impl : impls)
            res += impl.size();
        return res;
    }

    [[nodiscard]] size_t sizeWithNull() const
    {
        size_t res = 0;
        for (const auto & impl : impls)
            res += impl.sizeWithNull();
        return res;
    }

    [[nodiscard]] bool empty() const
    {
        for (const auto & impl : impls)
            if (!impl.empty())
                return false;
        return true;
    }

    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        size_t res = 0;
        for (const auto & impl : impls)
            res += impl.getBufferSizeInBytes();
        return res;
    }
};


template <
    typename Narrow,
    typename TMapped,
    typename NarrowHash,
    typename Grower = HashTableGrowerWithPrecalculation<>,
    typename Allocator = HashTableAllocator>
using NullableFixedKeysHashMap = NullableFixedKeysHashTable<Narrow, TMapped, NarrowHash, Grower, Allocator>;

template <
    typename Narrow,
    typename NarrowHash,
    typename Grower = HashTableGrowerWithPrecalculation<>,
    typename Allocator = HashTableAllocator>
using NullableFixedKeysHashSet = NullableFixedKeysHashTable<Narrow, VoidMapped, NarrowHash, Grower, Allocator>;

template <
    typename Narrow,
    typename TMapped,
    typename NarrowHash,
    typename Allocator = HashTableAllocator,
    size_t bits_for_bucket = DEFAULT_BITS_FOR_BUCKET>
using TwoLevelNullableFixedKeysHashMap = TwoLevelNullableFixedKeysHashTable<Narrow, TMapped, NarrowHash, Allocator, bits_for_bucket>;

template <
    typename Narrow,
    typename NarrowHash,
    typename Allocator = HashTableAllocator,
    size_t bits_for_bucket = DEFAULT_BITS_FOR_BUCKET>
using TwoLevelNullableFixedKeysHashSet
    = TwoLevelNullableFixedKeysHashTable<Narrow, VoidMapped, NarrowHash, Allocator, bits_for_bucket>;
