#pragma once

#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/HashTableKeyHolder.h>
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


/** A key of `NullableFixedKeysHashTable`: the values of at most 8 fixed-width keys, some of them `Nullable`, that fit
  * in `Narrow` but not together with their null bitmap, and whether one of them is NULL.
  *
  * A key without a NULL holds the values of the keys in `GROUP BY` order from the first byte of `narrow` on, as
  * `packFixedBatchOrdered` packs them. A key with a NULL holds the values of the keys that are not NULL one after
  * another from the first byte on, and the null bitmap of the keys, bit `i` for key `i`, in the last byte: the values
  * leave that byte zero, because the key that is NULL takes at least one byte of the width of the values. `has_null`
  * tells the two forms apart. So a key takes `sizeof(Narrow)` bytes and one, where the packed key of the
  * `nullable_keys256` method takes 32: the key states, the misses and the staged records of the adaptive aggregator
  * carry the narrow form, and no row is packed into, or rebuilt from, 32 bytes.
  */
template <typename Narrow>
struct NullableFixedKey
{
    Narrow narrow;
    UInt8 has_null;

    bool operator==(const NullableFixedKey & rhs) const { return narrow == rhs.narrow && has_null == rhs.has_null; }
};

template <typename T>
constexpr bool is_nullable_fixed_key = false;

template <typename Narrow>
constexpr bool is_nullable_fixed_key<NullableFixedKey<Narrow>> = true;


/** The hash of the `nullable_keys256` method, `UInt256HashCRC32` of the 32-byte key that `packFixed` packs (the null
  * bitmap in 4 bytes, then the values of the keys that are not NULL), computed from a key of `NullableFixedKeysHashTable`
  * of 128-bit narrow forms without building the 32-byte key. A table of this hash numbers the two-level buckets of a key
  * as the `nullable_keys256` method does, so a server of either method merges the two-level blocks of the other one bucket
  * by bucket. A sub-table stores the narrow forms of one class of keys, so each sub-table hashes with the class it holds
  * (see `setKeyClass`).
  */
struct NullableKeys256CompatibleHash
{
    static constexpr bool key_class_aware = true;

    UInt8 key_class = 0;

    void setKeyClass(UInt8 key_class_) { key_class = key_class_; }

    size_t ALWAYS_INLINE operator()(const UInt128 & narrow) const { return hashOf(narrow, key_class); }

    static size_t ALWAYS_INLINE hashOf(const UInt128 & narrow, UInt8 has_null)
    {
        UInt64 lo;
        UInt64 hi;
        memcpy(&lo, &narrow, 8);
        memcpy(&hi, reinterpret_cast<const char *>(&narrow) + 8, 8);
        UInt256 wide;
        if constexpr (std::endian::native == std::endian::little)
        {
            /// A key with a NULL keeps its bitmap byte in the last byte of the narrow form (see `NullableFixedKey`), and
            /// the 32-byte key keeps it in its first byte, before the values.
            const UInt64 bitmap = has_null ? hi >> 56 : 0;
            hi = has_null ? hi & 0x00FFFFFFFFFFFFFFULL : hi;
            wide.items[0] = (lo << 32) | bitmap;
            wide.items[1] = (lo >> 32) | (hi << 32);
            wide.items[2] = hi >> 32;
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


/** The hash table of a `GROUP BY` over at most 8 fixed-width keys, some of them `Nullable`, whose values fit in a
  * `Narrow` key but not together with their null bitmap, keyed by `NullableFixedKey<Narrow>`. A map, or a set when
  * `TMapped` is `VoidMapped`, for a `GROUP BY` without aggregate functions.
  *
  * Like `KeysAndPackedStringHashTable`, it splits the keys over two sub-tables, both of `Narrow` keys: the keys
  * without a NULL in the first one and the keys with a NULL in the second one, each by its narrow form, which tells
  * apart the keys of one sub-table. The cells are as narrow as those of the `keys128` method instead of those of a
  * table of 32-byte keys, which a cache miss of every probe of a large table pays for. The two sub-tables have one
  * type, so a row takes its sub-table by an index rather than a branch, which the rows of a column with NULLs here
  * and there would mispredict.
  *
  * The hash of a key is `NarrowHash` of its narrow form. The operations that take a saved hash expect this one.
  */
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
    /// Keeps the keys with a NULL in a sub-table of their own: the preallocation of the table takes their number
    /// apart (see `AggregatedDataVariants::SizeHint`).
    static constexpr bool keeps_keys_with_null_apart = true;

    /// A sub-table: the keys without a NULL, or the keys with a NULL, by their narrow forms.
    using T0 = std::conditional_t<
        is_set,
        HashSetTable<Narrow, HashTableCell<Narrow, NarrowHash>, NarrowHash, Grower, Allocator>,
        HashMapTable<Narrow, HashMapCell<Narrow, TMapped, NarrowHash>, NarrowHash, Grower, Allocator>>;

    /// Whether the hash of a narrow form depends on the class of its key (see `NullableKeys256CompatibleHash`).
    static constexpr bool key_class_aware_hash = requires { NarrowHash::key_class_aware; };

    /// The hash of a key: of its narrow form, and of its class if the hash depends on it.
    static size_t ALWAYS_INLINE hashOfKey(const Key & key)
    {
        if constexpr (key_class_aware_hash)
            return NarrowHash::hashOf(key.narrow, key.has_null);
        else
            return NarrowHash{}(key.narrow);
    }

    /// A sub-table, which tells a hash that depends on the class of a key which class it holds.
    struct SubTable : public T0
    {
        void setKeyClass([[maybe_unused]] UInt8 sub_table_class)
        {
            if constexpr (key_class_aware_hash)
                static_cast<NarrowHash &>(*this).setKeyClass(sub_table_class);
        }
    };

    /// The whole key, not the narrow form that a sub-table stores, in the key type of `value_type` and of
    /// `cell_type::getKey`. The emplace result (`EmplaceResultImpl`) keeps the emplaced key in the former, and the
    /// top-K heap of `GROUP BY ... LIMIT` takes it from there to erase an evicted group. The top-K selections of the
    /// conversion and the threshold merge keep the keys that `forEachValue` hands out in the latter.
    using value_type = std::conditional_t<is_set, Key, PairNoInit<Key, TMapped>>;
    /// The cell of a sub-table: the prefetch thresholds scale with its size. Its `getKey` is only declared, for the
    /// type: a cell does not know its sub-table, so it cannot restore the whole key.
    struct cell_type : public T0::cell_type
    {
        Key getKey() const;
    };

    /// A map hands out the mapped value of a key. A set has none: the address of the key's cell only tells
    /// whether the key is there.
    using LookupResult = std::conditional_t<is_set, const void *, StringHashTableLookupResult<TMapped>>;
    using ConstLookupResult = std::conditional_t<is_set, const void *, StringHashTableLookupResult<const TMapped>>;

    /// The sub-table of a key from the bytes in which a staged record of the adaptive aggregator stores it: the narrow
    /// form, then `has_null` (see `StagedFixedKey`).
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

    /// The hash of a key in its sub-table, from the key as the sub-table stores it.
    struct SubmapHash
    {
        size_t ALWAYS_INLINE operator()(const Key & key) const { return hashOfKey(key); }
    };

    /// Calls `func(sub_map, sub_key, hash)` for the sub-table that stores the key, with its narrow form;
    /// the holder is discarded. `resolver(key_class, hash)` returns the sub-table of the class (0 or 1), and
    /// `hash_of(key)` the hash of the key. Both sub-tables have one type, so `func` takes either one through
    /// the same code.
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

    /// Same as `dispatch`, but uses a hash saved from an earlier `hash` instead of computing it.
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

    /// Preallocates for `size_hint` keys, all of them taken to have no NULL.
    explicit NullableFixedKeysHashTable(size_t size_hint)
    {
        initKeyClasses();
        subs[0].reserve(size_hint);
    }

    /// Preallocates for `size_hint` keys, `size_hint_with_null` of them with a NULL.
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

    /// The hash that `emplace` and `find` compute for the key, to be saved and passed back to them. It depends on the
    /// key alone, so the staged records of the adaptive aggregator restore it without a table.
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

    /// Prefetches the cell of a key before the key is built: by its saved hash and its sub-table (see
    /// `keyClassOfStoredKey`).
    void ALWAYS_INLINE prefetchByHash(size_t hash_value, size_t key_class) const { subs[key_class].prefetchByHash(hash_value); }

    bool ALWAYS_INLINE erase(const Key & key) { return dispatch(*this, key, EraseCallable{}); }

    /// Calls `func(const Key &, TMapped &)` for every element of a map, and `func(const Key &)` for every
    /// element of a set.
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

    /// A resumable traversal of a map in `forEachValue` order. The table must stay alive and unchanged from the
    /// cursor's construction, which takes the `begin` iterator of both sub-tables, to its last `visit`.
    class ConstValueCursor
    {
    public:
        /// Calls `func(const Key &, const TMapped &)` for the following elements until it returns false. Returns
        /// whether the traversal reached the end, also when `func` stopped at the last element.
        template <typename Func>
        requires (!is_set)
        bool visit(Func && func)
        {
            /// A visit of an exhausted sub-table returns true at once, so each call resumes where `func` stopped.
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

        /// Calls `func` for the cells of the sub-table of `key_class` from `it` on and moves `it` past each of them.
        /// Returns false as soon as `func` returns false, and true when `it` reaches the end.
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

    /// Bounds the peak additional memory of inserting `additional_keys` new keys. Whether they have a NULL is unknown,
    /// so each sub-table is assumed to receive all of them. Saturates at the maximum of `size_t`.
    [[nodiscard]] size_t estimateGrowthMemory(size_t additional_keys) const noexcept
    {
        size_t total = 0;
        if (common::addOverflow(subs[0].estimateGrowthMemory(additional_keys), subs[1].estimateGrowthMemory(additional_keys), total))
            return std::numeric_limits<size_t>::max();
        return total;
    }

    /// Calls `func(const Key &, TMapped &, size_t hash)` for every element of a map, and `func(const Key &,
    /// size_t hash)` for every element of a set, with the hash of the key in its sub-table (see `hash`).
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

    /// Calls `func(TMapped &)` for every element; a `func` returning `bool` stops the iteration by returning
    /// `false`. A set has no mapped values, so it calls nothing, as `HashSetTable::forEachMapped`.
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

    /// See `HashMapTable::mergeToViaEmplace`.
    template <typename Func, bool prefetch = false>
    requires(!is_set)
    void ALWAYS_INLINE mergeToViaEmplace(NullableFixedKeysHashTable & that, Func && func)
    {
        subs[0].template mergeToViaEmplace<std::remove_reference_t<Func> &, prefetch>(that.subs[0], func);
        subs[1].template mergeToViaEmplace<std::remove_reference_t<Func> &, prefetch>(that.subs[1], func);
    }

    /// See `HashSetTable::mergeToViaEmplace`.
    template <bool prefetch = false>
    requires is_set
    void ALWAYS_INLINE mergeToViaEmplace(NullableFixedKeysHashTable & that)
    {
        subs[0].template mergeToViaEmplace<prefetch>(that.subs[0]);
        subs[1].template mergeToViaEmplace<prefetch>(that.subs[1]);
    }

    /// See `HashMapTable::mergeToViaFind`.
    template <typename Func>
    requires(!is_set)
    void ALWAYS_INLINE mergeToViaFind(NullableFixedKeysHashTable & that, Func && func)
    {
        subs[0].mergeToViaFind(that.subs[0], func);
        subs[1].mergeToViaFind(that.subs[1], func);
    }

    /// Visits the sub-tables of two tables of the same type as pairs, in matching order.
    template <typename Func>
    static void forEachSubMapPair(NullableFixedKeysHashTable & lhs, NullableFixedKeysHashTable & rhs, Func && func)
    {
        func(lhs.subs[0], rhs.subs[0]);
        func(lhs.subs[1], rhs.subs[1]);
    }

    /// The sub-tables are the key classes of the table, in the order in which `forEachCellWithHash` walks
    /// them: the keys without a NULL, then the keys with one. The cell index of the merges reads the cells of each class with the code of its
    /// type of cell (see `SubmapCells`).
    static constexpr size_t NUM_SUBMAPS = 2;

    template <size_t key_class>
    using SubmapCell = typename T0::cell_type;

    /// Calls `func(key_class, cell, hash)` for every cell, sub-table by sub-table: `key_class` is a
    /// `std::integral_constant`, `cell` is a `SubmapCell<key_class>`, and `hash` is what `hash` computes
    /// for the cell's key.
    template <typename Func>
    void ALWAYS_INLINE forEachCellWithHash(Func && func)
    {
        for (auto it = subs[0].begin(), end = subs[0].end(); it != end; ++it)
            func(std::integral_constant<size_t, 0>{}, *it, it.getHash());
        for (auto it = subs[1].begin(), end = subs[1].end(); it != end; ++it)
            func(std::integral_constant<size_t, 1>{}, *it, it.getHash());
    }

    /// The key of a cell of the sub-table of `key_class` as the iterations of the table hand it out (see
    /// `forEachValueWithHash`): its narrow form and whether it has a NULL.
    template <size_t key_class>
    static Key ALWAYS_INLINE iteratedKey(const SubmapCell<key_class> & cell)
    {
        return Key{SubmapCell<key_class>::getKey(cell.getValue()), static_cast<UInt8>(key_class)};
    }

    /// Emplaces a key that an iteration of a table of this type handed out, with its hash (see `iteratedKey`), as
    /// `HashTable::emplaceIteratedKey` does for the other tables.
    void ALWAYS_INLINE emplaceIteratedKey(const Key & key, LookupResult & it, bool & inserted, size_t hash_value)
    {
        emplace(key, it, inserted, hash_value);
    }

    [[nodiscard]] size_t size() const { return subs[0].size() + subs[1].size(); }
    /// The number of keys with a NULL.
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

    /// Grows the sub-tables to hold `size_hint` keys, split between them in the proportion of the keys stored
    /// already; an empty table takes them all to have no NULL. A merge sizes its destination by this, and a
    /// sub-table that the merge fills from another in hash order would be slow to fill unsized.
    void reserve(size_t size_hint)
    {
        const size_t stored = size();
        const double share_with_null = stored ? static_cast<double>(subs[1].size()) / static_cast<double>(stored) : 0.0;
        reserve(size_hint, static_cast<size_t>(share_with_null * static_cast<double>(size_hint)));
    }

    /// Removes every element and keeps the buffers.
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

    /// Preallocates the buckets for `size_hint` keys, all of them taken to have no NULL, spread evenly over the buckets.
    explicit TwoLevelNullableFixedKeysHashTable(size_t size_hint)
    {
        for (auto & impl : impls)
            impl.reserve(size_hint / NUM_BUCKETS, 0);
    }

    /// Preallocates the buckets for `size_hint` keys, `size_hint_with_null` of them with a NULL, spread evenly over
    /// the buckets.
    TwoLevelNullableFixedKeysHashTable(size_t size_hint, size_t size_hint_with_null)
    {
        for (auto & impl : impls)
            impl.reserve(size_hint / NUM_BUCKETS, size_hint_with_null / NUM_BUCKETS);
    }

    /// Copies the keys of a single-level table into the buckets of their hashes. The constraint keeps an
    /// integer argument from choosing this constructor.
    template <typename Source>
    requires(!std::is_arithmetic_v<Source>)
    explicit TwoLevelNullableFixedKeysHashTable(const Source & src)
    {
        for (size_t key_class = 0; key_class < 2; ++key_class)
        {
            const auto & src_sub = src.subs[key_class];
            auto it = src_sub.begin();
            /// The zero key comes first in the iteration order. It lives in the separate zero-value storage,
            /// which only `insert` fills.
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

    /// See `NullableFixedKeysHashTable::hash`: the hash of a key depends on the key alone.
    static size_t ALWAYS_INLINE hash(const Key & key) { return Impl::hash(key); }

    /// NOTE Bad for hash tables with more than 2^32 cells.
    static size_t getBucketFromHash(size_t hash_value) { return (hash_value >> (32 - bits_for_bucket)) & MAX_BUCKET; }

    /// The sub-table dispatch of `NullableFixedKeysHashTable`, resolving the sub-table in the bucket of the hash.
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
