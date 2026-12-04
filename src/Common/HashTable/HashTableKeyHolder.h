#pragma once

#include <functional>

#include <Common/Arena.h>
#include <Common/CacheLine.h>
#include <Common/Concepts.h>
#include <Common/HashTable/KeysAndPackedString.h>
#include <base/PackedStringRef.h>

/**
  * In some aggregation scenarios, when adding a key to the hash table, we
  * start with a temporary key object, and if it turns out to be a new key,
  * we must make it persistent (e.g. copy to an Arena) and use the resulting
  * persistent object as hash table key. This happens only for std::string_view keys,
  * because other key types are stored by value, but std::string_view is a pointer-like
  * type: the actual data are stored elsewhere. Even for std::string_view, we don't
  * make a persistent copy of the key in each of the following cases:
  * 1) the aggregation method doesn't use temporary keys, so they're persistent
  *    from the start;
  * 2) the key is already present in the hash table;
  * 3) that particular key is stored by value, e.g. a short std::string_view key in
  *    StringHashMap.
  *
  * In the past, the caller was responsible for making the key persistent after
  * in was inserted. emplace() returned whether the key is new or not, so the
  * caller only stored new keys (this is case (2) from the above list). However,
  * now we are adding a compound hash table for std::string_view keys, so case (3)
  * appears. The decision about persistence now depends on some properties of
  * the key, and the logic of this decision is tied to the particular hash table
  * implementation. This means that the hash table user now doesn't have enough
  * data and logic to make this decision by itself.
  *
  * To support these new requirements, we now manage key persistence by passing
  * a special key holder to emplace(), which has the functions to make the key
  * persistent or to discard it. emplace() then calls these functions at the
  * appropriate moments.
  *
  * This approach has the following benefits:
  * - no extra runtime branches in the caller to make the key persistent.
  * - no additional data is stored in the hash table itself, which is important
  *   when it's used in aggregate function states.
  * - no overhead when the key memory management isn't needed: we just pass the
  *   bare key without any wrapper to emplace(), and the default callbacks do
  *   nothing.
  *
  * This file defines the default key persistence functions, as well as two
  * different key holders and corresponding functions for storing std::string_view
  * keys to Arena.
  */

/**
  * Returns the key. Can return the temporary key initially.
  * After the call to keyHolderPersistKey(), must return the persistent key.
  */
template <typename Key>
inline Key & ALWAYS_INLINE keyHolderGetKey(Key && key) { return key; }  /// NOLINT(bugprone-return-const-ref-from-parameter)

/**
  * Make the key persistent. keyHolderGetKey() must return the persistent key
  * after this call.
  */
template <typename Key>
inline void ALWAYS_INLINE keyHolderPersistKey(Key &&) {}

/**
  * Discard the key. Calling keyHolderGetKey() is ill-defined after this.
  */
template <typename Key>
inline void ALWAYS_INLINE keyHolderDiscardKey(Key &&) {}

namespace DB
{

/**
  * ArenaKeyHolder is a key holder for hash tables that serializes a std::string_view
  * key to an Arena.
  */
struct ArenaKeyHolder
{
    std::string_view key;
    Arena & pool;
    /// When key is not held by any external instance, then it is held by this unique_ptr.
    std::unique_ptr<char[]> holder{};

    ArenaKeyHolder(const std::string_view key_, Arena & pool_, std::unique_ptr<char[]> holder_ = {})
        : key(key_)
        , pool(pool_)
        , holder(std::move(holder_))
    {
    }
};

}

inline std::string_view & ALWAYS_INLINE keyHolderGetKey(DB::ArenaKeyHolder & holder)
{
    return holder.key;
}

inline void ALWAYS_INLINE keyHolderPersistKey(DB::ArenaKeyHolder & holder)
{
    // Normally, our hash table shouldn't ask to persist a zero key,
    // but it can happened in the case of clearable hash table (ClearableHashSet, for example).
    // The clearable hash table doesn't use zero storage and
    // distinguishes empty keys by using cell version, not the value itself.
    // So, when an empty std::string_view is inserted in ClearableHashSet we'll get here key of zero size.
    holder.key = std::string_view{holder.pool.insert(holder.key.data(), holder.key.size()), holder.key.size()};
}

inline void ALWAYS_INLINE keyHolderDiscardKey(DB::ArenaKeyHolder &)
{
}

/// A copy of a key holder after `keyHolderPersistKey`, with the same `keyHolderGetKey` and `keyHolderDiscardKey`.
template <typename KeyHolder>
inline KeyHolder ALWAYS_INLINE keyHolderCopyPersisted(const KeyHolder & holder)
{
    return holder;
}

/// `ArenaKeyHolder` cannot be copied. Its persisted key is in the arena, and discarding it does nothing.
inline std::string_view ALWAYS_INLINE keyHolderCopyPersisted(const DB::ArenaKeyHolder & holder)
{
    return holder.key;
}

namespace DB
{

/** SerializedKeyHolder is a key holder for a std::string_view key that is already
  * serialized to an Arena. The key must be the last allocation in this Arena,
  * and is discarded by rolling back the allocation.
  */
struct SerializedKeyHolder
{
    std::string_view key;
    Arena & pool;
};

}

inline std::string_view & ALWAYS_INLINE keyHolderGetKey(DB::SerializedKeyHolder & holder)
{
    return holder.key;
}

inline void ALWAYS_INLINE keyHolderPersistKey(DB::SerializedKeyHolder &)
{
}

inline void ALWAYS_INLINE keyHolderDiscardKey(DB::SerializedKeyHolder & holder)
{
    [[maybe_unused]] void * new_head = holder.pool.rollback(holder.key.size());
    chassert(new_head == holder.key.data());
    holder.key = std::string_view();
}

namespace DB
{

/// Copies the out-of-line payload of a packed string into `pool` and rebases the packed pointer onto the copy.
/// The strings kept inline are self-contained and need no copy.
template <is_any_of<PackedStringRef, UnhashedPackedStringRef> PackedString>
inline void ALWAYS_INLINE persistPackedStringRef(PackedString & key, Arena & pool)
{
    if (const size_t size = key.heapSize())
        key.setHeapPointer(pool.insert(key.getHeapPtr(), size));
}

/** ArenaPackedStringHolder is a key holder for a PackedStringRef key. Persisting copies
  * the out-of-line payload (medium / large encodings) into the arena and rebases the
  * packed pointer; small and empty keys are self-contained and need no persistence.
  */
struct ArenaPackedStringHolder
{
    PackedStringRef key;
    Arena & pool;
};

/** ArenaKeysAndPackedStringHolder is the key holder for a `KeysAndPackedString` key. Persisting copies
  * the out-of-line payload of its string into the arena, as `ArenaPackedStringHolder` does; the
  * fixed-width part is a value.
  */
template <typename Keys>
struct ArenaKeysAndPackedStringHolder
{
    KeysAndPackedString<Keys> key;
    Arena & pool;
};

/// Whether the key of a holder stores the hash computed while building it: a packed string, alone or with
/// fixed-width values. A caller that builds such keys ahead, for example to prefetch their cells, can insert them
/// through the holder instead of building and hashing them again.
template <typename KeyHolder>
inline constexpr bool key_holder_key_stores_hash = false;

template <>
inline constexpr bool key_holder_key_stores_hash<ArenaPackedStringHolder> = true;

template <typename Keys>
inline constexpr bool key_holder_key_stores_hash<ArenaKeysAndPackedStringHolder<Keys>> = true;

}

inline PackedStringRef & ALWAYS_INLINE keyHolderGetKey(DB::ArenaPackedStringHolder & holder)
{
    return holder.key;
}

inline void ALWAYS_INLINE keyHolderPersistKey(DB::ArenaPackedStringHolder & holder)
{
    DB::persistPackedStringRef(holder.key, holder.pool);
}

inline void ALWAYS_INLINE keyHolderDiscardKey(DB::ArenaPackedStringHolder &)
{
}

template <typename Keys>
inline KeysAndPackedString<Keys> & ALWAYS_INLINE keyHolderGetKey(DB::ArenaKeysAndPackedStringHolder<Keys> & holder)
{
    return holder.key;
}

template <typename Keys>
inline void ALWAYS_INLINE keyHolderPersistKey(DB::ArenaKeysAndPackedStringHolder<Keys> & holder)
{
    DB::persistPackedStringRef(holder.key.str, holder.pool);
}

template <typename Keys>
inline void ALWAYS_INLINE keyHolderDiscardKey(DB::ArenaKeysAndPackedStringHolder<Keys> &)
{
}

inline void keyPrefetch(const std::string_view key)
{
    const size_t cache_line_size = DB::CH_CACHE_LINE_SIZE;
    // Prefetch up to 4 cache lines.
    const size_t max_prefetch = cache_line_size * 4;
    const size_t n = std::min(key.size(), max_prefetch);
    const char * ptr = key.data();
    const char * end = ptr + n;
    for (; ptr < end; ptr += cache_line_size)
    {
        __builtin_prefetch(ptr);
    }
}
template <typename CellType>
concept CouldPrefetchKey = requires(CellType * cell)
{
    { keyPrefetch(cell->getKey()) };
};
