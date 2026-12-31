#pragma once

#include <base/types.h>
#include <Common/HashTable/Hash.h>
#include <Common/VectorWithMemoryTracking.h>

#include <utility>


namespace DB
{

/// The answers of the latest lookups of a `DiskSetImpl`, so that a key that comes back takes its answer
/// without a lookup. One lookup call uses a cache at a time (see `DiskSetImpl::answer_caches`). The set does
/// not change, so an answer stays exact, for a key of the set and for an absent one alike. It pays because a
/// lookup in the set on disk costs far more than a check of the cache, when the probes repeat a share of
/// their keys: hot keys, or a skewed column.
///
/// The cache is a table of `num_sets` sets of two entries in one cache line. A hash of the key picks its set.
/// The entry of the key used last comes first, and a new key replaces the other one, so a key survives one
/// other key of its set. The caller decides which answers to keep: the set on disk keeps those of the keys
/// that repeat within a lookup call (see `DiskSetImpl::containsBatch`). Keys of 32 bytes do not fit two
/// entries in a cache line and have no cache (see `fits`).
template <typename Key>
class DiskSetAnswerCache
{
public:
    /// The sets of the table: 4,096 entries in 128 KiB, which fit the second-level cache.
    static constexpr size_t num_sets = 2048;

    static constexpr bool fits = sizeof(Key) <= 16;

    /// Returns whether the cache holds the answer for `key`, and sets `answer` to it.
    bool find(const Key & key, UInt8 & answer)
    {
        EntrySet & set = sets[setOf(key)];
        if (set.entries[0].used && set.entries[0].key == key)
        {
            answer = set.entries[0].answer;
            return true;
        }
        if (set.entries[1].used && set.entries[1].key == key)
        {
            answer = set.entries[1].answer;
            std::swap(set.entries[0], set.entries[1]);
            return true;
        }
        return false;
    }

    /// Keeps the answer of a lookup of `key`, which `find` did not hold, in front of its set.
    void store(const Key & key, UInt8 answer)
    {
        EntrySet & set = sets[setOf(key)];
        set.entries[1] = set.entries[0];
        set.entries[0] = {key, answer, true};
    }

private:
    struct Entry
    {
        Key key{};
        UInt8 answer = 0;
        bool used = false;
    };

    struct alignas(64) EntrySet
    {
        Entry entries[2];
    };
    static_assert(!fits || sizeof(EntrySet) == 64);

    static size_t setOf(const Key & key) { return DefaultHash<Key>()(key) & (num_sets - 1); }

    VectorWithMemoryTracking<EntrySet> sets = VectorWithMemoryTracking<EntrySet>(num_sets);
};

}
