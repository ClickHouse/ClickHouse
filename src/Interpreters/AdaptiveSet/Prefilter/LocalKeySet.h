#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/HashSet.h>

#include <algorithm>
#include <array>
#include <optional>


namespace DB
{

/// The exact set of the keys of one stream while they repeat, and the sample that tells when to keep one
/// again (see `RepeatFilter`):
/// - While the set is active, the keys go into it, and it holds each key once. A full set doubles, up to
///   `max_set_bytes`, while at least half of the keys that reached it during the current append were repeats.
///   Otherwise it gives up: it turns inactive, and the caller takes its keys. It is first full at
///   `first_max_keys`, so a stream of distinct keys gives it up almost at once.
/// - While the set is inactive, a sample of the keys tells when a set would catch them again: a sampled key
///   sets a bit in a small bitmap, and a key whose bit is already set counts as a repeat. When at least half
///   of the last `sample_keys_to_judge` sampled keys were repeats, the set is active again. For example, a
///   stream that cycles through 20,000 keys gives the set up after its first 4,096 distinct keys. A sample
///   of the keys that pass both caches can bring it back on a later cycle.
///
/// The set does not grow to catch repeats far apart: a set of several MiB per stream leaves the cache, and
/// its lookups then cost more than buffering the keys.
template <typename Key, typename Hashes>
class LocalKeySet
{
public:
    /// The sample follows one of this many groups of hash lanes while the set is inactive.
    static constexpr size_t sample_rate = 64;

    [[nodiscard]] bool isActive() const { return active; }

    /// Inserts the keys from `pos`, skipping a key equal to the key before it, up to `end` or up to the key
    /// after which the set gives up. `previous` is the key before `pos`, and it ends as the last key read.
    /// Returns the position after the last key read. When the set gives up, it is inactive and keeps its keys
    /// until the caller takes them (see `takeKeys`). The caller guarantees that the set is active.
    const Key * insert(const Key * pos, const Key * end, Key & previous)
    {
        chassert(active);
        if (!set)
            set.emplace();
        const size_t size_before = set->size();
        size_t probes = 0;
        for (; pos != end; ++pos)
        {
            const Key key = *pos;
            if (key == previous)
                continue;
            previous = key;
            ++probes;
            set->insert(key);
            if (set->size() > max_keys && !grow(probes, set->size() - size_before)) [[unlikely]]
            {
                active = false;
                restartSample();
                return pos + 1;
            }
        }
        previous_append_probes = probes;
        previous_append_new_keys = set->size() - size_before;
        return end;
    }

    /// Calls `consume(key)` for every key of the set, and frees the set.
    template <typename Consume>
    void takeKeys(Consume && consume)
    {
        if (!set)
            return;
        set->forEachValue(consume);
        set.reset();
    }

    /// Returns true when repeats in the sample bring back the set. Keep the same group for the life
    /// of the bitmap so that all copies of a sampled key count. If a change in the input leaves that
    /// group empty, follow a key that reached the buckets instead.
    ALWAYS_INLINE bool sampleKey(UInt64 hash, size_t lane)
    {
        const size_t group = lane % sample_rate;
        if (group != sample_group) [[likely]]
        {
            ++unsampled_keys;
            if (unsampled_keys < max_unsampled_keys)
                return false;
            restartSample();
            sample_group = group;
        }
        unsampled_keys = 0;
        const size_t bit = hash % sample_bitmap_bits;
        const UInt64 mask = 1ULL << (bit % 64);

        /// Through a pointer, so that the hardened `operator[]` adds no bounds check to the routing loop.
        UInt64 * const words = sample_bitmap.data();
        UInt64 & word = words[bit / 64];
        sample_repeats += (word & mask) != 0;
        word |= mask;
        ++sample_keys;
        return sample_keys == sample_keys_to_judge && judgeSample();
    }

    /// The exact number of distinct keys in the set.
    [[nodiscard]] size_t size() const { return set ? set->size() : 0; }

    [[nodiscard]] size_t getBufferSizeInBytes() const { return set ? set->getBufferSizeInBytes() : 0; }

private:
    /// The set is first full at this many keys. Measurements showed that a much larger first bound slows down
    /// builds of distinct keys, because each stream fills a set that catches nothing.
    static constexpr size_t first_max_keys = 4096;

    /// The size of the set that the sample models, and the bound of the set when the sample brings it back.
    /// It fits the second-level cache, with 65,536 `UInt64` keys at half load.
    static constexpr size_t modeled_set_bytes = 1 << 20;

    /// A full set doubles at most up to this size.
    static constexpr size_t max_set_bytes = 32 << 20;

    /// A full set judges the keys that reached it during the current append when they are at least this many,
    /// and otherwise those of the previous append too.
    static constexpr size_t min_probes_to_judge = 1024;

    /// The sampled keys set bits of a bitmap of 8 KiB, and every `sample_keys_to_judge` of them are judged.
    /// The bitmap starts over once it holds `max_sample_distinct_keys` keys, the sampled keys of a full set
    /// of `modeled_set_bytes`.
    static constexpr size_t sample_bitmap_bits = 1 << 16;
    static constexpr size_t sample_keys_to_judge = 256;
    static constexpr size_t max_sample_distinct_keys = modeled_set_bytes / (2 * sizeof(Key)) / sample_rate;

    /// A uniform stream would have supplied about 16 samples by then.
    static constexpr size_t max_unsampled_keys = 16 * sample_rate;

    using Set = HashSet<Key, typename Hashes::KeyHash>;

    /// Doubles the bound of the full set and returns true when at least half of the `probes` keys that
    /// reached the set during the current append were repeats, and the doubled set stays within
    /// `max_set_bytes`. The counts of the previous append join those of the current one while it has fewer
    /// than `min_probes_to_judge`.
    bool grow(size_t probes, size_t new_keys)
    {
        if (probes < min_probes_to_judge)
        {
            probes += previous_append_probes;
            new_keys += previous_append_new_keys;
        }
        if (probes - new_keys < new_keys || 2 * max_keys * 2 * sizeof(Key) > max_set_bytes)
            return false;
        max_keys *= 2;
        return true;
    }

    /// Judges the last `sample_keys_to_judge` sampled keys. When at least half of them found their bit set, a
    /// set of `modeled_set_bytes` would catch at least half of the keys: the set is active again with that
    /// bound, and the function returns true. The bitmap starts over then, and once it has
    /// `max_sample_distinct_keys` keys.
    bool judgeSample()
    {
        sample_distinct_keys += sample_keys - sample_repeats;
        const bool back = sample_repeats * 2 >= sample_keys;
        sample_keys = 0;
        sample_repeats = 0;
        if (back)
        {
            active = true;
            max_keys = modeled_set_bytes / (2 * sizeof(Key));
            previous_append_probes = 0;
            previous_append_new_keys = 0;
        }
        if (back || sample_distinct_keys >= max_sample_distinct_keys)
        {
            restartSample();
            sample_group = (sample_group + 1) % sample_rate;
        }
        return back;
    }

    void restartSample()
    {
        unsampled_keys = 0;
        std::fill(sample_bitmap.begin(), sample_bitmap.end(), 0);
        sample_distinct_keys = 0;
        sample_keys = 0;
        sample_repeats = 0;
    }

    /// Whether the keys go into the set. The set exists while they do, and after it gives up until the caller
    /// takes its keys.
    bool active = true;
    std::optional<Set> set;

    /// The bound of the set, and the counts of its previous append.
    size_t max_keys = first_max_keys;
    size_t previous_append_probes = 0;
    size_t previous_append_new_keys = 0;

    /// The sample of the keys while the set is inactive: the bits of the sampled keys since the bitmap
    /// started over, their number, and since the last judgment the sampled keys and those that found their
    /// bit set.
    std::array<UInt64, sample_bitmap_bits / 64> sample_bitmap{};
    size_t sample_group = 0;
    size_t unsampled_keys = 0;
    size_t sample_distinct_keys = 0;
    size_t sample_keys = 0;
    size_t sample_repeats = 0;
};

}
