#pragma once

#include <Common/Allocator.h>
#include <Common/PODArray.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/getL2CacheSize.h>

#include <atomic>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <span>


/// A set of unsigned integer keys of up to 8 bytes with a bit for every value of a range, set for the keys of
/// the set. A lookup tests one bit, without a hash and without probing. The range is:
/// - for a key of up to 2 bytes, every value of its type: at most 8 KiB, which stays in the first-level
///   cache, and a lookup checks no bounds. Such a bitmap starts empty, and `insert` and `merge` add keys.
/// - for a wider key, the values from the smallest key to the largest, which a lookup checks first. Such a
///   bitmap starts with its words uninitialized, and `fillBits` fills every word before the first lookup, as
///   `createFrom` does on one thread.
template <typename Key>
class BitmapSet
{
public:
    static_assert(sizeof(Key) <= sizeof(UInt64));

    using key_type = Key;

    /// Whether the bitmap covers every value of `Key`.
    static constexpr bool covers_whole_type = sizeof(Key) <= sizeof(UInt16);

    /// An empty bitmap of every value of `Key`.
    BitmapSet() requires covers_whole_type
        : BitmapSet(Range{Key{}, UInt64(std::numeric_limits<Key>::max())})
    {
        memset(words, 0, num_words * sizeof(UInt64));
    }

    /// A bitmap of every value of `Key` with the bits of `keys` set, with their repeats, on this thread.
    explicit BitmapSet(std::span<const Key> keys) requires covers_whole_type
        : BitmapSet()
    {
        insert([&](auto && add)
        {
            for (const Key key : keys)
                add(key);
        });
    }

    /// A bitmap of the values from `min_key_` to `max_key_`. The caller guarantees that every key of the set
    /// lies between them. The bits stay uninitialized until `fillBits` fills them.
    BitmapSet(Key min_key_, Key max_key_) requires (!covers_whole_type)
        : BitmapSet(Range{min_key_, UInt64(max_key_ - min_key_)})
    {
    }

    /// Returns a bitmap of the keys of `source`, a set with `forEachValue`, built on this thread. The caller
    /// guarantees that every key of `source` lies between `min_key_` and `max_key_`.
    template <typename Source>
    static std::unique_ptr<BitmapSet> createFrom(const Source & source, Key min_key_, Key max_key_) requires (!covers_whole_type)
    {
        auto bitmap = std::make_unique<BitmapSet>(min_key_, max_key_);
        bitmap->fillBits(0, bitmap->last_bit + 1, [&](auto && add) { source.forEachValue(add); });
        return bitmap;
    }

    /// The bytes of the bitmap for keys from `min_key` to `max_key`.
    static size_t bytesFor(Key min_key, Key max_key) requires (!covers_whole_type)
    {
        return (UInt64(max_key - min_key) / 64 + 1) * sizeof(UInt64);
    }

    /// Clears the `num_bits` bits from `first_bit` on, as far as the bitmap goes, and sets the bits of the
    /// keys that `for_each_key(add)` passes to `add(key)`, with their repeats. The caller guarantees that
    /// `first_bit` is a multiple of 64, that the bits of the keys lie among the cleared ones, and that no
    /// other thread touches their words. So the writes need no atomics, and different threads may fill
    /// different bits at the same time. The thread is the first to write the pages of the bits, so it
    /// faults them in with one call.
    template <typename ForEachKey>
    void fillBits(UInt64 first_bit, UInt64 num_bits, ForEachKey && for_each_key) requires (!covers_whole_type)
    {
        chassert(first_bit % 64 == 0);
        const size_t first_word = first_bit / 64;
        const size_t count = std::min<UInt64>((num_bits + 63) / 64, num_words - first_word);
        UInt64 * begin = words + first_word;
        populatePages(begin, count * sizeof(UInt64));
        memset(begin, 0, count * sizeof(UInt64));
        UInt64 * word_data = words;
        const Key low = min_key;
        for_each_key([&](Key key) ALWAYS_INLINE
        {
            const UInt64 bit = UInt64(key - low);
            word_data[bit / 64] |= 1ULL << (bit % 64);
        });
        size_t added = 0;
        for (size_t w = 0; w < count; ++w)
            added += std::popcount(begin[w]);
        num_keys.fetch_add(added, std::memory_order_relaxed);
    }

    /// Sets the bits of the keys that `for_each_key(add)` passes to `add(key)`, with their repeats. The
    /// caller is the only thread that touches the bitmap. A word is written only for a missing bit, so a key
    /// that is already present costs one load and a predictable branch, and repeats of one key do not wait
    /// for each other's stores.
    template <typename ForEachKey>
    void insert(ForEachKey && for_each_key) requires covers_whole_type
    {
        UInt64 * word_data = words;
        size_t added = 0;
        for_each_key([&](Key key) ALWAYS_INLINE
        {
            UInt64 & word = word_data[key / 64];
            const UInt64 mask = 1ULL << (key % 64);
            if (!(word & mask))
            {
                word |= mask;
                ++added;
            }
        });
        num_keys.fetch_add(added, std::memory_order_relaxed);
    }

    /// Adds the keys of `other`, a bitmap of every value of `Key` too.
    void merge(const BitmapSet & other) requires covers_whole_type
    {
        size_t rows = 0;
        for (size_t w = 0; w < num_words; ++w)
        {
            words[w] |= other.words[w];
            rows += std::popcount(words[w]);
        }
        num_keys.store(rows, std::memory_order_relaxed);
    }

    /// Sets `found[i]` to whether the set has `keys[i]`.
    void containsBatch(std::span<const Key> keys, std::span<UInt8> found) const
    {
        chassert(found.size() == keys.size());
        UInt8 * __restrict result = found.data();
        const Key * __restrict values = keys.data();
        const size_t size = keys.size();
        if constexpr (covers_whole_type)
        {
            const UInt64 * __restrict word_data = words;
            for (size_t i = 0; i < size; ++i)
                result[i] = (word_data[values[i] / 64] >> (values[i] % 64)) & 1;
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
            {
                if (prefetch && i + prefetch_distance < size)
                {
                    const UInt64 ahead = UInt64(common::subIgnoreOverflow(values[i + prefetch_distance], min_key));
                    __builtin_prefetch(words + std::min(ahead, last_bit) / 64);
                }
                /// A value outside the range reads the first word and gives 0. A value below the range wraps
                /// around to a bit past it.
                const UInt64 bit = UInt64(common::subIgnoreOverflow(values[i], min_key));
                const bool inside = bit <= last_bit;
                const UInt64 position = inside ? bit : 0;
                result[i] = inside & ((words[position / 64] >> (position % 64)) & 1);
            }
        }
    }

    [[nodiscard]] size_t size() const { return num_keys.load(std::memory_order_relaxed); }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return num_words * sizeof(UInt64); }

    /// Calls `function(key)` for every key, each once, in ascending order.
    template <typename Function>
    void forEachValue(Function && function) const
    {
        for (size_t w = 0; w < num_words; ++w)
            for (UInt64 word = words[w]; word; word &= word - 1)
                function(static_cast<Key>(min_key + Key(w * 64 + std::countr_zero(word))));
    }

private:
    /// The values from `min_key` to `min_key + last_bit`.
    struct Range
    {
        Key min_key;
        UInt64 last_bit;
    };

    explicit BitmapSet(Range range)
        : min_key(range.min_key)
        , last_bit(range.last_bit)
        , num_words(last_bit / 64 + 1)
        , memory(num_words)
        , words(memory.data())
        , prefetch(num_words * sizeof(UInt64) > getL2CacheSize())
    {
    }

    /// Lookups prefetch the word of the key this many places ahead when the bitmap is larger than L2.
    static constexpr size_t prefetch_distance = 16;

    const Key min_key;
    const UInt64 last_bit;
    const size_t num_words;
    DB::PODArray<UInt64> memory;
    UInt64 * const words;
    const bool prefetch;

    /// The number of keys. Threads that fill different bits at the same time add to it (see `fillBits`).
    std::atomic<size_t> num_keys{0};
};
