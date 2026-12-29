#pragma once

#include <Interpreters/SplitBlockBloomFilter.h>
#include <Common/HashTable/HashBitFilter.h>
#include <base/defines.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <bit>
#include <variant>


namespace DB
{

/// A filter of the hashes of the keys in front of a hash table (see `FilteredKeys`), in the form whose test
/// costs least for the size of the table (see `choose`):
/// - a Bloom filter with one hash function (`HashBitFilter`), which sets one bit per key, while it fits half
///   of the second-level cache: a test reads one bit from the cache of its core;
/// - otherwise a split block Bloom filter (`SplitBlockBloomFilter`), which sets eight bits per key in one
///   32-byte block, while it fits `max_block_bytes`, a size that the shared cache of the cores holds: a test
///   reads one block from that cache, and its few false positives spare most reads of a table in memory;
/// - otherwise none, because a filter in memory costs a read as the table does.
///
/// Threads may fill a filter at the same time with the keys of different buckets: keys whose hashes differ
/// in their top `bucket_bits` bits (see `choose`). Such keys set bits in different words or blocks, so the
/// threads need no atomics.
class HashFilter
{
public:
    /// The form of a filter: the bits of a filter of bits or the bytes of a filter of blocks, at most one of
    /// them nonzero. Both are zero for no filter.
    struct Plan
    {
        size_t bits = 0;
        size_t block_bytes = 0;

        explicit operator bool() const { return bits || block_bytes; }
        [[nodiscard]] size_t bytes() const { return bits / 8 + block_bytes; }
    };

    /// The filter of blocks inserts and tests keys in batches of this many, in one call that prefetches their
    /// blocks ahead. The hashes of a batch stay on the stack.
    static constexpr size_t batch_size = 1024;

    /// The hashes that a thread adds (see `add`) until they fill a batch.
    struct Batch
    {
        UInt64 hashes[batch_size]{};
        size_t size = 0;
    };

    /// Returns the form of the filter of a table of `num_keys` keys in `num_cells` cells, which threads fill
    /// with the keys of different buckets of `bucket_bits` bits (see the class comment):
    /// - A filter of bits, when half of the second-level cache holds `min_bits_per_cell` bits per cell,
    ///   because fewer bits pass too many probes of absent keys. It takes a power of two of bits, up to
    ///   `max_bits_per_cell` per cell and half of the cache, and at least a word per bucket.
    /// - Otherwise a filter of blocks of `SplitBlockBloomFilter::BITS_PER_KEY` bits per key, in whole groups
    ///   of a block per bucket, when that fits `max_block_bytes`.
    /// - Otherwise no filter.
    /// For example, a table of 100K keys in 256K cells gets a filter of 1M bits, 128 KiB. A probe of an
    /// absent key then reads its cell only when its bit is set, for about one absent key in ten.
    static Plan choose(size_t num_keys, size_t num_cells, size_t bucket_bits)
    {
        const size_t max_bits = std::bit_floor(getL2CacheSize() / 2 * 8);
        if (num_cells * min_bits_per_cell <= max_bits)
        {
            const size_t bits = std::min(max_bits, std::bit_floor(num_cells * max_bits_per_cell));
            return {.bits = std::max(bits, size_t(64) << bucket_bits)};
        }
        const size_t group_bytes = sizeof(SplitBlockBloomFilter::Block) << bucket_bits;
        const size_t key_bytes = num_keys * SplitBlockBloomFilter::BITS_PER_KEY / 8;
        const size_t block_bytes = (key_bytes + group_bytes - 1) / group_bytes * group_bytes;
        if (block_bytes > max_block_bytes)
            return {};
        return {.block_bytes = block_bytes};
    }

    /// An empty filter of the form `plan`. The caller guarantees that the plan has a form.
    explicit HashFilter(Plan plan)
        : filter(makeFilter(plan))
    {
        chassert(plan);
    }

    /// Adds the key whose hash is `hash` through `batch`, the batch of the calling thread. Threads may add
    /// keys at the same time only of different buckets (see the class comment).
    ALWAYS_INLINE void add(Batch & batch, UInt64 hash)
    {
        batch.hashes[batch.size] = hash;
        ++batch.size;
        if (batch.size == batch_size) [[unlikely]]
            flush(batch);
    }

    /// Inserts the hashes of `batch` and empties it.
    void flush(Batch & batch)
    {
        if (auto * bit_filter = std::get_if<HashBitFilter>(&filter))
        {
            for (size_t i = 0; i < batch.size; ++i)
                bit_filter->set(batch.hashes[i]);
        }
        else
            std::get<SplitBlockBloomFilter>(filter).insertHashes(batch.hashes, batch.size);
        batch.size = 0;
    }

    /// Lists in `rows` the keys `0 .. count - 1` that `always_passes(i)` passes or that the filter may hold
    /// by their hashes `hash_of(i)`, and returns their number.
    template <typename HashOf, typename AlwaysPasses>
    size_t listPassed(size_t count, HashOf && hash_of, AlwaysPasses && always_passes, UInt32 * rows) const
    {
        size_t num_passed = 0;

        /// A filter of bits tests each key in the loop that lists it.
        if (const auto * bit_filter = std::get_if<HashBitFilter>(&filter))
        {
            for (size_t i = 0; i < count; ++i)
            {
                rows[num_passed] = static_cast<UInt32>(i);
                num_passed += always_passes(i) || bit_filter->passes(hash_of(i));
            }
            return num_passed;
        }

        /// A filter of blocks tests a batch of keys at once, from their hashes.
        const auto & block_filter = std::get<SplitBlockBloomFilter>(filter);
        UInt64 hashes[batch_size];
        UInt8 passed[batch_size];
        for (size_t begin = 0; begin < count; begin += batch_size)
        {
            const size_t end = std::min(count, begin + batch_size);
            for (size_t i = begin; i < end; ++i)
                hashes[i - begin] = hash_of(i);
            block_filter.findHashes(hashes, end - begin, passed);
            for (size_t i = begin; i < end; ++i)
            {
                rows[num_passed] = static_cast<UInt32>(i);
                num_passed += always_passes(i) || passed[i - begin];
            }
        }
        return num_passed;
    }

    [[nodiscard]] size_t allocatedBytes() const
    {
        if (const auto * bit_filter = std::get_if<HashBitFilter>(&filter))
            return bit_filter->allocatedBytes();
        return std::get<SplitBlockBloomFilter>(filter).getFilterSizeBytes();
    }

private:
    using Filter = std::variant<HashBitFilter, SplitBlockBloomFilter>;

    /// A filter of bits takes up to this many bits per cell, 8 per key in a table at half fill.
    static constexpr size_t max_bits_per_cell = 4;

    /// A filter of bits with fewer bits per cell passes too many probes of absent keys.
    static constexpr size_t min_bits_per_cell = 2;

    /// A filter of blocks takes at most this many bytes, which the shared cache of the cores holds.
    static constexpr size_t max_block_bytes = 4 << 20;

    static Filter makeFilter(Plan plan)
    {
        if (plan.bits)
            return Filter(std::in_place_type<HashBitFilter>, plan.bits);
        return Filter(std::in_place_type<SplitBlockBloomFilter>, plan.block_bytes);
    }

    Filter filter;
};

}
