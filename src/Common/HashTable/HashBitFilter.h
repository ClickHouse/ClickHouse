#pragma once

#include <base/getL2CacheSize.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>

#include <algorithm>
#include <bit>


/// A filter in front of the cells of a hash table, a Bloom filter with one hash function: of a filter of
/// `bits` bits, bit `topHashBits(hash, log2(bits))` is set for the hash of every key that it holds. The
/// filter fits half of the second-level cache, so a lookup of an absent key mostly reads one bit in the cache
/// instead of cells that are in memory, or crowded in a table that could not grow.
///
/// For example, a table of 100K keys in 256K cells of 8 bytes, 2 MiB, gets a filter of 1M bits, 128 KiB. A
/// probe of an absent key then reads its cell only when its bit is set, for about one absent key in ten.
class HashBitFilter
{
public:
    /// Returns the bits of the filter in front of a table of `num_cells` cells: a power of two, or 0 for no
    /// filter. The filter takes up to `max_bits_per_cell` bits per cell within half of the second-level
    /// cache, and is left out with fewer than `min_bits_per_cell` bits per cell, so a table of more than a
    /// few million cells gets none, or with fewer than `min_bits` bits.
    static size_t chooseBits(size_t num_cells, size_t min_bits)
    {
        const size_t bits = std::min(std::bit_floor(getL2CacheSize() / 2 * 8), std::bit_floor(num_cells * max_bits_per_cell));
        if (bits < num_cells * min_bits_per_cell || bits < std::max<size_t>(min_bits, 64))
            return 0;
        return bits;
    }

    /// A filter of `bits` bits, a power of two of at least 64, all clear.
    explicit HashBitFilter(size_t bits)
        : bits_log2(std::countr_zero(bits))
    {
        words.resize_fill(bits / 64, 0);
    }

    [[nodiscard]] size_t allocatedBytes() const { return words.allocated_bytes(); }

    /// Sets the bit of a key whose hash is `hash`. Threads may set bits at the same time only in different
    /// words: the keys whose hashes share their top `log2(bits) - 6` bits set bits of one word.
    void set(UInt64 hash)
    {
        const size_t bit = topHashBits(hash, bits_log2);
        words[bit / 64] |= 1ULL << (bit % 64);
    }

    /// Whether the filter has the bit of a key whose hash is `hash`.
    [[nodiscard]] bool passes(UInt64 hash) const
    {
        const size_t bit = topHashBits(hash, bits_log2);
        return (words[bit / 64] >> (bit % 64)) & 1;
    }

private:
    /// The filter takes up to this many bits per cell, 8 per key in a table at half fill.
    static constexpr size_t max_bits_per_cell = 4;
    /// A filter of fewer bits per cell passes too many probes of absent keys.
    static constexpr size_t min_bits_per_cell = 2;

    size_t bits_log2 = 0;
    /// The filter is small, so it comes from the allocator of the process, which keeps its pages between
    /// queries.
    DB::PODArray<UInt64> words;
};
