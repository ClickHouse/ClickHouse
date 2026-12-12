#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>

#include <bit>


/// A filter in front of the cells of a hash table, a Bloom filter with one hash function: of a filter of
/// `bits` bits, bit `topHashBits(hash, log2(bits))` is set for the hash of every key that it holds. A lookup
/// of an absent key reads one bit, and the cells only when the bit is set.
class HashBitFilter
{
public:
    /// A filter of `bits` bits, a power of two of at least 64, all clear.
    explicit HashBitFilter(size_t bits)
        : bits_log2(std::countr_zero(bits))
    {
        chassert(std::has_single_bit(bits) && bits >= 64);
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
    size_t bits_log2 = 0;

    /// The filter is small, so it comes from the allocator of the process, which keeps its pages between
    /// queries.
    DB::PODArray<UInt64> words;
};
