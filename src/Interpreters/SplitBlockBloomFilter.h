#pragma once

#include <base/types.h>
#include <Common/AllocatorWithMemoryTracking.h>

#include <boost/container/vector.hpp>

namespace DB
{

/// A Bloom filter made of 32-byte blocks. A key sets one bit in each of the 8 words of the block that its hash
/// selects, so a lookup reads one block.
class SplitBlockBloomFilter
{
public:
    struct alignas(32) Block
    {
        UInt32 words[8];
    };

    static constexpr size_t BITS_PER_KEY = 8;

    /// `bytes` rounded down to whole blocks, at least one.
    static size_t blocksForBytes(size_t bytes);

    explicit SplitBlockBloomFilter(size_t bytes);

    struct Uninitialized
    {
    };
    /// Allocates uninitialized blocks. Call `clearBlocks` on each range before inserting into or reading it.
    SplitBlockBloomFilter(size_t bytes, Uninitialized);

    void clearBlocks(size_t begin, size_t end);

    void insertHashes(const UInt64 * hashes, size_t count);
    /// Writes 1 for the hashes that may have been inserted and 0 for the others; returns the number of 1s.
    size_t findHashes(const UInt64 * hashes, size_t count, UInt8 * out_mask) const;

    void mergeFrom(const SplitBlockBloomFilter & source);

    /// Requires an even block count. Halving maps each pair of adjacent blocks to one block, preserving every inserted key.
    [[nodiscard]] SplitBlockBloomFilter halved() const;

    [[nodiscard]] size_t countSetBits() const;

    [[nodiscard]] size_t getFilterSizeBytes() const { return blocks.size() * sizeof(Block); }
    [[nodiscard]] size_t getBlockCount() const { return blocks.size(); }

private:
    boost::container::vector<Block, AllocatorWithMemoryTracking<Block>> blocks;
};

}
