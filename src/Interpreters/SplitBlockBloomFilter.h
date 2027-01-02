#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/AllocatorWithMemoryTracking.h>

#include <boost/container/vector.hpp>

#include <bit>
#include <span>
#include <utility>

namespace DB
{

/// A Bloom filter made of 32-byte blocks. A key sets one bit in each of the 8 words of the block that its hash
/// selects, so a lookup reads one block.
///
/// Hash `h` selects block `h * getBlockCount() / 2^64`, rounded down: the blocks cut the hash range into equal intervals,
/// in order. So with a multiple of `partitions` blocks, the hashes of a `partitionOf` partition select only the blocks of
/// its `blockRangeOfPartition`, and builders can insert different partitions concurrently. `halved` relies on it too: a
/// hash that selected block `2b` or `2b + 1` selects block `b`.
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
    /// Clear each range with `clearBlocks`, or overwrite it, before inserting into or reading it.
    SplitBlockBloomFilter(size_t bytes, Uninitialized);

    void clearBlocks(size_t begin, size_t end);

    void insertHashes(const UInt64 * hashes, size_t count);
    /// Writes 1 for the hashes that may have been inserted and 0 for the others; returns the number of 1s.
    size_t findHashes(const UInt64 * hashes, size_t count, UInt8 * out_mask) const;

    void mergeFrom(const SplitBlockBloomFilter & source);

    /// Requires an even block count. Halving maps each pair of adjacent blocks to one block, preserving every inserted key.
    [[nodiscard]] SplitBlockBloomFilter halved() const;

    /// The top `log2(partitions)` bits of `hash`. `partitions` must be a power of two greater than 1.
    static size_t partitionOf(UInt64 hash, size_t partitions)
    {
        chassert(partitions > 1 && std::has_single_bit(partitions));
        return hash >> (64 - std::countr_zero(partitions));
    }

    /// Returns the first and the end block of `partition`. Requires a multiple of `partitions` blocks.
    [[nodiscard]] std::pair<size_t, size_t> blockRangeOfPartition(size_t partition, size_t partitions) const
    {
        chassert(blocks.size() % partitions == 0);
        const size_t blocks_per_partition = blocks.size() / partitions;
        return {partition * blocks_per_partition, (partition + 1) * blocks_per_partition};
    }

    [[nodiscard]] size_t countSetBits() const;
    [[nodiscard]] double ratioOfSetBits() const;
    /// Estimates how many distinct keys were inserted from `ratio_of_set_bits`, the result of `ratioOfSetBits`.
    /// Infinite when every bit is set.
    [[nodiscard]] double estimateInsertedKeys(double ratio_of_set_bits) const;

    [[nodiscard]] size_t getFilterSizeBytes() const { return blocks.size() * sizeof(Block); }
    [[nodiscard]] size_t getBlockCount() const { return blocks.size(); }
    [[nodiscard]] std::span<const Block> getBlocks() const { return blocks; }
    [[nodiscard]] std::span<Block> getBlocks() { return blocks; }

private:
    boost::container::vector<Block, AllocatorWithMemoryTracking<Block>> blocks;
};

}
