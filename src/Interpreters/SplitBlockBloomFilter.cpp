#include <Interpreters/SplitBlockBloomFilter.h>

#include <base/defines.h>
#include <base/sanitizer_defs.h>
#include <base/simd.h>
#include <Common/Exception.h>

#include <algorithm>
#include <bit>
#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

using Block = SplitBlockBloomFilter::Block;

static_assert(sizeof(Block) == sizeof(UInt32x8));

/// Odd constants, one per word: a word takes its bit from the top 5 bits of the product with the low half of the hash.
constexpr UInt32x8 SALTS = {0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU, 0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};

constexpr size_t PREFETCH_DISTANCE = 32;

/// Scales the hash to the block count without a division. The product is 128-bit so that it cannot wrap, as the class
/// guarantee requires.
ALWAYS_INLINE size_t blockIndex(UInt64 hash, size_t num_blocks)
{
    return static_cast<size_t>((static_cast<unsigned __int128>(hash) * num_blocks) >> 64);
}

ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW void insertIntoBlock(Block & block, UInt64 hash)
{
    const UInt32x8 one = UInt32x8{} + 1;
    UInt32x8 words;
    __builtin_memcpy(&words, &block, sizeof(words));
    words |= one << ((static_cast<UInt32>(hash) * SALTS) >> 27);
    __builtin_memcpy(&block, &words, sizeof(words));
}

ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW bool blockContains(const Block & block, UInt64 hash)
{
    const UInt32x8 one = UInt32x8{} + 1;
    UInt32x8 words;
    __builtin_memcpy(&words, &block, sizeof(words));
    const UInt32x8 mask = one << ((static_cast<UInt32>(hash) * SALTS) >> 27);
    return __builtin_reduce_or(mask & ~words) == 0;
}

}

size_t SplitBlockBloomFilter::blocksForBytes(size_t bytes)
{
    return std::max<size_t>(1, bytes / sizeof(Block));
}

SplitBlockBloomFilter::SplitBlockBloomFilter(size_t bytes)
    : blocks(blocksForBytes(bytes))
{
}

SplitBlockBloomFilter::SplitBlockBloomFilter(size_t bytes, Uninitialized)
    : blocks(blocksForBytes(bytes), boost::container::default_init)
{
}

void SplitBlockBloomFilter::clearBlocks(size_t begin, size_t end)
{
    std::fill(blocks.begin() + begin, blocks.begin() + end, Block{});
}

void SplitBlockBloomFilter::insertHashes(const UInt64 * hashes, size_t count)
{
    Block * data = blocks.data();
    const size_t num_blocks = blocks.size();
    size_t i = 0;
    if constexpr (PREFETCH_DISTANCE > 0)
    {
        for (; i + PREFETCH_DISTANCE < count; ++i)
        {
            __builtin_prefetch(&data[blockIndex(hashes[i + PREFETCH_DISTANCE], num_blocks)], /*rw=*/1);
            insertIntoBlock(data[blockIndex(hashes[i], num_blocks)], hashes[i]);
        }
    }
    for (; i < count; ++i)
        insertIntoBlock(data[blockIndex(hashes[i], num_blocks)], hashes[i]);
}

size_t SplitBlockBloomFilter::findHashes(const UInt64 * hashes, size_t count, UInt8 * out_mask) const
{
    const Block * data = blocks.data();
    const size_t num_blocks = blocks.size();
    size_t found_count = 0;
    size_t i = 0;
    if constexpr (PREFETCH_DISTANCE > 0)
    {
        for (; i + PREFETCH_DISTANCE < count; ++i)
        {
            __builtin_prefetch(&data[blockIndex(hashes[i + PREFETCH_DISTANCE], num_blocks)]);
            const bool found = blockContains(data[blockIndex(hashes[i], num_blocks)], hashes[i]);
            out_mask[i] = found;
            found_count += found;
        }
    }
    for (; i < count; ++i)
    {
        const bool found = blockContains(data[blockIndex(hashes[i], num_blocks)], hashes[i]);
        out_mask[i] = found;
        found_count += found;
    }
    return found_count;
}

SplitBlockBloomFilter SplitBlockBloomFilter::halved() const
{
    if (blocks.empty() || blocks.size() % 2 != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot halve a Bloom filter of {} blocks", blocks.size());

    SplitBlockBloomFilter result(getFilterSizeBytes() / 2, Uninitialized{});
    for (size_t block = 0; block < result.blocks.size(); ++block)
        for (size_t word = 0; word < 8; ++word)
            result.blocks[block].words[word] = blocks[2 * block].words[word] | blocks[2 * block + 1].words[word];
    return result;
}

size_t SplitBlockBloomFilter::countSetBits() const
{
    size_t bits = 0;
    for (const auto & block : blocks)
        for (UInt32 word : block.words)
            bits += std::popcount(word);
    return bits;
}

double SplitBlockBloomFilter::ratioOfSetBits() const
{
    return static_cast<double>(countSetBits()) / static_cast<double>(getFilterSizeBytes() * 8);
}

/// A key sets 8 of the 256 bits of one block, so a bit stays clear with probability about `exp(-keys / (32 * blocks))`.
double SplitBlockBloomFilter::estimateInsertedKeys(double ratio_of_set_bits) const
{
    return -32 * static_cast<double>(blocks.size()) * std::log1p(-ratio_of_set_bits);
}

void SplitBlockBloomFilter::mergeFrom(const SplitBlockBloomFilter & source)
{
    if (blocks.size() != source.blocks.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Cannot merge Bloom Filters of different sizes: {} and {}",
            getFilterSizeBytes(),
            source.getFilterSizeBytes());

    for (size_t block = 0; block < blocks.size(); ++block)
        for (size_t word = 0; word < 8; ++word)
            blocks[block].words[word] |= source.blocks[block].words[word];
}

}
