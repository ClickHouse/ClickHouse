#include <Storages/MergeTree/TextIndexNgramFilter.h>

#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <numeric>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr UInt32 NO_SLOT = std::numeric_limits<UInt32>::max();
constexpr size_t MAX_SLOT_TABLE_SIZE = 1 << 18;

size_t numKeys(size_t ngram_size)
{
    return 1ULL << (6 * ngram_size);
}

/// 1-10 for digits, 11-36 for ASCII letters ignoring case, 37-63 for all other bytes.
UInt32 foldByte(char c)
{
    if (isNumericASCII(c))
        return 1 + (c - '0');
    if (isAlphaASCII(c))
        return 11 + (toLowerIfAlphaASCII(c) - 'a');
    return 37 + static_cast<UInt8>(c) % 27;
}

/// Calls `callback` with the key of each n-gram of `text` until it returns false.
template <typename Callback>
void forEachNgramKey(std::string_view text, size_t ngram_size, Callback && callback)
{
    const auto mask = static_cast<UInt32>(numKeys(ngram_size) - 1);
    UInt32 key = 0;
    for (size_t pos = 0; pos < text.size(); ++pos)
    {
        key = ((key << 6) | foldByte(text[pos])) & mask;
        if (pos + 1 >= ngram_size && !callback(key))
            return;
    }
}

}

TextIndexNgramFilter::Builder::Builder(size_t ngram_size_)
    : ngram_size(ngram_size_)
{
    if (ngram_size < MIN_NGRAM_SIZE || ngram_size > MAX_NGRAM_SIZE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index n-gram filter supports n-grams of {} to {} bytes, but got {}",
            MIN_NGRAM_SIZE, MAX_NGRAM_SIZE, ngram_size);

    if (numKeys(ngram_size) <= MAX_SLOT_TABLE_SIZE)
        slot_table.assign(numKeys(ngram_size), NO_SLOT);
}

UInt32 & TextIndexNgramFilter::Builder::slotOf(UInt32 key)
{
    if (!slot_table.empty())
        return slot_table[key];
    return slot_map.try_emplace(key, NO_SLOT).first->second;
}

void TextIndexNgramFilter::Builder::addKeyBlock(UInt32 key, UInt32 block)
{
    UInt32 & slot = slotOf(key);
    if (slot == NO_SLOT)
    {
        slot = static_cast<UInt32>(key_of_slot.size());
        key_of_slot.push_back(key);
        blocks_of_slot.emplace_back();
    }

    auto & blocks = blocks_of_slot[slot];
    const size_t word = block / 64;
    if (!blocks.bits.empty())
    {
        if (blocks.bits.size() <= word)
            blocks.bits.resize(word + 1, 0);
        blocks.bits[word] |= 1ULL << (block % 64);
        return;
    }

    auto & numbers = blocks.numbers;
    chassert(numbers.empty() || numbers.back() <= block);
    if (!numbers.empty() && numbers.back() == block)
        return;

    numbers.push_back(block);
    if (numbers.size() * sizeof(UInt32) > (word + 1) * sizeof(UInt64))
    {
        blocks.bits.resize(word + 1, 0);
        for (UInt32 number : numbers)
            blocks.bits[number / 64] |= 1ULL << (number % 64);
        std::vector<UInt32>().swap(numbers);
    }
}

void TextIndexNgramFilter::Builder::addToken(size_t block, std::string_view token)
{
    if (block > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Text index n-gram filter supports at most {} dictionary blocks", std::numeric_limits<UInt32>::max());

    const auto block_number = static_cast<UInt32>(block);
    forEachNgramKey(token, ngram_size, [&](UInt32 key)
    {
        addKeyBlock(key, block_number);
        return true;
    });
}

void TextIndexNgramFilter::Builder::addBlock(size_t block, const ColumnString & tokens)
{
    for (size_t i = 0; i < tokens.size(); ++i)
        addToken(block, tokens.getDataAt(i));
}

TextIndexNgramFilter TextIndexNgramFilter::Builder::build(size_t num_dictionary_blocks) &&
{
    std::vector<UInt32> slots(key_of_slot.size());
    std::iota(slots.begin(), slots.end(), 0);
    std::ranges::sort(slots, {}, [&](UInt32 slot) { return key_of_slot[slot]; });

    TextIndexNgramFilter filter(ngram_size, num_dictionary_blocks);
    for (UInt32 slot : slots)
    {
        const auto & blocks = blocks_of_slot[slot];
        /// The last word of a bitset holds its last block.
        const size_t last_block = blocks.bits.empty()
            ? blocks.numbers.back()
            : (blocks.bits.size() - 1) * 64 + 63 - std::countl_zero(blocks.bits.back());
        if (last_block >= num_dictionary_blocks)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index n-gram filter got block {} of a dictionary with {} blocks", last_block, num_dictionary_blocks);
        filter.addKey(key_of_slot[slot], blocks);
    }
    return filter;
}

TextIndexNgramFilter::TextIndexNgramFilter(size_t ngram_size_, size_t num_blocks_)
    : ngram_size(ngram_size_)
    , num_blocks(num_blocks_)
    , num_words(num_blocks_ / 64 + (num_blocks_ % 64 != 0))
{
}

bool TextIndexNgramFilter::isDense(size_t cardinality) const
{
    return cardinality * sizeof(UInt32) >= num_words * sizeof(UInt64);
}

void TextIndexNgramFilter::addKey(UInt32 key, const Builder::Blocks & blocks)
{
    size_t cardinality = blocks.numbers.size();
    for (UInt64 bits : blocks.bits)
        cardinality += std::popcount(bits);

    Entry entry{static_cast<UInt32>(cardinality), 0};
    if (isDense(cardinality))
    {
        entry.offset = dense_blocks.size();
        dense_blocks.resize(dense_blocks.size() + num_words, 0);
        for (UInt32 block : blocks.numbers)
            dense_blocks[entry.offset + block / 64] |= 1ULL << (block % 64);
        std::ranges::copy(blocks.bits, dense_blocks.begin() + entry.offset);
    }
    else
    {
        entry.offset = sparse_blocks.size();
        sparse_blocks.insert(sparse_blocks.end(), blocks.numbers.begin(), blocks.numbers.end());
        for (size_t word = 0; word < blocks.bits.size(); ++word)
            for (UInt64 bits = blocks.bits[word]; bits; bits &= bits - 1)
                sparse_blocks.push_back(static_cast<UInt32>(word * 64 + std::countr_zero(bits)));
    }
    keys.push_back(key);
    entries.push_back(entry);
}

void TextIndexNgramFilter::intersect(const Entry & entry, std::vector<UInt64> & blocks, std::vector<UInt64> & scratch) const
{
    if (isDense(entry.cardinality))
    {
        for (size_t word = 0; word < num_words; ++word)
            blocks[word] &= dense_blocks[entry.offset + word];
        return;
    }

    std::ranges::fill(scratch, 0);
    for (size_t i = 0; i < entry.cardinality; ++i)
    {
        const UInt32 block = sparse_blocks[entry.offset + i];
        scratch[block / 64] |= blocks[block / 64] & (1ULL << (block % 64));
    }
    blocks.swap(scratch);
}

std::vector<UInt64> TextIndexNgramFilter::candidateBlocks(const std::vector<std::string_view> & literals) const
{
    std::vector<UInt64> result(num_words, 0);
    std::vector<UInt64> literal_blocks(num_words);
    std::vector<UInt64> scratch(num_words);

    for (const auto & literal : literals)
    {
        std::ranges::fill(literal_blocks, ~0ULL);
        if (num_blocks % 64 != 0)
            literal_blocks.back() = (1ULL << (num_blocks % 64)) - 1;

        bool may_match = true;
        forEachNgramKey(literal, ngram_size, [&](UInt32 key)
        {
            const auto it = std::ranges::lower_bound(keys, key);
            may_match = it != keys.end() && *it == key;
            if (may_match)
                intersect(entries[it - keys.begin()], literal_blocks, scratch);
            return may_match;
        });

        if (may_match)
        {
            for (size_t word = 0; word < num_words; ++word)
                result[word] |= literal_blocks[word];
        }
    }

    return result;
}

size_t TextIndexNgramFilter::memoryUsageBytes() const
{
    return keys.capacity() * sizeof(UInt32) + entries.capacity() * sizeof(Entry) + dense_blocks.capacity() * sizeof(UInt64)
        + sparse_blocks.capacity() * sizeof(UInt32);
}

/// Per n-gram in key order: the key delta, the number of blocks, then the bitset words or the block deltas, as `isDense` decides.
void TextIndexNgramFilter::serialize(WriteBuffer & ostr) const
{
    writeVarUInt(keys.size(), ostr);

    UInt32 previous_key = 0;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        const auto & entry = entries[i];
        writeVarUInt(keys[i] - previous_key, ostr);
        previous_key = keys[i];
        writeVarUInt(entry.cardinality, ostr);

        if (isDense(entry.cardinality))
        {
            for (size_t word = 0; word < num_words; ++word)
                writeBinaryLittleEndian(dense_blocks[entry.offset + word], ostr);
        }
        else
        {
            UInt32 previous_block = 0;
            for (size_t j = 0; j < entry.cardinality; ++j)
            {
                const UInt32 block = sparse_blocks[entry.offset + j];
                writeVarUInt(block - previous_block, ostr);
                previous_block = block;
            }
        }
    }
}

TextIndexNgramFilter TextIndexNgramFilter::deserialize(ReadBuffer & istr, size_t ngram_size, size_t num_blocks)
{
    if (ngram_size < MIN_NGRAM_SIZE || ngram_size > MAX_NGRAM_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Text index n-gram filter has n-grams of {} bytes, but supports {} to {}",
            ngram_size, MIN_NGRAM_SIZE, MAX_NGRAM_SIZE);

    if (num_blocks > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Text index n-gram filter cannot cover a dictionary with {} blocks", num_blocks);

    TextIndexNgramFilter filter(ngram_size, num_blocks);
    const size_t max_keys = numKeys(ngram_size);

    UInt64 num_keys = 0;
    readVarUInt(num_keys, istr);
    if (num_keys > max_keys)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Text index n-gram filter has {} n-grams, but at most {} exist", num_keys, max_keys);

    UInt64 key = 0;
    for (size_t i = 0; i < num_keys; ++i)
    {
        UInt64 key_delta = 0;
        readVarUInt(key_delta, istr);
        if (key_delta == 0 || key_delta >= max_keys - key)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Text index n-gram filter has an invalid n-gram {} after n-gram {}", key_delta, key);
        key += key_delta;

        UInt64 cardinality = 0;
        readVarUInt(cardinality, istr);
        if (cardinality == 0 || cardinality > num_blocks)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Text index n-gram filter has n-gram {} in {} blocks of a dictionary with {} blocks", key, cardinality, num_blocks);

        Entry entry{static_cast<UInt32>(cardinality), 0};
        if (filter.isDense(cardinality))
        {
            entry.offset = filter.dense_blocks.size();
            filter.dense_blocks.resize(filter.dense_blocks.size() + filter.num_words);

            size_t num_set_bits = 0;
            for (size_t word = 0; word < filter.num_words; ++word)
            {
                UInt64 bits = 0;
                readBinaryLittleEndian(bits, istr);
                filter.dense_blocks[entry.offset + word] = bits;
                num_set_bits += std::popcount(bits);
            }

            const bool has_bits_after_last_block = num_blocks % 64 != 0 && (filter.dense_blocks.back() >> (num_blocks % 64)) != 0;
            if (has_bits_after_last_block || num_set_bits != cardinality)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Text index n-gram filter has an invalid bitset of blocks for n-gram {}", key);
        }
        else
        {
            entry.offset = filter.sparse_blocks.size();

            UInt64 block = 0;
            for (size_t j = 0; j < cardinality; ++j)
            {
                UInt64 block_delta = 0;
                readVarUInt(block_delta, istr);
                if ((j > 0 && block_delta == 0) || block_delta >= num_blocks - block)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Text index n-gram filter has an invalid block list for n-gram {}", key);
                block += block_delta;
                filter.sparse_blocks.push_back(static_cast<UInt32>(block));
            }
        }

        filter.keys.push_back(static_cast<UInt32>(key));
        filter.entries.push_back(entry);
    }

    return filter;
}

}
