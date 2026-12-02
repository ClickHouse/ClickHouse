#pragma once

#include <base/types.h>

#include <absl/container/flat_hash_map.h>

#include <string_view>
#include <vector>

namespace DB
{

class ColumnString;
class ReadBuffer;
class WriteBuffer;

/// Maps the byte n-grams of the dictionary tokens, folded to 64 symbols ignoring ASCII case, to the dictionary blocks holding them.
class TextIndexNgramFilter
{
public:
    /// The key of an n-gram takes 6 bits per byte and must fit 32 bits.
    static constexpr size_t MIN_NGRAM_SIZE = 2;
    static constexpr size_t MAX_NGRAM_SIZE = 5;

    /// Takes the tokens of the dictionary blocks in increasing block order.
    class Builder
    {
    public:
        explicit Builder(size_t ngram_size_);

        void addToken(size_t block, std::string_view token);
        void addBlock(size_t block, const ColumnString & tokens);

        TextIndexNgramFilter build(size_t num_dictionary_blocks) &&;

    private:
        friend class TextIndexNgramFilter;

        /// The blocks of an n-gram as numbers, or as a bitset once that takes less memory.
        struct Blocks
        {
            std::vector<UInt32> numbers;
            std::vector<UInt64> bits;
        };

        UInt32 & slotOf(UInt32 key);
        void addKeyBlock(UInt32 key, UInt32 block);

        size_t ngram_size;
        /// A table over all keys while it takes at most a megabyte, otherwise a hash map.
        std::vector<UInt32> slot_table;
        absl::flat_hash_map<UInt32, UInt32> slot_map;
        std::vector<UInt32> key_of_slot;
        std::vector<Blocks> blocks_of_slot;
    };

    /// Bitset of the blocks holding every n-gram of one of `literals`; a literal shorter than an n-gram selects all blocks.
    std::vector<UInt64> candidateBlocks(const std::vector<std::string_view> & literals) const;

    size_t ngramSize() const { return ngram_size; }
    size_t numBlocks() const { return num_blocks; }
    size_t memoryUsageBytes() const;

    void serialize(WriteBuffer & ostr) const;
    static TextIndexNgramFilter deserialize(ReadBuffer & istr, size_t ngram_size, size_t num_blocks);

private:
    struct Entry
    {
        UInt32 cardinality;
        size_t offset;
    };

    TextIndexNgramFilter(size_t ngram_size_, size_t num_blocks_);

    bool isDense(size_t cardinality) const;
    void addKey(UInt32 key, const Builder::Blocks & blocks);
    void intersect(const Entry & entry, std::vector<UInt64> & blocks, std::vector<UInt64> & scratch) const;

    size_t ngram_size = 0;
    size_t num_blocks = 0;
    size_t num_words = 0;
    std::vector<UInt32> keys;
    std::vector<Entry> entries;
    std::vector<UInt64> dense_blocks;
    std::vector<UInt32> sparse_blocks;
};

}
