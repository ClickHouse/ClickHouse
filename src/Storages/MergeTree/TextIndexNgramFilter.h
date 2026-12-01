#pragma once

#include <base/types.h>

#include <absl/container/flat_hash_map.h>

#include <string_view>
#include <type_traits>
#include <vector>

namespace DB
{

class ColumnString;
class ReadBuffer;
class WriteBuffer;

/// Maps the byte n-grams of the dictionary tokens, folded to 64 symbols ignoring ASCII case, to the dictionary blocks holding them.
template <size_t ngram_size>
class TextIndexNgramFilter
{
    static_assert(ngram_size >= 2 && ngram_size <= 5, "The key of an n-gram takes 6 bits per byte and must fit 32 bits");

public:
    static constexpr size_t NUM_KEYS = 1ULL << (6 * ngram_size);

    /// Takes the tokens of the dictionary blocks in increasing block order.
    class Builder
    {
    public:
        Builder();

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

        /// A table over all keys while it takes at most a megabyte, a hash map for longer n-grams.
        static constexpr bool HAS_SLOT_TABLE = NUM_KEYS <= (1 << 18);
        using SlotOfKey = std::conditional_t<HAS_SLOT_TABLE, std::vector<UInt32>, absl::flat_hash_map<UInt32, UInt32>>;

        UInt32 & slotOf(UInt32 key);

        SlotOfKey slot_of_key;
        std::vector<UInt32> key_of_slot;
        std::vector<Blocks> blocks_of_slot;
    };

    /// Bitset of the blocks holding every n-gram of one of `literals`; a literal shorter than `ngram_size` selects all blocks.
    std::vector<UInt64> candidateBlocks(const std::vector<std::string_view> & literals) const;

    size_t numBlocks() const { return num_blocks; }
    size_t memoryUsageBytes() const;

    void serialize(WriteBuffer & ostr) const;
    static TextIndexNgramFilter deserialize(ReadBuffer & istr, size_t num_blocks);

private:
    struct Entry
    {
        UInt32 cardinality;
        size_t offset;
    };

    explicit TextIndexNgramFilter(size_t num_blocks_);

    bool isDense(size_t cardinality) const;
    void addKey(UInt32 key, const typename Builder::Blocks & blocks);
    void intersect(const Entry & entry, std::vector<UInt64> & blocks, std::vector<UInt64> & scratch) const;

    size_t num_blocks = 0;
    size_t num_words = 0;
    std::vector<UInt32> keys;
    std::vector<Entry> entries;
    std::vector<UInt64> dense_blocks;
    std::vector<UInt32> sparse_blocks;
};

extern template class TextIndexNgramFilter<3>;

using TextIndexTrigramFilter = TextIndexNgramFilter<3>;

}
