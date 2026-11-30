#pragma once

#include "config.h"

#include <Common/ByteSetLookup.h>
#include <Common/assert_cast.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/StringUtils.h>
#include <Columns/IColumn_fwd.h>
#include <Common/PODArray_fwd.h>
#include <Common/UTF8Helpers.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Functions/sparseGramsImpl.h>
#include <Interpreters/BloomFilter.h>
#include <Interpreters/TokenMasks.h>
#include <base/FnTraits.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <fmt/format.h>

#if USE_JIEBA
#  include <Interpreters/JiebaSegmenter.h>
#endif

namespace DB
{

/// Interface for string parsers.
struct ITokenizer
{
public:
    enum class Type
    {
        SplitByNonAlpha,
        Ngrams,
        SplitByString,
        SplitByRegexp,
        Array,
        SparseGrams,
        AsciiCJK,
        KeyValuePairs,
        RegexpMasked,
#if USE_JIEBA
        Chinese,
#endif
#if USE_ICU
        Icu,
#endif
#if USE_MECAB
        Japanese,
#endif
    };

    ITokenizer() = delete;
    explicit ITokenizer(Type type_) : type(type_) {}
    ITokenizer(const ITokenizer &) = default;

    [[nodiscard]] Type getType() const { return type; }

    /// Mutable state across calls: callers must clone per thread rather than share.
    [[nodiscard]] virtual bool isStateful() const { return false; }

    virtual ~ITokenizer() = default;
    [[nodiscard]] virtual std::unique_ptr<ITokenizer> clone() const = 0;

    /// Returns a formatted description of the tokenizer with arguments.
    [[nodiscard]] virtual String getDescription() const = 0;

    /// Renders a stored token for logs and `EXPLAIN`: double-quoted, with quotes, backslashes and control bytes escaped.
    [[nodiscard]] virtual String formatTokenForLogs(std::string_view token) const;

    [[nodiscard]] virtual const char * getTokenizerName() const = 0;
    [[nodiscard]] virtual const char * getTokenizerExternalName() const = 0;

    /// Fast inplace implementation for regular use.
    /// Gets string (data ptr and len) and start position for extracting next token (state of tokenizer).
    /// Returns false if parsing is finished, otherwise returns true.
    virtual bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const = 0;

    /// Special implementation for creating bloom filter for LIKE function.
    /// It skips unescaped `%` and `_` and supports escaping symbols, but it is less lightweight.
    virtual bool nextInStringLike(const char * data, size_t length, size_t & pos, String & out) const = 0;

    /// Updates Bloom filter from exact-match string filter value
    virtual void stringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter) const = 0;

    /// Filters out tokens excessive for search.
    /// This method is inefficient and should be used only for constants.
    [[nodiscard]] virtual VectorWithMemoryTracking<String> compactTokens(const VectorWithMemoryTracking<String> & tokens) const = 0;

    /// Updates Bloom filter from substring-match string filter value.
    /// An `ITokenizer` implementation may decide to skip certain
    /// tokens depending on whether the substring is a prefix or a suffix.
    virtual void substringToBloomFilter(
        const char * data,
        size_t length,
        BloomFilter & bloom_filter,
        bool is_prefix,
        bool is_suffix) const = 0;

    virtual void stringLikeToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter) const = 0;

    /// Collects copy of tokens into vector. This method is inefficient and should be used only for constants.
    virtual void stringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens) const = 0;

    /// Collects copy of tokens into vector from substring-match string filter value.
    /// An `ITokenizer` implementation may decide to skip certain
    /// tokens depending on whether the substring is a prefix or a suffix.
    /// This method is inefficient and should be used only for constants.
    virtual void substringToTokens(
        const char * data,
        size_t length,
        VectorWithMemoryTracking<String> & tokens,
        bool is_prefix,
        bool is_suffix) const = 0;

    virtual void stringLikeToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens) const = 0;
    [[nodiscard]] virtual bool supportsStringLike() const = 0;

private:
    const Type type;
};

using TokenizerPtr = const ITokenizer *;

template <typename Derived>
class ITokenizerHelper : public ITokenizer
{
protected:
    explicit ITokenizerHelper(Type type_) : ITokenizer(type_) {}

    [[nodiscard]] const char * getTokenizerName() const override { return Derived::getName(); }
    [[nodiscard]] const char * getTokenizerExternalName() const override { return Derived::getExternalName(); }

    [[nodiscard]] std::unique_ptr<ITokenizer> clone() const override
    {
        return std::make_unique<Derived>(*static_cast<const Derived *>(this));
    }

    void stringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter) const override
    {
        size_t cur = 0;
        size_t token_start = 0;
        size_t token_len = 0;

        while (cur < length && static_cast<const Derived *>(this)->nextInString(data, length, cur, token_start, token_len))
            bloom_filter.add(data + token_start, token_len);
    }

    void stringLikeToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter) const override
    {
        size_t cur = 0;
        String token;

        while (cur < length && static_cast<const Derived *>(this)->nextInStringLike(data, length, cur, token))
            bloom_filter.add(token.c_str(), token.size());
    }

    void stringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens) const override
    {
        size_t cur = 0;
        size_t token_start = 0;
        size_t token_len = 0;

        while (cur < length && static_cast<const Derived *>(this)->nextInString(data, length, cur, token_start, token_len))
            tokens.push_back({data + token_start, token_len});
    }

    void stringLikeToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens) const override
    {
        size_t cur = 0;
        String token;

        while (cur < length && static_cast<const Derived *>(this)->nextInStringLike(data, length, cur, token))
            tokens.push_back(token);
    }

    [[nodiscard]] VectorWithMemoryTracking<String> compactTokens(const VectorWithMemoryTracking<String> & tokens) const override
    {
        std::unordered_set<String> unique_tokens(tokens.begin(), tokens.end());
        return VectorWithMemoryTracking<String>(unique_tokens.begin(), unique_tokens.end());
    }
};

/// Parser extracting all ngrams from string.
struct NgramsTokenizer final : public ITokenizerHelper<NgramsTokenizer>
{
    explicit NgramsTokenizer(size_t n_) : ITokenizerHelper(Type::Ngrams), n(n_) {}

    static const char * getName() { return "ngrambf_v1"; }
    static const char * getExternalName() { return "ngrams"; }
    [[nodiscard]] String getDescription() const override { return fmt::format("ngrams({})", n); }

    bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    [[nodiscard]] size_t getN() const { return n; }

    [[nodiscard]] bool supportsStringLike() const override { return true; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    /// Hot-path tokenizer used by the free `forEachToken` (index build, search, the `tokens` function).
    /// Emits the same tokens in the same order as `nextInString`, including a last code point cut off by the end of the string.
    template <Fn<bool(const char *, size_t)> Callback>
    void forEachTokenImpl(const char * __restrict data, size_t length, Callback && callback) const
    {
        /// `begin` is the start of the current n-gram, `last` the start of its n-th code point.
        size_t begin = 0;
        size_t last = 0;
        for (size_t i = 1; i < n; ++i)
        {
            if (last >= length)
                return;
            last += UTF8::seqLength(static_cast<UInt8>(data[last]));
        }

        while (last < length)
        {
            const size_t end = last + UTF8::seqLength(static_cast<UInt8>(data[last]));
            if (callback(data + begin, std::min(end, length) - begin))
                return;
            begin += UTF8::seqLength(static_cast<UInt8>(data[begin]));
            last = end;
        }
    }

private:
    size_t n;
};

namespace detail
{

/// Bit `i` of the result is set iff byte `i` of the `block_length` bytes at `block` is in `separators`.
/// The whole block is read even past the end of the data, which is fine because
/// the data passed to `forEachToken` must be padded from the right with at least 15 bytes.
inline ALWAYS_INLINE UInt32 separatorBits(const ByteSetLookup & separators, const char * block, size_t block_length)
{
#if !defined(MEMORY_SANITIZER) /// MSan cannot see that the bits of the uninitialized padding bytes are discarded
    UInt32 bits = separators.matchBlock(block);
#else
    UInt32 bits = 0;
    for (size_t i = 0; i < block_length; ++i)
        bits |= static_cast<UInt32>(separators.contains(block[i])) << i;
#endif
    return bits & ((1u << block_length) - 1);
}

/// Calls `callback` for every token split by bytes in `separators`.
template <typename Callback>
void forEachTokenSplitByBytes(const ByteSetLookup & separators, const char * __restrict data, size_t length, Callback && callback)
{
    const char * end = data + length;
    const char * token_start = data;

    for (const char * block = data; block < end; block += ByteSetLookup::BLOCK_SIZE)
    {
        const size_t block_length = std::min<size_t>(end - block, ByteSetLookup::BLOCK_SIZE);
        UInt32 separator_bits = separatorBits(separators, block, block_length);

        while (separator_bits != 0)
        {
            const char * separator = block + std::countr_zero(separator_bits);
            separator_bits &= separator_bits - 1;

            if (separator > token_start && callback(token_start, separator - token_start))
                return;

            token_start = separator + 1;
        }
    }

    if (token_start < end)
        callback(token_start, end - token_start);
}

}

/// Parser extracting tokens which consist of alphanumeric ASCII characters or Unicode characters (not necessarily alphanumeric)
struct SplitByNonAlphaTokenizer final : public ITokenizerHelper<SplitByNonAlphaTokenizer>
{
    SplitByNonAlphaTokenizer() : ITokenizerHelper(Type::SplitByNonAlpha) {}

    static const char * getName() { return "tokenbf_v1"; }
    static const char * getExternalName() { return "splitByNonAlpha"; }
    [[nodiscard]] String getDescription() const override { return "splitByNonAlpha"; }

    bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & __restrict pos, String & token) const override;
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    [[nodiscard]] bool supportsStringLike() const override { return true; }

    /// Non-alphanumeric ASCII bytes separate tokens.
    /// Every other byte, including all bytes of UTF-8 sequences, belongs to a token.
    static constexpr ByteSetLookup separator_chars = ByteSetLookup::fromPredicate([](char c)
    {
        return isASCII(c) && !isAlphaNumericASCII(c);
    });

    /// Hot-path tokenizer used by the free `forEachToken`.
    /// Assumes data is padded from the right with at least 15 bytes (as our Columns provide).
    template <Fn<bool(const char *, size_t)> Callback>
    void forEachTokenImpl(const char * __restrict data, size_t length, Callback && callback) const
    {
        detail::forEachTokenSplitByBytes(separator_chars, data, length, callback);
    }
};

/// Parser extracting tokens which are separated by certain strings.
/// Allows to emulate e.g. BigQuery's LOG_ANALYZER.
struct SplitByStringTokenizer final : public ITokenizerHelper<SplitByStringTokenizer>
{
    explicit SplitByStringTokenizer(const std::vector<String> & separators_);

    static const char * getName() { return "splitByString"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override;

    bool nextInString(const char * data, size_t length, size_t & pos, size_t & token_start, size_t & token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    [[nodiscard]] bool supportsStringLike() const override { return false; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    /// Hot-path tokenizer used by the free `forEachToken` (index build, search, the `tokens` function).
    template <Fn<bool(const char *, size_t)> Callback>
    void forEachTokenImpl(const char * __restrict data, size_t length, Callback && callback) const
    {
        if (all_separators_single_byte)
            detail::forEachTokenSplitByBytes(separator_first_bytes, data, length, callback);
        else
            forEachTokenMultiByte(data, length, callback);
    }

    /// Returns the length of the separator that starts at `pos`, or 0 if there is none.
    ALWAYS_INLINE size_t matchSeparator(const char * data, size_t length, size_t pos) const
    {
        if (!separator_first_bytes.contains(data[pos]))
            return 0;

        for (const auto & separator : separators)
        {
            size_t separator_length = separator.size();
            if (pos + separator_length <= length && std::memcmp(data + pos, separator.data(), separator_length) == 0)
                return separator_length;
        }

        return 0;
    }

    [[nodiscard]] const ByteSetLookup & getSeparatorFirstBytes() const { return separator_first_bytes; }
    [[nodiscard]] bool allSeparatorsSingleByte() const { return all_separators_single_byte; }

private:

    /// Walks the string block by block; the candidate bits of a block are the positions holding a possible
    /// first byte of a separator, and only those are verified with `matchSeparator`. A matched separator may
    /// extend past the block: `resume` marks the first byte after it, and candidates before it are skipped.
    template <typename Callback>
    void forEachTokenMultiByte(const char * __restrict data, size_t length, Callback && callback) const
    {
        const char * end = data + length;
        const char * token_start = data;
        const char * block = data;

        while (block < end)
        {
            const size_t block_length = std::min<size_t>(end - block, ByteSetLookup::BLOCK_SIZE);
            UInt32 candidates = detail::separatorBits(separator_first_bytes, block, block_length);
            const char * block_end = block + block_length;
            const char * resume = block;

            while (candidates != 0)
            {
                const char * candidate = block + std::countr_zero(candidates);
                candidates &= candidates - 1;

                if (candidate < resume)
                    continue;

                const size_t separator_length = short_separators.empty() ? matchSeparator(data, length, candidate - data) : matchShortSeparator(candidate, end);
                if (separator_length == 0)
                    continue;

                if (candidate > token_start && callback(token_start, candidate - token_start))
                    return;

                resume = candidate + separator_length;
                token_start = resume;
            }

            block = std::max(block_end, resume);
        }

        if (token_start < end)
            callback(token_start, end - token_start);
    }

    /// Reads 8 bytes at `pos`, which the padding of the data allows.
    ALWAYS_INLINE size_t matchShortSeparator(const char * pos, const char * end) const
    {
        const UInt64 word = unalignedLoadLittleEndian<UInt64>(pos);
        for (const auto & separator : short_separators)
        {
            if (separator.length <= static_cast<size_t>(end - pos) && (word & separator.mask) == separator.bytes)
                return separator.length;
        }
        return 0;
    }

    std::vector<String> separators;
    /// The first bytes of all separators. Only positions holding one of them can start a separator.
    ByteSetLookup separator_first_bytes;
    /// If every separator is a single byte, `separator_first_bytes` is exactly the set of separators.
    bool all_separators_single_byte = false;

    struct ShortSeparator
    {
        UInt64 bytes;
        UInt64 mask;
        size_t length;
    };
    /// Filled only when every separator is at most 8 bytes and not all of them are single bytes.
    std::vector<ShortSeparator> short_separators;
};

/// Parser extracting tokens separated by a regular expression, or - in `match_tokens` mode - tokens
/// that are the regexp's capture group matches themselves. Default mode: tokens are the (non-empty)
/// pieces of text between successive matches, like `splitByRegexp`. `match_tokens` mode: each match
/// contributes at most one token, capture group 1 (or the whole match if the pattern has none);
/// scanning always resumes after the whole match, so matches never overlap.
struct SplitByRegexpTokenizer final : public ITokenizerHelper<SplitByRegexpTokenizer>
{
    explicit SplitByRegexpTokenizer(const String & regexp_, bool match_tokens_ = false);

    static const char * getName() { return "splitByRegexp"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override;

    bool nextInString(const char * data, size_t length, size_t & pos, size_t & token_start, size_t & token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    [[nodiscard]] bool supportsStringLike() const override { return false; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    /// Hot-path tokenizer used by the free `forEachToken` (index build, search, the `tokens` function).
    /// It reuses a single `MatchVec` across all tokens of the string, so - unlike a per-call `nextInString` -
    /// it does not heap-allocate the RE2 match scratch for every emitted token. The buffer is a local, so the
    /// method stays `const` and reentrant.
    template <Fn<bool(const char *, size_t)> Callback>
    void forEachTokenImpl(const char * data, size_t length, Callback && callback) const
    {
        OptimizedRegularExpression::MatchVec matches;
        size_t pos = 0;
        size_t token_start = 0;
        size_t token_length = 0;

        while (pos < length && nextInStringImpl(data, length, pos, token_start, token_length, matches))
            if (callback(data + token_start, token_length))
                return;
    }

private:
    /// Single split step, taking caller-owned RE2 match scratch so the hot path can reuse one buffer.
    /// Dispatches to `nextMatchedToken` when `match_tokens` is set.
    bool nextInStringImpl(
        const char * data, size_t length, size_t & pos, size_t & token_start, size_t & token_length, OptimizedRegularExpression::MatchVec & matches) const;

    /// `match_tokens` mode's split step. Can't reuse `nextRegexpMatch`: it treats an empty leftmost match
    /// as "no further match", which would silently drop every match past the first empty one.
    bool nextMatchedToken(
        const char * data, size_t length, size_t & pos, size_t & token_start, size_t & token_length, OptimizedRegularExpression::MatchVec & matches) const;

    String regexp_str;
    bool match_tokens;
    /// `shared_ptr` (rather than a plain member) so that the tokenizer stays copyable for `clone`, since
    /// `OptimizedRegularExpression` is non-copyable. The compiled regexp is immutable and safe to share.
    std::shared_ptr<OptimizedRegularExpression> regexp;
    /// Index into the RE2 match vector of the span that becomes the token in `match_tokens` mode:
    /// capture group 1 when the pattern has capture groups, otherwise 0 (the whole match).
    /// Loop-invariant, so it is resolved once at construction rather than per match. Unused otherwise.
    /// Declared after `regexp` because it is derived from it.
    size_t token_group;
};

/// Parser doing "no operation". Returns the entire input as a single token.
struct ArrayTokenizer final : public ITokenizerHelper<ArrayTokenizer>
{
    ArrayTokenizer() : ITokenizerHelper(Type::Array) {}

    static const char * getName() { return "array"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override { return getName(); }

    bool nextInString(const char * data, size_t length, size_t & pos, size_t & token_start, size_t & token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    [[nodiscard]] bool supportsStringLike() const override { return false; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;
};

/// Tokenizer for a text index on a `Map(String, String)` column: one token per `(key, value)` pair.
///
///     token = key ‖ value ‖ trailer
///
/// The trailer is `(length(key) << 1) | is_duplicate`, a varint with its bytes reversed so that a reader,
/// which knows only where the token ends, can walk backwards to its start. The key length splits the
/// token back into key and value, so both may hold any byte, unlike a `key=value` separator.
/// `is_duplicate` is 0 for a key's first occurrence in a row and 1 for repetitions; `m['key']` is the first
/// occurrence, so its lookup matches `is_duplicate = 0`. It shares the varint and costs no extra byte.
/// Key first orders tokens by key, then value, so a search for one key reads a single range of tokens,
/// which may also hold longer keys with the same start.
///
/// Tokens are built in `MergeTreeIndexAggregatorText::addDocumentsFromMap`; the methods below throw.
struct KeyValuePairsTokenizer final : public ITokenizerHelper<KeyValuePairsTokenizer>
{
    KeyValuePairsTokenizer() : ITokenizerHelper(Type::KeyValuePairs) {}

    static const char * getName() { return "keyValuePairs"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override { return getName(); }

    /// `out` is cleared first, so a hot loop can reuse one buffer.
    static void encodeToken(std::string_view key, std::string_view value, bool is_duplicate, String & out);
    static void encodeToken(std::string_view key, std::string_view value, bool is_duplicate, PaddedPODArray<UInt8> & out);
    static String encodeToken(std::string_view key, std::string_view value, bool is_duplicate);

    struct DecodedToken
    {
        std::string_view key;
        std::string_view value;
        /// True if key of the token is duplicate in the original Map.
        bool is_duplicate = false;
    };

    /// The inverse of `encodeToken`. The views alias `token`. Throws if the token is not in the pair format.
    static DecodedToken decodeToken(std::string_view token);

    /// A token is a `Map` entry: {"key": "value"}, both parts quoted and escaped like the base rendering.
    [[nodiscard]] String formatTokenForLogs(std::string_view token) const override;

    bool nextInString(const char * data, size_t length, size_t & pos, size_t & token_start, size_t & token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    [[nodiscard]] bool supportsStringLike() const override { return false; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;
};

/// Parser extracting sparse grams (the same as function sparseGrams).
/// See sparseGramsImpl.h for more details.
struct SparseGramsTokenizer final : public ITokenizerHelper<SparseGramsTokenizer>
{
    explicit SparseGramsTokenizer(size_t min_length = 3, size_t max_length = 100, std::optional<size_t> min_cutoff_length_ = std::nullopt);

    static const char * getBloomFilterIndexName() { return "sparse_grams"; }
    static const char * getName() { return "sparseGrams"; }
    static const char * getExternalName() { return getName(); }

    String getDescription() const override;
    bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const override;
    VectorWithMemoryTracking<String> compactTokens(const VectorWithMemoryTracking<String> & tokens) const override;

    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;
    bool supportsStringLike() const override { return true; }
    bool isStateful() const override { return true; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    /// Streams tokens straight to the callback instead of pulling one at a time via `nextInString`.
    /// Emits the same tokens in the same order.
    template <Fn<bool(const char *, size_t)> Callback>
    void forEachTokenImpl(const char * __restrict data, size_t length, Callback && callback) const
    {
        previous_data = data;
        previous_len = length;
        sparse_grams_iterator.set(data, data + length);

        Pos token_begin = nullptr;
        Pos token_end = nullptr;
        while (sparse_grams_iterator.get(token_begin, token_end))
            if (callback(token_begin, static_cast<size_t>(token_end - token_begin)))
                return;

        previous_data = nullptr;
        previous_len = 0;
    }
private:
    size_t min_gram_length;
    size_t max_gram_length;
    std::optional<size_t> min_cutoff_length;
    mutable SparseGramsImpl<true> sparse_grams_iterator;
    mutable const char * previous_data = nullptr;
    mutable size_t previous_len = 0;
};

/// Split text into tokens using Unicode word boundary rules, similar to UAX #29.
/// 1. ASCII Alphanumeric Tokens
///
/// * ASCII letters (`A-Z`, `a-z`) and digits (`0-9`) are accumulated into tokens.
/// * `_` can appear at the **start, middle, or end** of a token, but a token cannot be **only `_` characters**.
///
///   * E.g., `a_b` -> token
///   * `_a` -> token
///   * `__` -> ignored (no alphanumeric)
///
/// 2. Connectors (ASCII only)
///
/// * ASCII `:` (U+003A) connects **letters only**, not digits.
/// * ASCII `.` and `'` connect **letters-letters** or **digits-digits**.
/// * If the connector cannot connect both sides, it is treated as a **token boundary**.
///
/// 3. Unicode / CJK
///
/// * Non-ASCII Unicode characters are **always single-character tokens** (including CJK).
///
/// 4. Token Validity
///
/// * ASCII tokens must contain at least **one ASCII letter or digit** to be valid.
/// * Non-ASCII Unicode characters are valid single-character tokens on their own.
/// * Connectors `_`, `:`, `.`, `'` cannot form a token by themselves.
/// * `_` can start or end the token but must **not be the only character**.
///
/// 5. Stream Processing
///
/// * Tokenization is **stream-based** -- return tokens as soon as they are complete.
/// * ASCII fast path should be taken first for performance.
/// * Only parse Unicode for **non-ASCII characters or stop characters**.
///
/// ---
///
/// Examples
///
/// | Input                    | Output Tokens                         |
/// | ------------------------ | ------------------------------------- |
/// | `a_b a_3 a_ _a __a_b_3_` | `['a_b','a_3','a_','_a','__a_b_3_']`  |
/// | `3_b 3_3 3_ _3 __3_4_3_` | `['3_b','3_3','3_','_3','__3_4_3_']`  |
/// | `a:b a:3 a: :a ::a:b:3:` | `['a:b','a','3','a','a','a:b','3']`   |
/// | `a'b a'3 a' 'a ''a'b'3'` | `['a\'b','a','3','a','a','a\'b','3']` |
/// | `a.b a.3 a. .a ..a.b.3.` | `['a.b','a','3','a','a','a.b','3']`   |
struct AsciiCJKTokenizer final : public ITokenizerHelper<AsciiCJKTokenizer>
{
    explicit AsciiCJKTokenizer()
        : ITokenizerHelper(Type::AsciiCJK)
    {
    }

    static const char * getName() { return "asciiCJK"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override { return getName(); }

    bool nextInString(
        const char * data,
        size_t length,
        size_t & __restrict pos,
        size_t & __restrict token_start,
        size_t & __restrict token_length) const override;

    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;

    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    [[nodiscard]] bool supportsStringLike() const override { return true; }
};

#if USE_JIEBA
/// Parser segmenting Chinese text using the cppjieba library.
/// Two granularities are supported:
///   - "coarse_grained" (default): jieba's standard MP-segmentation result
///   - "fine_grained": jieba's full segmentation (cutAll), enumerating overlapping word candidates
struct ChineseTokenizer final : public ITokenizerHelper<ChineseTokenizer>
{
    explicit ChineseTokenizer(ChineseTokenizationGranularity granularity_)
        : ITokenizerHelper(Type::Chinese)
        , granularity(granularity_)
    {
    }

    static const char * getName() { return "chinese"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override
    {
        return fmt::format("{}({})", getName(), granularity == ChineseTokenizationGranularity::Fine ? "fine_grained" : "coarse_grained");
    }

    bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;
    [[nodiscard]] bool supportsStringLike() const override { return false; }
    /// Hot-path methods bypass `nextInString` and invoke the segmenter directly with
    /// per-call local state. `MergeTreeIndexText` shares one `ChineseTokenizer` between
    /// concurrent aggregators and conditions, so the streaming `nextInString` iterator
    /// (which would have to keep `tokens_cache` between calls) is not safe to use here.
    void stringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter) const override;
    void stringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens) const override;
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    [[nodiscard]] ChineseTokenizationGranularity getGranularity() const { return granularity; }

private:
    ChineseTokenizationGranularity granularity;
};
#endif

#if USE_ICU
/// Tokenizer based on ICU's word break iteration (UAX #29). For scripts without whitespace between
/// words (e.g. Chinese, Japanese, Thai) ICU applies dictionary-based segmentation, so such text is
/// split into meaningful word tokens rather than single characters.
struct IcuTokenizer final : public ITokenizerHelper<IcuTokenizer>
{
    explicit IcuTokenizer(String locale_) : ITokenizerHelper(Type::Icu), locale(std::move(locale_)) {}

    static const char * getName() { return "icu"; }
    static const char * getExternalName() { return getName(); }
    [[nodiscard]] String getDescription() const override;

    bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    [[nodiscard]] bool supportsStringLike() const override { return false; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    [[nodiscard]] const String & getLocale() const { return locale; }

private:
    String locale;
};
#endif

/// Defined below, after all tokenizers.
template <Fn<bool(const char *, size_t)> Callback>
void forEachToken(const ITokenizer & tokenizer, const char * __restrict data, size_t length, Callback && callback);

/// A token of `RegexpMaskedTokenizer`: its byte range in the input and whether it came from a mask.
struct TokenSpan
{
    size_t offset;
    size_t length;
    /// True if the token is a mask match (with its extension to the next separator), false if it is a base token.
    bool masked;
};

/// The tokens of a base tokenizer (`splitByNonAlpha` or `splitByString`), with every match of a mask (a regular
/// expression for an IP address, a UUID, a timestamp, ...) merged into one token. See `TokenMasks` for the masks.
///
/// The input is scanned left to right. A separator of the base tokenizer is skipped whole. At any other position,
/// a base-token start, the masks are tried anchored there and the longest match wins. The match is extended to the next
/// separator start or to the end of the input, and is one token. Without a match, the base token is emitted.
///
/// So tokens are never adjacent: the text between two tokens consists of whole separators. The tokens of a piece of
/// text cut at token boundaries do not depend on the text around it.
struct RegexpMaskedTokenizer final : public ITokenizerHelper<RegexpMaskedTokenizer>
{
    /// `base_` must be `SplitByNonAlphaTokenizer` or `SplitByStringTokenizer`.
    RegexpMaskedTokenizer(std::shared_ptr<const ITokenizer> base_, std::shared_ptr<const TokenMasks> masks_);

    static const char * getName() { return "regexpMasked"; }
    static const char * getExternalName() { return getName(); }

    /// Canonical: equal descriptions mean equal tokenizers, and the description is parseable by `TokenizerFactory`.
    [[nodiscard]] String getDescription() const override;

    /// Scans from `pos` anew on each call, so a loop over it can be quadratic: use `forEachSpan` or the methods below.
    bool nextInString(const char * data, size_t length, size_t & __restrict pos, size_t & __restrict token_start, size_t & __restrict token_length) const override;
    bool nextInStringLike(const char * data, size_t length, size_t & pos, String & token) const override;

    /// One `forEachSpan` pass each, which keeps the scan state of the masks between tokens (unlike `nextInString`).
    void stringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens) const override;
    void stringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter) const override;

    /// A mask match depends on the text outside of a `LIKE` fragment, so fragments cannot be tokenized.
    [[nodiscard]] bool supportsStringLike() const override { return false; }
    void substringToBloomFilter(const char * data, size_t length, BloomFilter & bloom_filter, bool is_prefix, bool is_suffix) const override;
    void substringToTokens(const char * data, size_t length, VectorWithMemoryTracking<String> & tokens, bool is_prefix, bool is_suffix) const override;

    [[nodiscard]] const ITokenizer & getBase() const { return *base; }
    [[nodiscard]] const TokenMasks & getMasks() const { return *masks; }

    /// Calls `callback` for every token in order. Stops if the callback returns true. The data needs no padding.
    /// The other methods are built on it, except `forEachTokenImpl` without masks.
    template <Fn<bool(const TokenSpan &)> Callback>
    void forEachSpan(const char * data, size_t length, Callback && callback) const
    {
        if (base->getType() == Type::SplitByNonAlpha)
        {
            forEachSpanSplitByBytes(SplitByNonAlphaTokenizer::separator_chars, data, length, callback);
            return;
        }

        const auto & split_by_string = assert_cast<const SplitByStringTokenizer &>(*base);
        if (split_by_string.allSeparatorsSingleByte())
            forEachSpanSplitByBytes(split_by_string.getSeparatorFirstBytes(), data, length, callback);
        else
            forEachSpanSplitByStrings(split_by_string, data, length, callback);
    }

    /// The data must be padded as for `forEachToken`.
    template <Fn<bool(const char *, size_t)> Callback>
    void forEachTokenImpl(const char * data, size_t length, Callback && callback) const
    {
        /// Without masks, the tokens are those of the base tokenizer, which is faster on padded data.
        if (masks->empty())
        {
            forEachToken(*base, data, length, callback);
            return;
        }

        forEachSpan(data, length, [&](const TokenSpan & span) { return callback(data + span.offset, span.length); });
    }

private:
    /// Single-byte separators. The base tokens are found 16 bytes at a time, as in `detail::forEachTokenSplitByBytes`,
    /// but the last, partial block is tested byte by byte, so the input needs no padding.
    /// A base token that starts inside the previous token (which is then a mask match) is skipped.
    template <typename Callback>
    void forEachSpanSplitByBytes(const ByteSetLookup & separators, const char * data, size_t length, Callback && callback) const
    {
        TokenMasks::ScanState scan_state;
        size_t previous_token_end = 0;

        /// Returns true to stop.
        auto on_base_token = [&](size_t start, size_t end) ALWAYS_INLINE
        {
            if (start < previous_token_end)
                return false;

            size_t masked_end = masks->mayStartWith(data[start]) ? matchAndExtend(separators, data, length, start, end, scan_state) : 0;
            if (masked_end)
                end = masked_end;

            previous_token_end = end;
            return callback(TokenSpan{start, end - start, masked_end != 0});
        };

        size_t token_start = 0;
        for (size_t block = 0; block < length; block += ByteSetLookup::BLOCK_SIZE)
        {
            const size_t block_length = std::min<size_t>(length - block, ByteSetLookup::BLOCK_SIZE);

            UInt32 separator_bits = 0;
            if (block_length == ByteSetLookup::BLOCK_SIZE)
            {
                separator_bits = detail::separatorBits(separators, data + block, block_length);
            }
            else
            {
                for (size_t i = 0; i < block_length; ++i)
                    separator_bits |= static_cast<UInt32>(separators.contains(data[block + i])) << i;
            }

            while (separator_bits != 0)
            {
                const size_t separator = block + std::countr_zero(separator_bits);
                separator_bits &= separator_bits - 1;

                if (separator > token_start && on_base_token(token_start, separator))
                    return;

                token_start = separator + 1;
            }
        }

        if (token_start < length)
            on_base_token(token_start, length);
    }

    /// Tries the masks at the base token `[start, end)`. Returns the end of the match extended to the next separator,
    /// or 0 if no mask matches. Out of line, to keep the loop over base tokens small.
    NO_INLINE size_t matchAndExtend(const ByteSetLookup & separators, const char * data, size_t length, size_t start, size_t end, TokenMasks::ScanState & scan_state) const
    {
        size_t match_length = masks->matchAt(data + start, length - start, scan_state);
        if (match_length == 0)
            return 0;

        if (match_length <= end - start)
            return end;

        return separators.find<true>(data + start + match_length, data + length) - data;
    }

    /// Separators of `splitByString` of which some are longer than one byte, so the scan is sequential.
    template <typename Callback>
    void forEachSpanSplitByStrings(const SplitByStringTokenizer & split_by_string, const char * data, size_t length, Callback && callback) const
    {
        /// The first position from `pos` where no separator starts.
        auto skip = [&](size_t pos)
        {
            while (pos < length)
            {
                size_t separator_length = split_by_string.matchSeparator(data, length, pos);
                if (separator_length == 0)
                    break;

                pos += separator_length;
            }
            return pos;
        };

        /// The first position from `pos` where a separator starts.
        auto find = [&](size_t pos)
        {
            while (true)
            {
                pos = split_by_string.getSeparatorFirstBytes().find<true>(data + pos, data + length) - data;
                if (pos >= length || split_by_string.matchSeparator(data, length, pos) != 0)
                    return pos;
                ++pos;
            }
        };

        TokenMasks::ScanState scan_state;
        size_t pos = skip(0);
        while (pos < length)
        {
            /// `pos` is a base-token start: no separator starts here.
            size_t match_length = masks->mayStartWith(data[pos]) ? masks->matchAt(data + pos, length - pos, scan_state) : 0;
            size_t end = find(pos + std::max<size_t>(match_length, 1));

            if (callback(TokenSpan{pos, end - pos, match_length != 0}))
                return;

            pos = skip(end);
        }
    }

    std::shared_ptr<const ITokenizer> base;
    std::shared_ptr<const TokenMasks> masks;
};

/// The Japanese (MeCab) tokenizer is declared in its own header (`JapaneseTokenizer.h`) so that this
/// widely-included header does not pull in `<mecab.h>`. `forEachToken` dispatches it via the base
/// `nextInString` (see `Type::Japanese` below), so the concrete type is not needed here.

namespace detail
{

template <typename Tokenizer, typename Callback>
void forEachTokenImpl(const Tokenizer & tokenizer, const char * __restrict data, size_t length, Callback && callback)
{
    size_t cur = 0;
    size_t token_start = 0;
    size_t token_len = 0;

    while (cur < length && tokenizer.nextInString(data, length, cur, token_start, token_len))
    {
        if (callback(data + token_start, token_len))
            return;
    }
}

}

/// Calls the callback for each token in the data.
/// Stops searching tokens if the callback returns true.
template <Fn<bool(const char *, size_t)> Callback>
void forEachToken(const ITokenizer & tokenizer, const char * __restrict data, size_t length, Callback && callback)
{
    if (length == 0)
        return;

    switch (tokenizer.getType())
    {
        case ITokenizer::Type::SplitByNonAlpha:
        {
            const auto & split_by_non_alpha_tokenizer = assert_cast<const SplitByNonAlphaTokenizer &>(tokenizer);
            split_by_non_alpha_tokenizer.forEachTokenImpl(data, length, callback);
            return;
        }
        case ITokenizer::Type::Ngrams:
        {
            const auto & ngrams_tokenizer = assert_cast<const NgramsTokenizer &>(tokenizer);

            if (length < ngrams_tokenizer.getN())
                return;

            ngrams_tokenizer.forEachTokenImpl(data, length, callback);
            return;
        }
        case ITokenizer::Type::SplitByString:
        {
            const auto & split_by_string_tokenizer = assert_cast<const SplitByStringTokenizer &>(tokenizer);
            split_by_string_tokenizer.forEachTokenImpl(data, length, callback);
            return;
        }
        case ITokenizer::Type::SplitByRegexp:
        {
            const auto & split_by_regexp_tokenizer = assert_cast<const SplitByRegexpTokenizer &>(tokenizer);
            split_by_regexp_tokenizer.forEachTokenImpl(data, length, callback);
            return;
        }
        case ITokenizer::Type::Array:
        {
            callback(data, length);
            return;
        }
        case ITokenizer::Type::SparseGrams:
        {
            const auto & sparse_grams_tokenizer = assert_cast<const SparseGramsTokenizer &>(tokenizer);
            sparse_grams_tokenizer.forEachTokenImpl(data, length, callback);
            return;
        }
        case ITokenizer::Type::AsciiCJK:
        {
            const auto & ascii_cjk_tokenizer = assert_cast<const AsciiCJKTokenizer &>(tokenizer);
            detail::forEachTokenImpl(ascii_cjk_tokenizer, data, length, callback);
            return;
        }
        case ITokenizer::Type::KeyValuePairs:
        {
            /// This tokenizer does not split strings: `nextInString` throws.
            detail::forEachTokenImpl(tokenizer, data, length, callback);
            return;
        }
        case ITokenizer::Type::RegexpMasked:
        {
            const auto & regexp_masked_tokenizer = assert_cast<const RegexpMaskedTokenizer &>(tokenizer);
            regexp_masked_tokenizer.forEachTokenImpl(data, length, callback);
            return;
        }
#if USE_JIEBA
        case ITokenizer::Type::Chinese:
        {
            const auto & chinese_tokenizer = assert_cast<const ChineseTokenizer &>(tokenizer);
            auto words = JiebaSegmenter::instance().tokenize({data, length}, chinese_tokenizer.getGranularity());
            for (const auto & word : words)
            {
                if (callback(word.data(), word.size()))
                    return;
            }
            return;
        }
#endif
#if USE_ICU
        case ITokenizer::Type::Icu:
        {
            const auto & icu_tokenizer = assert_cast<const IcuTokenizer &>(tokenizer);
            detail::forEachTokenImpl(icu_tokenizer, data, length, callback);
            return;
        }
#endif
#if USE_MECAB
        case ITokenizer::Type::Japanese:
            /// Dispatch through the base virtual `nextInString` so this header needn't see the
            /// MeCab-dependent `JapaneseTokenizer` definition.
            detail::forEachTokenImpl(tokenizer, data, length, callback);
            return;
#endif
    }
}

void forEachTokenToBloomFilter(const ITokenizer & tokenizer, const char * data, size_t length, BloomFilter & bloom_filter);

/// Tokenizes `rows`-many rows of `input`, starting at offset `from`. Returns a ColumnArray(String) with one array per row, containing the tokens.
/// For an Array `input`, `element_token_offsets`, if set, receives for each non-NULL element
/// the offset in the returned data where its tokens end.
ColumnPtr tokenizeToArray(
    const ITokenizer & tokenizer,
    const IColumn & input,
    size_t from,
    size_t rows,
    PaddedPODArray<UInt64> * element_token_offsets = nullptr);

}
