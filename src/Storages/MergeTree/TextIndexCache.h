#pragma once

#include <Interpreters/BloomFilter.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PostingListSegment.h>

#include <Common/AbslFlatHashMap.h>
#include <Common/AbslFlatHashSet.h>

#include <utility>
#include <variant>

namespace ProfileEvents
{
    extern const Event TextIndexTokensCacheHits;
    extern const Event TextIndexTokensCacheMisses;
    extern const Event TextIndexHeaderCacheHits;
    extern const Event TextIndexHeaderCacheMisses;
    extern const Event TextIndexPostingsCacheHits;
    extern const Event TextIndexPostingsCacheMisses;
}

namespace CurrentMetrics
{
    extern const Metric TextIndexTokensCacheBytes;
    extern const Metric TextIndexTokensCacheCells;
    extern const Metric TextIndexHeaderCacheBytes;
    extern const Metric TextIndexHeaderCacheCells;
    extern const Metric TextIndexPostingsCacheBytes;
    extern const Metric TextIndexPostingsCacheCells;
}

namespace DB
{

/// Estimate of the memory usage (bytes) of a token info in cache
struct TextIndexTokensWeightFunction
{
    size_t operator()(const TokenPostingsInfo & token_info) const
    {
        return token_info.bytesAllocated();
    }
};

class TextIndexTokensCache : public CacheBase<UInt128, TokenPostingsInfo, UInt128TrivialHash, TextIndexTokensWeightFunction>
{
public:
    TextIndexTokensCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_count, double size_ratio)
        : CacheBase(cache_policy, CurrentMetrics::TextIndexTokensCacheBytes, CurrentMetrics::TextIndexTokensCacheCells, max_size_in_bytes, max_count, size_ratio)
    {
    }

    static UInt128 hash(std::string_view index_id, std::string_view token)
    {
        SipHash hasher;
        hasher.update(UInt8{0}); /// Token postings, including negative cache entries.
        hasher.update(index_id.size());
        hasher.update(index_id);
        hasher.update(token);
        return hasher.get128();
    }

    template <typename LoadFunc>
    MappedPtr getOrSet(UInt128 key, LoadFunc && load_func)
    {
        auto [cache_entry, cache_miss] = CacheBase::getOrSet(key, load_func);
        if (cache_miss)
            ProfileEvents::increment(ProfileEvents::TextIndexTokensCacheMisses);
        else
            ProfileEvents::increment(ProfileEvents::TextIndexTokensCacheHits);
        return std::move(cache_entry);
    }

    void setNotFound(UInt128 key)
    {
        set(key, notFoundEntry());
    }

    void setPatternBypass(UInt128 key)
    {
        set(key, patternBypassEntry());
    }

    static bool isNotFound(const MappedPtr & entry)
    {
        return entry == notFoundEntry();
    }

    static bool isPatternBypass(const MappedPtr & entry)
    {
        return entry == patternBypassEntry();
    }

    static UInt128 hashPatternBypass(const String & index_id, UInt128 patterns_hash, UInt64 max_postings_to_read)
    {
        SipHash hasher;
        hasher.update(UInt8{1}); /// Pattern bypass entries must not alias arbitrary token bytes.
        hasher.update(index_id);
        hasher.update(patterns_hash);
        hasher.update(max_postings_to_read);
        return hasher.get128();
    }

private:
    static const MappedPtr & notFoundEntry()
    {
        static const auto entry = std::make_shared<TokenPostingsInfo>();
        return entry;
    }

    static const MappedPtr & patternBypassEntry()
    {
        /// An empty TokenPostingsInfo has a nonzero weight, so sentinel entries
        /// remain bounded by both the byte and entry-count cache limits.
        static const auto entry = std::make_shared<TokenPostingsInfo>();
        return entry;
    }
};

/// Estimate of the memory usage (bytes) of a text index header in cache
struct TextIndexHeaderWeightFunction
{
    size_t operator()(const TextIndexHeader & header) const
    {
        return header.sparse_index.memoryUsageBytes();
    }
};

class TextIndexHeaderCache : public CacheBase<UInt128, TextIndexHeader, UInt128TrivialHash, TextIndexHeaderWeightFunction>
{
public:
    TextIndexHeaderCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_count, double size_ratio)
        : CacheBase(cache_policy, CurrentMetrics::TextIndexHeaderCacheBytes, CurrentMetrics::TextIndexHeaderCacheCells, max_size_in_bytes, max_count, size_ratio)
    {}

    template <typename... Args>
    static UInt128 hash(const Args &... args)
    {
        SipHash hasher;
        (hasher.update(args),...);
        return hasher.get128();
    }

    template <typename LoadFunc>
    MappedPtr getOrSet(UInt128 key, LoadFunc && load_func)
    {
        auto [cache_entry, cache_miss] = CacheBase::getOrSet(key, load_func);
        if (cache_miss)
            ProfileEvents::increment(ProfileEvents::TextIndexHeaderCacheMisses);
        else
            ProfileEvents::increment(ProfileEvents::TextIndexHeaderCacheHits);
        return std::move(cache_entry);
    }
};

/// Discriminators mixed into the cache key so the cell kinds occupy disjoint key spaces.
enum class TextIndexPostingsCacheKind : UInt8
{
    Roaring = 0,
    Segment = 1,
    Phrase = 2, /// phrase-search result of an aligned chunk of rows, a sorted array of row ids
    /// Flat postings of an uncompressed posting list (sorted row ids and per-row term frequencies), decoded for BM25 scoring.
    ScoringPostings = 3,
    /// Weights of one segment of a compressed posting list with scoring, read by the BM25 scoring cursor.
    SegmentWeights = 4,
};

/// A single cell of TextIndexPostingsCache. It holds one of:
///   - PostingListPtr:        a decoded Roaring bitmap of one posting-list block;
///   - ScoringPostingsPtr:    flat sorted row ids of an uncompressed posting list with their term frequencies (BM25 scoring);
///   - PostingListSegmentPtr: a decoded segment (payload + per-block index) of a compressed posting list (lazy cursor);
///   - PostingListSegmentWeightsPtr: the weights of one segment of a compressed posting list with scoring (BM25 scoring cursor);
///   - PODArrayPtr:           a sorted array of row ids of a phrase-search result.
/// Every payload is held by shared_ptr, so a consumer keeps its data alive by copying the inner pointer
/// out of the cell — the data then outlives eviction of the (bounded) cache independently of the cell.
struct TextIndexPostingsCacheCell
{
    explicit TextIndexPostingsCacheCell(PostingListPtr postings)
        : value(std::move(postings))
    {
    }

    explicit TextIndexPostingsCacheCell(ScoringPostingsPtr scoring_postings)
        : value(std::move(scoring_postings))
    {
    }

    explicit TextIndexPostingsCacheCell(PostingListSegmentPtr segment)
        : value(std::move(segment))
    {
    }

    explicit TextIndexPostingsCacheCell(PODArrayPtr array)
        : value(std::move(array))
    {
    }

    explicit TextIndexPostingsCacheCell(PostingListSegmentWeightsPtr segment_weights)
        : value(std::move(segment_weights))
    {
    }

    std::variant<PostingListPtr, ScoringPostingsPtr, PostingListSegmentPtr, PODArrayPtr, PostingListSegmentWeightsPtr> value;
};

/// Estimate of the memory usage (bytes) of a posting cache cell
struct TextIndexPostingsWeightFunction
{
    size_t operator()(const TextIndexPostingsCacheCell & cell) const
    {
        return std::visit([](const auto & payload) -> size_t
        {
            using T = std::decay_t<decltype(payload)>;

            if (!payload)
                return 0;

            if constexpr (std::is_same_v<T, PostingListPtr>)
                return payload->getSizeInBytes();
            else if constexpr (std::is_same_v<T, PODArrayPtr>)
                return sizeof(*payload) + payload->allocated_bytes();
            else if constexpr (std::is_same_v<T, ScoringPostingsPtr>)
                return sizeof(*payload) + payload->row_ids.allocated_bytes() + payload->term_frequencies.allocated_bytes();
            else if constexpr (std::is_same_v<T, PostingListSegmentPtr> || std::is_same_v<T, PostingListSegmentWeightsPtr>)
                return payload->bytesAllocated();
            else
                static_assert(false, "Unhandled variant type");
        }, cell.value);
    }
};

class TextIndexPostingsCache : public CacheBase<UInt128, TextIndexPostingsCacheCell, UInt128TrivialHash, TextIndexPostingsWeightFunction>
{
public:
    TextIndexPostingsCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_count, double size_ratio)
        : CacheBase(cache_policy, CurrentMetrics::TextIndexPostingsCacheBytes, CurrentMetrics::TextIndexPostingsCacheCells, max_size_in_bytes, max_count, size_ratio)
    {}

    template <typename... Args>
    static UInt128 hash(const Args &... args)
    {
        SipHash hasher;
        (hasher.update(args),...);
        return hasher.get128();
    }

    template <typename LoadFunc>
    MappedPtr getOrSet(UInt128 key, LoadFunc && load_func)
    {
        auto [cache_entry, cache_miss] = CacheBase::getOrSet(key, load_func);
        if (cache_miss)
            ProfileEvents::increment(ProfileEvents::TextIndexPostingsCacheMisses);
        else
            ProfileEvents::increment(ProfileEvents::TextIndexPostingsCacheHits);
        return std::move(cache_entry);
    }

    /// Looks up `key` without loading a missing value.
    MappedPtr get(UInt128 key)
    {
        auto cache_entry = CacheBase::get(key);
        if (cache_entry)
            ProfileEvents::increment(ProfileEvents::TextIndexPostingsCacheHits);
        else
            ProfileEvents::increment(ProfileEvents::TextIndexPostingsCacheMisses);
        return cache_entry;
    }

    /// The phrase-search result of a chunk without matches, shared by all such chunks, so they allocate nothing.
    /// Like the negative entries of `TextIndexTokensCache`, it has a nonzero weight and counts against both limits.
    static const MappedPtr & emptyPhraseEntry()
    {
        static const auto entry = std::make_shared<TextIndexPostingsCacheCell>(std::make_shared<const PODArray<UInt32>>());
        return entry;
    }
};

using TextIndexTokensCachePtr = std::shared_ptr<TextIndexTokensCache>;
using TextIndexHeaderCachePtr = std::shared_ptr<TextIndexHeaderCache>;
using TextIndexPostingsCachePtr = std::shared_ptr<TextIndexPostingsCache>;

class TokensCardinalitiesCache
{
public:
    explicit TokensCardinalitiesCache(std::vector<String> all_search_tokens_);

    void update(const TokenToPostingsInfosMap & token_infos, const AbslFlatHashSet<String> & missing_tokens, size_t total_rows);
    void sortTokens(std::vector<String> & tokens) const;

private:
    const std::vector<String> all_search_tokens;

    struct CardinalityAggregate
    {
        size_t cardinality = 0;
        size_t checked_rows = 0;

        bool operator==(const CardinalityAggregate & other) const = default;
    };

    mutable std::mutex mutex;
    using CardinalitiesMap = std::unordered_map<String, CardinalityAggregate>;
    CardinalitiesMap cardinalities TSA_GUARDED_BY(mutex);
};

}
