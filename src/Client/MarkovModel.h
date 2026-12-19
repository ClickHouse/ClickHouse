#pragma once

#include <cstddef>
#include <functional>
#include <set>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>


// Hashes/equals for heterogeneous lookups
struct TransparentStringHash
{
    using is_transparent = void;
    [[nodiscard]] size_t operator()(const char * txt) const;
    [[nodiscard]] size_t operator()(std::string_view txt) const;
    [[nodiscard]] size_t operator()(const std::string & txt) const;
};


struct TransparentVectorHash
{
    using is_transparent = void;
    [[nodiscard]] size_t operator()(const std::vector<std::string> & v) const;
    [[nodiscard]] size_t operator()(std::span<const std::string> span) const;
};


struct TransparentVectorEqual
{
    using is_transparent = void;
    [[nodiscard]] bool operator()(const std::vector<std::string> & lhs, const std::vector<std::string> & rhs) const;
    [[nodiscard]] bool operator()(std::span<const std::string> lhs, const std::vector<std::string> & rhs) const;
    [[nodiscard]] bool operator()(const std::vector<std::string> & lhs, std::span<const std::string> rhs) const;
};


// NGramMap Class
class NGram
{
public:
    struct Count
    {
        size_t cnt = 0;
        size_t last_timestamp = 1;
    };

    struct WeightedStats
    {
        double weighted_types_count = 0.0;
        double weighted_count = 0.0;
    };

    struct UnigramsWithStats
    {
        using UnigramMapType = std::unordered_map<std::string, Count, TransparentStringHash, std::equal_to<>>;

        UnigramMapType unigram_map;
        WeightedStats stats;

        [[nodiscard]] double getWeightedTypesCount() const;
        [[nodiscard]] double getWeightedCount() const;
        [[nodiscard]] double getWeightedWordCount(const std::string & word) const;
        [[nodiscard]] double getWeightedWordTypesCount(const std::string & word) const;
    };

    struct SuffixStats
    {
        std::unordered_map<std::string, double> ngrams_with_word_weighted_count;
        double total_weighted_types_count = 0.0;
    };

    using MapType = std::unordered_map<std::vector<std::string>, UnigramsWithStats, TransparentVectorHash, TransparentVectorEqual>;
    using MapTypeForSuffixLookup2
        = std::unordered_map<std::vector<std::string>, SuffixStats, TransparentVectorHash, TransparentVectorEqual>;

    explicit NGram(size_t context_size);

    template <typename Key>
    UnigramsWithStats & operator[](Key && key)
    {
        validate_size(key);
        auto & result = map[std::forward<Key>(key)];
        return result;
    }

    UnigramsWithStats & operator[](std::span<const std::string> span_key)
    {
        validate_size(span_key);
        if (this->contains(span_key))
        {
            return *(this->find(span_key));
        }
        return (*this)[std::vector<std::string>(span_key.begin(), span_key.end())];
    }

    [[nodiscard]] const SuffixStats * getSuffixStats(std::span<const std::string> span_key) const;
    [[nodiscard]] bool contains(std::span<const std::string> span_key) const;
    [[nodiscard]] const UnigramsWithStats & at(std::span<const std::string> span_key) const;

    void update(std::span<const std::string> context, const std::string & word, size_t timestamp);

private:
    void validate_size(const std::vector<std::string> & key) const;
    void validate_size(std::span<const std::string> & key) const;
    void updateLastWords(NGram::UnigramsWithStats & last_words, const std::string & word, size_t timestamp);

    UnigramsWithStats * find(std::span<const std::string> span_key);
    UnigramsWithStats * find(const std::vector<std::string> & key);

    MapType map;
    MapTypeForSuffixLookup2 suffix_map;
    const size_t context_size;
    SuffixStats bigram_suffix_stats;
};
// ------------------------------------------------------


class KneserNey
{
private:
    struct WordWithCount
    {
        std::string word;
        size_t cnt;
        size_t last_timestamp;

        [[nodiscard]] double getWeightedScore() const;
        bool operator==(const WordWithCount & other) const;
        bool operator>(const WordWithCount & other) const;
        bool operator<(const WordWithCount & other) const;
    };


    const size_t order;
    /// The share of one observation of a word in a context that is given to the shorter context
    /// (see `calcAlphaGamma`). The larger it is, the less the model trusts what it has seen once.
    const double discount = 0.5;
    size_t timestamp = 1;
    std::vector<NGram> ngrams; // ngrams from the lowest context size (1) to highest (order - 1)
    std::set<WordWithCount> words_sorted_by_freq;

    [[nodiscard]] std::vector<NGram> initializeNgrams(size_t order_) const;
    size_t n_most_frequent_to_rank = 1000;

    [[nodiscard]] bool isContextNew(std::span<const std::string> context) const;
    [[nodiscard]] std::pair<double, double> continuationCounts(const std::string & word, std::span<const std::string> context) const;
    [[nodiscard]] std::pair<double, double> calcAlphaGamma(const std::string & word, std::span<const std::string> context) const;
    void updateUnigrams(NGram::UnigramsWithStats & unigrams, const std::string & word, size_t timestamp);
    [[nodiscard]] double unigramScore(const std::string & word) const;

public:
    NGram::UnigramsWithStats unigrams;

    explicit KneserNey(size_t order);

    [[nodiscard]] bool empty() const { return unigrams.unigram_map.empty(); }
    [[nodiscard]] double score(std::string word, std::span<const std::string> context) const;

    struct Prediction
    {
        std::string word;
        double score;
    };

    /// The `n_words_to_predict` most probable next words after `context` among the words accepted
    /// by `filter` (all words if it is empty), most probable first, with their scores.
    [[nodiscard]] std::vector<Prediction> predictNext(
        std::span<const std::string> context, size_t n_words_to_predict, const std::function<bool(const std::string &)> & filter) const;

    /// Learns a query. Every token of it is given in two forms: the one that is compared when the
    /// token is a part of the context of a prediction, and the one that is predicted as the next
    /// word. So the contexts can be normalized (e.g. compared without regard to the case) while
    /// the words are predicted exactly as they were typed.
    void addFullQuery(std::span<const std::string> contexts, std::span<const std::string> words);
    void incTimestamp() { timestamp++; }
};
