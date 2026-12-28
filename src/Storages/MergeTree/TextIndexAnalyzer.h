#pragma once
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/PostingListSegment.h>
#include <Storages/MergeTree/PostingsBlockFilter.h>
#include <Common/AbslFlatHashMap.h>
#include <Common/AbslFlatHashSet.h>
#include <Common/AbslNodeHashMap.h>
#include <mutex>

#include <deque>

namespace DB
{

class ColumnString;

/// Where the direct-read virtual column of a text search query gets its values from in a part.
enum class TextIndexColumnSource : uint8_t
{
    /// Filled from the posting lists of the index.
    Postings,
    AlwaysTrue,
    AlwaysFalse,
    /// The index cannot answer the query or it is not worth it, so the predicate is evaluated on the table columns.
    Predicate,
};

/// Drives text-index analysis during a granule's dictionary scan: folds per-query
/// token postings and row ranges, then bypasses queries that have failed or are no
/// longer worth evaluating (low-selectivity hints, pattern bypass).
class TextIndexAnalyzer
{
public:
    /// Half-open range of dictionary token keys. An empty `end` reaches the end of the dictionary.
    /// Equal bounds are the single key `begin`, not an empty range.
    struct TokenKeyRange
    {
        String begin;
        String end;
    };

    struct ReadableRows
    {
    public:
        explicit ReadableRows(std::vector<RowsRange> ranges_);
        [[nodiscard]] std::optional<RowsRange> clipRowsRange(const RowsRange & rows_range) const;
        /// Number of readable rows in `rows_range`.
        [[nodiscard]] size_t countRowsInRange(const RowsRange & rows_range) const;
        PostingList clipPostings(const PostingList & postings);
        [[nodiscard]] const std::vector<RowsRange> & getRanges() const { return ranges; }
        [[nodiscard]] size_t getSizeInBytes() const;

    private:
        std::vector<RowsRange> ranges;
        PostingList ranges_bitmap;
    };

    /// Per-query mutable analysis state. Updated as the dictionary scan delivers
    /// token info, missing-token notifications, and materialized posting lists.
    struct QueryBuilder
    {
        /// Original parsed search query (tokens + patterns + search mode).
        TextSearchQueryPtr query;
        /// Tokens this query has observed so far (declared + pattern-discovered).
        TokenToPostingsInfosMap tokens;
        /// Row range folded across observed tokens by the query search mode (intersect for `All`, union for `Any`).
        std::optional<RowsRange> rows_range;
        /// Posting list folded across materialized tokens by the query search mode.
        std::optional<PostingList> postings;

        /// Query can never match (e.g. missing token in `All` mode, empty intersection).
        bool is_failed = false;
        /// Query was discarded (low-selectivity hint, pattern bypass).
        bool is_bypassed = false;
        /// The dictionary scan stopped early, so the matched tokens are incomplete and nothing can be pruned.
        bool is_analysis_incomplete = false;
        /// Tokens whose posting list has already been folded into `postings`.
        AbslFlatHashSet<String> tokens_with_read_postings;
        /// Declared tokens (`query->getTokens`) that may still contribute to an `Any` query.
        size_t num_live_tokens = 0;

        void markFailed();
        void markBypassed();
        void addMissingToken(std::string_view token);
        /// `embedded_postings` are the clipped embedded postings, or nullptr if there are none.
        void addTokenInfo(std::string_view token, TokenPostingsInfoPtr token_info, RowsRange token_rows_range, const PostingList * embedded_postings);
        void addRowsRange(RowsRange token_rows_range);
        void addPostings(std::string_view token, const PostingList & token_postings);
        [[nodiscard]] bool needReadPostings() const { return tokens_with_read_postings.size() < tokens.size(); }

        /// Sorted array of `postings`, built once and shared by all readers of the granule.
        /// It is clipped to this query's readable rows, so it must never go to the server-wide postings cache.
        PaddedPODArrayPtr getFlatPostings() const;

    private:
        mutable std::once_flag flat_postings_once;
        mutable PaddedPODArrayPtr flat_postings;
    };

    explicit TextIndexAnalyzer(const MergeTreeIndexConditionText & condition_text);

    [[nodiscard]] bool alwaysFalse() const { return always_false; }
    [[nodiscard]] const TokenToPostingsInfosMap & getAllTokenInfos() const { return all_token_infos; }
    [[nodiscard]] const AbslFlatHashSet<String> & getMissingTokens() const { return missing_tokens; }
    [[nodiscard]] const QueryBuilder & getQueryBuilder(const TextSearchQuery & query) const;

    /// True if at least one active query still depends on this token.
    [[nodiscard]] bool isTokenNeeded(std::string_view token) const;
    /// True if this token's posting list has already been added (embdded or read from disk).
    [[nodiscard]] bool hasReadPostings(std::string_view token) const;

    void addMissingToken(std::string_view token);
    void addTokenInfo(std::string_view token, TokenPostingsInfoPtr token_info);
    void addPostings(std::string_view token, const PostingList & postings);

    /// Returns a filter of the blocks of the posting list of `token` that can change what `addPostings` folds:
    /// rows outside the readable rows are dropped, and an `All` query keeps only the rows of its folded postings.
    /// Returns nothing unless it is expected to skip at least half of the blocks.
    /// The filter refers to the readable rows, so it must not be used after `setReadableRows`.
    [[nodiscard]] std::optional<PostingsBlockFilter> getPostingsBlockFilter(std::string_view token, const TokenPostingsInfo & token_info) const;

    /// Pushes the row ranges still readable after the analysis of the primary key and prior skip indexes.
    void setReadableRows(std::vector<RowsRange> readable_ranges);
    /// Attaches a scan-discovered `token` to every pattern query whose regex matches it.
    /// Returns true if any pattern matched.
    bool addTokenToPatterns(std::string_view token);
    /// Number of tokens that matched a hasAnyTokenLike, hasAllTokenLike or hasAnyTokenRegexp pattern.
    [[nodiscard]] size_t getNumPerTokenPatternTokens() const { return num_per_token_pattern_tokens; }
    [[nodiscard]] bool hasPerTokenPatterns() const { return !per_token_patterns.empty(); }
    /// One key range per pattern, or nothing when some pattern can match tokens anywhere in the dictionary.
    [[nodiscard]] std::optional<std::vector<TokenKeyRange>> getPatternTokenKeyRanges() const;
    [[nodiscard]] bool canFilterTokensByLiterals() const;
    [[nodiscard]] bool canIntersectDictionary() const { return !pattern_cursors.empty(); }
    /// Like `TextIndexDictionaryDFA::Cursor::next`, but for the union of all pattern DFAs: `token` matches if any
    /// DFA accepts it, and `lower_bound` is the smallest lower bound of all DFAs.
    TextIndexDictionaryDFA::Cursor::Result nextPatternToken(std::string_view token, String & lower_bound);
    /// Appends, ascending, the tokens `addTokenToPatterns` accepts, running it only on those holding a pattern's literal.
    void matchTokensByLiterals(const ColumnString & tokens, PaddedPODArray<UInt8> & candidate_marks, std::vector<size_t> & matched_indices);
    /// Marks all pattern queries as bypassed (e.g. dictionary scan budget exhausted).
    void bypassPatternQueries();
    /// The number of queries with patterns, which `bypassPatternQueries` leaves to be evaluated on the rows.
    [[nodiscard]] size_t getNumPatternQueries() const;

    /// Discards `Hint`-mode queries whose estimated cardinality (read postings + `cardinality`
    /// estimates for unread multi-block tokens) exceeds `selectivity_threshold * total_rows`.
    void analyzeCardinalitiesAndBypassHints(double selectivity_threshold, size_t total_rows);

    /// `Predicate` is returned only for an `Exact` query: a hint that the index does not answer is always true.
    [[nodiscard]] TextIndexColumnSource getColumnSource(const TextSearchQuery & query, size_t num_rows_in_part, double hint_max_selectivity) const;

private:
    using QueryHashes = AbslFlatHashSet<UInt128>;

    /// Applies `operation` to every active query that references `token`,
    /// then cleans up `queries_by_token` for any query that just failed.
    template <typename Operation>
    void processTokenOperation(std::string_view token, Operation && operation);

    static void markPatternCandidateTokens(
        const OptimizedRegularExpression & pattern, const ColumnString & tokens, PaddedPODArray<UInt8> & candidate_marks);

    /// Removes the query from `queries_by_token` for all affected tokens, so they stop passing `isTokenNeeded`.
    void detachQueryFromTokens(const UInt128 & query_hash, const QueryBuilder & query_builder);

    /// Fails every query and detaches them from `queries_by_token`.
    void markAllQueriesFailed();

    /// Estimates the cardinality of a query from already-read postings and `cardinality` hints for unread tokens.
    [[nodiscard]] double estimateQueryCardinality(const QueryBuilder & query_builder, size_t total_rows) const;

    /* Fields built in the constructor from MergeTreeIndexConditionText. */

    TextSearchMode global_search_mode;
    /// One builder per parsed query, keyed by the query's stable hash. Node map because `QueryBuilder` is not movable.
    AbslNodeHashMap<UInt128, QueryBuilder> query_builders;
    /// Active queries that still depend on a given token.
    AbslFlatHashMap<String, QueryHashes> queries_by_token;
    /// Pattern queries grouped by their compiled regex; static for the analyzer's lifetime.
    AbslFlatHashMap<const OptimizedRegularExpression *, QueryHashes> queries_by_pattern;
    /// Patterns of hasAnyTokenLike, hasAllTokenLike and hasAnyTokenRegexp, the only ones that are capped.
    AbslFlatHashSet<const OptimizedRegularExpression *> per_token_patterns;
    /// This analyzer's own copies of the patterns that use re2, because threads that share one re2 object contend on its cache.
    std::deque<OptimizedRegularExpression> own_patterns;
    std::vector<TextIndexDictionaryDFA::Cursor> pattern_cursors;

    /* Fields updated dynamically during text index analysis. */

    bool always_false = false;
    /// Dictionary entries observed during the scan, keyed by token.
    TokenToPostingsInfosMap all_token_infos;
    /// Tokens looked up and not present in the dictionary.
    AbslFlatHashSet<String> missing_tokens;
    /// Tokens whose posting list has been added (embedded or read from disk).
    AbslFlatHashSet<String> tokens_with_postings;
    /// Tokens that matched one of `per_token_patterns`.
    size_t num_per_token_pattern_tokens = 0;
    /// Row ranges still readable after the analysis of the primary key and prior skip indexes.
    std::optional<ReadableRows> readable_rows;
};

}
