#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Columns/ColumnString.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <algorithm>
#include <cmath>
#include <set>

namespace ProfileEvents
{
    extern const Event TextIndexUseHint;
    extern const Event TextIndexDiscardHint;
    extern const Event TextIndexUsedEmbeddedPostings;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


TextIndexAnalyzer::ReadableRows::ReadableRows(std::vector<RowsRange> ranges_)
    : ranges(std::move(ranges_))
{
}

size_t TextIndexAnalyzer::ReadableRows::countReachableRows(const TokenPostingsInfo & token_info, bool stop_at_first_block) const
{
    if (token_info.ranges.empty())
        return 0;

    const RowsRange token_span(token_info.ranges.front().begin, token_info.ranges.back().end);
    auto it = std::lower_bound(
        ranges.begin(), ranges.end(), token_span.begin,
        [](const RowsRange & range, size_t value) { return range.end < value; });

    /// One block can be touched by two adjacent readable ranges, so the blocks are deduplicated -
    /// this counts what `readPostingsBlocksForToken` reads, which asks per mark range.
    std::set<size_t> blocks;
    for (; it != ranges.end() && it->begin <= token_span.end; ++it)
    {
        for (size_t block : token_info.getBlocksToRead(*it))
        {
            if (stop_at_first_block)
                return 1;
            blocks.insert(block);
        }
    }

    /// The row count of a single block is not stored, but a block holds at most as many rows as its row range.
    size_t reachable_width = 0;
    for (size_t block : blocks)
        reachable_width += token_info.ranges[block].end - token_info.ranges[block].begin + 1;

    return std::min<size_t>(token_info.cardinality, reachable_width);
}

std::optional<RowsRange> TextIndexAnalyzer::ReadableRows::clipRowsRange(const RowsRange & rows_range) const
{
    /// First readable range whose end reaches the span begin; ranges before it cannot overlap.
    auto it = std::lower_bound(
        ranges.begin(), ranges.end(), rows_range.begin,
        [](const RowsRange & range, size_t value) { return range.end < value; });

    std::optional<RowsRange> clipped;
    for (; it != ranges.end() && it->begin <= rows_range.end; ++it)
    {
        size_t begin = std::max(rows_range.begin, it->begin);
        size_t end = std::min(rows_range.end, it->end);

        if (begin > end)
            continue;

        if (!clipped)
            clipped = RowsRange(begin, end);
        else
            clipped->end = end; /// extend the coarse single-interval cover to the last overlap
    }

    return clipped;
}

size_t TextIndexAnalyzer::ReadableRows::countRowsInRange(const RowsRange & rows_range) const
{
    size_t num_rows = 0;
    for (const auto & range : ranges)
    {
        if (auto intersection = range.intersectWith(rows_range))
            num_rows += intersection->end - intersection->begin + 1;
    }
    return num_rows;
}

PostingList TextIndexAnalyzer::ReadableRows::clipPostings(const PostingList & postings)
{
    if (ranges_bitmap.isEmpty())
    {
        /// Lazily build the single combined bitmap of readable rows used to clip token postings.
        /// `addRangeClosed` stores contiguous ranges as run containers, so this stays compact (O(number of ranges)).
        for (const auto & range : ranges)
            ranges_bitmap.addRangeClosed(static_cast<UInt32>(range.begin), static_cast<UInt32>(range.end));
    }

    return postings & ranges_bitmap;
}

size_t TextIndexAnalyzer::ReadableRows::getSizeInBytes() const
{
    return ranges.capacity() * sizeof(RowsRange) + ranges_bitmap.getSizeInBytes();
}

void TextIndexAnalyzer::QueryBuilder::markFailed()
{
    is_failed = true;
    postings.reset();
    rows_range.reset();
    num_live_tokens = 0;
}

void TextIndexAnalyzer::QueryBuilder::markBypassed()
{
    is_bypassed = true;
    /// Keep `postings` and `rows_range` for index analysis in `mayBeTrueOnGranule`.
    /// Bypassing a query makes sense only for direct read optimization.
}

void TextIndexAnalyzer::QueryBuilder::addMissingToken(std::string_view token)
{
    tokens.erase(token);

    if (query->getSearchMode() == TextSearchMode::All || query->getSearchMode() == TextSearchMode::Phrase)
    {
        markFailed();
        return;
    }

    /// `Any` mode fails once none of its declared tokens can contribute.
    /// Pattern queries discover tokens dynamically, so the count applies only to pure-token queries.
    if (query->getPatterns().empty())
    {
        if (num_live_tokens > 0)
            --num_live_tokens;

        if (num_live_tokens == 0)
            markFailed();
    }
}

void TextIndexAnalyzer::QueryBuilder::addTokenInfo(
    std::string_view token, TokenPostingsInfoPtr token_info, RowsRange token_rows_range, const PostingList * embedded_postings)
{
    /// A pattern scan delivers known tokens again, so embedded postings are added only with a new token.
    if (is_failed || tokens.contains(token))
        return;

    tokens[token] = token_info;
    addRowsRange(token_rows_range);

    if (embedded_postings)
        addPostings(*embedded_postings);
}

void TextIndexAnalyzer::QueryBuilder::addRowsRange(RowsRange token_rows_range)
{
    if (is_failed)
        return;

    if (!rows_range)
    {
        rows_range = token_rows_range;
    }
    else if (query->getSearchMode() == TextSearchMode::Any)
    {
        rows_range = rows_range->unionWith(token_rows_range);
    }
    else if (query->getSearchMode() == TextSearchMode::All || query->getSearchMode() == TextSearchMode::Phrase)
    {
        rows_range = rows_range->intersectWith(token_rows_range);

        if (!rows_range)
            markFailed();
    }
}

void TextIndexAnalyzer::QueryBuilder::addPostings(const PostingList & token_postings)
{
    if (is_failed)
        return;

    ++num_read_postings;

    if (!postings)
        postings = token_postings;
    else if (query->getSearchMode() == TextSearchMode::Any)
        *postings |= token_postings;
    else
        *postings &= token_postings;

    /// `All` mode fails as soon as the running intersection of readable postings becomes empty.
    bool need_all_tokens = query->getSearchMode() == TextSearchMode::All || query->getSearchMode() == TextSearchMode::Phrase;
    if (need_all_tokens && postings->isEmpty())
        markFailed();
}

PaddedPODArrayPtr TextIndexAnalyzer::QueryBuilder::getFlatPostings() const
{
    chassert(postings);

    std::call_once(flat_postings_once, [&]
    {
        auto flat = std::make_shared<PaddedPODArray<UInt32>>(postings->cardinality());
        postings->toUint32Array(flat->data());
        flat_postings = std::move(flat);
    });

    return flat_postings;
}

TextIndexAnalyzer::TextIndexAnalyzer(const MergeTreeIndexConditionText & condition_text)
{
    global_search_mode = condition_text.getGlobalSearchMode();
    bool all_patterns_have_automata = true;
    bool has_general_pattern = false;

    for (const auto & [hash, query] : condition_text.getAllSearchQueries())
    {
        auto & query_builder = query_builders[hash];
        query_builder.query = query;

        for (const auto & token : query->getTokens())
        {
            if (queries_by_token[token].insert(hash).second)
                ++query_builder.num_live_tokens;
        }

        for (const auto & pattern : query->getPatterns())
        {
            queries_by_pattern[&pattern].insert(hash);
            has_general_pattern |= pattern.getMatchKind() == RegexpMatchKind::General;
        }
        for (const auto & automaton : query->getPatternAutomata())
        {
            if (automaton)
                pattern_cursors.emplace_back(*automaton);
            else
                all_patterns_have_automata = false;
        }
    }

    /// Prefix and exact literals already have a cheaper contiguous block-range scan.
    /// Infix patterns without a rejecting prefix retain the SIMD literal filter.
    if (!all_patterns_have_automata || !has_general_pattern)
        pattern_cursors.clear();
}

TextIndexDictionaryDFA::Cursor::Result TextIndexAnalyzer::nextPatternToken(std::string_view token, String & lower_bound)
{
    using Result = TextIndexDictionaryDFA::Cursor::Result;
    bool found = false;
    String candidate;
    for (auto & cursor : pattern_cursors)
    {
        auto result = cursor.next(token, candidate);
        if (result == Result::Match)
            return Result::Match;
        if (result == Result::Seek && (!found || candidate < lower_bound))
        {
            lower_bound = candidate;
            found = true;
        }
    }
    return found ? Result::Seek : Result::Exhausted;
}

const TextIndexAnalyzer::QueryBuilder & TextIndexAnalyzer::getQueryBuilder(const TextSearchQuery & query) const
{
    auto hash = query.getHash();
    auto it = query_builders.find(hash);

    if (it == query_builders.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query builder not found for text search query with function '{}'", query.getFunctionName());

    return it->second;
}

void TextIndexAnalyzer::addMissingToken(std::string_view token)
{
    missing_tokens.emplace(token);

    processTokenOperation(token, [&](QueryBuilder & query_builder)
    {
        query_builder.addMissingToken(token);
    });
}

bool TextIndexAnalyzer::addTokenInfo(std::string_view token, TokenPostingsInfoPtr token_info)
{
    all_token_infos[token] = token_info;

    /// Clip the token's row range to the readable rows once.
    chassert(!token_info->ranges.empty());
    RowsRange token_rows_range(token_info->ranges.front().begin, token_info->ranges.back().end);

    if (readable_rows)
    {
        auto clipped_range = readable_rows->clipRowsRange(token_rows_range);

        /// The span of a token with several posting blocks can cross the readable rows only through the gaps
        /// between its blocks; such a token has no readable postings, so it cannot match there either.
        if (clipped_range && token_info->ranges.size() > 1
            && readable_rows->countReachableRows(*token_info, /*stop_at_first_block=*/ true) == 0)
            clipped_range.reset();

        if (!clipped_range)
        {
            processTokenOperation(token, [&](QueryBuilder & query_builder)
            {
                query_builder.addMissingToken(token);
            });

            queries_by_token.erase(token);
            return false;
        }

        token_rows_range = *clipped_range;
    }

    /// Clip the embedded postings to the readable rows once.
    std::optional<PostingList> embedded_postings;
    if (!token_info->embedded_postings.empty())
    {
        tokens_with_postings.emplace(token);
        ProfileEvents::increment(ProfileEvents::TextIndexUsedEmbeddedPostings);

        embedded_postings.emplace(token_info->embedded_postings.size(), token_info->embedded_postings.data());
        if (readable_rows)
            embedded_postings = readable_rows->clipPostings(*embedded_postings);
    }

    const bool no_readable_postings = embedded_postings && embedded_postings->isEmpty();
    processTokenOperation(token, [&](QueryBuilder & query_builder)
    {
        query_builder.addTokenInfo(token, token_info, token_rows_range, embedded_postings && !no_readable_postings ? &*embedded_postings : nullptr);
    });

    /// Same as in `addPostings`: a token without readable postings is missing.
    if (no_readable_postings)
    {
        processTokenOperation(token, [&](QueryBuilder & query_builder)
        {
            query_builder.addMissingToken(token);
        });

        queries_by_token.erase(token);
    }

    return true;
}

size_t TextIndexAnalyzer::countReachableRows(const TokenPostingsInfo & token_info, bool stop_at_first_block) const
{
    return readable_rows ? readable_rows->countReachableRows(token_info, stop_at_first_block) : token_info.cardinality;
}

void TextIndexAnalyzer::addPostings(std::string_view token, const PostingList & postings)
{
    tokens_with_postings.emplace(token);

    /// Clip the postings to the readable rows once.
    std::optional<PostingList> clipped_postings;
    const auto * postings_ptr = &postings;

    if (readable_rows)
    {
        clipped_postings = readable_rows->clipPostings(postings);

        if (clipped_postings->isEmpty())
        {
            processTokenOperation(token, [&](QueryBuilder & query_builder)
            {
                query_builder.addMissingToken(token);
            });

            queries_by_token.erase(token);
            return;
        }

        postings_ptr = &*clipped_postings;
    }

    processTokenOperation(token, [&](QueryBuilder & query_builder)
    {
        query_builder.addPostings(*postings_ptr);
    });
}

std::optional<PostingsBlockFilter> TextIndexAnalyzer::getPostingsBlockFilter(std::string_view token, const TokenPostingsInfo & token_info) const
{
    auto it = queries_by_token.find(token);
    if (it == queries_by_token.end())
        return std::nullopt;

    /// The rows of a block outside the folded postings of an `All` query are dropped by the intersection,
    /// so the block can be skipped if every query that takes the postings (see `processTokenOperation`) is such a query.
    VectorWithMemoryTracking<const PostingList *> folded_postings;
    UInt64 num_folded_rows = 0;
    for (const auto & query_hash : it->second)
    {
        const auto & query_builder = query_builders.at(query_hash);
        if (query_builder.is_failed || query_builder.is_bypassed)
            continue;

        auto search_mode = query_builder.query->getSearchMode();
        bool need_all_tokens = search_mode == TextSearchMode::All || search_mode == TextSearchMode::Phrase;

        if (!need_all_tokens || !query_builder.postings)
        {
            folded_postings.clear();
            break;
        }

        folded_postings.push_back(&*query_builder.postings);
        num_folded_rows += query_builder.postings->cardinality();
    }

    /// Decoding a part of the list pays off only if it skips at least half of the blocks: a token read again
    /// is decoded in whole from the cached segment (see `MergeTreeIndexGranuleText::readPostingsForAnalysis`).
    const UInt64 num_blocks = (token_info.cardinality + IPostingListBlockCodec::BLOCK_SIZE - 1) / IPostingListBlockCodec::BLOCK_SIZE;

    /// The folded postings are clipped to the readable rows already. A folded row selects at most one block.
    if (!folded_postings.empty() && num_folded_rows * 2 <= num_blocks)
    {
        PostingList united_postings;
        const PostingList * rows_postings = folded_postings.front();
        if (folded_postings.size() > 1)
        {
            for (const auto * postings : folded_postings)
                united_postings |= *postings;
            rows_postings = &united_postings;
        }

        PaddedPODArray<UInt32> rows(rows_postings->cardinality());
        rows_postings->toUint32Array(rows.data());
        return PostingsBlockFilter({}, std::move(rows));
    }

    if (readable_rows)
    {
        chassert(!token_info.ranges.empty());
        RowsRange token_rows_range(token_info.ranges.front().begin, token_info.ranges.back().end);

        /// The share of the readable rows estimates the share of the blocks to decode.
        if (readable_rows->countRowsInRange(token_rows_range) * 2 <= token_rows_range.end - token_rows_range.begin + 1)
            return PostingsBlockFilter(readable_rows->getRanges(), std::nullopt);
    }

    return std::nullopt;
}

void TextIndexAnalyzer::setReadableRows(std::vector<RowsRange> readable_ranges)
{
    readable_rows.reset();

    if (!readable_ranges.empty())
        readable_rows.emplace(std::move(readable_ranges));
}

bool TextIndexAnalyzer::addTokenToPatterns(std::string_view token)
{
    bool added = false;

    for (const auto & [pattern, query_hashes] : queries_by_pattern)
    {
        if (pattern->match(token.data(), token.size()))
        {
            added = true;

            for (const auto & query_hash : query_hashes)
                queries_by_token[token].emplace(query_hash);
        }
    }

    return added;
}

std::optional<std::vector<TextIndexAnalyzer::TokenKeyRange>> TextIndexAnalyzer::getPatternTokenKeyRanges() const
{
    if (queries_by_pattern.empty())
        return std::nullopt;

    std::vector<TokenKeyRange> key_ranges;
    key_ranges.reserve(queries_by_pattern.size());

    for (const auto & [pattern, _] : queries_by_pattern)
    {
        String literal(pattern->getRequiredSubstring());
        if (literal.empty())
            return std::nullopt;

        /// An anchored kind compares bytes: the constructor demotes a case-insensitive one to `General`.
        /// That is the order the dictionary is sorted in, so such a pattern matches inside one key range.
        switch (pattern->getMatchKind())
        {
            case RegexpMatchKind::Prefix:
                key_ranges.emplace_back(literal, firstStringThatIsGreaterThanAllStringsWithPrefix(literal));
                break;
            case RegexpMatchKind::Exact:
                key_ranges.emplace_back(literal, literal);
                break;
            case RegexpMatchKind::Suffix:
            case RegexpMatchKind::Substring:
            case RegexpMatchKind::General:
                return std::nullopt;
        }
    }

    return key_ranges;
}

bool TextIndexAnalyzer::canFilterTokensByLiterals() const
{
    if (queries_by_pattern.empty())
        return false;

    return std::ranges::all_of(queries_by_pattern, [](const auto & entry) { return !entry.first->getRequiredSubstring().empty(); });
}

void TextIndexAnalyzer::markPatternCandidateTokens(
    const OptimizedRegularExpression & pattern, const ColumnString & tokens, PaddedPODArray<UInt8> & candidate_marks)
{
    const auto & chars = tokens.getChars();
    const auto & offsets = tokens.getOffsets();
    const size_t literal_size = pattern.getRequiredSubstring().size();

    const UInt8 * const begin = chars.data();
    const UInt8 * const end = begin + chars.size();
    const UInt8 * pos = begin;
    size_t token_idx = 0;

    while (pos < end && end != (pos = pattern.searchRequiredSubstring(pos, end - pos)))
    {
        while (begin + offsets[token_idx] <= pos)
            ++token_idx;

        /// Tokens are stored back to back and are not zero-terminated, so an occurrence may straddle two of
        /// them. One that leaves the token cannot be followed by one inside it, which would start earlier.
        if (pos + literal_size <= begin + offsets[token_idx])
            candidate_marks[token_idx] = 1;

        pos = begin + offsets[token_idx];
        ++token_idx;
    }
}

void TextIndexAnalyzer::matchTokensByLiterals(
    const ColumnString & tokens, PaddedPODArray<UInt8> & candidate_marks, std::vector<size_t> & matched_indices)
{
    const size_t num_tokens = tokens.size();
    candidate_marks.assign(num_tokens, static_cast<UInt8>(0));

    for (const auto & [pattern, _] : queries_by_pattern)
        markPatternCandidateTokens(*pattern, tokens, candidate_marks);

    for (size_t token_idx = 0; token_idx < num_tokens; ++token_idx)
    {
        if (candidate_marks[token_idx] && addTokenToPatterns(tokens.getDataAt(token_idx)))
            matched_indices.push_back(token_idx);
    }
}

bool TextIndexAnalyzer::isTokenNeeded(std::string_view token) const
{
    auto it = queries_by_token.find(token);
    return it != queries_by_token.end() && !it->second.empty();
}

bool TextIndexAnalyzer::hasReadPostings(std::string_view token) const
{
    return tokens_with_postings.contains(token);
}

size_t TextIndexAnalyzer::getNumPatternQueries() const
{
    QueryHashes all_pattern_queries;
    for (const auto & [_, query_hashes] : queries_by_pattern)
    {
        for (const auto & query_hash : query_hashes)
            all_pattern_queries.insert(query_hash);
    }
    return all_pattern_queries.size();
}

void TextIndexAnalyzer::bypassPatternQueries()
{
    QueryHashes all_pattern_queries;
    for (const auto & [_, query_hashes] : queries_by_pattern)
    {
        for (const auto & query_hash : query_hashes)
            all_pattern_queries.insert(query_hash);
    }

    for (const auto & query_hash : all_pattern_queries)
    {
        auto & query_builder = query_builders.at(query_hash);
        query_builder.markBypassed();
        query_builder.is_analysis_incomplete = true;

        for (const auto & [query_token, _] : query_builder.tokens)
            queries_by_token[query_token].erase(query_hash);
    }
}

double TextIndexAnalyzer::estimateQueryCardinality(const QueryBuilder & query_builder, size_t total_rows) const
{
    const auto & query = *query_builder.query;
    chassert(!query.getTokens().empty() || !query.getPatterns().empty());
    const double n = static_cast<double>(total_rows);

    switch (query.getSearchMode())
    {
        case TextSearchMode::All:
        /// A phrase requires all its tokens to be present.
        case TextSearchMode::Phrase:
        {
            /// |intersection| ≈ |C_read| * prod(|Ai|/n) over tokens whose postings are still unread.
            /// When no postings have been read yet, treat the read intersection as the universe (n).
            /// In log-space: log = log(|C_read|) + sum(log(|Ai|)) - num_unread * log(n).
            double log_cardinality = query_builder.postings
                ? std::log(static_cast<double>(query_builder.postings->cardinality()))
                : std::log(n);

            size_t num_unread = 0;
            for (const auto & token : query.getTokens())
            {
                auto it = query_builder.tokens.find(token);
                if (it == query_builder.tokens.end())
                    return 0;

                if (hasReadPostings(token))
                    continue;

                log_cardinality += std::log(static_cast<double>(it->second->cardinality));
                ++num_unread;
            }

            log_cardinality -= static_cast<double>(num_unread) * std::log(n);
            return std::exp(log_cardinality);
        }
        case TextSearchMode::Any:
        {
            /// |union| ≈ n * (1 - (1 - |C_read|/n) * prod(1 - |Ai|/n)) over tokens whose postings are still unread.
            double not_in_any = query_builder.postings
                ? 1.0 - static_cast<double>(query_builder.postings->cardinality()) / n
                : 1.0;

            /// A pattern query declares no tokens, it owns the ones the dictionary scan matched.
            if (query.getTokens().empty())
            {
                for (const auto & [token, token_info] : query_builder.tokens)
                {
                    if (hasReadPostings(token))
                        continue;

                    not_in_any *= (1.0 - static_cast<double>(token_info->cardinality) / n);
                }

                return n * (1.0 - not_in_any);
            }

            for (const auto & token : query.getTokens())
            {
                auto it = query_builder.tokens.find(token);
                if (it != query_builder.tokens.end() && hasReadPostings(token))
                    continue;

                /// Same reasoning as the prior reader-side estimate: a token absent from the
                /// sparse index was filtered as too common at build time ⟹ treat it as covering
                /// all rows, which makes the union saturate at n.
                double token_cardinality = (it == query_builder.tokens.end())
                    ? n
                    : static_cast<double>(it->second->cardinality);

                not_in_any *= (1.0 - token_cardinality / n);
            }

            return n * (1.0 - not_in_any);
        }
    }
}

void TextIndexAnalyzer::analyzeCardinalitiesAndBypassHints(double selectivity_threshold, size_t total_rows)
{
    if (total_rows == 0)
        return;

    const double cardinality_threshold = static_cast<double>(total_rows) * selectivity_threshold;

    for (auto & [_, query_builder] : query_builders)
    {
        if (query_builder.is_failed || query_builder.is_bypassed)
            continue;

        const auto & query = *query_builder.query;
        if (query.getDirectReadMode() != TextIndexDirectReadMode::Hint)
            continue;

        /// A pure-pattern query is estimated from the tokens the dictionary scan discovered.
        if (query.getTokens().empty() && query_builder.tokens.empty())
            continue;

        double estimated_cardinality = estimateQueryCardinality(query_builder, total_rows);

        if (estimated_cardinality <= cardinality_threshold)
        {
            ProfileEvents::increment(ProfileEvents::TextIndexUseHint);
        }
        else
        {
            /// Drop the query from `queries_by_token` so pattern discovery and `isTokenNeeded`
            /// stop reactivating it; `postings`/`rows_range` are preserved for `mayBeTrueOnGranule`.
            query_builder.markBypassed();
            ProfileEvents::increment(ProfileEvents::TextIndexDiscardHint);

            auto hash = query.getHash();
            for (const auto & query_token : query.getTokens())
                queries_by_token[query_token].erase(hash);

            for (const auto & [query_token, _] : query_builder.tokens)
                queries_by_token[query_token].erase(hash);
        }
    }
}

void TextIndexAnalyzer::detachQueryFromTokens(const UInt128 & query_hash, const QueryBuilder & query_builder)
{
    /// Detach the full declared token set so yet-unseen tokens stop passing isTokenNeeded.
    for (const auto & query_token : query_builder.query->getTokens())
        queries_by_token[query_token].erase(query_hash);

    /// Also detach already-discovered dynamic pattern tokens (not in `query->getTokens`).
    for (const auto & [query_token, _] : query_builder.tokens)
        queries_by_token[query_token].erase(query_hash);
}

TextIndexColumnSource TextIndexAnalyzer::getColumnSource(const TextSearchQuery & query, size_t num_rows_in_part, double hint_max_selectivity) const
{
    if (query.getTokens().empty() && query.getPatterns().empty())
    {
        /// Token and phrase searches with no search tokens never match (row-level returns 0, e.g. when a
        /// postprocessor maps every needle token to empty). Encode this as an explicit no-match so direct
        /// read agrees with the row-scan path; otherwise an always-true virtual column would wrongly keep
        /// all rows once granule pruning cannot mask it (e.g. under OR).
        if (query.getFunctionName() == "hasAnyTokens" || query.getFunctionName() == "hasAllTokens"
            || query.getSearchMode() == TextSearchMode::Phrase)
            return TextIndexColumnSource::AlwaysFalse;

        /// Always return true for empty needles.
        return TextIndexColumnSource::AlwaysTrue;
    }

    const auto & query_builder = getQueryBuilder(query);

    /// Query is definitely false (e.g. a required token in All mode is missing).
    if (query_builder.is_failed)
        return TextIndexColumnSource::AlwaysFalse;

    if (query_builder.is_bypassed)
        return query.getDirectReadMode() == TextIndexDirectReadMode::Hint ? TextIndexColumnSource::AlwaysTrue : TextIndexColumnSource::Predicate;

    if (query.getSearchMode() != TextSearchMode::Phrase || query.getDirectReadMode() != TextIndexDirectReadMode::Exact || num_rows_in_part == 0)
        return TextIndexColumnSource::Postings;

    /// Reading large position lists for common phrases is slower than evaluating `hasPhrase` on the column.
    /// Estimate the phrase cardinality as the intersection of its tokens, taken as independent.
    /// Cardinalities (granule) and `num_rows_in_part` (part) share scale - a text index has whole-part granularity.
    double log_cardinality = 0.0;
    for (const auto & token : query.getTokens())
    {
        auto it = all_token_infos.find(token);
        if (it == all_token_infos.end())
            return TextIndexColumnSource::Postings;
        log_cardinality += std::log(static_cast<double>(it->second->cardinality));
    }

    log_cardinality -= static_cast<double>(query.getTokens().size() - 1) * std::log(static_cast<double>(num_rows_in_part));
    return std::exp(log_cardinality) > static_cast<double>(num_rows_in_part) * hint_max_selectivity
        ? TextIndexColumnSource::Predicate
        : TextIndexColumnSource::Postings;
}

void TextIndexAnalyzer::markAllQueriesFailed()
{
    always_false = true;

    for (auto & [query_hash, query_builder] : query_builders)
    {
        if (query_builder.is_failed)
            continue;

        query_builder.markFailed();
        detachQueryFromTokens(query_hash, query_builder);
    }
}

template <typename Operation>
void TextIndexAnalyzer::processTokenOperation(std::string_view token, Operation && operation)
{
    /// Copy the set of query hashes before iterating, because
    /// erasing a failed query from queries_by_token below may
    /// mutate this very set (when query_token == token).
    auto token_queries = queries_by_token.at(token);

    for (const auto & query_hash : token_queries)
    {
        auto & query_builder = query_builders.at(query_hash);
        if (query_builder.is_failed || query_builder.is_bypassed)
            continue;

        operation(query_builder);

        if (query_builder.is_failed)
        {
            detachQueryFromTokens(query_hash, query_builder);

            /// One failed query in `All` global mode proves the whole conjunction false in this
            /// part; the remaining queries cannot contribute to the result, so fail them all.
            if (global_search_mode == TextSearchMode::All)
                markAllQueriesFailed();
        }
    }
}

}
