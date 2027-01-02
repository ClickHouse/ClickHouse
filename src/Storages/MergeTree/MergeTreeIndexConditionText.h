#pragma once

#include <algorithm>
#include <atomic>
#include <mutex>
#include <unordered_map>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Storages/MergeTree/TextIndexDictionaryDFA.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class TextIndexTokensCache;
using TextIndexTokensCachePtr = std::shared_ptr<TextIndexTokensCache>;

class TextIndexHeaderCache;
using TextIndexHeaderCachePtr = std::shared_ptr<TextIndexHeaderCache>;

class TextIndexPostingsCache;
using TextIndexPostingsCachePtr = std::shared_ptr<TextIndexPostingsCache>;

class TokensCardinalitiesCache;
using TokensCardinalitiesCachePtr = std::shared_ptr<TokensCardinalitiesCache>;

struct ITokenizer;
using TokenizerPtr = const ITokenizer *;

enum class TextSearchMode : uint8_t
{
    Any,
    All,
    Phrase,
};

enum class TextIndexDirectReadMode : uint8_t
{
    /// Do not use direct read.
    None,
    /// Use direct read and remove the original condition.
    Exact,
    /// Use direct read and add a hint to the original condition.
    Hint,
};

/// Bounds the work and memory spent on dictionary automata (see `TextIndexDictionaryDFA`) by all `LIKE` patterns of one
/// query and index, and lets identical patterns share their automata. A single automaton is capped by `pattern_limit`,
/// but without a shared budget, a query with many patterns (e.g. hundreds of `OR`ed `LIKE`s) would build and keep one
/// automaton per pattern. The budget is owned by the `MergeTreeIndexText` of the query, so that all conditions created
/// from it share it: with `use_constant_folding_in_index_analysis`, there is one condition per partition, and each of
/// them would otherwise compile all patterns again with a fresh budget.
/// A pattern which gets no automaton uses the regular dictionary scan, so the budget only affects speed.
struct TextIndexAutomatonBudget
{
    static constexpr size_t pattern_limit = 256 * 1024;
    static constexpr size_t total_limit = 4 * 1024 * 1024;

    /// Returns how much memory the next automaton may use, 0 if the budget is spent.
    size_t available() const { return std::min(remaining.load(), pattern_limit); }
    /// Charges `bytes`, saturating at zero.
    void charge(size_t bytes)
    {
        size_t current = remaining.load();
        while (!remaining.compare_exchange_weak(current, current - std::min(current, bytes))) {}
    }

    /// Returns true and sets `automaton` if an attempt for `key` has been made before. A null `automaton` is a cached
    /// failure: building it again would waste the time again and fail again.
    bool lookup(const String & key, std::shared_ptr<const TextIndexDictionaryDFA> & automaton) const
    {
        std::lock_guard lock(mutex);
        auto it = built.find(key);
        if (it == built.end())
            return false;
        automaton = it->second;
        return true;
    }
    void store(const String & key, std::shared_ptr<const TextIndexDictionaryDFA> automaton)
    {
        std::lock_guard lock(mutex);
        built.emplace(key, std::move(automaton));
    }

    std::atomic<size_t> remaining{total_limit};

private:
    mutable std::mutex mutex;
    /// Keyed by the kind of the pattern, its options and its text, see `TextSearchQuery`.
    std::unordered_map<String, std::shared_ptr<const TextIndexDictionaryDFA>> built;
};

using TextIndexAutomatonBudgetPtr = std::shared_ptr<TextIndexAutomatonBudget>;

struct TextSearchQuery;
using TextSearchQueryPtr = std::shared_ptr<TextSearchQuery>;

/// Represents a single text-search function
struct TextSearchQuery
{
    TextSearchQuery(
        String function_name_,
        TextSearchMode search_mode_,
        TextIndexDirectReadMode direct_read_mode_,
        VectorWithMemoryTracking<String> tokens_,
        std::vector<OptimizedRegularExpression> patterns_,
        VectorWithMemoryTracking<String> phrase_tokens_,
        TextIndexAutomatonBudget * automaton_budget);

    /// Searches for any or all of `tokens`.
    static TextSearchQueryPtr fromTokens(
        String function_name,
        TextSearchMode search_mode,
        TextIndexDirectReadMode direct_read_mode,
        VectorWithMemoryTracking<String> tokens);

    /// Searches for the tokens that match any of `patterns`.
    static TextSearchQueryPtr fromPatterns(
        String function_name,
        TextIndexDirectReadMode direct_read_mode,
        std::vector<OptimizedRegularExpression> patterns,
        TextIndexAutomatonBudget * automaton_budget);

    /// Searches for `phrase_tokens` in the given order, which may contain duplicates.
    static TextSearchQueryPtr fromPhrase(
        String function_name,
        TextIndexDirectReadMode direct_read_mode,
        VectorWithMemoryTracking<String> phrase_tokens);

    [[nodiscard]] const String & getFunctionName() const { return function_name; }
    [[nodiscard]] TextSearchMode getSearchMode() const { return search_mode; }
    [[nodiscard]] TextIndexDirectReadMode getDirectReadMode() const { return direct_read_mode; }
    [[nodiscard]] const VectorWithMemoryTracking<String> & getTokens() const { return tokens; }
    [[nodiscard]] const std::vector<OptimizedRegularExpression> & getPatterns() const { return patterns; }
    [[nodiscard]] const auto & getPatternAutomata() const { return pattern_automata; }
    [[nodiscard]] const VectorWithMemoryTracking<String> & getPhraseTokens() const { return phrase_tokens; }
    [[nodiscard]] UInt128 getHash() const { return hash; }

private:
    void initializeHash();

    /// Fields are immutable after construction, otherwise the precomputed hash becomes stale.
    String function_name;
    TextSearchMode search_mode;
    TextIndexDirectReadMode direct_read_mode;
    /// Sorted in the constructor. For a phrase, the distinct tokens of `phrase_tokens`.
    VectorWithMemoryTracking<String> tokens;
    std::vector<OptimizedRegularExpression> patterns;
    /// Compiled once per query, shared by the dictionary readers of all parts.
    /// A null entry means this pattern uses the existing literal/matcher scan.
    std::vector<std::shared_ptr<const TextIndexDictionaryDFA>> pattern_automata;
    /// Not sorted, not deduplicated.
    VectorWithMemoryTracking<String> phrase_tokens;
    /// Precomputed in the constructor because getHash is called on hot paths.
    UInt128 hash{};
};

class MergeTreeIndexTextPreprocessor;
using MergeTreeIndexTextPreprocessorPtr = std::shared_ptr<MergeTreeIndexTextPreprocessor>;

class MergeTreeIndexTextPostprocessor;
using MergeTreeIndexTextPostprocessorPtr = std::shared_ptr<MergeTreeIndexTextPostprocessor>;

class DataTypeMap;
class DataTypeTuple;

/// Returns the subcolumn `m.key_<key>` that `optimize_functions_to_subcolumns` reads for `m[key]`, or `std::nullopt`.
std::optional<String> getMapElementSubcolumnName(const String & map_column_name, const DataTypeMap & map_type, Field key);

/// Returns the subcolumn `t.<element>` that reads `tupleElement(t, element)`, or `std::nullopt` if there is none.
std::optional<String> getTupleElementSubcolumnName(const String & tuple_column_name, const DataTypeTuple & tuple_type, const Field & element);

/// Returns the subcolumn of a table column that a chain of `tupleElement` and map `arrayElement` reads, e.g. `t.n.k` for `t.1.1`
/// or `t.n.key_k` for `tupleElement(t, 'n')['k']`, or `std::nullopt`.
std::optional<String> getElementChainSubcolumnName(const ActionsDAG::Node & node, const IsShadowingColumn & is_shadowing_column);

/// Condition for text index.
/// Unlike conditions for other indexes, it can be used after analysis
/// of granules on reading from text index step (see MergeTreeReaderTextIndex)
class MergeTreeIndexConditionText final : public IMergeTreeIndexCondition, public WithContext
{
public:
    MergeTreeIndexConditionText(
        const ActionsDAG::Node * predicate,
        ContextPtr context_,
        const Block & index_sample_block,
        const std::optional<String> & normalized_index_column_name_,
        const std::optional<String> & map_element_subcolumn_name_,
        const std::optional<String> & tuple_element_subcolumn_name_,
        TokenizerPtr tokenizer_,
        MergeTreeIndexTextPreprocessorPtr preprocessor_,
        MergeTreeIndexTextPostprocessorPtr postprocessor_,
        bool has_positions_,
        IsShadowingColumn is_column_shadowing_map_subcolumn_,
        JSONIndexArgumentTypes json_argument_types_,
        TextIndexAutomatonBudgetPtr automaton_budget_ = nullptr);

    ~MergeTreeIndexConditionText() override = default;
    static bool isSupportedFunction(const String & function_name);
    /// `hasAnyTokenLike` and `hasAllTokenLike`.
    static bool isPerTokenPatternFunction(const String & function_name);
    /// Whether these functions without a tokenizer argument apply the preprocessor to their input and patterns:
    /// only a case-mapping preprocessor of an index without a postprocessor.
    [[nodiscard]] bool appliesPreprocessorToTokenPatterns() const;

    /// The text search functions that take the tokenizer, the preprocessor or the postprocessor of a text index over the
    /// expression they read instead of their own (see `TextIndexDAGReplacer`). has/hasAll/hasAny bypass all three.
    static bool needApplyTokenizer(const String & function_name);
    static bool needApplyPreprocessor(const String & function_name);
    static bool needApplyPostprocessor(const String & function_name);
    [[nodiscard]] TextIndexDirectReadMode getDirectReadMode(const String & function_name) const;

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;
    [[nodiscard]] bool mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override;
    [[nodiscard]] std::string getDescription() const override;

    [[nodiscard]] bool hasSearchPatterns() const;
    [[nodiscard]] UInt128 getSearchPatternsHash() const { return search_patterns_hash; }
    [[nodiscard]] const std::vector<String> & getAllSearchTokens() const { return all_search_tokens; }
    [[nodiscard]] const std::unordered_map<UInt128, TextSearchQueryPtr> & getAllSearchQueries() const { return all_search_queries; }
    [[nodiscard]] TextSearchMode getGlobalSearchMode() const { return global_search_mode; }
    [[nodiscard]] const Block & getHeader() const { return header; }

    /// Create text search query for the function node if it is suitable for optimization.
    /// A query with nothing to search only rewrites the function to the index tokenizer.
    [[nodiscard]] TextSearchQueryPtr createTextSearchQuery(const ActionsDAG::Node & node) const;
    /// Whether the index can answer the predicate of the function node.
    [[nodiscard]] bool canAnswerFunctionNode(const ActionsDAG::Node & node) const;
    /// Whether `node` is the index expression itself, not an expression the index answers through it,
    /// such as an element of an indexed `mapValues` or a JSON path.
    [[nodiscard]] bool isIndexExpression(const ActionsDAG::Node & node) const;
    /// Returns the name of the virtual column that replaces the function node of the query,
    /// or nothing if the query is not one of this condition or cannot be read directly.
    [[nodiscard]] std::optional<String> tryGetVirtualColumnName(const TextSearchQuery & query, const String & index_name) const;

    [[nodiscard]] TextIndexTokensCachePtr tokensCache() const { return tokens_cache; }
    [[nodiscard]] TextIndexHeaderCachePtr headerCache() const { return header_cache; }
    [[nodiscard]] TextIndexPostingsCachePtr postingsCache() const { return postings_cache; }
    [[nodiscard]] TokensCardinalitiesCachePtr cardinalitiesCache() const { return cardinalities_cache; }
    [[nodiscard]] bool useGlobalHeaderCache() const { return use_global_header_cache; }

    [[nodiscard]] TokenizerPtr getTokenizer() const { return tokenizer; }
    [[nodiscard]] MergeTreeIndexTextPreprocessorPtr getPreprocessor() const { return preprocessor; }
    [[nodiscard]] MergeTreeIndexTextPostprocessorPtr getPostprocessor() const { return postprocessor; }

private:
    /// Uses RPN like KeyCondition
    struct RPNElement
    {
        enum Function
        {
            /// Atoms
            FUNCTION_EQUALS,
            FUNCTION_HAS_ANY_ELEMENTS,
            FUNCTION_HAS_ANY_TOKENS,
            FUNCTION_HAS_ALL_TOKENS,
            FUNCTION_HAS_PHRASE,
            FUNCTION_LIKE,
            /// Can take any value
            FUNCTION_UNKNOWN,
            /// Operators
            FUNCTION_NOT,
            FUNCTION_AND,
            FUNCTION_OR,
            /// Constants
            ALWAYS_FALSE,
            ALWAYS_TRUE,
        };

        Function function = FUNCTION_UNKNOWN;
        std::vector<TextSearchQueryPtr> text_search_queries;
    };

    using RPN = std::vector<RPNElement>;

    bool traverseAtomNode(const RPNBuilderTreeNode & node, RPNElement & out) const;

    /// Whether the function accepts a tokenizer definition as its third argument and the given node
    /// is a constant one that denotes the index tokenizer.
    [[nodiscard]] bool tokenizerArgumentMatchesIndex(const String & function_name, const RPNBuilderTreeNode & node) const;

    /// `allow_direct_read = false` keeps the index from replacing the predicate: the search query then
    /// only skips granules, for a predicate that implies the query but is not equivalent to it.
    /// `condition_node` is the whole condition if `function_node` is a part of it, e.g. `position` in `position(m['k'], 'x') > 0`.
    /// It is checked to be false for a key the map does not hold.
    bool traverseFunctionNode(
        const RPNBuilderFunctionTreeNode & function_node,
        const RPNBuilderTreeNode & argument_node,
        DataTypePtr value_type,
        Field value_field,
        RPNElement & out,
        bool allow_direct_read = true,
        const RPNBuilderFunctionTreeNode * condition_node = nullptr) const;

    /// Whether `JSONAllValues` can answer `function_name(node, value)`; `node` reads a JSON path, possibly under a cast.
    [[nodiscard]] bool canSearchJSONAllValues(
        const RPNBuilderTreeNode & node, const String & function_name, const DataTypePtr & value_type, const Field & value) const;
    /// Whether the text of every value of a JSON path of type `path_type` that equals `needle` has the tokens of `needle`.
    [[nodiscard]] bool equalValuesContainTokens(const IDataType & path_type, const String & needle) const;

    /// Answers a `LIKE` pattern by scanning the dictionary for matching tokens. A map key or value is tokenized on its own,
    /// so it works like a string. Returns false if the pattern, the tokenizer or the settings do not allow the scan.
    /// `allow_affix_patterns`: also accept patterns other than '%needle%', see `allow_arbitrary_patterns` of `stringLikeToPatterns`.
    /// `allow_exact_mode`: read in `Exact` mode if the pattern allows it, otherwise the index can be used only as a hint.
    bool trySearchLikePattern(
        const String & function_name,
        const Field & pattern,
        bool case_insensitive,
        bool ascii_case_folding,
        bool allow_affix_patterns,
        bool allow_exact_mode,
        RPNElement & out) const;

    /// `position(haystack, 'needle')`, `countSubstrings(haystack, 'needle')` and their `UTF8` and `CaseInsensitive` variants,
    /// used directly as a condition or compared with a constant so that the comparison rejects the zero result.
    bool traverseSubstringSearchNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const;

    [[nodiscard]] TextIndexDirectReadMode getHintOrNoneMode() const;

    bool traverseMapElementKeyNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const;
    [[nodiscard]] bool traverseMapElementValueNode(
        const RPNBuilderFunctionTreeNode & function_node,
        const RPNBuilderTreeNode & index_column_node,
        const Field & const_value) const;
    bool traverseJSONSubcolumnKeyNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const;

    /// A row without the key reads the map value type's default, for which `mapValues` stores no term.
    /// True when the predicate the plan runs on such a row may hold.
    [[nodiscard]] bool absentMapValueMatches(const String & function_name, const VectorWithMemoryTracking<String> & tokens) const;

    /// Returns true if the node represents `arrayElement(map_col, 'key')`
    /// and there is a text index built on `mapValues(map_col)`.
    [[nodiscard]] bool hasIndexForMapElementValue(const RPNBuilderTreeNode & node) const;

    /// Returns true if the index and the node read the same map or tuple element, one as a function
    /// (`m['key']`, `tupleElement(t, 'a')`) and the other as its subcolumn (`m.key_<key>`, `t.a`).
    [[nodiscard]] bool hasIndexForMapElementSubcolumn(const RPNBuilderTreeNode & node) const;

    /// Returns the constant key of `m['key']` (`arrayElement` or `m.key_<key>` subcolumn) on this
    /// index's column.
    [[nodiscard]] std::optional<String> tryGetMapElementKeyForIndexColumn(const RPNBuilderTreeNode & node) const;

    /// A `keyValuePairs` index in the (column, constant) shape; currently only `m['key'] = 'value'`.
    bool traverseMapElementKeyValueNode(
        const String & function_name,
        const RPNBuilderTreeNode & index_column_node,
        TextIndexDirectReadMode direct_read_mode,
        const DataTypePtr & value_type,
        const Field & value_field,
        RPNElement & out) const;

    /// `m['key'] IN (...)` and `has(array, m['key'])`: one pair token per element, searched as one `Any` query.
    bool traverseMapElementKeyValueSetNode(
        const RPNBuilderTreeNode & lhs,
        const RPNBuilderTreeNode & rhs,
        const String & function_name,
        RPNElement & out) const;

    /// `mapContainsKeyValue(m, 'key', 'value')`: both pair tokens, searched as one `Any` query.
    bool traverseMapContainsKeyValueNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const;

    /// `compact` is valid only for `All` queries; `Any` queries must keep covered tokens.
    [[nodiscard]] VectorWithMemoryTracking<String> stringToTokens(const Field & field, bool compact) const;
    [[nodiscard]] VectorWithMemoryTracking<String> stringToTokens(std::string_view raw, bool compact) const;
    [[nodiscard]] VectorWithMemoryTracking<String> substringToTokens(const Field & field, bool is_prefix, bool is_suffix) const;
    [[nodiscard]] VectorWithMemoryTracking<String> stringLikeToTokens(const Field & field) const;

    /// Builds the OR-list of token sets for a `match`-style regexp, folding the required substring
    /// into every alternative. Returns an empty list when the regexp imposes no token requirement.
    [[nodiscard]] std::vector<VectorWithMemoryTracking<String>> regexpToTokensForQueries(const String & regexp_string) const;
    /// Supports '%needle%', 'needle%' and '%needle'. See isInfixPattern for which of them is exact.
    /// `allow_arbitrary_patterns` needs a non-nullable value: an exact read of a NULL raises in the fallback (#113332).
    /// `ascii_case_folding`: the case-insensitive search folds ASCII letters only, as `positionCaseInsensitive` does, not `ilike`.
    [[nodiscard]] std::vector<OptimizedRegularExpression>
    stringLikeToPatterns(const Field & field, bool case_insensitive, bool allow_arbitrary_patterns, bool ascii_case_folding = false) const;

    /// `lhs IN rhs`, or `has(rhs, lhs)` with a constant array `rhs`, which the index treats as `lhs IN rhs`.
    bool tryPrepareSetForTextSearch(const RPNBuilderTreeNode & lhs, const RPNBuilderTreeNode & rhs, const String & function_name, RPNElement & out) const;

    [[nodiscard]] bool hasIndexForColumn(const String & column_name) const { return header.has(column_name) || column_name == normalized_index_column_name; }

    /// The argument of `arrayJoin` that has the index. LEFT ARRAY JOIN is `arrayJoin(emptyArrayToSingle(arr))`:
    /// `padded` is set when the index is on `arr`, which does not have the element added for an empty array.
    [[nodiscard]] std::optional<RPNBuilderTreeNode> getIndexedArrayJoinArgument(const RPNBuilderTreeNode & node, bool & padded) const;

    /// Returns true if all tokens must be read for text index analysis
    /// and we cannot exit analysis earlier if some of the tokens are missing in granule.
    /// E.g. "hasAnyTokens(s, 'tokens')" or "hasAllTokens(s, 'tokens1') OR hasAllTokens(s, 'tokens2')""
    static bool requiresReadingAllTokens(const RPNElement & element);

    Block header;
    /// Argument types of the JSON index functions of this index, by position in `header`.
    JSONIndexArgumentTypes json_argument_types;
    /// N when the index is defined over a `FixedString(N)`, directly or as the array element type.
    std::optional<size_t> indexed_fixed_string_size;
    std::optional<String> normalized_index_column_name;
    /// The subcolumn `m.key_<key>` that `optimize_functions_to_subcolumns` makes of the index expression `m['key']`.
    std::optional<String> map_element_subcolumn_name;
    /// The subcolumn `t.<element>` that `optimize_functions_to_subcolumns` makes of the index expression `tupleElement(t, element)`.
    std::optional<String> tuple_element_subcolumn_name;
    IsShadowingColumn is_column_shadowing_map_subcolumn;
    /// A private clone of the index tokenizer when it is stateful, so concurrent conditions do not
    /// share mutable parsing state; null otherwise.
    std::shared_ptr<const ITokenizer> owned_tokenizer;
    TokenizerPtr tokenizer;
    RPN rpn;
    PreparedSetsPtr prepared_sets;

    /// Sorted unique tokens from all RPN elements.
    std::vector<String> all_search_tokens;
    /// Search queries from all RPN elements
    std::unordered_map<UInt128, TextSearchQueryPtr> all_search_queries;
    /// Stable hash of the set of search queries containing patterns.
    UInt128 search_patterns_hash{};
    /// If global mode is All, then we can exit analysis earlier if any token is missing in granule.
    TextSearchMode global_search_mode = TextSearchMode::All;
    /// Reference preprocessor expression
    MergeTreeIndexTextPreprocessorPtr preprocessor;
    bool has_preprocessor;
    /// Reference postprocessor expression
    MergeTreeIndexTextPostprocessorPtr postprocessor;
    bool has_postprocessor;
    /// Shared by the automata of all `LIKE` patterns of this condition, and of the other conditions of the same index.
    TextIndexAutomatonBudgetPtr automaton_budget;
    /// Whether the index has position data for phrase queries.
    bool has_positions = false;
    /// Cache for tokens and their infos (cardinality, etc.)
    TextIndexTokensCachePtr tokens_cache;
    /// Cache for headers of the text index
    TextIndexHeaderCachePtr header_cache;
    /// Whether the global header cache is used or a local per-query one.
    bool use_global_header_cache = false;
    /// Cache for posting lists of tokens (and phrase-search results, keyed with the Phrase discriminator).
    TextIndexPostingsCachePtr postings_cache;
    /// Cache for tokens cardinalities
    TokensCardinalitiesCachePtr cardinalities_cache;
};

static constexpr std::string_view TEXT_INDEX_VIRTUAL_COLUMN_PREFIX = "__text_index_";
bool isTextIndexVirtualColumn(const String & column_name);

}
