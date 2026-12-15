#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>

#include "config.h"

#include <algorithm>
#include <set>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/RegexpUtils.h>
#include <Common/isValidUTF8.h>
#include <Common/likePatternToRegexp.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/NestedUtils.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/MultiSearchImpl.h>
#include <Functions/checkHyperscanRegexp.h>
#include <Functions/hasAnyAllTokens.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Functions/Regexps.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/TokenizerFactory.h>
#include <Interpreters/misc.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPreprocessor.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostprocessor.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/VirtualColumnUtils.h>
#include <absl/container/inlined_vector.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnSet.h>
#include <Functions/FunctionHelpers.h>

namespace ProfileEvents
{
    extern const Event TextIndexDictionaryDFABuilds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool query_plan_text_index_add_hint;
    extern const SettingsBool use_text_index_tokens_cache;
    extern const SettingsBool use_text_index_header_cache;
    extern const SettingsBool use_text_index_postings_cache;
    extern const SettingsUInt64 max_memory_usage;
    extern const SettingsBool use_text_index_like_evaluation_by_dictionary_scan;
    extern const SettingsUInt64 text_index_like_min_pattern_length;
    extern const SettingsBool allow_hyperscan;
    extern const SettingsUInt64 max_hyperscan_regexp_length;
    extern const SettingsUInt64 max_hyperscan_regexp_total_length;
    extern const SettingsBool reject_expensive_hyperscan_regexps;
    extern const SettingsBool use_index_for_in_with_subqueries;
    extern const SettingsBool use_text_index_for_substring_search;
}

TextSearchQuery::TextSearchQuery(
    String function_name_,
    TextSearchMode search_mode_,
    TextIndexDirectReadMode direct_read_mode_,
    VectorWithMemoryTracking<String> tokens_,
    std::vector<OptimizedRegularExpression> patterns_,
    VectorWithMemoryTracking<String> phrase_tokens_,
    TextIndexAutomatonBudget * automaton_budget)
    : function_name(std::move(function_name_))
    , search_mode(search_mode_)
    , direct_read_mode(direct_read_mode_)
    , tokens(std::move(tokens_))
    , patterns(std::move(patterns_))
    , phrase_tokens(std::move(phrase_tokens_))
{
    std::sort(tokens.begin(), tokens.end());
    initializeHash();

    for (const auto & pattern : patterns)
    {
        std::shared_ptr<const TextIndexDictionaryDFA> automaton;

        const bool is_literal = pattern.getMatchKind() == RegexpMatchKind::Prefix || pattern.getMatchKind() == RegexpMatchKind::Exact;
        if (!is_literal && !pattern.getRE2())
        {
            pattern_automata.push_back(nullptr);
            continue;
        }

        /// Other conditions of the same index (e.g. one per partition) compile the same patterns: reuse their automata,
        /// including the failures. The key contains everything the automaton depends on.
        String key;
        if (is_literal)
            key = fmt::format("{}{}", pattern.getMatchKind() == RegexpMatchKind::Prefix ? 'P' : 'E', pattern.getRequiredSubstring());
        else
            key = fmt::format("R{}{}{}", pattern.getRE2()->options().case_sensitive(), static_cast<int>(pattern.getRE2()->options().encoding()), pattern.getRE2()->pattern());
        if (automaton_budget && automaton_budget->lookup(key, automaton))
        {
            pattern_automata.push_back(std::move(automaton));
            continue;
        }

        /// Without a budget (no shared condition), only the per-automaton limit applies.
        const size_t max_memory = automaton_budget ? automaton_budget->available() : TextIndexAutomatonBudget::pattern_limit;
        /// A failed attempt is charged the full limit: RE2 spends time proportional to its memory budget before it gives up.
        size_t charge = max_memory;
        /// If the budget is spent, use the regular dictionary scan.
        if (max_memory > 0)
        {
            if (is_literal)
            {
                ProfileEvents::increment(ProfileEvents::TextIndexDictionaryDFABuilds);
                automaton = TextIndexDictionaryDFA::literal(pattern.getRequiredSubstring(), pattern.getMatchKind() == RegexpMatchKind::Prefix, max_memory);
            }
            else
            {
                /// The existing SQL surface supplies `LIKE` patterns. Leading wildcards
                /// cannot prune ASCII prefixes, so avoid determinizing them altogether.
                std::string prefix;
                bool fold_case = false;
                re2::Regexp * suffix = nullptr;
                const bool has_prefix = pattern.getRE2()->Regexp()->RequiredPrefix(&prefix, &fold_case, &suffix);
                if (suffix)
                    suffix->Decref();
                if (has_prefix && !prefix.empty())
                {
                    ProfileEvents::increment(ProfileEvents::TextIndexDictionaryDFABuilds);
                    automaton = TextIndexDictionaryDFA::fromRegexp(*pattern.getRE2(), max_memory);
                    if (automaton && !automaton->canSkipPrefixes())
                        automaton.reset();
                }
                else
                    charge = 0;
            }
        }
        if (automaton)
            charge = automaton->memoryUsage();
        if (automaton_budget)
        {
            automaton_budget->charge(charge);
            /// The budget only shrinks, so a failure stays a failure.
            automaton_budget->store(key, automaton);
        }
        pattern_automata.push_back(std::move(automaton));
    }
}

void TextSearchQuery::initializeHash()
{
    SipHash hash_state;
    hash_state.update(function_name);
    hash_state.update(search_mode);
    hash_state.update(direct_read_mode);

    hash_state.update(tokens.size());
    for (const auto & token : tokens)
    {
        hash_state.update(token.size());
        hash_state.update(token);
    }

    if (!patterns.empty())
    {
        hash_state.update(patterns.size());
        for (const auto & pattern : patterns)
        {
            if (const auto & re2 = pattern.getRE2())
            {
                hash_state.update(re2->pattern());
            }
            else
            {
                std::string required_substring;
                bool is_trivial = false;
                bool required_substring_is_prefix = false;
                pattern.getAnalyzeResult(required_substring, is_trivial, required_substring_is_prefix);
                hash_state.update(required_substring);
                hash_state.update(is_trivial);
                hash_state.update(required_substring_is_prefix);
                /// Without it `^lit` and `^lit$` would hash the same, as neither compiles a re2 pattern.
                hash_state.update(pattern.getMatchKind());
            }
        }
    }

    if (!phrase_tokens.empty())
    {
        hash_state.update(phrase_tokens.size());
        for (const auto & token : phrase_tokens)
        {
            hash_state.update(token.size());
            hash_state.update(token);
        }
    }

    hash = hash_state.get128();
}

/// The type under `Nullable`, `LowCardinality` and one level of `Array`.
static DataTypePtr removeArrayNullableLowCardinality(const DataTypePtr & type)
{
    auto inner_type = removeNullable(removeLowCardinality(type));
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(inner_type.get()))
        inner_type = removeNullable(removeLowCardinality(array_type->getNestedType()));
    return inner_type;
}

/// Appending zero bytes keeps every term of a value, so `FixedString` padding never hides one.
static bool tokenizerSplitsAtZeroByte(ITokenizer::Type type)
{
    return type == ITokenizer::Type::SplitByNonAlpha
        || type == ITokenizer::Type::Ngrams
        || type == ITokenizer::Type::SparseGrams
        || type == ITokenizer::Type::AsciiCJK
#if USE_ICU
        || type == ITokenizer::Type::Icu
#endif
        ;
}

static std::optional<size_t> tryGetIndexedFixedStringSize(const Block & header)
{
    /// A text index is always defined on a single expression.
    if (header.columns() != 1)
        return std::nullopt;

    auto element_type = removeArrayNullableLowCardinality(header.getByPosition(0).type);
    if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(element_type.get()))
        return fixed_string_type->getN();

    return std::nullopt;
}

MergeTreeIndexConditionText::MergeTreeIndexConditionText(
    const ActionsDAG::Node * predicate,
    ContextPtr context_,
    const Block & index_sample_block,
    const std::optional<String> & normalized_index_column_name_,
    TokenizerPtr tokenizer_,
    MergeTreeIndexTextPreprocessorPtr preprocessor_,
    MergeTreeIndexTextPostprocessorPtr postprocessor_,
    bool has_positions_,
    IsShadowingColumn is_column_shadowing_map_subcolumn_,
    IsShadowingJSONSubcolumn is_shadowing_json_subcolumn_,
    JSONIndexArgumentTypes json_argument_types_,
    TextIndexAutomatonBudgetPtr automaton_budget_)
    : WithContext(context_)
    , header(index_sample_block)
    , json_argument_types(std::move(json_argument_types_))
    , indexed_fixed_string_size(tryGetIndexedFixedStringSize(header))
    , normalized_index_column_name(normalized_index_column_name_)
    , is_column_shadowing_map_subcolumn(std::move(is_column_shadowing_map_subcolumn_))
    , is_shadowing_json_subcolumn(std::move(is_shadowing_json_subcolumn_))
    , owned_tokenizer(tokenizer_ && tokenizer_->isStateful() ? std::shared_ptr<const ITokenizer>(tokenizer_->clone()) : nullptr)
    , tokenizer(owned_tokenizer ? owned_tokenizer.get() : tokenizer_)
    , preprocessor(preprocessor_)
    , has_preprocessor(preprocessor && preprocessor->hasActions())
    , postprocessor(postprocessor_)
    , has_postprocessor(postprocessor && postprocessor->hasActions())
    , automaton_budget(automaton_budget_ ? std::move(automaton_budget_) : std::make_shared<TextIndexAutomatonBudget>())
    , has_positions(has_positions_)
{
    if (!predicate)
    {
        rpn.emplace_back(RPNElement::FUNCTION_UNKNOWN);
        return;
    }

    /// Plain LRU: the caches live for one query and readers sweep the segments in task order.
    /// Not using SLRU, because it would only pin stale entries.
    static constexpr auto cache_policy = "LRU";
    /// Local caches: ~10% of the query memory budget, capped at 200 MiB.
    static constexpr size_t local_cache_size_cap = 200ULL * 1024 * 1024;

    const auto & settings = context_->getSettingsRef();
    const size_t query_memory_limit = settings[Setting::max_memory_usage];
    const size_t local_cache_max_size = query_memory_limit == 0
        ? local_cache_size_cap
        : std::min<size_t>(query_memory_limit / 10, local_cache_size_cap);

    /// If usage of global text index caches is disabled, create local
    /// one to share them between threads that read the same data parts.
    if (settings[Setting::use_text_index_tokens_cache])
        tokens_cache = context_->getTextIndexTokensCache();
    else
        tokens_cache = std::make_shared<TextIndexTokensCache>(cache_policy, local_cache_max_size, 0, /*size_ratio=*/ 0.0);

    use_global_header_cache = settings[Setting::use_text_index_header_cache];
    if (use_global_header_cache)
        header_cache = context_->getTextIndexHeaderCache();
    else
        header_cache = std::make_shared<TextIndexHeaderCache>(cache_policy, local_cache_max_size, 0, /*size_ratio=*/ 0.0);

    if (settings[Setting::use_text_index_postings_cache])
        postings_cache = context_->getTextIndexPostingsCache();
    else
        postings_cache = std::make_shared<TextIndexPostingsCache>(cache_policy, local_cache_max_size, 0, /*size_ratio=*/ 0.0);

    rpn = std::move(RPNBuilder<RPNElement>(
        predicate,
        context_,
        [&](const RPNBuilderTreeNode & node, RPNElement & out)
        {
            return this->traverseAtomNode(node, out);
        }).extractRPN());

    NameSet all_search_tokens_set;

    for (const auto & element : rpn)
    {
        for (const auto & search_query : element.text_search_queries)
        {
            all_search_tokens_set.insert(search_query->getTokens().begin(), search_query->getTokens().end());
            all_search_queries[search_query->getHash()] = search_query;
        }

        if (requiresReadingAllTokens(element))
            global_search_mode = TextSearchMode::Any;
    }

    std::vector<UInt128> pattern_hashes;
    for (const auto & [query_hash, query] : all_search_queries)
    {
        if (!query->getPatterns().empty())
            pattern_hashes.emplace_back(query_hash);
    }
    std::ranges::sort(pattern_hashes);

    SipHash pattern_hash_state;
    pattern_hash_state.update(pattern_hashes.size());
    for (const auto & pattern_hash : pattern_hashes)
        pattern_hash_state.update(pattern_hash);
    search_patterns_hash = pattern_hash_state.get128();

    all_search_tokens = Names(all_search_tokens_set.begin(), all_search_tokens_set.end());
    std::ranges::sort(all_search_tokens); /// Technically not necessary but leads to nicer read patterns on sorted dictionary blocks
    cardinalities_cache = std::make_shared<TokensCardinalitiesCache>(all_search_tokens);
}

bool MergeTreeIndexConditionText::requiresReadingAllTokens(const RPNElement & element)
{
    switch (element.function)
    {
        case RPNElement::FUNCTION_OR:
        case RPNElement::FUNCTION_NOT:
        case RPNElement::FUNCTION_HAS_ANY_TOKENS:
        {
            return true;
        }
        case RPNElement::FUNCTION_AND:
        case RPNElement::FUNCTION_EQUALS:
        case RPNElement::FUNCTION_LIKE:
        case RPNElement::FUNCTION_HAS_ALL_TOKENS:
        case RPNElement::FUNCTION_HAS_PHRASE:
        case RPNElement::FUNCTION_UNKNOWN:
        case RPNElement::ALWAYS_TRUE:
        case RPNElement::ALWAYS_FALSE:
        {
            return false;
        }
        case RPNElement::FUNCTION_HAS_ANY_ELEMENTS:
        {
            return element.text_search_queries.size() != 1;
        }
    }
}

bool MergeTreeIndexConditionText::isSupportedFunction(const String & function_name)
{
    return function_name == "hasToken"
        || function_name == "hasAnyTokens"
        || function_name == "hasAllTokens"
        || function_name == "hasPhrase"
        || function_name == "equals"
        || function_name == "mapContainsKey"
        || function_name == "mapContainsKeyLike"
        || function_name == "mapContainsValue"
        || function_name == "mapContainsValueLike"
        || function_name == "has"
        || function_name == "hasAny"
        || function_name == "hasAll"
        || function_name == "like"
        || function_name == "ilike"
        || function_name == "hasTokenOrNull"
        || function_name == "startsWith"
        || function_name == "endsWith"
        || function_name == "match"
        || function_name == "fullMatch"
        || function_name == "multiSearchAny"
        || function_name == "multiSearchAnyUTF8"
        || function_name == "multiSearchAnyCaseInsensitive"
        || function_name == "multiSearchAnyCaseInsensitiveUTF8"
        || function_name == "multiMatchAny";
}

bool MergeTreeIndexConditionText::needApplyTokenizer(const String & function_name)
{
    return function_name == "hasAllTokens" || function_name == "hasAnyTokens" || function_name == "hasPhrase";
}

bool MergeTreeIndexConditionText::needApplyPreprocessor(const String & function_name)
{
    return function_name == "hasToken" || function_name == "hasAllTokens" || function_name == "hasAnyTokens" || function_name == "hasPhrase";
}

bool MergeTreeIndexConditionText::needApplyPostprocessor(const String & function_name)
{
    return function_name == "hasToken" || function_name == "hasAllTokens" || function_name == "hasAnyTokens" || function_name == "hasPhrase";
}

bool MergeTreeIndexConditionText::tokenizerArgumentMatchesIndex(const String & function_name, const RPNBuilderTreeNode & node) const
{
    /// The third argument of hasToken is a start position, not a tokenizer.
    if (function_name != "hasAnyTokens" && function_name != "hasAllTokens" && function_name != "hasPhrase")
        return false;

    Field const_value;
    DataTypePtr const_type;

    if (!node.tryGetConstant(const_value, const_type) || const_value.getType() != Field::Types::String)
        return false;

    auto argument_tokenizer = TokenizerFactory::instance().get(const_value.safeGet<String>());
    if (argument_tokenizer->getDescription() != tokenizer->getDescription())
        return false;

    return true;
}

TextIndexDirectReadMode MergeTreeIndexConditionText::getHintOrNoneMode() const
{
    const auto & settings = getContext()->getSettingsRef();
    return settings[Setting::query_plan_text_index_add_hint] ? TextIndexDirectReadMode::Hint : TextIndexDirectReadMode::None;
}

TextIndexDirectReadMode MergeTreeIndexConditionText::getDirectReadMode(const String & function_name) const
{
    const bool is_array_tokenizer = (tokenizer->getType() == ITokenizer::Type::Array);

    /// One token per pair, so each of these is a union of posting lists: one per set element for `IN` and per array
    /// element for `has(array, m['key'])`, two for `mapContainsKeyValue`. Nothing else is supported yet.
    if (tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
    {
        const bool is_exact = function_name == "equals" || function_name == "in" || function_name == "globalIn"
            || function_name == "has" || function_name == "mapContainsKeyValue";
        return is_exact ? TextIndexDirectReadMode::Exact : TextIndexDirectReadMode::None;
    }

    if (function_name == "hasToken"
        || function_name == "hasAnyTokens"
        || function_name == "hasAllTokens")
    {
        return TextIndexDirectReadMode::Exact;
    }

    if (function_name == "hasPhrase")
        return has_positions ? TextIndexDirectReadMode::Exact : getHintOrNoneMode();

    /// Exact mode requires array tokenizer with neither pre- nor postprocessor.
    const bool can_be_exact_read_mode = is_array_tokenizer && !has_preprocessor && !has_postprocessor;

    if (function_name == "equals"
        || function_name == "has"
        || function_name == "mapContainsKey"
        || function_name == "mapContainsValue"
        || function_name == "hasAll")
    {
        /// These functions compare the searched token as a whole and therefore
        /// exact direct read is only possible with array token extractor, that doesn't
        /// split documents into tokens. Otherwise we can only use direct read as a hint.
        return can_be_exact_read_mode ? TextIndexDirectReadMode::Exact : getHintOrNoneMode();
    }

    if (function_name == "hasAny" || function_name == "in" || function_name == "globalIn")
    {
        /// These functions create one text search query per element unless the elements are folded into
        /// one query for exact direct read, so we can't use direct read as a hint.
        return can_be_exact_read_mode ? TextIndexDirectReadMode::Exact : TextIndexDirectReadMode::None;
    }

    if (function_name == "like"
        || function_name == "startsWith"
        || function_name == "endsWith"
        || function_name == "mapContainsKeyLike"
        || function_name == "mapContainsValueLike")
    {
        return getHintOrNoneMode();
    }

    return TextIndexDirectReadMode::None;
}

TextSearchQueryPtr MergeTreeIndexConditionText::createTextSearchQuery(const ActionsDAG::Node & node) const
{
    RPNElement rpn_element;
    RPNBuilderTreeNode rpn_node(&node, getContext());

    if (!traverseAtomNode(rpn_node, rpn_element))
        return nullptr;

    if (rpn_element.text_search_queries.size() != 1)
        return nullptr;

    return rpn_element.text_search_queries.front();
}

bool MergeTreeIndexConditionText::canAnswerFunctionNode(const ActionsDAG::Node & node) const
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.children.size() != 3)
        return true;

    const auto function_name = node.function_base->getName();
    /// The third argument is an ESCAPE character for `like`/`ilike` and the searched value for
    /// `mapContainsKeyValue`, not a tokenizer.
    if (function_name == "like" || function_name == "ilike" || function_name == "mapContainsKeyValue")
        return true;

    RPNBuilderTreeNode rpn_node(&node, getContext());
    const auto function_node = rpn_node.toFunctionNode();

    return tokenizerArgumentMatchesIndex(function_name, function_node.getArgumentAt(2));
}

bool MergeTreeIndexConditionText::isIndexExpression(const ActionsDAG::Node & node) const
{
    return hasIndexForColumn(unwrapLosslessConversion(RPNBuilderTreeNode(&node, getContext())).getColumnName());
}

std::optional<String> MergeTreeIndexConditionText::tryGetVirtualColumnName(const TextSearchQuery & query, const String & index_name) const
{
    if (query.getTokens().empty() && query.getPatterns().empty() && query.getDirectReadMode() == TextIndexDirectReadMode::Hint)
        return std::nullopt;

    auto query_hash = query.getHash();
    if (!all_search_queries.contains(query_hash))
        return std::nullopt;

    auto hash_str = getSipHash128AsHexString(query_hash);
    return fmt::format("{}{}_{}_{}", TEXT_INDEX_VIRTUAL_COLUMN_PREFIX, index_name, query.getFunctionName(), hash_str);
}

bool MergeTreeIndexConditionText::alwaysUnknownOrTrue() const
{
    return rpnEvaluatesAlwaysUnknownOrTrue(
        rpn,
        {RPNElement::FUNCTION_EQUALS,
         RPNElement::FUNCTION_HAS_ANY_TOKENS,
         RPNElement::FUNCTION_HAS_ALL_TOKENS,
         RPNElement::FUNCTION_HAS_PHRASE,
         RPNElement::FUNCTION_LIKE,
         RPNElement::FUNCTION_HAS_ANY_ELEMENTS});
}

namespace
{

/// Returns whether a text search query may match some row in current_range,
/// given the per-granule analysis state of the query (query_builder).
///
/// A query in `Any` mode folds postings by union, so the folded
/// posting list is complete only when the postings of all tokens have been read.
///
/// A query in `All` mode folds postings by intersection, so a partially folded
/// posting list is a superset of the result and can be used for pruning right away.
bool queryMayBeTrueInRange(
    const TextIndexAnalyzer::QueryBuilder & query_builder,
    const std::optional<RowsRange> & current_range,
    TextSearchMode search_mode)
{
    /// Failure dominates bypass — a proven-empty query stays empty even when pattern analysis is incomplete.
    if (query_builder.is_failed)
        return false;

    /// An incomplete scan may have missed matching tokens, so nothing can be pruned.
    if (query_builder.is_analysis_incomplete)
        return true;

    if (!current_range.has_value())
        return true;

    if (!query_builder.rows_range.has_value())
        return false;

    if (!query_builder.rows_range->intersectWith(*current_range))
        return false;

    if (!query_builder.postings.has_value())
        return true;

    if (search_mode == TextSearchMode::All || !query_builder.needReadPostings())
    {
        /// An allocation-free check that the folded posting list has a value in the closed range of rows.
        return roaring::api::roaring_bitmap_intersect_with_range(
            &query_builder.postings->roaring,
            current_range->begin,
            static_cast<UInt64>(current_range->end) + 1);
    }

    return true;
}

bool hasAnyTokensInRange(const TextSearchQuery & query, const TextIndexAnalyzer::QueryBuilder & query_builder, const std::optional<RowsRange> & current_range)
{
    if (query.getTokens().empty())
        return false;

    return queryMayBeTrueInRange(query_builder, current_range, TextSearchMode::Any);
}

bool hasAnyPatternsInRange(const TextSearchQuery & query, const TextIndexAnalyzer::QueryBuilder & query_builder, const std::optional<RowsRange> & current_range)
{
    if (query.getPatterns().empty())
        return false;

    return queryMayBeTrueInRange(query_builder, current_range, TextSearchMode::Any);
}

bool hasAllTokensOrEmptyInRange(const TextSearchQuery & query, const TextIndexAnalyzer::QueryBuilder & query_builder, const std::optional<RowsRange> & current_range)
{
    if (query.getTokens().empty())
        return true;

    return queryMayBeTrueInRange(query_builder, current_range, TextSearchMode::All);
}

bool hasAllTokensInRange(const TextSearchQuery & query, const TextIndexAnalyzer::QueryBuilder & query_builder, const std::optional<RowsRange> & current_range)
{
    if (query.getTokens().empty())
        return false;

    return queryMayBeTrueInRange(query_builder, current_range, TextSearchMode::All);
}

}

bool MergeTreeIndexConditionText::mayBeTrueOnGranule(MergeTreeIndexGranulePtr idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    const auto * granule = typeid_cast<const MergeTreeIndexGranuleText *>(idx_granule.get());
    if (!granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index condition got a granule with the wrong type.");

    const auto & analyzer = granule->getAnalyzer();
    const auto & current_range = granule->getCurrentRange();

    /// Check like in KeyCondition.
    absl::InlinedVector<BoolMask, 8> rpn_stack;
    size_t element_idx = 0;
    for (const auto & element : rpn)
    {
        if (element.function == RPNElement::FUNCTION_UNKNOWN)
        {
            rpn_stack.emplace_back(true, true);
        }
        else if (element.function == RPNElement::FUNCTION_LIKE)
        {
            chassert(element.text_search_queries.size() == 1);
            const auto & text_search_query = element.text_search_queries.front();
            const auto & query_builder = analyzer.getQueryBuilder(*text_search_query);
            bool exists_in_granule = hasAnyPatternsInRange(*text_search_query, query_builder, current_range);
            rpn_stack.emplace_back(exists_in_granule, true);

        }
        else if (element.function == RPNElement::FUNCTION_HAS_ANY_TOKENS)
        {
            chassert(element.text_search_queries.size() == 1);
            const auto & text_search_query = element.text_search_queries.front();
            const auto & query_builder = analyzer.getQueryBuilder(*text_search_query);
            bool exists_in_granule = hasAnyTokensInRange(*text_search_query, query_builder, current_range);
            rpn_stack.emplace_back(exists_in_granule, true);
        }
        else if (element.function == RPNElement::FUNCTION_HAS_ALL_TOKENS)
        {
            chassert(element.text_search_queries.size() == 1);
            const auto & text_search_query = element.text_search_queries.front();
            const auto & query_builder = analyzer.getQueryBuilder(*text_search_query);
            bool exists_in_granule = hasAllTokensInRange(*text_search_query, query_builder, current_range);
            rpn_stack.emplace_back(exists_in_granule, true);
        }
        else if (element.function == RPNElement::FUNCTION_HAS_PHRASE)
        {
            /// At the granule level, phrase matching degrades to "all tokens must exist".
            /// Actual positional phrase checking is done at the row level via position data.
            chassert(element.text_search_queries.size() == 1);
            const auto & text_search_query = element.text_search_queries.front();
            const auto & query_builder = analyzer.getQueryBuilder(*text_search_query);
            bool exists_in_granule = hasAllTokensInRange(*text_search_query, query_builder, current_range);
            rpn_stack.emplace_back(exists_in_granule, true);
        }
        else if (element.function == RPNElement::FUNCTION_EQUALS)
        {
            chassert(element.text_search_queries.size() == 1);
            const auto & text_search_query = element.text_search_queries.front();
            const auto & query_builder = analyzer.getQueryBuilder(*text_search_query);
            bool exists_in_granule = hasAllTokensOrEmptyInRange(*text_search_query, query_builder, current_range);
            rpn_stack.emplace_back(exists_in_granule, true);
        }
        else if (element.function == RPNElement::FUNCTION_HAS_ANY_ELEMENTS)
        {
            /// OR across per-element queries.
            bool exists_in_granule = false;

            for (const auto & text_search_query : element.text_search_queries)
            {
                const auto & query_builder = analyzer.getQueryBuilder(*text_search_query);

                if (hasAllTokensOrEmptyInRange(*text_search_query, query_builder, current_range))
                {
                    exists_in_granule = true;
                    break;
                }
            }

            rpn_stack.emplace_back(exists_in_granule, true);
        }
        else if (element.function == RPNElement::FUNCTION_NOT)
        {
            rpn_stack.back() = !rpn_stack.back();
        }
        else if (element.function == RPNElement::FUNCTION_AND)
        {
            auto arg1 = rpn_stack.back();
            rpn_stack.pop_back();
            auto arg2 = rpn_stack.back();
            rpn_stack.back() = arg1 & arg2;
        }
        else if (element.function == RPNElement::FUNCTION_OR)
        {
            auto arg1 = rpn_stack.back();
            rpn_stack.pop_back();
            auto arg2 = rpn_stack.back();
            rpn_stack.back() = arg1 | arg2;
        }
        else if (element.function == RPNElement::ALWAYS_FALSE)
        {
            rpn_stack.emplace_back(false, true);
        }
        else if (element.function == RPNElement::ALWAYS_TRUE)
        {
            rpn_stack.emplace_back(true, false);
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function type {} in MergeTreeIndexConditionText::RPNElement", element.function);
        }

        if (update_partial_disjunction_result_fn)
        {
            update_partial_disjunction_result_fn(element_idx, rpn_stack.back().can_be_true, element.function == RPNElement::FUNCTION_UNKNOWN);
            ++element_idx;
        }
    }

    if (rpn_stack.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size in MergeTreeIndexConditionText::mayBeTrueOnGranule");

    return rpn_stack[0].can_be_true;
}

std::string MergeTreeIndexConditionText::getDescription() const
{
    std::string description = fmt::format("(mode: {}; tokens: [", global_search_mode);

    if (all_search_tokens.size() > 50)
    {
        description += fmt::format("... {} tokens ...", all_search_tokens.size());
    }
    else
    {
        for (size_t i = 0; i < all_search_tokens.size(); ++i)
        {
            if (i > 0)
                description += ", ";
            description += tokenizer->formatTokenForLogs(all_search_tokens[i]);
        }
    }

    description += "])";
    return description;
}

bool MergeTreeIndexConditionText::hasSearchPatterns() const
{
    return std::ranges::any_of(all_search_queries, [](const auto & query) { return !query.second->getPatterns().empty(); });
}

bool MergeTreeIndexConditionText::traverseAtomNode(const RPNBuilderTreeNode & node, RPNElement & out) const
{
    {
        Field const_value;
        DataTypePtr const_type;

        if (node.tryGetConstant(const_value, const_type))
        {
            /// Check constant like in KeyCondition
            if (const_value.getType() == Field::Types::UInt64)
            {
                out.function = const_value.safeGet<UInt64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }

            if (const_value.getType() == Field::Types::Int64)
            {
                out.function = const_value.safeGet<Int64>() ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }

            if (const_value.getType() == Field::Types::Float64)
            {
                out.function = const_value.safeGet<Float64>() != 0.00 ? RPNElement::ALWAYS_TRUE : RPNElement::ALWAYS_FALSE;
                return true;
            }
        }
    }

    if (node.isFunction())
    {
        const auto function = node.toFunctionNode();
        auto function_name = function.getFunctionName();
        size_t function_arguments_size = function.getArgumentsSize();

        if (traverseMapElementKeyNode(function, out))
            return true;

        if (traverseJSONSubcolumnKeyNode(function, out) || traverseSubstringOccurrenceNode(function, out))
            return true;

        /// `LIKE pattern ESCAPE 'c'` and `ILIKE pattern ESCAPE 'c'` arrive here as a 3-argument
        /// function call `like(col, pattern, escape_char)`. Fold the escape character into the
        /// pattern and dispatch through the existing 2-argument handler.
        if (function_arguments_size == 3 && (function_name == "like" || function_name == "ilike"))
        {
            auto lhs_argument = function.getArgumentAt(0);
            auto pattern_argument = function.getArgumentAt(1);
            auto escape_argument = function.getArgumentAt(2);

            Field pattern_field;
            DataTypePtr pattern_type;
            Field escape_field;
            DataTypePtr escape_type;
            if (pattern_argument.tryGetConstant(pattern_field, pattern_type)
                && escape_argument.tryGetConstant(escape_field, escape_type)
                && pattern_field.getType() == Field::Types::String
                && escape_field.getType() == Field::Types::String)
            {
                const String & escape_str = escape_field.safeGet<String>();
                /// Mirror the execution-layer validation in `FunctionsStringSearch::executeImpl`.
                /// Without this, direct read from the text index can strip the `like` call,
                /// so a query that should raise `BAD_ARGUMENTS` returns rows from the index.
                if (escape_str.size() != 1 || static_cast<unsigned char>(escape_str[0]) > 0x7F)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The ESCAPE argument of function {} must be a single ASCII character, got '{}'",
                        function_name, escape_str);

                String rewritten = likePatternWithCustomEscapeToLikePattern(
                    pattern_field.safeGet<String>(), escape_str[0]);
                Field rewritten_field(std::move(rewritten));
                if (traverseFunctionNode(function, function_name, lhs_argument, pattern_type, rewritten_field, out))
                    return true;
            }
            return false;
        }

        if (function_arguments_size == 3)
        {
            /// Both needles are arguments of the call, so the (column, constant) shape below cannot express it.
            if (function_name == "mapContainsKeyValue")
                return traverseMapContainsKeyValueNode(function, out);

            /// The index path tokenizes needles with the index tokenizer, so it can answer the
            /// predicate only when the tokenizer argument denotes that same tokenizer.
            if (!tokenizerArgumentMatchesIndex(function_name, function.getArgumentAt(2)))
                return false;
        }
        else if (function_arguments_size != 2)
        {
            return false;
        }

        auto lhs_argument = function.getArgumentAt(0);
        auto rhs_argument = function.getArgumentAt(1);

        /// The helper sets `out.function` itself: not every set becomes a per-element disjunction.
        if ((function_name == "in" || function_name == "globalIn"
             || function_name == "nullIn" || function_name == "globalNullIn")
            && tryPrepareSetForTextSearch(lhs_argument, rhs_argument, function_name, out))
        {
            return true;
        }
        /// `has(array, x)` with a constant array is `x IN array` for the index.
        else if (function_name == "has" && tryPrepareSetForTextSearch(rhs_argument, lhs_argument, function_name, out))
        {
            return true;
        }
        else if (isSupportedFunction(function_name))
        {
            Field const_value;
            DataTypePtr const_type;

            if (rhs_argument.tryGetConstant(const_value, const_type))
            {
                if (traverseFunctionNode(function, function_name, lhs_argument, const_type, const_value, out))
                    return true;
            }
            else if (lhs_argument.tryGetConstant(const_value, const_type) && function_name == "equals")
            {
                if (traverseFunctionNode(function, function_name, rhs_argument, const_type, const_value, out))
                    return true;
            }
        }
    }

    return false;
}

VectorWithMemoryTracking<String> MergeTreeIndexConditionText::stringToTokens(const Field & field, bool compact) const
{
    return stringToTokens(std::string_view(field.safeGet<String>()), compact);
}

VectorWithMemoryTracking<String> MergeTreeIndexConditionText::stringToTokens(std::string_view raw, bool compact) const
{
    VectorWithMemoryTracking<String> tokens;
    if (has_preprocessor)
    {
        const String processed = preprocessor->processConstant(String(raw));
        tokenizer->stringToTokens(processed.data(), processed.size(), tokens);
    }
    else
    {
        tokenizer->stringToTokens(raw.data(), raw.size(), tokens);
    }
    if (compact && !has_postprocessor)
        return tokenizer->compactTokens(tokens);

    /// Containment compaction is unsound after a postprocessor (it maps tokens independently), so only dedup.
    if (has_postprocessor)
        tokens = postprocessor->processTokens(std::move(tokens));
    std::unordered_set<String> unique_tokens(tokens.begin(), tokens.end());
    return VectorWithMemoryTracking<String>(unique_tokens.begin(), unique_tokens.end());
}

VectorWithMemoryTracking<String> MergeTreeIndexConditionText::substringToTokens(const Field & field, bool is_prefix, bool is_suffix) const
{
    VectorWithMemoryTracking<String> tokens;
    const String & raw = field.safeGet<String>();

    const String processed_storage = has_preprocessor ? preprocessor->processConstant(raw) : String{};
    const String & input = has_preprocessor ? processed_storage : raw;

    if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(input.data()), input.size()))
        return tokens;

    tokenizer->substringToTokens(input.data(), input.size(), tokens, is_prefix, is_suffix);
    if (!has_postprocessor)
        return tokenizer->compactTokens(tokens);

    /// See stringToTokens: only dedup after a postprocessor.
    tokens = postprocessor->processTokens(std::move(tokens));
    std::unordered_set<String> unique_tokens(tokens.begin(), tokens.end());
    return VectorWithMemoryTracking<String>(unique_tokens.begin(), unique_tokens.end());
}

std::vector<VectorWithMemoryTracking<String>> MergeTreeIndexConditionText::regexpToTokensForQueries(const String & regexp_string) const
{
    RegexpAnalysisResult result = OptimizedRegularExpression::analyze(regexp_string);

    /// required_substring is a literal that lies outside any alternation, so it must appear on
    /// every matching path. Extract its tokens once and fold them into every alternative below:
    /// `req AND (alt1 OR alt2 OR ...)` is equivalent to `(req AND alt1) OR (req AND alt2) OR ...`
    VectorWithMemoryTracking<String> required_tokens;
    if (!result.required_substring.empty())
        required_tokens = substringToTokens(result.required_substring, false, false);

    std::vector<VectorWithMemoryTracking<String>> tokens_for_queries;
    tokens_for_queries.reserve(result.alternatives.size() + 1);

    if (result.alternatives.empty())
    {
        tokens_for_queries.push_back(std::move(required_tokens));
    }
    else
    {
        for (const auto & alternative : result.alternatives)
        {
            auto tokens = substringToTokens(alternative, false, false);
            tokens.insert(tokens.end(), required_tokens.begin(), required_tokens.end());
            if (has_postprocessor)
            {
                /// Tokens are already postprocessed; only dedup (no compaction) after a postprocessor.
                std::unordered_set<String> unique_tokens(tokens.begin(), tokens.end());
                tokens_for_queries.emplace_back(unique_tokens.begin(), unique_tokens.end());
            }
            else
                tokens_for_queries.push_back(tokenizer->compactTokens(tokens));
        }
    }

    /// An element that tokenizes to nothing cannot be proven present by the index.
    /// Bail out to keep the original predicate, same as tryPrepareSetForTextSearch does for IN.
    if (std::ranges::any_of(tokens_for_queries, [](const auto & tokens) { return tokens.empty(); }))
        return {};

    return tokens_for_queries;
}

VectorWithMemoryTracking<String> MergeTreeIndexConditionText::stringLikeToTokens(const Field & field) const
{
    VectorWithMemoryTracking<String> tokens;
    const String & raw = field.safeGet<String>();
    const String processed = has_preprocessor ? preprocessor->processConstant(raw) : String{};
    const String & pattern = has_preprocessor ? processed : raw;

    /// The tokenizer would tokenize such a pattern differently than the scan does and could prune a
    /// granule holding matching rows. No tokens means "cannot prune", as for a pattern like `LIKE '%a%'`.
    if (likePatternHasUnknownBackslashEscape(pattern))
        return tokens;

    tokenizer->stringLikeToTokens(pattern.data(), pattern.size(), tokens);
    if (!has_postprocessor)
        return tokenizer->compactTokens(tokens);

    /// See stringToTokens: only dedup after a postprocessor.
    tokens = postprocessor->processTokens(std::move(tokens));
    std::unordered_set<String> unique_tokens(tokens.begin(), tokens.end());
    return VectorWithMemoryTracking<String>(unique_tokens.begin(), unique_tokens.end());
}

namespace
{

/// '%needle%' is anchored the same way in a token as in the whole value; an affix is not.
bool isInfixPattern(const String & pattern)
{
    return pattern.starts_with('%') && pattern.ends_with('%');
}

/// Escapes the LIKE metacharacters so that `needle` is matched literally.
String escapeForLikePattern(std::string_view needle)
{
    String pattern;
    pattern.reserve(needle.size());

    for (char c : needle)
    {
        if (c == '%' || c == '_' || c == '\\')
            pattern += '\\';
        pattern += c;
    }

    return pattern;
}

/// Whether comparing a search result with `bound` means "found": `> 0`, `!= 0` or `>= 1`.
/// `search_is_left` is false for the swapped form, e.g. `0 < position(s, 'x')`.
inline bool isOccurrenceComparison(std::string_view comparison_name, UInt64 bound, bool search_is_left)
{
    if (bound == 0)
        return comparison_name == "notEquals" || comparison_name == (search_is_left ? "greater" : "less");
    return bound == 1 && comparison_name == (search_is_left ? "greaterOrEquals" : "lessOrEquals");
}

/// Substring search functions that the index serves as `LIKE '%needle%'`.
inline bool isCaseSensitiveSubstringSearch(std::string_view function_name)
{
    return function_name == "position" || function_name == "positionUTF8" || function_name == "countSubstrings";
}

/// Substring search functions that the index serves as `ILIKE '%needle%'`.
inline bool isCaseInsensitiveSubstringSearch(std::string_view function_name)
{
    return function_name == "positionCaseInsensitive" || function_name == "positionCaseInsensitiveUTF8"
        || function_name == "countSubstringsCaseInsensitive" || function_name == "countSubstringsCaseInsensitiveUTF8";
}

}

/// Returns one pattern, or nothing when the pattern is not eligible for a dictionary scan.
std::vector<OptimizedRegularExpression>
MergeTreeIndexConditionText::stringLikeToPatterns(const Field & field, bool case_insensitive, bool allow_arbitrary_patterns, bool ascii_case_folding) const
{
    const String value = preprocessor->processConstant(field.safeGet<String>());
    if (value.empty())
        return {};

    const size_t min_pattern_length = getContext()->getSettingsRef()[Setting::text_index_like_min_pattern_length];

    /// The scan compares token bytes ASCII case-insensitively, so it must not answer a needle that ILIKE could
    /// match through a non-ASCII code point. Checked before the shape-specific branches below.
    if (case_insensitive && !ascii_case_folding && std::any_of(value.begin(), value.end(), UTF8::isASCIIReachableByCaseFolding))
        return {};

    auto compile_pattern = [&](const String & pattern)
    {
        std::vector<OptimizedRegularExpression> patterns;
        if (case_insensitive)
            patterns.emplace_back(Regexps::createRegexp<true, false, true, true>(pattern));
        else
            patterns.emplace_back(Regexps::createRegexp<true, false, true, false>(pattern));

        /// Only a plain substring search folds ASCII letters alone; re2 folds the whole of Unicode.
        if (ascii_case_folding && patterns.front().getRE2())
            patterns.clear();
        return patterns;
    };

    /// Special case: the array tokenizer does not split a value, so a token is the whole value.
    if (allow_arbitrary_patterns && tokenizer->getType() == ITokenizer::Type::Array)
    {
        /// A non-ASCII needle is unsafe: `match` folds case for ASCII only, `ilike` for the whole of UTF-8.
        if (case_insensitive && !ascii_case_folding && !isAllASCII(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
            return {};

        /// Wildcards do not count, and one literal character is required: the empty string has no token.
        const auto literal_length = std::ranges::count_if(value, [](char c) { return c != '%' && c != '_'; });
        if (static_cast<size_t>(literal_length) < std::max<size_t>(1, min_pattern_length))
            return {};

        return compile_pattern(value);
    }

    /// A splitting tokenizer needs an alphanumeric needle, which cannot span a token boundary.
    const char * data = value.data();
    const size_t length = value.size();
    size_t pos = 0;

    while (pos < length && data[pos] == '%')
        ++pos;

    const bool has_leading_wildcard = pos > 0;

    /// Alphanumeric content must follow immediately.
    if (pos >= length || !isAlphaNumericASCII(data[pos]))
        return {};

    const size_t start = pos;

    while (pos < length && isAlphaNumericASCII(data[pos]))
        ++pos;

    const size_t end = pos;
    const bool has_trailing_wildcard = pos < length && data[pos] == '%';

    while (pos < length && data[pos] == '%')
        ++pos;

    /// Nothing else may follow.
    if (pos < length)
        return {};

    /// A pattern without wildcards is a plain equality comparison, which is served by the exact tokens path.
    if (!has_leading_wildcard && !has_trailing_wildcard)
        return {};

    /// Reject short needles: they might match too many dictionary tokens.
    if (end - start < min_pattern_length)
        return {};

    String pattern;
    if (has_leading_wildcard)
        pattern += '%';
    pattern.append(data + start, end - start);
    if (has_trailing_wildcard)
        pattern += '%';

    return compile_pattern(pattern);
}

/// Converts a Field value to its text representation using `serializeText`,
/// matching the format produced by `JSONAllValues`.
static String serializeFieldAsText(const Field & value, const DataTypePtr & type)
{
    auto column = type->createColumn();
    column->insert(value);
    WriteBufferFromOwnString buf;
    type->getDefaultSerialization()->serializeText(*column, 0, buf, getDefaultFormatSettings());
    return buf.str();
}

/// `path.:`Type`` reads the default of `Type` where the path is missing or has another type, so a needle equal to
/// it cannot prune. A subcolumn of the read, such as `.size0`, is not the stored text. `path[].key` is named like
/// one but reads the elements of the stored array.
struct TypedRead
{
    bool is_subcolumn_of_read = false;
    bool is_path_in_json = false;  /// `path[].key`
    DataTypePtr read_type;  /// null if this is not a typed read
    DataTypePtr type;       /// null then, or if `Type` can hold NULL
};

/// Whether the type read is `JSON`, possibly inside `Array`, `Nullable` or `LowCardinality`.
static bool typeReadIsJSON(std::string_view type_name)
{
    while (!type_name.empty() && type_name.back() == ')')
    {
        const auto left = type_name.find('(');
        const auto prefix = type_name.substr(0, left);
        if (left == std::string_view::npos || (prefix != "Array" && prefix != "Nullable" && prefix != "LowCardinality"))
            break;
        type_name = type_name.substr(left + 1, type_name.size() - left - 2);
    }
    return type_name == "JSON";
}

/// `.key.key2`: identifiers only, no `.size0`-like subcolumn of an array.
static bool isPathInsideJSON(std::string_view text)
{
    auto is_subcolumn_of_array = [](std::string_view identifier)
    {
        for (const auto prefix : {std::string_view("size"), std::string_view("length")})
            if (identifier.size() > prefix.size() && identifier.starts_with(prefix)
                && std::ranges::all_of(identifier.substr(prefix.size()), [](char c) { return c >= '0' && c <= '9'; }))
                return true;
        return false;
    };

    if (text.empty() || text.front() != '.')
        return false;
    while (!text.empty())
    {
        if (text.front() != '.')
            return false;
        text.remove_prefix(1);
        size_t identifier_size = 0;
        while (identifier_size < text.size() && (isAlphaNumericASCII(text[identifier_size]) || text[identifier_size] == '_'))
            ++identifier_size;
        if (identifier_size == 0 || isNumericASCII(text[0]) || is_subcolumn_of_array(text.substr(0, identifier_size)))
            return false;
        text.remove_prefix(identifier_size);
    }
    return true;
}

static TypedRead classifyTypedRead(const RPNBuilderTreeNode & node)
{
    const auto subcolumn = node.isFunction() ? node.toFunctionNode().getArgumentAt(0) : node;
    const auto & name = subcolumn.getColumnName();
    const auto type_start = name.find(":`");
    if (type_start == String::npos)
        return {};

    TypedRead read;
    const auto type_end = name.find('`', type_start + 2);
    read.is_subcolumn_of_read = type_end == String::npos || type_end + 1 != name.size();
    read.is_path_in_json = type_end != String::npos && read.is_subcolumn_of_read
        && typeReadIsJSON(std::string_view(name).substr(type_start + 2, type_end - type_start - 2))
        && isPathInsideJSON(std::string_view(name).substr(type_end + 1));
    const auto * dag_node = subcolumn.getDAGNode();
    if (!read.is_subcolumn_of_read && dag_node)
    {
        read.read_type = dag_node->result_type;
        if (!canContainNull(*read.read_type))
            read.type = read.read_type;
    }
    return read;
}

/// A `String` needle as it is: rendering it would pad a `FixedString` again.
static String needleText(const Field & value, const DataTypePtr & type)
{
    return value.getType() == Field::Types::String ? value.safeGet<String>() : serializeFieldAsText(value, type);
}

/// A subcolumn of the read, except for a plain predicate over the elements of `path[].key`, which had the index.
static bool typedReadIsSubcolumnOfRead(const TypedRead & read, bool string_conversion)
{
    return read.is_subcolumn_of_read && !(read.is_path_in_json && !string_conversion);
}

static bool typedReadIsSafeToPrune(
    const TypedRead & read, bool string_conversion, const String & function_name, const String & needle_text)
{
    if (typedReadIsSubcolumnOfRead(read, string_conversion))
        return false;
    if (!read.type)
        return true;
    if (function_name != "equals")
        return false;
    return needle_text != serializeFieldAsText(read.type->getDefault(), read.type);
}

static bool isCastOrToString(const RPNBuilderTreeNode & node)
{
    if (!node.isFunction())
        return false;
    const auto name = node.toFunctionNode().getFunctionName();
    return name == "CAST" || name == "_CAST" || name == "toString";
}

/// The DAG node of `toString()` or a cast to `String`, which compares the value's text.
static const ActionsDAG::Node * stringConversionOfJSONPath(const RPNBuilderTreeNode & node)
{
    if (!isCastOrToString(node))
        return nullptr;
    const auto * dag_node = node.getDAGNode();
    return dag_node && WhichDataType(*removeLowCardinalityAndNullable(dag_node->result_type)).isString() ? dag_node : nullptr;
}

/// Whether the type is `FixedString` or a `Variant` with a `FixedString` alternative.
static bool hasFixedString(const DataTypePtr & type)
{
    const auto plain = removeLowCardinalityAndNullable(type);
    const auto which = WhichDataType(*plain);
    if (which.isFixedString())
        return true;
    if (!which.isVariant())
        return false;
    for (const auto & alternative : assert_cast<const DataTypeVariant &>(*plain).getVariants())
        if (WhichDataType(*removeLowCardinalityAndNullable(alternative)).isFixedString())
            return true;
    return false;
}

/// A declared type that holds a `JSON` or a `Dynamic`: the index renders such a value as a whole, at its own format
/// settings and with the paths of the INSERT session. The type of an undeclared path is not known here.
static bool typeHoldsJSONOrDynamic(const std::optional<DataTypePtr> & type)
{
    const auto holds = [](const IDataType & nested) { return WhichDataType(nested).isObject() || WhichDataType(nested).isDynamic(); };
    return type && anyInTypeTree(**type, holds);
}

/// Values of the types a format setting takes part in rendering, parsed by their types; empty if they did not parse.
static const std::vector<std::pair<DataTypePtr, MutableColumnPtr>> & renderingProbes()
{
    static const std::vector<std::pair<DataTypePtr, MutableColumnPtr>> probes = []
    {
        try
        {
            const auto & settings = getDefaultFormatSettings();
            std::vector<std::pair<DataTypePtr, MutableColumnPtr>> result;
            const auto add = [&](std::string_view type_name, std::initializer_list<std::string_view> texts)
            {
                const auto type = DataTypeFactory::instance().get(String(type_name));
                auto column = type->createColumn();
                for (const auto text : texts)
                {
                    ReadBufferFromString in(text);
                    type->getDefaultSerialization()->deserializeWholeText(*column, in, settings);
                }
                if (auto * object = typeid_cast<ColumnObject *>(column.get()); object && !object->isFinalized())
                    object->finalize();
                result.emplace_back(type, std::move(column));
            };
            add("Bool", {"true", "false"});
            /// Changed by the float precision up to 16 and from 7 on.
            add("Float64", {"0.30000000000000004", "1e-7"});
            /// Changed by the decimal point flag.
            add("Array(Float64)", {"[1]"});
            /// Changed by the flag that doubles a quote in a string instead of escaping it.
            add("Array(String)", {R"(['a\'b\\c'])"});
            /// Changed by the cut of the trailing zeros.
            add("DateTime64(6, 'UTC')", {"2024-01-02 03:04:05.100000"});
            /// One value per setting of the JSON output and of the JSON type.
            add("JSON(x Nullable(UInt8), i Int64, f Float64, de Decimal(18, 6), t Tuple(a Nullable(UInt8), b UInt8), m Map(String, UInt8), dt DateTime, b Bool, s String)",
                {R"({"x":null,"i":9223372036854775807,"f":0.30000000000000004,"de":1500000.100000,"t":{"a":null,"b":2},"m":{"k":1},"dt":"2024-01-02 03:04:05","b":true,"s":"a/b\"c"})"});
            return result;
        }
        catch (const Exception & e)
        {
            LOG_ERROR(&Poco::Logger::get("MergeTreeIndexConditionText"), "Cannot parse a value the rendering of which a text index checks: {}", e.displayText());
            return std::vector<std::pair<DataTypePtr, MutableColumnPtr>>();
        }
    }();
    return probes;
}

/// Whether the session's format settings change a rendering: the index text keeps the declared defaults.
/// Without the values to check, a rendering is assumed to change.
static bool formatSettingsChangeRendering(const ContextPtr & context)
{
    const auto & probes = renderingProbes();
    if (probes.empty())
        return true;

    const auto session_settings = getFormatSettings(context);
    const auto & default_settings = getDefaultFormatSettings();
    const auto render = [](const DataTypePtr & type, const IColumn & column, size_t row, const FormatSettings & settings)
    {
        WriteBufferFromOwnString buf;
        type->getDefaultSerialization()->serializeText(column, row, buf, settings);
        return buf.str();
    };
    for (const auto & [type, column] : probes)
        for (size_t row = 0; row < column->size(); ++row)
            if (render(type, *column, row, session_settings) != render(type, *column, row, default_settings))
                return true;
    return false;
}

/// A `Date` or `Time` fragment, or a digit for a token or a pattern: a time zone changes only the digits.
static bool mayTouchTimeZoneDependentText(std::string_view text, bool token_or_pattern)
{
    auto is_digit = [](char c) { return c >= '0' && c <= '9'; };
    if (token_or_pattern)
        return std::ranges::any_of(text, is_digit);

    for (size_t i = 0; i < text.size();)
    {
        if (!is_digit(text[i]))
        {
            ++i;
            continue;
        }
        size_t digits = 0;
        while (i + digits < text.size() && is_digit(text[i + digits]))
            ++digits;
        /// `YYYY-MM-DD` or `hh:mm:ss`
        if (digits >= 2 && digits <= 4 && i + digits + 5 < text.size()
            && (text[i + digits] == '-' || text[i + digits] == ':')
            && is_digit(text[i + digits + 1]) && is_digit(text[i + digits + 2])
            && text[i + digits + 3] == text[i + digits]
            && is_digit(text[i + digits + 4]) && is_digit(text[i + digits + 5]))
            return true;
        i += digits;
    }
    return false;
}

static bool needleMayTouchTimeZoneDependentText(const Field & value, bool token_or_pattern)
{
    if (value.getType() == Field::Types::String)
        return mayTouchTimeZoneDependentText(value.safeGet<String>(), token_or_pattern);
    if (value.getType() != Field::Types::Array)
        return true;
    return std::ranges::any_of(value.safeGet<Array>(), [&](const Field & element) { return needleMayTouchTimeZoneDependentText(element, token_or_pattern); });
}

/// An undeclared path, or a `DateTime` without an explicit time zone in the declared type or in the type read.
static bool jsonPathMayHoldTimeZoneDependentText(
    const RPNBuilderTreeNode & node,
    const JSONSubcolumnIndexInfo & json_info,
    const JSONIndexArgumentTypes & json_argument_types)
{
    const auto read = classifyTypedRead(node);
    if (read.read_type)
        return mayDependOnSessionTimeZone(read.read_type);
    const auto path_type = getTypedPathType(json_info, json_argument_types);
    return !path_type || mayDependOnSessionTimeZone(*path_type);
}

/// The index renders a non-finite number inside a nested object as a quoted string, a text conversion as `null`.
/// `element_at(i)` is a character of the needle, or -1 for `_` of a `LIKE` pattern. Whether placed at some offset over
/// a site `X null Y` (X in ":[,", Y in ",}]") it agrees with the site wherever they overlap, and the overlap touches
/// the `null`.
template <typename ElementAt>
static bool mayCoverNonFiniteNumber(size_t size, const ElementAt & element_at)
{
    static constexpr std::string_view null_text = "null";
    static constexpr std::string_view before = ":[,";
    static constexpr std::string_view after = ",}]";
    const auto lower = [](int c) { return c >= 'A' && c <= 'Z' ? c + 'a' - 'A' : c; };
    const auto is_one_of = [](std::string_view set, int c) { return set.contains(static_cast<char>(c)); };
    /// The element `i` covers the position `offset + i` among the six positions of a site.
    for (ptrdiff_t offset = 1 - static_cast<ptrdiff_t>(size); offset <= 5; ++offset)
    {
        const ptrdiff_t begin = std::max<ptrdiff_t>(offset, 0);
        const ptrdiff_t end = std::min<ptrdiff_t>(offset + static_cast<ptrdiff_t>(size), 6);
        if (begin >= end || begin > 4 || end < 2)
            continue;
        bool agrees = true;
        for (ptrdiff_t position = begin; position < end && agrees; ++position)
        {
            const int element = element_at(static_cast<size_t>(position - offset));
            if (element >= 0)
                agrees = position == 0 ? is_one_of(before, lower(element))
                    : position == 5    ? is_one_of(after, lower(element))
                                       : lower(element) == null_text[static_cast<size_t>(position - 1)];
        }
        if (agrees)
            return true;
    }
    return false;
}

static bool tokenMayCoverNonFiniteNumber(std::string_view token)
{
    return mayCoverNonFiniteNumber(token.size(), [&](size_t i) { return static_cast<int>(static_cast<unsigned char>(token[i])); });
}

/// The text between two `%` of a `LIKE` pattern: a character of the needle, or -1 for `_`.
static bool likePatternMayCoverNonFiniteNumber(std::string_view pattern)
{
    std::vector<int> window;
    const auto window_covers = [&] { return mayCoverNonFiniteNumber(window.size(), [&](size_t i) { return window[i]; }); };
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        if (pattern[i] == '\\' && i + 1 < pattern.size())
            window.push_back(static_cast<unsigned char>(pattern[++i]));
        else if (pattern[i] == '%')
        {
            if (window_covers())
                return true;
            window.clear();
        }
        else
            window.push_back(pattern[i] == '_' ? -1 : static_cast<unsigned char>(pattern[i]));
    }
    return window_covers();
}

/// Whether a token the needle of a text conversion is looked up by can cover the `null` of a non-finite number.
template <typename Element>
static bool needleMayCoverNonFiniteNumber(const Element & element, const Field & needle, const String & function_name)
{
    for (const auto & query : element.text_search_queries)
    {
        for (const auto & token : query->getTokens())
            if (tokenMayCoverNonFiniteNumber(token))
                return true;
        /// The dictionary scan matches a `LIKE` pattern against a stored token or text as a whole.
        if (!query->getPatterns().empty() && needle.getType() == Field::Types::String)
        {
            const String & value = needle.safeGet<String>();
            if (function_name == "startsWith"     ? likePatternMayCoverNonFiniteNumber(escapeForLikePattern(value) + "%")
                    : function_name == "endsWith" ? likePatternMayCoverNonFiniteNumber("%" + escapeForLikePattern(value))
                                                  : likePatternMayCoverNonFiniteNumber(value))
                return true;
        }
    }
    return false;
}

/// Whether the argument or the node is `toString()` or a cast to `String`.
static bool isStringConversionOfJSONPath(const RPNBuilderTreeNode & argument, const RPNBuilderTreeNode & node)
{
    return stringConversionOfJSONPath(argument) || stringConversionOfJSONPath(node);
}

/// Whether a conversion of the JSON path compares the stored text, rendered at the declared default format settings.
/// `argument` is the argument as written, `node` the matched path after a lossless conversion is unwrapped;
/// `needle_misses_preprocessor`: the preprocessor of the index ran over the stored text but does not run over the
/// needle the same way: it is not a case conversion of the column, or the needle is an array of verbatim tokens;
/// `postprocessor_changes_tokens`: the postprocessor of the index is not a case conversion, so a needle is looked up
/// by tokens other than the ones the tokenizer gave.
static bool conversionOfJSONPathIsSafeToPrune(
    const RPNBuilderTreeNode & argument,
    const RPNBuilderTreeNode & node,
    const JSONSubcolumnIndexInfo & json_info,
    const JSONIndexArgumentTypes & json_argument_types,
    bool needle_misses_preprocessor,
    bool postprocessor_changes_tokens,
    const ContextPtr & context)
{
    const auto path_type = getTypedPathType(json_info, json_argument_types);

    /// A conversion of a `Nullable` subcolumn to a non-nullable type fails on a NULL: pruning would turn the
    /// failure into a result.
    const auto subcolumn = node.isFunction() ? node.toFunctionNode().getArgumentAt(0) : node;
    const auto * subcolumn_dag = subcolumn.getDAGNode();
    const bool nullable_subcolumn = (subcolumn_dag && isNullableOrLowCardinalityNullable(subcolumn_dag->result_type))
        || (path_type && isNullableOrLowCardinalityNullable(*path_type));
    if (nullable_subcolumn)
    {
        for (auto current = argument; current.isFunction() && current.getDAGNode() != subcolumn_dag;)
        {
            const auto * dag_node = current.getDAGNode();
            if (!dag_node || !isNullableOrLowCardinalityNullable(dag_node->result_type))
                return false;
            const auto function = current.toFunctionNode();
            if (function.getArgumentsSize() == 0)
                break;
            current = function.getArgumentAt(0);
        }
    }

    /// A cast to another type compares the value, not its text; it may be wrapped.
    if (isCastOrToString(argument) && !stringConversionOfJSONPath(argument))
        return false;
    if (isCastOrToString(node) && !stringConversionOfJSONPath(node))
        return false;
    if (!isStringConversionOfJSONPath(argument, node))
        return true;
    /// Only the index function over a `JSON` column stores the text of a path, and a column of the table can carry its name.
    if (!json_argument_types.contains(json_info.header_position))
        return false;
    if (typeHoldsJSONOrDynamic(path_type))
        return false;
    /// The needle is looked up in the preprocessed text, so a needle the preprocessor did not reach is not found there.
    if (needle_misses_preprocessor)
        return false;
    /// The rule of the `null` of a non-finite number tests the tokens of the needle as the tokenizer gives them: a
    /// postprocessor other than a case conversion maps them elsewhere, and the stored `inf` elsewhere again.
    if (postprocessor_changes_tokens && !path_type)
        return false;
    if (formatSettingsChangeRendering(context))
        return false;
    /// The index keeps the trailing zero bytes of a `FixedString` that the conversion drops.
    return !path_type || !hasFixedString(*path_type);
}

static void validateRegexpPatterns(const Array & patterns, const Settings & settings)
{
    VectorWithMemoryTracking<std::string_view> needles;
    needles.reserve(patterns.size());

    for (const auto & pattern : patterns)
    {
        if (pattern.getType() == Field::Types::String)
            needles.emplace_back(pattern.safeGet<String>());
    }

    /// Validate the patterns exactly as `multiMatchAny` execution would, so the index
    /// does not silently prune granules where the function would raise an exception instead.
    checkHyperscanFunctionArguments(
        needles,
        settings[Setting::allow_hyperscan],
        settings[Setting::max_hyperscan_regexp_length],
        settings[Setting::max_hyperscan_regexp_total_length],
        settings[Setting::reject_expensive_hyperscan_regexps]);

#if USE_VECTORSCAN
    /// Compile the patterns as `multiMatchAny` execution does, so an invalid regexps raise exception instead of being silently pruned.
    if (!needles.empty())
        MultiRegexps::getOrSet</*SaveIndices=*/ false, /*WithEditDistance=*/ false>(needles, std::nullopt)->get();
#endif
}

/// How a function treats the trailing zero bytes of a `FixedString` needle.
enum class FixedStringPaddingSemantics
{
    NeedleAsTyped,   /// `has`, `mapContainsKey`, `mapContainsValue`
    NeedleStripped,  /// `hasAny`, `hasAll`: the needle is cast to `String`
    BothStripped,    /// `equals`, `IN`: the value loses its trailing zero bytes as well
};

/// What stays constant while one needle is normalized.
struct FixedStringNeedleContext
{
    FixedStringPaddingSemantics semantics;
    std::optional<size_t> indexed_fixed_string_size;
    bool padding_never_in_terms;
};

static std::optional<FixedStringPaddingSemantics> fixedStringPaddingSemantics(const String & function_name)
{
    if (function_name == "equals")
        return FixedStringPaddingSemantics::BothStripped;
    if (function_name == "hasAny" || function_name == "hasAll")
        return FixedStringPaddingSemantics::NeedleStripped;
    if (function_name == "has" || function_name == "mapContainsKey" || function_name == "mapContainsValue")
        return FixedStringPaddingSemantics::NeedleAsTyped;
    return std::nullopt;
}

static std::string_view withoutTrailingZeros(std::string_view value)
{
    const size_t last_non_zero = value.find_last_not_of('\0');
    /// An all-zero value has no such byte, and `npos + 1` wrapped to 0 here; return that empty
    /// prefix explicitly instead.
    return last_non_zero == std::string_view::npos ? value.substr(0, 0) : value.substr(0, last_non_zero + 1);
}

/// Strips or re-pads the needle's trailing zero bytes in place to the form the index stores; false when no single form covers every match.
static bool tryNormalizeNeedlePadding(String & needle, bool needle_is_fixed_string, const FixedStringNeedleContext & context)
{
    const bool both_stripped = context.semantics == FixedStringPaddingSemantics::BothStripped;
    const size_t stripped_size = withoutTrailingZeros(needle).size();

    if (context.indexed_fixed_string_size)
    {
        /// The column stores its values padded to N and compares them without the padding.
        if (both_stripped || needle_is_fixed_string)
            needle.resize(stripped_size);
        /// A `String` needle keeps its zero bytes for these functions and then matches nothing.
        else if (needle.ends_with('\0'))
            return false;

        if (needle.size() > *context.indexed_fixed_string_size)
            return false;

        needle.resize(*context.indexed_fixed_string_size, '\0');
        return true;
    }

    if (!needle_is_fixed_string || context.semantics == FixedStringPaddingSemantics::NeedleAsTyped)
        return true;

    /// A value with any number of trailing zero bytes matches, so one lookup covers them only if none can end up in a term.
    if (both_stripped && stripped_size != needle.size() && !context.padding_never_in_terms)
        return false;

    needle.resize(stripped_size);
    return true;
}

/// Same, elementwise for arrays.
static bool tryNormalizeNeedlePadding(Field & value, const DataTypePtr & value_type, const FixedStringNeedleContext & context)
{
    auto inner_type = removeNullable(removeLowCardinality(value_type));

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(inner_type.get());
        array_type && value.getType() == Field::Types::Array)
    {
        for (auto & element : value.safeGet<Array>())
        {
            if (!tryNormalizeNeedlePadding(element, array_type->getNestedType(), context))
                return false;
        }
        return true;
    }

    if (value.getType() != Field::Types::String)
        return true;

    return tryNormalizeNeedlePadding(value.safeGet<String>(), isFixedString(inner_type), context);
}

/// The value an absent map key reads, and the element that LEFT ARRAY JOIN adds for an empty array:
/// `''`, or all NUL when the value type is `FixedString`. The index does not have it for these rows.
static bool isDefaultValue(std::string_view value, const Block & header)
{
    /// A text index is always defined on a single expression.
    chassert(header.columns() == 1);
    auto value_type = removeNullable(removeLowCardinality(header.getByPosition(0).type));
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(value_type.get()))
        value_type = removeNullable(removeLowCardinality(array_type->getNestedType()));

    return value.empty() || (isFixedString(value_type) && value.find_first_not_of('\0') == std::string_view::npos);
}

bool MergeTreeIndexConditionText::traverseFunctionNode(
    const RPNBuilderFunctionTreeNode & function_node,
    const String & function_name,
    const RPNBuilderTreeNode & argument_node,
    DataTypePtr value_type,
    Field value_field,
    RPNElement & out,
    bool ascii_case_folding) const
{
    bool undeclared_json_path = false;
    if (!buildFunctionNode(
            function_node, function_name, argument_node, std::move(value_type), value_field, out, ascii_case_folding, undeclared_json_path))
        return false;
    /// The tokens of the needle are known once it is built.
    return !undeclared_json_path || !needleMayCoverNonFiniteNumber(out, value_field, function_name);
}

bool MergeTreeIndexConditionText::buildFunctionNode(
    const RPNBuilderFunctionTreeNode & function_node,
    const String & function_name,
    const RPNBuilderTreeNode & argument_node,
    DataTypePtr value_type,
    Field value_field,
    RPNElement & out,
    bool ascii_case_folding,
    bool & undeclared_json_path) const
{
    auto direct_read_mode = getDirectReadMode(function_name);

    /// The index knows the expression under the conversion, e.g. `m.key_<key>` in `equals(_CAST(m.key_<key>, 'String'), 'value')`.
    auto index_column_node = unwrapLosslessConversion(argument_node);

    /// The builders below tokenize a string needle or expect an index on `mapKeys` / `mapValues` / a JSON
    /// path. Partition hard, so none of them can emit a token in the pair format.
    if (tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
        return traverseMapElementKeyValueNode(function_name, index_column_node, direct_read_mode, value_type, value_field, out);

    /// `arrayJoin(arr) = const` needs an element equal to the constant, like `has(arr, const)`; a row answer cannot replace it
    bool padded = false;
    if (auto array_join_argument = getIndexedArrayJoinArgument(index_column_node, padded); function_name == "equals" && array_join_argument)
    {
        index_column_node = *array_join_argument;
        direct_read_mode = TextIndexDirectReadMode::None;
    }

    auto index_column_name = index_column_node.getColumnName();
    bool has_index_column = hasIndexForColumn(index_column_name);
    bool has_map_keys_column = hasIndexForColumn(fmt::format("mapKeys({})", index_column_name));
    bool has_map_values_column = hasIndexForColumn(fmt::format("mapValues({})", index_column_name));

    bool candidate_for_exact_mode = true;
    std::optional<TypedRead> json_typed_read;
    bool json_string_conversion = false;
    if (traverseMapElementValueNode(function_node, index_column_node, value_field))
    {
        has_index_column = true;

        /// If we use index on `mapValues(m)` for `func(m['key'], 'value')`, we can use direct read only as a hint
        /// because we have to match the specific key to the value and therefore execute a real filter.
        direct_read_mode = getHintOrNoneMode();
        candidate_for_exact_mode = false;
    }
    else if (auto json_info = tryMatchNodeToJSONIndex(
                 index_column_node, header, "JSONAllValues", json_argument_types, is_shadowing_json_subcolumn, true))
    {
        const bool string_conversion = isStringConversionOfJSONPath(argument_node, index_column_node);
        json_string_conversion = string_conversion;

        /// An array needle carries its tokens verbatim: a preprocessor of the index does not reach them.
        const bool verbatim_tokens = value_type && WhichDataType(*value_type).isArray()
            && (function_name == "hasAnyTokens" || function_name == "hasAllTokens" || function_name == "hasPhrase");

        if (!conversionOfJSONPathIsSafeToPrune(
                argument_node,
                index_column_node,
                *json_info,
                json_argument_types,
                has_preprocessor && (verbatim_tokens || !preprocessor->isCaseConversion()),
                has_postprocessor && !postprocessor->isCaseConversion(),
                getContext()))
            return false;
        has_index_column = true;
        direct_read_mode = getHintOrNoneMode();
        candidate_for_exact_mode = false;
        bool is_special_text_index_function = function_name == "hasAnyTokens" || function_name == "hasAllTokens";

        /// The array phrase of `hasPhrase` is a token sequence taken verbatim. It matches the stored tokens of a string value
        /// only without a preprocessor, which direct read does not apply to a JSON path.
        if (function_name == "hasPhrase" && !has_preprocessor
            && WhichDataType(removeLowCardinalityAndNullable(argument_node.getDAGNode()->result_type)).isStringOrFixedString())
            is_special_text_index_function = true;

        /// A `Variant` or `Dynamic` constant compares by its active alternative, which the text searched for does
        /// not keep.
        const WhichDataType needle_type(*removeLowCardinalityAndNullable(value_type));
        if (needle_type.isVariant() || needle_type.isDynamic())
            return false;

        /// Convert non-string values to their text representation to match the format produced by `JSONAllValues`.
        /// Keep array values as-is for special text index functions.
        if (!is_special_text_index_function && !WhichDataType(value_type).isStringOrFixedString())
        {
            value_field = serializeFieldAsText(value_field, value_type);
            value_type = make_intrusive<DataTypeString>();
        }

        /// The index renders a `DateTime` without an explicit time zone in the time zone of the INSERT session.
        if (string_conversion
            && jsonPathMayHoldTimeZoneDependentText(index_column_node, *json_info, json_argument_types)
            && needleMayTouchTimeZoneDependentText(value_field, function_name != "equals"))
            return false;

        json_typed_read = classifyTypedRead(index_column_node);
        undeclared_json_path = string_conversion && !getTypedPathType(*json_info, json_argument_types);
    }

    if (!has_index_column && !has_map_keys_column && !has_map_values_column)
        return false;

    auto value_data_type = WhichDataType(value_type);
    if (!value_data_type.isStringOrFixedString() && !value_data_type.isArray())
        return false;

    /// A `FixedString` on either side drops trailing zero bytes in the comparison.
    if (auto semantics = fixedStringPaddingSemantics(function_name);
        semantics && (indexed_fixed_string_size || isFixedString(removeArrayNullableLowCardinality(value_type))))
    {
        const FixedStringNeedleContext context{
            .semantics = *semantics,
            .indexed_fixed_string_size = indexed_fixed_string_size,
            .padding_never_in_terms = !has_preprocessor && tokenizerSplitsAtZeroByte(tokenizer->getType()),
        };
        if (!tryNormalizeNeedlePadding(value_field, value_type, context))
            return false;
    }

    /// After the padding normalization: the comparison applies it to the needle as well.
    if (json_typed_read && !typedReadIsSafeToPrune(*json_typed_read, json_string_conversion, function_name, needleText(value_field, value_type)))
        return false;

    const auto & settings = getContext()->getSettingsRef();

    const bool is_array_tokenizer = (tokenizer->getType() == ITokenizer::Type::Array);

    const auto * index_column_dag_node = index_column_node.getDAGNode();
    const DataTypePtr index_column_type = index_column_dag_node ? index_column_dag_node->result_type : nullptr;
    /// A UInt8 virtual column cannot carry the NULL a predicate returns for a NULL value, which NOT flips to true.
    const bool affix_patterns_allowed = index_column_type && !isNullableOrLowCardinalityNullable(index_column_type);

    /// like/ilike optimization is only supported for splitByNonAlpha and array tokenizers.
    static const std::unordered_set<ITokenizer::Type> like_optimization_supported_tokenizers = {
        ITokenizer::Type::SplitByNonAlpha,
        ITokenizer::Type::Array
    };

    const bool can_search_substrings
        = tokenizer->supportsStringLike() || like_optimization_supported_tokenizers.contains(tokenizer->getType());

    /// Exact: a needle occurs in a value iff its `%needle%` pattern matches one of the value's tokens.
    auto try_search_needle_by_infix_pattern = [&](std::string_view needle, bool case_insensitive)
    {
        const bool tokenizer_supported = like_optimization_supported_tokenizers.contains(tokenizer->getType());
        const bool scan_enabled = settings[Setting::use_text_index_like_evaluation_by_dictionary_scan];
        const bool processors_supported
            = !has_postprocessor && (!has_preprocessor || (case_insensitive && preprocessor->isASCIILowerOrUpper()));
        const bool needle_supported = UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(needle.data()), needle.size());

        if (!tokenizer_supported || !scan_enabled || !processors_supported || !candidate_for_exact_mode
            || !affix_patterns_allowed || !needle_supported)
            return false;

        auto patterns = stringLikeToPatterns(
            "%" + escapeForLikePattern(needle) + "%", case_insensitive, /*allow_arbitrary_patterns=*/ true);
        if (patterns.size() != 1)
            return false;

        out.function = RPNElement::FUNCTION_LIKE;
        out.text_search_queries.emplace_back(
            std::make_shared<TextSearchQuery>(
                function_name, TextSearchMode::Any, TextIndexDirectReadMode::Exact,
                VectorWithMemoryTracking<String>(), std::move(patterns), VectorWithMemoryTracking<String>(), automaton_budget.get()));
        return true;
    };

    if (has_map_keys_column || has_map_values_column)
    {
        if (!value_data_type.isStringOrFixedString())
            return false;

        auto make_map_function = [&](VectorWithMemoryTracking<String> tokens)
        {
            /// Empty needles produce no tokens that can be searched for --> fall back to brute force scan.
            /// See function "equals" for a longer explanation.
            if (tokens.empty())
                return false;

            out.function = RPNElement::FUNCTION_EQUALS;
            out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
            return true;
        };

        /// mapContainsKey* can be used only with an index defined as `mapKeys(Map(String, ...))`
        if (has_map_keys_column)
        {
            if (function_name == "mapContainsKey" || function_name == "has")
                return make_map_function(stringToTokens(value_field, /*compact=*/ true));
            if (function_name == "mapContainsKeyLike" && tokenizer->supportsStringLike())
                return make_map_function(stringLikeToTokens(value_field));
        }

        /// mapContainsValue* can be used only with an index defined as `mapValues(Map(String, ...))`
        if (has_map_values_column)
        {
            if (function_name == "mapContainsValue")
                return make_map_function(stringToTokens(value_field, /*compact=*/ true));
            if (function_name == "mapContainsValueLike" && tokenizer->supportsStringLike())
                return make_map_function(stringLikeToTokens(value_field));
        }

        return false;
    }
    if (function_name == "equals")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;

        /// Special case: Don't use the index if the needle is empty.
        /// - Reason 1: The index doesn't index empty values (regardless of the tokenizer). So this needle
        ///   is invalid.
        /// - Reason 2: We also end up here if optimizer rule `optimize_empty_string_comparisons` (default: 1)
        ///   is disabled, i.e. `col = ''` is _not_ rewritten into `empty(col)`. The latter doesn't
        ///   use the index (because it doesn't support `empty`). For consistency, make sure `equals('')`
        ///   behaves the same.
        if (value_field.safeGet<String>().empty() || (padded && isDefaultValue(value_field.safeGet<String>(), header)))
            return false;

        auto tokens = stringToTokens(value_field, /*compact=*/ true);
        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }
    if (function_name == "hasAnyTokens" || function_name == "hasAllTokens")
    {
        VectorWithMemoryTracking<String> search_tokens;

        // hasAny/AllTokens funcs accept either string which will be tokenized or array of strings to be used as-is
        if (value_data_type.isString())
        {
            search_tokens = stringToTokens(value_field, /*compact=*/ function_name == "hasAllTokens");
        }
        else
        {
            for (const auto & element : value_field.safeGet<Array>())
            {
                if (element.getType() != Field::Types::String)
                    return false;

                search_tokens.push_back(element.safeGet<String>());
            }
            if (has_postprocessor)
                search_tokens = postprocessor->processTokens(std::move(search_tokens));
        }

        if (function_name == "hasAnyTokens")
        {
            out.function = RPNElement::FUNCTION_HAS_ANY_TOKENS;
            out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::Any, direct_read_mode, search_tokens));
        }
        else
        {
            out.function = RPNElement::FUNCTION_HAS_ALL_TOKENS;
            out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, search_tokens));
        }

        return true;
    }
    if (function_name == "hasAny" || function_name == "hasAll")
    {
        if (!value_data_type.isArray())
            return false;

        const auto & elements = value_field.safeGet<Array>();

        /// hasAny(x, []) is always false, hasAll(x, []) is always true.
        if (elements.empty())
        {
            out.function = function_name == "hasAny" ? RPNElement::ALWAYS_FALSE : RPNElement::ALWAYS_TRUE;
            return true;
        }

        if ((is_array_tokenizer && !has_preprocessor && !has_postprocessor) || function_name == "hasAll")
        {
            /// Fold all needle elements into a single TextSearchQuery.
            /// This unlocks exact direct read optimizations for hasAny and hasAll.
            VectorWithMemoryTracking<String> tokens;
            tokens.reserve(elements.size());

            for (const auto & element : elements)
            {
                if (element.getType() != Field::Types::String)
                    return false;

                VectorWithMemoryTracking<String> element_tokens = stringToTokens(element, /*compact=*/ true);
                if (element_tokens.empty())
                    return false;

                std::move(element_tokens.begin(), element_tokens.end(), std::back_inserter(tokens));
            }

            if (function_name == "hasAny")
            {
                out.function = RPNElement::FUNCTION_HAS_ANY_TOKENS;
                out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::Any, direct_read_mode, std::move(tokens)));
            }
            else
            {
                out.function = RPNElement::FUNCTION_HAS_ALL_TOKENS;
                out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
            }
        }
        else
        {
            /// Produce one TextSearchQuery per needle element.
            for (const auto & element : elements)
            {
                if (element.getType() != Field::Types::String)
                {
                    out.text_search_queries.clear();
                    return false;
                }

                auto element_tokens = stringToTokens(element, /*compact=*/ true);

                /// An element that tokenizes to nothing cannot be proven present by the index.
                /// Bail out to keep the original predicate, same as tryPrepareSetForTextSearch does for IN.
                if (element_tokens.empty())
                {
                    out.text_search_queries.clear();
                    return false;
                }

                out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, TextIndexDirectReadMode::None, std::move(element_tokens)));
            }

            out.function = RPNElement::FUNCTION_HAS_ANY_ELEMENTS;
        }
        return true;
    }
    if (function_name == "hasToken" || function_name == "hasTokenOrNull")
    {
        /// `hasToken` splits by non-alphanumeric characters, so only an index with the same tokenizer can answer it.
        if (tokenizer->getType() != ITokenizer::Type::SplitByNonAlpha)
            return false;

        /// `hasTokenOrNull` is never rewritten to a direct read, so its needle never goes through the
        /// pre/postprocessor, while `stringToTokens` applies them. The index would disagree with the scan.
        if (function_name == "hasTokenOrNull" && (has_preprocessor || has_postprocessor))
            return false;

        /// The scan raises BAD_ARGUMENTS for a needle with a separator, and the exact direct read of `hasToken`
        /// would replace the predicate and hide it. `hasTokenOrNull` returns NULL for such a needle instead.
        if (function_name == "hasToken" && std::ranges::any_of(value_field.safeGet<String>(), isTokenSeparator))
            return false;

        auto tokens = stringToTokens(value_field, /*compact=*/ true);
        if (tokens.empty())
        {
            /// A needle without a word character is invalid: leave it to the scan, which raises or returns NULL.
            /// Otherwise the pre/postprocessor dropped the needle (e.g. a stop word), so it is not in the index:
            /// push the empty sentinel to prune every granule.
            const String & string_needle = value_field.safeGet<String>();
            if (!string_needle.empty() && std::ranges::all_of(string_needle, isTokenSeparator))
                return false;

            tokens.push_back("");
        }

        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }
    if (function_name == "hasPhrase")
    {
        /// Only splitByNonAlpha, splitByString, splitByRegexp, array, ngrams, asciiCJK, and icu tokenizers are supported with the `hasPhrase` function.
        static const std::unordered_set<std::string_view> supported_tokenizers = {
            SplitByNonAlphaTokenizer::getExternalName(),
            SplitByStringTokenizer::getExternalName(),
            SplitByRegexpTokenizer::getExternalName(),
            ArrayTokenizer::getExternalName(),
            AsciiCJKTokenizer::getExternalName(),
#if USE_ICU
            IcuTokenizer::getExternalName(),
#endif
            NgramsTokenizer::getExternalName(),
        };
        if (!supported_tokenizers.contains(tokenizer->getTokenizerExternalName()))
            return false;

        /// The position increment gap keeps a phrase matched by positions within one `Array` element.
        const bool use_positions = has_positions;

        /// Without positions, the index answers "all tokens exist" and the row-level `hasPhrase` checks adjacency.
        /// A phrase of exactly one token has no adjacency to check, so it is the same as `hasAllTokens`, which is exact.
        /// The count is taken before dedup: 'a a' is two tokens and still needs the row-level check.
        /// Not for a nullable column: the `UInt8` virtual column cannot carry the NULL the predicate returns, which NOT flips to true.
        const bool column_is_nullable = !index_column_type || isNullableOrLowCardinalityNullable(index_column_type);
        auto exact_if_single_token = [&](const VectorWithMemoryTracking<String> & phrase_tokens)
        {
            if (!use_positions && candidate_for_exact_mode && !column_is_nullable && phrase_tokens.size() == 1)
                direct_read_mode = TextIndexDirectReadMode::Exact;
        };

        /// An Array phrase carries the tokens verbatim: neither the tokenizer nor the preprocessor applies.
        if (value_field.getType() == Field::Types::Array)
        {
            VectorWithMemoryTracking<String> phrase_tokens;
            for (const Field & element : value_field.safeGet<Array>())
            {
                if (element.getType() != Field::Types::String)
                    return false;

                const auto & element_value = element.safeGet<String>();
                if (!element_value.empty())
                    phrase_tokens.push_back(element_value);
            }

            if (has_postprocessor)
                phrase_tokens = postprocessor->processTokens(std::move(phrase_tokens));

            exact_if_single_token(phrase_tokens);

            std::set<String> dedup(phrase_tokens.begin(), phrase_tokens.end());
            VectorWithMemoryTracking<String> unique_tokens(dedup.begin(), dedup.end());

            if (use_positions)
            {
                auto query = std::make_shared<TextSearchQuery>(
                    function_name,
                    TextSearchMode::Phrase,
                    direct_read_mode,
                    std::move(unique_tokens),
                    std::vector<OptimizedRegularExpression>{},
                    std::move(phrase_tokens));

                out.function = RPNElement::FUNCTION_HAS_PHRASE;
                out.text_search_queries.emplace_back(std::move(query));
                return true;
            }

            out.function = RPNElement::FUNCTION_HAS_ALL_TOKENS;
            out.text_search_queries.emplace_back(
                std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(unique_tokens)));

            return true;
        }

        const String value = preprocessor->processConstant(value_field.safeGet<String>());

        /// When positions are available, use phrase search with positional intersection.
        if (use_positions)
        {
            /// phrase_tokens keeps order and duplicates for positional search; unique_tokens is the
            /// sorted distinct set used for granule-level filtering (all tokens must exist).
            VectorWithMemoryTracking<String> phrase_tokens;
            tokenizer->stringToTokens(value.data(), value.size(), phrase_tokens);

            VectorWithMemoryTracking<String> unique_tokens;
            if (has_postprocessor)
            {
                /// Dense positions: a token the postprocessor drops leaves no gap, so 'see cat' matches 'see the cat'.
                phrase_tokens = postprocessor->processTokens(std::move(phrase_tokens));
                std::set<String> dedup(phrase_tokens.begin(), phrase_tokens.end());
                unique_tokens = VectorWithMemoryTracking<String>(dedup.begin(), dedup.end());
            }
            else
            {
                unique_tokens = tokenizer->compactTokens(phrase_tokens);
                std::sort(unique_tokens.begin(), unique_tokens.end());
            }

            auto query = std::make_shared<TextSearchQuery>(
                function_name,
                TextSearchMode::Phrase,
                direct_read_mode,
                std::move(unique_tokens),
                std::vector<OptimizedRegularExpression>{},
                std::move(phrase_tokens));

            out.function = RPNElement::FUNCTION_HAS_PHRASE;
            out.text_search_queries.emplace_back(std::move(query));
            return true;
        }

        /// Without positions, fall back to "all tokens must exist". stringToTokens applies both the
        /// preprocessor and the postprocessor so the lookup tokens match what was stored in the index;
        /// in Hint mode any false positives are resolved by the row-level filter.
        /// An all-dropped phrase yields empty tokens, i.e. a query that matches nothing (consistent with hasAllTokens).
        auto tokens = stringToTokens(value_field, /*compact=*/ true);

        VectorWithMemoryTracking<String> phrase_tokens;
        tokenizer->stringToTokens(value.data(), value.size(), phrase_tokens);
        if (has_postprocessor)
            phrase_tokens = postprocessor->processTokens(std::move(phrase_tokens));
        exact_if_single_token(phrase_tokens);

        out.function = RPNElement::FUNCTION_HAS_ALL_TOKENS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }
    if (function_name == "startsWith" || function_name == "endsWith")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;

        const bool is_prefix = (function_name == "startsWith");

        /// A needle inside a single token yields no complete token below, so evaluate it as `LIKE 'needle%'`.
        /// The needle is a literal, so escape it: any pattern is accepted below for the array tokenizer.
        if (like_optimization_supported_tokenizers.contains(tokenizer->getType()) && !has_preprocessor && !has_postprocessor
            && settings[Setting::use_text_index_like_evaluation_by_dictionary_scan])
        {
            const auto & needle = value_field.safeGet<String>();
            const auto affix_pattern = is_prefix ? escapeForLikePattern(needle) + "%" : "%" + escapeForLikePattern(needle);
            auto patterns = stringLikeToPatterns(affix_pattern, /*case_insensitive=*/ false, /*allow_arbitrary_patterns=*/ affix_patterns_allowed);
            if (patterns.size() == 1 && affix_patterns_allowed)
            {
                const auto is_exact = is_array_tokenizer && candidate_for_exact_mode;
                const auto pattern_read_mode = is_exact ? TextIndexDirectReadMode::Exact : direct_read_mode;

                out.function = RPNElement::FUNCTION_LIKE;
                out.text_search_queries.emplace_back(
                    std::make_shared<TextSearchQuery>(
                        function_name, TextSearchMode::Any, pattern_read_mode,
                        VectorWithMemoryTracking<String>(), std::move(patterns), VectorWithMemoryTracking<String>(), automaton_budget.get()));
                return true;
            }
        }

        if (!tokenizer->supportsStringLike())
            return false;

        auto tokens = substringToTokens(value_field, is_prefix, !is_prefix);
        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }
    /// Currently, not all token extractors support LIKE-style matching.
    if (function_name == "like")
    {
        /// Requires explicit opt-in via use_text_index_like_evaluation_by_dictionary_scan because scanning
        /// the index dictionary for pattern-matching tokens has non-trivial overhead.
        if (like_optimization_supported_tokenizers.contains(tokenizer->getType()) && !has_preprocessor && !has_postprocessor
            && settings[Setting::use_text_index_like_evaluation_by_dictionary_scan])
        {
            /// TODO(ahmadov): With a splitting tokenizer, only '%foo%', 'foo%' and '%foo' are eligible.
            /// Add support for multiple patterns later with hint mode:
            /// 1. Handle multiple patterns e.g. %foo bar% -> postings_pattern(%foo) && postings_pattern(bar%) && regex(%foo bar%)
            /// 2. Handle exact tokens and patterns e.g. %foo bar baz% -> postings_exact(bar) && postings_pattern(%foo) && postings_pattern(bar%)
            /// 3. Fall-back to the brute-force search for short patterns e.g. %a% -> reading postings for tokens containing 'a' is expensive.
            /// 4. Fall-back to the brute-force search for other cases for now.
            /// Follow-up:
            /// 1. Handle more complex patterns e.g. %foo%bar% -> (postings_pattern(%foo%) && postings_pattern(%bar%)) || postings_pattern(%foo%bar%)
            /// 2. Seek the sorted dictionary to the matching range of 'foo%' instead of scanning every block.
            /// 3. Bypass a non-selective hint: it prunes nothing and still costs a dictionary scan.
            const auto & like_pattern = value_field.safeGet<String>();
            auto patterns = stringLikeToPatterns(value_field, /*case_insensitive=*/ false, /*allow_arbitrary_patterns=*/ affix_patterns_allowed);
            const bool is_infix = isInfixPattern(like_pattern);
            if (patterns.size() == 1 && (is_infix || affix_patterns_allowed))
            {
                const auto is_exact = (is_infix || is_array_tokenizer) && candidate_for_exact_mode;
                const auto pattern_read_mode = is_exact ? TextIndexDirectReadMode::Exact : direct_read_mode;

                out.function = RPNElement::FUNCTION_LIKE;
                out.text_search_queries.emplace_back(
                    std::make_shared<TextSearchQuery>(
                        function_name, TextSearchMode::Any, pattern_read_mode,
                        VectorWithMemoryTracking<String>(), std::move(patterns), VectorWithMemoryTracking<String>(), automaton_budget.get()));
                return true;
            }
        }

        /// When the like optimization is not enabled, we fallback to the HINT mode.
        if (!tokenizer->supportsStringLike())
            return false;

        VectorWithMemoryTracking<String> exact_tokens = stringLikeToTokens(value_field);

        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(exact_tokens)));
        return true;
    }
    if (function_name == "ilike" && like_optimization_supported_tokenizers.contains(tokenizer->getType())
        && settings[Setting::use_text_index_like_evaluation_by_dictionary_scan])
    {
        if (has_preprocessor && !preprocessor->isASCIILowerOrUpper())
            return false;
        if (has_postprocessor)
            return false;

        const auto & like_pattern = value_field.safeGet<String>();
        auto patterns = stringLikeToPatterns(value_field, /*case_insensitive=*/ true, /*allow_arbitrary_patterns=*/ affix_patterns_allowed, ascii_case_folding);
        const bool is_infix = isInfixPattern(like_pattern);
        if (patterns.size() == 1 && (is_infix || affix_patterns_allowed))
        {
            /// `getDirectReadMode` does not list `ilike`, which is served by the dictionary scan only.
            const auto is_exact = (is_infix || is_array_tokenizer) && candidate_for_exact_mode;
            const auto pattern_read_mode = is_exact ? TextIndexDirectReadMode::Exact : getHintOrNoneMode();

            out.function = RPNElement::FUNCTION_LIKE;
            out.text_search_queries.emplace_back(
                std::make_shared<TextSearchQuery>(
                    function_name, TextSearchMode::Any, pattern_read_mode,
                    VectorWithMemoryTracking<String>(), std::move(patterns), VectorWithMemoryTracking<String>(), automaton_budget.get()));
            return true;
        }
        return false;
    }
    if ((function_name == "match" || function_name == "fullMatch") && tokenizer->supportsStringLike())
    {
        /// `fullMatch` is `match` with the pattern anchored at both ends, so its tokens come from the anchored form.
        String pattern = value_field.safeGet<String>();
        if (function_name == "fullMatch")
            pattern = anchorRegexpToMatchWholeString(pattern);

        /// Compile the pattern as the execution does, so an invalid regexp raises exception instead of being silently pruned.
        Regexps::createRegexp</*like=*/ false, /*similar_to=*/ false, /*no_capture=*/ true, /*case_insensitive=*/ false>(pattern);

        out.function = RPNElement::FUNCTION_HAS_ANY_ELEMENTS;
        auto tokens_for_queries = regexpToTokensForQueries(pattern);

        if (tokens_for_queries.empty())
            return false;

        for (auto & tokens : tokens_for_queries)
            out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));

        return true;
    }
    if ((function_name == "multiSearchAny" || function_name == "multiSearchAnyUTF8"
         || function_name == "multiSearchAnyCaseInsensitive" || function_name == "multiSearchAnyCaseInsensitiveUTF8")
        && can_search_substrings)
    {
        if (!value_data_type.isArray())
            return false;

        const auto & needles = value_field.safeGet<Array>();

        /// Reject the same input the real `multiSearchAny` implementation rejects (more than 255 needles), so the
        /// index does not silently prune all granules where the function would raise an exception instead.
        checkMultiSearchNeedlesLimit(function_name, needles.size());

        /// multiSearchAny(haystack, []) is always false.
        if (needles.empty())
        {
            out.function = RPNElement::ALWAYS_FALSE;
            return true;
        }

        const bool is_case_insensitive = function_name.starts_with("multiSearchAnyCaseInsensitive");

        /// One needle only: the dictionary scan searches every block once per needle.
        if (needles.size() == 1 && needles.front().getType() == Field::Types::String
            && try_search_needle_by_infix_pattern(needles.front().safeGet<String>(), is_case_insensitive))
            return true;

        /// The tokens below are matched case-sensitively.
        if (is_case_insensitive || !tokenizer->supportsStringLike())
            return false;

        /// multiSearchAny is an OR over literal substrings, so each needle becomes a separate query and the granule passes if any of them may be present.
        out.function = RPNElement::FUNCTION_HAS_ANY_ELEMENTS;

        for (const auto & needle : needles)
        {
            if (needle.getType() != Field::Types::String)
            {
                out.text_search_queries.clear();
                return false;
            }

            auto tokens = substringToTokens(needle, false, false);

            if (tokens.empty())
            {
                out.text_search_queries.clear();
                return false;
            }

            out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        }
        return true;
    }
    if (function_name == "multiMatchAny" && tokenizer->supportsStringLike())
    {
        if (!value_data_type.isArray())
            return false;

        const auto & patterns = value_field.safeGet<Array>();
        validateRegexpPatterns(patterns, settings);

        /// multiMatchAny(haystack, []) is always false.
        if (patterns.empty())
        {
            out.function = RPNElement::ALWAYS_FALSE;
            return true;
        }

        /// multiMatchAny is an OR over regular expressions.
        /// Analyze each pattern like `match` does and fold the resulting per-pattern queries into a single OR.
        out.function = RPNElement::FUNCTION_HAS_ANY_ELEMENTS;

        for (const auto & pattern : patterns)
        {
            if (pattern.getType() != Field::Types::String)
            {
                out.text_search_queries.clear();
                return false;
            }

            /// `multiMatchAny` is executed by vectorscan, which compiles each pattern as a NUL-terminated
            /// C-string (`hs_compile_multi` takes no length), so it stops at the first NUL byte. The regexp
            /// analyzer below is binary-safe and keeps the NUL as a literal, so it would extract a required
            /// substring spanning the NUL that the matcher never requires, and the index would wrongly prune
            /// granules that the function matches. Truncate the pattern at the first NUL to analyze exactly
            /// what vectorscan sees. (This differs from `match`, which is executed by binary-safe re2.)
            String pattern_string = pattern.safeGet<String>();
            if (const auto nul_pos = pattern_string.find('\0'); nul_pos != String::npos)
                pattern_string.resize(nul_pos);

            auto tokens_for_queries = regexpToTokensForQueries(pattern_string);

            if (tokens_for_queries.empty())
            {
                out.text_search_queries.clear();
                return false;
            }

            for (auto & tokens : tokens_for_queries)
                out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        }
        return true;
    }
    if (function_name == "has")
    {
        auto tokens = stringToTokens(value_field, /*compact=*/ true);

        /// Empty needles produce no tokens that can be searched for, fall back to brute force scan.
        /// See function "equals" for a longer explanation.
        if (tokens.empty())
            return false;

        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }

    return false;
}

/// If `function_node` is `position(s, 'x') > 0` or another comparison that is true exactly when a substring search
/// function finds a constant needle, builds `out` as for `s LIKE '%x%'` (`s ILIKE '%x%'` for the case-insensitive
/// functions). Returns false if it is not such a comparison, or if the index cannot serve that `LIKE`.
bool MergeTreeIndexConditionText::traverseSubstringOccurrenceNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const
{
    /// Opt-in: with about one distinct token per row, the dictionary scan is slower than searching the column.
    if (!getContext()->getSettingsRef()[Setting::use_text_index_for_substring_search])
        return false;

    const auto comparison_name = function_node.getFunctionName();
    if (function_node.getArgumentsSize() != 2
        || (comparison_name != "notEquals" && comparison_name != "greater" && comparison_name != "less"
            && comparison_name != "greaterOrEquals" && comparison_name != "lessOrEquals"))
        return false;

    Field bound;
    DataTypePtr bound_type;
    size_t search_argument = 0;
    if (function_node.getArgumentAt(0).tryGetConstant(bound, bound_type))
        search_argument = 1;
    else if (!function_node.getArgumentAt(1).tryGetConstant(bound, bound_type))
        return false;

    if (bound.getType() != Field::Types::UInt64)
        return false;

    if (!isOccurrenceComparison(comparison_name, bound.safeGet<UInt64>(), search_argument == 0))
        return false;

    const auto search_node = function_node.getArgumentAt(search_argument);
    if (!search_node.isFunction())
        return false;

    const auto search_function = search_node.toFunctionNode();
    const auto search_function_name = search_function.getFunctionName();

    /// Case-insensitive functions give the same result as `ILIKE` for every needle `ILIKE` accepts.
    /// The ASCII-only ones match like the dictionary scan does, so they also take needles `ILIKE` rejects.
    String like_function_name;
    if (isCaseSensitiveSubstringSearch(search_function_name))
        like_function_name = "like";
    else if (isCaseInsensitiveSubstringSearch(search_function_name))
        like_function_name = "ilike";
    else
        return false;

    const bool ascii_case_folding = search_function_name == "positionCaseInsensitive" || search_function_name == "countSubstringsCaseInsensitive";

    /// `LIKE` has no start position argument.
    if (search_function.getArgumentsSize() != 2)
        return false;

    Field needle;
    DataTypePtr needle_type;
    if (!search_function.getArgumentAt(1).tryGetConstant(needle, needle_type) || needle.getType() != Field::Types::String)
        return false;

    /// Not checked by the `like` branch of `traverseFunctionNode`: `stringLikeToTokens` runs the preprocessor over the
    /// escaped pattern, which only `lower`/`upper` keep intact, and splits a needle cut inside a UTF-8 character wrongly.
    const auto & needle_string = needle.safeGet<String>();
    if ((has_preprocessor && !preprocessor->isASCIILowerOrUpper())
        || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(needle_string.data()), needle_string.size()))
        return false;

    /// These functions search bytes, while `ngrams`, `sparseGrams` and `asciiCJK` decode UTF-8 and skip the bytes after
    /// a broken leading byte, so an index on them could drop a row that a byte search finds.
    if (tokenizer->getType() != ITokenizer::Type::SplitByNonAlpha && tokenizer->getType() != ITokenizer::Type::Array)
        return false;

    /// `countSubstrings` of an empty needle is 0, unlike `LIKE '%%'`.
    if (needle_string.empty() && search_function_name.starts_with("countSubstrings"))
        return false;

    /// A UInt8 virtual column cannot carry the NULL of a Nullable haystack, nor the exception of a `CAST` that drops it.
    const auto * haystack_node = search_function.getArgumentAt(0).getDAGNode();
    if (!haystack_node || isNullableOrLowCardinalityNullable(haystack_node->result_type)
        || isNullableOrLowCardinalityNullable(unwrapLosslessConversion(haystack_node)->result_type))
        return false;

    Field pattern("%" + escapeForLikePattern(needle_string) + "%");
    return traverseFunctionNode(
        function_node, like_function_name, search_function.getArgumentAt(0), make_intrusive<DataTypeString>(), std::move(pattern), out, ascii_case_folding);
}

/// Whether the sub-DAG may be evaluated on a default value to decide if a missing map key or JSON path
/// makes the predicate false. That evaluation runs `FunctionIn`, which needs every `IN` set in the
/// sub-DAG to exist, so build them here - but only sets index analysis is allowed to consult at all.
static bool prepareSetsForDefaultValueEvaluation(const ActionsDAG & subdag, const ContextPtr & context)
{
    for (const auto & node : subdag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::COLUMN)
            continue;

        const auto * column_set = checkAndGetColumn<const ColumnSet>(&node.column->getDataColumn());
        if (!column_set)
            continue;

        auto future_set = column_set->getData();
        if (!future_set)
            return false;

        /// The decision is made once, at analysis time, so a set that keeps changing under the query
        /// cannot be trusted: a concurrent `INSERT` of the default value would make the predicate true
        /// for a missing key after those rows' granules were pruned.
        if (future_set->isMutableDuringQuery())
            return false;

        /// `use_index_for_in_with_subqueries = 0` forbids using an index for a subquery set at all.
        /// The ordered build enforces that by refusing to build, but refusing to build is not the same
        /// as refusing to use: `ReadFromMergeTree::applyFilters` builds PREWHERE sets unordered when the
        /// setting is off, and a read step analyzed after that finds the set ready. Ask the setting.
        ///
        /// This does not reach a `make_distributed_plan` worker task, where the set arrives as shipped
        /// values (`SetSerializationKind::TupleValues`) and is rebuilt as a `FutureSetFromTuple`, losing
        /// the fact that it came from a subquery. That gap is older and wider than this check: every
        /// index consumer takes the same set through `buildOrderedSetInplace`, which never consults the
        /// setting for a tuple carrier, so a worker also uses the primary key index for `pk IN (SELECT ...)`
        /// with the setting off. Closing it means carrying the origin through set serialization.
        if (!context->getSettingsRef()[Setting::use_index_for_in_with_subqueries]
            && typeid_cast<const FutureSetFromSubquery *>(future_set.get()))
            return false;

        /// Only the existence of the set matters: the evaluation needs `FunctionIn` to find a ready set,
        /// but never reads its elements. Requiring `hasExplicitSetElements` on top of that gave up on a
        /// set that exceeded `use_index_for_in_with_subqueries_max_values`.
        future_set->buildOrderedSetInplace(context);
        if (!future_set->get())
            return false;
    }

    return true;
}

/// Whether the predicate of the sub-DAG may be true on the default value of its single input column,
/// i.e. for a row with a missing map key or JSON path. Unknown if the predicate throws on the default value,
/// e.g. `toUInt64(m['key'])` on an empty string, as in `filterResultForNotMatchedRows` for JOIN.
static bool mayBeTrueOnDefaultValue(const ActionsDAG & subdag)
{
    const auto * input = subdag.getInputs().front();
    ActionsDAG::IntermediateExecutionResult default_input;
    default_input.emplace(input, ColumnWithTypeAndName(input->result_type->createColumnConstWithDefaultValue(1), input->result_type, input->result_name));

    ColumnsWithTypeAndName result;
    try
    {
        result = ActionsDAG::evaluatePartialResult(default_input, subdag.getOutputs(), /*input_rows_count=*/ 1);
    }
    catch (const Exception &)
    {
        return true;
    }

    return !result.front().column || result.front().column->getBool(0);
}

bool MergeTreeIndexConditionText::traverseMapElementKeyNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const
{
    /// Here we check whether we can use index defined for `mapKeys(m)` for functions like `func(arrayElement(m, 'const_key'), ...)`.
    /// Also handles map subcolumn references like `func(m.key_<serialized_key>, ...)`.
    /// It can be an arbitrary function that returns 0 for the default value of the map value type.
    /// It is true because `arrayElement` (and the equivalent subcolumn access) returns default value if key doesn't exist in the map,
    /// therefore we can use index to skip granules and use direct read as a hint for the original condition.
    /// The result may be `Nullable` or `LowCardinality`, e.g. for a `Nullable` key: NULL reads as false below, as in WHERE.

    const auto * dag_node = function_node.getDAGNode();
    if (!dag_node
        || !dag_node->function_base
        || !dag_node->isDeterministic()
        || !WhichDataType(removeLowCardinalityAndNullable(dag_node->result_type)).isUInt8())
        return false;

    /// The result on the default value decides for every row without the key, so no function in the expression
    /// may return another value on each evaluation.
    if (!VirtualColumnUtils::isDeterministicInScopeOfQuery(dag_node))
        return false;

    auto subdag = ActionsDAG::cloneSubDAG({dag_node}, true);
    auto required_columns = subdag.getRequiredColumns();
    const auto & outputs = subdag.getOutputs();

    if (required_columns.size() != 1 || outputs.size() != 1)
        return false;

    auto required_column = required_columns.front();

    std::optional<String> key_const_value;

    if (isMap(required_column.type) && header.has(fmt::format("mapKeys({})", required_column.name)))
    {
        /// Try to find the `arrayElement` function in the DAG and extract the constant string key.
        std::vector<const ActionsDAG::Node *> stack;
        stack.push_back(outputs.front());

        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();

            if (node->type == ActionsDAG::ActionType::FUNCTION
                && node->children.size() == 2
                && node->function_base
                && node->function_base->getName() == "arrayElement")
            {
                if (key_const_value.has_value())
                    return false;

                const auto & map_argument = node->children[0];
                const auto & const_key_argument = node->children[1];

                if (map_argument->type != ActionsDAG::ActionType::INPUT || map_argument->result_name != required_column.name)
                    return false;

                /// A NULL key is declined: `arrayElement` returns NULL for it, not the default value.
                Field key_field;
                DataTypePtr key_type;
                if (!RPNBuilderTreeNode(const_key_argument, function_node.getContext()).tryGetConstant(key_field, key_type)
                    || key_field.getType() != Field::Types::String)
                    return false;

                key_const_value = key_field.safeGet<String>();
            }
            else
            {
                for (const auto & child : node->children)
                    stack.push_back(child);
            }
        }
    }
    else
    {
        /// Try to parse map subcolumn reference like `map.key_<serialized_key>`.
        auto parsed = tryParseMapSubcolumnName(required_column.name, is_column_shadowing_map_subcolumn);
        if (!parsed)
            return false;

        auto & [map_column_name, serialized_key] = *parsed;
        if (!header.has(fmt::format("mapKeys({})", map_column_name)))
            return false;

        key_const_value = std::move(serialized_key);
    }

    if (!key_const_value.has_value())
        return false;

    if (!prepareSetsForDefaultValueEvaluation(subdag, getContext()))
        return false;

    /// Evaluate function on the empty map. Empty map will return default value for any key.
    /// If the function returns true for the empty map, we cannot use index.
    if (mayBeTrueOnDefaultValue(subdag))
        return false;

    auto tokens = stringToTokens(std::string_view(*key_const_value), /*compact=*/ true);
    out.function = RPNElement::FUNCTION_EQUALS;
    out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>("mapContainsKey", TextSearchMode::All, getHintOrNoneMode(), std::move(tokens)));
    return true;
}

std::optional<String> MergeTreeIndexConditionText::tryGetMapElementKeyForIndexColumn(const RPNBuilderTreeNode & node) const
{
    /// `m['key']` before the subcolumn rewrite.
    if (node.isFunction())
    {
        const auto function = node.toFunctionNode();
        if (function.getArgumentsSize() != 2 || function.getFunctionName() != "arrayElement")
            return std::nullopt;

        if (!hasIndexForColumn(function.getArgumentAt(0).getColumnName()))
            return std::nullopt;

        Field key_field;
        DataTypePtr key_type;
        /// FixedString excluded, see traverseMapElementKeyValueNode.
        if (!function.getArgumentAt(1).tryGetConstant(key_field, key_type) || !WhichDataType(key_type).isString())
            return std::nullopt;

        return key_field.safeGet<String>();
    }

    /// `m['key']` after the subcolumn rewrite (`optimize_functions_to_subcolumns`).
    auto parsed = tryParseMapSubcolumnName(node.getColumnName(), is_column_shadowing_map_subcolumn);
    if (!parsed)
        return std::nullopt;

    auto & [map_column_name, serialized_key] = *parsed;
    if (!hasIndexForColumn(map_column_name))
        return std::nullopt;

    /// `serializeText` is the identity for the String keys this index requires, so this is the raw key.
    /// Same assumption as traverseMapElementKeyNode.
    return serialized_key;
}

bool MergeTreeIndexConditionText::traverseMapElementKeyValueNode(
    const String & function_name,
    const RPNBuilderTreeNode & index_column_node,
    TextIndexDirectReadMode direct_read_mode,
    const DataTypePtr & value_type,
    const Field & value_field,
    RPNElement & out) const
{
    if (function_name != "equals")
        return false;

    /// A FixedString Field carries its zero padding, which the index does not store: the token would
    /// never be found and exact direct read would drop rows. Scan instead.
    if (!WhichDataType(value_type).isString())
        return false;

    auto key = tryGetMapElementKeyForIndexColumn(index_column_node);
    if (!key)
        return false;

    /// `m['key'] = ''` also holds for rows without the key, which have no token. Keep the predicate,
    /// as `equals` does for an empty needle.
    const String & value = value_field.safeGet<String>();
    if (value.empty())
        return false;

    /// `m['key']` is the key's first occurrence: is_duplicate = 0.
    VectorWithMemoryTracking<String> tokens;
    tokens.push_back(KeyValuePairsTokenizer::encodeToken(*key, value, /*is_duplicate=*/ false));

    out.function = RPNElement::FUNCTION_EQUALS;
    out.text_search_queries.emplace_back(
        std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
    return true;
}

/// The values `x` is compared with: the set of `x IN set`, or the constant array of `has(array, x)`. One column per
/// component of a tuple `x`. Nothing if the values are not known.
static std::optional<Columns> tryGetSetElements(const RPNBuilderTreeNode & set_node, const String & function_name)
{
    Columns columns;

    if (function_name == "has")
    {
        if (!set_node.isConstant())
            return std::nullopt;

        const ColumnPtr array = set_node.getConstantColumn().column;
        const auto * array_data = checkAndGetColumnConstData<ColumnArray>(array.get());
        if (!array_data)
            return std::nullopt;

        columns.push_back(recursiveRemoveLowCardinality(array_data->getDataPtr()));
    }
    else
    {
        auto future_set = set_node.tryGetPreparedSet();
        if (!future_set)
            return std::nullopt;

        auto prepared_set = future_set->buildOrderedSetInplace(set_node.getContext());
        if (!prepared_set || !prepared_set->hasExplicitSetElements())
            return std::nullopt;

        columns = prepared_set->getSetElements();
    }

    /// A tuple may arrive packed into one column.
    if (columns.size() == 1 && isTuple(columns.front()->getDataType()))
        columns = typeid_cast<const ColumnTuple &>(*columns.front()).getColumnsCopy();

    return columns;
}

bool MergeTreeIndexConditionText::traverseMapElementKeyValueSetNode(
    const RPNBuilderTreeNode & lhs,
    const RPNBuilderTreeNode & rhs,
    const String & function_name,
    RPNElement & out) const
{
    /// Also rejects a tuple left-hand side: a token union cannot bind its other components.
    auto key = tryGetMapElementKeyForIndexColumn(lhs);
    if (!key)
        return false;

    auto columns = tryGetSetElements(rhs, function_name);
    if (!columns || columns->size() != 1)
        return false;

    auto set_column_ptr = recursiveRemoveLowCardinality(columns->front());
    const auto & set_column = *set_column_ptr;

    /// `FixedString` needs the padding normalization of the generic path, `Nullable` carries NULL elements.
    if (!WhichDataType(set_column.getDataType()).isString())
        return false;

    VectorWithMemoryTracking<String> tokens;
    tokens.reserve(set_column.size());

    for (size_t row = 0; row < set_column.size(); ++row)
    {
        std::string_view value = set_column.getDataAt(row);

        /// `m['key'] = ''` also holds for the rows that do not have the key and therefore have no token.
        if (value.empty())
            return false;

        /// `m['key']` is the key's first occurrence.
        tokens.push_back(KeyValuePairsTokenizer::encodeToken(*key, value, /*is_duplicate=*/ false));
    }

    /// A token-less query becomes an always-true virtual column; an empty set matches no row.
    if (tokens.empty())
    {
        out.function = RPNElement::ALWAYS_FALSE;
        return true;
    }

    out.function = RPNElement::FUNCTION_HAS_ANY_TOKENS;
    out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(
        function_name, TextSearchMode::Any, getDirectReadMode(function_name), std::move(tokens)));
    return true;
}

bool MergeTreeIndexConditionText::traverseMapContainsKeyValueNode(
    const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const
{
    if (tokenizer->getType() != ITokenizer::Type::KeyValuePairs)
        return false;

    if (!hasIndexForColumn(function_node.getArgumentAt(0).getColumnName()))
        return false;

    /// FixedString excluded: its padding is compared away by the function but not stored in the token,
    /// so exact direct read would drop matching rows. Same as traverseMapElementKeyValueNode.
    auto get_string_constant = [](const RPNBuilderTreeNode & node) -> std::optional<String>
    {
        Field field;
        DataTypePtr type;
        if (!node.tryGetConstant(field, type) || !WhichDataType(type).isString())
            return std::nullopt;
        return field.safeGet<String>();
    };

    auto key = get_string_constant(function_node.getArgumentAt(1));
    if (!key)
        return false;

    auto value = get_string_constant(function_node.getArgumentAt(2));
    if (!value)
        return false;

    /// The pair is either the key's first occurrence or a repetition. Every entry has a token, so even
    /// an empty value is searchable here, unlike in `equals`.
    VectorWithMemoryTracking<String> tokens;
    tokens.push_back(KeyValuePairsTokenizer::encodeToken(*key, *value, /*is_duplicate=*/ false));
    tokens.push_back(KeyValuePairsTokenizer::encodeToken(*key, *value, /*is_duplicate=*/ true));

    const auto function_name = function_node.getFunctionName();
    out.function = RPNElement::FUNCTION_HAS_ANY_TOKENS;
    out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(
        function_name, TextSearchMode::Any, getDirectReadMode(function_name), std::move(tokens)));
    return true;
}

bool MergeTreeIndexConditionText::hasIndexForMapElementValue(const RPNBuilderTreeNode & node) const
{
    /// Handle `arrayElement(map_col, 'key')` form (i.e., `map['key']`).
    if (node.isFunction())
    {
        const auto function = node.toFunctionNode();
        if (function.getArgumentsSize() == 2 && function.getFunctionName() == "arrayElement")
        {
            const auto column_name = function.getArgumentAt(0).getColumnName();
            return hasIndexForColumn(fmt::format("mapValues({})", column_name));
        }
        return false;
    }

    /// Handle `map.key_<serialized_key>` subcolumn form.
    auto parsed = tryParseMapSubcolumnName(node.getColumnName(), is_column_shadowing_map_subcolumn);
    if (!parsed)
        return false;
    auto & [map_column_name, serialized_key] = *parsed;
    return hasIndexForColumn(fmt::format("mapValues({})", map_column_name));
}

bool MergeTreeIndexConditionText::traverseMapElementValueNode(
    const RPNBuilderFunctionTreeNode & function_node,
    const RPNBuilderTreeNode & index_column_node,
    const Field & const_value) const
{
    /// Here we check whether we can use index defined for `mapValues(m)`
    /// for functions like `func(arrayElement(m, 'const_key'), ...)`.
    /// If index can be used, than we can analyze the index as for scalar string column
    /// because `arrayElement(m, 'const_key')` projects Array(String) to String.
    if (const_value.getType() != Field::Types::String || isDefaultValue(const_value.safeGet<String>(), header))
        return false;

    if (!hasIndexForMapElementValue(index_column_node))
        return false;

    /// The plan applies the index tokenizer and postprocessor to these only when the index takes them.
    const auto function_name = function_node.getFunctionName();
    if (function_name == "hasToken" || function_name == "hasAnyTokens" || function_name == "hasAllTokens"
        || function_name == "hasPhrase")
        return true;

    /// A map element reads the value type's default for a key the map does not hold, while the index
    /// stores terms only for the elements it does hold.
    const auto * function_dag_node = function_node.getDAGNode();
    const auto * element_dag_node = index_column_node.getDAGNode();

    if (!function_dag_node || !element_dag_node
        || !function_dag_node->function_base || !function_dag_node->isDeterministic()
        || !WhichDataType(removeLowCardinalityAndNullable(function_dag_node->result_type)).isUInt8())
        return false;

    /// `hasIndexForMapElementValue` matched this index, so its single expression is `mapValues(m)`.
    const auto * map_values_type = typeid_cast<const DataTypeArray *>(header.getByPosition(0).type.get());
    if (!map_values_type)
        return false;

    ActionsDAG::NodeMapping copy_map;
    auto subdag = ActionsDAG::cloneSubDAG({function_dag_node}, copy_map, /*remove_aliases=*/ true);

    auto copied_element = copy_map.find(element_dag_node);
    if (copied_element == copy_map.end() || subdag.getOutputs().size() != 1)
        return false;

    /// The value is the map value type's default, but the type is the map element's own, which a
    /// Nullable key widens to Nullable without an absent key reading NULL.
    const auto * element_node = copied_element->second;
    ColumnWithTypeAndName default_element
    {
        element_node->result_type->createColumnConst(1, map_values_type->getNestedType()->getDefault()),
        element_node->result_type,
        element_node->result_name,
    };

    /// `substitute` leaves a replaced INPUT in `inputs`, where `getRequiredColumns` still finds it.
    if (element_node->type == ActionsDAG::ActionType::INPUT)
        subdag.substituteInputForConsumersOnly(element_node->result_name, default_element);
    else
        subdag.substitute({{element_node, default_element}});

    subdag.removeUnusedActions(/*allow_remove_inputs=*/ true);

    if (!subdag.getRequiredColumns().empty())
        return false;

    if (!prepareSetsForDefaultValueEvaluation(subdag, getContext()))
        return false;

    auto output_column_name = subdag.getOutputs().front()->result_name;

    Block block;
    size_t num_rows = 1;
    ExpressionActions actions(std::move(subdag));
    try
    {
        actions.execute(block, num_rows);
    }
    catch (const Exception &)
    {
        /// Unknown if the predicate throws on the default, e.g. a `CAST` that drops `Nullable` on NULL.
        return false;
    }
    const auto & result_column = block.getByName(output_column_name).column;

    /// A Nullable map value type defaults to NULL, for which the function is NULL and not true.
    return result_column->isNullAt(0) || !result_column->getBool(0);
}

bool MergeTreeIndexConditionText::traverseJSONSubcolumnKeyNode(
    const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const
{
    /// Handle functions like `func(json.some.path, ...)` where `json.some.path`
    /// is a plain INPUT node referencing a JSON subcolumn.
    /// Similar to traverseMapElementKeyNode but for JSON subcolumns.

    const auto * dag_node = function_node.getDAGNode();
    if (!dag_node
        || !dag_node->function_base
        || !dag_node->isDeterministic()
        || !WhichDataType(removeLowCardinalityAndNullable(dag_node->result_type)).isUInt8())
        return false;

    if (!VirtualColumnUtils::isDeterministicInScopeOfQuery(dag_node))
        return false;

    auto subdag = ActionsDAG::cloneSubDAG({dag_node}, true);
    auto required_columns = subdag.getRequiredColumns();
    const auto & outputs = subdag.getOutputs();

    if (required_columns.size() != 1 || outputs.size() != 1)
        return false;

    const auto & required_column = required_columns.front();

    /// Try to match the required column to a JSON subcolumn with JSONAllPaths index.
    auto json_info = tryMatchJSONSubcolumnToIndex(required_column.name, header, "JSONAllPaths", json_argument_types);
    if (!json_info)
        return false;

    if (!prepareSetsForDefaultValueEvaluation(subdag, getContext()))
        return false;

    /// Evaluate the function on a default column value.
    /// If the function returns true for the default value (what we'd get when the path is missing),
    /// we cannot safely skip the granule.
    if (mayBeTrueOnDefaultValue(subdag))
        return false;

    auto tokens = stringToTokens(Field(json_info->path), /*compact=*/ true);
    out.function = RPNElement::FUNCTION_EQUALS;
    out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(
        "JSONPathExists", TextSearchMode::All, getHintOrNoneMode(), std::move(tokens)));
    return true;
}

std::optional<RPNBuilderTreeNode> MergeTreeIndexConditionText::getIndexedArrayJoinArgument(const RPNBuilderTreeNode & node, bool & padded) const
{
    auto argument = node.getArrayJoinArgument();
    if (!argument || hasIndexForColumn(argument->getColumnName()))
        return argument;
    if (!argument->isFunction() || argument->toFunctionNode().getFunctionName() != "emptyArrayToSingle")
        return std::nullopt;
    auto array = argument->toFunctionNode().getArgumentAt(0);
    if (!hasIndexForColumn(array.getColumnName()))
        return std::nullopt;
    padded = true;
    return array;
}

bool MergeTreeIndexConditionText::tryPrepareSetForTextSearch(
    const RPNBuilderTreeNode & lhs,
    const RPNBuilderTreeNode & rhs,
    const String & function_name,
    RPNElement & out) const
{
    /// Tokens frozen here are never revisited, so a set that keeps changing under the query cannot be
    /// used. See `FutureSet::isMutableDuringQuery` and `prepareSetsForDefaultValueEvaluation`.
    if (auto future_set = rhs.tryGetPreparedSet(); future_set && future_set->isMutableDuringQuery())
        return false;

    /// The generic path below tokenizes elements as strings, which never yields a pair token.
    if (tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
        return traverseMapElementKeyValueSetNode(lhs, rhs, function_name, out);

    std::optional<size_t> set_key_position;

    /// `m['key']` answered by a `mapValues(m)` index: an absent key reads the value type's default.
    bool has_index_for_map_element_value = false;
    /// The index is built on the argument itself, not on `mapValues` of its map, the array of `arrayJoin` or a JSON path.
    bool has_index_for_argument = false;
    bool padded = false;
    std::optional<RPNBuilderTreeNode> json_node;
    std::optional<JSONSubcolumnIndexInfo> json_path_info;
    bool json_path_conversion = false;

    auto has_index = [&](const RPNBuilderTreeNode & argument)
    {
        const auto node = unwrapLosslessConversion(argument);
        if (hasIndexForMapElementValue(node))
        {
            has_index_for_map_element_value = true;
            return true;
        }
        /// `arrayJoin(arr) IN (set)` needs an element in the set, like `hasAny(arr, set)`
        if (getIndexedArrayJoinArgument(node, padded))
            return true;
        if (hasIndexForColumn(node.getColumnName()))
        {
            has_index_for_argument = true;
            return true;
        }
        if (auto json_info = tryMatchNodeToJSONIndex(
                node, header, "JSONAllValues", json_argument_types, is_shadowing_json_subcolumn, true))
        {
            if (!conversionOfJSONPathIsSafeToPrune(
                    argument, node, *json_info, json_argument_types, has_preprocessor && !preprocessor->isCaseConversion(),
                    has_postprocessor && !postprocessor->isCaseConversion(), getContext()))
                return false;
            json_node = node;
            json_path_info = *json_info;
            json_path_conversion = isStringConversionOfJSONPath(argument, node);
            return true;
        }
        return false;
    };

    const bool lhs_is_tuple = lhs.isFunction() && lhs.toFunctionNode().getFunctionName() == "tuple";

    if (lhs_is_tuple)
    {
        const auto function = lhs.toFunctionNode();
        auto arguments_size = function.getArgumentsSize();

        for (size_t i = 0; i < arguments_size; ++i)
        {
            auto argument = function.getArgumentAt(i);

            if (has_index(argument))
            {
                /// Text index support only one index column.
                if (set_key_position.has_value())
                    return false;

                set_key_position = i;
            }
        }
    }
    else
    {
        if (has_index(lhs))
            set_key_position = 0;
    }

    if (!set_key_position.has_value())
        return false;

    auto columns = tryGetSetElements(rhs, function_name);
    if (!columns || *set_key_position >= columns->size())
        return false;

    const auto & set_column = *(*columns)[*set_key_position];

    /// With setting `transform_null_in = 1`, the IN set can be nullable, and so can the array of `has`.
    const auto * set_column_nullable = typeid_cast<const ColumnNullable *>(&set_column);
    const auto & set_column_values = set_column_nullable ? set_column_nullable->getNestedColumn() : set_column;

    if (!WhichDataType(set_column_values.getDataType()).isStringOrFixedString())
        return false;

    size_t total_row_count = set_column.size();
    const bool set_is_fixed_string = WhichDataType(set_column_values.getDataType()).isFixedString();
    /// `IN` casts the value to the set's type, so a `FixedString` on either side drops trailing zero bytes like `equals`.
    /// `has` with a constant array compares the bytes as they are, which only matches a subset of these.

    if (json_path_conversion && jsonPathMayHoldTimeZoneDependentText(*json_node, *json_path_info, json_argument_types))
        for (size_t i = 0; i < set_column_values.size(); ++i)
            if (mayTouchTimeZoneDependentText(std::string_view(set_column_values.getDataAt(i)), false))
                return false;

    /// The index renders a non-finite number inside a nested object as a quoted string, a text conversion as `null`.
    if (json_path_conversion && !getTypedPathType(*json_path_info, json_argument_types))
        for (size_t i = 0; i < set_column_values.size(); ++i)
        {
            const auto tokens = stringToTokens(std::string_view(set_column_values.getDataAt(i)), /*compact=*/true);
            if (std::ranges::any_of(tokens, tokenMayCoverNonFiniteNumber))
                return false;
        }

    /// A set element equal to the default of a type-specific read may match a granule with no token of it.
    if (json_node)
    {
        const auto read = classifyTypedRead(*json_node);
        if (typedReadIsSubcolumnOfRead(read, json_path_conversion))
            return false;
        if (read.type)
        {
            const auto default_text = serializeFieldAsText(read.type->getDefault(), read.type);
            for (size_t i = 0; i < set_column_values.size(); ++i)
            {
                /// The comparison drops the padding of a `FixedString` element.
                String element(set_column_values.getDataAt(i));
                if (set_is_fixed_string)
                    element.resize(withoutTrailingZeros(element).size());
                if (element == default_text)
                    return false;
            }
        }
    }

    const bool has_fixed_string = set_is_fixed_string || indexed_fixed_string_size.has_value();
    const FixedStringNeedleContext context{
        .semantics = FixedStringPaddingSemantics::BothStripped,
        .indexed_fixed_string_size = indexed_fixed_string_size,
        .padding_never_in_terms = !has_preprocessor && tokenizerSplitsAtZeroByte(tokenizer->getType()),
    };
    String normalized;

    /// With the `array` tokenizer and no processors an element is one token, so `x IN (...)` is the union of their
    /// posting lists: one `Any` query, read exactly. The original predicate is still needed for the other components
    /// of a tuple, the key of `m['key']`, the row of `arrayJoin` or a JSON path. A set from a subquery has no AST for
    /// the parts without a materialized index, so direct read skips it, see `convertSetColumnToAST`. A `UInt8` virtual
    /// column cannot carry the NULL that `IN` returns for a NULL value, so a nullable left-hand side is not read exactly.
    /// `has` returns 0 for a NULL value, but compares a `FixedString` with its padding, so it can match fewer rows.
    const auto * lhs_dag_node = lhs.getDAGNode();
    const bool lhs_can_be_null = !lhs_dag_node || isNullableOrLowCardinalityNullable(lhs_dag_node->result_type);
    const bool union_is_exact = function_name == "has" ? !has_fixed_string : !lhs_can_be_null;
    const bool read_exactly = total_row_count != 0 && !lhs_is_tuple && union_is_exact && has_index_for_argument
        && getDirectReadMode(function_name) == TextIndexDirectReadMode::Exact;
    VectorWithMemoryTracking<String> union_tokens;

    for (size_t row = 0; row < total_row_count; ++row)
    {
        /// The atom is an OR over the elements, and the index skips NULL rows when building a
        /// granule, so a NULL element is a disjunct it cannot bind. Decline the atom.
        if (set_column.isNullAt(row))
        {
            out.text_search_queries.clear();
            return false;
        }

        std::string_view element = set_column.getDataAt(row);

        if (has_fixed_string)
        {
            normalized.assign(element);
            if (!tryNormalizeNeedlePadding(normalized, set_is_fixed_string, context))
            {
                out.text_search_queries.clear();
                return false;
            }
            element = normalized;
        }

        /// Reject the index usage when there is an empty string in the set.
        /// The condition with such a predicate will be always true on granule.
        /// See MergeTreeIndexGranuleText::hasAllQueryTokensOrEmpty.
        if (element.empty() || ((has_index_for_map_element_value || padded) && isDefaultValue(element, header)))
        {
            out.text_search_queries.clear();
            return false;
        }

        /// Apply preprocessor + tokenizer + postprocessor so set elements use the same
        /// tokens that were stored in the index. Skipping the postprocessor here would
        /// produce false negatives for postprocessors like lower(), stem(), etc.
        VectorWithMemoryTracking<String> tokens = stringToTokens(element, /*compact=*/ true);

        /// An element that tokenizes to nothing cannot be proven present by the index.
        /// Bail out to keep the original predicate.
        if (tokens.empty())
        {
            out.text_search_queries.clear();
            return false;
        }

        if (read_exactly)
        {
            chassert(tokens.size() == 1);
            union_tokens.push_back(std::move(tokens.front()));
            continue;
        }

        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(function_name, TextSearchMode::All, TextIndexDirectReadMode::None, std::move(tokens)));
    }

    if (read_exactly)
    {
        out.function = RPNElement::FUNCTION_HAS_ANY_TOKENS;
        out.text_search_queries.emplace_back(std::make_shared<TextSearchQuery>(
            function_name, TextSearchMode::Any, TextIndexDirectReadMode::Exact, std::move(union_tokens)));
        return true;
    }

    out.function = RPNElement::FUNCTION_HAS_ANY_ELEMENTS;
    return true;
}

bool isTextIndexVirtualColumn(const String & column_name)
{
    return column_name.starts_with(TEXT_INDEX_VIRTUAL_COLUMN_PREFIX);
}

}
