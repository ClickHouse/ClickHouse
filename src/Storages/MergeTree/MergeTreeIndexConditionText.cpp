#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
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
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/convertFieldToType.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/MultiSearchImpl.h>
#include <Functions/checkHyperscanRegexp.h>
#include <Functions/hasAnyAllTokens.h>
#include <IO/WriteBufferFromString.h>
#include <Functions/Regexps.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/TokenizerFactory.h>
#include <Interpreters/extractStringValueFilters.h>
#include <Interpreters/misc.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPreprocessor.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostprocessor.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeMap.h>
#include <Interpreters/convertFieldToType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Columns/ColumnArray.h>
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

TextSearchQueryPtr TextSearchQuery::fromTokens(
    String function_name,
    TextSearchMode search_mode,
    TextIndexDirectReadMode direct_read_mode,
    VectorWithMemoryTracking<String> tokens)
{
    chassert(search_mode != TextSearchMode::Phrase);

    return std::make_shared<TextSearchQuery>(
        std::move(function_name),
        search_mode,
        direct_read_mode,
        std::move(tokens),
        /*patterns_=*/ std::vector<OptimizedRegularExpression>{},
        /*phrase_tokens_=*/ VectorWithMemoryTracking<String>{},
        /*automaton_budget=*/ nullptr);
}

TextSearchQueryPtr TextSearchQuery::fromPatterns(
    String function_name,
    TextIndexDirectReadMode direct_read_mode,
    std::vector<OptimizedRegularExpression> patterns,
    TextIndexAutomatonBudget * automaton_budget)
{
    return std::make_shared<TextSearchQuery>(
        std::move(function_name),
        TextSearchMode::Any,
        direct_read_mode,
        /*tokens_=*/ VectorWithMemoryTracking<String>{},
        std::move(patterns),
        /*phrase_tokens_=*/ VectorWithMemoryTracking<String>{},
        automaton_budget);
}

TextSearchQueryPtr TextSearchQuery::fromPhrase(
    String function_name,
    TextIndexDirectReadMode direct_read_mode,
    VectorWithMemoryTracking<String> phrase_tokens)
{
    const std::set<String> unique_tokens(phrase_tokens.begin(), phrase_tokens.end());

    return std::make_shared<TextSearchQuery>(
        std::move(function_name),
        TextSearchMode::Phrase,
        direct_read_mode,
        VectorWithMemoryTracking<String>(unique_tokens.begin(), unique_tokens.end()),
        /*patterns_=*/ std::vector<OptimizedRegularExpression>{},
        std::move(phrase_tokens),
        /*automaton_budget=*/ nullptr);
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
            /// Each pattern is hashed with its size and whether it has a re2 pattern, otherwise a list of patterns
            /// would hash the same as another list with the same concatenation, e.g. `^a.b`, `c.d$` and `^a.bc`, `.d$`.
            const auto & re2 = pattern.getRE2();
            hash_state.update(re2 != nullptr);
            if (re2)
            {
                hash_state.update(re2->pattern().size());
                hash_state.update(re2->pattern());
            }
            else
            {
                std::string required_substring;
                bool is_trivial = false;
                bool required_substring_is_prefix = false;
                pattern.getAnalyzeResult(required_substring, is_trivial, required_substring_is_prefix);
                hash_state.update(required_substring.size());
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
    const std::optional<String> & map_element_subcolumn_name_,
    const std::optional<String> & tuple_element_subcolumn_name_,
    TokenizerPtr tokenizer_,
    MergeTreeIndexTextPreprocessorPtr preprocessor_,
    MergeTreeIndexTextPostprocessorPtr postprocessor_,
    bool has_positions_,
    IsShadowingColumn is_column_shadowing_map_subcolumn_,
    JSONIndexArgumentTypes json_argument_types_,
    TextIndexAutomatonBudgetPtr automaton_budget_)
    : WithContext(context_)
    , header(index_sample_block)
    , json_argument_types(std::move(json_argument_types_))
    , indexed_fixed_string_size(tryGetIndexedFixedStringSize(header))
    , normalized_index_column_name(normalized_index_column_name_)
    , map_element_subcolumn_name(map_element_subcolumn_name_)
    , tuple_element_subcolumn_name(tuple_element_subcolumn_name_)
    , is_column_shadowing_map_subcolumn(std::move(is_column_shadowing_map_subcolumn_))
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
            const bool result = this->traverseAtomNode(node, out);
            /// This query only rewrites the function, there is nothing to analyze.
            if (out.function == RPNElement::FUNCTION_UNKNOWN)
                out.text_search_queries.clear();
            return result;
        }).extractRPN());

    NameSet all_search_tokens_set;

    for (const auto & element : rpn)
    {
        /// An unknown atom may carry a query the plan rewrites with, but nothing prunes by it.
        if (element.function == RPNElement::FUNCTION_UNKNOWN)
            continue;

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
        || function_name == "hasAnyTokenLike"
        || function_name == "hasAllTokenLike"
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

/// `hasAnyTokenLike` and `hasAllTokenLike` apply their patterns to each token separately.
bool MergeTreeIndexConditionText::isPerTokenPatternFunction(const String & function_name)
{
    return function_name == "hasAnyTokenLike" || function_name == "hasAllTokenLike";
}

bool MergeTreeIndexConditionText::appliesPreprocessorToTokenPatterns() const
{
    /// With a postprocessor the functions see the raw values, so they must not apply the preprocessor either.
    return has_preprocessor && !has_postprocessor && preprocessor->isCaseMapping();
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
    if (function_name != "hasAnyTokens" && function_name != "hasAllTokens" && function_name != "hasPhrase"
        && !isPerTokenPatternFunction(function_name))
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
        || function_name == "hasAllTokens"
        || isPerTokenPatternFunction(function_name))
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
        || function_name == "ilike"
        || function_name == "startsWith"
        || function_name == "endsWith"
        || function_name == "mapContainsKeyLike"
        || function_name == "mapContainsValueLike"
        || function_name == "position"
        || function_name == "positionUTF8"
        || function_name == "countSubstrings")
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

bool MergeTreeIndexConditionText::mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    const auto * granule = typeid_cast<const MergeTreeIndexGranuleText *>(idx_granule.get());
    if (!granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index condition got a granule with the wrong type.");

    const auto & analyzer = granule->getAnalyzer();
    const auto & current_range = granule->getCurrentRange();

    /// Check like in KeyCondition.
    InlinedVectorWithMemoryTracking<BoolMask, 8> rpn_stack;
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

        if (traverseJSONSubcolumnKeyNode(function, out))
            return true;

        if (traverseSubstringSearchNode(function, out))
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
                if (traverseFunctionNode(function, lhs_argument, pattern_type, rewritten_field, out))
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
                if (traverseFunctionNode(function, lhs_argument, const_type, const_value, out))
                    return true;
            }
            else if (lhs_argument.tryGetConstant(const_value, const_type) && function_name == "equals")
            {
                if (traverseFunctionNode(function, rhs_argument, const_type, const_value, out))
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

/// A preprocessor such as `toValidUTF8` can make a needle valid UTF-8, while the scan still matches its raw bytes.
static bool isValidUTF8Needle(std::string_view raw, std::string_view processed)
{
    auto is_valid = [](std::string_view s) { return UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(s.data()), s.size()); };
    return is_valid(raw) && is_valid(processed);
}

VectorWithMemoryTracking<String> MergeTreeIndexConditionText::substringToTokens(const Field & field, bool is_prefix, bool is_suffix) const
{
    VectorWithMemoryTracking<String> tokens;
    const String & raw = field.safeGet<String>();

    const String processed_storage = has_preprocessor ? preprocessor->processConstant(raw) : String{};
    const String & input = has_preprocessor ? processed_storage : raw;

    if (!isValidUTF8Needle(raw, input))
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
    if (likePatternHasUnknownBackslashEscape(pattern) || (tokenizer->requiresValidUTF8() && !isValidUTF8Needle(raw, pattern)))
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

/// Only a whole dictionary of these tokenizers can be scanned for the tokens that match a `LIKE` pattern.
bool isDictionaryScanSupported(ITokenizer::Type type)
{
    return type == ITokenizer::Type::SplitByNonAlpha || type == ITokenizer::Type::Array;
}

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

/// A `Dynamic` or `Variant` value is compared in its own type after converting the constant (a stored `true` equals `1`),
/// and its cast to `String` follows the query's format settings, while `JSONAllValues` holds its text in the default format.
static bool readsDynamicOrVariantValues(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & subtype) { return isDynamic(subtype) || isVariant(subtype); });
}

/// The JSON path that `node` reads, under a cast if `node` is one.
static const ActionsDAG::Node * getJSONPathUnderCast(const RPNBuilderTreeNode & node, bool & is_cast_to_string)
{
    const auto * path_node = node.getDAGNode();
    if (node.isFunction())
    {
        const auto function = node.toFunctionNode();
        const auto function_name = function.getFunctionName();
        if ((function_name == "CAST" || function_name == "_CAST") && function.getArgumentsSize() == 2)
        {
            is_cast_to_string = path_node && isString(path_node->result_type);
            path_node = function.getArgumentAt(0).getDAGNode();
        }
    }
    return path_node;
}

/// Whether a cast to `String` writes the values JSON stores as `JSONAllValues` does, with the default format settings.
static bool castToStringMatchesIndexText(const IDataType & path_type, const ContextPtr & context)
{
    /// The cast drops the trailing zero bytes of a `FixedString` value and writes an infinite float in an object as `null`,
    /// while `JSONAllValues` keeps the zero bytes and quotes the infinity.
    if (anyInTypeTree(path_type, [](const IDataType & type) { return isFixedString(type) || isObject(type); }))
        return false;

    const auto format_settings = getFormatSettings(context);
    /// The cast unescapes the dots in the keys of an object, which `JSONAllValues` keeps escaped.
    return format_settings.hasDefaultValueOutputSettings() && !format_settings.json.json_type_escape_dots_in_keys;
}

static bool isSubstringSearchFunction(std::string_view function_name);

/// With a string needle, these functions accept only a string haystack.
static bool searchesOnlyStrings(const String & function_name)
{
    return function_name == "hasToken" || function_name == "hasTokenOrNull"
        || function_name == "like" || function_name == "ilike" || function_name == "match" || function_name == "fullMatch"
        || function_name == "startsWith" || function_name == "endsWith" || isSubstringSearchFunction(function_name);
}

bool MergeTreeIndexConditionText::equalValuesContainTokens(const IDataType & path_type, const String & needle) const
{
    /// Such text can be read as an array, a tuple or a map, and an equal composite value can have other text (`[-0]` equals `[0]`).
    const size_t first = needle.find_first_not_of(" \t\n\v\f\r");
    if (first != String::npos && (needle[first] == '[' || needle[first] == '(' || needle[first] == '{'))
        return false;

    /// Besides strings and composite values: the types JSON infers for a path without a type hint, and the ones `Native` input adds.
    DataTypes types;
    if (isDynamic(path_type))
    {
        for (const char * name : {"Int64", "UInt64", "Float64", "Bool", "Date", "DateTime", "DateTime64(9)", "UUID", "IPv4", "IPv6"})
            types.push_back(DataTypeFactory::instance().get(name));
    }
    else if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(&path_type))
        types = variant_type->getVariants();
    else
        return false;

    const auto format_settings = getFormatSettings(getContext());
    const DataTypeString string_type;
    const auto needle_tokens = stringToTokens(std::string_view(needle), /*compact=*/ true);
    for (const auto & type : types)
    {
        /// The conversion that `equals` applies to the constant: if it fails, no value of this type equals the constant.
        const Field value = tryConvertFieldToType(Field(needle), *type, &string_type, format_settings);
        if (value.isNull())
            continue;

        /// A `FixedString` value equals a longer constant if the rest of the constant is zero bytes.
        if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(&removeLowCardinality(*type));
            fixed_string_type && value.getType() == Field::Types::String && value.safeGet<String>().size() > fixed_string_type->getN())
            return false;

        std::vector<Field> equal_values{value};
        if (value.getType() == Field::Types::Float64 && value.safeGet<Float64>() == 0)
            equal_values.emplace_back(-value.safeGet<Float64>());

        for (const auto & equal_value : equal_values)
        {
            const String text = serializeFieldAsText(equal_value, type);
            VectorWithMemoryTracking<String> text_tokens;
            try
            {
                text_tokens = stringToTokens(std::string_view(text), /*compact=*/ false);
            }
            catch (const Exception &)
            {
                /// Unknown which tokens the index has for this value if the preprocessor rejects its text, e.g. `toUInt64` on `true`.
                return false;
            }
            if (!std::ranges::all_of(needle_tokens, [&](const String & token) { return std::ranges::contains(text_tokens, token); }))
                return false;
        }
    }
    return true;
}

bool MergeTreeIndexConditionText::canSearchJSONAllValues(
    const RPNBuilderTreeNode & node, const String & function_name, const DataTypePtr & value_type, const Field & value) const
{
    bool is_cast_to_string = false;
    const auto * path_node = getJSONPathUnderCast(node, is_cast_to_string);
    if (!path_node)
        return false;

    if (!readsDynamicOrVariantValues(*path_node->result_type))
        return true;

    if (node.isFunction())
        return is_cast_to_string && castToStringMatchesIndexText(*path_node->result_type, getContext());

    if (!WhichDataType(value_type).isStringOrFixedString())
        return false;

    /// Only a `String` value, whose text the index holds, can satisfy a search that accepts only a string haystack.
    if (searchesOnlyStrings(function_name))
        return true;

    return function_name == "equals" && WhichDataType(value_type).isString()
        && equalValuesContainTokens(*path_node->result_type, value.safeGet<String>());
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

bool MergeTreeIndexConditionText::absentMapValueMatches(const String & function_name, const VectorWithMemoryTracking<String> & tokens) const
{
    const auto * array_type = typeid_cast<const DataTypeArray *>(header.getByPosition(0).type.get());
    if (!array_type)
        return false;

    /// An absent key reads NULL, for which these functions are not true.
    const auto value_type = removeLowCardinality(array_type->getNestedType());
    if (value_type->isNullable())
        return false;

    if (!isStringOrFixedString(value_type))
        return false;

    const auto default_column = value_type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();
    const auto default_value = default_column->getDataAt(0);

    VectorWithMemoryTracking<String> terms;
    tokenizer->stringToTokens(default_value.data(), default_value.size(), terms);
    if (has_postprocessor)
    {
        try
        {
            terms = postprocessor->processTokens(std::move(terms));
        }
        catch (const Exception &)
        {
            /// A postprocessor that rejects the default leaves such rows to the predicate.
            return true;
        }
    }

    if (terms.empty())
        return false;

    /// The plan neither preprocesses a map element nor matches a postprocessed phrase by token membership.
    if (has_preprocessor || (function_name == "hasPhrase" && has_postprocessor))
        return true;

    if (tokens.empty())
        return false;

    const std::unordered_set<std::string_view> term_set(terms.begin(), terms.end());
    const auto is_term = [&](const String & token) { return term_set.contains(token); };
    return function_name == "hasAnyTokens" ? std::ranges::any_of(tokens, is_term) : std::ranges::all_of(tokens, is_term);
}

/// The functions that return 0 if a non-empty needle is not found and a positive number otherwise: the position of its
/// first occurrence or the number of occurrences.
static bool isSubstringSearchFunction(std::string_view function_name)
{
    return function_name == "position"
        || function_name == "positionUTF8"
        || function_name == "positionCaseInsensitive"
        || function_name == "positionCaseInsensitiveUTF8"
        || function_name == "countSubstrings"
        || function_name == "countSubstringsCaseInsensitive"
        || function_name == "countSubstringsCaseInsensitiveUTF8";
}

bool MergeTreeIndexConditionText::traverseSubstringSearchNode(const RPNBuilderFunctionTreeNode & function_node, RPNElement & out) const
{
    /// Whether the condition is equivalent to the needle being contained in the haystack, so that the index can
    /// replace it. Otherwise the condition only implies it, e.g. `position(s, 'a') = 3`, and the index only skips granules.
    auto traverse_position = [&](const RPNBuilderFunctionTreeNode & position_node, bool equivalent, const RPNBuilderFunctionTreeNode * condition_node)
    {
        /// The form with a start position is not supported.
        if (position_node.getArgumentsSize() != 2)
            return false;

        /// Only a `String` needle: a `FixedString` one carries its zero padding in the `Field`.
        Field needle;
        DataTypePtr needle_type;
        if (!position_node.getArgumentAt(1).tryGetConstant(needle, needle_type)
            || !isString(removeLowCardinalityAndNullable(needle_type)))
            return false;

        /// The index is analyzed under a `CAST` that drops `Nullable` and throws on NULL. Replacing the predicate would
        /// skip the exception. The direct read optimization checks this only for the arguments of the predicate itself.
        auto haystack = position_node.getArgumentAt(0);
        if (unwrapLosslessConversion(haystack, /*allow_drop_nullable=*/ false).getDAGNode() != unwrapLosslessConversion(haystack).getDAGNode())
            equivalent = false;

        return traverseFunctionNode(position_node, haystack, needle_type, needle, out, /*allow_direct_read=*/ equivalent, condition_node);
    };

    const String function_name = function_node.getFunctionName();

    /// The result used directly as a condition means it must be non-zero. The index still cannot replace the function:
    /// the result is a position or a count, not 0 or 1, if it is used in an expression or the SELECT list.
    if (isSubstringSearchFunction(function_name))
        return traverse_position(function_node, /*equivalent=*/ false, /*condition_node=*/ nullptr);

    if (function_node.getArgumentsSize() != 2)
        return false;

    for (size_t position_argument : {0, 1})
    {
        auto argument = function_node.getArgumentAt(position_argument);
        if (!argument.isFunction())
            continue;

        auto position_node = argument.toFunctionNode();
        if (!isSubstringSearchFunction(position_node.getFunctionName()))
            continue;

        Field constant;
        DataTypePtr constant_type;
        if (!function_node.getArgumentAt(1 - position_argument).tryGetConstant(constant, constant_type))
            return false;

        const bool position_is_left_argument = position_argument == 0;

        /// The condition must reject the zero result, which the function returns when the needle is not found.
        auto result_at_zero = evaluatePositionComparison(function_name, constant, position_is_left_argument, 0);
        if (!result_at_zero || *result_at_zero)
            return false;

        /// It is equivalent to the needle being found if it also accepts every value from 1 on. Each comparison except
        /// `equals` that rejects 0 and accepts 1 does, e.g. `> 0`, `!= 0`, `>= 1`, `> 0.5`, `0 < position(...)`.
        auto result_at_one = evaluatePositionComparison(function_name, constant, position_is_left_argument, 1);
        const bool equivalent = result_at_one && *result_at_one && function_name != "equals";

        return traverse_position(position_node, equivalent, &function_node);
    }

    return false;
}

bool MergeTreeIndexConditionText::trySearchLikePattern(
    const String & function_name,
    const Field & pattern,
    bool case_insensitive,
    bool ascii_case_folding,
    bool allow_affix_patterns,
    bool allow_exact_mode,
    RPNElement & out) const
{
    const bool tokenizer_supported = isDictionaryScanSupported(tokenizer->getType());
    const bool scan_enabled = getContext()->getSettingsRef()[Setting::use_text_index_like_evaluation_by_dictionary_scan];
    const bool processors_supported = !has_postprocessor && (!has_preprocessor || (case_insensitive && preprocessor->isASCIILowerOrUpper()));

    if (!tokenizer_supported || !scan_enabled || !processors_supported)
        return false;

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
    auto patterns = stringLikeToPatterns(pattern, case_insensitive, /*allow_arbitrary_patterns=*/ allow_affix_patterns, ascii_case_folding);
    const bool is_infix = isInfixPattern(pattern.safeGet<String>());
    if (patterns.size() != 1 || (!is_infix && !allow_affix_patterns))
        return false;

    const auto is_exact = (is_infix || tokenizer->getType() == ITokenizer::Type::Array) && allow_exact_mode;
    const auto pattern_read_mode = is_exact ? TextIndexDirectReadMode::Exact : getHintOrNoneMode();

    out.function = RPNElement::FUNCTION_LIKE;
    out.text_search_queries.emplace_back(TextSearchQuery::fromPatterns(function_name, pattern_read_mode, std::move(patterns), automaton_budget.get()));
    return true;
}

bool MergeTreeIndexConditionText::traverseFunctionNode(
    const RPNBuilderFunctionTreeNode & function_node,
    const RPNBuilderTreeNode & argument_node,
    DataTypePtr value_type,
    Field value_field,
    RPNElement & out,
    bool allow_direct_read,
    const RPNBuilderFunctionTreeNode * condition_node) const
{
    const String function_name = function_node.getFunctionName();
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
    /// The per-token pattern functions take the tokenizer of the index on their input, so `m['key']` and `m.key_<key>` must
    /// find the same index. Otherwise `optimize_functions_to_subcolumns` changes their result.
    if (!has_index_column && isPerTokenPatternFunction(function_name))
        has_index_column = hasIndexForMapElementSubcolumn(index_column_node);
    bool has_map_keys_column = hasIndexForColumn(fmt::format("mapKeys({})", index_column_name));
    bool has_map_values_column = hasIndexForColumn(fmt::format("mapValues({})", index_column_name));

    /// An index on an array stores individual elements, while `LIKE` and `ILIKE` match the whole array
    /// converted to `String`. An index on `JSONAllValues` can still provide a hint for a JSON path below.
    if (has_index_column && (function_name == "like" || function_name == "ilike")
        && isArray(removeLowCardinalityAndNullable(index_column_node.getDAGNode()->result_type)))
        return false;

    bool candidate_for_exact_mode = true;
    bool is_map_element_value = false;
    /// The plan does not preprocess a map element, so a preprocessor index does not look up a default needle:
    /// the atom only keeps the rewrite.
    bool rewrite_only = false;
    if (traverseMapElementValueNode(condition_node ? *condition_node : function_node, index_column_node, value_field))
    {
        has_index_column = true;
        is_map_element_value = true;
        rewrite_only = has_preprocessor && isDefaultValue(value_field.safeGet<String>(), header);

        /// If we use index on `mapValues(m)` for `func(m['key'], 'value')`, we can use direct read only as a hint
        /// because we have to match the specific key to the value and therefore execute a real filter.
        direct_read_mode = getHintOrNoneMode();
        candidate_for_exact_mode = false;
    }
    else if (tryMatchNodeToJSONIndex(index_column_node, header, "JSONAllValues", json_argument_types))
    {
        if (!canSearchJSONAllValues(index_column_node, function_name, value_type, value_field))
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

        /// Convert non-string values to their text representation to match the format produced by `JSONAllValues`.
        /// Keep array values as-is for special text index functions.
        if (!is_special_text_index_function && !WhichDataType(value_type).isStringOrFixedString())
        {
            value_field = serializeFieldAsText(value_field, value_type);
            value_type = make_intrusive<DataTypeString>();
        }
    }

    if (!has_index_column && !has_map_keys_column && !has_map_values_column)
        return false;

    if (!allow_direct_read)
        direct_read_mode = TextIndexDirectReadMode::None;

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

    const auto & settings = getContext()->getSettingsRef();

    const bool is_array_tokenizer = (tokenizer->getType() == ITokenizer::Type::Array);

    const auto * index_column_dag_node = index_column_node.getDAGNode();
    const DataTypePtr index_column_type = index_column_dag_node ? index_column_dag_node->result_type : nullptr;
    /// A UInt8 virtual column cannot carry the NULL a predicate returns for a NULL value, which NOT flips to true.
    const bool affix_patterns_allowed = index_column_type && !isNullableOrLowCardinalityNullable(index_column_type);

    const bool can_search_substrings
        = tokenizer->supportsStringLike() || isDictionaryScanSupported(tokenizer->getType());

    /// A needle occurs in a value iff its `%needle%` pattern matches one of the value's tokens.
    /// `allow_hint`: for a map element or a JSON path, which the index cannot answer exactly, search the dictionary
    /// as a hint, as `like` does.
    auto try_search_needle_by_infix_pattern = [&](std::string_view needle, bool case_insensitive, bool ascii_case_folding, bool allow_hint)
    {
        /// The dictionary scan pays off only when the index replaces the predicate. For granule skipping alone,
        /// scanning the whole dictionary can be slower than a full scan of the column.
        if (!allow_direct_read || (!candidate_for_exact_mode && !allow_hint))
            return false;

        if (!affix_patterns_allowed || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(needle.data()), needle.size()))
            return false;

        const String pattern = "%" + escapeForLikePattern(needle) + "%";
        return trySearchLikePattern(
            function_name, pattern, case_insensitive, ascii_case_folding,
            affix_patterns_allowed, candidate_for_exact_mode, out);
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
            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
            return true;
        };

        auto make_map_like_function = [&]
        {
            if (trySearchLikePattern(
                    function_name, value_field, /*case_insensitive=*/ false, /*ascii_case_folding=*/ false,
                    affix_patterns_allowed, candidate_for_exact_mode, out))
            {
                return true;
            }

            return tokenizer->supportsStringLike() && make_map_function(stringLikeToTokens(value_field));
        };

        /// mapContainsKey* can be used only with an index defined as `mapKeys(Map(String, ...))`
        if (has_map_keys_column)
        {
            if (function_name == "mapContainsKey" || function_name == "has")
                return make_map_function(stringToTokens(value_field, /*compact=*/ true));
            if (function_name == "mapContainsKeyLike")
                return make_map_like_function();
        }

        /// mapContainsValue* can be used only with an index defined as `mapValues(Map(String, ...))`
        if (has_map_values_column)
        {
            if (function_name == "mapContainsValue")
                return make_map_function(stringToTokens(value_field, /*compact=*/ true));
            if (function_name == "mapContainsValueLike")
                return make_map_like_function();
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
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }
    if (function_name == "hasAnyTokens" || function_name == "hasAllTokens")
    {
        VectorWithMemoryTracking<String> search_tokens;

        // hasAny/AllTokens funcs accept either string which will be tokenized or array of strings to be used as-is
        if (value_data_type.isString())
        {
            if (!rewrite_only)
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

        const bool keeps_absent_key_rows = rewrite_only || (is_map_element_value && absentMapValueMatches(function_name, search_tokens));
        const auto read_mode = keeps_absent_key_rows ? TextIndexDirectReadMode::None : direct_read_mode;

        if (function_name == "hasAnyTokens")
        {
            out.function = keeps_absent_key_rows ? RPNElement::FUNCTION_UNKNOWN : RPNElement::FUNCTION_HAS_ANY_TOKENS;
            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::Any, read_mode, search_tokens));
        }
        else
        {
            out.function = keeps_absent_key_rows ? RPNElement::FUNCTION_UNKNOWN : RPNElement::FUNCTION_HAS_ALL_TOKENS;
            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, read_mode, search_tokens));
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
                out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::Any, direct_read_mode, std::move(tokens)));
            }
            else
            {
                out.function = RPNElement::FUNCTION_HAS_ALL_TOKENS;
                out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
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

                out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, TextIndexDirectReadMode::None, std::move(element_tokens)));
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
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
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

            if (use_positions)
            {
                out.function = RPNElement::FUNCTION_HAS_PHRASE;
                out.text_search_queries.emplace_back(TextSearchQuery::fromPhrase(function_name, direct_read_mode, std::move(phrase_tokens)));
                return true;
            }

            out.function = RPNElement::FUNCTION_HAS_ALL_TOKENS;
            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, tokenizer->compactTokens(phrase_tokens)));
            return true;
        }

        if (rewrite_only)
        {
            out.function = RPNElement::FUNCTION_UNKNOWN;
            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, TextIndexDirectReadMode::None, {}));
            return true;
        }

        const String value = preprocessor->processConstant(value_field.safeGet<String>());

        /// When positions are available, use phrase search with positional intersection.
        if (use_positions)
        {
            VectorWithMemoryTracking<String> phrase_tokens;
            tokenizer->stringToTokens(value.data(), value.size(), phrase_tokens);

            /// Dense positions: a token the postprocessor drops leaves no gap, so 'see cat' matches 'see the cat'.
            if (has_postprocessor)
                phrase_tokens = postprocessor->processTokens(std::move(phrase_tokens));

            const bool keeps_absent_key_rows = is_map_element_value && absentMapValueMatches(function_name, phrase_tokens);
            const auto read_mode = keeps_absent_key_rows ? TextIndexDirectReadMode::None : direct_read_mode;

            out.function = keeps_absent_key_rows ? RPNElement::FUNCTION_UNKNOWN : RPNElement::FUNCTION_HAS_PHRASE;
            out.text_search_queries.emplace_back(TextSearchQuery::fromPhrase(function_name, read_mode, std::move(phrase_tokens)));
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

        const bool keeps_absent_key_rows = is_map_element_value && absentMapValueMatches(function_name, tokens);
        const auto read_mode = keeps_absent_key_rows ? TextIndexDirectReadMode::None : direct_read_mode;

        out.function = keeps_absent_key_rows ? RPNElement::FUNCTION_UNKNOWN : RPNElement::FUNCTION_HAS_ALL_TOKENS;
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, read_mode, std::move(tokens)));
        return true;
    }
    if (function_name == "startsWith" || function_name == "endsWith")
    {
        if (!value_data_type.isStringOrFixedString())
            return false;

        const bool is_prefix = (function_name == "startsWith");

        /// A needle inside a single token yields no complete token below, so evaluate it as `LIKE 'needle%'`.
        /// The needle is a literal, so escape it: any pattern is accepted below for the array tokenizer.
        if (isDictionaryScanSupported(tokenizer->getType()) && !has_preprocessor && !has_postprocessor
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
                out.text_search_queries.emplace_back(TextSearchQuery::fromPatterns(function_name, pattern_read_mode, std::move(patterns), automaton_budget.get()));
                return true;
            }
        }

        if (!tokenizer->supportsStringLike())
            return false;

        auto tokens = substringToTokens(value_field, is_prefix, !is_prefix);
        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }
    /// Currently, not all token extractors support LIKE-style matching.
    if (function_name == "like")
    {
        if (trySearchLikePattern(
                function_name, value_field, /*case_insensitive=*/ false, /*ascii_case_folding=*/ false,
                affix_patterns_allowed, candidate_for_exact_mode, out))
        {
            return true;
        }

        /// When the like optimization is not enabled, we fallback to the HINT mode.
        if (!tokenizer->supportsStringLike())
            return false;

        VectorWithMemoryTracking<String> exact_tokens = stringLikeToTokens(value_field);

        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(exact_tokens)));
        return true;
    }
    /// Tokens are matched case-sensitively, so only the dictionary scan can answer `ilike`.
    if (function_name == "ilike")
    {
        return trySearchLikePattern(
            function_name, value_field, /*case_insensitive=*/ true, /*ascii_case_folding=*/ false,
            affix_patterns_allowed, candidate_for_exact_mode, out);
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
            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));

        return true;
    }
    if ((function_name == "multiSearchAny"
        || function_name == "multiSearchAnyUTF8"
        || function_name == "multiSearchAnyCaseInsensitive"
        || function_name == "multiSearchAnyCaseInsensitiveUTF8")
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
            && try_search_needle_by_infix_pattern(needles.front().safeGet<String>(), is_case_insensitive, /*ascii_case_folding=*/ false, /*allow_hint=*/ false))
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

            out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        }
        return true;
    }
    if (isSubstringSearchFunction(function_name) && can_search_substrings)
    {
        /// A needle that the function finds, i.e. `multiSearchAny` with this one needle.
        if (value_field.getType() != Field::Types::String)
            return false;

        /// `position` finds the empty needle in every value, also in one without tokens, and `countSubstrings` counts it 0 times.
        const auto & needle = value_field.safeGet<String>();
        if (needle.empty())
            return false;

        const bool is_case_insensitive = function_name.starts_with("positionCaseInsensitive") || function_name.starts_with("countSubstringsCaseInsensitive");

        /// The variants without `UTF8` fold the case of ASCII letters only, as the dictionary scan does. So unlike `ILIKE`,
        /// they also take a needle with `k` or `s`, to which non-ASCII letters fold, and a non-ASCII one with `array`.
        const bool ascii_case_folding = function_name == "positionCaseInsensitive" || function_name == "countSubstringsCaseInsensitive";

        if (try_search_needle_by_infix_pattern(needle, is_case_insensitive, ascii_case_folding, /*allow_hint=*/ true))
            return true;

        /// The tokens below are matched case-sensitively.
        if (is_case_insensitive || !tokenizer->supportsStringLike())
            return false;

        /// The tokens are taken from the preprocessed needle. They are contained in the preprocessed value only if the
        /// preprocessor preserves substrings, which an arbitrary expression, e.g. `substring(s, 1, 10)`, does not.
        /// An ASCII case change does.
        if (has_preprocessor && !preprocessor->isASCIILowerOrUpper())
            return false;

        /// These functions search bytes, and neither the column nor the index validates the value as UTF-8. Every tokenizer
        /// here except `splitByNonAlpha`, which splits by ASCII bytes, advances by the length that the first byte of
        /// a code point declares. So a malformed leading byte right before the occurrence of the needle swallows up to
        /// three bytes of it, e.g. `\xC2needle` is indexed with the 3-grams `\xC2nee`, `eed`, `edl`, `dle`, without `nee`.
        /// A continuation byte is a code point of its own, and the needle is valid UTF-8, so tokenization is back in
        /// step with the needle from its first code point that starts at the fourth byte or later. Only the tokens of
        /// that part of the needle are required.
        Field searched_needle = value_field;
        if (tokenizer->getType() != ITokenizer::Type::SplitByNonAlpha)
        {
            if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(needle.data()), needle.size()))
                return false;

            static constexpr size_t max_swallowed_bytes = 3;
            size_t offset = std::min(max_swallowed_bytes, needle.size());
            while (offset < needle.size() && UTF8::isContinuationOctet(static_cast<UInt8>(needle[offset])))
                ++offset;

            searched_needle = needle.substr(offset);
        }

        auto tokens = substringToTokens(searched_needle, false, false);
        if (tokens.empty())
            return false;

        out.function = RPNElement::FUNCTION_EQUALS;
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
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
                out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        }
        return true;
    }
    if (isPerTokenPatternFunction(function_name))
    {
        /// A NULL needle gives NULL, and a map element or a JSON path is not the indexed column, so neither is rewritten.
        if (!(value_data_type.isString() || value_data_type.isArray()) || !candidate_for_exact_mode)
            return false;

        /// The function is rewritten even when the index is not used, so these cases return a query without patterns.
        auto rewrite_only_query = [&]
        {
            out.function = RPNElement::FUNCTION_UNKNOWN;
            out.text_search_queries.emplace_back(
                TextSearchQuery::fromTokens(function_name, TextSearchMode::Any, TextIndexDirectReadMode::None, VectorWithMemoryTracking<String>()));
            return true;
        };

        /// A String is one pattern, it is not split into tokens.
        std::vector<String> needles;
        if (value_data_type.isString())
        {
            needles.push_back(value_field.safeGet<String>());
        }
        else
        {
            for (const auto & element : value_field.safeGet<Array>())
            {
                if (element.getType() != Field::Types::String)
                    return false;
                needles.push_back(element.safeGet<String>());
            }
        }

        /// The query plan applies the same preprocessor to the input and the patterns, see `appliesPreprocessorToTokenPatterns`.
        const bool applies_preprocessor = function_node.getArgumentsSize() == 2 && appliesPreprocessorToTokenPatterns();
        if (applies_preprocessor)
        {
            for (auto & needle : needles)
                needle = preprocessor->processConstant(needle);
        }

        /// Compile all patterns like the function does, so an invalid one always throws.
        std::vector<OptimizedRegularExpression> patterns;
        for (const auto & needle : needles)
            patterns.emplace_back(Regexps::createRegexp</*like*/ true, /*similar_to*/ false, /*no_capture*/ true, /*case_insensitive*/ false>(needle));

        /// The index is used only if the function sees the stored tokens (no postprocessor, no preprocessor it does not apply)
        /// and no needle is empty, since an empty needle or array matches every token or none.
        const bool has_empty_needle = std::ranges::any_of(needles, [](const String & needle) { return needle.empty(); });
        if ((has_preprocessor && !applies_preprocessor) || has_postprocessor || needles.empty() || has_empty_needle
            || !settings[Setting::use_text_index_like_evaluation_by_dictionary_scan])
            return rewrite_only_query();

        /// Direct read returns UInt8 and loses a NULL result, which `NOT` would turn into true.
        auto pattern_read_mode = affix_patterns_allowed ? direct_read_mode : TextIndexDirectReadMode::None;

        /// With several patterns the index only finds the rows where one of them matches, the function checks the rest.
        if (function_name == "hasAllTokenLike" && patterns.size() > 1 && pattern_read_mode != TextIndexDirectReadMode::None)
            pattern_read_mode = getHintOrNoneMode();

        out.function = RPNElement::FUNCTION_LIKE;
        out.text_search_queries.emplace_back(
            std::make_shared<TextSearchQuery>(
                function_name, TextSearchMode::Any, pattern_read_mode,
                VectorWithMemoryTracking<String>(), std::move(patterns), VectorWithMemoryTracking<String>(), automaton_budget.get()));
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
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
        return true;
    }

    return false;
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

/// Whether the value has no tokens with any tokenizer: `forEachToken` finds none in an empty string.
static bool hasNoTokensWithAnyTokenizer(const Field & value)
{
    if (value.isNull())
        return true;

    if (value.getType() == Field::Types::String)
        return value.safeGet<String>().empty();

    if (value.getType() == Field::Types::Array)
        return std::ranges::all_of(value.safeGet<Array>(), [](const Field & element) { return hasNoTokensWithAnyTokenizer(element); });

    return false;
}

/// Whether the predicate of the sub-DAG may be true on the default value of its single input column,
/// i.e. for a row with a missing map key or JSON path. Unknown if the predicate throws on the default value,
/// e.g. `toUInt64(m['key'])` on an empty string, as in `filterResultForNotMatchedRows` for JOIN.
static bool mayBeTrueOnDefaultValue(const ActionsDAG & subdag)
{
    const auto * input = subdag.getInputs().front();
    ActionsDAG::IntermediateExecutionResult default_input;
    default_input.emplace(input, ColumnWithTypeAndName(input->result_type->createColumnConstWithDefaultValue(1), input->result_type, input->result_name));

    /// The query plan may give the per-token pattern functions another tokenizer, which can find a token in the default value.
    /// So their result is known only if their input has no tokens with any tokenizer.
    ActionsDAG::NodeRawConstPtrs outputs = subdag.getOutputs();
    for (const auto & node : subdag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.children.size() == 2
            && MergeTreeIndexConditionText::isPerTokenPatternFunction(node.function_base->getName()))
            outputs.push_back(node.children.front());
    }

    ColumnsWithTypeAndName result;
    try
    {
        result = ActionsDAG::evaluatePartialResult(default_input, outputs, /*input_rows_count=*/ 1);
    }
    catch (const Exception &)
    {
        return true;
    }

    if (!result.front().column || result.front().column->getBool(0))
        return true;

    return std::ranges::any_of(result.begin() + 1, result.end(), [](const ColumnWithTypeAndName & per_token_function_input)
    {
        return !per_token_function_input.column || !hasNoTokensWithAnyTokenizer((*per_token_function_input.column)[0]);
    });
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

    /// A preprocessor sees the lookup as a `String`, which can map it to a token the `FixedString` key never stored.
    if (indexed_fixed_string_size && has_preprocessor)
        return false;

    /// The key compares as a value of the key type, so a `FixedString(N)` key is looked up padded to N bytes.
    const FixedStringNeedleContext key_padding_context{
        .semantics = FixedStringPaddingSemantics::BothStripped,
        .indexed_fixed_string_size = indexed_fixed_string_size,
        .padding_never_in_terms = false,
    };
    if (!tryNormalizeNeedlePadding(*key_const_value, /*needle_is_fixed_string=*/ false, key_padding_context))
        return false;

    if (!prepareSetsForDefaultValueEvaluation(subdag, getContext()))
        return false;

    /// Evaluate function on the empty map. Empty map will return default value for any key.
    /// If the function returns true for the empty map, we cannot use index.
    if (mayBeTrueOnDefaultValue(subdag))
        return false;

    auto tokens = stringToTokens(std::string_view(*key_const_value), /*compact=*/ true);
    out.function = RPNElement::FUNCTION_EQUALS;
    out.text_search_queries.emplace_back(TextSearchQuery::fromTokens("mapContainsKey", TextSearchMode::All, getHintOrNoneMode(), std::move(tokens)));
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
    out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, direct_read_mode, std::move(tokens)));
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
    out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::Any, getDirectReadMode(function_name), std::move(tokens)));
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
    out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::Any, getDirectReadMode(function_name), std::move(tokens)));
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

std::optional<String> getMapElementSubcolumnName(const String & map_column_name, const DataTypeMap & map_type, Field key)
{
    /// An Enum key is written either as its name or as its number, the subcolumn always has the name.
    const auto & key_type = map_type.getKeyType();
    if (isEnum(key_type))
        key = tryConvertFieldToType(key, *key_type);

    /// A short `FixedString` key would be padded here, but the lookup compares it unpadded.
    if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(removeLowCardinality(key_type).get());
        fixed_string_type && key.getType() == Field::Types::String && key.safeGet<String>().size() != fixed_string_type->getN())
        return {};

    auto key_column = key_type->createColumn();
    if (key.isNull() || !key_column->tryInsert(key))
        return {};

    WriteBufferFromOwnString buf;
    key_type->getDefaultSerialization()->serializeText(*key_column, 0, buf, FormatSettings());
    return fmt::format("{}.{}{}", map_column_name, DataTypeMap::KEY_SUBCOLUMN_PREFIX, buf.str());
}

std::optional<String> getTupleElementSubcolumnName(const String & tuple_column_name, const DataTypeTuple & tuple_type, const Field & element)
{
    const auto & names = tuple_type.getElementNames();
    String name;
    if (element.getType() == Field::Types::String && tuple_type.tryGetPositionByName(element.safeGet<String>()))
        name = element.safeGet<String>();
    else if (element.getType() == Field::Types::UInt64 && element.safeGet<UInt64>() >= 1 && element.safeGet<UInt64>() <= names.size())
        name = names[element.safeGet<UInt64>() - 1];
    else if (element.getType() == Field::Types::Int64)
    {
        /// A negative position counts from the end of the tuple.
        const Int64 index = element.safeGet<Int64>();
        const Int64 size = names.size();
        if (index >= 1 && index <= size)
            name = names[index - 1];
        else if (index < 0 && index >= -size)
            name = names[size + index];
    }

    /// A dotted element name can also be read as a nested path.
    if (name.empty() || name.contains('.'))
        return {};

    return tuple_column_name + "." + name;
}

std::optional<String> getElementChainSubcolumnName(const ActionsDAG::Node & node, const IsShadowingColumn & is_shadowing_column)
{
    const auto * function = node.getWithoutAlias();
    if (function->type != ActionsDAG::ActionType::FUNCTION || !function->function_base || function->children.size() != 2)
        return {};

    const auto function_name = function->function_base->getName();
    const auto * parent = function->children[0]->getWithoutAlias();
    const auto * element = function->children[1]->getWithoutAlias();
    if ((function_name != "tupleElement" && function_name != "arrayElement") || parent->column || !element->column)
        return {};

    auto parent_name = parent->type == ActionsDAG::ActionType::INPUT ? std::optional<String>(parent->result_name)
                                                                      : getElementChainSubcolumnName(*parent, is_shadowing_column);
    if (!parent_name)
        return {};

    std::optional<String> name;
    if (function_name == "arrayElement")
    {
        const auto * map_type = typeid_cast<const DataTypeMap *>(parent->result_type.get());
        name = map_type ? getMapElementSubcolumnName(*parent_name, *map_type, element->column->getField()) : std::nullopt;
    }
    else
    {
        /// The subcolumn of a `Nullable` tuple keeps the values under NULL, `tupleElement` replaces them if it cannot return NULL.
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(parent->result_type).get());
        if (!tuple_type || (parent->result_type->isNullable() && !canContainNull(*function->result_type)))
            return {};

        name = getTupleElementSubcolumnName(*parent_name, *tuple_type, element->column->getField());
        /// An element of a column or of its regular subcolumn is a regular subcolumn too.
        if (is_shadowing_column(*parent_name))
            return name;
    }

    /// Below a map element no subcolumn is regular, so a regular column or subcolumn of that name is another column.
    if (name && is_shadowing_column(*name))
        return {};
    return name;
}

bool MergeTreeIndexConditionText::hasIndexForMapElementSubcolumn(const RPNBuilderTreeNode & node) const
{
    /// A physical column of that name shadows the subcolumn.
    String column_name = node.getColumnName();
    if (map_element_subcolumn_name && column_name == *map_element_subcolumn_name)
        return !is_column_shadowing_map_subcolumn(column_name);

    /// A column of that name cannot be created next to the tuple, so it is the element subcolumn.
    if (tuple_element_subcolumn_name && column_name == *tuple_element_subcolumn_name)
        return true;

    auto function = node.toFunctionNodeOrNull();
    if (!function || function->getArgumentsSize() != 2)
        return false;

    const auto function_name = function->getFunctionName();
    if (function_name != "arrayElement" && function_name != "tupleElement")
        return false;

    auto parent_node = function->getArgumentAt(0);
    const auto * parent_dag_node = parent_node.getDAGNode();
    Field key;
    DataTypePtr key_type;
    if (!parent_dag_node || parent_node.isConstant() || !function->getArgumentAt(1).tryGetConstant(key, key_type))
        return false;

    /// An index built on the subcolumn itself serves the same element of a table column.
    const auto * parent_column = parent_dag_node;
    while (parent_column->type == ActionsDAG::ActionType::ALIAS)
        parent_column = parent_column->children.front();
    const bool is_table_column = parent_column->type == ActionsDAG::ActionType::INPUT;

    if (function_name == "arrayElement")
    {
        /// `m[1]` and `m['k']` are the same element of a map with the key `Enum8('k' = 1)`.
        const auto * map_type = typeid_cast<const DataTypeMap *>(parent_dag_node->result_type.get());
        /// The map `tupleElement(t, 'n')` of `tupleElement(t, 'n')['k']` is the subcolumn `t.n` of a table column.
        const auto chain_name = is_table_column ? std::nullopt : getElementChainSubcolumnName(*parent_dag_node, is_column_shadowing_map_subcolumn);
        auto subcolumn_name = map_type ? getMapElementSubcolumnName(chain_name.value_or(parent_node.getColumnName()), *map_type, key) : std::nullopt;
        if (!subcolumn_name)
            return false;

        return subcolumn_name == map_element_subcolumn_name
            || ((is_table_column || chain_name) && hasIndexForColumn(*subcolumn_name) && !is_column_shadowing_map_subcolumn(*subcolumn_name));
    }

    /// A chain such as `tupleElement(tupleElement(t, 'n'), 'k')` reads the subcolumn `t.n.k` of a table column.
    auto subcolumn_name = getElementChainSubcolumnName(*node.getDAGNode(), is_column_shadowing_map_subcolumn);
    return subcolumn_name && (subcolumn_name == tuple_element_subcolumn_name || hasIndexForColumn(*subcolumn_name));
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
    if (const_value.getType() != Field::Types::String)
        return false;

    /// A default needle can match a row without the key; absentMapValueMatches keeps such rows.
    const auto function_name = function_node.getFunctionName();
    const bool is_rewritten_token_search = function_name == "hasAnyTokens" || function_name == "hasAllTokens" || function_name == "hasPhrase";
    if (!is_rewritten_token_search && isDefaultValue(const_value.safeGet<String>(), header))
        return false;

    if (!hasIndexForMapElementValue(index_column_node))
        return false;

    /// The plan applies the index tokenizer and postprocessor to these only when the index takes them.
    if (is_rewritten_token_search || function_name == "hasToken")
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
    out.text_search_queries.emplace_back(TextSearchQuery::fromTokens("JSONPathExists", TextSearchMode::All, getHintOrNoneMode(), std::move(tokens)));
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
        if (!tryMatchNodeToJSONIndex(node, header, "JSONAllValues", json_argument_types))
            return false;
        bool is_cast_to_string = false;
        const auto * path_node = getJSONPathUnderCast(node, is_cast_to_string);
        return path_node
            && (!readsDynamicOrVariantValues(*path_node->result_type)
                || (is_cast_to_string && castToStringMatchesIndexText(*path_node->result_type, getContext())));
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

        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::All, TextIndexDirectReadMode::None, std::move(tokens)));
    }

    if (read_exactly)
    {
        out.function = RPNElement::FUNCTION_HAS_ANY_TOKENS;
        out.text_search_queries.emplace_back(TextSearchQuery::fromTokens(function_name, TextSearchMode::Any, TextIndexDirectReadMode::Exact, std::move(union_tokens)));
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
