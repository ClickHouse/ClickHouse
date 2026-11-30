#include <Interpreters/TokenizerFactory.h>

#include "config.h"

#include <Common/Exception.h>
#include <Interpreters/ITokenizer.h>
#if USE_MECAB
#include <Interpreters/JapaneseTokenizer.h>
#endif
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Storages/IndicesDescription.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

template <typename Type>
Type castAs(const Field & field, std::string_view argument_name)
{
    auto expected_type = Field::TypeToEnum<Type>::value;
    if (expected_type != field.getType())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Tokenizer argument '{}' expected to be of type {}, but got type: {}",
            argument_name, fieldTypeToString(expected_type), field.getTypeName());
    }
    return field.safeGet<Type>();
}

/// Accepts a `Bool` literal or `UInt64` (`0`/`1`), like `checkAndGetLiteralArgument<bool>`.
template <>
bool castAs<bool>(const Field & field, std::string_view argument_name)
{
    if (field.getType() == Field::Types::Bool)
        return field.safeGet<bool>();

    if (field.getType() == Field::Types::UInt64)
        return field.safeGet<UInt64>() != 0;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Tokenizer argument '{}' expected to be of type Bool, but got type: {}",
        argument_name, field.getTypeName());
}

void assertParamsCount(size_t params_count, size_t max_count, std::string_view tokenizer)
{
    if (params_count > max_count)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "'{}' tokenizer accepts at most {} parameters, but got {}",
            tokenizer, max_count, params_count);
    }
}

/// Adapts a creator of a tokenizer that accepts only literals and identifiers as arguments.
template <typename FieldsCreator>
TokenizerFactory::Creator withFieldArguments(FieldsCreator fields_creator)
{
    return [creator = std::move(fields_creator)](const ASTs & args)
    {
        FieldVector fields;
        fields.reserve(args.size());
        for (const auto & arg : args)
            fields.push_back(getFieldFromIndexArgumentAST(arg));
        return creator(fields);
    };
}

}

std::unordered_map<String, ITokenizer::Type> TokenizerFactory::getAllTokenizers() const
{
    std::unordered_map<String, ITokenizer::Type> result;
    for (const auto & tokenizer : tokenizers)
        result[tokenizer.first] = tokenizer.second.type;
    return result;
}

static void registerTokenizers(TokenizerFactory & factory);

static constexpr UInt64 MIN_NGRAM_SIZE = 1;
static constexpr UInt64 DEFAULT_NGRAM_SIZE = 3;
static constexpr UInt64 DEFAULT_SPARSE_GRAMS_MIN_LENGTH = 3;
static constexpr UInt64 DEFAULT_SPARSE_GRAMS_MAX_LENGTH = 100;

TokenizerFactory & TokenizerFactory::instance()
{
    static TokenizerFactory factory;
    return factory;
}

TokenizerFactory::TokenizerFactory()
{
    registerTokenizers(*this);
}

void TokenizerFactory::registerTokenizer(const String & name, ITokenizer::Type type, Creator creator)
{
    if (!tokenizers.emplace(name, Entry{type, std::move(creator)}).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "TokenizerFactory: tokenizer '{}' is already registered", name);
}

std::unique_ptr<ITokenizer> TokenizerFactory::get(std::string_view full_name) const
{
    auto try_parse = [&](auto & parser) -> ASTPtr
    {
        std::string out_err;
        const char * start = full_name.data();
        return tryParseQuery(
            parser,
            start,
            start + full_name.size(),
            out_err,
            /*hilite=*/ false,
            "tokenizer",
            /*allow_multi_statements=*/ false,
            DBMS_DEFAULT_MAX_QUERY_SIZE,
            DBMS_DEFAULT_MAX_PARSER_DEPTH,
            DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
            /*skip_insignificant=*/ true);
    };

    ParserFunction parser_function;
    if (auto ast = try_parse(parser_function))
        return get(ast);

    ParserIdentifier parser_identifier;
    if (auto ast = try_parse(parser_identifier))
        return get(ast);

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid tokenizer definition: '{}'", full_name);
}

std::unique_ptr<ITokenizer> TokenizerFactory::get(const ASTPtr & ast) const
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
        return create(identifier->name(), {});

    if (const auto * literal = ast->as<ASTLiteral>())
    {
        if (literal->value.getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tokenizer name must be a string, got: '{}'", literal->value.getTypeName());

        return create(literal->value.safeGet<String>(), {});
    }

    if (const auto * function = ast->as<ASTFunction>())
        return create(function->name, function->arguments ? function->arguments->children : ASTs{});

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot create tokenizer from AST: '{}'", ast->formatForErrorMessage());
}

std::unique_ptr<ITokenizer> TokenizerFactory::get(
    std::string_view name,
    const FieldVector & args,
    const std::set<ITokenizer::Type> & allowed) const
{
    ASTs arguments;
    arguments.reserve(args.size());
    for (const auto & arg : args)
        arguments.push_back(make_intrusive<ASTLiteral>(arg));

    return create(name, arguments, allowed);
}

std::unique_ptr<ITokenizer> TokenizerFactory::create(
    std::string_view name,
    const ASTs & args,
    const std::set<ITokenizer::Type> & allowed) const
{
    auto it = tokenizers.find(String(name));
    if (it == tokenizers.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown tokenizer: '{}'", name);

    if (!allowed.empty() && !allowed.contains(it->second.type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tokenizer '{}' is not allowed in this context", name);

    return it->second.creator(args);
}

static void registerTokenizers(TokenizerFactory & factory)
{
    auto ngrams_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 1, NgramsTokenizer::getExternalName());
        auto ngram_size = args.empty() ? DEFAULT_NGRAM_SIZE : castAs<UInt64>(args[0], "ngram_size");

        if (ngram_size < MIN_NGRAM_SIZE)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Incorrect parameter of tokenizer '{}': ngram length must be at least {}, but got {}",
                NgramsTokenizer::getExternalName(),
                MIN_NGRAM_SIZE,
                ngram_size);

        return std::make_unique<NgramsTokenizer>(ngram_size);
    });

    factory.registerTokenizer(NgramsTokenizer::getName(), ITokenizer::Type::Ngrams, ngrams_creator);
    factory.registerTokenizer(NgramsTokenizer::getExternalName(), ITokenizer::Type::Ngrams, ngrams_creator);

    auto split_by_non_alpha_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 0, SplitByNonAlphaTokenizer::getExternalName());
        return std::make_unique<SplitByNonAlphaTokenizer>();
    });

    factory.registerTokenizer(SplitByNonAlphaTokenizer::getName(), ITokenizer::Type::SplitByNonAlpha, split_by_non_alpha_creator);
    factory.registerTokenizer(SplitByNonAlphaTokenizer::getExternalName(), ITokenizer::Type::SplitByNonAlpha, split_by_non_alpha_creator);

    auto split_by_string_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 1, SplitByStringTokenizer::getExternalName());
        if (args.empty())
            return std::make_unique<SplitByStringTokenizer>(std::vector<String>{" "});

        auto array = castAs<Array>(args[0], "separators");
        std::vector<String> values;
        for (const auto & value : array)
        {
            const auto & value_as_string = castAs<String>(value, "separator");
            if (value_as_string.empty())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Incorrect parameter of tokenizer '{}': the empty string cannot be used as a separator",
                    SplitByStringTokenizer::getExternalName());
            values.emplace_back(value_as_string);
        }

        if (values.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Incorrect parameter of tokenizer '{}': the separators argument cannot be empty",
                SplitByStringTokenizer::getExternalName());

        return std::make_unique<SplitByStringTokenizer>(values);
    });

    factory.registerTokenizer(SplitByStringTokenizer::getName(), ITokenizer::Type::SplitByString, split_by_string_creator);

    auto split_by_regexp_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        const auto * tokenizer_name = SplitByRegexpTokenizer::getExternalName();
        assertParamsCount(args.size(), 2, tokenizer_name);

        if (args.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "'{}' tokenizer requires a regular expression argument",
                tokenizer_name);

        auto regexp = castAs<String>(args[0], "regexp");
        if (regexp.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Incorrect parameter of tokenizer '{}': the regular expression cannot be empty",
                tokenizer_name);

        bool match_tokens = false;
        if (args.size() > 1)
            match_tokens = castAs<bool>(args[1], "match_tokens");

        return std::make_unique<SplitByRegexpTokenizer>(regexp, match_tokens);
    });

    factory.registerTokenizer(SplitByRegexpTokenizer::getName(), ITokenizer::Type::SplitByRegexp, split_by_regexp_creator);

    auto array_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 0, ArrayTokenizer::getExternalName());
        return std::make_unique<ArrayTokenizer>();
    });

    factory.registerTokenizer(ArrayTokenizer::getName(), ITokenizer::Type::Array, array_creator);
    factory.registerTokenizer("keyword", ITokenizer::Type::Array, array_creator); /// compat with Elasticsearch, OpenSearch, Lucene, Solr

    auto key_value_pairs_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 0, KeyValuePairsTokenizer::getExternalName());
        return std::make_unique<KeyValuePairsTokenizer>();
    });

    factory.registerTokenizer(KeyValuePairsTokenizer::getName(), ITokenizer::Type::KeyValuePairs, key_value_pairs_creator);

    auto sparse_grams_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        const auto * tokenizer_name = SparseGramsTokenizer::getExternalName();
        assertParamsCount(args.size(), 3, tokenizer_name);

        UInt64 min_length = DEFAULT_SPARSE_GRAMS_MIN_LENGTH;
        UInt64 max_length = DEFAULT_SPARSE_GRAMS_MAX_LENGTH;
        std::optional<UInt64> min_cutoff_length;

        if (!args.empty())
            min_length = castAs<UInt64>(args[0], "min_length");

        if (args.size() > 1)
            max_length = castAs<UInt64>(args[1], "max_length");

        if (args.size() > 2)
            min_cutoff_length = castAs<UInt64>(args[2], "min_cutoff_length");

        if (min_length < DEFAULT_SPARSE_GRAMS_MIN_LENGTH)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected parameter of tokenizer '{}': minimal length must be at least {}, but got {}",
                tokenizer_name, DEFAULT_SPARSE_GRAMS_MIN_LENGTH, min_length);

        if (max_length > DEFAULT_SPARSE_GRAMS_MAX_LENGTH)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected parameter of tokenizer '{}': maximal length must be at most {}, but got {}",
                tokenizer_name, DEFAULT_SPARSE_GRAMS_MAX_LENGTH, max_length);

        if (min_length > max_length)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected parameter of tokenizer '{}': minimal length {} cannot be larger than maximal length {}",
                tokenizer_name, min_length, max_length);

        if (min_cutoff_length.has_value() && min_cutoff_length.value() < min_length)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected parameter of tokenizer '{}': minimal cutoff length {} cannot be smaller than minimal length {}",
                tokenizer_name, min_cutoff_length.value(), min_length);

        if (min_cutoff_length.has_value() && min_cutoff_length.value() > max_length)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected parameter of tokenizer '{}': minimal cutoff length {} cannot be larger than maximal length {}",
                tokenizer_name, min_cutoff_length.value(), max_length);

        return std::make_unique<SparseGramsTokenizer>(min_length, max_length, min_cutoff_length);
    });

    factory.registerTokenizer(SparseGramsTokenizer::getName(), ITokenizer::Type::SparseGrams, sparse_grams_creator);
    factory.registerTokenizer(SparseGramsTokenizer::getBloomFilterIndexName(), ITokenizer::Type::SparseGrams, sparse_grams_creator);

    auto ascii_cjk_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 0, AsciiCJKTokenizer::getExternalName());
        return std::make_unique<AsciiCJKTokenizer>();
    });

    factory.registerTokenizer(AsciiCJKTokenizer::getName(), ITokenizer::Type::AsciiCJK, ascii_cjk_creator);
    factory.registerTokenizer("unicodeWord", ITokenizer::Type::AsciiCJK, ascii_cjk_creator);
    factory.registerTokenizer("unicode_word", ITokenizer::Type::AsciiCJK, ascii_cjk_creator);

    auto regexp_masked_creator = [&factory](const ASTs & args) -> std::unique_ptr<ITokenizer>
    {
        const auto * tokenizer_name = RegexpMaskedTokenizer::getExternalName();

        auto get_strings = [&](const ASTPtr & value, std::string_view argument_name)
        {
            const auto * literal = value->as<ASTLiteral>();
            if (!literal)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Argument '{}' of tokenizer '{}' must be an array of string literals, got: '{}'",
                    argument_name, tokenizer_name, value->formatForErrorMessage());
            }

            std::vector<String> result;
            for (const auto & element : castAs<Array>(literal->value, argument_name))
                result.push_back(castAs<String>(element, argument_name));

            return result;
        };

        /// Returns the `key = value` function if the argument is a named argument, nullptr otherwise.
        auto as_named_argument = [](const ASTPtr & arg) -> const ASTFunction *
        {
            const auto * function = arg->as<ASTFunction>();
            if (function && function->name == "equals" && function->arguments && function->arguments->children.size() == 2)
                return function;
            return nullptr;
        };

        /// The base tokenizer is the only positional argument and must come first.
        if (args.empty() || as_named_argument(args[0]))
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Tokenizer '{}' requires the base tokenizer as the first argument, e.g. {}({})",
                tokenizer_name, tokenizer_name, SplitByNonAlphaTokenizer::getExternalName());
        }

        std::shared_ptr<const ITokenizer> base = factory.get(args[0]);
        if (base->getType() != ITokenizer::Type::SplitByNonAlpha && base->getType() != ITokenizer::Type::SplitByString)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Tokenizer '{}' supports only '{}' and '{}' as the base tokenizer, got: '{}'",
                tokenizer_name, SplitByNonAlphaTokenizer::getExternalName(), SplitByStringTokenizer::getExternalName(),
                base->getDescription());
        }

        std::optional<std::vector<String>> masks;
        std::optional<std::vector<String>> custom_masks;

        for (size_t i = 1; i < args.size(); ++i)
        {
            const auto * function = as_named_argument(args[i]);
            if (!function)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Tokenizer '{}' accepts only the base tokenizer as a positional argument, got: '{}'",
                    tokenizer_name, args[i]->formatForErrorMessage());
            }

            const auto * key = function->arguments->children[0]->as<ASTIdentifier>();
            const auto & value = function->arguments->children[1];
            const String key_name = key ? key->name() : "";
            std::optional<std::vector<String>> * target = nullptr;

            if (key_name == "masks")
            {
                target = &masks;
            }
            else if (key_name == "custom_masks")
            {
                target = &custom_masks;
            }
            else
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unknown argument of tokenizer '{}': '{}'. Expected 'masks' or 'custom_masks'",
                    tokenizer_name, function->arguments->children[0]->formatForErrorMessage());
            }

            if (target->has_value())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' of tokenizer '{}' is specified more than once", key_name, tokenizer_name);

            *target = get_strings(value, key_name);
        }

        auto token_masks = std::make_shared<const TokenMasks>(
            masks.value_or(TokenMasks::getBuiltinMaskNames()),
            custom_masks.value_or(std::vector<String>{}));

        return std::make_unique<RegexpMaskedTokenizer>(std::move(base), std::move(token_masks));
    };

    factory.registerTokenizer(RegexpMaskedTokenizer::getName(), ITokenizer::Type::RegexpMasked, regexp_masked_creator);

#if USE_JIEBA
    auto chinese_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        const auto * tokenizer_name = ChineseTokenizer::getExternalName();
        assertParamsCount(args.size(), 1, tokenizer_name);

        ChineseTokenizationGranularity granularity = ChineseTokenizationGranularity::Coarse;
        if (!args.empty())
        {
            auto granularity_str = castAs<String>(args[0], "granularity");
            if (granularity_str == "fine_grained")
                granularity = ChineseTokenizationGranularity::Fine;
            else if (granularity_str == "coarse_grained")
                granularity = ChineseTokenizationGranularity::Coarse;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Tokenizer '{}' supports only granularities 'coarse_grained' or 'fine_grained', got: '{}'",
                    tokenizer_name,
                    granularity_str);
        }

        return std::make_unique<ChineseTokenizer>(granularity);
    });

    factory.registerTokenizer(ChineseTokenizer::getName(), ITokenizer::Type::Chinese, chinese_creator);
#endif

#if USE_ICU
    auto icu_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        const auto * tokenizer_name = IcuTokenizer::getExternalName();
        assertParamsCount(args.size(), 1, tokenizer_name);

        /// The locale is mandatory; there is no default.
        if (args.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Tokenizer '{}' requires a mandatory locale argument, e.g. {}('en')",
                tokenizer_name, tokenizer_name);

        auto locale = castAs<String>(args[0], "locale");
        if (locale.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Incorrect parameter of tokenizer '{}': the locale must not be empty",
                tokenizer_name);

        return std::make_unique<IcuTokenizer>(locale);
    });

    factory.registerTokenizer(IcuTokenizer::getName(), ITokenizer::Type::Icu, icu_creator);
#endif

#if USE_MECAB
    auto japanese_creator = withFieldArguments([](const FieldVector & args) -> std::unique_ptr<ITokenizer>
    {
        assertParamsCount(args.size(), 0, JapaneseTokenizer::getExternalName());
        return std::make_unique<JapaneseTokenizer>();
    });

    factory.registerTokenizer(JapaneseTokenizer::getName(), ITokenizer::Type::Japanese, japanese_creator);
#endif
}

}
