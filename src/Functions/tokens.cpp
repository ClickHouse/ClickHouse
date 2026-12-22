#include "config.h"

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/memcpySmall.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/TokenizerFactory.h>
#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
}

namespace
{

constexpr size_t arg_value = 0;
constexpr size_t arg_tokenizer = 1;

enum class TokensMode : uint8_t
{
    Plain,
    LikePattern
};

struct PlainTokensTraits
{
    static constexpr String name = "tokens";
    static constexpr TokensMode mode = TokensMode::Plain;
};

struct LikePatternTokensTraits
{
    static constexpr String name = "tokensForLikePattern";
    static constexpr TokensMode mode = TokensMode::LikePattern;
};

std::unique_ptr<ITokenizer> createTokenizer(const ColumnsWithTypeAndName & arguments, std::string_view function_name)
{
    if (arguments.size() > arg_tokenizer && arguments[arg_tokenizer].column && arguments[arg_tokenizer].column->onlyNull())
    {
        /// A literal `NULL` short-circuits execution. For a typed null, `Array(String)` cannot be made nullable.
        if (arguments[arg_tokenizer].type->onlyNull())
            return TokenizerFactory::instance().get(SplitByNonAlphaTokenizer::getExternalName());

        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tokenizer argument of function {} cannot be NULL", function_name);
    }

    const auto tokenizer_str = arguments.size() < 2 || !arguments[arg_tokenizer].column
        ? SplitByNonAlphaTokenizer::getExternalName()
        : arguments[arg_tokenizer].column->getDataAt(0);

    if (arguments.size() <= 2)
        return TokenizerFactory::instance().get(tokenizer_str);

    FieldVector params;
    for (size_t i = 2; i < arguments.size(); ++i)
    {
        const auto & col = arguments[i].column;
        if (!col)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid argument of function {}", function_name);

        WhichDataType which_type(arguments[i].type);
        if (which_type.isUInt())
        {
            /// Also matches `Bool` (physically `UInt8`), so `true`/`false` work too.
            params.push_back(col->getUInt(0));
        }
        else if (which_type.isString())
        {
            params.push_back(String(col->getDataAt(0)));
        }
        else
        {
            const ColumnArray * col_separators = checkAndGetColumn<ColumnArray>(col.get());
            const ColumnArray * col_separators_const = checkAndGetColumnConstData<ColumnArray>(col.get());

            if (!col_separators && !col_separators_const)
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Argument {} of function {} should be Array(String), got: {}",
                    i + 1 /*1-based*/,
                    function_name,
                    col->getFamilyName());

            if (col_separators_const)
                col_separators = col_separators_const;

            params.push_back((*col_separators)[0]);
        }
    }

    return TokenizerFactory::instance().get(tokenizer_str, params);
}

/// Appends a token for which the chars of the result have to grow first.
NO_INLINE void appendTokenAfterGrowing(ColumnString::Chars & chars, ColumnString::Offsets & offsets, const char * token_start, size_t token_len)
{
    const size_t new_size = chars.size() + token_len;
    chars.resize(new_size);
    memcpy(chars.data() + new_size - token_len, token_start, token_len);
    offsets.push_back(new_size);
}

template <typename TokensTraits>
class ExecutableFunctionTokens final : public IExecutableFunction
{
public:
    static constexpr auto name = TokensTraits::name;

    explicit ExecutableFunctionTokens(std::shared_ptr<const ITokenizer> tokenizer_)
        : tokenizer(std::move(tokenizer_))
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_input = arguments[arg_value].column;
        auto col_result = ColumnString::create();
        auto col_offsets = ColumnArray::ColumnOffsets::create();

        if (input_rows_count == 0)
            return ColumnArray::create(std::move(col_result), std::move(col_offsets));

        /// Stateful tokenizers cannot be shared across threads; use a per-execution clone.
        if (tokenizer->isStateful())
        {
            auto stateful_tokenizer = tokenizer->clone();
            executeWithTokenizer(*stateful_tokenizer, std::move(col_input), *col_offsets, input_rows_count, *col_result);
        }
        else
        {
            executeWithTokenizer(*tokenizer, std::move(col_input), *col_offsets, input_rows_count, *col_result);
        }

        return ColumnArray::create(std::move(col_result), std::move(col_offsets));
    }

private:
    void executeWithTokenizer(
        const ITokenizer & tokenizer_,
        ColumnPtr col_input,
        ColumnArray::ColumnOffsets & col_offsets,
        size_t input_rows_count,
        ColumnString & col_result) const
    {
        if (const auto * column_string = checkAndGetColumn<ColumnString>(col_input.get()))
            executeImpl(tokenizer_, *column_string, col_offsets, input_rows_count, col_result);
        else if (const auto * column_fixed_string = checkAndGetColumn<ColumnFixedString>(col_input.get()))
            executeImpl(tokenizer_, *column_fixed_string, col_offsets, input_rows_count, col_result);
    }

    template <typename StringColumnType>
    void executeImpl(
        const ITokenizer & tokenizer_,
        const StringColumnType & column_input,
        ColumnArray::ColumnOffsets & column_offsets_input,
        size_t input_rows_count,
        ColumnString & column_result) const
    {
        auto & offsets_data = column_offsets_input.getData();
        offsets_data.resize(input_rows_count);

        auto & result_chars = column_result.getChars();
        auto & result_offsets = column_result.getOffsets();

        /// Tokens that are disjoint substrings of the rows fit into the input chars; n-grams may need more.
        if constexpr (TokensTraits::mode == TokensMode::Plain && std::is_same_v<StringColumnType, ColumnString>)
            result_chars.reserve_exact(column_input.getChars().size());

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            std::string_view input = column_input.getDataAt(i);

            if constexpr (TokensTraits::mode == TokensMode::LikePattern)
            {
                size_t cur = 0;
                const char * data = input.data();
                size_t length = input.size();
                String token_buffer;
                std::string_view token;

                while (cur < length && tokenizer_.nextInStringLikeView(data, length, cur, token_buffer, token))
                {
                    if (token.size() <= 16 && token.data() != token_buffer.data())
                    {
                        /// The token is a slice of the input column, which has 15 bytes of right padding.
                        const size_t new_size = result_chars.size() + token.size();
                        result_chars.resize(new_size);
                        memcpySmallAllowReadWriteOverflow15(result_chars.data() + new_size - token.size(), token.data(), token.size());
                        result_offsets.push_back(new_size);
                    }
                    else
                        column_result.insertData(token.data(), token.size());
                }
            }
            else
            {
                forEachToken(tokenizer_, input.data(), input.size(), [&](const char * token_start, size_t token_len) ALWAYS_INLINE
                {
                    /// The chars of the result end at its last offset (`offsets[-1]` is 0 before the first token).
                    const size_t new_size = result_offsets.back() + token_len;
                    if (token_len <= 16) [[likely]]
                    {
                        /// Plain tokens are slices of the input column, which has 15 bytes of right padding.
                        result_chars.resize(new_size);
                        if (token_len)
                            memcpySmallAllowReadWriteOverflow15(result_chars.data() + new_size - token_len, token_start, token_len);
                        result_offsets.push_back(new_size);
                    }
                    else if (new_size > result_chars.capacity()) [[unlikely]]
                        appendTokenAfterGrowing(result_chars, result_offsets, token_start, token_len);
                    else
                    {
                        result_chars.resize_assume_reserved(new_size);
                        memcpy(result_chars.data() + new_size - token_len, token_start, token_len);
                        result_offsets.push_back(new_size);
                    }
                    return false;
                });
            }

            offsets_data[i] = result_offsets.size();
        }
    }

    std::shared_ptr<const ITokenizer> tokenizer;
};

template <typename TokensTraits>
class FunctionBaseTokens final : public IFunctionBase
{
public:
    static constexpr auto name = TokensTraits::name;

    FunctionBaseTokens(std::shared_ptr<const ITokenizer> tokenizer_, DataTypes argument_types_, DataTypePtr result_type_)
        : tokenizer(std::move(tokenizer_))
        , argument_types(std::move(argument_types_))
        , result_type(std::move(result_type_))
    {
    }

    String getName() const override { return name; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return result_type; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_unique<ExecutableFunctionTokens<TokensTraits>>(tokenizer);
    }

private:
    std::shared_ptr<const ITokenizer> tokenizer;
    DataTypes argument_types;
    DataTypePtr result_type;
};

template <typename TokensTraits>
class FunctionTokensOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = TokensTraits::name;

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 0; }
    bool isVariadic() const override { return true; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2, 3, 4}; }

    static FunctionOverloadResolverPtr create(ContextPtr)
    {
        return std::make_unique<FunctionTokensOverloadResolver>();
    }

    /// `tokens(value [, tokenizer [, ...]])` — splits `value` into a list of
    /// tokens using the named tokenizer. The optional arguments depend on the
    /// chosen tokenizer (n-gram length, separator array, sparse-gram bounds).
    /// The DSL doesn't model the per-tokenizer arity, so the signature is
    /// permissive — the runtime enforces the exact requirements via
    /// `validateFunctionArguments` and `createTokenizer`.
    String getSignatureString() const override
    {
        return "(StringOrFixedString, ...) -> Array(String)";
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptors mandatory_args{
            {"value", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isStringOrFixedString), nullptr, "String or FixedString"}};

        FunctionArgumentDescriptors optional_args;

        if (arguments.size() > 1)
        {
            optional_args.emplace_back("tokenizer", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String");
            validateFunctionArguments(name, {arguments[arg_value], arguments[arg_tokenizer]}, mandatory_args, optional_args);

            if (arguments.size() == 3)
            {
                const std::string tokenizer{arguments[arg_tokenizer].column->getDataAt(0)};

                if (tokenizer == NgramsTokenizer::getExternalName())
                    optional_args.emplace_back("ngrams", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt8), &isConstArgumentColumn, "const UInt8");
                else if (tokenizer == SplitByStringTokenizer::getExternalName())
                    optional_args.emplace_back("separators", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), &isConstArgumentColumn, "const Array");
                else if (tokenizer == SplitByRegexpTokenizer::getExternalName())
                    optional_args.emplace_back("regexp", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String");
#if USE_JIEBA
                else if (tokenizer == ChineseTokenizer::getExternalName())
                    optional_args.emplace_back(
                        "granularity", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "String");
#endif
#if USE_ICU
                else if (tokenizer == IcuTokenizer::getExternalName())
                    optional_args.emplace_back("locale", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String");
#endif
            }
            else if (arguments.size() == 4 || arguments.size() == 5)
            {
                const auto tokenizer = arguments[arg_tokenizer].column->getDataAt(0);

                if (arguments.size() == 4 && tokenizer == SplitByRegexpTokenizer::getExternalName())
                {
                    optional_args.emplace_back("regexp", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String");
                    optional_args.emplace_back("match_tokens", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt), &isConstArgumentColumn, "const Bool");
                }
                else if (tokenizer == SparseGramsTokenizer::getExternalName())
                {
                    optional_args.emplace_back("min_length", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt8), &isConstArgumentColumn, "const UInt8");
                    optional_args.emplace_back("max_length", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt8), &isConstArgumentColumn, "const UInt8");
                    if (arguments.size() == 5)
                        optional_args.emplace_back("min_cutoff_length", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt8), &isConstArgumentColumn, "const UInt8");
                }
            }
        }

        validateFunctionArguments(name, arguments, mandatory_args, optional_args);
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        auto tokenizer = createTokenizer(arguments, getName());

        if constexpr (TokensTraits::mode == TokensMode::LikePattern)
        {
            if (!tokenizer->supportsStringLike())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Tokenizer '{}' does not support LIKE pattern tokenization",
                    tokenizer->getTokenizerExternalName());
        }

        DataTypes argument_types{std::from_range_t{}, arguments | std::views::transform([](auto & elem) { return elem.type; })};
        return std::make_shared<FunctionBaseTokens<TokensTraits>>(std::move(tokenizer), std::move(argument_types), return_type);
    }
};

}

REGISTER_FUNCTION(Tokens)
{
    FunctionDocumentation::Description description = R"(
Splits a string into tokens using the given tokenizer.

Available tokenizers:
- `splitByNonAlpha` splits strings along non-alphanumeric ASCII characters (also see function [splitByNonAlpha](/reference/functions/regular-functions/splitting-merging-functions#splitByNonAlpha)).
- `splitByString(S)` splits strings along certain user-defined separator strings `S` (also see function [splitByString](/reference/functions/regular-functions/splitting-merging-functions#splitByString)). The separators can be specified using an optional parameter, for example, `tokens(value, 'splitByString', [', ', '; ', '\n', '\\'])`. Note that each string can consist of multiple characters (`', '` in the example). The default separator list, if not specified explicitly, is a single whitespace `[' ']`.
- `splitByRegexp(regexp[, match_tokens])` splits strings according to a user-defined regular expression `regexp`. The regular expression is mandatory, for example, `tokens(value, 'splitByRegexp', '[^\p{L}\p{N}#+]+')`. With the optional `match_tokens` argument left at its default (`false`; `0`/`1` are also accepted), `regexp` is a separator (also see function [splitByRegexp](/reference/functions/regular-functions/splitting-merging-functions#splitByRegexp)). With `match_tokens = true`, `regexp` is matched directly instead: each match contributes at most one token - its first capture group, or the whole match if `regexp` has no capture group - and everything outside the matches is discarded, for example `tokens('tag:hello tag:world', 'splitByRegexp', 'tag:(\w+)', true)` returns `['hello', 'world']`.
- `regexpMasked(base[, masks = [...]][, custom_masks = [...]])` splits strings like the mandatory base tokenizer `base` (`splitByNonAlpha` or `splitByString` with single-byte ASCII separators), but keeps every match of a mask - a regular expression for a value such as an IP address, a UUID, a timestamp, a number, a path or a URL - as one token. The whole definition is passed as one string, for example `tokens(value, 'regexpMasked(splitByNonAlpha, masks = [\'ip\'], custom_masks = [\'sess_[0-9a-f]+\'])')`. See the [text index](/reference/engines/table-engines/mergetree-family/textindexes#tokenizer-regexp-masked) documentation for the built-in masks and the matching rules.
- `asciiCJK` splits strings into tokens using Unicode word boundary rules (similar to UAX #29). ASCII alphanumeric characters and underscores form tokens with connectors (`:` for letters, `.` and `'` for same-type characters). Non-ASCII Unicode characters become single-character tokens.
- `chinese` segments Chinese text into words using a dictionary and a hidden Markov model (the algorithm follows [jieba](https://github.com/fxsjy/jieba); the embedded dictionary and model data are derived from [cppjieba](https://github.com/yanyiwu/cppjieba)). Unlike `asciiCJK`, which treats every non-ASCII character as a single-character token, `chinese` groups consecutive Chinese characters into words, which yields more meaningful tokens and higher search quality for Chinese text. An optional `granularity` argument is either `coarse_grained` (the default) or `fine_grained`; the latter additionally enumerates overlapping sub-words, improving recall at the cost of a larger index.
- `icu(locale)` splits strings into word tokens using the ICU library's Unicode word segmentation (UAX #29). For scripts without whitespace between words (for example Chinese, Japanese, and Thai) ICU applies dictionary-based segmentation, so such text is split into meaningful words. `locale` is the ICU locale passed to the segmenter (segmentation is mainly script- and dictionary-driven; the locale selects ICU's locale-specific tailoring); it is mandatory and passed as a separate argument, for example `tokens(value, 'icu', 'ja')`.
- `japanese` splits Japanese text into words using the MeCab morphological analyzer. Requires a dictionary configured in the server configuration (see the [text index](/reference/engines/table-engines/mergetree-family/textindexes) documentation).
- `ngrams(N)` splits strings into equally large `N`-grams (also see function [ngrams](/reference/functions/regular-functions/splitting-merging-functions#ngrams)). The ngram length can be specified using an optional integer parameter between 1 and 8, for example, `tokens(value, 'ngrams', 3)`. The default ngram size, if not specified explicitly, is 3.
- `sparseGrams(min_length, max_length, min_cutoff_length)` splits strings into variable-length n-grams of at least `min_length` and at most `max_length` (inclusive) characters (also see function [sparseGrams](/reference/functions/regular-functions/string-functions#sparseGrams)). Unless specified explicitly, `min_length` and `max_length` default to 3 and 100. If parameter `min_cutoff_length` is provided, only n-grams with length greater or equal than `min_cutoff_length` are returned. Compared to `ngrams(N)`, the `sparseGrams` tokenizer produces variable-length N-grams, allowing for a more flexible representation of the original text. For example, `tokens(value, 'sparseGrams', 3, 5, 4)` internally generates 3-, 4-, 5-grams from the input string but only the 4- and 5-grams are returned.
- `array` performs no tokenization, i.e. every row value is a token (also see function [array](/reference/functions/regular-functions/array-functions#array)). For compatibility with other systems, `keyword` is available as an alias of `array`.

In case of the `splitByString` tokenizer, if the tokens do not form a [prefix code](https://en.wikipedia.org/wiki/Prefix_code), you likely want that the matching prefers longer separators first.
To do so, pass the separators in order of descending length.
For example, with separators = `['%21', '%']` string `%21abc` would be tokenized as `['abc']`, whereas separators = `['%', '%21']` would tokenize to `['21ac']` (which is likely not what you wanted).
)";
    FunctionDocumentation::Syntax syntax = R"(
tokens(value) -- 'splitByNonAlpha' tokenizer
tokens(value, 'splitByNonAlpha')
tokens(value, 'splitByString'[, separators])
tokens(value, 'splitByRegexp', regexp[, match_tokens])
tokens(value, 'regexpMasked(base[, masks = [...]][, custom_masks = [...]])')
tokens(value, 'asciiCJK')
tokens(value, 'chinese'[, granularity])
tokens(value, 'icu', locale)
tokens(value, 'japanese')
tokens(value, 'ngrams'[, n])
tokens(value, 'sparseGrams'[, min_length, max_length[, min_cutoff_length]])
tokens(value, 'array')
)";
    FunctionDocumentation::Arguments arguments = {
        {"value", "The input string.", {"String", "FixedString"}},
        {"tokenizer", "The tokenizer to use. Valid arguments are `splitByNonAlpha`, `splitByString`, `splitByRegexp`, `regexpMasked`, `asciiCJK`, `chinese`, `icu`, `japanese`, `ngrams`, `sparseGrams`, and `array`. Optional, if not set explicitly, defaults to `splitByNonAlpha`.", {"const String"}},
        {"locale", "Only relevant if argument `tokenizer` is `icu`: The mandatory locale, for example `'ja'`.", {"const String"}},
        {"n", "Only relevant if argument `tokenizer` is `ngrams`: An optional parameter which defines the length of the ngrams. If not set explicitly, defaults to `3`.", {"const UInt8"}},
        {"separators", "Only relevant if argument `tokenizer` is `split`: An optional parameter which defines the separator strings. If not set explicitly, defaults to `[' ']`.", {"const Array(String)"}},
        {"regexp", "Only relevant if argument `tokenizer` is `splitByRegexp`: A mandatory parameter which defines the regular expression.", {"const String"}},
        {"match_tokens", "Only relevant if argument `tokenizer` is `splitByRegexp`: An optional parameter. If `false` (default), `regexp` is a separator (splits like function `splitByRegexp`). If `true`, `regexp` is matched directly and each match contributes its first capture group (or the whole match, if `regexp` has none) as a token.", {"const Bool"}},
        {"min_length", "Only relevant if argument `tokenizer` is `sparseGrams`: An optional parameter which defines the minimum gram length, defaults to 3.", {"const UInt8"}},
        {"max_length", "Only relevant if argument `tokenizer` is `sparseGrams`: An optional parameter which defines the maximum gram length, defaults to 100.", {"const UInt8"}},
        {"min_cutoff_length", "Only relevant if argument `tokenizer` is `sparseGrams`: An optional parameter which defines the minimum cutoff length.", {"const UInt8"}},
        {"granularity", "Only relevant if argument `tokenizer` is `chinese`: An optional parameter, either `coarse_grained` (default) or `fine_grained`, controlling the segmentation granularity.", {"const String"}},
    };

    /// tokensForLikePattern rejects tokenizers without LIKE-pattern support (`splitByRegexp`, `japanese`,
    /// `chinese`, `icu` - see `supportsStringLike()`), so its tokenizer list, and the argument entries
    /// only relevant to those tokenizers, are dropped too.
    FunctionDocumentation::Arguments arguments_like = arguments;
    arguments_like[arg_tokenizer] = {"tokenizer", "The tokenizer to use. Valid arguments are `splitByNonAlpha`, `splitByString`, `asciiCJK`, `ngrams`, `sparseGrams`, and `array`. Optional, if not set explicitly, defaults to `splitByNonAlpha`.", {"const String"}};
    std::erase_if(arguments_like, [](const auto & argument)
    {
        return argument.name == "regexp" || argument.name == "match_tokens"
            || argument.name == "locale" || argument.name == "granularity";
    });

    FunctionDocumentation::ReturnedValue returned_value = {"Returns the resulting array of tokens from input string.", {"Array"}};
    FunctionDocumentation::Examples examples = {
    {
        "Default tokenizer",
        R"(SELECT tokens('test1,;\\\\ test2,;\\\\ test3,;\\\\   test4') AS tokens;)",
        R"(
['test1','test2','test3','test4']
        )"
    },
    {
        "Ngram tokenizer",
        "SELECT tokens('abc def', 'ngrams', 3) AS tokens;",
        R"(
['abc','bc ','c d',' de','def']
        )"
    },
    {
        "splitByRegexp tokenizer with match_tokens",
        R"(SELECT tokens('tag:hello tag:world', 'splitByRegexp', 'tag:(\w+)', true) AS tokens;)",
        R"(
['hello','world']
        )"
    },
    {
        "regexpMasked tokenizer",
        "SELECT tokens('took 1.5GB from 10.0.0.1:9000', 'regexpMasked(splitByNonAlpha)') AS tokens;",
        R"(
['took','1.5GB','from','10.0.0.1','9000']
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 11};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::StringSplitting;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTokensOverloadResolver<PlainTokensTraits>>(documentation);

    {
        FunctionDocumentation::Description description_like = R"(
Splits a LIKE pattern string into tokens using the specified tokenizer.

Unlike the `tokens` function, this function is aware of LIKE pattern semantics
(such as leading and trailing wildcard characters) and applies tokenizer-specific
rules to extract meaningful tokens for pattern matching.

It supports the same argument sets as the `tokens` function, with some
exceptions: the `chinese` and `icu` tokenizers are not supported here.
Tokenization of LIKE patterns is only meaningful for tokenizers that
explicitly opt into LIKE semantics (`supportsStringLike()`). Calling
`tokensForLikePattern` with an unsupported tokenizer throws `BAD_ARGUMENTS`;
use plain `tokens` instead.

Additional arguments after `tokenizer` are interpreted according to the
selected tokenizer (for example, `n` for `ngrams`, `separators` for
`splitByString`, and `min_length` / `max_length` [/ `min_cutoff_length`]
for `sparseGrams`).

This function is primarily intended for debugging and testing purposes,
and is used internally to analyze tokenization behavior for LIKE patterns.
)";
        FunctionDocumentation::Syntax syntax_like = "tokensForLikePattern(value[, tokenizer[, tokenizer_specific_arguments...]])";
        FunctionDocumentation::Examples examples_like = {
            {
                "Default tokenizer",
                R"(SELECT tokensForLikePattern('%test1,test2,test3%') AS tokens;)",
                R"(
                    ['test2']
                    )"
            }
        };
        FunctionDocumentation::IntroducedIn introduced_in_like = {26, 3};
        FunctionDocumentation documentation_like = {description_like, syntax_like, arguments_like, {}, returned_value, examples_like, introduced_in_like, category};

        factory.registerFunction<FunctionTokensOverloadResolver<LikePatternTokensTraits>>(documentation_like);
    }
}
}
