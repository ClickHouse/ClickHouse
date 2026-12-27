#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <base/find_symbols.h>
#include <Common/Hex.h>
#include <Common/PODArray.h>
#include <Common/StringUtils.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

constexpr size_t min_base64_length = 11;
constexpr size_t min_hex_length = 16;

/// Base64 symbol of a byte, with both alphabets merged: `+` and `-` are 62, `/` and `_` are 63. -1 for other bytes.
constexpr std::array<Int8, 256> base64_symbols = []
{
    std::array<Int8, 256> table{};
    table.fill(-1);
    for (int i = 0; i < 26; ++i)
    {
        table['A' + i] = static_cast<Int8>(i);
        table['a' + i] = static_cast<Int8>(26 + i);
    }
    for (int i = 0; i < 10; ++i)
        table['0' + i] = static_cast<Int8>(52 + i);
    table['+'] = table['-'] = 62;
    table['/'] = table['_'] = 63;
    return table;
}();

/// Ends of the symbol classes: digits and letters for hex; uppercase, lowercase, digits and the two other symbols for base64.
constexpr std::array<size_t, 2> hex_classes = {10, 16};
constexpr std::array<size_t, 4> base64_classes = {26, 52, 62, 64};

/// G-test on the class shares, chi-squared on the symbols. Both tolerate a small per-symbol bias, as in base64 of JSON (JWT).
template <size_t alphabet_size, size_t num_classes>
bool isCloseToUniform(
    const std::array<UInt64, alphabet_size> & counts, const std::array<size_t, num_classes> & class_ends, double class_threshold)
{
    constexpr double k = static_cast<double>(alphabet_size);
    double n = 0;
    double sum_of_squares = 0;
    for (UInt64 count : counts)
    {
        n += static_cast<double>(count);
        sum_of_squares += static_cast<double>(count) * static_cast<double>(count);
    }

    double g = 0;
    size_t class_begin = 0;
    for (size_t class_end : class_ends)
    {
        double observed = 0;
        for (size_t i = class_begin; i < class_end; ++i)
            observed += static_cast<double>(counts[i]);
        if (observed > 0)
        {
            double expected = n * static_cast<double>(class_end - class_begin) / k;
            g += 2 * observed * std::log(observed / expected);
        }
        class_begin = class_end;
    }
    if (g > std::max(class_threshold, 0.15 * n))
        return false;

    double chi_squared = k * sum_of_squares / n - n;
    return chi_squared <= std::max(k - 1 + 4 * std::sqrt(2 * (k - 1)), 1.5 * n);
}

/// An access key or a token of a well-known format is a fixed prefix followed by symbols of one alphabet.
enum class TokenAlphabet : UInt8
{
    UppercaseAndDigits,
    Alphanumeric,
    WordAndDash, /// Alphanumeric, `_` and `-`.
};

struct TokenFormat
{
    std::string_view prefix;
    TokenAlphabet alphabet;
    /// Bounds on the number of symbols of the alphabet after the prefix, up to the first other symbol.
    size_t min_length;
    size_t max_length = std::numeric_limits<size_t>::max();
};

/// The lengths are not longer than the ones of the real tokens, and long enough to tell a token from a natural value.
/// The formats are sorted by the prefix: the ones to compare a value with are found by its first byte.
constexpr TokenFormat token_formats[] =
{
    /// Google.
    {"AIza", TokenAlphabet::WordAndDash, 35},
    /// AWS access key IDs, long-term and temporary. The exact length tells them from uppercase words,
    /// such as `ASIAPACIFIC2024SUMMERSALE`.
    {"AKIA", TokenAlphabet::UppercaseAndDigits, 16, 16},
    {"ASIA", TokenAlphabet::UppercaseAndDigits, 16, 16},
    /// Cloudflare.
    {"cfast_", TokenAlphabet::WordAndDash, 40},
    {"cfat_", TokenAlphabet::WordAndDash, 40},
    {"cfk_", TokenAlphabet::WordAndDash, 40},
    {"cfoat_", TokenAlphabet::WordAndDash, 40},
    {"cfut_", TokenAlphabet::WordAndDash, 40},
    /// GitHub.
    {"gho_", TokenAlphabet::WordAndDash, 36},
    {"ghp_", TokenAlphabet::WordAndDash, 36},
    {"ghr_", TokenAlphabet::WordAndDash, 36},
    {"ghs_", TokenAlphabet::WordAndDash, 36},
    {"ghu_", TokenAlphabet::WordAndDash, 36},
    {"github_pat_", TokenAlphabet::WordAndDash, 36},
    /// GitLab.
    {"glpat-", TokenAlphabet::WordAndDash, 20},
    /// Hugging Face.
    {"hf_", TokenAlphabet::Alphanumeric, 34},
    /// npm.
    {"npm_", TokenAlphabet::Alphanumeric, 36},
    /// PyPI. The prefix includes the constant start of the token.
    {"pypi-AgEIcHlwaS5vcmc", TokenAlphabet::WordAndDash, 50},
    /// Stripe, restricted keys.
    {"rk_live_", TokenAlphabet::Alphanumeric, 20},
    {"rk_test_", TokenAlphabet::Alphanumeric, 20},
    /// OpenAI, and the vendors with the same format of keys. The keys without a kind have no `-` after the prefix,
    /// which tells them from the values in Slovak, such as `sk-bratislava-apartments-for-rent-in-the-old-town`.
    {"sk-", TokenAlphabet::Alphanumeric, 32},
    {"sk-admin-", TokenAlphabet::WordAndDash, 40},
    /// Anthropic.
    {"sk-ant-", TokenAlphabet::WordAndDash, 40},
    /// OpenAI again.
    {"sk-proj-", TokenAlphabet::WordAndDash, 40},
    {"sk-svcacct-", TokenAlphabet::WordAndDash, 40},
    /// Stripe, secret keys.
    {"sk_live_", TokenAlphabet::Alphanumeric, 20},
    {"sk_test_", TokenAlphabet::Alphanumeric, 20},
    /// Slack.
    {"xoxb-", TokenAlphabet::WordAndDash, 20},
    {"xoxp-", TokenAlphabet::WordAndDash, 20},
};

static_assert(std::ranges::is_sorted(token_formats, {}, &TokenFormat::prefix));

constexpr size_t min_token_size = []
{
    size_t res = std::numeric_limits<size_t>::max();
    for (const auto & format : token_formats)
        res = std::min(res, format.prefix.size() + format.min_length);
    return res;
}();

/// The formats whose prefixes start with the byte. There are none for most bytes.
struct TokenFormatsRange
{
    UInt8 begin = 0;
    UInt8 end = 0;
};

constexpr std::array<TokenFormatsRange, 256> token_formats_by_first_byte = []
{
    std::array<TokenFormatsRange, 256> res{};
    for (size_t i = 0; i < std::size(token_formats); ++i)
    {
        auto & range = res[static_cast<UInt8>(token_formats[i].prefix.front())];
        if (range.end == 0)
            range.begin = static_cast<UInt8>(i);
        range.end = static_cast<UInt8>(i + 1);
    }
    return res;
}();

bool isTokenSymbol(char c, TokenAlphabet alphabet)
{
    switch (alphabet)
    {
        case TokenAlphabet::UppercaseAndDigits:
            return isUpperAlphaASCII(c) || isNumericASCII(c);
        case TokenAlphabet::Alphanumeric:
            return isAlphaNumericASCII(c);
        case TokenAlphabet::WordAndDash:
            return isWordCharASCII(c) || c == '-';
    }
}

/// What follows the token does not matter.
bool startsWithToken(std::string_view value)
{
    if (value.size() < min_token_size)
        return false;

    const auto range = token_formats_by_first_byte[static_cast<UInt8>(value.front())];
    for (size_t i = range.begin; i < range.end; ++i)
    {
        const auto & format = token_formats[i];
        if (!value.starts_with(format.prefix))
            continue;

        std::string_view body = value.substr(format.prefix.size());
        size_t length = 0;
        while (length < body.size() && isTokenSymbol(body[length], format.alphabet))
            ++length;
        if (length >= format.min_length && length <= format.max_length)
            return true;
    }
    return false;
}

/// The credential of a request signed with AWS Signature Version 4 is the access key ID and the scope,
/// as in `AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request`. It is `X-Amz-Credential` of a pre-signed URL.
/// The other S3-compatible services have their own formats of the access key IDs, so it is recognized by its end.
/// The credential of Google Cloud Storage has a service account instead of the key and ends with `goog4_request`.
/// The value is not decoded here, and the `/` before the end is usually percent-encoded.
bool isSignatureCredential(std::string_view value)
{
    static constexpr std::string_view terminators[] = {"aws4_request", "goog4_request"};
    for (std::string_view terminator : terminators)
    {
        if (!value.ends_with(terminator))
            continue;

        std::string_view scope = value.substr(0, value.size() - terminator.size());
        if (scope.ends_with('/') || scope.ends_with("%2F") || scope.ends_with("%2f"))
            return true;
    }
    return false;
}

/// The value has the alphabet and the histogram of a random token.
bool looksRandom(const char * begin, const char * end)
{
    const size_t size = end - begin;
    if (size < min_base64_length)
        return false;

    /// 3.84 and 7.81 are the 95% quantiles of the chi-squared distribution with 1 and 3 degrees of freedom.
    if (std::all_of(begin, end, isHexDigit))
    {
        if (size < min_hex_length)
            return false;
        std::array<UInt64, 16> counts{};
        for (const char * pos = begin; pos < end; ++pos)
            ++counts[unhex(*pos)];
        return isCloseToUniform(counts, hex_classes, 3.84);
    }

    for (size_t padding = 0; padding < 2 && end[-1] == '='; ++padding)
        --end;

    /// `.` splits the value into parts, as in JWT.
    std::array<UInt64, 64> counts{};
    size_t num_symbols = 0;
    size_t part_size = 0;
    for (const char * pos = begin; pos < end; ++pos)
    {
        if (*pos == '.')
        {
            if (part_size < min_base64_length)
                return false;
            part_size = 0;
            continue;
        }
        Int8 symbol = base64_symbols[static_cast<UInt8>(*pos)];
        if (symbol < 0)
            return false;
        ++counts[symbol];
        ++num_symbols;
        ++part_size;
    }
    if ((part_size > 0 && part_size < min_base64_length) || num_symbols < min_base64_length)
        return false;
    return isCloseToUniform(counts, base64_classes, 7.81);
}

/// The symbols of a random value: base64 in both alphabets, the `.` between its parts and the `=` of its padding.
/// The symbols of the tokens are among them.
bool isGarbageSymbol(char c)
{
    return base64_symbols[static_cast<UInt8>(c)] >= 0 || c == '.' || c == '=';
}

/// Percent-decodes the value while it has only the symbols of garbage. Returns whether it is so up to the end.
/// `out` moves to the end of the result, which is not longer than the value.
bool decodeWhileGarbageSymbols(const char * pos, const char * end, char *& out)
{
    while (pos < end)
    {
        char symbol = *pos;
        if (symbol == '%' && end - pos >= 3 && isHexDigit(pos[1]) && isHexDigit(pos[2]))
        {
            symbol = static_cast<char>(unhex2(pos + 1));
            pos += 3;
        }
        else
            ++pos;

        if (!isGarbageSymbol(symbol))
            return false;

        *out = symbol;
        ++out;
    }
    return true;
}

bool isGarbage(const char * begin, const char * end, PODArray<char> & decoded)
{
    const size_t size = end - begin;
    if (size < min_base64_length)
        return false;

    std::string_view value{begin, end};
    if (isSignatureCredential(value))
        return true;

    const char * pos = begin;
    while (pos < end && isGarbageSymbol(*pos))
        ++pos;

    if (pos == end)
        return startsWithToken(value) || looksRandom(begin, end);

    /// With another symbol, the value is not random, but a token can be before it. A text ends here at once.
    if (*pos != '%')
        return startsWithToken({begin, pos});

    /// Base64 and the delimiters inside the tokens are usually percent-encoded: `%2B`, `%2F`, `%3D`.
    /// A text with escape sequences ends at the first one that is not a symbol of garbage.
    decoded.resize(size);
    memcpy(decoded.data(), begin, pos - begin);
    char * decoded_end = decoded.data() + (pos - begin);
    bool is_whole = decodeWhileGarbageSymbols(pos, end, decoded_end);
    return startsWithToken({decoded.data(), decoded_end}) || (is_whole && looksRandom(decoded.data(), decoded_end));
}

/// Parameters are separated by `&` and `#`. A `?` before the `=` (as in `#/route?a=b`) starts a new section.
char * removeGarbageParameters(const char * pos, const char * end, char * out, PODArray<char> & decoded)
{
    auto copy = [&out](const char * from, const char * to)
    {
        memcpy(out, from, to - from);
        out += to - from;
    };

    const char * query_begin = find_first_symbols<'?', '#'>(pos, end);
    if (query_begin == end)
    {
        copy(pos, end);
        return out;
    }

    copy(pos, query_begin + 1);
    pos = query_begin + 1;

    bool first_in_section = true;
    while (true)
    {
        const char * name_end = find_first_symbols<'=', '&', '#', '?'>(pos, end);
        if (name_end != end && *name_end == '?')
        {
            if (!first_in_section)
            {
                *out = '&';
                ++out;
            }
            copy(pos, name_end + 1);
            first_in_section = true;
            pos = name_end + 1;
            continue;
        }

        const char * value_end = find_first_symbols<'&', '#'>(name_end, end);
        if (name_end == end || *name_end != '=' || !isGarbage(name_end + 1, value_end, decoded))
        {
            if (!first_in_section)
            {
                *out = '&';
                ++out;
            }
            copy(pos, value_end);
            first_in_section = false;
        }

        if (value_end == end)
            break;
        if (*value_end == '#')
        {
            *out = '#';
            ++out;
            first_in_section = true;
        }
        pos = value_end + 1;
    }
    return out;
}

struct RemoveGarbageParametersFromURLImpl
{
    /// The rules are heuristics: the formats of the tokens and the thresholds of the statistical tests are refined
    /// from release to release, so the result for the same URL changes.
    static constexpr auto stability = FunctionStability::DependsOnVersion;

    static void vector(
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        /// The result is never longer than the input.
        res_data.resize(data.size());
        res_offsets.resize(input_rows_count);

        /// A buffer for the percent-decoded values.
        PODArray<char> decoded;

        size_t prev_offset = 0;
        size_t res_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const char * src = reinterpret_cast<const char *>(data.data() + prev_offset);
            const char * src_end = reinterpret_cast<const char *>(data.data() + offsets[i]);
            char * dst = reinterpret_cast<char *>(res_data.data() + res_offset);

            res_offset += removeGarbageParameters(src, src_end, dst, decoded) - dst;
            res_offsets[i] = res_offset;
            prev_offset = offsets[i];
        }

        res_data.resize(res_offset);
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column of type FixedString is not supported by URL functions");
    }
};

struct NameRemoveGarbageParametersFromURL
{
    static constexpr auto name = "removeGarbageParametersFromURL";
};

using FunctionRemoveGarbageParametersFromURL = FunctionStringToString<RemoveGarbageParametersFromURLImpl, NameRemoveGarbageParametersFromURL>;

}

REGISTER_FUNCTION(RemoveGarbageParametersFromURL)
{
    FunctionDocumentation::Description description = R"(
Removes URL parameters whose values look like random tokens, such as session IDs, signatures, hashes and JWTs, or start with an access key or a token of a well-known format.

A value looks like a random token when both hold:
- It is hex of at least 16 digits, or base64 of at least 11 characters without padding. A value of hex digits only is checked as hex. Base64 can use the standard or the URL-safe alphabet, with up to two `=` of padding. It can be split by `.` into parts of at least 11 characters each, as in JWT, and the last part can be empty.
- Its symbol histogram is close to uniform. Letters, digits and other symbols occur in the proportions of a random string, and no symbol repeats much more often than in one.

A value is also removed, whatever its histogram, when it starts with an access key or a token of one of the formats below: the prefix, then enough characters of the alphabet of the token. What follows the token does not matter.

| Vendor               | Prefixes                                               |
|----------------------|--------------------------------------------------------|
| AWS (access key IDs) | `AKIA`, `ASIA`                                         |
| OpenAI               | `sk-`, `sk-proj-`, `sk-svcacct-`, `sk-admin-`          |
| Anthropic            | `sk-ant-`                                              |
| GitHub               | `ghp_`, `gho_`, `ghu_`, `ghs_`, `ghr_`, `github_pat_`  |
| Cloudflare           | `cfk_`, `cfut_`, `cfat_`, `cfoat_`, `cfast_`           |
| Google               | `AIza`                                                 |
| GitLab               | `glpat-`                                               |
| Slack                | `xoxb-`, `xoxp-`                                       |
| Stripe               | `sk_live_`, `sk_test_`, `rk_live_`, `rk_test_`         |
| Hugging Face         | `hf_`                                                  |
| npm                  | `npm_`                                                 |
| PyPI                 | `pypi-AgEIcHlwaS5vcmc`                                 |

The credential of a signed request is removed as well: a value that ends with `/aws4_request` or `/goog4_request`, as `X-Amz-Credential` and `X-Goog-Credential` of pre-signed URLs do. It is the access key ID or the service account, followed by the scope of the signature.

Values are percent-decoded for the check, so `%2B`, `%2F` and `%3D` are base64 symbols. A `+` is not taken for a space.

A removed parameter goes together with one `&` next to it. The `?` and `#` delimiters stay, as with `cutURLParameter`.

Parameters without `=` are kept.

Short values that mix letters and digits, such as `BlackFriday2024` or `Mozilla%2F537`, can look random and be removed.

The rules are a heuristic and are expected to change in new releases, so the function can return another result for the same URL after an upgrade. For this reason, the function is not allowed in the partition key, the sorting key and the data skipping indices of `MergeTree` tables, unless the setting `allow_unstable_functions_in_keys` is enabled.
    )";
    FunctionDocumentation::Syntax syntax = "removeGarbageParametersFromURL(url)";
    FunctionDocumentation::Arguments arguments = {
        {"url", "URL.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the URL without the parameters whose values look random.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT removeGarbageParametersFromURL('https://example.com/?sid=d41d8cd98f00b204e9800998ecf8427e&lang=en&ts=1458904227333') AS url;
        )",
        R"(
┌─url───────────────────────────────────────────┐
│ https://example.com/?lang=en&ts=1458904227333 │
└───────────────────────────────────────────────┘
        )"
    },
    {
        "Pre-signed URL",
        R"(
SELECT removeGarbageParametersFromURL('https://bucket.s3.example.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404') AS url;
        )",
        R"(
┌─url──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ https://bucket.s3.example.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::URL;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionRemoveGarbageParametersFromURL>(documentation);
}

}
