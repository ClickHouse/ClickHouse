#include <Interpreters/BloomFilter.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/TokenizerFactory.h>
#include <Interpreters/JIT/CompileRegexp.h>
#include <Interpreters/TokenMasks.h>

#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/re2.h>

#include <gtest/gtest.h>

#include "config.h"

#include <random>
#include <string>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

using TokenSpan = RegexpMaskedTokenizer::TokenSpan;

std::unique_ptr<ITokenizer> makeTokenizer(std::string_view definition)
{
    return TokenizerFactory::instance().get(definition);
}

const RegexpMaskedTokenizer & asMasked(const ITokenizer & tokenizer)
{
    return assert_cast<const RegexpMaskedTokenizer &>(tokenizer);
}

/// The spans of `input`; the input is copied into a buffer without padding.
std::vector<TokenSpan> getSpans(const RegexpMaskedTokenizer & tokenizer, std::string_view input)
{
    std::vector<char> buffer(input.begin(), input.end());
    std::vector<TokenSpan> spans;
    tokenizer.forEachSpan(buffer.data(), buffer.size(), [&](const TokenSpan & span)
    {
        spans.push_back(span);
        return false;
    });
    return spans;
}

/// Tokens of `input`, masked tokens written as `<token>`.
std::vector<String> getMarkedTokens(const RegexpMaskedTokenizer & tokenizer, std::string_view input)
{
    std::vector<String> result;
    for (const auto & span : getSpans(tokenizer, input))
    {
        String token(input.substr(span.offset, span.length));
        result.push_back(span.masked ? "<" + token + ">" : token);
    }
    return result;
}

/// Tokens of `input` with `forEachToken` on padded data, as the index build does.
std::vector<String> getTokens(const ITokenizer & tokenizer, std::string_view input)
{
    PaddedPODArray<char> buffer(input.data(), input.data() + input.size());
    std::vector<String> result;
    forEachToken(tokenizer, buffer.data(), buffer.size(), [&](const char * token, size_t length)
    {
        result.emplace_back(token, length);
        return false;
    });
    return result;
}

/// The `[begin, end)` ranges of the tokens of `input`.
std::vector<std::pair<size_t, size_t>> getTokenRanges(const ITokenizer & tokenizer, std::string_view input)
{
    PaddedPODArray<char> buffer(input.data(), input.data() + input.size());
    std::vector<std::pair<size_t, size_t>> result;
    forEachToken(tokenizer, buffer.data(), buffer.size(), [&](const char * token, size_t length)
    {
        const size_t begin = token - buffer.data();
        result.emplace_back(begin, begin + length);
        return false;
    });
    return result;
}

/// The spans of `input` from `TokenMasks::matchAt` at every base-token start, without `TokenMasks::mayMatchAt`.
std::vector<TokenSpan> getSpansWithMatchAtEveryStart(const RegexpMaskedTokenizer & tokenizer, std::string_view input)
{
    const auto & masks = tokenizer.getMasks();
    TokenMasks::Regexps regexps(masks);
    TokenMasks::ScanState scan_state(regexps, input.data(), input.size());
    std::vector<TokenSpan> spans;
    size_t previous_end = 0;
    for (const auto & [begin, end] : getTokenRanges(tokenizer.getBase(), input))
    {
        if (begin < previous_end)
            continue;

        const size_t match_length = masks.matchAt(begin, scan_state);
        const size_t token_end = match_length ? begin + match_length : end;
        spans.push_back({begin, token_end - begin, match_length != 0});
        previous_end = token_end;
    }
    return spans;
}

std::vector<String> getTokensWithNextInString(const ITokenizer & tokenizer, std::string_view input)
{
    std::vector<String> result;
    size_t pos = 0;
    size_t token_start = 0;
    size_t token_length = 0;
    while (pos < input.size() && tokenizer.nextInString(input.data(), input.size(), pos, token_start, token_length))
        result.emplace_back(input.substr(token_start, token_length));
    return result;
}

/// True if `[from, to)` is a sequence of whole separators of the base tokenizer.
bool consistsOfSeparators(const ITokenizer & base, std::string_view input, size_t from, size_t to)
{
    if (base.getType() == ITokenizer::Type::SplitByNonAlpha)
    {
        for (size_t i = from; i < to; ++i)
        {
            if (!SplitByNonAlphaTokenizer::separator_chars.contains(input[i]))
                return false;
        }
        return true;
    }

    /// The separators of the base tokenizer of `regexpMasked` are single bytes.
    const auto & split_by_string = assert_cast<const SplitByStringTokenizer &>(base);
    EXPECT_TRUE(split_by_string.allSeparatorsSingleByte());
    for (size_t i = from; i < to; ++i)
    {
        if (!split_by_string.getSeparatorFirstBytes().contains(input[i]))
            return false;
    }
    return true;
}

/// The longest match of `re` at the start of `text` that ends at a base-token end, by brute force: the longest match is
/// found first, then every shorter prefix of it that ends at a base-token end is tried as a whole match.
size_t longestToBaseTokenEnd(const re2::RE2 & re, bool needs_digit, std::string_view text, const ByteSetLookup & separators)
{
    std::string_view match;
    if (!re.Match(text, 0, text.size(), re2::RE2::ANCHOR_START, &match, 1))
        return 0;

    for (size_t end = match.size(); end > 0; --end)
    {
        if (!separators.contains(text[end - 1]) && (end == text.size() || separators.contains(text[end]))
            && re.Match(text, 0, end, re2::RE2::ANCHOR_BOTH, nullptr, 0)
            && (!needs_digit || std::ranges::any_of(text.substr(0, end), [](char c) { return isNumericASCII(c); })))
            return end;
    }
    return 0;
}

#if USE_EMBEDDED_COMPILER
RegexpJIT::CharSet toCharSet(const ByteSetLookup & bytes)
{
    RegexpJIT::CharSet result;
    for (size_t byte = 0; byte < 256; ++byte)
    {
        if (bytes.contains(static_cast<char>(byte)))
            result.add(static_cast<uint8_t>(byte));
    }
    return result;
}
#endif

String randomString(std::mt19937 & rng, size_t max_length)
{
    static const std::vector<std::string_view> pieces = {
        "a", "b", "f", "x", "Z", "e", "t", "0", "1", "9", "7", ".", ":", "::", "/", "\\", "-", "+", "_", "%", " ", ",", ", ",
        "=", "[", "]", "jan", "Nov", "DEC ", "0x", "http", "://", "2026-11-05", "T10:15", "10:15:30", "+01:00", "Z", "10.0.0.1",
        "deadbeef", "sess_", "5FECEB66FFC86F38D952",
        "\xD0\x96", "\xE5\x8F\xAB", "\xF0\x9F\x98\x89", "\x80", "\xFF", "\xC3", std::string_view("\0", 1), "aa", "ab"};

    std::uniform_int_distribution<size_t> length_distribution(0, max_length);
    std::uniform_int_distribution<size_t> piece_distribution(0, pieces.size() - 1);

    String result;
    const size_t num_pieces = length_distribution(rng);
    for (size_t i = 0; i < num_pieces; ++i)
        result += pieces[piece_distribution(rng)];
    return result;
}

const std::vector<String> & corpus()
{
    static const std::vector<String> strings = {
        "",
        "took 1.5GB from 10.0.0.1:9000",
        "user=alice session=sess_9f2c1a7b3d4e5f60 took 1.5GB",
        "Connection to 10.0.0.1:9000 timed out after 30000 ms",
        "user=alice took 1.5GB at 2026-11-05 10:15:30.123+00:00",
        "DB::StorageSharedMergeTree::applyMetadataUpdate",
        "thread-0 c-mint-zn-32-server-9tgljnw-0",
        "Request URI: /?endpoint=x&compress=false",
        "read /var/lib/clickhouse/store/abc.bin, 0x7f3a, deadbeef, 97a133f8-4d41-4e4f-b869-db7c48b6da4c",
        "GET http://host:8123/?q=1 HTTP/1.1",
        "delta -5 and +3.2e5 and 45%",
        "at fe80::1:2 and ::1",
        "127.0.0.1 - - [04/Nov/2026:10:15:30 +0000] \"GET /index.html HTTP/1.1\" 200 512",
        "Nov  5 10:15:30 host sshd[123]: Accepted",
        R"(C:\Users\x\file.txt and read/write TCP/IP 10/20 11/15/2026)",
        "2026-11-05T10:15:30+01:00 2026-11-05 10:15-0530x 2026-11-05T10:15:30,5z 2026-11-05T10:15+01:0 2026-11-05T10:15Z1",
        "dec 25 23:59:59 Feb  1 00:00:00x Mon 25 23:59:59 JUN 31 10:15:30 ma 25 23:59:59",
        "Mozilla/5.0 a/b/c x/y/ ./a/b a//b/c a/b\\c",
        "\xD0\x9F\xD1\x80\xD0\xB8 10.0.0.1x 50%x \xE5\x8F\xAB",
    };
    return strings;
}

const std::vector<String> & tokenizerDefinitions()
{
    static const std::vector<String> definitions = {
        "regexpMasked(splitByNonAlpha)",
        "regexpMasked(splitByNonAlpha, masks = [])",
        "regexpMasked(splitByNonAlpha, masks = ['ip', 'number'])",
        "regexpMasked(splitByNonAlpha, custom_masks = ['sess_[0-9a-f]{16}', 'x+:+'])",
        R"(regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['[a-z]+\\.[a-z]+', '\\d+\\s+\\d+']))",
        "regexpMasked(splitByString)",
        "regexpMasked(splitByString([' ', ',']))",
        "regexpMasked(splitByString([',', ' ', ':']), custom_masks = ['a,', 'x::'])",
        "regexpMasked(splitByString(['a', 'b']), masks = [], custom_masks = ['za', 'f.'])",
        /// Separators inside the matches of the built-in masks.
        "regexpMasked(splitByString(['a', '0', '.', '/']))",
        /// Custom masks whose matches may end inside a run of separators.
        R"(regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['x+[:.]*x?', 'a\\.*b?']))",
        "regexpMasked(splitByString([',', ' ']), custom_masks = ['a[, ]*b?'])",
    };
    return definitions;
}

}

TEST(RegexpMaskedTokenizer, BuiltinMasks)
{
    auto tokenizer = makeTokenizer("regexpMasked(splitByNonAlpha)");
    const auto & masked = asMasked(*tokenizer);

    auto check = [&](std::string_view input, std::vector<String> expected)
    {
        EXPECT_EQ(getMarkedTokens(masked, input), expected) << "input: " << input;
    };

    check("took 1.5GB from 10.0.0.1:9000", {"took", "<1.5GB>", "from", "<10.0.0.1>", "<9000>"});
    check("user=alice session=sess_9f2c1a7b3d4e5f60 took 1.5GB", {"user", "alice", "session", "sess", "<9f2c1a7b3d4e5f60>", "took", "<1.5GB>"});

    /// timestamp
    check("at 2026-11-05 10:15:30.123+00:00 ok", {"at", "<2026-11-05 10:15:30.123+00:00>", "ok"});
    check("2026-11-05T10:15:30Z", {"<2026-11-05T10:15:30Z>"});
    check("2026-11-05", {"<2026-11-05>"});
    check("[04/Nov/2026:10:15:30 +0000]", {"<04/Nov/2026:10:15:30 +0000>"});
    check("Nov 15 10:15:30 host", {"<Nov 15 10:15:30>", "host"});
    check("Nov  5 10:15:30", {"<Nov  5 10:15:30>"});
    check("Nov 15 host", {"Nov", "<15>", "host"});

    /// ip
    check("10.0.0.1:9000", {"<10.0.0.1>", "<9000>"});
    check("at fe80::1:2 and", {"at", "<fe80::1:2>", "and"});
    check("1:2:3:4:5:6:7:8", {"<1:2:3:4:5:6:7:8>"});
    check("DB::Add", {"DB", "Add"});
    check("::1", {"<1>"});
    check("::ffff:10.0.0.1", {"ffff", "<10.0.0.1>"});

    /// uuid
    check("id 97a133f8-4d41-4e4f-b869-db7c48b6da4c.", {"id", "<97a133f8-4d41-4e4f-b869-db7c48b6da4c>"});

    /// hex
    check("0x7f3a,", {"<0x7f3a>"});
    check("deadbeef", {"deadbeef"});
    check("deadbeef1", {"<deadbeef1>"});

    /// number
    check("x=-5", {"x", "<5>"});
    check("kill -9", {"kill", "<9>"});
    /// `%` is a separator of `splitByNonAlpha`, and a match does not end with a separator.
    check("delta +3.2e5 and 45%", {"delta", "<3.2e5>", "and", "<45>"});
    check("1.5ms", {"<1.5ms>"});

    /// path
    check("/var/lib/clickhouse/x.bin", {"<var/lib/clickhouse/x.bin>"});
    check("/var/log", {"var", "log"});
    check("read/write TCP/IP", {"read", "write", "TCP", "IP"});
    check("10/20", {"<10>", "<20>"});
    check("11/15/2026", {"<11/15/2026>"});
    check("C:\\Users\\x", {"<C:\\Users\\x>"});

    /// url
    check("GET http://host:8123/?q=1 HTTP/1.1", {"GET", "<http://host:8123/?q=1>", "HTTP", "<1.1>"});

    /// No mask.
    check("DB::StorageSharedMergeTree::applyMetadataUpdate", {"DB", "StorageSharedMergeTree", "applyMetadataUpdate"});
    check("Request URI: /?endpoint=x&compress=false", {"Request", "URI", "endpoint", "x", "compress", "false"});
}

TEST(RegexpMaskedTokenizer, Rules)
{
    auto check = [&](std::string_view definition, std::string_view input, std::vector<String> expected)
    {
        auto tokenizer = makeTokenizer(definition);
        EXPECT_EQ(getMarkedTokens(asMasked(*tokenizer), input), expected) << definition << " on " << input;
    };

    /// The longest match wins: `timestamp` over `number`, `uuid` over `hex`.
    check("regexpMasked(splitByNonAlpha)", "2026-11-05", {"<2026-11-05>"});
    check("regexpMasked(splitByNonAlpha, masks = ['number'])", "2026-11-05", {"<2026>", "<11>", "<05>"});

    /// A match must end where a base token ends. Otherwise the longest shorter match that does wins, possibly of another
    /// mask, and without one the base token is emitted.
    check("regexpMasked(splitByNonAlpha, masks = ['ip'])", "10.0.0.1x", {"10", "0", "0", "1x"});
    check("regexpMasked(splitByNonAlpha)", "10.0.0.1x", {"<10.0>", "<0.1x>"});
    check("regexpMasked(splitByNonAlpha)", "deadbeef1x", {"deadbeef1x"});

    /// A match does not end with a separator, wherever it is: the separators after a value stay separators.
    check("regexpMasked(splitByNonAlpha)", "50%x 50% 50%", {"<50>", "x", "<50>", "<50>"});
    check("regexpMasked(splitByNonAlpha)", "/var/log/x.", {"<var/log/x>"});
    check("regexpMasked(splitByString([' ']))", "50%x 50%", {"50%x", "50%"});

    /// Separators are matched case-sensitively, unlike masks.
    check("regexpMasked(splitByString(['b']), masks = [], custom_masks = ['ab?'])", "abc", {"<a>", "c"});
    check("regexpMasked(splitByString(['b']), masks = [], custom_masks = ['ab?'])", "aBc", {"aBc"});

    /// Masks are tried only at base-token starts, not inside a base token or at a separator.
    check("regexpMasked(splitByNonAlpha)", "xyz123 -5", {"xyz123", "<5>"});
    check("regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['-\\\\d'])", "a -5", {"a", "5"});

    /// Separators of `splitByString`.
    check("regexpMasked(splitByString([',', ' ']))", "a, 10.0.0.1, b", {"a", "<10.0.0.1>", "b"});
    /// A match that would end inside or at the end of a run of separators is not taken, a shorter one is.
    check("regexpMasked(splitByString([',', ' ']), masks = [], custom_masks = ['foo,'])", "foo, bar, baz", {"foo", "bar", "baz"});
    check("regexpMasked(splitByString([',', ' ']), masks = [], custom_masks = ['foo,? ?b?'])", "foo, bar", {"<foo>", "bar"});
    check("regexpMasked(splitByString(['-']), masks = [], custom_masks = ['ab-+(?:cd)?'])", "ab---cd", {"<ab---cd>"});
    check("regexpMasked(splitByString(['-']), masks = [], custom_masks = ['ab-+(?:cd)?'])", "ab---x", {"ab", "x"});
    check("regexpMasked(splitByString(['-']), masks = [], custom_masks = ['ab-+'])", "ab---cd", {"ab", "cd"});

    /// Custom masks are case-insensitive.
    check("regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['sess_[0-9a-f]{4}'])", "SESS_9F2C ok", {"<SESS_9F2C>", "ok"});
}

TEST(RegexpMaskedTokenizer, Properties)
{
    std::mt19937 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic test data
    std::vector<String> inputs = corpus();
    for (size_t i = 0; i < 3000; ++i)
        inputs.push_back(randomString(rng, 30));

    for (const auto & definition : tokenizerDefinitions())
    {
        auto tokenizer = makeTokenizer(definition);
        const auto & masked = asMasked(*tokenizer);
        const auto & base = masked.getBase();
        const auto & masks = masked.getMasks();
        const bool no_masks = masks.getBuiltinNames().empty() && masks.getCustomPatterns().empty();

        for (const auto & input : inputs)
        {
            SCOPED_TRACE(definition + " on '" + input + "'");
            const auto spans = getSpans(masked, input);

            std::vector<String> tokens;
            for (const auto & span : spans)
                tokens.emplace_back(input.substr(span.offset, span.length));

            /// The ways to get the tokens agree.
            EXPECT_EQ(getTokens(masked, input), tokens);
            EXPECT_EQ(getTokensWithNextInString(masked, input), tokens);
            VectorWithMemoryTracking<String> string_tokens;
            tokenizer->stringToTokens(input.data(), input.size(), string_tokens);
            EXPECT_EQ(std::vector<String>(string_tokens.begin(), string_tokens.end()), tokens);

            /// Without masks, the tokens are the base tokens.
            if (no_masks)
                EXPECT_EQ(tokens, getTokens(base, input));

            /// Spans are ordered, non-empty, do not begin or end with a separator and are separated by whole separators.
            size_t previous_end = 0;
            for (size_t i = 0; i < spans.size(); ++i)
            {
                const auto & span = spans[i];
                ASSERT_GT(span.length, 0u);
                ASSERT_LE(span.offset + span.length, input.size());
                ASSERT_GE(span.offset, previous_end);
                if (i > 0)
                    EXPECT_GT(span.offset, previous_end) << "adjacent tokens";
                EXPECT_FALSE(consistsOfSeparators(base, input, span.offset, span.offset + 1)) << "token " << i << " begins with a separator";
                EXPECT_FALSE(consistsOfSeparators(base, input, span.offset + span.length - 1, span.offset + span.length))
                    << "token " << i << " ends with a separator";
                EXPECT_TRUE(consistsOfSeparators(base, input, previous_end, span.offset)) << "gap before token " << i;
                previous_end = span.offset + span.length;
            }
            EXPECT_TRUE(consistsOfSeparators(base, input, previous_end, input.size())) << "trailing gap";

            /// A token consists of whole base tokens, and a token without a mask match is a base token.
            size_t span_index = 0;
            for (const auto & [begin, end] : getTokenRanges(base, input))
            {
                while (span_index < spans.size() && spans[span_index].offset + spans[span_index].length <= begin)
                    ++span_index;
                if (span_index == spans.size() || spans[span_index].offset >= end)
                    continue;

                const auto & span = spans[span_index];
                EXPECT_GE(begin, span.offset) << "base token at " << begin;
                EXPECT_LE(end, span.offset + span.length) << "base token at " << begin;
                if (!span.masked)
                    EXPECT_TRUE(begin == span.offset && end == span.offset + span.length) << "base token at " << begin;
            }

            /// Cutting at a token boundary does not change the tokens.
            for (const auto & span : spans)
            {
                for (size_t cut : {span.offset, span.offset + span.length})
                {
                    std::vector<TokenSpan> pieces = getSpans(masked, std::string_view(input).substr(0, cut));
                    for (auto right : getSpans(masked, std::string_view(input).substr(cut)))
                    {
                        right.offset += cut;
                        pieces.push_back(right);
                    }

                    ASSERT_EQ(pieces.size(), spans.size()) << "cut at " << cut;
                    for (size_t i = 0; i < spans.size(); ++i)
                    {
                        EXPECT_EQ(pieces[i].offset, spans[i].offset) << "cut at " << cut;
                        EXPECT_EQ(pieces[i].length, spans[i].length) << "cut at " << cut;
                        EXPECT_EQ(pieces[i].masked, spans[i].masked) << "cut at " << cut;
                    }
                }
            }
        }
    }
}

/// The scan skips the starts at which `TokenMasks::mayMatchAt` rules out every mask, which it computes for a chunk at
/// once, except at long base tokens: the spans are those of trying the masks at every base-token start.
TEST(RegexpMaskedTokenizer, MayMatchAtIsExact)
{
    std::mt19937 rng(5); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic test data
    std::vector<String> inputs = corpus();
    for (size_t i = 0; i < 1000; ++i)
        inputs.push_back(randomString(rng, 150));

    for (const auto & definition : tokenizerDefinitions())
    {
        auto tokenizer = makeTokenizer(definition);
        const auto & masked = asMasked(*tokenizer);
        for (const auto & input : inputs)
        {
            const auto spans = getSpans(masked, input);
            const auto expected = getSpansWithMatchAtEveryStart(masked, input);
            ASSERT_EQ(spans.size(), expected.size()) << definition << " on '" << input << "'";
            for (size_t i = 0; i < spans.size(); ++i)
            {
                EXPECT_EQ(spans[i].offset, expected[i].offset) << definition << " on '" << input << "'";
                EXPECT_EQ(spans[i].length, expected[i].length) << definition << " on '" << input << "'";
                EXPECT_EQ(spans[i].masked, expected[i].masked) << definition << " on '" << input << "'";
            }
        }
    }
}

TEST(RegexpMaskedTokenizer, CaseInsensitive)
{
    std::mt19937 rng(7); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic test data
    std::vector<String> inputs = corpus();
    for (size_t i = 0; i < 3000; ++i)
        inputs.push_back(randomString(rng, 30));

    auto to_case = [](String s, bool upper)
    {
        for (auto & c : s)
            c = upper ? toUpperASCII(c) : toLowerASCII(c);
        return s;
    };

    for (std::string_view definition : {"regexpMasked(splitByNonAlpha)", "regexpMasked(splitByString([' ', ',', ':']), custom_masks = ['sess_[0-9a-f]+'])"})
    {
        auto tokenizer = makeTokenizer(definition);
        for (const auto & input : inputs)
        {
            const auto tokens = getTokens(*tokenizer, input);
            for (bool upper : {false, true})
            {
                std::vector<String> expected;
                for (const auto & token : tokens)
                    expected.push_back(to_case(token, upper));
                EXPECT_EQ(getTokens(*tokenizer, to_case(input, upper)), expected) << definition << " on '" << input << "'";
            }
        }
    }
}

TEST(RegexpMaskedTokenizer, EdgeCases)
{
    auto tokenizer = makeTokenizer("regexpMasked(splitByNonAlpha)");
    const auto & masked = asMasked(*tokenizer);

    EXPECT_TRUE(getSpans(masked, "").empty());
    EXPECT_TRUE(getSpans(masked, " ,;: ").empty());

    /// Invalid UTF-8 is not a separator of `splitByNonAlpha`.
    EXPECT_EQ(getMarkedTokens(masked, "\xFF\xFE 10.0.0.1 \x80"), (std::vector<String>{"\xFF\xFE", "<10.0.0.1>", "\x80"}));

    const String long_word(1 << 20, 'a');
    EXPECT_EQ(getTokens(masked, long_word), std::vector<String>{long_word});

    const String long_url = "see http://" + long_word + " ok";
    EXPECT_EQ(getMarkedTokens(masked, long_url), (std::vector<String>{"see", "<http://" + long_word + ">", "ok"}));

    const String long_number(1 << 20, '7');
    EXPECT_EQ(getMarkedTokens(masked, long_number), std::vector<String>{"<" + long_number + ">"});
}

TEST(RegexpMaskedTokenizer, Validation)
{
    auto expect_rejected = [](std::string_view definition)
    {
        try
        {
            makeTokenizer(definition);
            ADD_FAILURE() << "accepted: " << definition;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS) << definition << ": " << e.message();
        }
    };

    expect_rejected("regexpMasked(splitByNonAlpha, masks = ['foo'])");
    expect_rejected("regexpMasked(splitByNonAlpha, masks = 'ip')");
    expect_rejected("regexpMasked(splitByNonAlpha, masks = [1])");
    expect_rejected("regexpMasked(splitByNonAlpha, masks = ['ip'], masks = ['uuid'])");
    expect_rejected("regexpMasked");
    expect_rejected("regexpMasked()");
    expect_rejected("regexpMasked(masks = ['ip'])");
    expect_rejected("regexpMasked(splitByNonAlpha, foo = ['ip'])");
    expect_rejected("regexpMasked(splitByNonAlpha, splitByNonAlpha)");
    expect_rejected("regexpMasked(splitByNonAlpha, masks = ['ip'], splitByNonAlpha)");
    expect_rejected("regexpMasked(ngrams)");
    expect_rejected("regexpMasked(splitByRegexp('a'))");
    expect_rejected("regexpMasked(regexpMasked(splitByNonAlpha))");
    expect_rejected("regexpMasked(splitByString([', ']))");
    expect_rejected("regexpMasked(splitByString([' ', '::']))");
    expect_rejected("regexpMasked(splitByString(['\xE2\x80\x94']))");
    expect_rejected("regexpMasked(splitByString([' ', '\xFF']))");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['('])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = [''])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['a*'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['a|'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['^abc'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['abc$'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['\\\\Aabc'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['abc\\\\z'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['\\\\babc'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['a\\\\Bb'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['(?m)a^b'])");
    expect_rejected("regexpMasked(splitByNonAlpha, custom_masks = ['" + String(TokenMasks::MAX_CUSTOM_MASK_SIZE + 1, 'a') + "'])");

    String many = "regexpMasked(splitByNonAlpha, custom_masks = [";
    for (size_t i = 0; i <= TokenMasks::MAX_CUSTOM_MASKS; ++i)
        many += fmt::format("{}'m{}'", i == 0 ? "" : ", ", i);
    expect_rejected(many + "])");

    /// The limits themselves are accepted.
    EXPECT_NO_THROW(makeTokenizer("regexpMasked(splitByNonAlpha, custom_masks = ['" + String(TokenMasks::MAX_CUSTOM_MASK_SIZE, 'a') + "'])"));
}

TEST(RegexpMaskedTokenizer, Description)
{
    const String defaults = "regexpMasked(splitByNonAlpha, masks = ['timestamp', 'ip', 'uuid', 'hex', 'number', 'path', 'url'])";

    for (std::string_view definition : {
             "regexpMasked(splitByNonAlpha)",
             "regexpMasked('splitByNonAlpha')",
             "regexpMasked(splitByNonAlpha, custom_masks = [])",
             "regexpMasked(splitByNonAlpha, masks = ['url', 'path', 'number', 'hex', 'uuid', 'ip', 'timestamp', 'ip'])",
             "regexpMasked(splitByNonAlpha, masks = ['timestamp', 'ip', 'uuid', 'hex', 'number', 'path', 'url'])"})
        EXPECT_EQ(makeTokenizer(definition)->getDescription(), defaults) << definition;

    EXPECT_EQ(
        makeTokenizer("regexpMasked(splitByNonAlpha, custom_masks = ['b+', 'a+', 'b+'], masks = [])")->getDescription(),
        makeTokenizer("regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['a+', 'b+'])")->getDescription());

    EXPECT_EQ(
        makeTokenizer("regexpMasked(splitByString, masks = [])")->getDescription(),
        "regexpMasked(splitByString([' ']), masks = [])");

    for (const auto & definition : tokenizerDefinitions())
    {
        const auto description = makeTokenizer(definition)->getDescription();
        EXPECT_EQ(makeTokenizer(description)->getDescription(), description) << definition;
    }

    const auto description = makeTokenizer(R"(regexpMasked(splitByNonAlpha, custom_masks = ['it\'s\\d+']))")->getDescription();
    EXPECT_EQ(description, "regexpMasked(splitByNonAlpha, masks = ['timestamp', 'ip', 'uuid', 'hex', 'number', 'path', 'url'], custom_masks = ['it\\'s\\\\d+'])");
    EXPECT_EQ(makeTokenizer(description)->getDescription(), description);
}

TEST(RegexpMaskedTokenizer, FirstBytes)
{
    auto first_bytes = [](std::string_view pattern, bool latin1 = false)
    {
        re2::RE2::Options options;
        options.set_case_sensitive(false);
        options.set_encoding(latin1 ? re2::RE2::Options::EncodingLatin1 : re2::RE2::Options::EncodingUTF8);
        re2::RE2 re(pattern, options);
        EXPECT_TRUE(re.ok()) << pattern;

        String result;
        auto set = TokenMasks::getFirstBytes(re);
        for (size_t byte = 0; byte < 256; ++byte)
        {
            if (set.contains(static_cast<char>(byte)))
                result += static_cast<char>(byte);
        }
        return result;
    };

    EXPECT_EQ(first_bytes("0x[0-9a-f]+"), "0");
    EXPECT_EQ(first_bytes("ab|cd", true), "ACac");
    EXPECT_EQ(first_bytes("1?2*(?:3|4)", true), "1234");
    EXPECT_EQ(first_bytes("\\d{0,2}x", true), "0123456789Xx");
    /// `k` folds with the Kelvin sign U+212A, `s` with U+017F, in UTF-8 mode.
    EXPECT_EQ(first_bytes("k"), "Kk\xE2");
    EXPECT_EQ(first_bytes("s"), "Ss\xC5");
    EXPECT_EQ(first_bytes("\xD0\x96"), "\xD0");
}

/// Each built-in mask gives exactly the longest match of its documented regular expressions that ends at a base-token
/// end, at every position, from any scan state reached by scanning from the left, for several sets of separators: the
/// prechecks, the split and rewritten patterns, the checks of the matches and the skipped starts are exact.
TEST(RegexpMaskedTokenizer, BuiltinMasksMatchTheirRegexps)
{
    re2::RE2::Options options;
    options.set_encoding(re2::RE2::Options::EncodingLatin1);
    options.set_case_sensitive(false);
    options.set_longest_match(true);

    struct DocumentedPattern
    {
        std::string_view mask;
        std::string_view pattern;
        bool needs_digit = false;
    };

    /// As in the documentation of the `regexpMasked` tokenizer.
    const std::vector<DocumentedPattern> documented_patterns = {
        {"timestamp", R"(\d{4}-\d{2}-\d{2}(?:[t ]\d{2}:\d{2}(?::\d{2})?(?:[.,]\d+)?(?:z|[+-]\d{2}(?::?\d{2})?)?)?)"},
        {"timestamp", R"(\d{2}/[a-z]{3}/\d{4}:\d{2}:\d{2}:\d{2} [+-]\d{4})"},
        {"timestamp", R"((?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec) [ \d]\d \d{2}:\d{2}:\d{2})"},
        {"ip", R"(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})"},
        {"ip", R"((?:[0-9a-f]{1,4}:){7}[0-9a-f]{1,4}|(?:[0-9a-f]{1,4}:){1,6}:(?:[0-9a-f]{1,4}:){0,5}[0-9a-f]{1,4})", true},
        {"uuid", R"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"},
        {"hex", R"(0x[0-9a-f]+)"},
        {"hex", R"([0-9a-f]{8,})", true},
        {"number", R"(\d+(?:\.\d+)?(?:e[-+]?\d+)?[a-z]*)"},
        {"path", R"([a-z0-9._\-~%+@]+(?:[/\\][a-z0-9._\-~%+@]+){2,})"},
        {"path", R"([a-z]:\\[a-z0-9._\-~%+@/\\]+)"},
        {"url", R"([a-z][a-z0-9+.\-]*://[^\s]+)"},
    };

    std::vector<std::pair<DocumentedPattern, std::unique_ptr<re2::RE2>>> patterns;
    for (const auto & documented : documented_patterns)
    {
        patterns.emplace_back(documented, std::make_unique<re2::RE2>(documented.pattern, options));
        ASSERT_TRUE(patterns.back().second->ok()) << documented.pattern;
    }

    const std::vector<std::pair<String, ByteSetLookup>> separator_sets = {
        {"splitByNonAlpha", SplitByNonAlphaTokenizer::separator_chars},
        {"' ,'", ByteSetLookup::fromPredicate([](char c) { return c == ' ' || c == ','; })},
        /// Inside the matches of the masks.
        {"'a0.:/'", ByteSetLookup::fromPredicate([](char c) { return c == 'a' || c == '0' || c == '.' || c == ':' || c == '/'; })},
        {"none", ByteSetLookup{}},
    };

    std::mt19937 rng(1); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic test data
    std::vector<String> inputs = corpus();
    for (size_t i = 0; i < 3000; ++i)
        inputs.push_back(randomString(rng, 40));
    /// Longer than a chunk of the prechecks.
    for (size_t i = 0; i < 300; ++i)
        inputs.push_back(randomString(rng, 150));

    for (const auto & [separators_name, separators] : separator_sets)
    {
        for (const auto & mask : TokenMasks::getBuiltinMaskNames())
        {
            TokenMasks masks({mask}, {}, separators);
            TokenMasks::Regexps regexps(masks);
            for (const auto & input : inputs)
            {
                TokenMasks::ScanState scan_state(regexps, input.data(), input.size());
                for (size_t pos = 0; pos < input.size(); ++pos)
                {
                    const std::string_view text = std::string_view(input).substr(pos);
                    size_t expected = 0;
                    for (const auto & [documented, re] : patterns)
                    {
                        if (documented.mask == mask)
                            expected = std::max(expected, longestToBaseTokenEnd(*re, documented.needs_digit, text, separators));
                    }

                    EXPECT_EQ(masks.matchAt(pos, scan_state), expected)
                        << mask << " with separators " << separators_name << " at " << pos << " of '" << input << "'";
                }
            }
        }
    }
}

/// Each custom mask gives exactly the longest match of RE2 that ends at a base-token end, at every position, from any scan
/// state reached by scanning from the left, on any bytes: the run skips and the derived prechecks are exact.
TEST(RegexpMaskedTokenizer, CustomMasksMatchTheirRegexps)
{
    const std::vector<String> patterns = {
        /// A leading run followed by a byte outside it.
        "[a-z.]+/x", "[a-z]+\\.[a-z]+", R"(\d+\s+\d+)", "[.]+x", "[0-9a-f]{3,}-", "\\w{2,}=\\d", "[^ ]+/",
        /// A leading run followed by a nullable rest, or by a rest that can begin with the run.
        "x+[:.]*x?", "[0-9]+[a-z]*", "_+", "[a-z.]+[.]x", "k+", ".+x",
        /// A character, then a run.
        "a[, ]*b?", "[a-z][a-z0-9+.]*://[a-z]+", "s[a-z]*=", "\xC5\xBF[a-z]+",
        /// No leading run.
        "ab-+(?:cd)?", "sess_[0-9a-f]{4}", "(?:a)?(?:ab)?b",
    };

    const std::vector<std::pair<String, ByteSetLookup>> separator_sets = {
        {"splitByNonAlpha", SplitByNonAlphaTokenizer::separator_chars},
        {"' ,'", ByteSetLookup::fromPredicate([](char c) { return c == ' ' || c == ','; })},
        {"'a0.:-'", ByteSetLookup::fromPredicate([](char c) { return c == 'a' || c == '0' || c == '.' || c == ':' || c == '-'; })},
        {"none", ByteSetLookup{}},
    };

    re2::RE2::Options options;
    options.set_case_sensitive(false);
    options.set_longest_match(true);

    std::mt19937 rng(3); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic test data
    std::vector<String> inputs = corpus();
    for (size_t i = 0; i < 2000; ++i)
        inputs.push_back(randomString(rng, 30));

    /// Case folding of `k` and `s` reaches the Kelvin sign and the long s in UTF-8 mode.
    for (const auto & input : {"\xE2\x84\xAA\xE2\x84\xAAk x", "\xC5\xBF\x65ss=1 s\xC5\xBF=2", "a.\xC5\xBF/x b\xE2\x84\xAA.c/x", "\xC5\xBF" "ab.c"})
        inputs.emplace_back(input);

    for (const auto & [separators_name, separators] : separator_sets)
    {
        for (const auto & pattern : patterns)
        {
            re2::RE2 re(pattern, options);
            ASSERT_TRUE(re.ok()) << pattern;

            TokenMasks masks({}, {pattern}, separators);
            TokenMasks::Regexps regexps(masks);
            for (const auto & input : inputs)
            {
                TokenMasks::ScanState scan_state(regexps, input.data(), input.size());
                for (size_t pos = 0; pos < input.size(); ++pos)
                {
                    const std::string_view text = std::string_view(input).substr(pos);
                    EXPECT_EQ(masks.matchAt(pos, scan_state), longestToBaseTokenEnd(re, false, text, separators))
                        << "'" << pattern << "' with separators " << separators_name << " at " << pos << " of '" << input << "'";
                }
            }
        }
    }
}

#if USE_EMBEDDED_COMPILER
/// The JIT-compiled token matcher gives exactly the longest match of RE2 that ends at a base-token end, in Latin-1 and in
/// UTF-8 mode, on any bytes, including invalid UTF-8.
TEST(RegexpMaskedTokenizer, JITTokenMatcherMatchesRE2)
{
    std::vector<String> patterns = {
        "0x[0-9a-f]+", "req-\\d+", "[a-z]+\\.[a-z]+", "x+[:.]*x?", "a\\.*b?", "a[, ]*b?", "ab?", "foo,? ?b?", "ab-+(?:cd)?",
        R"(id=\d+(?:\.\d+)?)", "[0-9a-f]{8}-[0-9a-f]{4}", R"(\d{1,3}\.\d{1,3})", "[0-9]+[a-z]*", "_+", "[.]+x", "a,?,?",
        /// The first match is not the longest one.
        "(?:a)?(?:ab)?b", "(?:ab)?(?:a)?b?", "x(?:yz)?(?:y)?",
        /// Case folding of `k` and `s` reaches non-ASCII code points in UTF-8 mode.
        "sess_[0-9a-f]{4}", "k+",
        /// Not in the subset.
        "[a-z]+[0-9]+[a-z]+", ".+", "[^ ]+x", "(?:ab)+", "(?:ab){2}", "(?:ab|a)b", "[0-9.]*[0-9]+",
    };
    for (const auto & spec : TokenMasks::getBuiltinPatternSpecs())
        patterns.emplace_back(spec.pattern);

    const std::vector<std::pair<String, ByteSetLookup>> separator_sets = {
        {"splitByNonAlpha", SplitByNonAlphaTokenizer::separator_chars},
        {"' ,'", ByteSetLookup::fromPredicate([](char c) { return c == ' ' || c == ','; })},
        {"'a0.:-'", ByteSetLookup::fromPredicate([](char c) { return c == 'a' || c == '0' || c == '.' || c == ':' || c == '-'; })},
        {"none", ByteSetLookup{}},
    };

    std::mt19937 rng(3); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic test data
    std::vector<String> inputs = corpus();
    for (size_t i = 0; i < 2000; ++i)
        inputs.push_back(randomString(rng, 30));

    size_t compiled = 0;
    for (bool latin1 : {false, true})
    {
        re2::RE2::Options options;
        options.set_encoding(latin1 ? re2::RE2::Options::EncodingLatin1 : re2::RE2::Options::EncodingUTF8);
        options.set_case_sensitive(false);
        options.set_longest_match(true);

        for (const auto & [separators_name, separators] : separator_sets)
        {
            const RegexpJIT::CharSet jit_separators = toCharSet(separators);
            for (const auto & pattern : patterns)
            {
                auto matcher = getRegexpJITTokenMatcher(pattern, /*case_insensitive=*/ true, latin1, jit_separators);
                if (!matcher)
                    continue;
                ++compiled;

                re2::RE2 re(pattern, options);
                ASSERT_TRUE(re.ok()) << pattern;

                for (const auto & input : inputs)
                {
                    for (size_t pos = 0; pos < input.size(); ++pos)
                    {
                        const std::string_view text = std::string_view(input).substr(pos);
                        const auto * begin = reinterpret_cast<const uint8_t *>(text.data());
                        EXPECT_EQ(callJITFunction(matcher.func, begin, begin + text.size()), longestToBaseTokenEnd(re, false, text, separators))
                            << "'" << pattern << "' latin1 = " << latin1 << " with separators " << separators_name << " at " << pos << " of '"
                            << input << "'";
                    }
                }
            }
        }
    }

    /// Without this the test would also pass if the JIT accepted nothing.
    EXPECT_GT(compiled, 150u);

    const RegexpJIT::CharSet non_alpha = toCharSet(SplitByNonAlphaTokenizer::separator_chars);
    EXPECT_TRUE(getRegexpJITTokenMatcher("x(?:yz)?(?:y)?", true, false, non_alpha));
    EXPECT_FALSE(getRegexpJITTokenMatcher("(?:ab|a)b", true, false, non_alpha));
    EXPECT_FALSE(getRegexpJITTokenMatcher("(?:ab){2}", true, false, non_alpha));
    /// An unbounded run after a quantifier that gives back would be scanned for every length it tries.
    EXPECT_TRUE(getRegexpJITTokenMatcher("[0-9.]*[0-9]", true, false, non_alpha));
    EXPECT_FALSE(getRegexpJITTokenMatcher("[0-9.]*[0-9]+", true, false, non_alpha));
    EXPECT_FALSE(getRegexpJITTokenMatcher("[0-9.]*(?:[0-9]+)?", true, false, non_alpha));
    EXPECT_TRUE(getRegexpJITTokenMatcher("sess_[0-9a-f]{4}", true, true, non_alpha));
    EXPECT_FALSE(getRegexpJITTokenMatcher("sess_[0-9a-f]{4}", true, false, non_alpha));
    EXPECT_FALSE(getRegexpJITTokenMatcher(".+", true, false, non_alpha));

    /// The built-in patterns without an alternation or a repeated group.
    for (const auto & spec : TokenMasks::getBuiltinPatternSpecs())
        EXPECT_EQ(
            static_cast<bool>(getRegexpJITTokenMatcher(String(spec.pattern), true, true, non_alpha)),
            !spec.pattern.contains('|') && !spec.pattern.contains("){"))
            << spec.pattern;
}
#endif

/// Inputs on which a scan that retried a mask at every start would be quadratic.
TEST(RegexpMaskedTokenizer, LinearTime)
{
    auto tokenizer = makeTokenizer("regexpMasked(splitByNonAlpha)");
    const auto & masked = asMasked(*tokenizer);

    const size_t n = 1 << 19;
    String repeated;
    for (size_t i = 0; i < n; ++i)
        repeated += "a.";

    /// The last one is a path whose last segment is not followed by a separator.
    for (const auto & [input, expected_count] : std::vector<std::pair<String, size_t>>{
             {repeated, n}, {repeated + "/b/", n + 1}, {"x/" + repeated, n + 1}, {repeated + ":/", n}, {repeated + "/b/c\xC3\xA9", n + 2}})
    {
        size_t count = 0;
        masked.forEachSpan(input.data(), input.size(), [&](const TokenSpan &) { ++count; return false; });
        EXPECT_EQ(count, expected_count);

        /// The entry points used for needles (`hasAllTokens`, `hasPhrase`, index conditions), through the interface.
        const ITokenizer & tokenizer_interface = *tokenizer;
        VectorWithMemoryTracking<String> tokens;
        tokenizer_interface.stringToTokens(input.data(), input.size(), tokens);
        EXPECT_EQ(tokens.size(), expected_count);

        BloomFilter bloom_filter(BloomFilterParameters(1024, 3, 0));
        tokenizer_interface.stringToBloomFilter(input.data(), input.size(), bloom_filter);
        EXPECT_TRUE(bloom_filter.find("a", 1));
    }

    /// Separators of `splitByString` inside a run of hexadecimal digits without a decimal digit: every base token starts
    /// a `hex` candidate that spans the rest of the run and is rejected.
    String hex_run;
    for (size_t i = 0; i < n / 4; ++i)
        hex_run += "bbbbbbbba";

    for (std::string_view definition : {"regexpMasked(splitByString(['a']))", "regexpMasked(splitByString(['a']), masks = ['hex'])"})
    {
        auto hex_tokenizer = makeTokenizer(definition);
        size_t count = 0;
        asMasked(*hex_tokenizer).forEachSpan(hex_run.data(), hex_run.size(), [&](const TokenSpan & span)
        {
            EXPECT_FALSE(span.masked);
            ++count;
            return false;
        });
        EXPECT_EQ(count, n / 4) << definition;

        VectorWithMemoryTracking<String> tokens;
        hex_tokenizer->stringToTokens(hex_run.data(), hex_run.size(), tokens);
        EXPECT_EQ(tokens.size(), n / 4) << definition;
    }

    /// A custom mask whose leading run contains the separators: every base token in the run starts a candidate that spans
    /// the rest of the run and is rejected.
    {
        auto custom_tokenizer = makeTokenizer("regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['[a-z.]+/x'])");
        const String input = repeated + "/y";
        size_t custom_count = 0;
        asMasked(*custom_tokenizer).forEachSpan(input.data(), input.size(), [&](const TokenSpan & span)
        {
            EXPECT_FALSE(span.masked);
            ++custom_count;
            return false;
        });
        EXPECT_EQ(custom_count, n + 1);
    }

    /// A quantifier that gives back, followed by an unbounded run, on one long base token.
    {
        auto custom_tokenizer = makeTokenizer("regexpMasked(splitByNonAlpha, masks = [], custom_masks = ['[0-9.]*[0-9]+'])");
        const String input(n, '1');
        size_t custom_count = 0;
        asMasked(*custom_tokenizer).forEachSpan(input.data(), input.size(), [&](const TokenSpan & span)
        {
            EXPECT_TRUE(span.masked);
            EXPECT_EQ(span.length, n);
            ++custom_count;
            return false;
        });
        EXPECT_EQ(custom_count, 1u);
    }

    /// A path whose segments begin with the separator and whose last segment is not followed by a separator: every base
    /// token starts a `path` candidate that spans the rest of the path and is rejected, also after a masked path.
    {
        String path_tail;
        for (size_t i = 0; i < n / 4; ++i)
            path_tail += ".b/";
        path_tail += ".b?";

        for (std::string_view definition : {"regexpMasked(splitByString(['.']))", "regexpMasked(splitByString(['.']), masks = ['path'])"})
        {
            auto path_tokenizer = makeTokenizer(definition);
            for (const auto & [prefix, expected_masked] : std::vector<std::pair<String, size_t>>{{"b/", 0}, {"a/b/c", 1}})
            {
                const String input = prefix + path_tail;
                size_t path_count = 0;
                size_t masked_count = 0;
                asMasked(*path_tokenizer).forEachSpan(input.data(), input.size(), [&](const TokenSpan & span)
                {
                    masked_count += span.masked;
                    ++path_count;
                    return false;
                });
                EXPECT_EQ(path_count, n / 4 + 2) << definition << ' ' << prefix;
                EXPECT_EQ(masked_count, expected_masked) << definition << ' ' << prefix;

                VectorWithMemoryTracking<String> tokens;
                path_tokenizer->stringToTokens(input.data(), input.size(), tokens);
                EXPECT_EQ(tokens.size(), n / 4 + 2) << definition << ' ' << prefix;
            }
        }
    }

    /// A URL whose scheme contains the separators, not followed by a separator: every base token in the scheme starts
    /// a `url` candidate that spans the rest of the scheme and is rejected.
    auto url_tokenizer = makeTokenizer("regexpMasked(splitByString(['.']), masks = ['url'])");
    const String url = repeated + "://x y";
    size_t count = 0;
    asMasked(*url_tokenizer).forEachSpan(url.data(), url.size(), [&](const TokenSpan & span)
    {
        EXPECT_FALSE(span.masked);
        ++count;
        return false;
    });
    EXPECT_EQ(count, n + 1);
}
