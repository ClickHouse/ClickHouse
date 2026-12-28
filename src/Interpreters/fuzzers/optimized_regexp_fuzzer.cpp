#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/ThreadStatus.h>
#include <Common/isValidUTF8.h>
#include <Common/re2.h>
#include <base/unit.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>

/** Differential fuzzer of `OptimizedRegularExpression` against RE2.
  *
  * `OptimizedRegularExpression::analyze` extracts a required substring, or alternatives of which one must occur, and
  * `OptimizedRegularExpression::match` uses them to answer without RE2 (a trivial or anchored literal pattern) or to
  * skip RE2 when they do not occur. `RegExpTreeDictionary` uses the same analysis to choose the literals it gives to
  * Vectorscan. The fuzzer checks that the results are those of RE2 built with the same options, and that every
  * haystack that RE2 matches contains the required substring and one of the alternatives.
  *
  * Input: a flags byte (bit 0: `RE_CASELESS`, bit 1: `RE_NO_CAPTURE`, bit 2: `RE_DOT_NL`), the pattern, `\0`, then
  * haystacks separated by `\0`.
  */

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

using namespace DB;

namespace
{

/// The limit of `OptimizedRegularExpression` (`MAX_SUBPATTERNS`), plus the whole match.
constexpr size_t MAX_GROUPS = 1024 + 1;

/// With RE2's default limit of 8 MiB a program can have 700 thousand instructions (`\p{L}` alone takes 1.5 thousand), and
/// compiling it takes many seconds with the instrumentation of the fuzzers.
constexpr int64_t MAX_PROGRAM_MEMORY = 256_KiB;

/// Whether the program of the pattern, in the encoding that `OptimizedRegularExpression` chooses, exceeds the limit.
bool isProgramTooLarge(const std::string & pattern, re2::RE2::Options options)
{
    options.set_max_mem(MAX_PROGRAM_MEMORY);
    std::optional<re2::RE2> re2(std::in_place, pattern, options);
    if (re2->error_code() == re2::RE2::ErrorBadUTF8)
    {
        options.set_encoding(re2::RE2::Options::EncodingLatin1);
        re2.emplace(pattern, options);
    }
    return re2->error_code() == re2::RE2::ErrorPatternTooLarge;
}

bool isValidUTF8(std::string_view s)
{
    return UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(s.data()), s.size()) != 0;
}

bool isAscii(std::string_view s)
{
    return std::all_of(s.begin(), s.end(), [](char c) { return static_cast<unsigned char>(c) < 0x80; });
}

/// RE2 folds U+017F (LATIN SMALL LETTER LONG S) with `s` and `S`, and U+212A (KELVIN SIGN) with `k` and `K`: these are the
/// only non-ASCII characters whose case folding orbits contain an ASCII letter. The substring searchers fold ASCII letters
/// only, so with `RE_CASELESS`, when the pattern contains one of these characters literally, RE2 matches it with the
/// letter in the haystack, and the substring searchers do not.
bool hasUnicodeFoldingToAscii(std::string_view pattern, std::string_view haystack)
{
    auto has_letter = [&](char lower)
    {
        return haystack.find(lower) != std::string_view::npos
            || haystack.find(static_cast<char>(lower - 'a' + 'A')) != std::string_view::npos;
    };
    return (pattern.find("\xc5\xbf") != std::string_view::npos && has_letter('s'))
        || (pattern.find("\xe2\x84\xaa") != std::string_view::npos && has_letter('k'));
}

/// A difference from RE2. Prints the inputs first, so that the report of the crash shows them.
[[noreturn]] void divergence(const char * what, int options, std::string_view pattern, std::string_view haystack)
{
    fprintf(stderr, "Divergence between OptimizedRegularExpression and RE2: %s\n", what); // NOLINT(modernize-use-std-print)
    fprintf(stderr, "Options: %d\nPattern (%zu bytes): ", options, pattern.size()); // NOLINT(modernize-use-std-print)
    for (unsigned char c : pattern)
        fprintf(stderr, "\\x%02x", c); // NOLINT(modernize-use-std-print)
    fprintf(stderr, "\nHaystack (%zu bytes): ", haystack.size()); // NOLINT(modernize-use-std-print)
    for (unsigned char c : haystack)
        fprintf(stderr, "\\x%02x", c); // NOLINT(modernize-use-std-print)
    fprintf(stderr, "\n"); // NOLINT(modernize-use-std-print)
    abort();
}

}

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    MainThreadStatus::getInstance();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    if (size < 2)
        return 0;

    int options = 0;
    if (data[0] & 1)
        options |= OptimizedRegularExpression::RE_CASELESS;
    if (data[0] & 2)
        options |= OptimizedRegularExpression::RE_NO_CAPTURE;
    if (data[0] & 4)
        options |= OptimizedRegularExpression::RE_DOT_NL;
    const bool case_insensitive = options & OptimizedRegularExpression::RE_CASELESS;

    const std::string_view input(reinterpret_cast<const char *>(data + 1), size - 1);
    const size_t pattern_end = input.find('\0');
    if (pattern_end == std::string_view::npos)
        return 0;
    const std::string pattern(input.substr(0, pattern_end));

    const RegexpAnalysisResult analysis = OptimizedRegularExpression::analyze(pattern);

    /// The same options as the constructor of `OptimizedRegularExpression`.
    re2::RE2::Options re2_options;
    re2_options.set_log_errors(false);
    re2_options.set_case_sensitive(!case_insensitive);
    re2_options.set_dot_nl(options & OptimizedRegularExpression::RE_DOT_NL);
    if (isProgramTooLarge(pattern, re2_options))
        return 0;

    std::optional<OptimizedRegularExpression> regexp;
    try
    {
        regexp.emplace(pattern, options);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: an exception is the expected result for an invalid pattern.
    {
        return 0;
    }

    /// The constructor falls back to Latin-1 for a pattern that is not valid UTF-8; such patterns are not compared.
    if (!isValidUTF8(pattern))
        return 0;
    const re2::RE2 reference(pattern, re2_options);
    /// A trivial pattern is never given to RE2, and can be one that RE2 does not accept.
    if (!reference.ok())
        return 0;

    /// Zero for `RE_NO_CAPTURE` and for the patterns that are matched without RE2.
    const size_t num_groups = regexp->getNumberOfSubpatterns() + 1;
    if (num_groups > MAX_GROUPS || num_groups > static_cast<size_t>(reference.NumberOfCapturingGroups()) + 1)
        divergence("more groups than RE2 has", options, pattern, {});
    std::array<std::string_view, MAX_GROUPS> re2_groups;

    size_t pos = pattern_end + 1;
    while (pos <= input.size())
    {
        const size_t next = std::min(input.find('\0', pos), input.size());
        const std::string_view haystack = input.substr(pos, next - pos);
        pos = next + 1;

        /// Results are compared on valid UTF-8 only. With `RE_CASELESS`, the substring searchers fold ASCII letters only,
        /// as `ILIKE` does, while RE2 folds Unicode (`k` also matches U+212A): non-ASCII haystacks are not compared, and
        /// neither are ASCII haystacks with a letter that RE2 folds with a non-ASCII character of the pattern.
        if (!isValidUTF8(haystack) || (case_insensitive && (!isAscii(haystack) || hasUnicodeFoldingToAscii(pattern, haystack))))
        {
            [[maybe_unused]] const bool matched = regexp->match(haystack.data(), haystack.size());
            continue;
        }

        const bool re2_matched = reference.Match(haystack, 0, haystack.size(), re2::RE2::UNANCHORED, nullptr, 0);
        if (regexp->match(haystack.data(), haystack.size()) != re2_matched)
            divergence("`match` differs", options, pattern, haystack);

        /// What `analyze` promises, without the options: only for a case-sensitive search.
        if (re2_matched && !case_insensitive)
        {
            if (!analysis.required_substring.empty() && haystack.find(analysis.required_substring) == std::string_view::npos)
                divergence("a match does not contain the required substring", options, pattern, haystack);
            if (!analysis.alternatives.empty()
                && std::none_of(
                    analysis.alternatives.begin(),
                    analysis.alternatives.end(),
                    [&](const std::string & alternative) { return haystack.find(alternative) != std::string_view::npos; }))
                divergence("a match does not contain any of the alternatives", options, pattern, haystack);
        }

        /// The iteration of `extractAll`: from the end of the previous non-empty match, with the whole haystack as the context.
        size_t start_pos = 0;
        while (start_pos <= haystack.size())
        {
            OptimizedRegularExpression::MatchVec matches;
            const unsigned found = regexp->match(haystack.data(), haystack.size(), start_pos, matches);
            const bool re2_found = reference.Match(
                haystack, start_pos, haystack.size(), re2::RE2::UNANCHORED, re2_groups.data(), static_cast<int>(num_groups));
            if ((found != 0) != re2_found)
                divergence("`match` from a start position differs", options, pattern, haystack);
            if (!re2_found)
                break;
            if (found != num_groups || matches.size() != found)
                divergence("`match` returns a wrong number of groups", options, pattern, haystack);
            for (size_t group = 0; group < found; ++group)
            {
                const std::string_view expected = re2_groups[group];
                /// An empty group, or one that did not participate, is reported as `npos`, except for the whole match of
                /// a trivial pattern.
                if (matches[group].offset == std::string::npos)
                {
                    if (!expected.empty())
                        divergence("a non-empty group is reported as empty", options, pattern, haystack);
                    continue;
                }
                if (matches[group].length != expected.size()
                    || (!expected.empty() && matches[group].offset != static_cast<size_t>(expected.data() - haystack.data())))
                    divergence("the span of a group differs", options, pattern, haystack);
            }
            /// `extractAll` stops at an empty match.
            if (re2_groups[0].empty())
                break;
            start_pos = static_cast<size_t>(re2_groups[0].data() - haystack.data()) + re2_groups[0].size();
        }
    }

    return 0;
}
