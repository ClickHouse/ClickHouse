#pragma once

#include <limits>
#include <optional>
#include <type_traits>
#include <absl/base/attributes.h>
#include <base/types.h>
#include <Common/likePatternToRegexp.h>
#include <Common/Volnitsky.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/isValidUTF8.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/ColumnNumbers.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/Regexps.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/JIT/CompileRegexp.h>

namespace DB
{

namespace impl
{

/// Does the [I]LIKE pattern match every haystack, i.e. is it a non-empty run of '%' wildcards (`%`, `%%`, `%%%`, ...)?
inline bool likePatternMatchesEverything(std::string_view pattern)
{
    return !pattern.empty() && pattern.find_first_not_of('%') == std::string_view::npos;
}

/// `likePatternIsSubstring` lives in `Common/likePatternToRegexp.h` so it can be shared with the
/// `optimize_or_like_chain` rewrite passes; it is declared in namespace `DB` (templated on
/// `is_similar_to`) and used unqualified below.


/// Matches an anchored literal within one row, given the leftmost occurrence the column-wide search found in
/// it. A case-insensitive pattern never gets an anchored kind, so comparing bytes is enough.
inline bool matchesAnchoredLiteral(
    RegexpMatchKind kind, std::string_view literal, const UInt8 * row_begin, const UInt8 * row_end, const UInt8 * occurrence)
{
    const size_t row_size = row_end - row_begin;

    switch (kind)
    {
        case RegexpMatchKind::Prefix:
            return occurrence == row_begin;
        case RegexpMatchKind::Suffix:
            /// The leftmost occurrence says nothing about the tail, so compare the tail itself.
            return row_size >= literal.size() && 0 == memcmp(row_end - literal.size(), literal.data(), literal.size());
        case RegexpMatchKind::Exact:
            return row_size == literal.size();
        case RegexpMatchKind::General:
        case RegexpMatchKind::Substring:
            chassert(false); /// The caller checks the kind.
            return false;
    }
}

enum class OrderedLiteralsMatch : uint8_t
{
    No,
    Yes,
    /// The literals occur in order, but some bytes between them are not valid UTF-8, which `.*` in RE2 does not match.
    Unknown,
};

/// Matches one row with `pattern`, given `occurrence`, the leftmost occurrence of literal `required` in the row. Taking the
/// leftmost occurrence of each literal after the end of the previous one finds a placement of the literals if there is any.
inline OrderedLiteralsMatch matchesOrderedLiterals(
    const LikePatternOrderedLiterals & pattern,
    const VectorWithMemoryTracking<CaseSensitiveStringSearcher> & searchers,
    size_t required,
    const UInt8 * occurrence,
    const UInt8 * row_begin,
    const UInt8 * row_end)
{
    const auto & literals = pattern.literals;
    const UInt8 * pos = row_begin; /// Where the next literal can start.
    bool gaps_are_utf8 = true;
    for (size_t k = 0; k < literals.size(); ++k)
    {
        const String & literal = literals[k];
        const UInt8 * found = nullptr;
        if (k + 1 == literals.size() && pattern.anchored_end)
        {
            if (static_cast<size_t>(row_end - pos) < literal.size() || 0 != memcmp(row_end - literal.size(), literal.data(), literal.size()))
                return OrderedLiteralsMatch::No;
            found = row_end - literal.size();
        }
        else if (k == 0 && pattern.anchored_start)
        {
            if (static_cast<size_t>(row_end - pos) < literal.size() || 0 != memcmp(pos, literal.data(), literal.size()))
                return OrderedLiteralsMatch::No;
            found = pos;
        }
        else if (k == required && occurrence >= pos)
            found = occurrence;
        else
        {
            found = searchers[k].search(pos, row_end);
            if (found == row_end)
                return OrderedLiteralsMatch::No;
        }
        /// RE2 matches any bytes before the first literal and after the last one: the regular expression is not anchored there.
        if (k > 0 && gaps_are_utf8 && !UTF8::isValidUTF8(pos, found - pos))
            gaps_are_utf8 = false;
        pos = found + literal.size();
    }
    return gaps_are_utf8 ? OrderedLiteralsMatch::Yes : OrderedLiteralsMatch::Unknown;
}

}

// For more readable instantiations of MatchImpl<>
struct MatchTraits
{
enum class Syntax : uint8_t
{
    Like,
    Re2,
    SimilarTo
};

enum class Case : uint8_t
{
    Sensitive,
    Insensitive
};

enum class Result : uint8_t
{
    DontNegate,
    Negate
};
};

/** We want to run regexp search for whole columns by one call (as implemented in function 'position')
  */
template <typename Name, MatchTraits::Syntax syntax_, MatchTraits::Case case_, MatchTraits::Result result_>
struct MatchImpl
{
    static constexpr bool use_default_implementation_for_constants = true;
    static constexpr bool supports_start_pos = false;
    static constexpr bool is_boolean_valued = true;
    static constexpr auto name = Name::name;

    static ColumnNumbers getArgumentsThatAreAlwaysConstant() { return {2};}

    using ResultType = UInt8;

    static constexpr bool is_like = (syntax_ == MatchTraits::Syntax::Like);
    static constexpr bool is_similar_to = (syntax_ == MatchTraits::Syntax::SimilarTo);
    static constexpr bool is_like_or_similar_to = is_like || is_similar_to;
    static constexpr bool case_insensitive = (case_ == MatchTraits::Case::Insensitive);
    static constexpr bool negate = (result_ == MatchTraits::Result::Negate);

    using Searcher = std::conditional_t<case_insensitive, VolnitskyCaseInsensitiveUTF8, VolnitskyUTF8>;

    /// On a string haystack with a constant pattern, [I]LIKE throws only while building the pattern, see `vectorConstant`.
    static std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments)
    {
        if constexpr (!is_like)
            return {};
        else
        {
            if (arguments.size() != 2 || !isStringOrFixedString(removeLowCardinalityAndNullable(arguments[0].type)))
                return true;

            const ColumnConst * pattern = arguments[1].column ? checkAndGetColumnConstStringOrFixedString(arguments[1].column) : nullptr;
            if (!pattern)
                return true;

            try
            {
                Regexps::createRegexp<is_like, is_similar_to, /*no_capture*/ true, case_insensitive>(pattern->getValue<String>());
            }
            catch (const Exception &)
            {
                return true;
            }
            return false;
        }
    }

    /// Whether the rows that have the required substring, which it puts in `rows`, hold under 5% of the bytes, or more for a matcher
    /// of more than 50 ops a block: a matcher of rows on just those rows then beats bit streams.
    static bool isRareInRows(
        const RegexpBitstreamMatcher & matcher, ColumnString::CharsView haystack_data, ColumnString::OffsetsView haystack_offsets,
        size_t input_rows_count, VectorWithMemoryTracking<size_t> & rows)
    {
        constexpr size_t typical_block_ops = 50;
        const std::string_view substring = matcher.required_substring;
        const size_t block_ops = std::max(matcher.block_ops, typical_block_ops);
        /// A shorter substring is in too many rows to be worth it.
        if (substring.size() < 3)
            return false;
        const UInt8 * const begin = haystack_data.data();
        const UInt8 * const end = begin + haystack_offsets[input_rows_count - 1];
        const size_t bytes = end - begin;
        VolnitskyUTF8 searcher(substring.data(), substring.size(), bytes);
        size_t bytes_with_substring = 0;
        size_t row = 0;
        const UInt8 * pos = begin;
        while (pos < end && end != (pos = searcher.search(pos, end - pos)))
        {
            while (begin + haystack_offsets[row] <= pos)
                ++row;
            bytes_with_substring += haystack_offsets[row] - (row ? haystack_offsets[row - 1] : 0);
            /// A frequent substring is known to be so after a few rows.
            if (bytes_with_substring * 20 * typical_block_ops >= bytes * block_ops)
                return false;
            rows.push_back(row);
            pos = begin + haystack_offsets[row];
            ++row;
        }
        return true;
    }

    /// Whether matchers that stop at a row's first match beat bit streams; costs are in bit-stream bytes, measured on 4 KiB rows.
    static bool matchesEarlyInRows(
        const RegexpBitstreamMatcher & matcher, ColumnString::CharsView haystack_data, ColumnString::OffsetsView haystack_offsets,
        size_t input_rows_count)
    {
        constexpr size_t row_cost = 256;
        constexpr size_t byte_cost = 20;
        constexpr size_t max_sample_rows = 16;
        if (haystack_offsets[input_rows_count - 1] < input_rows_count * 2 * row_cost)
            return false;

        auto row_offset = [&](size_t row) -> size_t { return row ? haystack_offsets[row - 1] : 0; };
        const size_t sample_rows = std::min(input_rows_count, max_sample_rows);
        size_t rows[max_sample_rows];
        UInt64 prefix_offsets[max_sample_rows];
        size_t prefix_bytes = 0;
        for (size_t i = 0; i < sample_rows; ++i)
        {
            rows[i] = input_rows_count * i / sample_rows;
            const size_t size = haystack_offsets[rows[i]] - row_offset(rows[i]);
            /// A match after 1/20 of a row does not pay off.
            prefix_bytes += std::min(size, std::max<size_t>(size / 16, 64));
            prefix_offsets[i] = prefix_bytes;
        }
        PODArray<UInt8> prefixes;
        prefixes.resize(prefix_bytes);
        for (size_t i = 0; i < sample_rows; ++i)
        {
            const size_t begin = i ? prefix_offsets[i - 1] : 0;
            memcpy(prefixes.data() + begin, haystack_data.data() + row_offset(rows[i]), prefix_offsets[i] - begin);
        }
        UInt64 ends[max_sample_rows];
        findFirstRegexpBitstreamMatchEnds(matcher, prefixes.data(), prefix_offsets, sample_rows, ends);

        size_t row_matcher_cost = 0;
        size_t bitstream_cost = 0;
        for (size_t i = 0; i < sample_rows; ++i)
        {
            const size_t size = haystack_offsets[rows[i]] - row_offset(rows[i]);
            const size_t prefix_size = prefix_offsets[i] - (i ? prefix_offsets[i - 1] : 0);
            /// A match that ends with a cut prefix may be one only there, as with `$`.
            const bool early = ends[i] && (ends[i] < prefix_size || prefix_size == size);
            row_matcher_cost += row_cost + byte_cost * (early ? ends[i] : size);
            bitstream_cost += size;
        }
        return row_matcher_cost < bitstream_cost;
    }

#ifndef NDEBUG
    /// Assert that a matcher used instead of RE2 (the JIT, the ordered literals of LIKE) agrees with RE2. Debug builds only.
    static void verifyMatchAgainstRE2(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        const String & needle,
        PaddedSpan<const UInt8> res,
        size_t input_rows_count,
        bool check_invalid_utf8 = false)
    {
        const auto regexp = OptimizedRegularExpression(Regexps::createRegexp<is_like, is_similar_to, /*no_capture*/ true, case_insensitive>(needle));
        size_t prev_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const char * data = reinterpret_cast<const char *>(&haystack_data[prev_offset]);
            const size_t size = haystack_offsets[i] - prev_offset;
            /// Byte-wise matching only matches RE2 (UTF-8 mode) on valid UTF-8; invalid UTF-8 may differ.
            if (check_invalid_utf8 || UTF8::isValidUTF8(&haystack_data[prev_offset], size))
            {
                const bool re2_match = regexp.match(data, size);
                chassert(res[i] == static_cast<UInt8>(negate ^ re2_match));
            }
            prev_offset = haystack_offsets[i];
        }
    }
#endif

    static void vectorConstant(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        const String & needle,
        const ColumnPtr & start_pos_,
        PaddedPODArray<UInt8> & res,
        ColumnUInt8 * res_null,
        size_t input_rows_count,
        size_t regexp_jit_min_count = std::numeric_limits<size_t>::max(),
        bool regexp_jit_bitstream = false)
    {
        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        chassert(res.size() == haystack_offsets.size());
        chassert(res.size() == input_rows_count);
        chassert(start_pos_ == nullptr);

        if (input_rows_count == 0)
            return;

        /// Shortcut for the silly but practical case that the pattern matches everything/nothing independently of the haystack:
        /// - col [not] [i]like '%' / '%%' / any run of '%'
        /// - col [not] similar to '%' / '%%' / any run of '%'
        /// - match(col, '.*')
        /// Kept ahead of the JIT fast path below: `.*` / `.*?` belong to the JIT-compilable subset, but this
        /// constant fill is `O(rows)` with no per-row work, whereas the compiled matcher would run (and set up
        /// captures) for every row. Letting the shortcut own these patterns keeps the cheap path cheap.
        if ((is_like_or_similar_to && impl::likePatternMatchesEverything(needle))
            || (!is_like_or_similar_to && (needle == ".*" || needle == ".*?")))
        {
            for (auto & x : res)
                x = !negate;
            return;
        }

        /// The rows that can match, if the matchers of rows check only them.
        VectorWithMemoryTracking<size_t> rows_with_substring;
        bool only_rows_with_substring = false;

        /// Fast path: a JIT-compiled matcher for a simple regular expression (see `CompileRegexp.h`).
        /// LIKE and SIMILAR TO patterns are not regular expressions (the needle is not an RE2 pattern),
        /// so they never take this path.
        if constexpr (!is_like_or_similar_to)
        {
            if (regexp_jit_min_count != std::numeric_limits<size_t>::max())
            {
                /// Matches all rows in one pass over the column, see `Common/RegexpJIT/BitstreamProgram.h`.
                RegexpBitstreamMatcher bitstream_matcher;
                if (regexp_jit_bitstream)
                    bitstream_matcher = getRegexpBitstreamMatcher(needle, case_insensitive, /* dot_all */ true, regexp_jit_min_count);
                if (bitstream_matcher)
                {
                    only_rows_with_substring
                        = isRareInRows(bitstream_matcher, haystack_data, haystack_offsets, input_rows_count, rows_with_substring);
                    if (only_rows_with_substring
                        || (!bitstream_matcher.anchored_start
                            && matchesEarlyInRows(bitstream_matcher, haystack_data, haystack_offsets, input_rows_count)))
                        bitstream_matcher = {};
                }
                auto match_bitstream = [&]
                {
                    matchRegexpBitstream(bitstream_matcher, haystack_data.data(), haystack_offsets.data(), input_rows_count, res.data(), negate);
#ifndef NDEBUG
                    verifyMatchAgainstRE2(haystack_data, haystack_offsets, needle, res, input_rows_count);
#endif
                };
                /// After `^`, the matcher below stops at the first failing byte; bit streams read every byte.
                if (bitstream_matcher && !bitstream_matcher.anchored_start)
                {
                    match_bitstream();
                    return;
                }

                /// `match`/`extract` build RE2 with `RE_DOT_NL` (see `Regexps::createRegexp`), so `.` matches newline.
                if (auto matcher = getRegexpJITMatcher(needle, case_insensitive, /* dot_all */ true, regexp_jit_min_count))
                {
                    /// Allocated once per call (not per row); reused for every row below.
                    VectorWithMemoryTracking<const uint8_t *> capture_starts(matcher.num_captures);
                    VectorWithMemoryTracking<const uint8_t *> capture_ends(matcher.num_captures);
                    RegexpJITSearcher jit_searcher(matcher, haystack_data.data(), haystack_data.size());

                    if (only_rows_with_substring)
                    {
                        memset(res.data(), negate, input_rows_count * sizeof(res[0]));
                        for (const size_t i : rows_with_substring)
                        {
                            const auto * str_begin = reinterpret_cast<const uint8_t *>(haystack_data.data() + haystack_offsets[static_cast<ssize_t>(i) - 1]);
                            const auto * str_end = reinterpret_cast<const uint8_t *>(haystack_data.data() + haystack_offsets[i]);
                            res[i] = negate ^ jit_searcher.search(str_begin, str_end, str_begin, capture_starts.data(), capture_ends.data());
                        }
                    }
                    else
                    {
                        size_t prev_offset = 0;
                        for (size_t i = 0; i < input_rows_count; ++i)
                        {
                            const auto * str_begin = reinterpret_cast<const uint8_t *>(haystack_data.data() + prev_offset);
                            const auto * str_end = reinterpret_cast<const uint8_t *>(haystack_data.data() + haystack_offsets[i]);
                            const bool matched = jit_searcher.search(str_begin, str_end, str_begin, capture_starts.data(), capture_ends.data());
                            res[i] = negate ^ matched;
                            prev_offset = haystack_offsets[i];
                        }
                    }

#ifndef NDEBUG
                    verifyMatchAgainstRE2(haystack_data, haystack_offsets, needle, res, input_rows_count);
#endif
                    return;
                }

                if (bitstream_matcher)
                {
                    match_bitstream();
                    return;
                }
            }
        }

        /// Special case that the [I]LIKE or SIMILAR TO expression reduces to finding a substring in a string
        String strstr_pattern;
        if (is_like_or_similar_to && likePatternIsSubstring<is_similar_to>(needle, strstr_pattern))
        {
            const UInt8 * const begin = haystack_data.data();
            const UInt8 * const end = haystack_data.data() + haystack_data.size();
            const UInt8 * pos = begin;

            /// The current index in the array of strings.
            size_t i = 0;

            /// TODO You need to make that `searcher` is common to all the calls of the function.
            Searcher searcher(strstr_pattern.data(), strstr_pattern.size(), end - pos);

            /// We will search for the next occurrence in all rows at once.
            while (pos < end && end != (pos = searcher.search(pos, end - pos)))
            {
                /// Let's determine which index it refers to.
                while (begin + haystack_offsets[i] <= pos)
                {
                    res[i] = negate;
                    ++i;
                }

                /// We check that the entry does not pass through the boundaries of strings.
                if (matchFitsInRow(searcher, pos, begin + haystack_offsets[i], strstr_pattern.size()))
                    res[i] = !negate;
                else
                    res[i] = negate;

                pos = begin + haystack_offsets[i];
                ++i;
            }

            /// Tail, in which there can be no substring.
            if (i < res.size())
                memset(&res[i], negate, (res.size() - i) * sizeof(res[0]));

            return;
        }

        const auto & regexp = OptimizedRegularExpression(Regexps::createRegexp<is_like, is_similar_to, /*no_capture*/ true, case_insensitive>(needle));

        String required_substring;
        bool is_trivial = false;
        bool required_substring_is_prefix = false; /// for `anchored` execution of the regexp.

        regexp.getAnalyzeResult(required_substring, is_trivial, required_substring_is_prefix);
        const RegexpMatchKind match_kind = regexp.getMatchKind();

        /// Special case that the LIKE expression is literals separated by `%`: RE2 checks only the rows they cannot decide.
        LikePatternOrderedLiterals ordered_literals;
        VectorWithMemoryTracking<CaseSensitiveStringSearcher> ordered_literal_searchers;
        size_t ordered_literal_required = 0;
        bool use_ordered_literals = false;
        if constexpr (is_like && !case_insensitive)
        {
            if (likePatternIsOrderedLiterals(needle, ordered_literals))
            {
                chassert(!is_trivial && !isAnchoredLiteralMatchKind(match_kind) && regexp.getRE2());
                const auto & literals = ordered_literals.literals;
                for (size_t k = 1; k < literals.size(); ++k)
                    if (literals[k].size() > literals[ordered_literal_required].size())
                        ordered_literal_required = k;
                required_substring = literals[ordered_literal_required];
                required_substring_is_prefix = false;
                ordered_literal_searchers.reserve(literals.size());
                for (const auto & literal : literals)
                    ordered_literal_searchers.emplace_back(literal.data(), literal.size());
                use_ordered_literals = true;
            }
        }

        /// Once RE2 has to decide most rows anyway (data mostly not valid UTF-8), RE2 alone checks the rest.
        size_t ordered_literals_checked_rows = 0;
        size_t ordered_literals_unknown_rows = 0;
        auto match_ordered_literals = [&](const UInt8 * row_begin, const UInt8 * row_end, const UInt8 * occurrence)
        {
            if (!use_ordered_literals)
                return impl::OrderedLiteralsMatch::Unknown;
            ++ordered_literals_checked_rows;
            const auto result = impl::matchesOrderedLiterals(
                ordered_literals, ordered_literal_searchers, ordered_literal_required, occurrence, row_begin, row_end);
            if (result == impl::OrderedLiteralsMatch::Unknown)
            {
                ++ordered_literals_unknown_rows;
                use_ordered_literals = ordered_literals_checked_rows < 256 || ordered_literals_unknown_rows * 2 <= ordered_literals_checked_rows;
            }
            return result;
        };

        if (only_rows_with_substring)
        {
            memset(res.data(), negate, input_rows_count * sizeof(res[0]));
            for (const size_t i : rows_with_substring)
            {
                const size_t offset = haystack_offsets[static_cast<ssize_t>(i) - 1];
                res[i] = negate ^ regexp.match(reinterpret_cast<const char *>(&haystack_data[offset]), haystack_offsets[i] - offset);
            }
        }
        else if (required_substring.empty())
        {
            if (!regexp.getRE2()) /// An empty regexp. Always matches.
                memset(res.data(), !negate, input_rows_count * sizeof(res[0]));
            else
            {
                size_t prev_offset = 0;
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    const bool match = regexp.getRE2()->Match(
                        {reinterpret_cast<const char *>(&haystack_data[prev_offset]), haystack_offsets[i] - prev_offset},
                        0,
                        haystack_offsets[i] - prev_offset,
                        re2::RE2::UNANCHORED,
                        nullptr,
                        0);
                    res[i] = negate ^ match;

                    prev_offset = haystack_offsets[i];
                }
            }
        }
        else
        {
            /// NOTE This almost matches with the case of likePatternIsSubstring.

            const UInt8 * const begin = haystack_data.data();
            const UInt8 * const end = haystack_data.begin() + haystack_data.size();
            const UInt8 * pos = begin;

            /// The current index in the array of strings.
            size_t i = 0;

            Searcher searcher(required_substring.data(), required_substring.size(), end - pos);

            /// We will search for the next occurrence in all rows at once.
            while (pos < end && end != (pos = searcher.search(pos, end - pos)))
            {
                /// Determine which index it refers to.
                while (begin + haystack_offsets[i] <= pos)
                {
                    res[i] = negate;
                    ++i;
                }

                /// We check that the entry does not pass through the boundaries of strings.
                const UInt8 * row_end = begin + haystack_offsets[i];
                if (matchFitsInRow(searcher, pos, row_end, required_substring.size()))
                {
                    /// And if it does not, if necessary, we check the regexp.
                    if (is_trivial)
                    {
                        res[i] = !negate;
                    }
                    else if (isAnchoredLiteralMatchKind(match_kind))
                    {
                        const UInt8 * const row_begin = begin + haystack_offsets[static_cast<ssize_t>(i) - 1];

                        res[i] = negate ^ impl::matchesAnchoredLiteral(match_kind, required_substring, row_begin, row_end, pos);
                    }
                    else if (const auto ordered_match = match_ordered_literals(begin + haystack_offsets[static_cast<ssize_t>(i) - 1], row_end, pos);
                             ordered_match != impl::OrderedLiteralsMatch::Unknown)
                    {
                        res[i] = negate ^ (ordered_match == impl::OrderedLiteralsMatch::Yes);
                    }
                    else
                    {
                        const char * str_data = reinterpret_cast<const char *>(&haystack_data[haystack_offsets[static_cast<ssize_t>(i) - 1]]);
                        size_t str_size = haystack_offsets[i] - haystack_offsets[static_cast<ssize_t>(i) - 1];

                        /** Even in the case of `required_substring_is_prefix` use UNANCHORED check for regexp,
                          *  so that it can match when `required_substring` occurs into the string several times,
                          *  and at the first occurrence, the regexp is not a match.
                          */
                        const size_t start_pos = required_substring_is_prefix ? (reinterpret_cast<const char *>(pos) - str_data) : 0;
                        const size_t end_pos = str_size;

                        const bool match = regexp.getRE2()->Match(
                            {str_data, str_size},
                            start_pos,
                            end_pos,
                            re2::RE2::UNANCHORED,
                            nullptr,
                            0);
                        res[i] = negate ^ match;
                    }
                }
                else
                    res[i] = negate;

                pos = begin + haystack_offsets[i];
                ++i;
            }

            /// Tail, in which there can be no substring.
            if (i < res.size())
                memset(&res[i], negate, (res.size() - i) * sizeof(res[0]));

#ifndef NDEBUG
            if (ordered_literals_checked_rows)
                verifyMatchAgainstRE2(haystack_data, haystack_offsets, needle, res, input_rows_count, /*check_invalid_utf8*/ true);
#endif
        }
    }

    /// Very carefully crafted copy-paste.
    static void vectorFixedConstant(
        ColumnString::CharsView haystack,
        size_t N,
        const String & needle,
        PaddedPODArray<UInt8> & res,
        ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        chassert(res.size() == haystack.size() / N);
        chassert(res.size() == input_rows_count);

        if (input_rows_count == 0)
            return;

        /// Shortcut for the silly but practical case that the pattern matches everything/nothing independently of the haystack:
        /// - col [not] [i]like '%' / '%%' / any run of '%'
        /// - col [not] similar to '%' / '%%' / any run of '%'
        /// - match(col, '.*')
        if ((is_like_or_similar_to && impl::likePatternMatchesEverything(needle)) || (!is_like_or_similar_to && (needle == ".*" || needle == ".*?")))
        {
            for (auto & x : res)
                x = !negate;
            return;
        }

        /// Special case that the [I]LIKE expression reduces to finding a substring in a string
        String strstr_pattern;
        if (is_like_or_similar_to && likePatternIsSubstring<is_similar_to>(needle, strstr_pattern))
        {
            const UInt8 * const begin = haystack.data();
            const UInt8 * const end = haystack.data() + haystack.size();
            const UInt8 * pos = begin;

            size_t i = 0;
            const UInt8 * next_pos = begin;

            /// If needle is larger than string size - it cannot be found (not for case-insensitive: the match can be shorter than the needle).
            if (case_insensitive || strstr_pattern.size() <= N)
            {
                Searcher searcher(strstr_pattern.data(), strstr_pattern.size(), end - pos);

                /// We will search for the next occurrence in all rows at once.
                while (pos < end && end != (pos = searcher.search(pos, end - pos)))
                {
                    /// Let's determine which index it refers to.
                    while (next_pos + N <= pos)
                    {
                        res[i] = negate;
                        next_pos += N;
                        ++i;
                    }
                    next_pos += N;

                    /// We check that the entry does not pass through the boundaries of strings.
                    if (matchFitsInRow(searcher, pos, next_pos, strstr_pattern.size()))
                        res[i] = !negate;
                    else
                        res[i] = negate;

                    pos = next_pos;
                    ++i;
                }
            }

            /// Tail, in which there can be no substring.
            if (i < res.size())
                memset(&res[i], negate, (res.size() - i) * sizeof(res[0]));

            return;
        }

        const auto & regexp = OptimizedRegularExpression(Regexps::createRegexp<is_like, is_similar_to, /*no_capture*/ true, case_insensitive>(needle));

        String required_substring;
        bool is_trivial = false;
        bool required_substring_is_prefix = false; /// for `anchored` execution of the regexp.

        regexp.getAnalyzeResult(required_substring, is_trivial, required_substring_is_prefix);
        const RegexpMatchKind match_kind = regexp.getMatchKind();

        if (required_substring.empty())
        {
            if (!regexp.getRE2()) /// An empty regexp. Always matches.
                memset(res.data(), !negate, input_rows_count * sizeof(res[0]));
            else
            {
                size_t offset = 0;
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    const bool match = regexp.getRE2()->Match(
                        {reinterpret_cast<const char *>(&haystack[offset]), N},
                        0,
                        N,
                        re2::RE2::UNANCHORED,
                        nullptr,
                        0);
                    res[i] = negate ^ match;

                    offset += N;
                }
            }
        }
        else
        {
            /// NOTE This almost matches with the case of likePatternIsSubstring.

            const UInt8 * const begin = haystack.data();
            const UInt8 * const end = haystack.data() + haystack.size();
            const UInt8 * pos = begin;

            size_t i = 0;
            const UInt8 * next_pos = begin;

            /// If required substring is larger than string size - it cannot be found (not for case-insensitive: the match can be shorter).
            if (case_insensitive || required_substring.size() <= N)
            {
                Searcher searcher(required_substring.data(), required_substring.size(), end - pos);

                /// We will search for the next occurrence in all rows at once.
                while (pos < end && end != (pos = searcher.search(pos, end - pos)))
                {
                    /// Let's determine which index it refers to.
                    while (next_pos + N <= pos)
                    {
                        res[i] = negate;
                        next_pos += N;
                        ++i;
                    }
                    next_pos += N;

                    if (matchFitsInRow(searcher, pos, next_pos, required_substring.size()))
                    {
                        /// And if it does not, if necessary, we check the regexp.
                        if (is_trivial)
                            res[i] = !negate;
                        else if (isAnchoredLiteralMatchKind(match_kind))
                        {
                            const UInt8 * const row_begin = next_pos - N;

                            res[i] = negate ^ impl::matchesAnchoredLiteral(match_kind, required_substring, row_begin, next_pos, pos);
                        }
                        else
                        {
                            const char * str_data = reinterpret_cast<const char *>(next_pos - N);

                            /** Even in the case of `required_substring_is_prefix` use UNANCHORED check for regexp,
                            *  so that it can match when `required_substring` occurs into the string several times,
                            *  and at the first occurrence, the regexp is not a match.
                            */
                            const size_t start_pos = required_substring_is_prefix ? (reinterpret_cast<const char *>(pos) - str_data) : 0;
                            const size_t end_pos = N;

                            const bool match = regexp.getRE2()->Match(
                                {str_data, N},
                                start_pos,
                                end_pos,
                                re2::RE2::UNANCHORED,
                                nullptr,
                                0);
                            res[i] = negate ^ match;
                        }
                    }
                    else
                        res[i] = negate;

                    pos = next_pos;
                    ++i;
                }
            }

            /// Tail, in which there can be no substring.
            if (i < res.size())
                memset(&res[i], negate, (res.size() - i) * sizeof(res[0]));
        }
    }

    /// Match a single haystack against a single needle pattern.
    /// Shared by `vectorVector`, `vectorFixedVector` and `constantVector` (the cases where the needle is non-constant)
    /// so that their per-row logic stays in sync. `required_substr` is reused scratch storage owned by the caller.
    /// `scanned` receives the number of haystack bytes the row read; a search by RE2 counts as the whole haystack.
    static UInt8 matchOneRow(
        const char * haystack_data,
        size_t haystack_length,
        std::string_view needle,
        Regexps::LocalCacheTable & cache,
        String & required_substr,
        size_t & scanned)
    {
        const auto * const haystack_begin = reinterpret_cast<const UInt8 *>(haystack_data);
        const auto * const haystack_end = haystack_begin + haystack_length;
        scanned = 0;

        /// Shortcut for the silly but practical case that the pattern matches everything/nothing independently of the haystack:
        /// - 'foo' [not] [i]like '%' / '%%' / any run of '%'
        /// - 'foo' [not] similar to '%' / '%%' / any run of '%'
        /// - match('foo', '.*')
        if ((is_like_or_similar_to && impl::likePatternMatchesEverything(needle))
            || (!is_like_or_similar_to && (needle == ".*" || needle == ".*?")))
            return !negate;

        if (is_like_or_similar_to && likePatternIsSubstring<is_similar_to>(needle, required_substr))
        {
            if (!case_insensitive && required_substr.size() > haystack_length)
                return negate;

            Searcher searcher(required_substr.data(), required_substr.size(), haystack_length);
            const auto * match = searcher.search(haystack_begin, haystack_length);
            scanned = match - haystack_begin;
            return negate ^ (match != haystack_end);
        }

        const OptimizedRegularExpression & regexp = cache.getOrSet<is_like, is_similar_to, /*no_capture*/ true, case_insensitive>(needle);

        bool is_trivial = false;
        bool required_substring_is_prefix = false; /// for `anchored` execution of the regexp.
        regexp.getAnalyzeResult(required_substr, is_trivial, required_substring_is_prefix);

        if (required_substr.empty())
        {
            if (!regexp.getRE2()) /// An empty regexp. Always matches.
                return !negate;

            scanned = haystack_length;
            const bool match = regexp.getRE2()->Match(
                {haystack_data, haystack_length}, 0, haystack_length, re2::RE2::UNANCHORED, nullptr, 0);
            return negate ^ match;
        }

        Searcher searcher(required_substr.data(), required_substr.size(), haystack_length);
        const auto * match = searcher.search(haystack_begin, haystack_length);
        scanned = match - haystack_begin;

        if (match == haystack_end)
            return negate; /// no match

        if (is_trivial)
            return !negate; /// no wildcards in pattern

        if (isAnchoredLiteralMatchKind(regexp.getMatchKind()))
            return negate ^ impl::matchesAnchoredLiteral(regexp.getMatchKind(), required_substr, haystack_begin, haystack_end, match);

        const size_t start_pos = required_substring_is_prefix ? (match - haystack_begin) : 0;
        const size_t end_pos = haystack_length;
        scanned = haystack_length;
        const bool match2 = regexp.getRE2()->Match(
            {haystack_data, haystack_length}, start_pos, end_pos, re2::RE2::UNANCHORED, nullptr, 0);
        return negate ^ match2;
    }

    static void vectorVector(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offset,
        const ColumnPtr & start_pos_,
        PaddedPODArray<UInt8> & res,
        ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        chassert(haystack_offsets.size() == needle_offset.size());
        chassert(res.size() == haystack_offsets.size());
        chassert(res.size() == input_rows_count);
        chassert(start_pos_ == nullptr);

        if (input_rows_count == 0)
            return;

        String required_substr;
        size_t scanned = 0;

        size_t prev_haystack_offset = 0;
        size_t prev_needle_offset = 0;

        Regexps::LocalCacheTable cache;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const auto * const cur_haystack_data = reinterpret_cast<const char *>(&haystack_data[prev_haystack_offset]);
            const size_t cur_haystack_length = haystack_offsets[i] - prev_haystack_offset;

            const std::string_view needle(
                reinterpret_cast<const char *>(&needle_data[prev_needle_offset]),
                needle_offset[i] - prev_needle_offset);

            res[i] = matchOneRow(cur_haystack_data, cur_haystack_length, needle, cache, required_substr, scanned);

            prev_haystack_offset = haystack_offsets[i];
            prev_needle_offset = needle_offset[i];
        }
    }

    static void vectorFixedVector(
        ColumnString::CharsView haystack,
        size_t N,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offset,
        const ColumnPtr & start_pos_,
        PaddedPODArray<UInt8> & res,
        ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        chassert(res.size() == input_rows_count);
        chassert(res.size() == haystack.size() / N);
        chassert(res.size() == needle_offset.size());
        chassert(start_pos_ == nullptr);

        if (haystack.empty())
            return;

        String required_substr;
        size_t scanned = 0;

        size_t prev_haystack_offset = 0;
        size_t prev_needle_offset = 0;

        Regexps::LocalCacheTable cache;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const auto * const cur_haystack_data = reinterpret_cast<const char *>(&haystack[prev_haystack_offset]);
            const size_t cur_haystack_length = N;

            const std::string_view needle(
                reinterpret_cast<const char *>(&needle_data[prev_needle_offset]),
                needle_offset[i] - prev_needle_offset);

            res[i] = matchOneRow(cur_haystack_data, cur_haystack_length, needle, cache, required_substr, scanned);

            prev_haystack_offset += N;
            prev_needle_offset = needle_offset[i];
        }
    }

    static void constantVector(
        const String & haystack,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offsets,
        const ColumnPtr & start_pos_,
        PaddedPODArray<UInt8> & res,
        ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        chassert(!res_null);
        chassert(res.size() == needle_offsets.size());
        chassert(res.size() == input_rows_count);
        chassert(start_pos_ == nullptr);

        if (input_rows_count == 0)
            return;

        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        CancellationBudget budget(check_cancellation);

        const char * const haystack_data = haystack.data();
        const size_t haystack_length = haystack.size();

        String required_substr;
        size_t scanned = 0;

        size_t prev_needle_offset = 0;

        Regexps::LocalCacheTable cache;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const std::string_view needle(
                reinterpret_cast<const char *>(&needle_data[prev_needle_offset]),
                needle_offsets[i] - prev_needle_offset);

            res[i] = matchOneRow(haystack_data, haystack_length, needle, cache, required_substr, scanned);
            budget.charge(scanned);

            prev_needle_offset = needle_offsets[i];
        }
    }
};

}
