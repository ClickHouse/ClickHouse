#pragma once

#include <Columns/ColumnString.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>
#include <Functions/Regexps.h>
#include <Functions/ReplaceStringImpl.h>
#include <Interpreters/JIT/CompileRegexp.h>
#include <base/types.h>

#include <array>
#include <functional>
#include <limits>
#include <string_view>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

enum class ReplaceRegexpTraits : uint8_t
{
    First,
    All
};

/// Replace all matches of regexp 'needle' to string 'replacement'. 'needle' and 'replacement' are constants.
/// 'replacement' can contain substitutions, for example: '\2-\3-\1'

/// Please note that it is not necessarily the canonical behavior.
/// Many programming languages, libraries, and databases disagree on how the global replacement function
/// should work in the presence of empty string matches, especially at the beginning or the end of the string:

/// $ perl -e 'my $x = "x"; $x =~ s/^|.*/Hello/g; print $x';
/// HelloHelloHello

/// $ php -r "echo preg_replace('/^|.*/', 'Hello', 'x');"
/// HelloHelloHello

/// $ python3 -c 'import re; print(re.sub(r"^|.*", "Hello", "x"))'
/// HelloHelloHello

/// $ node -e "console.log('x'.replace(/^|.*/g, 'Hello'))"
/// HelloxHello

/// $ ruby -e "puts 'x'.gsub(/^|.*/, 'Hello')"
/// HelloxHello

/// $ echo 'x' | sed -r -e 's/^|.*/Hello/g'
/// Hello

/// $ echo 'x' | ssed -r -e 's/^|.*/Hello/g'
/// HelloxHello

/// PostgreSQL 17: SELECT REGEXP_REPLACE('x', '^|.*', 'Hello')
/// Hello

template <typename Name, ReplaceRegexpTraits replace>
struct ReplaceRegexpImpl
{
    static constexpr auto name = Name::name;

    struct Instruction
    {
        /// If not negative, perform substitution of n-th subpattern from the regexp match.
        int substitution_num = -1;
        /// Otherwise, paste this literal string verbatim.
        String literal;

        explicit Instruction(int substitution_num_) : substitution_num(substitution_num_) {}
        explicit Instruction(String literal_) : literal(std::move(literal_)) {}
    };

    /// Decomposes the replacement string into a sequence of substitutions and literals.
    /// E.g. "abc\1de\2fg\1\2" --> inst("abc"), inst(1), inst("de"), inst(2), inst("fg"), inst(1), inst(2)
    using Instructions = VectorWithMemoryTracking<Instruction>;

    static constexpr int max_captures = 10;

    static re2::RE2::Options createRegexpOptions()
    {
        re2::RE2::Options regexp_options;
        regexp_options.set_log_errors(false); /// don't write error messages to stderr
        regexp_options.set_dot_nl(true);
        return regexp_options;
    }

    static void checkPatternSize(std::string_view needle)
    {
        if (needle.size() > OptimizedRegularExpression::max_pattern_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is too large: {} bytes, the maximum is {} bytes",
                needle.size(), OptimizedRegularExpression::max_pattern_size);
    }

    /// The replacement string references must not contain non-existing capturing groups.
    static void checkSubstitutions(std::string_view replacement, int num_captures, CancellationBudget & budget)
    {
        for (size_t i = 0; i < replacement.size(); ++i)
        {
            budget.charge(1);
            if (replacement[i] == '\\' && i + 1 < replacement.size())
            {
                if (isNumericASCII(replacement[i + 1])) /// substitution
                {
                    int substitution_num = replacement[i + 1] - '0';
                    if (substitution_num >= num_captures)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Substitution '\\{}' in replacement argument is invalid, regexp has only {} capturing groups", substitution_num, num_captures - 1);
                }
                ++i; /// The escaped character, as in `createInstructions`.
            }
        }
    }

    static Instructions createInstructions(std::string_view replacement, int num_captures, CancellationBudget & budget)
    {
        checkSubstitutions(replacement, num_captures, budget);

        Instructions instructions;

        String literals;
        literals.reserve(replacement.size());

        for (size_t i = 0; i < replacement.size(); ++i)
        {
            budget.charge(1);
            if (replacement[i] == '\\' && i + 1 < replacement.size())
            {
                if (isNumericASCII(replacement[i + 1])) /// substitution
                {
                    if (!literals.empty())
                    {
                        instructions.emplace_back(literals);
                        literals = "";
                    }
                    int substitution_num = replacement[i + 1] - '0';
                    instructions.emplace_back(substitution_num);
                }
                else
                    literals += replacement[i + 1]; /// escaping
                ++i;
            }
            else
                literals += replacement[i]; /// plain character
        }

        if (!literals.empty())
            instructions.emplace_back(literals);

        return instructions;
    }

    /// `budget` is mandatory: this helper scans the whole replacement, and `analyze` the whole needle.
    static bool canFallbackToStringReplacement(
        const String & needle, const String & replacement, const re2::RE2 & searcher, CancellationBudget & budget)
    {
        if (searcher.NumberOfCapturingGroups())
            return false;

        /// String replacement pastes `replacement` verbatim, so it cannot apply `\0` or `\` escapes.
        budget.charge(replacement.size());
        if (replacement.contains('\\'))
            return false;

        /// The needle's length is independent of the replacement charged above.
        budget.charge(needle.size());
        RegexpAnalysisResult result = OptimizedRegularExpression::analyze(needle);
        return result.is_trivial && result.required_substring_is_prefix && result.required_substring == needle;
    }

    static void processString(
        const char * haystack_data,
        size_t haystack_length,
        ColumnString::Chars & res_data,
        ColumnString::Offset & res_offset,
        const re2::RE2 & searcher,
        int num_captures,
        const Instructions & instructions,
        CancellationBudget & budget)
    {
        std::string_view haystack(haystack_data, haystack_length);
        std::string_view matches[max_captures];

        size_t copy_pos = 0;
        size_t match_pos = 0;

        /// It's possible to find empty match at the end of the string (e.g, '$' matches even an empty string), so non-strict comparison.
        while (match_pos <= haystack_length)
        {
            /// If no more replacements possible for current string
            bool can_finish_current_string = false;

            if (searcher.Match(haystack, match_pos, haystack_length, re2::RE2::Anchor::UNANCHORED, matches, num_captures))
            {
                const auto & match = matches[0]; /// Complete match
                size_t bytes_to_copy = (match.data() - haystack.data()) - copy_pos;

                /// Copy prefix before current match without modification
                res_data.resize(res_data.size() + bytes_to_copy);
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], haystack.data() + copy_pos, bytes_to_copy);
                res_offset += bytes_to_copy;
                copy_pos += bytes_to_copy + match.length();
                match_pos = copy_pos;

                /// Substitute inside current match using instructions
                /// Charged from INSIDE the loop: the list runs in full for every match and is itself
                /// unbounded, so a single match can carry the whole list. Flushed in chunks.
                size_t units_since_charge = 0;
                for (const auto & instr : instructions)
                {
                    std::string_view replacement;
                    if (instr.substitution_num >= 0)
                        replacement = matches[instr.substitution_num];
                    else
                        replacement = instr.literal;
                    res_data.resize(res_data.size() + replacement.size());
                    /// re2 reports a capturing group that did not participate in the match as a null
                    /// string_view, and passing that to memcpy is undefined behavior even for a zero size.
                    if (!replacement.empty())
                        memcpy(&res_data[res_offset], replacement.data(), replacement.size());
                    res_offset += replacement.size();
                    units_since_charge += 1 + replacement.size() / CancellationBudget::bytes_per_unit;
                    if (units_since_charge >= CancellationBudget::units_per_instruction_charge)
                    {
                        budget.chargeUnits(units_since_charge);
                        units_since_charge = 0;
                    }
                }

                /// This iteration, whatever the loop has not flushed, plus the prefix bytes copied.
                budget.chargeUnits(1 + units_since_charge + bytes_to_copy / CancellationBudget::bytes_per_unit);

                if constexpr (replace == ReplaceRegexpTraits::First)
                    can_finish_current_string = true;

                if (match.empty())
                {
                    /// Step one character to avoid infinite loop
                    ++match_pos;
                    if (match_pos > haystack_length)
                        can_finish_current_string = true;
                }
                else if (instructions.empty() && match_pos == haystack_length)
                {
                    /// Optimization: if we are already at the end of the string, and the replacement is an empty string,
                    /// then we can't do anything other than replacing an empty match with an empty string,
                    /// so we can skip it.
                    can_finish_current_string = true;
                }
            }
            else
            {
                can_finish_current_string = true;
                budget.charge();
            }

            /// If ready, append suffix after match to end of string.
            if (can_finish_current_string)
            {
                res_data.resize(res_data.size() + haystack_length - copy_pos);
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], haystack.data() + copy_pos, haystack_length - copy_pos);
                res_offset += haystack_length - copy_pos;
                budget.charge(haystack_length - copy_pos);
                copy_pos = haystack_length;
                match_pos = copy_pos;
                break;
            }
        }
    }

    /// Remembers the results of the last few distinct haystacks, so that frequent values do not run the regexp again.
    /// Intentionally lightweight, like `Regexps::LocalCacheTable`: haystacks are compared directly instead of being hashed,
    /// because a comparison usually ends at the size or at the first bytes. Entries refer to the haystack and result columns.
    class ResultCache
    {
    public:
        /// Appends the result for `haystack` to `res_data` and returns true if it is known.
        bool tryAppend(
            std::string_view haystack,
            ColumnString::Chars & res_data,
            ColumnString::Offset & res_offset,
            CancellationBudget & budget) const
        {
            for (const auto & entry : entries)
            {
                if (entry.haystack.data() && entry.haystack == haystack)
                {
                    auto * result = res_data.begin() + entry.result_offset;
                    res_data.insertFromItself(result, result + entry.result_size);
                    res_offset += entry.result_size;
                    budget.charge(haystack.size() + entry.result_size);
                    return true;
                }
            }
            return false;
        }

        /// Replaces the oldest entry.
        void add(std::string_view haystack, size_t result_offset, size_t result_size)
        {
            entries[next] = {haystack, result_offset, result_size};
            next = (next + 1) % entries.size();
        }

    private:
        struct Entry
        {
            std::string_view haystack;
            size_t result_offset = 0;
            size_t result_size = 0;
        };

        std::array<Entry, 4> entries;
        size_t next = 0;
    };

    /// `processString` for a JIT-compiled matcher (see `CompileRegexp.h`). Mirrors the loop above,
    /// but uses the native matcher to find matches and capture pointers for `\N` substitutions.
    /// `capture_starts`/`capture_ends` are scratch arrays of at least `RegexpJITMatcher::num_captures` elements.
    static void processStringJIT(
        const char * haystack_data,
        size_t haystack_length,
        ColumnString::Chars & res_data,
        ColumnString::Offset & res_offset,
        RegexpJITSearcher & jit_searcher,
        const uint8_t ** capture_starts,
        const uint8_t ** capture_ends,
        const Instructions & instructions,
        CancellationBudget & budget)
    {
        const auto * begin = reinterpret_cast<const uint8_t *>(haystack_data);
        const auto * end = begin + haystack_length;

        size_t copy_pos = 0;
        size_t match_pos = 0;

        while (match_pos <= haystack_length)
        {
            bool can_finish_current_string = false;

            if (jit_searcher.search(begin, end, begin + match_pos, capture_starts, capture_ends))
            {
                const size_t match_start = capture_starts[0] - begin;
                const size_t match_end = capture_ends[0] - begin;
                const size_t match_length = match_end - match_start;

                const size_t bytes_to_copy = match_start - copy_pos;
                res_data.resize(res_data.size() + bytes_to_copy);
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], haystack_data + copy_pos, bytes_to_copy);
                res_offset += bytes_to_copy;
                copy_pos += bytes_to_copy + match_length;
                match_pos = copy_pos;

                /// Charged from inside the loop in chunks, see `processString`.
                size_t units_since_charge = 0;
                for (const auto & instr : instructions)
                {
                    std::string_view replacement;
                    if (instr.substitution_num >= 0)
                    {
                        const uint8_t * s = capture_starts[instr.substitution_num];
                        const uint8_t * e = capture_ends[instr.substitution_num];
                        if (s != nullptr && e != nullptr)
                            replacement = std::string_view(reinterpret_cast<const char *>(s), e - s);
                    }
                    else
                        replacement = instr.literal;

                    res_data.resize(res_data.size() + replacement.size());
                    if (!replacement.empty())
                        memcpy(&res_data[res_offset], replacement.data(), replacement.size());
                    res_offset += replacement.size();
                    units_since_charge += 1 + replacement.size() / CancellationBudget::bytes_per_unit;
                    if (units_since_charge >= CancellationBudget::units_per_instruction_charge)
                    {
                        budget.chargeUnits(units_since_charge);
                        units_since_charge = 0;
                    }
                }

                /// See `processString`.
                budget.chargeUnits(1 + units_since_charge + bytes_to_copy / CancellationBudget::bytes_per_unit);

                if constexpr (replace == ReplaceRegexpTraits::First)
                    can_finish_current_string = true;

                if (match_length == 0)
                {
                    /// Step one character to avoid infinite loop
                    ++match_pos;
                    if (match_pos > haystack_length)
                        can_finish_current_string = true;
                }
                else if (instructions.empty() && match_pos == haystack_length)
                {
                    can_finish_current_string = true;
                }
            }
            else
            {
                can_finish_current_string = true;
                budget.charge();
            }

            if (can_finish_current_string)
            {
                res_data.resize(res_data.size() + haystack_length - copy_pos);
                memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], haystack_data + copy_pos, haystack_length - copy_pos);
                res_offset += haystack_length - copy_pos;
                budget.charge(haystack_length - copy_pos);
                copy_pos = haystack_length;
                match_pos = copy_pos;
                break;
            }
        }
    }

    /// A row's result is never longer than the row: the group lies within the match.
    static void vectorFirstSingleGroupJIT(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count,
        RegexpJITSearcher & jit_searcher,
        int group,
        const uint8_t ** capture_starts,
        const uint8_t ** capture_ends,
        CancellationBudget & budget)
    {
        res_data.resize(haystack_data.size());
        UInt8 * const res_begin = res_data.data();
        UInt8 * out = res_begin;
        const auto * const haystack_begin = reinterpret_cast<const uint8_t *>(haystack_data.data());

        size_t prev_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const uint8_t * row_begin = haystack_begin + prev_offset;
            const uint8_t * row_end = haystack_begin + haystack_offsets[i];
            prev_offset = haystack_offsets[i];

            if (jit_searcher.search(row_begin, row_end, row_begin, capture_starts, capture_ends))
            {
                memcpySmallAllowReadWriteOverflow15(out, row_begin, capture_starts[0] - row_begin);
                out += capture_starts[0] - row_begin;

                /// A group that did not participate in the match is substituted by an empty string.
                if (capture_starts[group] != nullptr && capture_ends[group] != nullptr)
                {
                    chassert(capture_starts[0] <= capture_starts[group] && capture_ends[group] <= capture_ends[0]);
                    memcpySmallAllowReadWriteOverflow15(out, capture_starts[group], capture_ends[group] - capture_starts[group]);
                    out += capture_ends[group] - capture_starts[group];
                }

                memcpySmallAllowReadWriteOverflow15(out, capture_ends[0], row_end - capture_ends[0]);
                out += row_end - capture_ends[0];
            }
            else
            {
                memcpySmallAllowReadWriteOverflow15(out, row_begin, row_end - row_begin);
                out += row_end - row_begin;
            }

            res_offsets[i] = out - res_begin;
            budget.charge(row_end - row_begin);
        }

        res_data.resize(out - res_begin);
    }

    static void vectorConstantConstant(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        const String & needle,
        const String & replacement,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count,
        size_t regexp_jit_min_count = std::numeric_limits<size_t>::max(),
        const std::function<void()> & check_cancellation = {})
    {
        CancellationBudget budget(check_cancellation);

        if (needle.empty())
        {
            res_data.assign(haystack_data.begin(), haystack_data.end());
            res_offsets.assign(haystack_offsets.begin(), haystack_offsets.end());
            return;
        }

        ColumnString::Offset res_offset = 0;
        res_data.reserve(haystack_data.size());
        res_offsets.resize(input_rows_count);

        auto regexp_options = createRegexpOptions();

        checkPatternSize(needle);
        re2::RE2 searcher(needle, regexp_options);
        if (!searcher.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is not a valid re2 pattern: {}", searcher.error());

        int num_captures = std::min(searcher.NumberOfCapturingGroups() + 1, max_captures);

        /// Try to use non-regexp string replacement. This shortcut is implemented only for const-needles + const-replacement as
        /// pattern analysis incurs some cost too.
        if (canFallbackToStringReplacement(needle, replacement, searcher, budget))
        {
            auto convert_trait = [](ReplaceRegexpTraits first_or_all)
            {
                switch (first_or_all)
                {
                    case ReplaceRegexpTraits::First: return ReplaceStringTraits::Replace::First;
                    case ReplaceRegexpTraits::All:   return ReplaceStringTraits::Replace::All;
                }
            };
            /// The delegated call starts its own budget, which covers the traversal it performs.
            ReplaceStringImpl<Name, convert_trait(replace)>::vectorConstantConstant(
                haystack_data, haystack_offsets, needle, replacement, res_data, res_offsets, input_rows_count,
                check_cancellation);
            return;
        }

        Instructions instructions = createInstructions(replacement, num_captures, budget);

        /// `replace` builds RE2 with `dot_nl` enabled (see `createRegexpOptions`), so `.` matches newline (dot_all = true).
        RegexpJITMatcher matcher = getRegexpJITMatcher(needle, /* case_insensitive */ false, /* dot_all */ true, regexp_jit_min_count);
        /// Allocated once per call (not per row); reused by `processStringJIT` for every row.
        VectorWithMemoryTracking<const uint8_t *> capture_starts;
        VectorWithMemoryTracking<const uint8_t *> capture_ends;
        RegexpJITSearcher jit_searcher(matcher, haystack_data.data(), haystack_data.size());
        if (matcher)
        {
            const size_t n = std::max<size_t>(matcher.num_captures, num_captures);
            capture_starts.resize(n);
            capture_ends.resize(n);
        }

        if constexpr (replace == ReplaceRegexpTraits::First)
        {
            if (matcher && instructions.size() == 1 && instructions[0].substitution_num >= 0)
            {
                vectorFirstSingleGroupJIT(
                    haystack_data, haystack_offsets, res_data, res_offsets, input_rows_count, jit_searcher,
                    instructions[0].substitution_num, capture_starts.data(), capture_ends.data(), budget);
                return;
            }
        }

        ResultCache cache;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            size_t from = haystack_offsets[static_cast<ssize_t>(i) - 1];

            const char * hs_data = reinterpret_cast<const char *>(haystack_data.data() + from);
            const size_t hs_length = static_cast<size_t>(haystack_offsets[i] - from);

            if (matcher)
            {
                processStringJIT(hs_data, hs_length, res_data, res_offset, jit_searcher, capture_starts.data(), capture_ends.data(), instructions, budget);
            }
            else if (!cache.tryAppend({hs_data, hs_length}, res_data, res_offset, budget))
            {
                const size_t result_offset = res_offset;
                processString(hs_data, hs_length, res_data, res_offset, searcher, num_captures, instructions, budget);
                cache.add({hs_data, hs_length}, result_offset, res_offset - result_offset);
            }
            res_offsets[i] = res_offset;
        }
    }

    static void vectorVectorConstant(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offsets,
        const String & replacement,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count,
        const std::function<void()> & check_cancellation = {})
    {
        chassert(haystack_offsets.size() == needle_offsets.size());

        CancellationBudget budget(check_cancellation);

        ColumnString::Offset res_offset = 0;
        res_data.reserve(haystack_data.size());
        res_offsets.resize(input_rows_count);

        auto regexp_options = createRegexpOptions();

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            size_t hs_from = haystack_offsets[static_cast<ssize_t>(i) - 1];
            const char * hs_data = reinterpret_cast<const char *>(haystack_data.data() + hs_from);
            const size_t hs_length = static_cast<size_t>(haystack_offsets[i] - hs_from);

            size_t ndl_from = needle_offsets[static_cast<ssize_t>(i) - 1];
            const char * ndl_data = reinterpret_cast<const char *>(needle_data.data() + ndl_from);
            const size_t ndl_length = static_cast<size_t>(needle_offsets[i] - ndl_from);
            std::string_view needle(ndl_data, ndl_length);

            if (needle.empty())
            {
                res_data.insert(res_data.end(), hs_data, hs_data + hs_length);
                res_offset += hs_length;
                res_offsets[i] = res_offset;
                /// This branch skips every other checkpoint, so the copied row must be charged here.
                budget.charge(hs_length);
                continue;
            }

            /// Matcher and instruction list are rebuilt per row, and scale with the pattern.
            budget.charge(needle.size());

            checkPatternSize(needle);
            re2::RE2 searcher(needle, regexp_options);
            if (!searcher.ok())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is not a valid re2 pattern: {}", searcher.error());

            int num_captures = std::min(searcher.NumberOfCapturingGroups() + 1, max_captures);
            Instructions instructions = createInstructions(replacement, num_captures, budget);

            processString(hs_data, hs_length, res_data, res_offset, searcher, num_captures, instructions, budget);
            res_offsets[i] = res_offset;
        }
    }

    static void vectorConstantVector(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        const String & needle,
        ColumnString::CharsView replacement_data,
        ColumnString::OffsetsView replacement_offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count,
        const std::function<void()> & check_cancellation = {})
    {
        chassert(haystack_offsets.size() == replacement_offsets.size());

        CancellationBudget budget(check_cancellation);

        if (needle.empty())
        {
            res_data.assign(haystack_data.begin(), haystack_data.end());
            res_offsets.assign(haystack_offsets.begin(), haystack_offsets.end());
            return;
        }

        ColumnString::Offset res_offset = 0;
        res_data.reserve(haystack_data.size());
        res_offsets.resize(input_rows_count);

        auto regexp_options = createRegexpOptions();

        checkPatternSize(needle);
        re2::RE2 searcher(needle, regexp_options);
        if (!searcher.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is not a valid re2 pattern: {}", searcher.error());

        int num_captures = std::min(searcher.NumberOfCapturingGroups() + 1, max_captures);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            size_t hs_from = haystack_offsets[static_cast<ssize_t>(i) - 1];
            const char * hs_data = reinterpret_cast<const char *>(haystack_data.data() + hs_from);
            const size_t hs_length = static_cast<size_t>(haystack_offsets[i] - hs_from);

            size_t repl_from = replacement_offsets[static_cast<ssize_t>(i) - 1];
            const char * repl_data = reinterpret_cast<const char *>(replacement_data.data() + repl_from);
            const size_t repl_length = static_cast<size_t>(replacement_offsets[i] - repl_from);
            std::string_view replacement(repl_data, repl_length);

            /// The instruction list is rebuilt for every row from that row's replacement.
            Instructions instructions = createInstructions(replacement, num_captures, budget);

            processString(hs_data, hs_length, res_data, res_offset, searcher, num_captures, instructions, budget);
            res_offsets[i] = res_offset;
        }
    }

    static void vectorVectorVector(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offsets,
        ColumnString::CharsView replacement_data,
        ColumnString::OffsetsView replacement_offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count,
        const std::function<void()> & check_cancellation = {})
    {
        chassert(haystack_offsets.size() == needle_offsets.size());
        chassert(needle_offsets.size() == replacement_offsets.size());

        CancellationBudget budget(check_cancellation);

        ColumnString::Offset res_offset = 0;
        res_data.reserve(haystack_data.size());
        res_offsets.resize(input_rows_count);

        auto regexp_options = createRegexpOptions();

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            size_t hs_from = haystack_offsets[static_cast<ssize_t>(i) - 1];
            const char * hs_data = reinterpret_cast<const char *>(haystack_data.data() + hs_from);
            const size_t hs_length = static_cast<size_t>(haystack_offsets[i] - hs_from);

            size_t ndl_from = needle_offsets[static_cast<ssize_t>(i) - 1];
            const char * ndl_data = reinterpret_cast<const char *>(needle_data.data() + ndl_from);
            const size_t ndl_length = static_cast<size_t>(needle_offsets[i] - ndl_from);
            std::string_view needle(ndl_data, ndl_length);

            if (needle.empty())
            {
                res_data.insert(res_data.end(), hs_data, hs_data + hs_length);
                res_offsets[i] = res_offsets[static_cast<ssize_t>(i) - 1] + hs_length;
                res_offset = res_offsets[i];
                /// This branch skips every other checkpoint, so the copied row must be charged here.
                budget.charge(hs_length);
                continue;
            }

            size_t repl_from = replacement_offsets[static_cast<ssize_t>(i) - 1];
            const char * repl_data = reinterpret_cast<const char *>(replacement_data.data() + repl_from);
            const size_t repl_length = static_cast<size_t>(replacement_offsets[i] - repl_from);
            std::string_view replacement(repl_data, repl_length);

            /// Per-row matcher construction, its cost scales with the pattern rather than the haystack.
            budget.charge(needle.size());

            checkPatternSize(needle);
            re2::RE2 searcher(needle, regexp_options);
            if (!searcher.ok())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is not a valid re2 pattern: {}", searcher.error());

            int num_captures = std::min(searcher.NumberOfCapturingGroups() + 1, max_captures);
            Instructions instructions = createInstructions(replacement, num_captures, budget);

            processString(hs_data, hs_length, res_data, res_offset, searcher, num_captures, instructions, budget);
            res_offsets[i] = res_offset;
        }
    }

    static void vectorFixedConstantConstant(
        ColumnString::CharsView haystack_data,
        size_t n,
        const String & needle,
        const String & replacement,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count,
        const std::function<void()> & check_cancellation = {})
    {
        CancellationBudget budget(check_cancellation);

        if (needle.empty())
        {
            chassert(input_rows_count == haystack_data.size() / n);
            res_data.assign(haystack_data.begin(), haystack_data.end());
            res_offsets.resize(input_rows_count);
            /// Per-row loop over an unbounded row count, see the same charge in `ReplaceStringImpl`.
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                res_offsets[i] = (i + 1) * n;
                budget.charge();
            }
            return;
        }

        ColumnString::Offset res_offset = 0;
        res_data.reserve(haystack_data.size());
        res_offsets.resize(input_rows_count);

        auto regexp_options = createRegexpOptions();

        checkPatternSize(needle);
        re2::RE2 searcher(needle, regexp_options);
        if (!searcher.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is not a valid re2 pattern: {}", searcher.error());

        int num_captures = std::min(searcher.NumberOfCapturingGroups() + 1, max_captures);
        Instructions instructions = createInstructions(replacement, num_captures, budget);

        ResultCache cache;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            size_t from = i * n;
            const char * hs_data = reinterpret_cast<const char *>(haystack_data.data() + from);
            const size_t hs_length = n;

            if (!cache.tryAppend({hs_data, hs_length}, res_data, res_offset, budget))
            {
                const size_t result_offset = res_offset;
                processString(hs_data, hs_length, res_data, res_offset, searcher, num_captures, instructions, budget);
                cache.add({hs_data, hs_length}, result_offset, res_offset - result_offset);
            }
            res_offsets[i] = res_offset;
        }
    }
};

}
