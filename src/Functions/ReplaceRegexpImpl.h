#pragma once

#include <Columns/ColumnString.h>
#include <Common/HashTable/HashMap.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>
#include <Functions/Regexps.h>
#include <Functions/ReplaceRegexpModeController.h>
#include <Functions/ReplaceStringImpl.h>
#include <Interpreters/JIT/CompileRegexp.h>
#include <base/arithmeticOverflow.h>
#include <base/types.h>

#include <functional>
#include <limits>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_STRING_SIZE;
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
    using ModeHint = ReplaceRegexpModeController::Hint;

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

    /// The literal every match must start the haystack with, e.g. `http` for '^https?://', or empty.
    static String getRequiredPrefix(const re2::RE2 & searcher)
    {
        String prefix;
        bool foldcase = false;
        re2::Regexp * suffix = nullptr;
        if (!searcher.Regexp()->RequiredPrefix(&prefix, &foldcase, &suffix))
            prefix.clear();
        if (suffix)
            suffix->Decref();
        if (foldcase)
            prefix.clear();
        return prefix;
    }

    /// Mirrors RE2's `IsAnchorStart`. For an anchored pattern with captures RE2 skips its DFA, so a
    /// capture-free existence check rejects faster; otherwise RE2 runs the DFA first anyway.
    static bool isAnchoredAtStart(const re2::RE2 & searcher)
    {
        re2::Regexp * re = searcher.Regexp();
        for (size_t depth = 0; re && depth < 4; ++depth)
        {
            switch (re->op())
            {
                case re2::kRegexpBeginText:
                    return true;
                case re2::kRegexpConcat:
                    if (re->nsub() == 0)
                        return false;
                    re = re->sub()[0];
                    break;
                case re2::kRegexpCapture:
                    re = re->sub()[0];
                    break;
                default:
                    return false;
            }
        }
        return false;
    }

    /// Returns whether at least one match was found.
    static bool processString(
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

        bool found_match = false;
        size_t copy_pos = 0;
        size_t match_pos = 0;

        /// It's possible to find empty match at the end of the string (e.g, '$' matches even an empty string), so non-strict comparison.
        while (match_pos <= haystack_length)
        {
            /// If no more replacements possible for current string
            bool can_finish_current_string = false;

            if (searcher.Match(haystack, match_pos, haystack_length, re2::RE2::Anchor::UNANCHORED, matches, num_captures))
            {
                found_match = true;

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

        return found_match;
    }

    /// `Instructions` for `processStringJIT`. The literals are in a padded buffer, so that they can be copied with
    /// `memcpySmallAllowReadWriteOverflow15` like the parts of the haystack.
    struct JITInstructions
    {
        struct Step
        {
            /// If not negative, the step substitutes this capturing group, otherwise it pastes the literal.
            int substitution_num;
            const char * literal;
            size_t literal_size;
        };

        VectorWithMemoryTracking<Step> steps;
        PaddedPODArray<char> literals;
        size_t num_substitutions = 0;

        explicit JITInstructions(const Instructions & source)
        {
            size_t literals_size = 0;
            for (const auto & instr : source)
                literals_size += instr.literal.size();
            /// Not resized later, so the pointers to the literals stay valid.
            literals.resize(literals_size);

            steps.reserve(source.size());
            size_t literal_pos = 0;
            for (const auto & instr : source)
            {
                if (instr.substitution_num >= 0)
                    ++num_substitutions;
                if (!instr.literal.empty())
                    memcpy(&literals[literal_pos], instr.literal.data(), instr.literal.size());
                steps.push_back({instr.substitution_num, literals.data() + literal_pos, instr.literal.size()});
                literal_pos += instr.literal.size();
            }
        }

        /// An upper bound of the size of the replacement of a match of `match_length` bytes with these captures.
        size_t replacementSizeBound(size_t match_length, const uint8_t * const * capture_starts, const uint8_t * const * capture_ends) const
        {
            /// Every capturing group is a part of the match, so this bound is cheap. Its excess stays in the capacity of the
            /// result, so if it can be large, the size is computed exactly.
            static constexpr size_t max_excess = 65536;
            size_t substitutions_bound = 0;
            if (!common::mulOverflow(num_substitutions, match_length, substitutions_bound) && substitutions_bound <= max_excess)
                return literals.size() + substitutions_bound;

            size_t size = literals.size();
            for (const auto & step : steps)
            {
                if (step.substitution_num < 0)
                    continue;
                const uint8_t * s = capture_starts[step.substitution_num];
                const uint8_t * e = capture_ends[step.substitution_num];
                if (s != nullptr && e != nullptr && common::addOverflow(size, static_cast<size_t>(e - s), size))
                    throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "The result of a regular expression replacement is too large");
            }
            return size;
        }
    };

    /// Parts of the result up to this size are copied by `processStringJIT` with `memcpySmallAllowReadWriteOverflow15`.
    static constexpr size_t max_small_copy_size = 128;

    /// `processString` for a JIT-compiled matcher (see `CompileRegexp.h`). Mirrors the loop above,
    /// but uses the native matcher to find matches and capture pointers for `\N` substitutions.
    /// `capture_starts`/`capture_ends` are scratch arrays of at least `RegexpJITMatcher::num_captures` elements.
    ///
    /// The loop over the matches is limited by the frontend of the CPU (on x86-64 it executes about 5.7 instructions per
    /// cycle, calling the matcher for every match), so it has few branches: the result is reserved once per match and every
    /// part of it is copied with `memcpySmallAllowReadWriteOverflow15` instead of a call to `memcpy`, unless it is long.
    static void processStringJIT(
        const char * haystack_data,
        size_t haystack_length,
        ColumnString::Chars & res_data,
        ColumnString::Offset & res_offset,
        RegexpJITSearcher & jit_searcher,
        const uint8_t ** capture_starts,
        const uint8_t ** capture_ends,
        const JITInstructions & instructions,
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
                /// The writes below do not check the capacity.
                size_t new_size = res_offset + bytes_to_copy;
                if (common::addOverflow(new_size, instructions.replacementSizeBound(match_length, capture_starts, capture_ends), new_size))
                    throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "The result of a regular expression replacement is too large");
                res_data.reserve(new_size);
                /// The unused capacity is not accessible under ASan, so the size is set before the writes and corrected after them.
                res_data.resize_assume_reserved(new_size);
                char * out = reinterpret_cast<char *>(res_data.data() + res_offset);
                memcpySmallAllowReadWriteOverflow15(out, haystack_data + copy_pos, bytes_to_copy);
                out += bytes_to_copy;
                copy_pos += bytes_to_copy + match_length;
                match_pos = copy_pos;

                /// Charged from inside the loop in chunks, see `processString`.
                size_t units_since_charge = 0;
                for (const auto & instr : instructions.steps)
                {
                    const char * replacement = instr.literal;
                    size_t replacement_size = instr.literal_size;
                    if (instr.substitution_num >= 0)
                    {
                        const uint8_t * s = capture_starts[instr.substitution_num];
                        const uint8_t * e = capture_ends[instr.substitution_num];
                        /// A capturing group that did not participate in the match has null pointers. The haystack
                        /// stands in for them, as the copy reads (and MSan unpoisons) the bytes after its source.
                        const bool participated = s != nullptr && e != nullptr;
                        replacement = participated ? reinterpret_cast<const char *>(s) : haystack_data;
                        replacement_size = participated ? e - s : 0;
                    }

                    /// The loop of `memcpySmallAllowReadWriteOverflow15` is slower than `memcpy` for long parts, such as a long
                    /// captured group. The branch is well predicted, as the size of a part is usually similar between matches.
                    if (replacement_size <= max_small_copy_size) [[likely]]
                        memcpySmallAllowReadWriteOverflow15(out, replacement, replacement_size);
                    else
                        memcpy(out, replacement, replacement_size);
                    out += replacement_size;
                    units_since_charge += 1 + replacement_size / CancellationBudget::bytes_per_unit;
                    if (units_since_charge >= CancellationBudget::units_per_instruction_charge)
                    {
                        budget.chargeUnits(units_since_charge);
                        units_since_charge = 0;
                    }
                }

                res_offset = out - reinterpret_cast<char *>(res_data.data());
                res_data.resize_assume_reserved(res_offset);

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
                else if (instructions.steps.empty() && match_pos == haystack_length)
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

    /// Calls `processStringJIT` for every row.
    /// Not inlined on purpose. The caller is compiled into one large function together with every other code
    /// path of `FunctionStringReplace::executeImpl`, and inside it the unrelated paths decide which variables of
    /// this loop stay in registers. The loop is sensitive to that: it calls the matcher for every match, keeps
    /// its state across these calls, and is bound by the dependencies between consecutive matches.
    NO_INLINE static void processStringsJIT(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        size_t input_rows_count,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        RegexpJITSearcher & jit_searcher,
        const uint8_t ** capture_starts,
        const uint8_t ** capture_ends,
        const Instructions & instructions,
        CancellationBudget budget)
    {
        const JITInstructions jit_instructions(instructions);
        ColumnString::Offset res_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            size_t from = haystack_offsets[static_cast<ssize_t>(i) - 1];

            const char * hs_data = reinterpret_cast<const char *>(haystack_data.data() + from);
            const size_t hs_length = static_cast<size_t>(haystack_offsets[i] - from);

            processStringJIT(hs_data, hs_length, res_data, res_offset, jit_searcher, capture_starts, capture_ends, jit_instructions, budget);
            res_offsets[i] = res_offset;
        }
    }

    /// Like calling `processString` for every row, but may run the regexp once per distinct haystack and copy
    /// the cached result for repeats; `ReplaceRegexpModeController` decides when that pays.
    /// Rows without the required prefix cannot match and are copied through directly.
    /// The result offset is a local and `budget` is taken by value, not by reference to the caller's variables:
    /// the closures below refer to them, and a closure that is not inlined makes what it refers to escape. The
    /// callers are inlined together with this function, so their variables would escape as well, and the code
    /// using them could no longer keep them in registers across calls.
    template <typename GetHaystack>
    static void processStringsDeduplicated(
        GetHaystack && get_haystack,
        size_t input_rows_count,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        const re2::RE2 & searcher,
        int num_captures,
        const Instructions & instructions,
        ReplaceRegexpModeController::Hint * mode_hint,
        CancellationBudget budget)
    {
        ColumnString::Offset res_offset = 0;

        struct CachedResult
        {
            UInt64 start;
            UInt64 length;
            bool matched;
        };

        HashMapWithSavedHash<std::string_view, CachedResult> results_cache;
        const String required_prefix = getRequiredPrefix(searcher);
        ReplaceRegexpModeController controller(mode_hint, isAnchoredAtStart(searcher) && num_captures > 1);
        /// Copied out of the controller so that the row loop keeps them in registers.
        ReplaceRegexpModeController::Window window = controller.carriedWindow();
        bool use_cache = controller.useCache();
        bool use_precheck = controller.usePrecheck();

        std::string_view prev_haystack;
        bool has_prev_haystack = false;
        CachedResult prev_result{0, 0, false};

        /// Charges the haystack the compare or lookup read as well as the copy.
        auto copy_cached = [&](const CachedResult & cached, size_t haystack_bytes_read)
        {
            res_data.resize(res_data.size() + cached.length);
            /// Not `memcpySmallAllowReadWriteOverflow15`: the source may end less than 15 bytes before the destination.
            if (cached.length)
                memcpy(&res_data[res_offset], &res_data[cached.start], cached.length);
            res_offset += cached.length;
            budget.chargeUnits((haystack_bytes_read + cached.length) / CancellationBudget::bytes_per_unit);
        };

        auto copy_unchanged = [&](std::string_view haystack)
        {
            res_data.resize(res_data.size() + haystack.size());
            memcpySmallAllowReadWriteOverflow15(&res_data[res_offset], haystack.data(), haystack.size());
            res_offset += haystack.size();
        };

        /// Returns whether the row matched.
        auto process_row = [&](std::string_view haystack)
        {
            if (use_precheck)
            {
                budget.charge(haystack.size());
                if (!searcher.Match(haystack, 0, haystack.size(), re2::RE2::Anchor::UNANCHORED, nullptr, 0))
                {
                    copy_unchanged(haystack);
                    budget.charge();
                    return false;
                }
            }
            return processString(haystack.data(), haystack.size(), res_data, res_offset, searcher, num_captures, instructions, budget);
        };

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.charge();

            const std::string_view haystack = get_haystack(i);
            const size_t row_units = haystack.size() + ReplaceRegexpModeController::row_cost_in_bytes;

            if (!haystack.starts_with(required_prefix))
            {
                window.units += row_units;
                copy_unchanged(haystack);
                budget.charge(haystack.size());
                res_offsets[i] = res_offset;
                continue;
            }

            if (window.rows == ReplaceRegexpModeController::window_rows_count)
            {
                controller.finishWindow(window);
                window = {};
                use_cache = controller.useCache();
                use_precheck = controller.usePrecheck();
            }
            window.units += row_units;
            ++window.rows;

            if (use_cache)
            {
                /// Cheaper than hashing for runs of equal values. Not in the plain mode: there it costs more
                /// than a regexp that decides after a few bytes. The previous value may be older than the
                /// previous row, which is fine, as equal haystacks have equal results.
                if (has_prev_haystack && haystack == prev_haystack)
                {
                    copy_cached(prev_result, haystack.size());
                    window.matched += prev_result.matched;
                    res_offsets[i] = res_offset;
                    continue;
                }

                const UInt64 result_start = res_offset;
                bool row_matched = false;
                typename HashMapWithSavedHash<std::string_view, CachedResult>::LookupResult it;
                bool inserted = false;
                results_cache.emplace(haystack, it, inserted);
                if (!inserted)
                {
                    copy_cached(it->getMapped(), haystack.size());
                    row_matched = it->getMapped().matched;
                }
                else
                {
                    budget.chargeUnits(haystack.size() / CancellationBudget::bytes_per_unit);
                    row_matched = process_row(haystack);
                    it->getMapped() = {result_start, res_offset - result_start, row_matched};
                }

                window.matched += row_matched;
                prev_haystack = haystack;
                has_prev_haystack = true;
                prev_result = {result_start, res_offset - result_start, row_matched};
            }
            else
                window.matched += process_row(haystack);

            res_offsets[i] = res_offset;
        }

        controller.finish(window);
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
        ReplaceRegexpModeController::Hint * mode_hint = nullptr,
        const std::function<void()> & check_cancellation = {})
    {
        CancellationBudget budget(check_cancellation);

        if (needle.empty())
        {
            res_data.assign(haystack_data.begin(), haystack_data.end());
            res_offsets.assign(haystack_offsets.begin(), haystack_offsets.end());
            return;
        }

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

            if constexpr (replace == ReplaceRegexpTraits::First)
            {
                if (instructions.size() == 1 && instructions[0].substitution_num >= 0)
                {
                    vectorFirstSingleGroupJIT(
                        haystack_data, haystack_offsets, res_data, res_offsets, input_rows_count, jit_searcher,
                        instructions[0].substitution_num, capture_starts.data(), capture_ends.data(), budget);
                    return;
                }
            }

            processStringsJIT(
                haystack_data, haystack_offsets, input_rows_count, res_data, res_offsets,
                jit_searcher, capture_starts.data(), capture_ends.data(), instructions, budget);
            return;
        }

        processStringsDeduplicated(
            [&](size_t i)
            {
                const size_t from = haystack_offsets[static_cast<ssize_t>(i) - 1];
                return std::string_view(
                    reinterpret_cast<const char *>(haystack_data.data() + from),
                    static_cast<size_t>(haystack_offsets[i] - from));
            },
            input_rows_count, res_data, res_offsets, searcher, num_captures, instructions, mode_hint, budget);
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
        ReplaceRegexpModeController::Hint * mode_hint = nullptr,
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

        res_data.reserve(haystack_data.size());
        res_offsets.resize(input_rows_count);

        auto regexp_options = createRegexpOptions();

        checkPatternSize(needle);
        re2::RE2 searcher(needle, regexp_options);
        if (!searcher.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pattern argument is not a valid re2 pattern: {}", searcher.error());

        int num_captures = std::min(searcher.NumberOfCapturingGroups() + 1, max_captures);
        Instructions instructions = createInstructions(replacement, num_captures, budget);

        processStringsDeduplicated(
            [&](size_t i) { return std::string_view(reinterpret_cast<const char *>(haystack_data.data() + i * n), n); },
            input_rows_count, res_data, res_offsets, searcher, num_captures, instructions, mode_hint, budget);
    }
};

}
