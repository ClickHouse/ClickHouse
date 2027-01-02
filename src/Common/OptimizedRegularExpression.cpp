#include <cstring>
#include <limits>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/PODArray.h>
#include <Common/checkStackSize.h>
#include <Common/OptimizedRegularExpression.h>

#include <Common/RegexpUtils.h>
#include <Common/StringSearcher.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>

constexpr size_t MIN_LENGTH_FOR_STRSTR = 3;
constexpr size_t MAX_SUBPATTERNS = 1024;


namespace DB
{
    namespace ErrorCodes
    {
        extern const int CANNOT_COMPILE_REGEXP;
    }
}

namespace
{

using DB::RegexpMatchKind;

struct Literal
{
    std::string literal;
    bool prefix{}; /// this literal string is the prefix of the whole string.
    bool suffix{}; /// this literal string is the suffix of the whole string.
    void clear()
    {
        literal.clear();
        prefix = false;
        suffix = false;
    }
};

using Literals = std::vector<Literal>;

size_t shortest_literal_length(const Literals & literals)
{
    if (literals.empty()) return 0;
    size_t shortest = std::numeric_limits<size_t>::max();
    for (const auto & lit : literals)
        shortest = std::min(shortest, lit.literal.size());
    return shortest;
}

const char * skipNameCapturingGroup(const char * pos, size_t offset, const char * end)
{
    const char special = *(pos + offset) == '<' ? '>' : '\'';
    offset ++;
    while (pos + offset < end)
    {
        const char cur = *(pos + offset);
        if (cur == special)
        {
            return pos + offset;
        }
        /// re2 accepts Unicode letters, digits, marks and connector punctuation in a group name (`IsValidCaptureName`),
        /// that is `[0-9A-Za-z_]` in ASCII. Take every byte of a multi-byte UTF-8 character as well: re2 validates the name.
        if (('0' <= cur && cur <= '9') || ('a' <= cur && cur <= 'z') || ('A' <= cur && cur <= 'Z') || cur == '_'
            || static_cast<unsigned char>(cur) >= 0x80)
            offset ++;
        else
            return pos;
    }
    return pos;
}

/// Skips an escape sequence unsupported by the trivial-substring analysis.
/// Consumes arguments of hex, octal and Unicode property escapes, and the body of
/// `\Q...\E` quoted literals, so they are not treated as regexp-meaningful literals.
/// `pos` points at the character right after the backslash.
const char * skipUnsupportedEscape(const char * pos, const char * end)
{
    if (pos == end)
        return pos;

    auto is_octal_digit = [](char c) { return c >= '0' && c <= '7'; };

    if (*pos == 'x')
    {
        ++pos;
        if (pos != end && *pos == '{')
        {
            while (pos != end && *pos != '}')
                ++pos;
            if (pos != end)
                ++pos;
        }
        else
        {
            for (size_t i = 0; i < 2 && pos != end && isHexDigit(*pos); ++i)
                ++pos;
        }
    }
    else if (*pos == 'p' || *pos == 'P')
    {
        /// Unicode property: one-letter `\pL`/`\PN` or braced `\p{...}`/`\P{...}`.
        ++pos;
        if (pos != end && *pos == '{')
        {
            while (pos != end && *pos != '}')
                ++pos;
            if (pos != end)
                ++pos;
        }
        else if (pos != end)
        {
            ++pos;
        }
    }
    else if (*pos == 'Q')
    {
        /// `\Q...\E` quoted literal: consume through the closing `\E` so the body (which may
        /// contain regexp punctuation) is not parsed as regexp syntax.
        ++pos;
        while (pos != end)
        {
            if (*pos == '\\' && pos + 1 != end && *(pos + 1) == 'E')
            {
                pos += 2;
                break;
            }
            ++pos;
        }
    }
    else if (is_octal_digit(*pos))
    {
        for (size_t i = 0; i < 3 && pos != end && is_octal_digit(*pos); ++i)
            ++pos;
    }
    else
    {
        ++pos;
    }

    return pos;
}

/// Recognizes a POSIX named class such as `[:alpha:]` or `[:^digit:]` written inside a character
/// class, and returns the position right after its closing `:]`. `pos` points at the `[`.
/// When this is not a named class, re2 reads the `[` as a literal member of the enclosing class,
/// and the returned position is just the next character.
/// `last_close` is the start of the last `:]` in the regexp, or nullptr if there is none.
const char * skipPosixNamedClass(const char * pos, const char * end, const char * last_close)
{
    if (end - pos <= 2 || pos[1] != ':')
        return pos + 1;

    /// No `:]` left, so the scan below would fail. Checking this first keeps a pattern with many `[:`
    /// and no `:]` linear: otherwise each `[:` rescans the rest of the regexp.
    if (last_close == nullptr || last_close < pos + 2)
        return pos + 1;

    /// re2 looks for the closing `:]` in the whole rest of the regexp, not only up to the `]` that
    /// ends the enclosing class, and reads the `[` as a literal when there is none.
    for (const char * name_end = pos + 2; name_end <= end - 2; ++name_end)
        if (name_end[0] == ':' && name_end[1] == ']')
            return name_end + 2;

    return pos + 1;
}

/// Returns the `]` that ends the class whose body starts at `pos`, or `end`. As in re2's `ParseCharClass`, a `]` first
/// in the body is a member and a range's upper bound is one character: the `[` in `[!-[:]` is not a named class.
/// `last_close` is as in `skipPosixNamedClass`.
const char * findCharacterClassEnd(const char * pos, const char * end, bool is_utf8, const char * last_close)
{
    auto skip_character = [end, is_utf8](const char * p)
    {
        if (*p == '\\')
            return skipUnsupportedEscape(p + 1, end);
        ++p;
        while (is_utf8 && p != end && DB::UTF8::isContinuationOctet(static_cast<UInt8>(*p)))
            ++p;
        return p;
    };

    if (pos != end && *pos == '^')
        ++pos;

    for (bool first = true; pos != end && (*pos != ']' || first); first = false)
    {
        if (*pos == '[')
        {
            const char * named_class_end = skipPosixNamedClass(pos, end, last_close);
            if (named_class_end != pos + 1)
            {
                pos = named_class_end;
                continue;
            }
        }

        /// `\d`, `\pL` or `\p{Greek}` is a set of characters, which cannot start a range.
        if (*pos == '\\' && end - pos >= 2 && std::string_view("dDsSwWpP").contains(pos[1]))
        {
            pos = skipUnsupportedEscape(pos + 1, end);
            continue;
        }

        pos = skip_character(pos);
        if (end - pos >= 2 && pos[0] == '-' && pos[1] != ']')
            pos = skip_character(pos + 1);
    }

    return pos;
}

/// re2 resolves `\<non-alphanumeric>` to that character itself, unlike a sequence such as `\d` or `\x41`.
bool isEscapedLiteral(char c)
{
    return isASCII(c) && !isAlphaNumericASCII(c);
}

/// Whether re2 reads `regexp` as UTF-8. The constructor retries a pattern that re2 rejects as ill-formed UTF-8 in
/// Latin-1, where every byte is a character. re2 also accepts an encoded surrogate, unlike `UTF8::isLegalSequence`.
bool isReadAsUTF8(std::string_view regexp)
{
    const auto * pos = reinterpret_cast<const UInt8 *>(regexp.data());
    const auto * end = pos + regexp.size();
    while (pos != end)
    {
        const size_t length = DB::UTF8::seqLength(*pos);
        if (length > static_cast<size_t>(end - pos))
            return false;
        const bool is_surrogate = length == 3 && pos[0] == 0xED && DB::UTF8::isContinuationOctet(pos[1])
            && DB::UTF8::isContinuationOctet(pos[2]);
        if (!DB::UTF8::isLegalSequence(pos, length) && !is_surrogate)
            return false;
        pos += length;
    }
    return true;
}

/// Recognizes `^literal`, `literal$` and `^literal$`: `^` and `$` are anchors only at the ends.
RegexpMatchKind analyzeAnchoredLiteral(std::string_view regexp, std::string_view required_substring)
{
    bool anchor_start = false;
    bool anchor_end = false;
    size_t matched = 0;

    auto take = [&](char c)
    {
        if (matched == required_substring.size() || required_substring[matched] != c)
            return false;
        ++matched;
        return true;
    };

    const char * pos = regexp.data();
    const char * const end = regexp.data() + regexp.size();

    if (pos != end && *pos == '^')
    {
        anchor_start = true;
        ++pos;
    }

    while (pos != end)
    {
        switch (*pos)
        {
            case '\\':
            {
                ++pos;
                if (pos == end)
                    return RegexpMatchKind::General;

                if (!isEscapedLiteral(*pos) || !take(*pos))
                    return RegexpMatchKind::General;
                break;
            }

            case '$':
                if (pos + 1 != end)
                    return RegexpMatchKind::General;
                anchor_end = true;
                break;

            /// `]` and `}` are rejected as well, even though re2 takes a lone one literally.
            case '^': case '.': case '[': case ']': case '(': case ')':
            case '{': case '}': case '*': case '+': case '?': case '|':
                return RegexpMatchKind::General;

            default:
                if (!take(*pos))
                    return RegexpMatchKind::General;
                break;
        }
        ++pos;
    }

    /// An empty literal (`^`, `$`, `^$`) is left to re2: its match is empty, which callers would have to model.
    if ((!anchor_start && !anchor_end) || matched == 0 || matched != required_substring.size())
        return RegexpMatchKind::General;

    if (anchor_start && anchor_end)
        return RegexpMatchKind::Exact;

    return anchor_start ? RegexpMatchKind::Prefix : RegexpMatchKind::Suffix;
}

const char * analyzeImpl(
    std::string_view regexp,
    const char * pos,
    Literal & required_substring,
    bool & is_trivial,
    bool & has_capture,
    Literals & global_alternatives,
    bool is_utf8,
    const char * last_posix_close,
    bool has_case_insensitive_flag = false,
    bool * seen_case_insensitive_flag = nullptr)
{
    checkStackSize();

    /** The expression is trivial if all the metacharacters in it are escaped.
      * The non-alternative string is
      *  a string outside parentheses,
      *  in which all metacharacters are escaped,
      *  and also if there are no '|' outside the brackets,
      *  and also avoid substrings of the form `http://` or `www` and some other
      *   (this is the hack for typical use case in web analytics applications).
      */
    const char * begin = pos;
    const char * end = regexp.data() + regexp.size();
    bool is_first_call = begin == regexp.data();
    int depth = 0;
    is_trivial = !has_case_insensitive_flag;
    has_capture = false;
    bool is_prefix = true;
    required_substring.clear();
    bool has_alternative_on_depth_0 = false;

    /// Substring with is_prefix.
    using Substring = std::pair<std::string, bool>;
    using Substrings = std::vector<Substring>;

    Substrings trivial_substrings(1);
    Substring * last_substring = &trivial_substrings.back();

    Literals cur_alternatives;

    auto finish_cur_alternatives = [&]()
    {
        if (cur_alternatives.empty() || has_case_insensitive_flag)
        {
            cur_alternatives.clear();
            return;
        }

        if (global_alternatives.empty())
        {
            global_alternatives = cur_alternatives;
            cur_alternatives.clear();
            return;
        }
        /// that means current alternatives have better quality.
        if (shortest_literal_length(global_alternatives) < shortest_literal_length(cur_alternatives))
        {
            global_alternatives.clear();
            global_alternatives = cur_alternatives;
        }
        cur_alternatives.clear();
    };

    auto finish_non_trivial_char = [&](bool create_new_substr = true)
    {
        is_trivial = false;
        if (create_new_substr)
            is_prefix = false;
        if (depth != 0)
            return;

        for (auto & alter : cur_alternatives)
        {
            if (alter.suffix)
            {
                alter.literal += last_substring->first;
                alter.suffix = false;
            }
        }

        finish_cur_alternatives();

        if (!last_substring->first.empty() && create_new_substr)
        {
            trivial_substrings.resize(trivial_substrings.size() + 1);
            last_substring = &trivial_substrings.back();
        }
    };

    /// Resolve the string or alters in a group (xxxxx)
    auto finish_group = [&](Literal & group_required_string, Literals & group_alternatives)
    {
        for (auto & alter : group_alternatives)
        {
            if (alter.prefix)
            {
                alter.literal = last_substring->first + alter.literal;
                alter.prefix = is_prefix;
            }
        }

        if (group_required_string.prefix)
        {
            last_substring->first += group_required_string.literal;
            last_substring->second = is_prefix;
        }
        else
        {
            finish_non_trivial_char();
            last_substring->first = group_required_string.literal;
            last_substring->second = false;
        }

        is_prefix = is_prefix && group_required_string.prefix && group_required_string.suffix;

        /// if we can still append, no need to finish it. e.g. abc(de)fg should capture abcdefg
        if (!last_substring->first.empty() && !group_required_string.suffix)
        {
            trivial_substrings.resize(trivial_substrings.size() + 1);
            last_substring = &trivial_substrings.back();
        }

        /// assign group alters to current alters.
        finish_cur_alternatives();
        cur_alternatives = std::move(group_alternatives);
    };

    bool in_curly_braces = false;
    bool in_square_braces = false;
    const char * square_braces_end = nullptr;

    while (pos != end)
    {
        switch (*pos)
        {
            case '\\':
            {
                ++pos;
                if (pos == end)
                {
                    /// A pattern ending in a lone backslash is invalid in re2 (`trailing \`). Leave it to
                    /// re2, which rejects it, instead of answering it as a literal search that silently
                    /// drops the backslash (`match(s, 'abc\')` would match every `abc`).
                    finish_non_trivial_char();
                    break;
                }

                if (isEscapedLiteral(*pos))
                    goto ordinary;

                /// An empty `\Q\E` quote is zero-width, so a quantifier after it applies to the character before it.
                if (depth == 0 && !in_square_braces && !last_substring->first.empty()
                    && DB::isZeroAllowingQuantifier(DB::skipZeroWidthConstructs(pos - 1, end), end))
                    DB::dropLastLiteral(last_substring->first);

                /// Consume the whole escape, so its argument bytes are not taken as a literal (issue #106382).
                finish_non_trivial_char();
                pos = skipUnsupportedEscape(pos, end);

                break;
            }

            case '|':
                is_trivial = false;
                is_prefix = false;
                ++pos;
                if (depth == 0)
                {
                    has_alternative_on_depth_0 = true;
                    goto finish;
                }
                break;

            case '(':
                /// bracket does not break is_prefix. for example abc(d) has a prefix 'abcd'
                is_trivial = false;
                if (!in_square_braces)
                {
                    bool is_non_capturing_group = false;
                    bool group_has_case_insensitive_flag = has_case_insensitive_flag;

                    /// it means flag negation
                    /// there are various possible flags
                    /// actually only imsU are supported by re2
                    auto is_flag_char = [](char x)
                    {
                        return x == '-' || x == 'i' || x == 'm' || x == 's' || x == 'U' || x == 'u';
                    };
                    auto set_case_insensitive_flag = [&](bool & flag)
                    {
                        if (seen_case_insensitive_flag)
                            *seen_case_insensitive_flag = true;
                        else
                            flag = true;
                    };
                    /// A flag group, `(?flags)` or `(?flags:regex)`. re2 also accepts an empty flag list, `(?)`.
                    if (end - pos > 2 && pos[1] == '?' && (is_flag_char(pos[2]) || pos[2] == ')'))
                    {
                        size_t offset = 2;
                        bool seen_i = false;
                        for (; pos + offset < end; ++offset)
                        {
                            if (pos[offset] == 'i')
                            {
                                /// Actually it can be negated case-insensitive flag. But we don't care.
                                seen_i = true;
                            }
                            else if (!is_flag_char(pos[offset]))
                                break;
                        }
                        pos += offset;
                        if (pos == end)
                            return pos;
                        /// if this group only contains flags, we have nothing to do.
                        if (*pos == ')')
                        {
                            if (seen_i)
                                set_case_insensitive_flag(has_case_insensitive_flag);
                            /// A flag group captures nothing - RE2 counts no capture group for
                            /// `(?i)` - and `extract` returns the whole match for such a pattern.
                            ++pos;
                            break;
                        }

                        /// `(?flags:regex)` sets the flags for the group it opens, and captures
                        /// nothing either.
                        if (*pos == ':')
                        {
                            is_non_capturing_group = true;
                            if (seen_i)
                                set_case_insensitive_flag(group_has_case_insensitive_flag);
                        }
                    }
                    /// (?:regex) means non-capturing parentheses group
                    else if (end - pos > 2 && pos[1] == '?' && pos[2] == ':')
                    {
                        is_non_capturing_group = true;
                        pos += 2;
                    }
                    else if (end - pos > 3 && pos[1] == '?' && (pos[2] == '<' || pos[2] == '\'' || (pos[2] == 'P' && pos[3] == '<')))
                    {
                        has_capture = true;
                        pos = skipNameCapturingGroup(pos, pos[2] == 'P' ? 3: 2, end);
                    }
                    Literal group_required_substr;
                    bool group_is_trival = true;
                    bool group_has_capture = false;
                    Literals group_alters;
                    pos = analyzeImpl(
                        regexp,
                        pos + 1,
                        group_required_substr,
                        group_is_trival,
                        group_has_capture,
                        group_alters,
                        is_utf8,
                        last_posix_close,
                        group_has_case_insensitive_flag,
                        seen_case_insensitive_flag);
                    /// pos should be ')', if not, then it is not a valid regular expression
                    if (pos == end)
                        return pos;

                    /// A capture anywhere counts: one seen before this group, one nested inside it,
                    /// or this group itself when it captures.
                    has_capture = has_capture || group_has_capture || !is_non_capturing_group;

                    /// For ()? or ()* or (){0,1}, we can just ignore the whole group.
                    if (DB::isZeroAllowingQuantifier(DB::skipZeroWidthConstructs(pos + 1, end), end))
                    {
                        finish_non_trivial_char();
                    }
                    else
                    {
                        finish_group(group_required_substr, group_alters);
                    }
                }
                ++pos;
                break;

            case '[':
                /// Inside an open class a `[` neither opens nor nests a class: where the class ends was found when it opened.
                if (in_square_braces)
                {
                    ++pos;
                    break;
                }

                in_square_braces = true;
                ++depth;
                square_braces_end = findCharacterClassEnd(pos + 1, end, is_utf8, last_posix_close);
                finish_non_trivial_char();
                ++pos;
                break;

            case ']':
                if (!in_square_braces)
                    goto ordinary;

                if (pos != square_braces_end)
                {
                    ++pos;
                    break;
                }

                --depth;
                if (depth == 0)
                    in_square_braces = false;
                finish_non_trivial_char();
                ++pos;
                break;

            case ')':
                if (!in_square_braces)
                {
                    goto finish;
                }
                ++pos;
                break;

            case '^': case '$': case '.': case '+':
                finish_non_trivial_char();
                ++pos;
                break;

            /// Quantifiers that allow a zero number of occurrences.
            case '{':
                in_curly_braces = true;
                [[fallthrough]];
            case '?':
                [[fallthrough]];
            case '*':
                if (depth == 0 && !last_substring->first.empty() && !in_square_braces)
                {
                    DB::dropLastLiteral(last_substring->first);
                }
                finish_non_trivial_char();
                ++pos;
                break;

            case '}':
                if (!in_curly_braces)
                    goto ordinary;

                in_curly_braces = false;
                ++pos;
                break;

            ordinary:   /// Normal, not escaped symbol.
            [[fallthrough]];
            default:
                /// A NUL byte (`\0`) lands here too: the pattern is length-based (RE2 matches `\0`
                /// literally), so it must be treated as an ordinary literal, not as end-of-pattern.
                if (depth == 0 && !in_curly_braces && !in_square_braces)
                {
                    /// record the first position of last string.
                    if (last_substring->first.empty())
                        last_substring->second = is_prefix;
                    last_substring->first.push_back(*pos);
                }
                ++pos;
                break;
        }
    }
finish:

    if (!is_trivial)
    {
        finish_non_trivial_char(false);
        /// we calculate required substring even though has_alternative_on_depth_0.
        /// we will clear the required substring after putting it to alternatives.
        if (!has_case_insensitive_flag)
        {
            /// We choose the non-alternative substring of the maximum length for first search.

            /// Tuning for typical usage domain
            auto tuning_strings_condition = [](const std::string & str)
            {
                return str != "://" && str != "http://" && str != "www" && str != "Windows ";
            };
            size_t max_length = 0;
            Substrings::const_iterator candidate_it = trivial_substrings.begin();
            for (Substrings::const_iterator it = trivial_substrings.begin(); it != trivial_substrings.end(); ++it)
            {
                if (it->first.size() > max_length && tuning_strings_condition(it->first))
                {
                    max_length = it->first.size();
                    candidate_it = it;
                }
            }

            if (max_length >= MIN_LENGTH_FOR_STRSTR || ((!is_first_call || has_alternative_on_depth_0) && max_length > 0))
            {
                required_substring.literal = candidate_it->first;
                required_substring.prefix = candidate_it->second;
                required_substring.suffix = candidate_it + 1 == trivial_substrings.end();
            }
        }
    }
    else if (!trivial_substrings.empty())
    {
        if (!has_case_insensitive_flag)
        {
            required_substring.literal = trivial_substrings.front().first;
            /// trivial string means the whole regex is a simple string literal, so the prefix and suffix should be true.
            required_substring.prefix = true;
            required_substring.suffix = true;
        }
    }

    /// if it is xxx|xxx|xxx, we should call the next xxx|xxx recursively and collect the result.
    if (has_alternative_on_depth_0)
    {
        /// compare the quality of required substring and alternatives and choose the better one.
        if (!has_case_insensitive_flag)
        {
            if (global_alternatives.empty() || shortest_literal_length(global_alternatives) < required_substring.literal.size())
                global_alternatives = {required_substring};
        }
        /// this two vals are useless, xxx|xxx cannot be trivial nor prefix.
        Literals next_alternatives;
        bool next_is_trivial = true;
        bool next_has_capture = false;
        pos = analyzeImpl(
            regexp, pos, required_substring, next_is_trivial, next_has_capture, next_alternatives, is_utf8, last_posix_close,
            has_case_insensitive_flag, seen_case_insensitive_flag);

        /// has_capture is true when all alternatives have captures
        has_capture &= next_has_capture;
        /// For xxx|xxx|xxx, we only combine the alternatives and return a empty required_substring.
        if (!has_case_insensitive_flag)
        {
            if (next_alternatives.empty() || shortest_literal_length(next_alternatives) < required_substring.literal.size())
                global_alternatives.push_back(required_substring);
            else
                global_alternatives.insert(global_alternatives.end(), next_alternatives.begin(), next_alternatives.end());
        }
        required_substring.clear();
    }

    if (has_case_insensitive_flag)
    {
        is_trivial = false;
        required_substring.clear();
        global_alternatives.clear();
    }

    return pos;

/*    std::cerr
        << "regexp: " << regexp
        << ", is_trivial: " << is_trivial
        << ", required_substring: " << required_substring
        << ", required_substring_is_prefix: " << required_substring_is_prefix
        << std::endl;*/
}
}

namespace DB
{
RegexpAnalysisResult OptimizedRegularExpression::analyze(std::string_view regexp_, bool ignore_case_insensitive_flags)
try
{
    if (regexp_.size() > max_pattern_size)
        return {};

    RegexpAnalysisResult r;
    Literals alternative_literals;
    Literal required_literal;
    const char * begin = regexp_.data(); // NOLINT(bugprone-suspicious-stringview-data-usage)
    const size_t last_posix_close = regexp_.rfind(":]");
    const char * last_close = last_posix_close == std::string_view::npos ? nullptr : begin + last_posix_close;
    analyzeImpl(
        regexp_, begin, required_literal, r.is_trivial, r.has_capture, alternative_literals, isReadAsUTF8(regexp_), last_close,
        /*has_case_insensitive_flag=*/ false, ignore_case_insensitive_flags ? &r.has_case_insensitive_flag : nullptr);
    r.required_substring = std::move(required_literal.literal);
    r.required_substring_is_prefix = required_literal.prefix;
    for (auto & lit : alternative_literals)
        r.alternatives.push_back(std::move(lit.literal));

    /// A literal dropped by the analysis above (too short, or tuned away like `www`) leaves nothing to compare against.
    if (r.is_trivial)
        r.match_kind = RegexpMatchKind::Substring;
    else
        r.match_kind = analyzeAnchoredLiteral(regexp_, r.required_substring);

    return r;
}
catch (...)
{
    LOG_ERROR(
        getLogger("OptimizeRegularExpression"), "Analyze RegularExpression failed, got error: {}", DB::getCurrentExceptionMessage(false));
    return {};
}

OptimizedRegularExpression::OptimizedRegularExpression(const std::string & regexp_, int options)
{
    /// Just three following options are supported
    if (options & (~(RE_CASELESS | RE_NO_CAPTURE | RE_DOT_NL)))
        throw DB::Exception(DB::ErrorCodes::CANNOT_COMPILE_REGEXP, "OptimizedRegularExpression: Unsupported option.");

    if (regexp_.size() > max_pattern_size)
        throw DB::Exception(DB::ErrorCodes::CANNOT_COMPILE_REGEXP,
            "OptimizedRegularExpression: the regular expression is too large: {} bytes, the maximum is {} bytes",
            regexp_.size(), max_pattern_size);

    RegexpAnalysisResult result = analyze(regexp_);
    required_substring = result.required_substring;
    is_trivial = result.is_trivial;
    has_capture = result.has_capture;
    required_substring_is_prefix = result.required_substring_is_prefix;
    match_kind = result.match_kind;
    is_case_insensitive = options & RE_CASELESS;

    /// A case-insensitive re2 folds Unicode (`k` also matches U+212A), which a byte comparison cannot reproduce.
    if (is_case_insensitive && isAnchoredLiteral())
        match_kind = RegexpMatchKind::General;

    bool is_no_capture = options & RE_NO_CAPTURE;
    bool is_dot_nl = options & RE_DOT_NL;

    number_of_subpatterns = 0;
    if (!is_trivial && !isAnchoredLiteral())
    {
        /// re2 patterns can be machine-generated and huge; bound them in error messages.
        /// Truncate on a UTF-8 code point boundary so a multi-byte character is not cut in half.
        auto for_message = [](const std::string & re) -> std::string
        {
            static constexpr size_t max_code_points = 256;
            const size_t bytes = DB::UTF8::computeBytesBeforeCodePoint(
                reinterpret_cast<const UInt8 *>(re.data()), re.size(), max_code_points);
            if (bytes >= re.size())
                return re;
            return re.substr(0, bytes) + "... (truncated, " + std::to_string(re.size()) + " bytes total)";
        };

        /// Compile the re2 regular expression.
        re2::RE2::Options regexp_options;

        /// Never write error messages to stderr. It's ignorant to do it from library code.
        regexp_options.set_log_errors(false);

        if (is_case_insensitive)
            regexp_options.set_case_sensitive(false);

        if (is_dot_nl)
            regexp_options.set_dot_nl(true);

        re2 = std::make_unique<re2::RE2>(regexp_, regexp_options);

        /// Fallback to latin1 to allow matching binary data.
        if (!re2->ok() && re2->error_code() == re2::RE2::ErrorCode::ErrorBadUTF8)
        {
            regexp_options.set_encoding(re2::RE2::Options::EncodingLatin1);
            re2 = std::make_unique<re2::RE2>(regexp_, regexp_options);
        }

        if (!re2->ok())
        {
            throw DB::Exception(DB::ErrorCodes::CANNOT_COMPILE_REGEXP,
                "OptimizedRegularExpression: cannot compile re2: {}, error: {}. "
                "Look at https://github.com/google/re2/wiki/Syntax "
                "for reference. Please note that if you specify regex as an SQL "
                "string literal, the slashes have to be additionally escaped. "
                "For example, to match an opening brace, write '\\(' -- "
                "the first slash is for SQL and the second one is for regex",
                for_message(regexp_), for_message(re2->error()));
        }

        if (!is_no_capture)
        {
            number_of_subpatterns = re2->NumberOfCapturingGroups();
            if (number_of_subpatterns > MAX_SUBPATTERNS)
                throw DB::Exception(DB::ErrorCodes::CANNOT_COMPILE_REGEXP, "OptimizedRegularExpression: too many subpatterns in regexp: {}", for_message(regexp_));
        }
    }

    if (!required_substring.empty())
    {
        if (is_case_insensitive)
            case_insensitive_substring_searcher = std::make_unique<ASCIICaseInsensitiveStringSearcher>(
                reinterpret_cast<UInt8 *>(required_substring.data()), required_substring.size());
        else
            case_sensitive_substring_searcher = std::make_unique<CaseSensitiveStringSearcher>(
                reinterpret_cast<UInt8 *>(required_substring.data()), required_substring.size());
    }
}

OptimizedRegularExpression::OptimizedRegularExpression(OptimizedRegularExpression && rhs) noexcept
    : required_substring(std::move(rhs.required_substring))
    , is_trivial(rhs.is_trivial)
    , has_capture(rhs.has_capture)
    , required_substring_is_prefix(rhs.required_substring_is_prefix)
    , is_case_insensitive(rhs.is_case_insensitive)
    , match_kind(rhs.match_kind)
    , re2(std::move(rhs.re2))
    , number_of_subpatterns(rhs.number_of_subpatterns)
{
    if (!required_substring.empty())
    {
        if (is_case_insensitive)
            case_insensitive_substring_searcher = std::make_unique<ASCIICaseInsensitiveStringSearcher>(
                reinterpret_cast<UInt8 *>(required_substring.data()), required_substring.size());
        else
            case_sensitive_substring_searcher = std::make_unique<CaseSensitiveStringSearcher>(
                reinterpret_cast<UInt8 *>(required_substring.data()), required_substring.size());
    }
}

OptimizedRegularExpression::~OptimizedRegularExpression() = default;

bool OptimizedRegularExpression::matchAnchoredLiteral(const char * subject, size_t subject_size, size_t & match_offset) const
{
    const size_t literal_size = required_substring.size();

    if (subject_size < literal_size)
        return false;

    if (match_kind == RegexpMatchKind::Exact && subject_size != literal_size)
        return false;

    /// `$` in re2 is the end of the text (`\z`, not `\Z`), so there is exactly one offset to compare at.
    const size_t offset = match_kind == RegexpMatchKind::Suffix ? subject_size - literal_size : 0;

    if (0 != memcmp(subject + offset, required_substring.data(), literal_size))
        return false;

    match_offset = offset;
    return true;
}

bool OptimizedRegularExpression::match(const char * subject, size_t subject_size) const
{
    if (isAnchoredLiteral())
    {
        size_t match_offset = 0;
        return matchAnchoredLiteral(subject, subject_size, match_offset);
    }

    const UInt8 * haystack = reinterpret_cast<const UInt8 *>(subject);
    const UInt8 * haystack_end = haystack + subject_size;

    if (is_trivial)
    {
        if (required_substring.empty())
            return true;

        if (is_case_insensitive)
            return haystack_end != case_insensitive_substring_searcher->search(haystack, subject_size);
        return haystack_end != case_sensitive_substring_searcher->search(haystack, subject_size);
    }

    if (!required_substring.empty())
    {
        if (is_case_insensitive)
        {
            if (haystack_end == case_insensitive_substring_searcher->search(haystack, subject_size))
                return false;
        }
        else
        {
            if (haystack_end == case_sensitive_substring_searcher->search(haystack, subject_size))
                return false;
        }
    }

    return re2->Match({subject, subject_size}, 0, subject_size, re2::RE2::UNANCHORED, nullptr, 0);
}

const UInt8 * OptimizedRegularExpression::searchRequiredSubstring(const UInt8 * haystack, size_t haystack_size) const
{
    chassert(!required_substring.empty());

    if (is_case_insensitive)
        return case_insensitive_substring_searcher->search(haystack, haystack_size);

    return case_sensitive_substring_searcher->search(haystack, haystack_size);
}


bool OptimizedRegularExpression::match(const char * subject, size_t subject_size, Match & match) const
{
    if (isAnchoredLiteral())
    {
        size_t match_offset = 0;
        if (!matchAnchoredLiteral(subject, subject_size, match_offset))
            return false;

        match.offset = match_offset;
        match.length = required_substring.size();
        return true;
    }

    const UInt8 * haystack = reinterpret_cast<const UInt8 *>(subject);
    const UInt8 * haystack_end = haystack + subject_size;

    if (is_trivial)
    {
        if (required_substring.empty())
            return true;

        const UInt8 * pos = nullptr;
        if (is_case_insensitive)
            pos = case_insensitive_substring_searcher->search(haystack, subject_size);
        else
            pos = case_sensitive_substring_searcher->search(haystack, subject_size);

        if (haystack_end == pos)
            return false;

        match.offset = pos - haystack;
        match.length = required_substring.size();
        return true;
    }

    if (!required_substring.empty())
    {
        const UInt8 * pos = nullptr;
        if (is_case_insensitive)
            pos = case_insensitive_substring_searcher->search(haystack, subject_size);
        else
            pos = case_sensitive_substring_searcher->search(haystack, subject_size);

        if (haystack_end == pos)
            return false;
    }

    std::string_view piece;

    if (!re2::RE2::PartialMatch({subject, subject_size}, *re2, &piece))
        return false;

    match.offset = piece.data() - subject;
    match.length = piece.length();
    return true;
}


unsigned OptimizedRegularExpression::match(const char * subject, size_t subject_size, size_t start_pos, MatchVec & matches, unsigned limit) const
{
    const UInt8 * haystack = reinterpret_cast<const UInt8 *>(subject);
    const UInt8 * haystack_end = haystack + subject_size;
    /// Search starts here, but the characters before it remain available as context for zero-width assertions.
    const UInt8 * search_begin = haystack + start_pos;

    matches.clear();

    if (limit == 0)
        return 0;

    limit = std::min(limit, number_of_subpatterns + 1);

    if (isAnchoredLiteral())
    {
        /// An anchored literal pattern has no subpatterns, so `limit` is clamped to 1 above.
        chassert(limit == 1);

        size_t match_offset = 0;
        if (!matchAnchoredLiteral(subject, subject_size, match_offset) || match_offset < start_pos)
            return 0;

        matches.emplace_back(Match{match_offset, required_substring.size()});
        return 1;
    }

    if (is_trivial)
    {
        if (required_substring.empty())
        {
            matches.emplace_back(Match{start_pos, 0});
            return 1;
        }

        const UInt8 * pos = nullptr;
        if (is_case_insensitive)
            pos = case_insensitive_substring_searcher->search(search_begin, haystack_end - search_begin);
        else
            pos = case_sensitive_substring_searcher->search(search_begin, haystack_end - search_begin);

        if (haystack_end == pos)
            return 0;

        Match match;
        match.offset = pos - haystack;
        match.length = required_substring.size();
        matches.push_back(match);
        return 1;
    }

    if (!required_substring.empty())
    {
        const UInt8 * pos = nullptr;
        if (is_case_insensitive)
            pos = case_insensitive_substring_searcher->search(search_begin, haystack_end - search_begin);
        else
            pos = case_sensitive_substring_searcher->search(search_begin, haystack_end - search_begin);

        if (haystack_end == pos)
            return 0;
    }

    DB::PODArrayWithStackMemory<std::string_view, 128> pieces(limit);

    if (!re2->Match({subject, subject_size}, start_pos, subject_size, re2::RE2::UNANCHORED, pieces.data(), static_cast<int>(pieces.size())))
    {
        return 0;
    }

    matches.resize(limit);
    for (size_t i = 0; i < limit; ++i)
    {
        if (pieces[i].empty())
        {
            matches[i].offset = std::string::npos;
            matches[i].length = 0;
        }
        else
        {
            matches[i].offset = pieces[i].data() - subject;
            matches[i].length = pieces[i].length();
        }
    }
    return limit;
}
}
