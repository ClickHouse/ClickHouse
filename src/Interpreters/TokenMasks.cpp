#include <Interpreters/TokenMasks.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/re2.h>
#include <Interpreters/JIT/CompileRegexp.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <bit>
#include <bitset>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

/// A built-in or custom mask pattern. The fields used by every match come first.
struct TokenMasks::Pattern
{
    /// The JIT-compiled matcher of the pattern for the separators, or nullptr: then RE2 matches it.
    JITRegexpTokenMatcherFunc jit_func = nullptr;
    /// The match is accepted only if it contains a decimal digit.
    bool needs_digit = false;

    /// A pattern that begins with a run: `S+`, `S*` or `S{n,}` (`offset = 0`), or a character of `first` followed by one of
    /// these (`offset = 1`), then the rest `R`, where `S` is a set of characters. Within a run of `S` that follows a
    /// start `t`, a later start has a subset of the matches of `t`, because every way to split its run into `S` and `R`
    /// is also one for `t`. So if `t` has no match, the starts up to the end of the run have none either. The run is
    /// taken over the ASCII characters of `S` only, which are single bytes in both encodings; it may end earlier than the
    /// run of RE2, which is still correct, because fewer starts are skipped.
    struct LeadingRun
    {
        bool exists = false;
        /// Whether the checks below can reject a start, so the run is worth scanning before the match. Otherwise it is
        /// scanned only after a failed match, for the skip.
        bool can_reject = false;
        /// If `R` does not match the empty string and cannot begin with a character of `S`, it begins right after the
        /// run, with a byte of `follow`.
        bool has_follow = false;
        UInt8 offset = 0;
        UInt32 min_length = 0;
        /// The ASCII characters of the first character, if `offset = 1`.
        std::bitset<256> first;
        std::bitset<256> follow;
        /// The ASCII characters of `S`, which are scanned with SIMD.
        ByteSetLookup bytes;
    };

    LeadingRun leading_run;

    /// Not used by the matching itself.
    RegexpJITTokenMatcher jit;
    String regexp;
    bool latin1 = false;
    ByteSetLookup first_bytes;
};

struct TokenMasks::CompiledRegexp
{
    std::unique_ptr<re2::RE2> re;
    /// `re` followed by a separator, or nullptr if there are no separators. It is needed only if the longest match does
    /// not end at a base-token end, which is rare.
    std::unique_ptr<re2::RE2> re_before_separator;
};

namespace
{

/// The end of the run of bytes in `set` from `pos`.
size_t skipBytes(const ByteSetLookup & set, const char * data, size_t length, size_t pos)
{
    return set.find<false>(data + pos, data + length) - data;
}

/// True if a match of length `end` at `data` ends where a base token ends:
/// its last byte is not a separator, and it is followed by a separator or by the end of the input.
bool endsAtBaseTokenEnd(const ByteSetLookup & separators, const char * data, size_t length, size_t end)
{
    return end > 0 && !separators.contains(data[end - 1]) && (end == length || separators.contains(data[end]));
}

/// Returns the length of the longest match of `re` at `data` that ends at a base-token end, or 0. Not inlined, so that
/// the locals that RE2 takes by address do not add a stack protector to the caller.
NO_INLINE size_t matchToBaseTokenEnd(const TokenMasks::CompiledRegexp & compiled, const ByteSetLookup & separators, const char * data, size_t length)
{
    const re2::RE2 & re = *compiled.re;
    const re2::RE2 * re_before_separator = compiled.re_before_separator.get();
    const std::string_view text(data, length);
    std::string_view match;

    if (!re.Match(text, 0, length, re2::RE2::ANCHOR_START, &match, 1))
        return 0;

    if (endsAtBaseTokenEnd(separators, data, length, match.size()))
        return match.size();

    if (!re_before_separator)
        return 0;

    /// A shorter match does not reach the end of the input, so it ends at a base-token end only if a separator follows.
    /// The longest match followed by a separator may end inside a run of separators: then the next candidate ends where
    /// the run begins, so the search is repeated on the text up to there and one byte more for the separator.
    size_t search_end = length;
    while (re_before_separator->Match(text, 0, search_end, re2::RE2::ANCHOR_START, &match, 1))
    {
        const size_t end = match.size() - 1;
        if (endsAtBaseTokenEnd(separators, data, length, end))
            return end;

        size_t run_begin = end - 1;
        while (run_begin > 0 && separators.contains(data[run_begin - 1]))
            --run_begin;

        if (run_begin == 0)
            return 0;

        search_end = run_begin + 1;
    }

    return 0;
}

bool containsDigit(std::string_view text)
{
    return std::ranges::any_of(text, [](char c) { return isNumericASCII(c); });
}

/// The indexes of the built-in patterns in `builtin_pattern_definitions`, which are also their indexes in
/// `TokenMasks::patterns`.
enum BuiltinPatternIndex : size_t
{
    ISO_TIMESTAMP,
    ACCESS_LOG_TIMESTAMP,
    SYSLOG_TIMESTAMP,
    IPV4,
    IPV6,
    UUID,
    HEX_WITH_PREFIX,
    HEX,
    NUMBER,
    PATH,
    WINDOWS_PATH,
    URL,
    BUILTIN_PATTERN_COUNT,
};

struct BuiltinPatternDefinition
{
    BuiltinPatternIndex index;
    std::string_view mask;
    /// The definition of the pattern.
    std::string_view pattern;
    /// The match is accepted only if it contains a decimal digit (so that `deadbeef` is not `hex` and `DB::Add` is not
    /// `ip`). A shorter match has no more digits, so checking the longest match that ends at a base-token end is enough.
    bool needs_digit;
};

/// The built-in masks. Tokens in index parts depend on these patterns: a changed pattern needs a new mask name.
/// No pattern can begin with a separator of `splitByNonAlpha`, because masks are tried only at base-token starts.
constexpr BuiltinPatternDefinition builtin_pattern_definitions[] = {
    /// ISO 8601.
    {ISO_TIMESTAMP, "timestamp", R"(\d{4}-\d{2}-\d{2}(?:[t ]\d{2}:\d{2}(?::\d{2})?(?:[.,]\d+)?(?:z|[+-]\d{2}(?::?\d{2})?)?)?)", false},
    /// Access log, without the brackets.
    {ACCESS_LOG_TIMESTAMP, "timestamp", R"(\d{2}/[a-z]{3}/\d{4}:\d{2}:\d{2}:\d{2} [+-]\d{4})", false},
    /// Syslog.
    {SYSLOG_TIMESTAMP, "timestamp", R"((?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec) [ \d]\d \d{2}:\d{2}:\d{2})", false},
    /// IPv4, without the port.
    {IPV4, "ip", R"(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})", false},
    /// IPv6, the forms beginning with a hexadecimal group.
    {IPV6, "ip", R"((?:[0-9a-f]{1,4}:){7}[0-9a-f]{1,4}|(?:[0-9a-f]{1,4}:){1,6}:(?:[0-9a-f]{1,4}:){0,5}[0-9a-f]{1,4})", true},
    {UUID, "uuid", R"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", false},
    {HEX_WITH_PREFIX, "hex", R"(0x[0-9a-f]+)", false},
    {HEX, "hex", R"([0-9a-f]{8,})", true},
    /// No sign: a sign is a separator.
    {NUMBER, "number", R"(\d+(?:\.\d+)?(?:e[-+]?\d+)?[a-z]*)", false},
    /// Segments joined by two or more slashes, from the first segment.
    {PATH, "path", R"([a-z0-9._\-~%+@]+(?:[/\\][a-z0-9._\-~%+@]+){2,})", false},
    /// Windows drive.
    {WINDOWS_PATH, "path", R"([a-z]:\\[a-z0-9._\-~%+@/\\]+)", false},
    {URL, "url", R"([a-z][a-z0-9+.\-]*://[^\s]+)", false},
};

static_assert(std::size(builtin_pattern_definitions) == BUILTIN_PATTERN_COUNT);
static_assert(BUILTIN_PATTERN_COUNT <= TokenMasks::MAX_BUILTIN_PATTERNS);
static_assert(std::ranges::all_of(builtin_pattern_definitions, [](const auto & definition)
{
    return &definition - builtin_pattern_definitions == static_cast<ptrdiff_t>(definition.index);
}));

constexpr ByteSetLookup path_segment_chars = ByteSetLookup::fromPredicate([](char c)
{
    return isAlphaNumericASCII(c) || c == '.' || c == '_' || c == '-' || c == '~' || c == '%' || c == '+' || c == '@';
});

constexpr ByteSetLookup url_scheme_chars = ByteSetLookup::fromPredicate([](char c)
{
    return isAlphaNumericASCII(c) || c == '+' || c == '.' || c == '-';
});

/// The end of the slash-joined segments of a would-be path at `data`. If the start at `data` has no match, neither has a
/// start in a later segment: its matches end two slashes later, where the matches of `data` can end too.
size_t pathEnd(const char * data, size_t length)
{
    size_t pos = skipBytes(path_segment_chars, data, length, 0);
    while (pos + 1 < length && (data[pos] == '/' || data[pos] == '\\') && path_segment_chars.contains(data[pos + 1]))
        pos = skipBytes(path_segment_chars, data, length, pos + 1);
    return pos;
}

/// The runs of `path` and `url` are first measured in a window of this many bytes with SIMD, and beyond it only if they
/// fill it.
constexpr size_t RUN_WINDOW = 2 * ByteSetLookup::BLOCK_SIZE;

/// Copies the `length < RUN_WINDOW` bytes at `data` into the zeroed `window` with fixed-size copies, which are inlined,
/// unlike a copy of a variable size.
ALWAYS_INLINE void copyShortInput(char * __restrict window, const char * __restrict data, size_t length)
{
    static_assert(RUN_WINDOW == 32);
    if (length >= 16)
    {
        memcpy(window, data, 16);
        memcpy(window + length - 16, data + length - 16, 16);
    }
    else if (length >= 8)
    {
        memcpy(window, data, 8);
        memcpy(window + length - 8, data + length - 8, 8);
    }
    else if (length >= 4)
    {
        memcpy(window, data, 4);
        memcpy(window + length - 4, data + length - 4, 4);
    }
    else
    {
        for (size_t i = 0; i < length; ++i)
            window[i] = data[i];
    }
}

/// The end of the run of `set` from `from` at `data`. The bytes of `window` are those of `data`, zeros past its end.
ALWAYS_INLINE size_t runEnd(const ByteSetLookup & set, const char * window, const char * data, size_t length, size_t from)
{
    const UInt32 bits = set.matchBlock(window) | (set.matchBlock(window + ByteSetLookup::BLOCK_SIZE) << ByteSetLookup::BLOCK_SIZE);
    const size_t end = from + std::countr_one(bits >> from);
    return end == RUN_WINDOW ? skipBytes(set, data, length, RUN_WINDOW) : end;
}

/// Necessary conditions for a match of the built-in patterns in `candidates` at once, so that most of them run no
/// matcher: bit `i` is cleared if `builtin_pattern_definitions[i]` cannot match at `data`. The first byte is already
/// checked by the first-byte table. The rejection of `path` and `url` is the check of the byte after their leading run
/// (see `TokenMasks::Pattern::LeadingRun`), so it sets `no_match_until`, which keeps a scan linear.
UInt64 precheckBuiltinPatterns(const char * data, size_t length, UInt64 candidates, const char ** no_match_until)
{
    auto at = [&](size_t i) { return i < length ? data[i] : '\0'; };
    auto has = [&](BuiltinPatternIndex index) { return (candidates >> index) & 1; };
    auto skipped = [&](BuiltinPatternIndex index) { return no_match_until[index] && data < no_match_until[index]; };

    /// A start with a digit is a number.
    UInt64 result = candidates & (1ull << NUMBER);
    auto set = [&](BuiltinPatternIndex index, bool condition) { result |= static_cast<UInt64>(condition) << index; };

    /// The length of the run of bytes satisfying `predicate` from 1, up to `limit`.
    auto run = [&](auto && predicate, size_t limit)
    {
        size_t i = 1;
        while (i < limit && predicate(at(i)))
            ++i;
        return i;
    };

    if (has(ISO_TIMESTAMP))
        set(ISO_TIMESTAMP, length >= 10 && at(4) == '-' && run(isNumericASCII, 4) == 4);
    /// 04/Nov/2026:10:15:30 +0000
    if (has(ACCESS_LOG_TIMESTAMP))
        set(ACCESS_LOG_TIMESTAMP, length >= 26 && at(2) == '/' && at(6) == '/' && isNumericASCII(at(1)));
    /// Nov 15 10:15:30
    if (has(SYSLOG_TIMESTAMP))
        set(SYSLOG_TIMESTAMP, length >= 15 && at(3) == ' ');
    if (has(IPV4))
        set(IPV4, at(run(isNumericASCII, 3)) == '.');
    if (has(IPV6))
        set(IPV6, at(run(isHexDigit, 4)) == ':');
    if (has(UUID))
        set(UUID, length >= 36 && at(8) == '-');
    if (has(HEX_WITH_PREFIX))
        set(HEX_WITH_PREFIX, (at(1) == 'x' || at(1) == 'X') && isHexDigit(at(2)));
    if (has(HEX))
        set(HEX, run(isHexDigit, 8) == 8);
    if (has(WINDOWS_PATH))
        set(WINDOWS_PATH, length >= 4 && at(1) == ':' && at(2) == '\\');

    const bool check_path = has(PATH) && !skipped(PATH);
    const bool check_url = has(URL) && !skipped(URL);
    if (!check_path && !check_url)
        return result;

    /// The bytes past the end are zeros, which are in no set.
    char padded[RUN_WINDOW] = {};
    const char * window = data;
    if (length < RUN_WINDOW)
    {
        copyShortInput(padded, data, length);
        window = padded;
    }

    if (check_path)
    {
        const size_t segment_end = runEnd(path_segment_chars, window, data, length, 0);
        const bool possible = segment_end < length && (data[segment_end] == '/' || data[segment_end] == '\\');
        set(PATH, possible);
        if (!possible)
            no_match_until[PATH] = data + segment_end;
    }

    if (check_url)
    {
        const size_t scheme_end = runEnd(url_scheme_chars, window, data, length, 1);
        const bool possible = scheme_end < length && data[scheme_end] == ':';
        set(URL, possible);
        if (!possible)
            no_match_until[URL] = data + scheme_end;
    }

    return result;
}

/// RE2 needs memory for the compiled program and the DFA cache. The limit is fixed, so that a definition of custom masks
/// is accepted or rejected the same way on every server.
constexpr int64_t CUSTOM_MASKS_MAX_MEM = 8 << 20;

re2::RE2::Options getOptions(bool latin1)
{
    re2::RE2::Options options;
    options.set_encoding(latin1 ? re2::RE2::Options::EncodingLatin1 : re2::RE2::Options::EncodingUTF8);
    options.set_case_sensitive(false);
    options.set_longest_match(true);
    options.set_never_capture(true);
    options.set_log_errors(false);
    options.set_max_mem(CUSTOM_MASKS_MAX_MEM);
    return options;
}

/// Compiles `pattern` followed by one of `separators`, which are ASCII and matched case-sensitively. Returns nullptr if
/// there are no separators. The caller checks `ok`.
std::unique_ptr<re2::RE2> compileBeforeSeparator(std::string_view pattern, const ByteSetLookup & separators, const re2::RE2::Options & options)
{
    String separator_class;
    for (size_t byte = 0; byte < 0x80; ++byte)
    {
        if (separators.contains(static_cast<char>(byte)))
            separator_class += fmt::format("\\x{{{:x}}}", byte);
    }

    if (separator_class.empty())
        return nullptr;

    return std::make_unique<re2::RE2>(fmt::format("(?:{})(?-i:[{}])", pattern, separator_class), options);
}

/// What a node of a parse tree can start with, and whether it can match the empty string.
struct FirstBytesInfo
{
    std::bitset<256> bytes;
    bool nullable = false;
};

/// Computes `FirstBytesInfo` of a parse tree bottom-up. The result is a superset, because it is only a filter.
/// Also detects anchors and word-boundary assertions.
class FirstBytesWalker : public re2::Regexp::Walker<FirstBytesInfo>
{
public:
    /// `re2::Regexp::Walker` leaves its `max_visits_` uninitialized until `Walk` sets it.
    explicit FirstBytesWalker(bool latin1_) : latin1(latin1_) {} // NOLINT(clang-analyzer-optin.cplusplus.UninitializedObject)

    bool has_assertion = false;

    FirstBytesInfo PostVisit(re2::Regexp * re, FirstBytesInfo /*parent_arg*/, FirstBytesInfo /*pre_arg*/, FirstBytesInfo * child_args, int nchild_args) override
    {
        FirstBytesInfo result;

        switch (re->op())
        {
            case re2::kRegexpNoMatch:
                break;
            case re2::kRegexpEmptyMatch:
                result.nullable = true;
                break;
            case re2::kRegexpLiteral:
                addRune(result.bytes, re->rune(), (re->parse_flags() & re2::Regexp::FoldCase) != 0);
                break;
            case re2::kRegexpLiteralString:
                if (re->nrunes() > 0)
                    addRune(result.bytes, re->runes()[0], (re->parse_flags() & re2::Regexp::FoldCase) != 0);
                else
                    result.nullable = true;
                break;
            case re2::kRegexpConcat:
                /// The first element, and the next ones while all previous ones are nullable.
                result.nullable = true;
                for (int i = 0; i < nchild_args; ++i)
                {
                    result.bytes |= child_args[i].bytes;
                    if (!child_args[i].nullable)
                    {
                        result.nullable = false;
                        break;
                    }
                }
                break;
            case re2::kRegexpAlternate:
                for (int i = 0; i < nchild_args; ++i)
                {
                    result.bytes |= child_args[i].bytes;
                    result.nullable |= child_args[i].nullable;
                }
                break;
            case re2::kRegexpStar:
            case re2::kRegexpQuest:
                result.bytes = child_args[0].bytes;
                result.nullable = true;
                break;
            case re2::kRegexpPlus:
            case re2::kRegexpCapture:
                result = child_args[0];
                break;
            case re2::kRegexpRepeat:
                /// `max` is -1 for no upper bound.
                if (re->max() != 0)
                    result.bytes = child_args[0].bytes;
                result.nullable = re->min() == 0 || child_args[0].nullable;
                break;
            case re2::kRegexpAnyChar:
            case re2::kRegexpAnyByte:
                result.bytes.set();
                break;
            case re2::kRegexpCharClass:
                if (auto * char_class = re->cc())
                {
                    /// The first byte of the encoding grows with the code point, so a range of code points starts with
                    /// bytes from the first byte of its lowest to the first byte of its highest code point.
                    for (const auto & range : *char_class)
                    {
                        for (size_t byte = firstByte(range.lo); byte <= firstByte(range.hi); ++byte)
                            result.bytes.set(byte);
                    }
                }
                else
                {
                    result.bytes.set();
                }
                break;
            case re2::kRegexpBeginLine:
            case re2::kRegexpEndLine:
            case re2::kRegexpWordBoundary:
            case re2::kRegexpNoWordBoundary:
            case re2::kRegexpBeginText:
            case re2::kRegexpEndText:
                has_assertion = true;
                result.nullable = true;
                break;
            case re2::kRegexpHaveMatch:
                result.nullable = true;
                break;
        }

        return result;
    }

    FirstBytesInfo ShortVisit(re2::Regexp * /*re*/, FirstBytesInfo /*parent_arg*/) override
    {
        FirstBytesInfo result;
        result.bytes.set();
        result.nullable = true;
        return result;
    }

private:
    [[nodiscard]] size_t firstByte(int rune) const
    {
        const auto code_point = static_cast<size_t>(rune);
        if (latin1 || code_point < 0x80)
            return code_point;
        if (code_point < 0x800)
            return 0xC0 | (code_point >> 6);
        if (code_point < 0x10000)
            return 0xE0 | (code_point >> 12);
        return 0xF0 | (code_point >> 18);
    }

    void addRune(std::bitset<256> & bytes, int rune, bool fold_case) const
    {
        bytes.set(firstByte(rune));

        if (!fold_case)
            return;

        if (rune < 0x80)
        {
            const char c = static_cast<char>(rune);
            bytes.set(static_cast<UInt8>(toLowerASCII(c)));
            bytes.set(static_cast<UInt8>(toUpperASCII(c)));
        }
        else
        {
            /// Case folding of a non-ASCII letter may change the length of its encoding.
            for (size_t byte = 0x80; byte < 256; ++byte)
                bytes.set(byte);
        }
    }

    bool latin1;
};

ByteSetLookup toByteSetLookup(const std::bitset<256> & bytes)
{
    ByteSetLookup result;
    for (size_t byte = 0; byte < 256; ++byte)
    {
        if (bytes.test(byte))
            result.add(static_cast<char>(byte));
    }
    return result;
}

}

namespace
{

/// The ASCII characters that `re`, a regular expression for one character, can match, or nullopt if it is not one.
std::optional<ByteSetLookup> getAsciiCharacters(re2::Regexp * re)
{
    ByteSetLookup result;
    switch (re->op())
    {
        case re2::kRegexpLiteral:
        {
            const int rune = re->rune();
            const bool fold_case = (re->parse_flags() & re2::Regexp::FoldCase) != 0;
            if (rune >= 0x80)
            {
                /// A non-ASCII letter may fold to an ASCII one, like the Kelvin sign to `k`.
                if (fold_case)
                    return std::nullopt;
                return result;
            }

            const char c = static_cast<char>(rune);
            result.add(c);
            if (fold_case)
            {
                result.add(toLowerASCII(c));
                result.add(toUpperASCII(c));
            }
            return result;
        }
        case re2::kRegexpCharClass:
        {
            /// The parser has already added the other cases of the letters to the class.
            auto * char_class = re->cc();
            if (!char_class)
                return std::nullopt;

            for (const auto & range : *char_class)
            {
                for (int rune = range.lo; rune <= std::min(range.hi, 0x7F); ++rune)
                    result.add(static_cast<char>(rune));
            }
            return result;
        }
        case re2::kRegexpAnyChar:
        case re2::kRegexpAnyByte:
            for (size_t byte = 0; byte < 0x80; ++byte)
                result.add(static_cast<char>(byte));
            return result;
        default:
            return std::nullopt;
    }
}

/// If `re` is `S*`, `S+` or `S{n,}` for one character `S`, sets the run of `leading_run` and returns true.
bool getRun(re2::Regexp * re, TokenMasks::Pattern::LeadingRun & leading_run)
{
    size_t min_length = 0;
    switch (re->op())
    {
        case re2::kRegexpStar:
            min_length = 0;
            break;
        case re2::kRegexpPlus:
            min_length = 1;
            break;
        case re2::kRegexpRepeat:
            if (re->max() != -1)
                return false;
            min_length = static_cast<size_t>(re->min());
            break;
        default:
            return false;
    }

    const auto characters = getAsciiCharacters(re->sub()[0]);
    if (!characters)
        return false;

    leading_run.bytes = *characters;
    leading_run.min_length = static_cast<UInt32>(std::min<size_t>(min_length, std::numeric_limits<UInt32>::max()));
    return true;
}

/// See `TokenMasks::Pattern::LeadingRun`.
TokenMasks::Pattern::LeadingRun getLeadingRun(const re2::RE2 & pattern)
{
    re2::Regexp * re = pattern.Regexp();
    VectorWithMemoryTracking<re2::Regexp *> elements;
    if (re->op() == re2::kRegexpConcat)
        elements.assign(re->sub(), re->sub() + re->nsub());
    else
        elements.push_back(re);

    TokenMasks::Pattern::LeadingRun leading_run;
    size_t rest = 0;

    if (getRun(elements[0], leading_run))
    {
        rest = 1;
    }
    else if (const auto first = getAsciiCharacters(elements[0]); first && elements.size() > 1 && getRun(elements[1], leading_run))
    {
        leading_run.offset = 1;
        for (size_t byte = 0; byte < 0x80; ++byte)
            leading_run.first[byte] = first->contains(static_cast<char>(byte));
        rest = 2;
    }
    else
    {
        return {};
    }

    leading_run.exists = true;
    /// With `offset = 0`, a start holds a character of `S`, so a minimum length of 1 rejects nothing.
    leading_run.can_reject = leading_run.offset == 1 || leading_run.min_length > 1;

    /// The bytes `R` can begin with, while the elements before are nullable.
    FirstBytesInfo info;
    info.nullable = true;
    for (size_t i = rest; i < elements.size() && info.nullable; ++i)
    {
        FirstBytesWalker walker(pattern.options().encoding() == re2::RE2::Options::EncodingLatin1);
        const auto element_info = walker.Walk(elements[i], FirstBytesInfo{});
        info.bytes |= element_info.bytes;
        info.nullable = element_info.nullable;
    }

    if (info.nullable)
        return leading_run;

    for (size_t byte = 0; byte < 0x80; ++byte)
    {
        if (info.bytes.test(byte) && leading_run.bytes.contains(static_cast<char>(byte)))
            return leading_run;
    }

    leading_run.has_follow = true;
    leading_run.follow = info.bytes;
    leading_run.can_reject = true;
    return leading_run;
}

/// Checks the pattern and computes everything but the RE2 objects, which each thread compiles on first use.
TokenMasks::Pattern makePattern(String regexp, bool latin1, bool needs_digit)
{
    re2::RE2 re(regexp, getOptions(latin1));
    if (!re.ok())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compile mask '{}': {}", regexp, re.error());

    TokenMasks::Pattern pattern;
    pattern.first_bytes = TokenMasks::getFirstBytes(re);
    pattern.leading_run = getLeadingRun(re);
    pattern.regexp = std::move(regexp);
    pattern.latin1 = latin1;
    pattern.needs_digit = needs_digit;
    return pattern;
}

const std::vector<TokenMasks::Pattern> & getBuiltinPatterns()
{
    static const std::vector<TokenMasks::Pattern> patterns = []
    {
        std::vector<TokenMasks::Pattern> result;
        for (const auto & definition : builtin_pattern_definitions)
        {
            auto pattern = makePattern(String(definition.pattern), /*latin1=*/ true, definition.needs_digit);
            /// The fused precheck checks the run already.
            pattern.leading_run.can_reject = false;
            result.push_back(std::move(pattern));
        }
        return result;
    }();

    return patterns;
}

NO_INLINE void compileRegexp(const TokenMasks::Pattern & pattern, TokenMasks::CompiledRegexp & compiled, const ByteSetLookup & separators)
{
    const auto options = getOptions(pattern.latin1);
    auto re = std::make_unique<re2::RE2>(pattern.regexp, options);
    auto re_before_separator = compileBeforeSeparator(pattern.regexp, separators, options);
    if (!re->ok() || (re_before_separator && !re_before_separator->ok()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compile mask '{}', which was checked before", pattern.regexp);

    compiled.re = std::move(re);
    compiled.re_before_separator = std::move(re_before_separator);
}

/// The end of the leading run of a start at `data`, which no later start before it can match if `data` cannot, or 0.
size_t getRunEnd(const TokenMasks::Pattern::LeadingRun & leading_run, const char * data, size_t length)
{
    if (leading_run.offset == 1 && !leading_run.first.test(static_cast<UInt8>(data[0])))
        return 0;
    return skipBytes(leading_run.bytes, data, length, leading_run.offset);
}

/// Returns the length of the longest accepted match of `pattern` at `data` that ends at a base-token end, or 0.
/// On failure, may set `no_match_until`, see `TokenMasks::ScanState`.
size_t matchPattern(
    const TokenMasks::Pattern & pattern,
    TokenMasks::CompiledRegexp & compiled,
    const ByteSetLookup & separators,
    const char * data,
    size_t length,
    const char *& no_match_until)
{
    const auto & leading_run = pattern.leading_run;
    size_t run_end = 0;

    if (leading_run.can_reject)
    {
        /// A non-ASCII byte may still begin the first character.
        if (leading_run.offset == 1 && !leading_run.first.test(static_cast<UInt8>(data[0])) && isASCII(data[0]))
            return 0;

        run_end = getRunEnd(leading_run, data, length);

        /// The run of RE2 ends here too, unless a non-ASCII character of `S` follows.
        const bool is_whole_run = run_end == length || isASCII(data[run_end]);
        if (is_whole_run
            && (run_end - leading_run.offset < leading_run.min_length
                || (leading_run.has_follow && (run_end == length || !leading_run.follow.test(static_cast<UInt8>(data[run_end]))))))
        {
            no_match_until = data + run_end;
            return 0;
        }
    }

    size_t match_length = 0;
    if (pattern.jit_func)
    {
        const auto * begin = reinterpret_cast<const uint8_t *>(data);
        match_length = callJITFunction(pattern.jit_func, begin, begin + length);
    }
    else
    {
        if (!compiled.re) [[unlikely]]
            compileRegexp(pattern, compiled, separators);

        match_length = matchToBaseTokenEnd(compiled, separators, data, length);
    }

    if (pattern.needs_digit && !containsDigit(std::string_view(data, match_length)))
        match_length = 0;

    if (match_length == 0 && leading_run.exists)
    {
        if (run_end == 0)
            run_end = getRunEnd(leading_run, data, length);
        if (run_end > 0)
            no_match_until = data + run_end;
    }

    return match_length;
}

}

const std::vector<String> & TokenMasks::getBuiltinMaskNames()
{
    static const std::vector<String> names = []
    {
        std::vector<String> result;
        for (const auto & definition : builtin_pattern_definitions)
        {
            if (std::ranges::find(result, definition.mask) == result.end())
                result.emplace_back(definition.mask);
        }
        return result;
    }();

    return names;
}

ByteSetLookup TokenMasks::getFirstBytes(const re2::RE2 & pattern)
{
    FirstBytesWalker walker(pattern.options().encoding() == re2::RE2::Options::EncodingLatin1);
    auto info = walker.Walk(pattern.Regexp(), FirstBytesInfo{});

    if (walker.has_assertion)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            R"(Mask '{}' contains an anchor or a word-boundary assertion (`^`, `$`, `\A`, `\z`, `\b`, `\B`), which is not supported)",
            pattern.pattern());

    return toByteSetLookup(info.bytes);
}

TokenMasks::TokenMasks(const std::vector<String> & builtin_names_, const std::vector<String> & custom_patterns_, const ByteSetLookup & separators_)
    : separators(separators_)
{
    for (size_t byte = 0x80; byte < 0x100; ++byte)
    {
        if (separators.contains(static_cast<char>(byte)))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The separators of token masks must be ASCII, got byte {}", byte);
    }

    const auto & all_names = getBuiltinMaskNames();
    for (const auto & name : builtin_names_)
    {
        if (std::ranges::find(all_names, name) == all_names.end())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Unknown built-in mask '{}'. Built-in masks: {}", name, fmt::join(all_names, ", "));
    }

    for (const auto & name : all_names)
    {
        if (std::ranges::find(builtin_names_, name) != builtin_names_.end())
            builtin_names.push_back(name);
    }

    /// The built-in patterns keep their indexes, which `precheckBuiltinPatterns` uses. The ones that are not selected are
    /// empty and never candidates.
    const auto & builtin_patterns = getBuiltinPatterns();
    for (size_t i = 0; i < builtin_patterns.size(); ++i)
    {
        if (std::ranges::find(builtin_names, builtin_pattern_definitions[i].mask) != builtin_names.end())
            patterns.push_back(builtin_patterns[i]);
        else
            patterns.emplace_back();
    }

    custom_patterns = custom_patterns_;
    std::ranges::sort(custom_patterns);
    custom_patterns.erase(std::unique(custom_patterns.begin(), custom_patterns.end()), custom_patterns.end());

    if (custom_patterns.size() > MAX_CUSTOM_MASKS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many custom masks: {}, the maximum is {}", custom_patterns.size(), MAX_CUSTOM_MASKS);

    const auto options = getOptions(/*latin1=*/ false);
    for (const auto & pattern : custom_patterns)
    {
        if (pattern.size() > MAX_CUSTOM_MASK_SIZE)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Custom mask is too long: {} bytes, the maximum is {}", pattern.size(), MAX_CUSTOM_MASK_SIZE);

        re2::RE2 re(pattern, options);
        if (!re.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compile custom mask '{}': {}", pattern, re.error());

        if (re2::RE2::FullMatch("", re))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Custom mask '{}' matches the empty string, which is not supported", pattern);

        /// Each thread compiles it followed by a separator too, so a definition is accepted only if that compiles.
        auto re_before_separator = compileBeforeSeparator(pattern, separators, options);
        if (re_before_separator && !re_before_separator->ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compile custom mask '{}': {}", pattern, re_before_separator->error());

        patterns.push_back(makePattern(pattern, /*latin1=*/ false, false));
    }

    RegexpJIT::CharSet jit_separators;
    for (size_t byte = 0; byte < 256; ++byte)
    {
        if (separators.contains(static_cast<char>(byte)))
            jit_separators.add(static_cast<uint8_t>(byte));
    }

    for (auto & pattern : patterns)
    {
        if (pattern.regexp.empty())
            continue;

        pattern.jit = getRegexpJITTokenMatcher(pattern.regexp, /*case_insensitive=*/ true, pattern.latin1, jit_separators);
        pattern.jit_func = pattern.jit.func;
    }

    for (size_t i = 0; i < patterns.size(); ++i)
    {
        for (size_t byte = 0; byte < 256; ++byte)
        {
            if (patterns[i].first_bytes.contains(static_cast<char>(byte)))
                candidates[byte][i / 64] |= 1ull << (i % 64);
        }
    }
}

TokenMasks::Regexps::Regexps(const TokenMasks & masks)
    : compiled(masks.patterns.size())
{
}

TokenMasks::Regexps::~Regexps() = default;

TokenMasks::~TokenMasks() = default;

std::vector<TokenMasks::BuiltinPatternSpec> TokenMasks::getBuiltinPatternSpecs()
{
    std::vector<BuiltinPatternSpec> result;
    for (const auto & definition : builtin_pattern_definitions)
        result.push_back({definition.mask, definition.pattern, definition.needs_digit});
    return result;
}

size_t TokenMasks::matchAt(const char * data, size_t length, ScanState & state) const
{
    const auto first_byte = static_cast<UInt8>(data[0]);
    auto & compiled = state.regexps.compiled;
    size_t longest = 0;

    UInt64 words[CANDIDATE_WORDS];
    std::copy_n(candidates[first_byte], CANDIDATE_WORDS, words);

    constexpr UInt64 builtin_bits = (1ull << BUILTIN_PATTERN_COUNT) - 1;
    if (words[0] & builtin_bits)
        words[0] = (words[0] & ~builtin_bits) | precheckBuiltinPatterns(data, length, words[0] & builtin_bits, state.no_match_until);

    /// The patterns are matched one by one, because a failed post-check must not hide the match of another pattern.
    for (size_t word = 0; word < CANDIDATE_WORDS; ++word)
    {
        for (UInt64 bits = words[word]; bits != 0; bits &= bits - 1)
        {
            const size_t i = word * 64 + std::countr_zero(bits);
            const char *& no_match_until = state.no_match_until[i];
            if (no_match_until && data < no_match_until)
                continue;

            const size_t match_length = matchPattern(patterns[i], compiled[i], separators, data, length, no_match_until);
            /// The leading run of `path` is only its first segment.
            if (match_length == 0 && i == PATH)
                no_match_until = data + pathEnd(data, length);

            longest = std::max(longest, match_length);
        }
    }

    return longest;
}

}
