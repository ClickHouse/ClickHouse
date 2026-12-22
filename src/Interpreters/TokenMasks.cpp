#include <Interpreters/TokenMasks.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/re2.h>
#include <Interpreters/JIT/CompileRegexp.h>
#include <base/arithmeticOverflow.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <bit>
#include <bitset>
#include <cstring>
#include <limits>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

/// A built-in or custom mask pattern.
struct TokenMasks::Pattern
{
    String regexp;
    bool latin1 = false;
    /// The match is accepted only if it contains a decimal digit (so that `deadbeef` is not `hex` and `DB::Add` is not
    /// `ip`). A shorter match has no more digits, so checking the longest match that ends at a base-token end is enough.
    bool needs_digit = false;

    /// A pattern that begins with a run: `S+`, `S*` or `S{n,}` (`offset = 0`), or one character followed by one of these
    /// (`offset = 1`), then the rest `R`, where `S` is a set of characters. Within a run of `S` that follows a start `t`, a
    /// later start has a subset of the matches of `t`, because every way to split its run into `S` and `R` is also one for
    /// `t`. So if `t` has no match, the starts up to the end of the run have none either. The run is taken over the ASCII
    /// characters of `S` only, which are single bytes in both encodings; it may end earlier than the run of RE2, which is
    /// still correct, because fewer starts are skipped.
    struct LeadingRun
    {
        bool exists = false;
        /// Whether the length of the run or the byte after it can reject a start, so the run is worth scanning before the
        /// match. Otherwise it is scanned only after a failed match, for the skip.
        bool can_reject = false;
        /// If `R` does not match the empty string and cannot begin with a character of `S`, it begins right after the
        /// run, with a byte of `follow`.
        bool has_follow = false;
        UInt8 offset = 0;
        UInt32 min_length = 0;
        ByteSetLookup follow;
        /// The ASCII characters of `S`.
        ByteSetLookup bytes;
    };

    LeadingRun leading_run;

    /// The JIT-compiled matcher of the pattern for the separators, or empty: then RE2 matches it.
    RegexpJITTokenMatcher jit;
    /// The bytes that a match can begin with.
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

/// The end of the run of bytes in `set` from `pos`. Most runs end in the first block.
size_t skipBytes(const ByteSetLookup & set, const char * data, size_t length, size_t pos)
{
    if (pos + ByteSetLookup::BLOCK_SIZE <= length)
    {
        const size_t run = std::countr_one(set.matchBlockDense(data + pos));
        if (run < ByteSetLookup::BLOCK_SIZE)
            return pos + run;
        pos += ByteSetLookup::BLOCK_SIZE;
    }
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

/// True if the three bytes at `data` are an abbreviated English month name, in any case of ASCII letters.
bool isMonthName(const char * data)
{
    /// Setting bit 5 maps the uppercase letters to the lowercase ones, and no other byte to a lowercase letter.
    auto lower = [&](size_t i) { return static_cast<UInt32>(static_cast<UInt8>(data[i] | 0x20)); };
    const UInt32 key = lower(0) | (lower(1) << 8) | (lower(2) << 16);
    for (std::string_view month : {"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"})
    {
        if (key == (static_cast<UInt32>(month[0]) | (static_cast<UInt32>(month[1]) << 8) | (static_cast<UInt32>(month[2]) << 16)))
            return true;
    }
    return false;
}

/// The indexes of the built-in patterns in `builtin_pattern_definitions`, which are also their indexes in
/// `TokenMasks::patterns`.
enum BuiltinPatternIndex : size_t
{
    ISO_TIMESTAMP,
    ISO_TIMESTAMP_WITH_OFFSET,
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
    std::string_view pattern;
    /// See `TokenMasks::Pattern::needs_digit`.
    bool needs_digit = false;
};

/// The built-in masks. Tokens in index parts depend on these patterns: a changed pattern needs a new mask name.
/// No pattern can begin with a separator of `splitByNonAlpha`, because masks are tried only at base-token starts.
/// The token is the longest match of any pattern, so an alternation can be split into patterns without changing the
/// tokens. Some patterns are split or rewritten this way to be in the subset of the JIT; the documented regular
/// expressions are in the comments.
constexpr BuiltinPatternDefinition builtin_pattern_definitions[] = {
    /// ISO 8601: `\d{4}-\d{2}-\d{2}(?:[t ]\d{2}:\d{2}(?::\d{2})?(?:[.,]\d+)?(?:z|[+-]\d{2}(?::?\d{2})?)?)?`,
    /// split at the alternation of the time zone.
    {ISO_TIMESTAMP, "timestamp", R"(\d{4}-\d{2}-\d{2}(?:[t ]\d{2}:\d{2}(?::\d{2})?(?:[.,]\d+)?z?)?)"},
    {ISO_TIMESTAMP_WITH_OFFSET, "timestamp", R"(\d{4}-\d{2}-\d{2}[t ]\d{2}:\d{2}(?::\d{2})?(?:[.,]\d+)?[+-]\d{2}(?::?\d{2})?)"},
    /// Access log, without the brackets.
    {ACCESS_LOG_TIMESTAMP, "timestamp", R"(\d{2}/[a-z]{3}/\d{4}:\d{2}:\d{2}:\d{2} [+-]\d{4})"},
    /// Syslog: `(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec) [ \d]\d \d{2}:\d{2}:\d{2}`. The names of the
    /// months are checked by `precheckBuiltinPatterns`.
    {SYSLOG_TIMESTAMP, "timestamp", R"([a-z]{3} [ \d]\d \d{2}:\d{2}:\d{2})"},
    /// IPv4, without the port.
    {IPV4, "ip", R"(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})"},
    /// IPv6, the forms beginning with a hexadecimal group.
    {IPV6, "ip", R"((?:[0-9a-f]{1,4}:){7}[0-9a-f]{1,4}|(?:[0-9a-f]{1,4}:){1,6}:(?:[0-9a-f]{1,4}:){0,5}[0-9a-f]{1,4})", /*needs_digit=*/ true},
    {UUID, "uuid", R"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"},
    {HEX_WITH_PREFIX, "hex", R"(0x[0-9a-f]+)"},
    {HEX, "hex", R"([0-9a-f]{8,})", /*needs_digit=*/ true},
    /// No sign: a sign is a separator.
    {NUMBER, "number", R"(\d+(?:\.\d+)?(?:e[-+]?\d+)?[a-z]*)"},
    /// Segments joined by two or more slashes, from the first segment.
    {PATH, "path", R"([a-z0-9._\-~%+@]+(?:[/\\][a-z0-9._\-~%+@]+){2,})"},
    /// Windows drive.
    {WINDOWS_PATH, "path", R"([a-z]:\\[a-z0-9._\-~%+@/\\]+)"},
    {URL, "url", R"([a-z][a-z0-9+.\-]*://[^\s]+)"},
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

/// A necessary condition for a match of `path` at `data`: it has at least three segments. Sets `skip` to the end of the
/// slash-joined segments: if the start at `data` has no match, neither has a start in a later segment, because its
/// matches end two slashes later, where the matches of `data` can end too.
bool mayBePath(const char * data, size_t length, size_t & skip)
{
    size_t num_segments = 1;
    skip = skipBytes(path_segment_chars, data, length, 0);
    while (skip + 1 < length && (data[skip] == '/' || data[skip] == '\\') && path_segment_chars.contains(data[skip + 1]))
    {
        skip = skipBytes(path_segment_chars, data, length, skip + 1);
        ++num_segments;
    }
    return num_segments >= 3;
}

/// Necessary conditions for a match of the built-in patterns in `candidates` at once, so that most of them run no
/// matcher: clears bit `i` if `builtin_pattern_definitions[i]` cannot match at `data`, which is at `offset` of the input.
/// The first byte is already checked by the first-byte table. `path` and `url` are rejected by the byte after their
/// leading run, so their rejection sets `no_match_until` (see `TokenMasks::ScanState`), which keeps a scan linear.
UInt64 precheckBuiltinPatterns(UInt64 candidates, const char * data, size_t length, size_t offset, size_t * no_match_until)
{
    auto at = [&](size_t i) { return i < length ? data[i] : '\0'; };
    auto has = [&](BuiltinPatternIndex index) { return (candidates >> index) & 1; };
    auto require = [&](BuiltinPatternIndex index, bool condition) { candidates &= ~(static_cast<UInt64>(!condition) << index); };

    /// The length of the run of bytes that satisfy `predicate` from the first byte, up to `max_length`.
    auto run = [&](auto && predicate, size_t max_length)
    {
        size_t i = 1;
        while (i < max_length && predicate(at(i)))
            ++i;
        return i;
    };

    if (has(ISO_TIMESTAMP) || has(ISO_TIMESTAMP_WITH_OFFSET))
    {
        const bool date = length >= 10 && at(4) == '-' && run(isNumericASCII, 4) == 4;
        require(ISO_TIMESTAMP, date);
        /// 2026-11-05T10:15+01
        require(ISO_TIMESTAMP_WITH_OFFSET, date && length >= 19);
    }
    /// 04/Nov/2026:10:15:30 +0000
    if (has(ACCESS_LOG_TIMESTAMP))
        require(ACCESS_LOG_TIMESTAMP, length >= 26 && at(2) == '/' && at(6) == '/' && isNumericASCII(at(1)));
    /// Nov 15 10:15:30
    if (has(SYSLOG_TIMESTAMP))
        require(SYSLOG_TIMESTAMP, length >= 15 && at(3) == ' ' && isMonthName(data));
    if (has(IPV4))
        require(IPV4, at(run(isNumericASCII, 3)) == '.');
    if (has(IPV6))
        require(IPV6, at(run(isHexDigit, 4)) == ':');
    if (has(UUID))
        require(UUID, length >= 36 && at(8) == '-');
    if (has(HEX_WITH_PREFIX))
        require(HEX_WITH_PREFIX, (at(1) == 'x' || at(1) == 'X') && isHexDigit(at(2)));
    if (has(HEX))
        require(HEX, run(isHexDigit, 8) == 8);
    if (has(WINDOWS_PATH))
        require(WINDOWS_PATH, length >= 4 && at(1) == ':' && at(2) == '\\');

    auto reject = [&](BuiltinPatternIndex index, size_t run_end)
    {
        require(index, false);
        no_match_until[index] = offset + run_end;
    };

    if (size_t end = 0; has(PATH) && offset >= no_match_until[PATH] && !mayBePath(data, length, end))
        reject(PATH, end);

    if (has(URL) && offset >= no_match_until[URL])
    {
        const size_t scheme_end = skipBytes(url_scheme_chars, data, length, 1);
        if (at(scheme_end) != ':')
            reject(URL, scheme_end);
    }

    return candidates;
}

/// The classes of bytes that the filter of a chunk tests, see `TokenMasks::ScanState::classes`.
enum ByteClass : size_t
{
    /// A byte that a custom pattern can begin with.
    CUSTOM_FIRST_BYTE,
    DIGIT,
    HEX_DIGIT,
    PATH_SEGMENT,
    SLASH,
    COLON,
    BYTE_CLASS_COUNT,
};

static_assert(BYTE_CLASS_COUNT == TokenMasks::NUM_BYTE_CLASSES);
static_assert(TokenMasks::CHUNK_SIZE == 64 && TokenMasks::CHUNK_SIZE % ByteSetLookup::BLOCK_SIZE == 0);

constexpr ByteSetLookup digit_chars = ByteSetLookup::fromPredicate([](char c) { return isNumericASCII(c); });
constexpr ByteSetLookup hex_digit_chars = ByteSetLookup::fromPredicate([](char c)
{
    return isNumericASCII(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
});
constexpr ByteSetLookup slash_chars = ByteSetLookup::fromPredicate([](char c) { return c == '/' || c == '\\'; });
constexpr ByteSetLookup colon_chars = ByteSetLookup::fromPredicate([](char c) { return c == ':'; });

/// Sets `classes` for the `CHUNK_SIZE` bytes from `begin`: the classes of the built-in patterns if `builtin`, the first
/// bytes of the custom patterns if `custom`. The bits past the end of the input are clear.
void classifyChunk(const char * data, size_t length, size_t begin, bool builtin, const ByteSetLookup * custom, UInt64 * classes)
{
    std::fill_n(classes, BYTE_CLASS_COUNT, 0);
    if (begin >= length)
        return;

    /// A partial chunk is copied into zeros, which are in no class of the built-in patterns.
    char padded[TokenMasks::CHUNK_SIZE] = {};
    const char * chunk = data + begin;
    UInt64 valid = ~0ull;
    if (length - begin < TokenMasks::CHUNK_SIZE)
    {
        memcpy(padded, chunk, length - begin);
        chunk = padded;
        valid = (1ull << (length - begin)) - 1;
    }

    for (size_t block = 0; block < TokenMasks::CHUNK_SIZE; block += ByteSetLookup::BLOCK_SIZE)
    {
        const char * pos = chunk + block;
        if (builtin)
        {
            classes[DIGIT] |= static_cast<UInt64>(digit_chars.matchBlockDense(pos)) << block;
            classes[HEX_DIGIT] |= static_cast<UInt64>(hex_digit_chars.matchBlockDense(pos)) << block;
            classes[PATH_SEGMENT] |= static_cast<UInt64>(path_segment_chars.matchBlockDense(pos)) << block;
            classes[SLASH] |= static_cast<UInt64>(slash_chars.matchBlockDense(pos)) << block;
            classes[COLON] |= static_cast<UInt64>(colon_chars.matchBlockDense(pos)) << block;
        }
        if (custom)
            classes[CUSTOM_FIRST_BYTE] |= static_cast<UInt64>(custom->matchBlockDense(pos)) << block;
    }

    classes[CUSTOM_FIRST_BYTE] &= valid;
}

using Bits128 = unsigned __int128;

/// Bit `p` is set for `p < 64` if the run of bits of `run` from `p` ends right before a bit of `terminators`, or reaches
/// the end of the 128 bits, after which it is unknown.
UInt64 runsEndingBefore(Bits128 run, Bits128 terminators)
{
    /// The last bits of such runs.
    const Bits128 ends = run & ((terminators >> 1) | (Bits128(1) << 127));
    auto low = static_cast<UInt64>(run);
    const auto high = static_cast<UInt64>(run >> 64);

    /// Only the run from bit 64 continues a run of the low half: `high & ~(high + 1)` are its bits, also when
    /// all bits of `high` are set and the addition wraps around.
    const UInt64 ends_in_high = (static_cast<UInt64>(ends >> 64) & high & ~common::addIgnoreOverflow(high, 1ull)) != 0;
    UInt64 result = low & (static_cast<UInt64>(ends) | (ends_in_high << 63));
    if (!result)
        return 0;

    /// Extends the result from the last bit of every run to the bits before it within the run, at distances that double.
    for (size_t distance = 1; distance < 64; distance *= 2)
    {
        result |= (result >> distance) & low;
        low &= low >> distance;
    }
    return result;
}

/// The positions in a chunk at which a built-in pattern of `selected` may match: bit `p` is clear only if no such pattern
/// can match at `p`. These are cheap necessary conditions on the byte classes of the chunk (`current`) and of the next one,
/// computed for all positions at once. `precheckBuiltinPatterns` checks more.
UInt64 filterBuiltinPatterns(const UInt64 * current, const UInt64 * next, UInt64 selected)
{
    auto has = [&](BuiltinPatternIndex index) { return (selected >> index) & 1; };
    auto wide = [&](ByteClass c) { return (Bits128(next[c]) << 64) | current[c]; };
    const Bits128 digits = wide(DIGIT);
    const Bits128 hex_digits = wide(HEX_DIGIT);
    const Bits128 slashes = wide(SLASH);
    const Bits128 colons = wide(COLON);
    /// Bit `p` is set if byte `p + k` is in the class.
    auto at = [](Bits128 positions, size_t k) { return static_cast<UInt64>(positions >> k); };

    UInt64 result = 0;
    if (has(NUMBER))
    {
        /// Every pattern that begins only with a digit can match only where `number` can.
        result |= at(digits, 0);
    }
    else
    {
        /// 2026-11-05
        if (has(ISO_TIMESTAMP) || has(ISO_TIMESTAMP_WITH_OFFSET))
            result |= at(digits, 0) & at(digits, 1) & at(digits, 2) & at(digits, 3) & at(digits, 5) & at(digits, 6) & at(digits, 8)
                & at(digits, 9);
        /// 04/Nov/2026:10:15:30
        if (has(ACCESS_LOG_TIMESTAMP))
            result |= at(digits, 0) & at(digits, 1) & at(slashes, 2) & at(slashes, 6) & at(digits, 7) & at(colons, 11) & at(colons, 14)
                & at(colons, 17);
        /// At most three digits.
        if (has(IPV4))
            result |= at(digits, 0) & ~(at(digits, 1) & at(digits, 2) & at(digits, 3));
        /// 0x7
        if (has(HEX_WITH_PREFIX))
            result |= at(digits, 0) & at(hex_digits, 2);
    }

    /// Nov 15 10:15:30
    if (has(SYSLOG_TIMESTAMP))
        result |= at(digits, 5) & at(colons, 9) & at(colons, 12) & at(digits, 14);
    /// One to four hexadecimal digits and a colon.
    if (has(IPV6))
        result |= at(hex_digits, 0)
            & (at(colons, 1) | (at(hex_digits, 1) & (at(colons, 2) | (at(hex_digits, 2) & (at(colons, 3) | (at(hex_digits, 3) & at(colons, 4)))))));
    /// Eight hexadecimal digits.
    if (has(UUID) || has(HEX))
    {
        const Bits128 two = hex_digits & (hex_digits >> 1);
        const Bits128 four = two & (two >> 2);
        result |= at(four, 0) & at(four, 4);
    }
    /// A drive, a colon and a backslash.
    if (has(WINDOWS_PATH))
        result |= at(colons, 1) & at(slashes, 2);
    /// A path continues after its first segment with a slash, a URL after its scheme with a colon. The characters of a
    /// scheme are path-segment characters, and a colon is not.
    if (has(PATH) || has(URL))
        result |= runsEndingBefore(wide(PATH_SEGMENT), slashes | colons);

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

/// The ASCII characters that `re` can match, if it is a regular expression for one character.
std::optional<ByteSetLookup> getAsciiCharacters(re2::Regexp * re, bool latin1)
{
    const auto op = re->op();
    const bool is_one_character = op == re2::kRegexpLiteral || (op == re2::kRegexpCharClass && re->cc()) || op == re2::kRegexpAnyChar
        || op == re2::kRegexpAnyByte;
    if (!is_one_character)
        return std::nullopt;

    /// An ASCII character is one byte, so these are the first bytes below 0x80.
    auto bytes = FirstBytesWalker(latin1).Walk(re, FirstBytesInfo{}).bytes;
    for (size_t byte = 0x80; byte < 0x100; ++byte)
        bytes.reset(byte);
    return toByteSetLookup(bytes);
}

/// If `re` is `S*`, `S+` or `S{n,}` for one character `S`, sets the run of `leading_run` and returns true.
bool getRun(re2::Regexp * re, bool latin1, TokenMasks::Pattern::LeadingRun & leading_run)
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

    const auto characters = getAsciiCharacters(re->sub()[0], latin1);
    if (!characters)
        return false;

    leading_run.bytes = *characters;
    leading_run.min_length = static_cast<UInt32>(std::min<size_t>(min_length, std::numeric_limits<UInt32>::max()));
    return true;
}

/// See `TokenMasks::Pattern::LeadingRun`.
TokenMasks::Pattern::LeadingRun getLeadingRun(const re2::RE2 & pattern)
{
    const bool latin1 = pattern.options().encoding() == re2::RE2::Options::EncodingLatin1;
    re2::Regexp * re = pattern.Regexp();
    VectorWithMemoryTracking<re2::Regexp *> elements;
    if (re->op() == re2::kRegexpConcat)
        elements.assign(re->sub(), re->sub() + re->nsub());
    else
        elements.push_back(re);

    TokenMasks::Pattern::LeadingRun leading_run;
    if (getRun(elements[0], latin1, leading_run))
        leading_run.offset = 0;
    else if (elements.size() > 1 && getAsciiCharacters(elements[0], latin1) && getRun(elements[1], latin1, leading_run))
        leading_run.offset = 1;
    else
        return {};

    leading_run.exists = true;
    /// A start holds the first character of the pattern, which is the first one of the run if `offset = 0`.
    leading_run.can_reject = leading_run.min_length + leading_run.offset > 1;

    /// The bytes `R` can begin with, while the elements before are nullable.
    FirstBytesInfo info;
    info.nullable = true;
    for (size_t i = leading_run.offset + 1; i < elements.size() && info.nullable; ++i)
    {
        const auto element_info = FirstBytesWalker(latin1).Walk(elements[i], FirstBytesInfo{});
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
    leading_run.follow = toByteSetLookup(info.bytes);
    leading_run.can_reject = true;
    return leading_run;
}

/// Checks the pattern and computes everything but the matchers.
TokenMasks::Pattern makePattern(String regexp, bool latin1, bool needs_digit)
{
    re2::RE2 re(regexp, getOptions(latin1));
    if (!re.ok())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compile mask '{}': {}", regexp, re.error());

    if (re2::RE2::FullMatch("", re))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mask '{}' matches the empty string, which is not supported", regexp);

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
            result.push_back(makePattern(String(definition.pattern), /*latin1=*/ true, definition.needs_digit));
            /// `precheckBuiltinPatterns` checks the run already.
            result.back().leading_run.can_reject = false;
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

/// The end of the leading run of a start at `data`, or 0 if it is unknown, because the character before the run is not
/// ASCII. An ASCII one is the first character of the pattern, as the start is a candidate of the first-byte table.
size_t getRunEnd(const TokenMasks::Pattern::LeadingRun & leading_run, const char * data, size_t length)
{
    if (leading_run.offset == 1 && !isASCII(data[0]))
        return 0;
    return skipBytes(leading_run.bytes, data, length, leading_run.offset);
}

/// Returns the length of the longest accepted match of `pattern` at `data` that ends at a base-token end, or 0.
/// May set `skip`: if there is no match, the later starts within this length from `data` have none either (see
/// `TokenMasks::ScanState::no_match_until`).
size_t matchPattern(
    const TokenMasks::Pattern & pattern,
    TokenMasks::CompiledRegexp & compiled,
    const ByteSetLookup & separators,
    const char * data,
    size_t length,
    size_t & skip)
{
    const auto & leading_run = pattern.leading_run;

    if (leading_run.can_reject)
    {
        const size_t run_end = getRunEnd(leading_run, data, length);
        skip = std::max(skip, run_end);

        /// The run of RE2 ends here too, unless a non-ASCII character of `S` follows.
        const bool is_whole_run = run_end == length || isASCII(data[run_end]);
        if (is_whole_run
            && (run_end - leading_run.offset < leading_run.min_length
                || (leading_run.has_follow && (run_end == length || !leading_run.follow.contains(data[run_end])))))
            return 0;
    }

    size_t match_length = 0;
    if (pattern.jit)
    {
        const auto * begin = reinterpret_cast<const uint8_t *>(data);
        match_length = callJITFunction(pattern.jit.func, begin, begin + length);
    }
    else
    {
        if (!compiled.re) [[unlikely]]
            compileRegexp(pattern, compiled, separators);

        match_length = matchToBaseTokenEnd(compiled, separators, data, length);
    }

    if (pattern.needs_digit && !containsDigit(std::string_view(data, match_length)))
        match_length = 0;

    if (match_length == 0 && leading_run.exists && !leading_run.can_reject)
        skip = std::max(skip, getRunEnd(leading_run, data, length));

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
    : custom_patterns(custom_patterns_)
    , separators(separators_)
{
    RegexpJIT::CharSet jit_separators;
    for (size_t byte = 0; byte < 0x100; ++byte)
    {
        if (!separators.contains(static_cast<char>(byte)))
            continue;
        if (byte >= 0x80)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The separators of token masks must be ASCII, got byte {}", byte);
        jit_separators.add(static_cast<uint8_t>(byte));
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
        if (std::ranges::find(builtin_names, builtin_pattern_definitions[i].mask) == builtin_names.end())
        {
            patterns.emplace_back();
            continue;
        }

        patterns.push_back(builtin_patterns[i]);
        selected_builtin_patterns |= 1ull << i;
    }

    std::ranges::sort(custom_patterns);
    custom_patterns.erase(std::unique(custom_patterns.begin(), custom_patterns.end()), custom_patterns.end());

    if (custom_patterns.size() > MAX_CUSTOM_MASKS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many custom masks: {}, the maximum is {}", custom_patterns.size(), MAX_CUSTOM_MASKS);

    for (const auto & regexp : custom_patterns)
    {
        if (regexp.size() > MAX_CUSTOM_MASK_SIZE)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Custom mask is too long: {} bytes, the maximum is {}", regexp.size(), MAX_CUSTOM_MASK_SIZE);

        patterns.push_back(makePattern(regexp, /*latin1=*/ false, /*needs_digit=*/ false));

        /// Each thread compiles it followed by a separator too, so a definition is accepted only if that compiles.
        const auto re_before_separator = compileBeforeSeparator(regexp, separators, getOptions(/*latin1=*/ false));
        if (re_before_separator && !re_before_separator->ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compile mask '{}': {}", regexp, re_before_separator->error());
    }

    for (size_t i = 0; i < patterns.size(); ++i)
    {
        auto & pattern = patterns[i];
        if (pattern.regexp.empty())
            continue;

        pattern.jit = getRegexpJITTokenMatcher(pattern.regexp, /*case_insensitive=*/ true, pattern.latin1, jit_separators);

        for (size_t byte = 0; byte < 0x100; ++byte)
        {
            if (!pattern.first_bytes.contains(static_cast<char>(byte)))
                continue;

            candidates[byte][i / 64] |= 1ull << (i % 64);
            if (i >= BUILTIN_PATTERN_COUNT)
                custom_first_bytes.add(static_cast<char>(byte));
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
        result.push_back({definition.mask, definition.pattern});
    return result;
}

void TokenMasks::prepareChunk(size_t offset, ScanState & state) const
{
    const size_t begin = offset - offset % CHUNK_SIZE;
    auto & classes = state.classes;
    const bool builtin = selected_builtin_patterns != 0;
    const ByteSetLookup * custom = custom_patterns.empty() ? nullptr : &custom_first_bytes;

    if (begin == state.chunk_end && begin != 0)
        std::copy_n(classes[1], BYTE_CLASS_COUNT, classes[0]);
    else
        classifyChunk(state.data, state.length, begin, builtin, custom, classes[0]);
    classifyChunk(state.data, state.length, begin + CHUNK_SIZE, builtin, custom, classes[1]);

    state.chunk_begin = begin;
    state.chunk_end = begin + CHUNK_SIZE;
    state.may_match = classes[0][CUSTOM_FIRST_BYTE];
    if (builtin)
        state.may_match |= filterBuiltinPatterns(classes[0], classes[1], selected_builtin_patterns);
}

size_t TokenMasks::matchAt(size_t offset, ScanState & state) const
{
    const char * data = state.data + offset;
    const size_t length = state.length - offset;
    size_t longest = 0;

    UInt64 words[CANDIDATE_WORDS];
    std::copy_n(candidates[static_cast<UInt8>(data[0])], CANDIDATE_WORDS, words);

    constexpr UInt64 builtin_bits = (1ull << BUILTIN_PATTERN_COUNT) - 1;
    if (words[0] & builtin_bits)
        words[0] = precheckBuiltinPatterns(words[0], data, length, offset, state.no_match_until);

    /// The patterns are matched one by one, because a failed check of a match must not hide the match of another pattern.
    for (size_t word = 0; word < CANDIDATE_WORDS; ++word)
    {
        for (UInt64 bits = words[word]; bits != 0; bits &= bits - 1)
        {
            const size_t i = word * 64 + std::countr_zero(bits);
            if (offset < state.no_match_until[i])
                continue;

            size_t skip = 0;
            const size_t match_length = matchPattern(patterns[i], state.regexps.compiled[i], separators, data, length, skip);

            /// The leading run of `path` is only its first segment.
            if (match_length == 0 && i == PATH)
                mayBePath(data, length, skip);

            if (match_length == 0 && skip)
                state.no_match_until[i] = offset + skip;

            longest = std::max(longest, match_length);
        }
    }

    return longest;
}

}
