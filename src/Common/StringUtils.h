#pragma once

#include <algorithm>
#include <string>
#include <string_view>
#include <span>
#include <cstring>
#include <cstdint>
#include <type_traits>

#include <base/types.h>


namespace impl
{
    bool startsWith(const std::string & s, const char * prefix, size_t prefix_size);
    bool endsWith(const std::string & s, const char * suffix, size_t suffix_size);
}


inline bool startsWith(const std::string & s, const std::string & prefix)
{
    return impl::startsWith(s, prefix.data(), prefix.size());
}

inline bool endsWith(const std::string & s, const std::string & suffix)
{
    return impl::endsWith(s, suffix.data(), suffix.size());
}


/// strlen is evaluated at compile time if we pass it a constant
/// string that is known at compile time.
inline bool startsWith(const std::string & s, const char * prefix)
{
    return impl::startsWith(s, prefix, strlen(prefix));
}

inline bool endsWith(const std::string & s, const char * suffix)
{
    return impl::endsWith(s, suffix, strlen(suffix));
}

/// Given an integer, return the adequate suffix for
/// printing an ordinal number.
template <typename T>
std::string getOrdinalSuffix(T n)
{
    static_assert(std::is_integral_v<T> && std::is_unsigned_v<T>,
        "Unsigned integer value required");

    const auto last_digit = n % 10;

    if ((last_digit < 1 || last_digit > 3)
        || ((n > 10) && (((n / 10) % 10) == 1)))
        return "th";

    switch (last_digit)
    {
        case 1: return "st";
        case 2: return "nd";
        case 3: return "rd";
        default: return "th";
    }
}

/// More efficient than libc, because doesn't respect locale. But for some functions table implementation could be better.

constexpr bool isASCII(char c)
{
    return static_cast<unsigned char>(c) < 0x80;
}

constexpr bool isLowerAlphaASCII(char c)
{
    return (c >= 'a' && c <= 'z');
}

constexpr bool isUpperAlphaASCII(char c)
{
    return (c >= 'A' && c <= 'Z');
}

constexpr bool isAlphaASCII(char c)
{
    return isLowerAlphaASCII(c) || isUpperAlphaASCII(c);
}

constexpr bool isNumericASCII(char c)
{
    return (c >= '0' && c <= '9');
}

inline bool isHexDigit(char c)
{
    return isNumericASCII(c)
        || (c >= 'a' && c <= 'f')
        || (c >= 'A' && c <= 'F');
}

constexpr bool isAlphaNumericASCII(char c)
{
    return isAlphaASCII(c)
        || isNumericASCII(c);
}

inline bool isTokenSeparator(char c)
{
    /// `splitByNonAlpha` tokenizer semantics
    return isASCII(c) && !isAlphaNumericASCII(c);
}

inline bool isWordCharASCII(char c)
{
    return isAlphaNumericASCII(c)
        || c == '_';
}

inline bool isValidIdentifierBegin(char c)
{
    return isAlphaASCII(c)
        || c == '_';
}

inline bool isWhitespaceASCII(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
}

/// Since |isWhiteSpaceASCII()| is used inside algorithms it's easier to implement another function than add extra argument.
inline bool isWhitespaceASCIIOneLine(char c)
{
    return c == ' ' || c == '\t' || c == '\f' || c == '\v';
}

/// Remove the leading and trailing ASCII whitespace.
inline std::string_view trimWhitespace(std::string_view str)
{
    while (!str.empty() && isWhitespaceASCII(str.front()))
        str.remove_prefix(1);
    while (!str.empty() && isWhitespaceASCII(str.back()))
        str.remove_suffix(1);
    return str;
}

/// The part of a URL before its query string or fragment, i.e. before the first '?' or '#'.
inline std::string_view stripQueryAndFragment(std::string_view url)
{
    return url.substr(0, url.find_first_of("?#"));
}

inline bool isControlASCII(char c)
{
    return static_cast<unsigned char>(c) <= 31;
}

inline bool isControlOrDeleteASCII(char c)
{
    return isControlASCII(c) || c == 0x7F;
}

/// A character allowed in an HTTP token, such as a header name (RFC 9110, section 5.6.2).
inline bool isHTTPTokenChar(char c)
{
    return isAlphaNumericASCII(c) || std::string_view("!#$%&'*+-.^_`|~").contains(c);
}

inline bool isPrintableASCII(char c)
{
    uint8_t uc = c;
    return uc >= 32 && uc <= 126;   /// 127 is ASCII DEL.
}

inline bool isPunctuationASCII(char c)
{
    uint8_t uc = c;
    return (uc >= 33 && uc <= 47)
        || (uc >= 58 && uc <= 64)
        || (uc >= 91 && uc <= 96)
        || (uc >= 123 && uc <= 125);
}


inline bool isNumberSeparator(bool is_start_of_block, bool is_hex, const char * pos, const char * end)
{
    if (*pos != '_')
        return false;
    if (is_start_of_block && *pos == '_')
        return false; // e.g. _123, 12e_3
    if (pos + 1 < end && !(is_hex ? isHexDigit(pos[1]) : isNumericASCII(pos[1])))
        return false; // e.g. 1__2, 1_., 1_e, 1_p, 1_;
    if (pos + 1 == end)
        return false; // e.g. 12_
    return true;
}

/// Works assuming isAlphaASCII.
inline char toLowerIfAlphaASCII(char c)
{
    return c | 0x20;
}

inline char toUpperIfAlphaASCII(char c)
{
    return c & (~0x20);
}

constexpr char alternateCaseIfAlphaASCII(char c)
{
    return c ^ 0x20;
}

inline const char * skipWhitespacesUTF8(const char * pos, const char * end)
{
    /// https://en.wikipedia.org/wiki/Whitespace_character
    /// with some adjustments.

    /// Code points: 0085 00A0 180E 2000..200A 2028..2029 200B..200D 202F 205F 2060 3000 FEFF
    /// The corresponding UTF-8 is: C285 C2A0 E1A08E E28080..E2808A E280A8..E280A9 E2808B..E2808D E280AF E2819F E281A0 E38080 EFBBBF

    /// We check for these bytes directly in UTF8 for simplicity reasons.

    /** C2
      *    85
      *    A0
      * E1 A0 8E
      * E2
      *    80
      *       80..8A
      *       A8..A9
      *       8B..8D
      *       AF
      *    81
      *       9F
      *       A0
      * E3 80 80
      * EF BB BF
      */

    while (pos < end)
    {
        if (isWhitespaceASCII(*pos))
        {
            ++pos;
        }
        else
        {
            const uint8_t * upos = reinterpret_cast<const uint8_t *>(pos);

            if (pos + 1 < end && upos[0] == 0xC2 && (upos[1] == 0x85 || upos[1] == 0xA0))
            {
                pos += 2;
            }
            else if (pos + 2 < end
                &&    ((upos[0] == 0xE1 && upos[1] == 0xA0 && upos[2] == 0x8E)
                    || (upos[0] == 0xE2
                        &&    ((upos[1] == 0x80
                            &&    ((upos[2] >= 0x80 && upos[2] <= 0x8A)
                                || (upos[2] >= 0xA8 && upos[2] <= 0xA9)
                                || (upos[2] >= 0x8B && upos[2] <= 0x8D)
                                || (upos[2] == 0xAF)))
                            || (upos[1] == 0x81 && (upos[2] == 0x9F || upos[2] == 0xA0))))
                    || (upos[0] == 0xE3 && upos[1] == 0x80 && upos[2] == 0x80)
                    || (upos[0] == 0xEF && upos[1] == 0xBB && upos[2] == 0xBF)))
            {
                pos += 3;
            }
            else
                break;
        }
    }

    return pos;
}

constexpr bool equalsCaseInsensitive(const char a, const char b)
{
    return a == b || (isAlphaASCII(a) && alternateCaseIfAlphaASCII(a) == b);
}

constexpr bool equalsCaseInsensitive(std::string_view a, std::string_view b)
{
    return a.size() == b.size()
        && std::equal(a.begin(), a.end(), b.begin(), [](char x, char y) { return equalsCaseInsensitive(x, y); });
}

/// Equality for secret-derived byte sequences such as passwords and one-time codes. Unlike `memcmp`
/// and `operator==`, the runtime does not depend on the position of the first mismatch, so timing does
/// not reveal how many leading bytes were right. The lengths are treated as public, as in OpenSSL's
/// `CRYPTO_memcmp`. The `volatile` reads keep the compiler from turning the loop into an early-exit compare.
inline bool constantTimeEquals(std::span<const uint8_t> lhs, std::span<const uint8_t> rhs)
{
    if (lhs.size() != rhs.size())
        return false;

    const volatile uint8_t * a = lhs.data();
    const volatile uint8_t * b = rhs.data();
    uint8_t diff = 0;
    for (size_t i = 0; i < lhs.size(); ++i)
        diff |= a[i] ^ b[i];
    return diff == 0;
}

inline bool constantTimeEquals(std::string_view lhs, std::string_view rhs)
{
    return constantTimeEquals(
        std::span(reinterpret_cast<const uint8_t *>(lhs.data()), lhs.size()),
        std::span(reinterpret_cast<const uint8_t *>(rhs.data()), rhs.size()));
}

/// ASCII-only case conversion. Keywords, identifiers and function names are ASCII, and applying
/// the locale to them would be wrong, so these deliberately leave every other byte alone.

inline char toLowerASCII(char c)
{
    return isUpperAlphaASCII(c) ? toLowerIfAlphaASCII(c) : c;
}

inline char toUpperASCII(char c)
{
    return isLowerAlphaASCII(c) ? toUpperIfAlphaASCII(c) : c;
}

inline void toLowerASCII(std::string & str)
{
    for (char & c : str)
        c = toLowerASCII(c);
}

inline void toUpperASCII(std::string & str)
{
    for (char & c : str)
        c = toUpperASCII(c);
}

inline std::string toLowerCopyASCII(std::string_view str)
{
    std::string res{str};
    toLowerASCII(res);
    return res;
}

inline std::string toUpperCopyASCII(std::string_view str)
{
    std::string res{str};
    toUpperASCII(res);
    return res;
}

/// Replace every occurrence of `what` with `with`, in place. Does nothing if `what` is empty.
inline void replaceAll(std::string & str, std::string_view what, std::string_view with)
{
    if (what.empty())
        return;

    for (size_t position = str.find(what); position != std::string::npos; position = str.find(what, position))
    {
        str.replace(position, what.length(), with);
        position += with.length();
    }
}

/// Split `str` into the tokens between the characters for which `is_separator` returns true, replacing the contents of `out`.
/// The same as `boost::split(out, str, is_separator, token_compress ? token_compress_on : token_compress_off)`:
/// an empty string gives one empty token, and leading or trailing separators give empty tokens at the edges.
/// With `token_compress`, adjacent separators are treated as one.
template <typename Container, typename Predicate>
requires std::is_invocable_r_v<bool, Predicate, char>
Container & splitByPredicate(Container & out, std::string_view str, Predicate && is_separator, bool token_compress = false)
{
    using Token = typename Container::value_type;
    out.clear();
    const char * pos = str.data();
    const char * end = pos + str.size();
    while (true)
    {
        const char * separator = std::find_if(pos, end, is_separator);
        out.insert(out.end(), Token(pos, separator - pos));
        if (separator == end)
            break;
        pos = separator + 1;
        if (token_compress)
            while (pos != end && is_separator(*pos))
                ++pos;
    }
    return out;
}

/// The same as `splitByPredicate` with a predicate that matches any of the characters of `separators`,
/// i.e. `boost::split(out, str, boost::is_any_of(separators), ...)`.
template <typename Container>
Container & splitByAnyOf(Container & out, std::string_view str, std::string_view separators, bool token_compress = false)
{
    return splitByPredicate(out, str, [separators](char c) { return separators.contains(c); }, token_compress);
}


template <typename F>
std::string trim(const std::string & str, F && predicate)
{
    size_t cut_front = 0;
    size_t cut_back = 0;
    size_t size = str.size();

    for (size_t i = 0; i < size; ++i)
    {
        if (predicate(str[i]))
            ++cut_front;
        else
            break;
    }

    if (cut_front == size)
        return {};

    for (auto it = str.rbegin(); it != str.rend(); ++it)
    {
        if (predicate(*it))
            ++cut_back;
        else
            break;
    }

    return str.substr(cut_front, size - cut_front - cut_back);
}

inline void trimLeft(std::string_view & str, char c = ' ')
{
    while (str.starts_with(c))
        str.remove_prefix(1);
}

inline void trimLeft(std::string & str, char c = ' ')
{
    str.erase(0, str.find_first_not_of(c));
}

inline void trimRight(std::string_view & str, char c = ' ')
{
    while (str.ends_with(c))
        str.remove_suffix(1);
}

inline void trimRight(std::string & str, char c = ' ')
{
    /// `find_last_not_of` answers `npos` for a string that is entirely `c`, and `npos + 1` only
    /// lands on the 0 this wants by wrapping.
    const size_t last_kept = str.find_last_not_of(c);
    str.erase(last_kept == std::string::npos ? 0 : last_kept + 1);
}

inline void trim(std::string_view & str, char c = ' ')
{
    trimLeft(str, c);
    trimRight(str, c);
}

inline void trim(std::string & str, char c = ' ')
{
    trimRight(str, c);
    trimLeft(str, c);
}

/// If all characters in the string are ASCII, return true
bool isAllASCII(const UInt8 * data, size_t size);

/// Position of the first byte >= 0x80, or `size` if there is none.
size_t findFirstNonASCII(const UInt8 * data, size_t size);

constexpr bool containsGlobs(const std::string & str)
{
    return str.find_first_of("*?{") != std::string::npos;
}

inline bool isValidIdentifier(std::string_view str)
{
    return !str.empty()
        && isValidIdentifierBegin(str[0])
        && std::all_of(str.begin() + 1, str.end(), isWordCharASCII)
        /// NULL is not a valid identifier in SQL, any case.
        && !(str.size() == strlen("null")
            && toLowerIfAlphaASCII(str[0]) == 'n'
            && toLowerIfAlphaASCII(str[1]) == 'u'
            && toLowerIfAlphaASCII(str[2]) == 'l'
            && toLowerIfAlphaASCII(str[3]) == 'l');
}

/// A fixed literal prefix extracted from a LIKE pattern: every matching string starts with `prefix`.
struct LikePatternFixedPrefix
{
    String prefix;

    /// The pattern matches every string starting with `prefix`, so it is equivalent to
    /// `startsWith(haystack, prefix)`, e.g. 'test%'.
    bool is_perfect = false;

    /// The pattern has no wildcard at all, so it is equivalent to an exact match of `prefix`,
    /// e.g. 'a\%b' matches only 'a%b'. Such a prefix is not perfect (a perfect prefix requires
    /// a trailing '%'), but it describes the matching strings even more precisely, so it is
    /// always returned regardless of `requires_perfect_prefix`.
    bool is_exact = false;
};

/// Extracts the prefix of a LIKE pattern before the first wildcard, e.g. 'Hello\_World%' -> 'Hello_World'.
/// Escapes are folded exactly as `likePatternToRegexp` does, so the prefix equals the string LIKE matches:
/// '\%', '\_' and '\\' drop the backslash, but an unknown escape keeps it ('\w' matches the literal "\w").
LikePatternFixedPrefix extractFixedPrefixFromLikePattern(std::string_view like_pattern, bool requires_perfect_prefix);

String firstStringThatIsGreaterThanAllStringsWithPrefix(const String & prefix);
