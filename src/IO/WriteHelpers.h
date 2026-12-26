#pragma once

#include <cstring>
#include <cstdio>
#include <limits>
#include <algorithm>
#include <bit>

#include <Common/FramePointers.h>
#include <Common/formatIPv6.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/LocalDate.h>
#include <Common/LocalDateTime.h>
#include <Common/LocalTime.h>
#include <Common/transformEndianness.h>
#include <base/DecomposedFloat.h>
#include <base/find_symbols.h>
#include <base/itoa.h>

#include <Core/DecimalFunctions.h>
#include <Core/Types.h>
#include <base/IPv4andIPv6.h>

#include <Common/NaNUtils.h>
#include <Common/Concepts.h>

#include <IO/IsTriviallySerializable.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteIntText.h>
#include <IO/VarInt.h>
#include <IO/DoubleConverter.h>
#include <IO/WriteBufferFromString.h>

#include <Core/Defines.h>
#include <Core/Names.h>
#include <base/unit.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
}

class Exception;
struct FormatSettings;

/// Helper functions for formatted and binary output.

inline void writeChar(char x, WriteBuffer & buf)
{
    buf.write(x);
}

/// Write the same character n times.
inline void writeChar(char c, size_t n, WriteBuffer & buf)
{
    while (n)
    {
        buf.nextIfAtEnd();
        size_t count = std::min(n, buf.available());
        memset(buf.position(), c, count);
        n -= count;
        buf.position() += count;
    }
}

/// Write a non-zero number of bytes to buffer. Mirrors readNBytes.
inline void writeNBytes(const char * input, size_t size, WriteBuffer & buf)
{
    /// Unlike `WriteBuffer::write`, it does not check that the buffer is neither finalized nor canceled, which
    /// saves a load per value in loops that write many small values of a size known at compile time.
    if (size <= buf.available()) [[likely]]
    {
        __builtin_memcpy(buf.position(), input, size);
        buf.position() += size;
    }
    else
    {
        buf.write(input, size);
    }
}

/// Largest value for which __builtin_memcpy still beats a call. Above it clang emits a memcpy call
/// anyway, so the inline path would only add branches.
constexpr size_t MAX_INLINE_WRITE_SIZE = 64;

/// Write POD-type in native format. It's recommended to use only with packed (dense) data types.
template <typename T>
inline void writePODBinary(const T & x, WriteBuffer & buf)
{
    if constexpr (sizeof(T) <= MAX_INLINE_WRITE_SIZE)
        writeNBytes(reinterpret_cast<const char *>(&x), sizeof(x), buf); /// NOLINT
    else
        buf.write(reinterpret_cast<const char *>(&x), sizeof(x)); /// NOLINT
}

/// Same, into raw memory holding at least sizeof(T) bytes, advancing the cursor past it, just as the
/// WriteBuffer overloads advance theirs. Restricted to trivially serializable types, for which
/// `writeBinary` is `writePODBinary`, so a caller cannot pick up a different encoding than the
/// WriteBuffer overloads produce.
template <is_trivially_serializable T>
inline void writePODBinary(const T & x, char * & dst)
{
    __builtin_memcpy(dst, reinterpret_cast<const char *>(&x), sizeof(x)); /// NOLINT
    dst += sizeof(x);
}

inline void writeUUIDBinary(const UUID & x, WriteBuffer & buf)
{
    const auto & uuid = x.toUnderType();
    writePODBinary(uuid.items[0], buf);
    writePODBinary(uuid.items[1], buf);
}

template <typename T>
inline void writeIntBinary(const T & x, WriteBuffer & buf)
{
    writePODBinary(x, buf);
}

template <typename T>
inline void writeFloatBinary(const T & x, WriteBuffer & buf)
{
    writePODBinary(x, buf);
}


inline void writeStringBinary(const std::string & s, WriteBuffer & buf)
{
    writeVarUInt(s.size(), buf);
    buf.write(s.data(), s.size());
}

/// For historical reasons we store IPv6 as a String
inline void writeIPv6Binary(const IPv6 & ip, WriteBuffer & buf)
{
    writeVarUInt(IPV6_BINARY_LENGTH, buf);
    buf.write(reinterpret_cast<const char *>(&ip.toUnderType()), IPV6_BINARY_LENGTH);
}

inline void writeStringBinary(std::string_view s, WriteBuffer & buf)
{
    writeVarUInt(s.size(), buf);
    buf.write(s.data(), s.size());
}

inline void writeStringBinary(const char * s, WriteBuffer & buf)
{
    writeStringBinary(std::string_view{s}, buf);
}


template <StdVector V>
void writeVectorBinary(const V & v, WriteBuffer & buf)
{
    using T = typename V::value_type;

    writeVarUInt(v.size(), buf);

    /// std::vector<bool> is bit-packed and has no contiguous element storage, so it cannot use the bulk path.
    if constexpr (is_trivially_serializable<T> && !std::is_same_v<T, bool>)
        buf.write(reinterpret_cast<const char *>(v.data()), v.size() * sizeof(T));
    else
        for (auto it = v.begin(); it != v.end(); ++it)
            writeBinary(*it, buf);
}


inline void writeBoolText(bool x, WriteBuffer & buf)
{
    writeChar(x ? '1' : '0', buf);
}


namespace detail
{
/// The out-of-line paths of `writeFloatTextFastPath`.
char * writeIntegerFloatText(Int64 x, char * buffer);
char * writeIntegerFloatText(Int32 x, char * buffer);
size_t writeFloatTextFastPathFloat64Rounded(Float64 f64, int16_t exp, char * buffer);
size_t writeFloatTextFastPathFloat32Rounded(Float32 f32, int16_t exp, char * buffer);
char * writeShortestFloatText(Float64 x, char * buffer);
char * writeShortestFloatText(Float32 x, char * buffer);
}

/// Only the path choice is inline and each path is one call, so `writeFloatText` stays small enough to inline into column loops.
template <typename T>
requires is_floating_point<T>
ALWAYS_INLINE inline size_t writeFloatTextFastPath(T x, char * buffer, bool force_decimal_point)
{
    size_t result = 0;

    if constexpr (std::is_same_v<T, Float64>)
    {
        DecomposedFloat64 decomposed(x);
        auto exp = decomposed.normalizedExponent();

        /// Float64 integer fast path, same structure as Float32:
        ///   exp 0..52:  exact integers (isIntegerInRepresentableRange).
        ///   exp 53:     ULP=2, all values are even integers, itoa matches dragonbox.
        ///   exp 54..62: ULP=4..1024, use rounding to find the "roundest" integer.
        ///   exp < 0:    |value| < 1, not an integer.
        ///   exp > 62:   |value| >= 2^63, overflows Int64.
        if (decomposed.isIntegerInRepresentableRange() || exp == 53)
        {
            result = detail::writeIntegerFloatText(Int64(x), buffer) - buffer;
            if (force_decimal_point)
                buffer[result++] = '.';
            return result;
        }
        else if (exp > 53 && exp <= 62)
        {
            result = detail::writeFloatTextFastPathFloat64Rounded(x, exp, buffer);
            if (force_decimal_point)
                buffer[result++] = '.';
            return result;
        }
        else
            result = detail::writeShortestFloatText(x, buffer) - buffer;
    }
    else if constexpr (std::is_same_v<T, Float32> || std::is_same_v<T, BFloat16>)
    {
        Float32 f32 = Float32(x);
        DecomposedFloat32 decomposed(f32);
        auto exp = decomposed.normalizedExponent();

        /// Float32 integer fast path: covers exp 0..30 (values up to ~2^31).
        ///
        /// Three sub-ranges:
        ///   exp 0..23:  ULP <= 1, every integer has a unique float. itoa gives the
        ///               exact value, which is the only valid shortest representation.
        ///               We just need to verify the float IS an integer (fractional
        ///               mantissa bits are zero).
        ///
        ///   exp 24:     ULP = 2, but cast-to-int always lands on an even number.
        ///               Exhaustive testing shows itoa matches dragonbox for all 8M values.
        ///
        ///   exp 25..30: ULP = 4..128. itoa gives the exact value, but dragonbox may
        ///               prefer a "rounder" decimal (more trailing zeros). We use
        ///               writeFloatTextFastPathFloat32Rounded to adjust, matching
        ///               dragonbox exactly for all ~4.3 billion Float32 values
        ///               (positive and negative, exhaustively verified).
        ///               zmij was patched to produce identical output to dragonbox,
        ///               so these results still hold.
        ///
        /// exp < 0:     |value| < 1, not an integer.
        /// exp > 30:    |value| >= 2^31, overflows Int32.

        /// Most common fast path first: exp 0..24, exact integers.
        if (decomposed.isIntegerInRepresentableRange() || exp == 24)
        {
            result = detail::writeIntegerFloatText(Int32(f32), buffer) - buffer;
            if (force_decimal_point)
                buffer[result++] = '.';
            return result;
        }
        /// Extended fast path: exp 25..30, round to "roundest" decimal then itoa.
        else if (exp > 24 && exp <= 30)
        {
            result = detail::writeFloatTextFastPathFloat32Rounded(f32, exp, buffer);
            if (force_decimal_point)
                buffer[result++] = '.';
            return result;
        }
        /// Not an integer, or exp out of range: use zmij.
        else
            result = detail::writeShortestFloatText(f32, buffer) - buffer;
    }
    else
        static_assert(false, "`writeFloatTextFastPath` supports only `Float64`, `Float32` and `BFloat16`");

    /// The integer paths have already handled `force_decimal_point`. The `zmij` path can also
    /// emit a bare integer for large magnitudes (e.g. `toFloat32(1.23e20)` ->
    /// `123000000000000000000`). Append a point if there is no point or exponent in its output.
    /// The `isFinite` guard keeps `inf`/`nan` untouched. The caller guarantees at least
    /// `DoubleConverter<false>::MAX_REPRESENTATION_LENGTH` bytes, which leaves room for the extra '.'.
    if (force_decimal_point && isFinite(x)
        && find_first_symbols<'.', 'e', 'E'>(buffer, buffer + result) == buffer + result)
    {
        buffer[result] = '.';
        ++result;
    }

    return result;
}

namespace detail
{
template <typename T>
requires is_floating_point<T>
void writeFloatTextThroughStackBuffer(T x, WriteBuffer & buf, bool force_decimal_point);

extern template void writeFloatTextThroughStackBuffer(Float64 x, WriteBuffer & buf, bool force_decimal_point);
extern template void writeFloatTextThroughStackBuffer(Float32 x, WriteBuffer & buf, bool force_decimal_point);
extern template void writeFloatTextThroughStackBuffer(BFloat16 x, WriteBuffer & buf, bool force_decimal_point);
}

template <typename T>
requires is_floating_point<T>
ALWAYS_INLINE inline void writeFloatText(T x, WriteBuffer & buf, bool force_decimal_point = false)
{
    using Converter = DoubleConverter<false>;
    if (likely(buf.available() >= Converter::MAX_REPRESENTATION_LENGTH))
    {
        buf.position() += writeFloatTextFastPath(x, buf.position(), force_decimal_point);
        return;
    }

    detail::writeFloatTextThroughStackBuffer(x, buf, force_decimal_point);
}

template <typename T>
requires is_floating_point<T>
void writeFloatText(T x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point = false);

extern template void writeFloatText(Float64 x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point);
extern template void writeFloatText(Float32 x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point);
extern template void writeFloatText(BFloat16 x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point);


inline void writeString(const char * data, size_t size, WriteBuffer & buf)
{
    buf.write(data, size);
}

inline void writeString(std::string_view ref, WriteBuffer & buf)
{
    writeString(ref.data(), ref.size(), buf);
}

/** Writes a C-string without creating a temporary object. If the string is a literal, then `strlen` is executed at the compilation stage.
  * Use when the string is a literal.
  */
#define writeCString(s, buf) \
    (buf).write((s), strlen(s))

/** Writes a string for use in the JSON format:
 *  - the string is written in double quotes
 *  - slash character '/' is escaped for compatibility with JavaScript
 *  - bytes from the range 0x00-0x1F except `\b', '\f', '\n', '\r', '\t' are escaped as \u00XX
 *  - code points U+2028 and U+2029 (byte sequences in UTF-8: e2 80 a8, e2 80 a9) are escaped as \u2028 and \u2029
 *  - it is assumed that string is in UTF-8, the invalid UTF-8 is not processed
 *  - all other non-ASCII characters remain as is
 */
void writeJSONString(const char * begin, const char * end, WriteBuffer & buf, const FormatSettings & settings);
void writeJSONStringWithSlashEscaping(const char * begin, const char * end, WriteBuffer & buf, bool escape_forward_slashes);


/** Will escape quote_character and a list of special characters('\b', '\f', '\n', '\r', '\t', '\0', '\\').
 *   - when escape_quote_with_quote is true, use backslash to escape list of special characters,
 *      and use quote_character to escape quote_character. such as: 'hello''world'
 *     otherwise use backslash to escape list of special characters and quote_character
 *   - when escape_backslash_with_backslash is true, backslash is escaped with another backslash
 */
template <char quote_character, bool escape_quote_with_quote = false, bool escape_backslash_with_backslash = true>
void writeAnyEscapedString(const char * begin, const char * end, WriteBuffer & buf)
{
    const char * pos = begin;
    while (true)
    {
        /// On purpose we will escape more characters than minimally necessary.
        const char * next_pos = find_first_symbols<'\b', '\f', '\n', '\r', '\t', '\0', '\\', quote_character>(pos, end);

        /// NOLINTBEGIN(readability-else-after-return)
        if (next_pos == end)
        {
            buf.write(pos, next_pos - pos);
            break;
        }
        else
        {
            buf.write(pos, next_pos - pos);
            pos = next_pos;
            /// One `write` of a constant size per escape sequence keeps this function small enough to be inlined.
            char escaped[2] = {'\\', 0};
            size_t escaped_size = 2;
            switch (*pos)
            {
                case quote_character:
                    if constexpr (escape_quote_with_quote)
                        escaped[0] = quote_character;
                    escaped[1] = quote_character;
                    break;
                case '\b':
                    escaped[1] = 'b';
                    break;
                case '\f':
                    escaped[1] = 'f';
                    break;
                case '\n':
                    escaped[1] = 'n';
                    break;
                case '\r':
                    escaped[1] = 'r';
                    break;
                case '\t':
                    escaped[1] = 't';
                    break;
                case '\0':
                    escaped[1] = '0';
                    break;
                case '\\':
                    if constexpr (escape_backslash_with_backslash)
                        escaped[1] = '\\';
                    else
                        escaped_size = 1;
                    break;
                default:
                    escaped[0] = *pos;
                    escaped_size = 1;
            }
            if (escaped_size == 2)
                buf.write(escaped, 2);
            else
                buf.write(escaped[0]);
            ++pos;
        }
        /// NOLINTEND(readability-else-after-return)
    }
}

/// Define special characters in Markdown according to the standards specified by CommonMark.
inline void writeAnyMarkdownEscapedString(const char * begin, const char * end, WriteBuffer & buf)
{
    for (const char * it = begin; it != end; ++it)
    {
        switch (*it)
        {
            case '!':
                writeChar('\\', buf);
                writeChar('!', buf);
                break;
            case '"':
                writeChar('\\', buf);
                writeChar('"', buf);
                break;
            case '#':
                writeChar('\\', buf);
                writeChar('#', buf);
                break;
            case '$':
                writeChar('\\', buf);
                writeChar('$', buf);
                break;
            case '%':
                writeChar('\\', buf);
                writeChar('%', buf);
                break;
            case '&':
                writeChar('\\', buf);
                writeChar('&', buf);
                break;
            case '\'':
                writeChar('\\', buf);
                writeChar('\'', buf);
                break;
            case '(':
                writeChar('\\', buf);
                writeChar('(', buf);
                break;
            case ')':
                writeChar('\\', buf);
                writeChar(')', buf);
                break;
            case '*':
                writeChar('\\', buf);
                writeChar('*', buf);
                break;
            case '+':
                writeChar('\\', buf);
                writeChar('+', buf);
                break;
            case ',':
                writeChar('\\', buf);
                writeChar(',', buf);
                break;
            case '-':
                writeChar('\\', buf);
                writeChar('-', buf);
                break;
            case '.':
                writeChar('\\', buf);
                writeChar('.', buf);
                break;
            case '/':
                writeChar('\\', buf);
                writeChar('/', buf);
                break;
            case ':':
                writeChar('\\', buf);
                writeChar(':', buf);
                break;
            case ';':
                writeChar('\\', buf);
                writeChar(';', buf);
                break;
            case '<':
                writeChar('\\', buf);
                writeChar('<', buf);
                break;
            case '=':
                writeChar('\\', buf);
                writeChar('=', buf);
                break;
            case '>':
                writeChar('\\', buf);
                writeChar('>', buf);
                break;
            case '?':
                writeChar('\\', buf);
                writeChar('?', buf);
                break;
            case '@':
                writeChar('\\', buf);
                writeChar('@', buf);
                break;
            case '[':
                writeChar('\\', buf);
                writeChar('[', buf);
                break;
            case '\\':
                writeChar('\\', buf);
                writeChar('\\', buf);
                break;
            case ']':
                writeChar('\\', buf);
                writeChar(']', buf);
                break;
            case '^':
                writeChar('\\', buf);
                writeChar('^', buf);
                break;
            case '_':
                writeChar('\\', buf);
                writeChar('_', buf);
                break;
            case '`':
                writeChar('\\', buf);
                writeChar('`', buf);
                break;
            case '{':
                writeChar('\\', buf);
                writeChar('{', buf);
                break;
            case '|':
                writeChar('\\', buf);
                writeChar('|', buf);
                break;
            case '}':
                writeChar('\\', buf);
                writeChar('}', buf);
                break;
            case '~':
                writeChar('\\', buf);
                writeChar('~', buf);
                break;
            default:
                writeChar(*it, buf);
        }
    }
}

inline void writeJSONString(std::string_view s, WriteBuffer & buf, const FormatSettings & settings)
{
    writeJSONString(s.data(), s.data() + s.size(), buf, settings);
}

inline void writeJSONStringWithSlashEscaping(std::string_view s, WriteBuffer & buf, bool escape_forward_slashes)
{
    writeJSONStringWithSlashEscaping(s.data(), s.data() + s.size(), buf, escape_forward_slashes);
}


template <char c>
void writeAnyEscapedString(std::string_view s, WriteBuffer & buf)
{
    writeAnyEscapedString<c>(s.data(), s.data() + s.size(), buf);
}


inline void writeEscapedString(const char * str, size_t size, WriteBuffer & buf)
{
    writeAnyEscapedString<'\''>(str, str + size, buf);
}

inline void writeEscapedString(std::string_view ref, WriteBuffer & buf)
{
    writeEscapedString(ref.data(), ref.size(), buf);
}

inline void writeMarkdownEscapedString(const char * str, size_t size, WriteBuffer & buf)
{
    writeAnyMarkdownEscapedString(str, str + size, buf);
}

inline void writeMarkdownEscapedString(std::string_view ref, WriteBuffer & buf)
{
    writeMarkdownEscapedString(ref.data(), ref.size(), buf);
}

template <char quote_character>
void writeAnyQuotedString(const char * begin, const char * end, WriteBuffer & buf)
{
    writeChar(quote_character, buf);
    writeAnyEscapedString<quote_character>(begin, end, buf);
    writeChar(quote_character, buf);
}


template <char quote_character>
void writeAnyQuotedString(std::string_view ref, WriteBuffer & buf)
{
    writeAnyQuotedString<quote_character>(ref.data(), ref.data() + ref.size(), buf);
}


inline void writeQuotedString(const String & s, WriteBuffer & buf)
{
    writeAnyQuotedString<'\''>(s, buf);
}

inline void writeQuotedString(std::string_view ref, WriteBuffer & buf)
{
    writeAnyQuotedString<'\''>(ref.data(), ref.data() + ref.size(), buf);
}

inline void writeQuotedStringPostgreSQL(std::string_view ref, WriteBuffer & buf)
{
    writeChar('\'', buf);
    writeAnyEscapedString<'\'', true, false>(ref.data(), ref.data() + ref.size(), buf);
    writeChar('\'', buf);
}

/// PostgreSQL string literal that round-trips every byte of the string, for queries generated by
/// ClickHouse (pushed-down predicates and table arguments). `writeQuotedStringPostgreSQL` above
/// escapes control characters as backslash sequences, but a standard-conforming PostgreSQL string
/// literal ('...') does not interpret backslashes: a real tab written as '\t' is read back as the
/// two characters `\` `t`. Here the value is emitted so that PostgreSQL reads back exactly the
/// original bytes regardless of the server's `standard_conforming_strings` setting:
///   - when no byte needs a backslash escape, a regular literal with doubled quotes is written;
///   - otherwise the escape string constant form E'...' is used, whose backslash escapes are
///     interpreted the same way on every PostgreSQL configuration (backslash itself is doubled).
/// A NUL byte cannot appear in a PostgreSQL string value at all (E'\0' is rejected by the server),
/// so predicates whose string literals contain NUL must not be pushed down. This is enforced
/// upstream: transformQueryForExternalDatabase's isCompatible rejects such literals (so they are
/// evaluated by ClickHouse instead), and FieldVisitorToStringPostgreSQL fails explicitly if one
/// is ever formatted. Hence this function never receives a NUL byte.
inline void writeQuotedStringPostgreSQLLossless(std::string_view ref, WriteBuffer & buf)
{
    if (ref.find_first_of("\b\f\n\r\t\\") != std::string_view::npos)
    {
        writeChar('E', buf);
        writeChar('\'', buf);
        writeAnyEscapedString<'\'', true, true>(ref.data(), ref.data() + ref.size(), buf);
        writeChar('\'', buf);
    }
    else
    {
        /// Only quote doubling can fire here, which means the same thing in both literal forms.
        writeQuotedStringPostgreSQL(ref, buf);
    }
}

/// SQLite string literals: only ' must be escaped as ''; all other bytes (including backslash,
/// newline, tab) are embedded literally.
/// NUL bytes (\0) cannot be represented in a SQLite string literal at all: sqlite3GetToken's
/// CC_QUOTE loop terminates on c==0 even inside a string literal, returning TK_ILLEGAL. There is
/// no escape sequence for it, so predicates whose string literals contain NUL must not be pushed
/// down. This is enforced upstream: transformQueryForExternalDatabase's isCompatible rejects such
/// literals (so they are evaluated by ClickHouse instead), and FieldVisitorToStringSQLite fails
/// explicitly if one is ever formatted. Hence this function never receives a NUL byte.
inline void writeQuotedStringSQLite(std::string_view ref, WriteBuffer & buf)
{
    writeChar('\'', buf);
    for (char c : ref)
    {
        if (c == '\'')
            writeChar('\'', buf);
        writeChar(c, buf);
    }
    writeChar('\'', buf);
}

/// MySQL string literals. MySQL reads the escape sequences that `writeQuotedString` writes for a quote, a
/// backslash and the bytes 0x00 (`\0`), 0x08 (`\b`), 0x09 (`\t`), 0x0A (`\n`) and 0x0D (`\r`) back as the
/// original byte, but it has no `\f`: it reads an escape sequence it does not know as the escaped character
/// itself, so `\f` is the letter `f`. A form feed (0x0C) is therefore written as is, which a MySQL string
/// literal accepts like any other byte.
inline void writeQuotedStringMySQL(std::string_view ref, WriteBuffer & buf)
{
    const char * pos = ref.data();
    const char * end = pos + ref.size();

    writeChar('\'', buf);
    while (true)
    {
        const char * form_feed = find_first_symbols<'\f'>(pos, end);
        writeAnyEscapedString<'\''>(pos, form_feed, buf);
        if (form_feed == end)
            break;
        writeChar('\f', buf);
        pos = form_feed + 1;
    }
    writeChar('\'', buf);
}

/// SQLite identifiers: a " is escaped by doubling it; every other byte, backslash included, is literal.
inline void writeDoubleQuotedStringSQLite(std::string_view ref, WriteBuffer & buf)
{
    writeChar('"', buf);
    for (char c : ref)
    {
        if (c == '"')
            writeChar('"', buf);
        writeChar(c, buf);
    }
    writeChar('"', buf);
}

/// PostgreSQL quoted identifiers: a `"` is escaped by doubling it, and every other byte, backslash
/// included, is literal. `writeDoubleQuotedString` instead emits an embedded `"` as `\"`, which
/// PostgreSQL reads as the end of the identifier followed by SQL, and doubles a real backslash.
inline void writeDoubleQuotedStringPostgreSQL(std::string_view ref, WriteBuffer & buf)
{
    writeChar('"', buf);
    for (char c : ref)
    {
        if (c == '"')
            writeChar('"', buf);
        writeChar(c, buf);
    }
    writeChar('"', buf);
}

inline void writeDoubleQuotedString(const String & s, WriteBuffer & buf)
{
    writeAnyQuotedString<'"'>(s, buf);
}

inline void writeDoubleQuotedString(std::string_view s, WriteBuffer & buf)
{
    writeAnyQuotedString<'"'>(s, buf);
}

/// Text inside a Graphviz DOT quoted string: `"` and `\` are escaped with a backslash, every other byte is literal.
inline void writeGraphvizEscapedString(std::string_view s, WriteBuffer & buf)
{
    for (char c : s)
    {
        if (c == '"' || c == '\\')
            writeChar('\\', buf);
        writeChar(c, buf);
    }
}

/// Outputs a string in backquotes.
inline void writeBackQuotedString(std::string_view s, WriteBuffer & buf)
{
    writeAnyQuotedString<'`'>(s, buf);
}

/// Outputs a string in backquotes for MySQL.
inline void writeBackQuotedStringMySQL(std::string_view s, WriteBuffer & buf)
{
    writeChar('`', buf);
    writeAnyEscapedString<'`', true>(s.data(), s.data() + s.size(), buf);
    writeChar('`', buf);
}

/// Outputs a string in backquotes with SQLite identifier escaping. Unlike MySQL-style formatting, control
/// characters and backslashes stay literal; only an embedded backquote is escaped by doubling it.
inline void writeBackQuotedStringSQLite(std::string_view s, WriteBuffer & buf)
{
    writeChar('`', buf);
    for (char c : s)
    {
        if (c == '`')
            writeChar('`', buf);
        writeChar(c, buf);
    }
    writeChar('`', buf);
}


/// Write quoted if the string doesn't look like and identifier.
void writeProbablyBackQuotedString(std::string_view s, WriteBuffer & buf);
void writeProbablyDoubleQuotedString(std::string_view s, WriteBuffer & buf);
void writeProbablyDoubleQuotedStringPostgreSQL(std::string_view s, WriteBuffer & buf);
void writeProbablyBackQuotedStringMySQL(std::string_view s, WriteBuffer & buf);
void writeProbablyBackQuotedStringSQLite(std::string_view s, WriteBuffer & buf);


/** Outputs the string in for the CSV format.
  * Rules:
  * - the string is outputted in quotation marks;
  * - the quotation mark inside the string is outputted as two quotation marks in sequence.
  */
template <char quote = '"'>
void writeCSVString(const char * begin, const char * end, WriteBuffer & buf)
{
    writeChar(quote, buf);

    const char * pos = begin;
    while (true)
    {
        const char * next_pos = find_first_symbols<quote>(pos, end);

        if (next_pos == end)
        {
            buf.write(pos, end - pos);
            break;
        }

        /// Quotation.
        ++next_pos;
        buf.write(pos, next_pos - pos);
        writeChar(quote, buf);

        pos = next_pos;
    }

    writeChar(quote, buf);
}

template <char quote = '"'>
void writeCSVString(const String & s, WriteBuffer & buf)
{
    writeCSVString<quote>(s.data(), s.data() + s.size(), buf);
}

template <char quote = '"'>
void writeCSVString(std::string_view s, WriteBuffer & buf)
{
    writeCSVString<quote>(s.data(), s.data() + s.size(), buf);
}

inline void writeXMLStringForTextElementOrAttributeValue(const char * begin, const char * end, WriteBuffer & buf)
{
    const char * pos = begin;
    while (true)
    {
        const char * next_pos = find_first_symbols<'<', '&', '>', '"', '\''>(pos, end);

        if (next_pos == end)
        {
            buf.write(pos, end - pos);
            break;
        }
        if (*next_pos == '<')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&lt;", buf);
        }
        else if (*next_pos == '&')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&amp;", buf);
        }
        else if (*next_pos == '>')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&gt;", buf);
        }
        else if (*next_pos == '"')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&quot;", buf);
        }
        else if (*next_pos == '\'')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&apos;", buf);
        }

        pos = next_pos;
    }
}

inline void writeXMLStringForTextElementOrAttributeValue(std::string_view s, WriteBuffer & buf)
{
    writeXMLStringForTextElementOrAttributeValue(s.data(), s.data() + s.size(), buf);
}

/// Writing a string to a text node in XML (not into an attribute - otherwise you need more escaping).
inline void writeXMLStringForTextElement(const char * begin, const char * end, WriteBuffer & buf)
{
    const char * pos = begin;
    while (true)
    {
        /// NOTE Perhaps for some XML parsers, you need to escape the zero byte and some control characters.
        const char * next_pos = find_first_symbols<'<', '&'>(pos, end);

        if (next_pos == end)
        {
            buf.write(pos, end - pos);
            break;
        }
        if (*next_pos == '<')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&lt;", buf);
        }
        else if (*next_pos == '&')
        {
            buf.write(pos, next_pos - pos);
            ++next_pos;
            writeCString("&amp;", buf);
        }

        pos = next_pos;
    }
}

inline void writeXMLStringForTextElement(std::string_view s, WriteBuffer & buf)
{
    writeXMLStringForTextElement(s.data(), s.data() + s.size(), buf);
}

/// @brief Serialize `uuid` into an array of characters in big-endian byte order.
/// @return Array of characters in big-endian byte order.
std::array<char, 36> formatUUID(const UUID & uuid);

inline void writeUUIDText(const UUID & uuid, WriteBuffer & buf)
{
    const auto serialized_uuid = formatUUID(uuid);
    buf.write(serialized_uuid.data(), serialized_uuid.size());
}

void writeIPv4Text(const IPv4 & ip, WriteBuffer & buf);
void writeIPv6Text(const IPv6 & ip, WriteBuffer & buf);

template <typename DecimalType, bool cut_trailing_zeros_align_to_groups_of_thousands = false>
inline void writeDateTime64FractionalText(typename DecimalType::NativeType fractional, UInt32 scale, WriteBuffer & buf)
{
    static constexpr UInt32 MaxScale = DecimalUtils::max_precision<DecimalType>;

    char data[20] = {'0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0'};
    static_assert(sizeof(data) >= MaxScale);

    for (Int32 pos = scale - 1; pos >= 0 && fractional; --pos, fractional /= DateTime64(10))
        data[pos] += fractional % DateTime64(10);

    if constexpr (cut_trailing_zeros_align_to_groups_of_thousands)
    {
        UInt32 last_non_zero_pos = 0;
        for (UInt32 pos = 0; pos < scale; ++pos)
        {
            if (data[pos] != '0')
            {
                last_non_zero_pos = pos;
            }
        }
        size_t new_scale = ((last_non_zero_pos / 3) + 1) * 3;
        writeString(&data[0], new_scale, buf);
    }
    else
    {
        writeString(&data[0], static_cast<size_t>(scale), buf);
    }
}

static const char digits100[201] =
    "00010203040506070809"
    "10111213141516171819"
    "20212223242526272829"
    "30313233343536373839"
    "40414243444546474849"
    "50515253545556575859"
    "60616263646566676869"
    "70717273747576777879"
    "80818283848586878889"
    "90919293949596979899";

/// in YYYY-MM-DD format
template <char delimiter = '-'>
inline void writeDateText(const LocalDate & date, WriteBuffer & buf)
{
    if (reinterpret_cast<intptr_t>(buf.position()) + 10 <= reinterpret_cast<intptr_t>(buf.buffer().end()))
    {
        memcpy(buf.position(), &digits100[date.year() / 100 * 2], 2);
        buf.position() += 2;
        memcpy(buf.position(), &digits100[date.year() % 100 * 2], 2);
        buf.position() += 2;
        *buf.position() = delimiter;
        ++buf.position();
        memcpy(buf.position(), &digits100[date.month() * 2], 2);
        buf.position() += 2;
        *buf.position() = delimiter;
        ++buf.position();
        memcpy(buf.position(), &digits100[date.day() * 2], 2);
        buf.position() += 2;
    }
    else
    {
        buf.write(&digits100[date.year() / 100 * 2], 2);
        buf.write(&digits100[date.year() % 100 * 2], 2);
        buf.write(delimiter);
        buf.write(&digits100[date.month() * 2], 2);
        buf.write(delimiter);
        buf.write(&digits100[date.day() * 2], 2);
    }
}

template <char delimiter = '-'>
inline void writeDateText(DayNum date, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    writeDateText<delimiter>(LocalDate(date, time_zone), buf);
}

template <char delimiter = '-'>
inline void writeDateText(ExtendedDayNum date, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    writeDateText<delimiter>(LocalDate(date, time_zone), buf);
}

/// In the format YYYY-MM-DD HH:MM:SS
template <char date_delimeter = '-', char time_delimeter = ':', char between_date_time_delimiter = ' '>
inline void writeDateTimeText(const LocalDateTime & datetime, WriteBuffer & buf)
{
    if (reinterpret_cast<intptr_t>(buf.position()) + 19 <= reinterpret_cast<intptr_t>(buf.buffer().end()))
    {
        memcpy(buf.position(), &digits100[datetime.year() / 100 * 2], 2);
        buf.position() += 2;
        memcpy(buf.position(), &digits100[datetime.year() % 100 * 2], 2);
        buf.position() += 2;
        *buf.position() = date_delimeter;
        ++buf.position();
        memcpy(buf.position(), &digits100[datetime.month() * 2], 2);
        buf.position() += 2;
        *buf.position() = date_delimeter;
        ++buf.position();
        memcpy(buf.position(), &digits100[datetime.day() * 2], 2);
        buf.position() += 2;
        *buf.position() = between_date_time_delimiter;
        ++buf.position();
        memcpy(buf.position(), &digits100[datetime.hour() * 2], 2);
        buf.position() += 2;
        *buf.position() = time_delimeter;
        ++buf.position();
        memcpy(buf.position(), &digits100[datetime.minute() * 2], 2);
        buf.position() += 2;
        *buf.position() = time_delimeter;
        ++buf.position();
        memcpy(buf.position(), &digits100[datetime.second() * 2], 2);
        buf.position() += 2;
    }
    else
    {
        buf.write(&digits100[datetime.year() / 100 * 2], 2);
        buf.write(&digits100[datetime.year() % 100 * 2], 2);
        buf.write(date_delimeter);
        buf.write(&digits100[datetime.month() * 2], 2);
        buf.write(date_delimeter);
        buf.write(&digits100[datetime.day() * 2], 2);
        buf.write(between_date_time_delimiter);
        buf.write(&digits100[datetime.hour() * 2], 2);
        buf.write(time_delimeter);
        buf.write(&digits100[datetime.minute() * 2], 2);
        buf.write(time_delimeter);
        buf.write(&digits100[datetime.second() * 2], 2);
    }
}

/// In the format YYYY-MM-DD HH:MM:SS, according to the specified time zone.
template <char date_delimeter = '-', char time_delimeter = ':', char between_date_time_delimiter = ' '>
inline void writeDateTimeText(time_t datetime, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    writeDateTimeText<date_delimeter, time_delimeter, between_date_time_delimiter>(LocalDateTime(datetime, time_zone), buf);
}

/// In the format YYYY-MM-DD HH:MM:SS.NNNNNNNNN, according to the specified time zone.
template <
    char date_delimeter = '-',
    char time_delimeter = ':',
    char between_date_time_delimiter = ' ',
    char fractional_time_delimiter = '.',
    bool cut_trailing_zeros_align_to_groups_of_thousands = false>
inline void writeDateTimeText(DateTime64 datetime64, UInt32 scale, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    static constexpr UInt32 MaxScale = DecimalUtils::max_precision<DateTime64>;
    scale = scale > MaxScale ? MaxScale : scale;

    auto components = DecimalUtils::split(datetime64, scale);
    /// Case1:
    /// -127914467.877
    /// => whole = -127914467, fraction = 877(After DecimalUtils::split)
    /// => new whole = -127914468(1965-12-12 12:12:12), new fraction = 1000 - 877 = 123(.123)
    /// => 1965-12-12 12:12:12.123
    ///
    /// Case2:
    /// -0.877
    /// => whole = 0, fractional = -877(After DecimalUtils::split)
    /// => whole = -1(1969-12-31 23:59:59), fractional = 1000 + (-877) = 123(.123)
    using T = typename DateTime64::NativeType;
    if (datetime64.value < 0 && components.fractional)
    {
        components.fractional = DecimalUtils::scaleMultiplier<T>(scale) + (components.whole ? T(-1) : T(1)) * components.fractional;
        --components.whole;
    }

    writeDateTimeText<date_delimeter, time_delimeter, between_date_time_delimiter>(LocalDateTime(components.whole, time_zone), buf);
    if constexpr (cut_trailing_zeros_align_to_groups_of_thousands)
    {
        if (scale > 0 && components.fractional != 0)
        {
            buf.write(fractional_time_delimiter);
            writeDateTime64FractionalText<DateTime64, true>(components.fractional, scale, buf);
        }
    }
    else
    {
        if (scale > 0)
        {
            buf.write(fractional_time_delimiter);
            writeDateTime64FractionalText<DateTime64, false>(components.fractional, scale, buf);
        }
    }
}

inline void writeDateTimeTextCutTrailingZerosAlignToGroupOfThousands(DateTime64 datetime64, UInt32 scale, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    writeDateTimeText<'-', ':', ' ', '.', true>(datetime64, scale, buf, time_zone);
}

inline void writeDateTimeTextISO(time_t datetime, WriteBuffer & buf, const DateLUTImpl & utc_time_zone)
{
    writeDateTimeText<'-', ':', 'T'>(datetime, buf, utc_time_zone);
    buf.write('Z');
}

inline void writeDateTimeTextISO(DateTime64 datetime64, UInt32 scale, WriteBuffer & buf, const DateLUTImpl & utc_time_zone)
{
    writeDateTimeText<'-', ':', 'T'>(datetime64, scale, buf, utc_time_zone);
    buf.write('Z');
}

inline void writeDateTimeUnixTimestamp(DateTime64 datetime64, UInt32 scale, WriteBuffer & buf)
{
    static constexpr UInt32 MaxScale = DecimalUtils::max_precision<DateTime64>;
    scale = scale > MaxScale ? MaxScale : scale;

    auto components = DecimalUtils::split(datetime64, scale);
    /// With a zero whole part, the sign of a negative value is in the fractional part.
    if (components.whole == 0 && components.fractional < 0)
    {
        buf.write('-');
        components.fractional = -components.fractional;
    }
    writeIntText(components.whole, buf);

    if (scale > 0)
    {
        buf.write('.');
        writeDateTime64FractionalText<DateTime64>(components.fractional, scale, buf);
    }
}

template <typename DecimalType, bool cut_trailing_zeros_align_to_groups_of_thousands = false>
inline void writeTime64FractionalText(typename DecimalType::NativeType fractional, UInt32 scale, WriteBuffer & buf)
{
    static constexpr UInt32 MaxScale = DecimalUtils::max_precision<DecimalType>;

    char data[20] = {'0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0', '0'};
    static_assert(sizeof(data) >= MaxScale);

    // Handle negative fractional part by using the absolute value for processing
    bool is_negative = fractional < 0;
    typename DecimalType::NativeType abs_fractional = is_negative ? -fractional : fractional;

    for (Int32 pos = scale - 1; pos >= 0 && abs_fractional; --pos, abs_fractional /= 10)
        data[pos] += abs_fractional % 10;

    if constexpr (cut_trailing_zeros_align_to_groups_of_thousands)
    {
        UInt32 last_non_zero_pos = 0;
        for (UInt32 pos = 0; pos < scale; ++pos)
        {
            if (data[pos] != '0')
            {
                last_non_zero_pos = pos;
            }
        }
        size_t new_scale = ((last_non_zero_pos / 3) + 1) * 3;
        writeString(&data[0], new_scale, buf);
    }
    else
    {
        writeString(&data[0], static_cast<size_t>(scale), buf);
    }
}

template <
    char delimiter1 = ':',
    char delimiter2 = ':',
    char fractional_delimiter = '.',
    bool cut_trailing_zeros_align_to_groups_of_thousands = false>
inline void writeTime64Text(const Time64 & time64, UInt32 scale, WriteBuffer & buf)
{
    static constexpr UInt32 MaxScale = DecimalUtils::max_precision<Time64>;
    scale = scale > MaxScale ? MaxScale : scale;

    bool is_negative = time64.value < 0;
    const auto components = DecimalUtils::split(Time64(time64.value), scale);

    LocalTime local_time(components.whole);
    if (is_negative)
        local_time.negative(true); // Keep negative sign even if whole part is 0
    writeTimeText<delimiter1>(local_time, buf);

    if (scale > 0)
    {
        buf.write(fractional_delimiter);
        writeTime64FractionalText<Time64, cut_trailing_zeros_align_to_groups_of_thousands>(
            components.fractional, scale, buf);
    }
}

inline void writeTime64Text(const Time64 & time64, UInt32 scale, WriteBuffer & buf)
{
    writeTime64Text<':', ':', '.', false>(time64, scale, buf);
}

inline void writeTime64TextCutTrailingZerosAlignToGroupOfThousands(const Time64 & time64, UInt32 scale, WriteBuffer & buf)
{
    writeTime64Text<':', ':', '.', true>(time64, scale, buf);
}

inline void writeText(const Time64 & x, WriteBuffer & buf)
{
    const UInt32 fixed_scale = 9;
    writeTime64Text(x, fixed_scale, buf);
}

template <char delimiter1 = ':'>
inline void writeTimeText(const LocalTime & local_time, WriteBuffer & buf)
{
    if (local_time.negative())
        buf.write("-", 1);

    const auto hour = local_time.hour();
    const auto minute = local_time.minute();
    const auto second = local_time.second();

    // Handle hours with variable digits
    if (hour >= 100)
    {
        // 3-digit hours
        char buffer[9] = {
            static_cast<char>('0' + (hour / 100)),      // H
            static_cast<char>('0' + ((hour / 10) % 10)), // H
            static_cast<char>('0' + (hour % 10)),        // H
            delimiter1,
            static_cast<char>('0' + (minute / 10)),      // M
            static_cast<char>('0' + (minute % 10)),      // M
            delimiter1,
            static_cast<char>('0' + (second / 10)),      // S
            static_cast<char>('0' + (second % 10))       // S
        };
        buf.write(buffer, 9);
    }
    else
    {
        // 2 or 1-digit hours
        char buffer[8] = {
            static_cast<char>('0' + (hour / 10)),        // H
            static_cast<char>('0' + (hour % 10)),        // H
            delimiter1,
            static_cast<char>('0' + (minute / 10)),      // M
            static_cast<char>('0' + (minute % 10)),      // M
            delimiter1,
            static_cast<char>('0' + (second / 10)),      // S
            static_cast<char>('0' + (second % 10))       // S
        };
        buf.write(buffer, 8);
    }
}

inline void writeTimeText(const LocalTime & local_time, WriteBuffer & buf)
{
    writeTimeText<':'>(local_time, buf);
}

/// In the format HHH:MM:SS, according to the specified time zone.
template <char time_delimiter = ':'>
inline void writeTimeText(time_t time, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    writeTimeText<time_delimiter>(LocalTime(time, time_zone), buf);
}

inline void writeTimeTextISO(time_t time, WriteBuffer & buf, const DateLUTImpl & utc_time_zone)
{
    writeTimeText(time, buf, utc_time_zone);
    buf.write('Z');
}

inline void writeTimeUnixTimestamp(Time64 time64, UInt32 scale, WriteBuffer & buf)
{
    static constexpr UInt32 MaxScale = DecimalUtils::max_precision<Time64>;
    scale = scale > MaxScale ? MaxScale : scale;

    auto components = DecimalUtils::split(time64, scale);
    writeIntText(components.whole, buf);

    if (scale > 0)
    {
        buf.write('.');
        writeTime64FractionalText<Time64>(components.fractional, scale, buf);
    }
}

inline void writeTimeTextISO(Time64 time64, UInt32 scale, WriteBuffer & buf, const DateLUTImpl &)
{
    writeTime64Text(time64, scale, buf);
    buf.write('Z');
}

inline void writeTimeTextCutTrailingZerosAlignToGroupOfThousands(Time64 time64, UInt32 scale, WriteBuffer & buf, [[maybe_unused]]const DateLUTImpl & time_zone = DateLUT::instance())
{
    writeTime64Text<':', '.', true>(time64, scale, buf);
}

/// Methods for output in binary format.
template <is_trivially_serializable T>
inline void writeBinary(const T & x, WriteBuffer & buf) { writePODBinary(x, buf); }

/// Same, into raw memory holding at least sizeof(T) bytes, advancing the cursor past it. Lets one
/// body serialize a value to either destination.
template <is_trivially_serializable T>
inline void writeBinary(const T & x, char * & dst) { writePODBinary(x, dst); }

inline void writeBinary(const String & x, WriteBuffer & buf) { writeStringBinary(x, buf); }
inline void writeBinary(std::string_view x, WriteBuffer & buf) { writeStringBinary(x, buf); }

inline void writeBinary(const UUID & x, WriteBuffer & buf)
{
    writeUUIDBinary(x, buf);
}

inline void writeBinary(const CityHash_v1_0_2::uint128 & x, WriteBuffer & buf)
{
    writePODBinary(x.low64, buf);
    writePODBinary(x.high64, buf);
}

inline void writeBinary(const FramePointers & x, WriteBuffer & buf) { writePODBinary(x, buf); }

/// Methods for outputting the value in text form for a tab-separated format.

inline void writeText(is_integer auto x, WriteBuffer & buf, [[maybe_unused]] bool force_decimal_point = false)
    requires (sizeof(x) <= 16)
{
    if constexpr (std::is_same_v<decltype(x), bool>)
        writeBoolText(x, buf);
    else if constexpr (std::is_same_v<decltype(x), char>)
        writeChar(x, buf);
    else
        writeIntText(x, buf);
}

inline void writeText(const is_integer auto & x, WriteBuffer & buf, [[maybe_unused]] bool force_decimal_point = false)
    requires (sizeof(x) > 16)
{
    writeIntText(x, buf);
}

template <typename T>
requires is_floating_point<T>
inline void writeText(T x, WriteBuffer & buf, bool force_decimal_point = false) { writeFloatText(x, buf, force_decimal_point); }

inline void writeText(is_enum auto x, WriteBuffer & buf) { writeText(magic_enum::enum_name(x), buf); }

inline void writeText(std::string_view x, WriteBuffer & buf) { writeString(x, buf); }

inline void writeText(const DayNum & x, WriteBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance()) { writeDateText(LocalDate(x, time_zone), buf); }
inline void writeText(const LocalDate & x, WriteBuffer & buf) { writeDateText(x, buf); }
inline void writeText(const LocalDateTime & x, WriteBuffer & buf) { writeDateTimeText(x, buf); }
inline void writeText(const LocalTime & x, WriteBuffer & buf) { writeTimeText(x, buf); }
inline void writeText(const UUID & x, WriteBuffer & buf) { writeUUIDText(x, buf); }
inline void writeText(const IPv4 & x, WriteBuffer & buf) { writeIPv4Text(x, buf); }
inline void writeText(const IPv6 & x, WriteBuffer & buf) { writeIPv6Text(x, buf); }

namespace detail
{
template <typename U>
struct NarrowDecimalTables
{
    static constexpr UInt32 size = std::numeric_limits<U>::digits10 + 1;
    U inverse_of_power_of_five[size]{};
    U max_quotient[size]{};
    U power_of_ten[size]{};

    constexpr NarrowDecimalTables()
    {
        U five = 1;
        for (UInt32 k = 0; k < size; ++k)
        {
            power_of_ten[k] = k ? power_of_ten[k - 1] * 10 : 1;
            max_quotient[k] = std::numeric_limits<U>::max() / power_of_ten[k];
            /// Newton's iteration: an odd number is its own inverse modulo 8, and every step doubles the correct bits.
            U inverse = five;
            for (size_t i = 0; i < 5; ++i)
                inverse *= static_cast<U>(U(2) - five * inverse);
            inverse_of_power_of_five[k] = inverse;
            if (k + 1 < size)
                five *= 5;
        }
    }

    [[nodiscard]] constexpr bool valid() const
    {
        for (UInt32 k = 0; k < size; ++k)
        {
            U five = 1;
            for (UInt32 i = 0; i < k; ++i)
                five *= 5;
            if (static_cast<U>(five * inverse_of_power_of_five[k]) != 1)
                return false;
        }
        return true;
    }
};

template <typename U>
inline constexpr NarrowDecimalTables<U> narrow_decimal_tables{};

static_assert(narrow_decimal_tables<UInt32>.valid() && narrow_decimal_tables<UInt64>.valid());

/// The sign, the digits, the point and the longest fractional field; it also bounds the chunked writes below.
template <typename U>
constexpr size_t max_narrow_decimal_text_length = 1 + max_int_width<U> + 1 + std::numeric_limits<UInt256>::digits10;

/// The fractional digits (at most 9 or 18) are moved as one chunk; the bytes after them are garbage, never counted.
template <typename U>
constexpr size_t narrow_decimal_chunk = sizeof(U) <= sizeof(UInt32) ? 16 : 32;

/// `magnitude / 10^scale` if `magnitude` is a multiple of 10^scale, and a value above `max_quotient[scale]` otherwise,
/// without a division (Granlund and Montgomery, "Division by Invariant Integers using Multiplication", 1994).
template <typename U>
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline U narrowDecimalWholePart(U magnitude, UInt32 scale)
{
    return std::rotr(static_cast<U>(magnitude * narrow_decimal_tables<U>.inverse_of_power_of_five[scale]), static_cast<int>(scale));
}

/// The number of digits of a non-zero `value`; 1233 / 4096 is just below log10(2).
template <typename U>
ALWAYS_INLINE inline UInt32 narrowDecimalDigitCount(U value)
{
    const UInt32 bits = static_cast<UInt32>(std::numeric_limits<U>::digits - std::countl_zero(value));
    const UInt32 guess = (bits * 1233) >> 12;
    return guess + (value >= narrow_decimal_tables<U>.power_of_ten[guess]);
}

/// '0' in `count` bytes at `p`, which has room for 32 at least.
ALWAYS_INLINE inline void writeZeroDigits(char * p, size_t count)
{
    memset(p, '0', 32);
    if (count > 32) [[unlikely]]
        memset(p + 32, '0', count - 32);
}

/// The text of a `Decimal` of at most 64 bits without its sign, from the magnitude of the native value, at `p`, which has
/// room for `max_narrow_decimal_text_length<U>` bytes. Returns the end of the text.
template <typename U>
ALWAYS_INLINE inline char * writeNarrowDecimalText(U magnitude, UInt32 scale, char * p, bool trailing_zeros,
                                                   bool fixed_fractional_length, UInt32 fractional_length,
                                                   bool force_decimal_point)
{
    constexpr size_t chunk = narrow_decimal_chunk<U>;

    if (const U whole = narrowDecimalWholePart(magnitude, scale); whole <= narrow_decimal_tables<U>.max_quotient[scale])
    {
        p = itoa(whole, p);
        if (trailing_zeros && (scale || (fixed_fractional_length && fractional_length > 0)))
        {
            *p = '.';
            ++p;
            const size_t zeros = fixed_fractional_length ? fractional_length : scale;
            writeZeroDigits(p, zeros);
            return p + zeros;
        }
        *p = '.';
        return p + (force_decimal_point ? 1 : 0);
    }

    /// The fractional part is not zero.
    char * fraction = nullptr;
    if (magnitude < narrow_decimal_tables<U>.power_of_ten[scale])
    {
        memset(p, '0', chunk + 2);
        p[1] = '.';
        fraction = p + 2;
        itoa(magnitude, fraction + scale - narrowDecimalDigitCount(magnitude));
    }
    else
    {
        fraction = itoa(magnitude, p) - scale;
        memmove(fraction + 1, fraction, chunk);
        *fraction = '.';
        ++fraction;
    }

    char * end = fraction + scale;
    if (fixed_fractional_length)
    {
        writeZeroDigits(end, fractional_length - scale);
        return fraction + fractional_length;
    }
    if (!trailing_zeros)
        while (end[-1] == '0')
            --end;
    return end;
}

template <typename U>
void writeNarrowDecimalTextThroughBuffer(U magnitude, UInt32 scale, bool negative, WriteBuffer & ostr, bool trailing_zeros,
                                        bool fixed_fractional_length, UInt32 fractional_length, bool force_decimal_point);

extern template void writeNarrowDecimalTextThroughBuffer(UInt32 magnitude, UInt32 scale, bool negative, WriteBuffer & ostr,
                                                         bool trailing_zeros, bool fixed_fractional_length,
                                                         UInt32 fractional_length, bool force_decimal_point);
extern template void writeNarrowDecimalTextThroughBuffer(UInt64 magnitude, UInt32 scale, bool negative, WriteBuffer & ostr,
                                                         bool trailing_zeros, bool fixed_fractional_length,
                                                         UInt32 fractional_length, bool force_decimal_point);

/// The text of a `Decimal` whose native type is wider than 64 bits, with a fractional field (`scale` > 0, or a fixed
/// fractional length > 0), from the native `value` at `scale`. The division of such a value by a power of ten is a
/// library call or a long division, and splitting it into the whole and the fractional part took two of them, so the
/// magnitude is converted to text once, and the point is put among its digits. `negative` is the sign of the value
/// before rounding, so that a value rounded to zero keeps its minus. Out of line: `writeText` is inlined in many places.
template <typename T>
void writeWideDecimalText(const T & value, UInt32 scale, bool negative, WriteBuffer & ostr, bool trailing_zeros,
                          bool fixed_fractional_length, UInt32 fractional_length, bool force_decimal_point);

extern template void writeWideDecimalText(const Int128 & value, UInt32 scale, bool negative, WriteBuffer & ostr,
                                          bool trailing_zeros, bool fixed_fractional_length, UInt32 fractional_length,
                                          bool force_decimal_point);
extern template void writeWideDecimalText(const Int256 & value, UInt32 scale, bool negative, WriteBuffer & ostr,
                                          bool trailing_zeros, bool fixed_fractional_length, UInt32 fractional_length,
                                          bool force_decimal_point);
extern template void writeWideDecimalText(const Int512 & value, UInt32 scale, bool negative, WriteBuffer & ostr,
                                          bool trailing_zeros, bool fixed_fractional_length, UInt32 fractional_length,
                                          bool force_decimal_point);
}

template <typename T>
void writeText(Decimal<T> x, UInt32 scale, WriteBuffer & ostr, bool trailing_zeros = false,
               bool fixed_fractional_length = false, UInt32 fractional_length = 0,
               bool force_decimal_point = false)
{
    /// The scale of a `DecimalField` is not tied to a data type, so check it in the release build before any
    /// arithmetic that depends on it: a scale wider than the type overflows `scaleMultiplier` and the rounding
    /// below, and a scale of 2^31 or more becomes a negative exponent, which gives a division by zero.
    constexpr size_t max_scale = DecimalUtils::max_precision<Decimal<T>>;
    constexpr size_t max_fractional_length = sizeof(T) > sizeof(UInt256)
        ? std::numeric_limits<UInt512>::digits10
        : std::numeric_limits<UInt256>::digits10;
    if (scale > max_scale || fractional_length > max_fractional_length) [[unlikely]]
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "Cannot write a decimal with scale {} and {} fractional digits: the maximum scale is {} and at most {} fractional digits are supported",
            scale, fractional_length, max_scale, max_fractional_length);

    /// A fixed fractional length narrower than the scale rounds the value away from zero. Round the whole value
    /// before it is split, so that a carry out of the fractional part reaches the whole part: rounding the
    /// fractional part alone turns 9.995 into 9.00 instead of 10.00.
    Decimal<T> rounded = x;
    UInt32 rounded_scale = scale;

    if (fixed_fractional_length && fractional_length < scale)
    {
        /// Round half away from zero. The dropped digits reach half of the dropped field exactly when the first
        /// of them is at least five, so this is the same rounding the fractional part alone used to do, and it
        /// takes one division rather than two - which matters, because a division of a `wide::integer` is slow.
        const T half = DecimalUtils::scaleMultiplier<T>(scale - fractional_length - 1) * 5;
        const T divisor = half * 2;

        T value = x.value / divisor;
        const T dropped = x.value - value * divisor;
        if (dropped >= half)
            ++value;
        else if (dropped <= -half)
            --value;

        rounded = Decimal<T>(value);
        rounded_scale = fractional_length;
    }

    if constexpr (sizeof(T) <= sizeof(Int64))
    {
        using U = make_unsigned_t<T>;
        /// The magnitude of the minimum does not fit in `T`.
        const U magnitude = rounded.value < 0 ? static_cast<U>(-(rounded.value + 1)) + 1 : static_cast<U>(rounded.value);
        if (likely(ostr.available() >= detail::max_narrow_decimal_text_length<U>))
        {
            /// The minus is the sign of the value before rounding, so that a value rounded to zero keeps it.
            char * p = ostr.position();
            *p = '-';
            p += x.value < 0;
            ostr.position() = detail::writeNarrowDecimalText(
                magnitude, rounded_scale, p, trailing_zeros, fixed_fractional_length, fractional_length, force_decimal_point);
        }
        else
        {
            detail::writeNarrowDecimalTextThroughBuffer(magnitude, rounded_scale, x.value < 0, ostr, trailing_zeros,
                                                        fixed_fractional_length, fractional_length, force_decimal_point);
        }
        return;
    }

    if constexpr (sizeof(T) > sizeof(Int64))
    {
        if (rounded_scale || (fixed_fractional_length && fractional_length > 0))
        {
            detail::writeWideDecimalText(rounded.value, rounded_scale, x.value < 0, ostr, trailing_zeros,
                                         fixed_fractional_length, fractional_length, force_decimal_point);
            return;
        }
        /// Without a fractional field, the text is the text of the integer, as below.
    }

    T part = DecimalUtils::getWholePart(rounded, rounded_scale);

    if (x.value < 0 && part == 0)
    {
        writeChar('-', ostr); /// avoid crop leading minus when whole part is zero
    }

    writeIntText(part, ostr);

    /// Force a trailing decimal point for whole-number values when no fractional digits were written.
    if (force_decimal_point)
        writeChar('.', ostr);
}

/// String, date, datetime are in single quotes with C-style escaping. Numbers - without.
template <typename T>
requires is_arithmetic_v<T>
inline void writeQuoted(const T & x, WriteBuffer & buf) { writeText(x, buf); }

inline void writeQuoted(const String & x, WriteBuffer & buf) { writeQuotedString(x, buf); }

inline void writeQuoted(std::string_view x, WriteBuffer & buf) { writeQuotedString(x, buf); }

inline void writeQuoted(const LocalDate & x, WriteBuffer & buf)
{
    writeChar('\'', buf);
    writeDateText(x, buf);
    writeChar('\'', buf);
}

inline void writeQuoted(const LocalDateTime & x, WriteBuffer & buf)
{
    writeChar('\'', buf);
    writeDateTimeText(x, buf);
    writeChar('\'', buf);
}

inline void writeQuoted(const UUID & x, WriteBuffer & buf)
{
    writeChar('\'', buf);
    writeText(x, buf);
    writeChar('\'', buf);
}

inline void writeQuoted(const IPv4 & x, WriteBuffer & buf)
{
    writeChar('\'', buf);
    writeText(x, buf);
    writeChar('\'', buf);
}

inline void writeQuoted(const IPv6 & x, WriteBuffer & buf)
{
    writeChar('\'', buf);
    writeText(x, buf);
    writeChar('\'', buf);
}

/// String, date, datetime are in double quotes with C-style escaping. Numbers - without.
template <typename T>
requires is_arithmetic_v<T>
inline void writeDoubleQuoted(const T & x, WriteBuffer & buf) { writeText(x, buf); }

inline void writeDoubleQuoted(const String & x, WriteBuffer & buf) { writeDoubleQuotedString(x, buf); }

inline void writeDoubleQuoted(std::string_view x, WriteBuffer & buf) { writeDoubleQuotedString(x, buf); }

inline void writeDoubleQuoted(const LocalDate & x, WriteBuffer & buf)
{
    writeChar('"', buf);
    writeDateText(x, buf);
    writeChar('"', buf);
}

inline void writeDoubleQuoted(const LocalDateTime & x, WriteBuffer & buf)
{
    writeChar('"', buf);
    writeDateTimeText(x, buf);
    writeChar('"', buf);
}

inline void writeDoubleQuoted(const UUID & x, WriteBuffer & buf)
{
    writeChar('"', buf);
    writeText(x, buf);
    writeChar('"', buf);
}

inline void writeDoubleQuoted(const IPv4 & x, WriteBuffer & buf)
{
    writeChar('"', buf);
    writeText(x, buf);
    writeChar('"', buf);
}

inline void writeDoubleQuoted(const IPv6 & x, WriteBuffer & buf)
{
    writeChar('"', buf);
    writeText(x, buf);
    writeChar('"', buf);
}

/// String - in double quotes and with CSV-escaping; date, datetime - in double quotes. Numbers - without.
template <typename T>
requires is_arithmetic_v<T>
inline void writeCSV(const T & x, WriteBuffer & buf) { writeText(x, buf); }

inline void writeCSV(const String & x, WriteBuffer & buf) { writeCSVString<>(x, buf); }
inline void writeCSV(const LocalDate & x, WriteBuffer & buf) { writeDoubleQuoted(x, buf); }
inline void writeCSV(const LocalDateTime & x, WriteBuffer & buf) { writeDoubleQuoted(x, buf); }
inline void writeCSV(const UUID & x, WriteBuffer & buf) { writeDoubleQuoted(x, buf); }
inline void writeCSV(const IPv4 & x, WriteBuffer & buf) { writeDoubleQuoted(x, buf); }
inline void writeCSV(const IPv6 & x, WriteBuffer & buf) { writeDoubleQuoted(x, buf); }

template <StdVector V>
void writeBinary(const V & x, WriteBuffer & buf)
{
    size_t size = x.size();
    writeVarUInt(size, buf);
    for (size_t i = 0; i < size; ++i)
        writeBinary(x[i], buf);
}

template <StdVector V>
void writeQuoted(const V & x, WriteBuffer & buf)
{
    writeChar('[', buf);
    for (size_t i = 0, size = x.size(); i < size; ++i)
    {
        if (i != 0)
            writeChar(',', buf);
        writeQuoted(x[i], buf);
    }
    writeChar(']', buf);
}

template <StdVector V>
void writeDoubleQuoted(const V & x, WriteBuffer & buf)
{
    writeChar('[', buf);
    for (size_t i = 0, size = x.size(); i < size; ++i)
    {
        if (i != 0)
            writeChar(',', buf);
        writeDoubleQuoted(x[i], buf);
    }
    writeChar(']', buf);
}

template <StdVector V>
void writeText(const V & x, WriteBuffer & buf)
{
    writeQuoted(x, buf);
}


/// Serialize exception (so that it can be transferred over the network)
void writeException(const Exception & e, WriteBuffer & buf, bool with_stack_trace);


/// An easy-to-use method for converting something to a string in text form.
template <typename T>
inline String toString(const T & x)
{
    WriteBufferFromOwnString buf;
    writeText(x, buf);
    return buf.str();
}

template <is_decimal T>
inline String toString(const T & x, UInt32 scale)
{
    WriteBufferFromOwnString buf;
    writeText(x, scale, buf);
    return buf.str();
}

inline String toString(const CityHash_v1_0_2::uint128 & hash)
{
    WriteBufferFromOwnString buf;
    writeText(hash.low64, buf);
    writeChar('_', buf);
    writeText(hash.high64, buf);
    return buf.str();
}

template <StdVector V>
inline String toStringWithFinalSeparator(const V & x, const String & final_sep)
{
    WriteBufferFromOwnString buf;
    for (auto it = x.begin(); it != x.end(); ++it)
    {
        if (it != x.begin())
        {
            if (std::next(it) == x.end())
                writeString(final_sep, buf);
            else
                writeString(", ", buf);
        }
        writeQuoted(*it, buf);
    }

    return buf.str();
}

inline void writeNullTerminatedString(const String & s, WriteBuffer & buffer)
{
    /// c_str is guaranteed to return zero-terminated string
    buffer.write(s.c_str(), s.size() + 1);
}

/// `out` is either a WriteBuffer or a raw `char *` cursor holding at least sizeof(T) bytes.
template <std::endian endian, typename T, typename Out>
inline void writeBinaryEndian(T x, Out & out)
{
    transformEndianness<endian>(x);
    writeBinary(x, out);
}

template <typename T, typename Out>
inline void writeBinaryLittleEndian(T x, Out & out)
{
    writeBinaryEndian<std::endian::little>(x, out);
}

template <typename T>
inline void writeBinaryBigEndian(T x, WriteBuffer & buf)
{
    writeBinaryEndian<std::endian::big>(x, buf);
}

void writePointerHex(const void * ptr, WriteBuffer & buf);

String fourSpaceIndent(size_t indent);

}

template<>
struct fmt::formatter<DB::UUID>
{
    template<typename ParseContext>
    constexpr auto parse(ParseContext & context)
    {
        return context.begin();
    }

    template<typename FormatContext>
    auto format(const DB::UUID & uuid, FormatContext & context) const
    {
        return fmt::format_to(context.out(), "{}", toString(uuid));
    }
};
