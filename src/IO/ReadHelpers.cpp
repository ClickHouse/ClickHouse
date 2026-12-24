#include <Core/Defines.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/Hex.h>
#include <Common/PODArray.h>
#include <Common/StringUtils.h>
#include <Common/memcpySmall.h>
#include <Common/checkStackSize.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/readFloatText.h>
#include <IO/readDecimalText.h>
#include <IO/Operators.h>
#include <Common/DateLUTImpl.h>
#include <cstdint>
#include <cstdlib>
#include <bit>
#include <utility>

#include <base/simd.h>

#ifdef __SSE2__
    #include <emmintrin.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int CANNOT_PARSE_ESCAPE_SEQUENCE;
    extern const int CANNOT_PARSE_QUOTED_STRING;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int DECIMAL_OVERFLOW;
    extern const int CANNOT_PARSE_DATE;
    extern const int CANNOT_PARSE_UUID;
    extern const int INCORRECT_DATA;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int SYNTAX_ERROR;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

/// Converts num_bytes hex-encoded bytes from src to dst in a single pass, folding validity into
/// `error`: every hex digit is looked up once, and any invalid digit (which unhex maps to 0xff)
/// raises the high nibble of `error`. Valid nibbles are 0..15, so `error & 0xF0` is nonzero iff
/// some digit was invalid. This fuses validation and conversion, avoiding a separate scan.
template <size_t num_bytes, typename IteratorSrc, typename IteratorDst>
inline void parseHexChecked(IteratorSrc src, IteratorDst dst, UInt8 & error)
{
    size_t src_pos = 0;
    size_t dst_pos = 0;
    for (; dst_pos < num_bytes; ++dst_pos, src_pos += 2)
    {
        const UInt8 hi = unhex(static_cast<char>(src[src_pos]));
        const UInt8 lo = unhex(static_cast<char>(src[src_pos + 1]));
        error |= hi | lo;
        dst[dst_pos] = static_cast<UInt8>(hi * 16 + lo);
    }
}

template <typename ReturnType>
static ReturnType parseUUIDImpl(std::span<const UInt8> src, UUID & uuid)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    const auto * src_ptr = src.data();
    const auto size = src.size();

    /// Decode into a local UUID and copy into `uuid` only after validation passes. parseHexChecked
    /// writes the destination as it converts, so decoding straight into `uuid` would clobber the
    /// caller's value on an invalid input; tryParseUUID / tryReadUUIDText must leave it unchanged.
    UUID tmp;

#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    const std::reverse_iterator<UInt8 *> dst(reinterpret_cast<UInt8 *>(&tmp) + sizeof(UUID));
#else
    auto * dst = reinterpret_cast<UInt8 *>(&tmp);
#endif
    if (size == 36)
    {
        /// Validate the 8-4-4-4-12 layout while converting: dashes at positions 8, 13, 18, 23 and hex
        /// digits everywhere else. Conversion and hex validation happen in one pass (see parseHexChecked).
        UInt8 error = 0;
        parseHexChecked<4>(src_ptr, dst + 8, error);
        parseHexChecked<2>(src_ptr + 9, dst + 12, error);
        parseHexChecked<2>(src_ptr + 14, dst + 14, error);
        parseHexChecked<2>(src_ptr + 19, dst, error);
        parseHexChecked<6>(src_ptr + 24, dst + 2, error);
        const bool bad_dashes = src_ptr[8] != '-' || src_ptr[13] != '-' || src_ptr[18] != '-' || src_ptr[23] != '-';
        if (bad_dashes || (error & 0xF0))
        {
            if constexpr (throw_exception)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_UUID,
                    "Cannot parse UUID from String: invalid format, expected 32 or 36 hexadecimal digits with dashes at positions 8, 13, 18, 23");
            else
                return ReturnType(false);
        }
    }
    else if (size == 32)
    {
        UInt8 error = 0;
        parseHexChecked<8>(src_ptr, dst + 8, error);
        parseHexChecked<8>(src_ptr + 16, dst, error);
        if (error & 0xF0)
        {
            if constexpr (throw_exception)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_UUID,
                    "Cannot parse UUID from String: invalid format, expected 32 hexadecimal digits");
            else
                return ReturnType(false);
        }
    }
    else
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Unexpected length when trying to parse UUID ({})", size);
        else
            return ReturnType(false);
    }

    uuid = tmp;
    return ReturnType(true);
}

UUID parseUUID(std::span<const UInt8> src)
{
    UUID uuid;
    parseUUIDImpl<void>(src, uuid);
    return uuid;
}

bool tryParseUUID(std::span<const UInt8> src, UUID & uuid)
{
    return parseUUIDImpl<bool>(src, uuid);
}

void NO_INLINE throwAtAssertionFailed(const char * s, ReadBuffer & buf)
{
    WriteBufferFromOwnString out;
    out << quote << s;

    if (buf.eof())
        out << " at end of stream.";
    else
        out << " before: " << quote << std::string_view(buf.position(), std::min(SHOW_CHARS_ON_SYNTAX_ERROR, buf.buffer().end() - buf.position()));

    throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "Cannot parse input: expected {}", out.str());
}


bool checkString(const char * s, ReadBuffer & buf)
{
    for (; *s; ++s)
    {
        if (buf.eof() || *buf.position() != *s)
            return false;
        ++buf.position();
    }
    return true;
}


bool checkStringCaseInsensitive(const char * s, ReadBuffer & buf)
{
    for (; *s; ++s)
    {
        if (buf.eof())
            return false;

        char c = *buf.position();
        if (!equalsCaseInsensitive(*s, c))
            return false;

        ++buf.position();
    }
    return true;
}


void assertString(const char * s, ReadBuffer & buf)
{
    if (!checkString(s, buf))
        throwAtAssertionFailed(s, buf);
}


void assertEOF(ReadBuffer & buf)
{
    if (!buf.eof())
        throwAtAssertionFailed("eof", buf);
}

void assertNotEOF(ReadBuffer & buf)
{
    if (buf.eof())
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Attempt to read after EOF");
}

void skipDateTimeFractionalSeconds(ReadBuffer & buf)
{
    if (buf.eof() || *buf.position() != '.')
        return;

    ++buf.position();

    bool has_digits = false;
    while (!buf.eof() && isNumericASCII(*buf.position()))
    {
        has_digits = true;
        ++buf.position();
    }

    if (!has_digits)
        throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse the fractional seconds of a date and time value");
}

void throwNumberWithoutDigits()
{
    throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Cannot parse number without any digits");
}

void throwIntegerTextOverflow()
{
    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Integer is out of range of the destination type");
}


void assertStringCaseInsensitive(const char * s, ReadBuffer & buf)
{
    if (!checkStringCaseInsensitive(s, buf))
        throwAtAssertionFailed(s, buf);
}


bool checkStringByFirstCharacterAndAssertTheRestSlow(const char * s, ReadBuffer & buf)
{
    if (buf.eof() || *buf.position() != *s)
        return false;

    assertString(s, buf);
    return true;
}

bool checkStringByFirstCharacterAndAssertTheRestCaseInsensitiveSlow(const char * s, ReadBuffer & buf)
{
    if (buf.eof())
        return false;

    char c = *buf.position();
    if (!equalsCaseInsensitive(*s, c))
        return false;

    assertStringCaseInsensitive(s, buf);
    return true;
}


/// Diagnostic predicate for the bounds-corruption class of bug tracked in
/// `https://github.com/ClickHouse/ClickHouse/issues/104692`. Validates the
/// caller-supplied `[rb.position(), end)` source range against the working
/// buffer `[rb.buffer().begin(), rb.buffer().end())` WITHOUT performing
/// relational pointer comparisons on the untrusted range. C++ relational
/// comparisons between pointers from different allocations are UB; if
/// `working_buffer` is corrupt and its begin/end / `end` come from different
/// allocations, the predicates `end >= rb.position()`, `end <= rb.buffer().end()`,
/// and `rb.position() >= rb.buffer().begin()` could trigger UB before
/// `chassert` ever reports the bug. Compare the four pointers as integer
/// addresses instead.
static void assertReadBufferRangeForAppend(ReadBuffer & rb, const char * end)
{
    auto pos_addr = reinterpret_cast<std::uintptr_t>(rb.position());
    auto end_addr = reinterpret_cast<std::uintptr_t>(end);
    auto wb_begin_addr = reinterpret_cast<std::uintptr_t>(rb.buffer().begin());
    auto wb_end_addr = reinterpret_cast<std::uintptr_t>(rb.buffer().end());
    chassert(pos_addr <= end_addr);
    chassert(end_addr <= wb_end_addr);
    chassert(pos_addr >= wb_begin_addr);
}

template <typename T>
static void appendToStringOrVector(T & s, ReadBuffer & rb, const char * end)
{
    /// Diagnostic asserts for the bounds-corruption class of bug tracked in
    /// `https://github.com/ClickHouse/ClickHouse/issues/104692`. If
    /// `working_buffer` becomes inverted or extends past the underlying owned
    /// `Memory<>`, the `s.append` below memcpys an arbitrary span and corrupts
    /// the destination `String`'s heap arena. The exception then surfaces
    /// either at the memcpy itself (unmapped source) or much later when the
    /// oversized `String` is freed.
    assertReadBufferRangeForAppend(rb, end);
    s.append(rb.position(), end - rb.position());
}

template <>
inline void appendToStringOrVector(PaddedPODArray<UInt8> & s, ReadBuffer & rb, const char * end)
{
    assertReadBufferRangeForAppend(rb, end);
    if (rb.isPadded())
        s.insertSmallAllowReadWriteOverflow15(rb.position(), end);
    else
        s.insert(rb.position(), end);
}

template <>
inline void appendToStringOrVector(PODArray<char> & s, ReadBuffer & rb, const char * end)
{
    assertReadBufferRangeForAppend(rb, end);
    s.insert(rb.position(), end);
}

template <char... chars, typename Vector>
void readStringUntilCharsInto(Vector & s, ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<chars...>(buf.position(), buf.buffer().end());

        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (buf.hasPendingData())
            return;
    }
}

template <char... chars>
void skipStringUntilChars(ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<chars...>(buf.position(), buf.buffer().end());

        buf.position() = next_pos;

        if (buf.hasPendingData())
            return;
    }
}

template <typename Vector>
void readStringInto(Vector & s, ReadBuffer & buf)
{
    readStringUntilCharsInto<'\t', '\n'>(s, buf);
}

template <typename Vector>
void readStringUntilWhitespaceInto(Vector & s, ReadBuffer & buf)
{
    readStringUntilCharsInto<' '>(s, buf);
}

template <typename Vector>
void readStringUntilNewlineInto(Vector & s, ReadBuffer & buf)
{
    readStringUntilCharsInto<'\n'>(s, buf);
}

template <typename Vector>
void readStringUntilWhitespaceDelimiterInto(Vector & s, ReadBuffer & buf)
{
    readStringUntilCharsInto<' ', '\t', '\n', '\f', '\v', '\r'>(s, buf);
}

template void readStringUntilNewlineInto<PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template void readStringUntilNewlineInto<String>(String & s, ReadBuffer & buf);

template <typename Vector>
void readNullTerminated(Vector & s, ReadBuffer & buf)
{
    readStringUntilCharsInto<'\0'>(s, buf);
    buf.ignore();
}

void readStringUntilWhitespace(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringUntilWhitespaceInto(s, buf);
}

void readStringUntilWhitespaceDelimiter(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringUntilWhitespaceDelimiterInto(s, buf);
}

void skipStringUntilWhitespace(ReadBuffer & buf)
{
    skipStringUntilChars<' '>(buf);
}

void readStringUntilAmpersand(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringUntilCharsInto<'&'>(s, buf);
}

void readStringUntilEquals(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringUntilCharsInto<'='>(s, buf);
}

void readStringUntilColon(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringUntilCharsInto<':'>(s, buf);
}

template void readNullTerminated<PODArray<char>>(PODArray<char> & s, ReadBuffer & buf);
template void readNullTerminated<String>(String & s, ReadBuffer & buf);

void readString(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringInto(s, buf);
}

void readString(String & s, ReadBuffer & buf, size_t n)
{
    s.resize(n);
    if (n)
        s.resize(buf.read(s.data(), n));
}

template void readStringInto<PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template void readStringInto<String>(String & s, ReadBuffer & buf);
template void readStringInto<NullOutput>(NullOutput & s, ReadBuffer & buf);

template <typename Vector>
void readStringUntilEOFInto(Vector & s, ReadBuffer & buf)
{
    while (!buf.eof())
    {
        appendToStringOrVector(s, buf, buf.buffer().end());
        buf.position() = buf.buffer().end();
    }
}


void readStringUntilEOF(String & s, ReadBuffer & buf)
{
    s.clear();
    readStringUntilEOFInto(s, buf);
}

template <typename Vector>
void readEscapedStringUntilEOLInto(Vector & s, ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\n', '\\'>(buf.position(), buf.buffer().end());

        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\n')
            return;

        if (*buf.position() == '\\')
            parseComplexEscapeSequence(s, buf);
    }
}


void readEscapedStringUntilEOL(String & s, ReadBuffer & buf)
{
    s.clear();
    readEscapedStringUntilEOLInto(s, buf);
}

template void readStringUntilEOFInto<PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);


/** Parse the escape sequence, which can be simple (one character after backslash) or more complex (multiple characters).
  * It is assumed that the cursor is located on the `\` symbol
  */
template <typename Vector, typename ReturnType = void>
static ALWAYS_INLINE ReturnType parseComplexEscapeSequence(Vector & s, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    auto error = [](const char * message [[maybe_unused]], int code [[maybe_unused]])
    {
        if constexpr (throw_exception)
            throw Exception::createDeprecated(message, code);
        return ReturnType(false);
    };

    ++buf.position();

    if (buf.eof())
    {
        return error("Cannot parse escape sequence", ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);
    }

    char char_after_backslash = *buf.position();

    if (char_after_backslash == 'x')
    {
        ++buf.position();
        /// escape sequence of the form \xAA
        char hex_code[2];

        auto bytes_read = buf.read(hex_code, sizeof(hex_code));

        if (bytes_read != sizeof(hex_code))
        {
            return error("Cannot parse escape sequence", ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);
        }
        s.push_back(unhex2(hex_code));
    }
    else if (char_after_backslash == 'N')
    {
        /// Support for NULLs: \N sequence must be parsed as empty string.
        ++buf.position();
    }
    else
    {
        /// The usual escape sequence of a single character.
        char decoded_char = parseEscapeSequence(char_after_backslash);

        /// For convenience using LIKE and regular expressions,
        /// we leave backslash when user write something like 'Hello 100\%':
        /// it is parsed like Hello 100\% instead of Hello 100%
        if (decoded_char != '\\'
            && decoded_char != '\''
            && decoded_char != '"'
            && decoded_char != '`'  /// MySQL style identifiers
            && decoded_char != '/'  /// JavaScript in HTML
            && decoded_char != '='  /// TSKV format invented somewhere
            && !isControlASCII(decoded_char))
        {
            s.push_back('\\');
        }

        s.push_back(decoded_char);
        ++buf.position();
    }

    return ReturnType(true);
}

bool parseComplexEscapeSequence(String & s, ReadBuffer & buf)
{
    return parseComplexEscapeSequence<String, bool>(s, buf);
}

/// Whether all four characters are hexadecimal digits. `unhex` maps any other character to `0xff`,
/// so this costs four table lookups and a single comparison, without a branch per character.
static inline bool isHex4(const char * data)
{
    return ((unhex(data[0]) | unhex(data[1]) | unhex(data[2]) | unhex(data[3])) & 0xF0) == 0;
}

template <typename Vector, typename ReturnType>
static ReturnType parseJSONEscapeSequence(Vector & s, ReadBuffer & buf, bool keep_bad_sequences)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    auto error = [](const char * message [[maybe_unused]], int code [[maybe_unused]])
    {
        if constexpr (throw_exception)
            throw Exception::createDeprecated(message, code);
        return ReturnType(false);
    };

    ++buf.position();

    if (buf.eof())
    {
        if (keep_bad_sequences)
            return ReturnType(true);
        return error("Cannot parse escape sequence: unexpected eof", ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);
    }

    chassert(buf.hasPendingData());

    switch (*buf.position())
    {
        case '"':
            s.push_back('"');
            break;
        case '\\':
            s.push_back('\\');
            break;
        case '/':
            s.push_back('/');
            break;
        case 'b':
            s.push_back('\b');
            break;
        case 'f':
            s.push_back('\f');
            break;
        case 'n':
            s.push_back('\n');
            break;
        case 'r':
            s.push_back('\r');
            break;
        case 't':
            s.push_back('\t');
            break;
        case 'u':
        {
            ++buf.position();

            char hex_code[4];
            if (keep_bad_sequences)
            {
                for (size_t i = 0; i != 4; ++i)
                {
                    if (buf.eof() || unhex(*buf.position()) > 0xF)
                    {
                        /// Save initial data without parsing of escape sequence.
                        s.push_back('\\');
                        s.push_back('u');
                        for (size_t j = 0; j != i; ++j)
                            s.push_back(hex_code[j]);
                        return ReturnType(true);
                    }

                    hex_code[i] = *buf.position();
                    ++buf.position();
                }
            }
            else
            {
                if (4 != buf.read(hex_code, 4) || !isHex4(hex_code))
                    return error(
                        "Cannot parse escape sequence: less than four hexadecimal digits after \\u. In JSON input formats you can "
                        "disable setting input_format_json_throw_on_bad_escape_sequence to save bad escape sequences as is",
                        ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);
            }

            /// \u0000 - special case
            if (0 == memcmp(hex_code, "0000", 4))
            {
                s.push_back(static_cast<char8_t>(0));
                return ReturnType(true);
            }

            UInt16 code_point = unhex4(hex_code);

            if (code_point <= 0x7F)
            {
                s.push_back(static_cast<char8_t>(code_point));
            }
            else if (code_point <= 0x07FF)
            {
                s.push_back(static_cast<char8_t>(((code_point >> 6) & 0x1F) | 0xC0));
                s.push_back(static_cast<char8_t>((code_point & 0x3F) | 0x80));
            }
            else
            {
                auto restore_first_unicode = [&]()
                {
                    s.push_back('\\');
                    s.push_back('u');
                    for (char & c : hex_code)
                        s.push_back(c);
                };

                /// Surrogate pair.
                if (code_point >= 0xD800 && code_point <= 0xDBFF)
                {
                    if (keep_bad_sequences)
                    {
                        if (buf.eof() || *buf.position() != '\\')
                        {
                            restore_first_unicode();
                            return ReturnType(true);
                        }

                        ++buf.position();
                        if (buf.eof() || *buf.position() != 'u')
                        {
                            restore_first_unicode();
                            s.push_back('\\');
                            return ReturnType(true);
                        }

                        ++buf.position();
                    }
                    else
                    {
                        if (!checkString("\\u", buf))
                            return error(
                                "Cannot parse escape sequence: missing second part of surrogate pair. In JSON input formats you can "
                                "disable setting input_format_json_throw_on_bad_escape_sequence to save bad escape sequences as is",
                                ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);
                    }

                    char second_hex_code[4];
                    if (keep_bad_sequences)
                    {
                        for (size_t i = 0; i != 4; ++i)
                        {
                            if (buf.eof() || unhex(*buf.position()) > 0xF)
                            {
                                /// Save initial data without parsing of escape sequence.
                                restore_first_unicode();
                                s.push_back('\\');
                                s.push_back('u');
                                for (size_t j = 0; j != i; ++j)
                                    s.push_back(second_hex_code[j]);
                                return ReturnType(true);
                            }

                            second_hex_code[i] = *buf.position();
                            ++buf.position();
                        }
                    }
                    else
                    {
                        if (4 != buf.read(second_hex_code, 4) || !isHex4(second_hex_code))
                            return error(
                                "Cannot parse escape sequence: less than four hexadecimal digits after \\u of second part of surrogate "
                                "pair. In JSON input formats you can disable setting input_format_json_throw_on_bad_escape_sequence to "
                                "save bad escape sequences as is",
                                ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);
                    }

                    UInt16 second_code_point = unhex4(second_hex_code);

                    if (second_code_point >= 0xDC00 && second_code_point <= 0xDFFF)
                    {
                        UInt32 full_code_point = 0x10000 + (code_point - 0xD800) * 1024 + (second_code_point - 0xDC00);

                        s.push_back(static_cast<char8_t>(((full_code_point >> 18) & 0x07) | 0xF0));
                        s.push_back(static_cast<char8_t>(((full_code_point >> 12) & 0x3F) | 0x80));
                        s.push_back(static_cast<char8_t>(((full_code_point >> 6) & 0x3F) | 0x80));
                        s.push_back(static_cast<char8_t>((full_code_point & 0x3F) | 0x80));
                    }
                    else
                    {
                        if (!keep_bad_sequences)
                            return error(
                                "Incorrect surrogate pair of unicode escape sequences in JSON. In JSON input formats you can disable "
                                "setting input_format_json_throw_on_bad_escape_sequence to save bad escape sequences as is",
                                ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);

                        /// Save initial data without parsing of escape sequence.
                        restore_first_unicode();
                        s.push_back('\\');
                        s.push_back('u');
                        for (char & c : second_hex_code)
                            s.push_back(c);
                        return ReturnType(true);
                    }
                }
                else if (code_point >= 0xDC00 && code_point <= 0xDFFF)
                {
                    if (!keep_bad_sequences)
                        return error(
                            "Cannot parse escape sequence: missing first part of surrogate pair. In JSON input formats you can "
                            "disable setting input_format_json_throw_on_bad_escape_sequence to save bad escape sequences as is",
                            ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE);

                    /// Save initial data without parsing of escape sequence.
                    restore_first_unicode();
                }
                else
                {
                    s.push_back(static_cast<char8_t>(((code_point >> 12) & 0x0F) | 0xE0));
                    s.push_back(static_cast<char8_t>(((code_point >> 6) & 0x3F) | 0x80));
                    s.push_back(static_cast<char8_t>((code_point & 0x3F) | 0x80));
                }
            }

            return ReturnType(true);
        }
        default:
            s.push_back(*buf.position());
            break;
    }

    ++buf.position();
    return ReturnType(true);
}


template <typename Vector, bool parse_complex_escape_sequence, bool support_crlf>
NO_INLINE static void readEscapedStringIntoImplSlow(Vector & s, ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = nullptr;
        if constexpr (support_crlf)
        {
            next_pos = find_first_symbols<'\t', '\n', '\\','\r'>(buf.position(), buf.buffer().end());
        }
        else
        {
            next_pos = find_first_symbols<'\t', '\n', '\\'>(buf.position(), buf.buffer().end());
        }
        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\t' || *buf.position() == '\n')
            return;

        if (*buf.position() == '\\')
        {
            if constexpr (parse_complex_escape_sequence)
            {
                parseComplexEscapeSequence(s, buf);
            }
            else
            {
                s.push_back(*buf.position());
                ++buf.position();
                if (!buf.eof())
                {
                    s.push_back(*buf.position());
                    ++buf.position();
                }
            }
        }
        else if constexpr (support_crlf)
        {
            if (*buf.position() == '\r')
            {
                ++buf.position();
                if (!buf.eof() && *buf.position() != '\n')
                {
                    s.push_back('\r');
                    continue;
                }
                return;
            }
        }
    }
}

/// Most fields are short: find their end without calling `find_first_symbols`. The rest is a tail call, so this
/// function needs no stack frame - with pointer authentication, no return address to sign for every field.
template <typename Vector, bool parse_complex_escape_sequence, bool support_crlf>
void readEscapedStringIntoImpl(Vector & s, ReadBuffer & buf)
{
    if (buf.hasPendingData())
    {
        char * end = buf.position() + std::min<size_t>(buf.available(), 16);
        for (char * pos = buf.position(); pos < end; ++pos)
        {
            if (*pos == '\t' || *pos == '\n')
            {
                appendToStringOrVector(s, buf, pos);
                buf.position() = pos;
                return;
            }
            if (*pos == '\\' || (support_crlf && *pos == '\r'))
                break;
        }
    }

    readEscapedStringIntoImplSlow<Vector, parse_complex_escape_sequence, support_crlf>(s, buf);
}

template <typename Vector, bool support_crlf>
void readEscapedStringInto(Vector & s, ReadBuffer & buf)
{
    readEscapedStringIntoImpl<Vector, true, support_crlf>(s, buf);
}


void readEscapedString(String & s, ReadBuffer & buf)
{
    s.clear();
    readEscapedStringInto<String,false>(s, buf);
}

void readEscapedStringCRLF(String & s, ReadBuffer & buf)
{
    s.clear();
    readEscapedStringInto<String,true>(s, buf);
}

template void readEscapedStringInto<PaddedPODArray<UInt8>,false>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template void readEscapedStringInto<NullOutput,false>(NullOutput & s, ReadBuffer & buf);
template void readEscapedStringInto<PaddedPODArray<UInt8>,true>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template void readEscapedStringInto<NullOutput,true>(NullOutput & s, ReadBuffer & buf);

/** If enable_sql_style_quoting == true,
  *  strings like 'abc''def' will be parsed as abc'def.
  * Please note, that even with SQL style quoting enabled,
  *  backslash escape sequences are also parsed,
  *  that could be slightly confusing.
  */
template <char quote, bool enable_sql_style_quoting, typename Vector, typename ReturnType = void>
static ReturnType readAnyQuotedStringInto(Vector & s, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    if (buf.eof() || *buf.position() != quote)
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_QUOTED_STRING,
                "Cannot parse quoted string: expected opening quote '{}', got '{}'",
                std::string{quote}, buf.eof() ? "EOF" : std::string{*buf.position()});
        else
            return ReturnType(false);
    }

    ++buf.position();

    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\\', quote>(buf.position(), buf.buffer().end());

        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == quote)
        {
            ++buf.position();

            if (enable_sql_style_quoting && !buf.eof() && *buf.position() == quote)
            {
                s.push_back(quote);
                ++buf.position();
                continue;
            }

            return ReturnType(true);
        }

        if (*buf.position() == '\\')
        {
            if constexpr (throw_exception)
                parseComplexEscapeSequence<Vector, ReturnType>(s, buf);
            else
            {
                if (!parseComplexEscapeSequence<Vector, ReturnType>(s, buf))
                    return ReturnType(false);
            }
        }
    }

    if constexpr (throw_exception)
        throw Exception(ErrorCodes::CANNOT_PARSE_QUOTED_STRING, "Cannot parse quoted string: expected closing quote");
    else
        return ReturnType(false);
}

template <bool enable_sql_style_quoting, typename Vector>
void readQuotedStringInto(Vector & s, ReadBuffer & buf)
{
    readAnyQuotedStringInto<'\'', enable_sql_style_quoting>(s, buf);
}

template <bool enable_sql_style_quoting, typename Vector>
bool tryReadQuotedStringInto(Vector & s, ReadBuffer & buf)
{
    return readAnyQuotedStringInto<'\'', enable_sql_style_quoting, Vector, bool>(s, buf);
}

template bool tryReadQuotedStringInto<true, String>(String & s, ReadBuffer & buf);
template bool tryReadQuotedStringInto<false, String>(String & s, ReadBuffer & buf);
template bool tryReadQuotedStringInto<true, PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template bool tryReadQuotedStringInto<false, PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);

template <bool enable_sql_style_quoting, typename Vector>
void readDoubleQuotedStringInto(Vector & s, ReadBuffer & buf)
{
    readAnyQuotedStringInto<'"', enable_sql_style_quoting>(s, buf);
}

template <bool enable_sql_style_quoting, typename Vector>
bool tryReadDoubleQuotedStringInto(Vector & s, ReadBuffer & buf)
{
    return readAnyQuotedStringInto<'"', enable_sql_style_quoting, Vector, bool>(s, buf);
}

template bool tryReadDoubleQuotedStringInto<true, String>(String & s, ReadBuffer & buf);
template bool tryReadDoubleQuotedStringInto<false, String>(String & s, ReadBuffer & buf);


template <bool enable_sql_style_quoting, typename Vector>
void readBackQuotedStringInto(Vector & s, ReadBuffer & buf)
{
    readAnyQuotedStringInto<'`', enable_sql_style_quoting>(s, buf);
}


void readQuotedString(String & s, ReadBuffer & buf)
{
    s.clear();
    readQuotedStringInto<false>(s, buf);
}

void readQuotedStringWithSQLStyle(String & s, ReadBuffer & buf)
{
    s.clear();
    readQuotedStringInto<true>(s, buf);
}

bool tryReadQuotedString(String & s, ReadBuffer & buf)
{
    s.clear();
    return tryReadQuotedStringInto<false>(s, buf);
}

bool tryReadQuotedStringWithSQLStyle(String & s, ReadBuffer & buf)
{
    s.clear();
    return tryReadQuotedStringInto<true>(s, buf);
}


template void readQuotedStringInto<true>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template void readQuotedStringInto<true>(String & s, ReadBuffer & buf);
template void readQuotedStringInto<false>(String & s, ReadBuffer & buf);
template void readDoubleQuotedStringInto<false>(NullOutput & s, ReadBuffer & buf);
template void readDoubleQuotedStringInto<false>(String & s, ReadBuffer & buf);
template void readBackQuotedStringInto<false>(String & s, ReadBuffer & buf);

void readDoubleQuotedString(String & s, ReadBuffer & buf)
{
    s.clear();
    readDoubleQuotedStringInto<false>(s, buf);
}

void readDoubleQuotedStringWithSQLStyle(String & s, ReadBuffer & buf)
{
    s.clear();
    readDoubleQuotedStringInto<true>(s, buf);
}

bool tryReadDoubleQuotedString(String & s, ReadBuffer & buf)
{
    s.clear();
    return tryReadDoubleQuotedStringInto<false>(s, buf);
}

bool tryReadDoubleQuotedStringWithSQLStyle(String & s, ReadBuffer & buf)
{
    s.clear();
    return tryReadDoubleQuotedStringInto<true>(s, buf);
}

void readBackQuotedString(String & s, ReadBuffer & buf)
{
    s.clear();
    readBackQuotedStringInto<false>(s, buf);
}

bool tryReadBackQuotedString(String & s, ReadBuffer & buf)
{
    s.clear();
    return readAnyQuotedStringInto<'`', false, String, bool>(s, buf);
}

void readBackQuotedStringWithSQLStyle(String & s, ReadBuffer & buf)
{
    s.clear();
    readBackQuotedStringInto<true>(s, buf);
}

template<typename T>
concept WithResize = requires (T value)
{
    { value.resize(1) };
    { value.size() } -> std::integral<>;
};

template <typename Vector, bool include_quotes, bool allow_throw>
void readCSVStringInto(Vector & s, ReadBuffer & buf, const FormatSettings::CSV & settings)
{
    /// Empty string
    if (buf.eof())
        return;

    const char delimiter = settings.delimiter;
    const char maybe_quote = *buf.position();
    const String & custom_delimiter = settings.custom_delimiter;

    /// Emptiness and not even in quotation marks.
    if (custom_delimiter.empty() && maybe_quote == delimiter)
        return;

    if ((settings.allow_single_quotes && maybe_quote == '\'') || (settings.allow_double_quotes && maybe_quote == '"'))
    {
        if constexpr (include_quotes)
            s.push_back(maybe_quote);

        ++buf.position();

        /// The quoted case. We are looking for the next quotation mark.
        while (!buf.eof())
        {
            char * next_pos = reinterpret_cast<char *>(memchr(buf.position(), maybe_quote, buf.buffer().end() - buf.position()));

            if (nullptr == next_pos)
                next_pos = buf.buffer().end();

            appendToStringOrVector(s, buf, next_pos);
            buf.position() = next_pos;

            if (!buf.hasPendingData())
                continue;

            if constexpr (include_quotes)
                s.push_back(maybe_quote);

            /// Now there is a quotation mark under the cursor. Is there any following?
            ++buf.position();

            if (buf.eof())
                return;

            if (*buf.position() == maybe_quote)
            {
                s.push_back(maybe_quote);
                ++buf.position();
                continue;
            }

            return;
        }
    }
    else
    {
        /// If custom_delimiter is specified, we should read until first occurrences of
        /// custom_delimiter in buffer.
        if (!custom_delimiter.empty())
        {
            PeekableReadBuffer * peekable_buf = dynamic_cast<PeekableReadBuffer *>(&buf);
            if (!peekable_buf)
            {
                if constexpr (allow_throw)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Reading CSV string with custom delimiter is allowed only when using PeekableReadBuffer");
                return;
            }

            while (true)
            {
                if (peekable_buf->eof())
                {
                    if constexpr (allow_throw)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while reading CSV string, expected custom delimiter \"{}\"", custom_delimiter);
                    return;
                }

                char * next_pos = reinterpret_cast<char *>(memchr(peekable_buf->position(), custom_delimiter[0], peekable_buf->available()));
                if (!next_pos)
                    next_pos = peekable_buf->buffer().end();

                appendToStringOrVector(s, *peekable_buf, next_pos);
                peekable_buf->position() = next_pos;

                if (!buf.hasPendingData())
                    continue;

                {
                    PeekableReadBufferCheckpoint checkpoint{*peekable_buf, true};
                    if (checkString(custom_delimiter, *peekable_buf))
                        return;
                }

                s.push_back(*peekable_buf->position());
                ++peekable_buf->position();
            }

            return;
        }

        /// The vector can already have other values, as the characters of a `ColumnString` do:
        /// the trailing whitespace is trimmed only from what is appended here.
        [[maybe_unused]] size_t size_before = 0;
        if constexpr (WithResize<Vector>)
            size_before = s.size();

        /// Unquoted case. Look for delimiter or \r (followed by '\n') or \n.
        while (!buf.eof())
        {
            char * next_pos = buf.position();

            [&]()
            {
#ifdef __SSE2__
                auto rc = _mm_set1_epi8('\r');
                auto nc = _mm_set1_epi8('\n');
                auto dc = _mm_set1_epi8(delimiter);
                for (; next_pos + 15 < buf.buffer().end(); next_pos += 16)
                {
                    __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i *>(next_pos));
                    auto eq = _mm_or_si128(_mm_or_si128(_mm_cmpeq_epi8(bytes, rc), _mm_cmpeq_epi8(bytes, nc)), _mm_cmpeq_epi8(bytes, dc));
                    uint16_t bit_mask = static_cast<uint16_t>(_mm_movemask_epi8(eq));
                    if (bit_mask)
                    {
                        next_pos += std::countr_zero(bit_mask);
                        return;
                    }
                }
#elif CH_SIMD_ARM
                const UInt8x16 rc = UInt8x16{} + static_cast<uint8_t>('\r');
                const UInt8x16 nc = UInt8x16{} + static_cast<uint8_t>('\n');
                const UInt8x16 dc = UInt8x16{} + static_cast<uint8_t>(delimiter);
                for (; next_pos + 15 < buf.buffer().end(); next_pos += 16)
                {
                    UInt8x16 bytes = simdLoad16(next_pos);
                    UInt8x16 eq = simdEqual(bytes, rc) | simdEqual(bytes, nc) | simdEqual(bytes, dc);
                    uint64_t bit_mask = getNibbleMask(eq);
                    if (bit_mask)
                    {
                        next_pos += std::countr_zero(bit_mask) >> 2;
                        return;
                    }
                }
#endif
                while (next_pos < buf.buffer().end()
                    && *next_pos != delimiter && *next_pos != '\r' && *next_pos != '\n')
                    ++next_pos;
            }();

            appendToStringOrVector(s, buf, next_pos);
            buf.position() = next_pos;

            if (!buf.hasPendingData())
                continue;

            /// Check for single '\r' not followed by '\n'
            /// We should not stop in this case.
            if (*buf.position() == '\r' && !settings.allow_cr_end_of_line)
            {
                ++buf.position();
                if (!buf.eof() && *buf.position() != '\n')
                {
                    s.push_back('\r');
                    continue;
                }
            }

            if constexpr (WithResize<Vector>)
            {
                if (settings.trim_whitespaces) [[likely]]
                {
                    /** CSV format can contain insignificant spaces and tabs.
                    * Usually the task of skipping them is for the calling code.
                    * But in this case, it will be difficult to do this, so remove the trailing whitespace by ourself.
                    */
                    size_t size = s.size();
                    while (size > size_before && (s[size - 1] == ' ' || s[size - 1] == '\t'))
                        --size;

                    s.resize(size);
                }
            }
            return;
        }
    }
}

void readCSVString(String & s, ReadBuffer & buf, const FormatSettings::CSV & settings)
{
    s.clear();
    readCSVStringInto(s, buf, settings);
}

void readCSVField(String & s, ReadBuffer & buf, const FormatSettings::CSV & settings)
{
    s.clear();
    readCSVStringInto<String, true>(s, buf, settings);
}

static void readCSVWithTwoPossibleDelimitersImpl(String & s, PeekableReadBuffer & buf, const String & first_delimiter, const String & second_delimiter)
{
    /// Check that delimiters are not empty.
    if (first_delimiter.empty() || second_delimiter.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot read CSV field with two possible delimiters, one "
                        "of delimiters '{}' and '{}' is empty", first_delimiter, second_delimiter);

    /// Read all data until first_delimiter or second_delimiter
    while (true)
    {
        if (buf.eof())
            throw Exception(ErrorCodes::INCORRECT_DATA, R"(Unexpected EOF while reading CSV string, expected on "
                            "of delimiters "{}" or "{}")", first_delimiter, second_delimiter);

        char * next_pos = buf.position();
        while (next_pos != buf.buffer().end() && *next_pos != first_delimiter[0] && *next_pos != second_delimiter[0])
            ++next_pos;

        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;
        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == first_delimiter[0])
        {
            PeekableReadBufferCheckpoint checkpoint(buf, true);
            if (checkString(first_delimiter, buf))
                return;
        }

        if (*buf.position() == second_delimiter[0])
        {
            PeekableReadBufferCheckpoint checkpoint(buf, true);
            if (checkString(second_delimiter, buf))
                return;
        }

        s.push_back(*buf.position());
        ++buf.position();
    }
}

String readCSVStringWithTwoPossibleDelimiters(PeekableReadBuffer & buf, const FormatSettings::CSV & settings, const String & first_delimiter, const String & second_delimiter)
{
    String res;

    /// If value is quoted, use regular CSV reading since we need to read only data inside quotes.
    if (!buf.eof() && ((settings.allow_single_quotes && *buf.position() == '\'') || (settings.allow_double_quotes && *buf.position() == '"')))
        readCSVStringInto(res, buf, settings);
    else
        readCSVWithTwoPossibleDelimitersImpl(res, buf, first_delimiter, second_delimiter);

    return res;
}

String readCSVFieldWithTwoPossibleDelimiters(PeekableReadBuffer & buf, const FormatSettings::CSV & settings, const String & first_delimiter, const String & second_delimiter)
{
    String res;

    /// If value is quoted, use regular CSV reading since we need to read only data inside quotes.
    if (!buf.eof() && ((settings.allow_single_quotes && *buf.position() == '\'') || (settings.allow_double_quotes && *buf.position() == '"')))
         readCSVField(res, buf, settings);
    else
        readCSVWithTwoPossibleDelimitersImpl(res, buf, first_delimiter, second_delimiter);

    return res;
}

template void readCSVStringInto<PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf, const FormatSettings::CSV & settings);
template void readCSVStringInto<NullOutput>(NullOutput & s, ReadBuffer & buf, const FormatSettings::CSV & settings);
template void readCSVStringInto<String, false, false>(String & s, ReadBuffer & buf, const FormatSettings::CSV & settings);
template void readCSVStringInto<String, true, false>(String & s, ReadBuffer & buf, const FormatSettings::CSV & settings);
template void readCSVStringInto<PaddedPODArray<UInt8>, false, false>(PaddedPODArray<UInt8> & s, ReadBuffer & buf, const FormatSettings::CSV & settings);


template <typename Vector, typename ReturnType>
ReturnType readJSONStringInto(Vector & s, ReadBuffer & buf, const FormatSettings::JSON & settings)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    auto error = [](FormatStringHelper<> message [[maybe_unused]], int code [[maybe_unused]])
    {
        if constexpr (throw_exception)
            throw Exception(code, std::move(message));
        return ReturnType(false);
    };

    if (buf.eof() || *buf.position() != '"')
        return error("Cannot parse JSON string: expected opening quote", ErrorCodes::CANNOT_PARSE_QUOTED_STRING);
    ++buf.position();

    /// `s` is an append target already holding previous values (for a column, all previous rows of the block),
    /// so the size of the current value is the growth of `s`.
    const size_t initial_size = s.size();

    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\\', '"'>(buf.position(), buf.buffer().end());

        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (s.size() - initial_size > DEFAULT_MAX_STRING_SIZE)
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "JSON string is too large, maximum size is {} bytes", DEFAULT_MAX_STRING_SIZE);
            return ReturnType(false);
        }

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '"')
        {
            ++buf.position();
            return ReturnType(true);
        }

        if (*buf.position() == '\\')
            parseJSONEscapeSequence<Vector, ReturnType>(s, buf, !settings.throw_on_bad_escape_sequence);
    }

    return error("Cannot parse JSON string: expected closing quote", ErrorCodes::CANNOT_PARSE_QUOTED_STRING);
}

void readJSONString(String & s, ReadBuffer & buf, const FormatSettings::JSON & settings)
{
    s.clear();
    readJSONStringInto(s, buf, settings);
}

template void readJSONStringInto<PaddedPODArray<UInt8>, void>(PaddedPODArray<UInt8> & s, ReadBuffer & buf, const FormatSettings::JSON & settings);
template bool readJSONStringInto<PaddedPODArray<UInt8>, bool>(PaddedPODArray<UInt8> & s, ReadBuffer & buf, const FormatSettings::JSON & settings);
template void readJSONStringInto<NullOutput>(NullOutput & s, ReadBuffer & buf, const FormatSettings::JSON & settings);
template void readJSONStringInto<String>(String & s, ReadBuffer & buf, const FormatSettings::JSON & settings);
template bool readJSONStringInto<String, bool>(String & s, ReadBuffer & buf, const FormatSettings::JSON & settings);

template <typename Vector, typename ReturnType, char opening_bracket, char closing_bracket>
ReturnType readJSONObjectOrArrayPossiblyInvalid(Vector & s, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    auto error = [](FormatStringHelper<> message [[maybe_unused]], int code [[maybe_unused]])
    {
        if constexpr (throw_exception)
            throw Exception(code, std::move(message));
        return ReturnType(false);
    };

    if (buf.eof() || *buf.position() != opening_bracket)
        return error("JSON object/array should start with corresponding opening bracket", ErrorCodes::INCORRECT_DATA);

    /// See the comment about `initial_size` in readJSONStringInto.
    const size_t initial_size = s.size();

    s.push_back(*buf.position());
    ++buf.position();

    Int64 balance = 1;
    bool quotes = false;

    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\\', opening_bracket, closing_bracket, '"'>(buf.position(), buf.buffer().end());
        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (s.size() - initial_size > DEFAULT_MAX_STRING_SIZE)
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "JSON string is too large, maximum size is {} bytes", DEFAULT_MAX_STRING_SIZE);
            return ReturnType(false);
        }

        if (!buf.hasPendingData())
            continue;

        s.push_back(*buf.position());

        if (*buf.position() == '\\')
        {
            ++buf.position();
            if (!buf.eof())
            {
                s.push_back(*buf.position());
                ++buf.position();
            }

            continue;
        }

        if (*buf.position() == '"')
            quotes = !quotes;
        else if (!quotes) // can be only opening_bracket or closing_bracket
            balance += *buf.position() == opening_bracket ? 1 : -1;

        ++buf.position();

        if (balance == 0)
            return ReturnType(true);

        if (balance < 0)
            break;
    }

    return error("JSON object/array should have equal number of opening and closing brackets", ErrorCodes::INCORRECT_DATA);
}

template <typename Vector, typename ReturnType>
ReturnType readJSONObjectPossiblyInvalid(Vector & s, ReadBuffer & buf)
{
    return readJSONObjectOrArrayPossiblyInvalid<Vector, ReturnType, '{', '}'>(s, buf);
}

template void readJSONObjectPossiblyInvalid<String>(String & s, ReadBuffer & buf);
template bool readJSONObjectPossiblyInvalid<String, bool>(String & s, ReadBuffer & buf);
template void readJSONObjectPossiblyInvalid<PaddedPODArray<UInt8>>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template bool readJSONObjectPossiblyInvalid<PaddedPODArray<UInt8>, bool>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);

template <typename Vector, typename ReturnType>
ReturnType readJSONArrayInto(Vector & s, ReadBuffer & buf)
{
    return readJSONObjectOrArrayPossiblyInvalid<Vector, ReturnType, '[', ']'>(s, buf);
}

template void readJSONArrayInto<PaddedPODArray<UInt8>, void>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template bool readJSONArrayInto<PaddedPODArray<UInt8>, bool>(PaddedPODArray<UInt8> & s, ReadBuffer & buf);
template void readJSONArrayInto<String>(String & s, ReadBuffer & buf);

std::string_view readJSONObjectAsViewPossiblyInvalid(ReadBuffer & buf, String & object_buffer, size_t max_size)
{
    if (buf.eof() || *buf.position() != '{')
        throw Exception(ErrorCodes::INCORRECT_DATA, "JSON object should start with '{{'");

    char * start = buf.position();
    bool use_object_buffer = false;
    object_buffer.clear();

    ++buf.position();
    Int64 balance = 1;
    bool quotes = false;

    while (true)
    {
        if (!buf.hasPendingData() && !use_object_buffer)
        {
            use_object_buffer = true;
            object_buffer.append(start, buf.position() - start);
        }

        if (buf.eof())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while reading JSON object");

        char * next_pos = find_first_symbols<'\\', '{', '}', '"'>(buf.position(), buf.buffer().end());
        if (use_object_buffer)
            object_buffer.append(buf.position(), next_pos - buf.position());
        buf.position() = next_pos;

        if (max_size)
        {
            size_t current_size = use_object_buffer ? object_buffer.size() : static_cast<size_t>(buf.position() - start);
            if (current_size > max_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Size of JSON object at position {} is extremely large. "
                    "Expected not greater than {} bytes, but current is {} bytes per object. "
                    "Increase the value of setting 'input_format_json_max_object_size' "
                    "or check your data manually, most likely JSON is malformed",
                    buf.count(),
                    max_size,
                    current_size);
        }

        if (!buf.hasPendingData())
            continue;

        if (use_object_buffer)
            object_buffer.push_back(*buf.position());

        if (*buf.position() == '\\')
        {
            ++buf.position();
            if (!buf.hasPendingData() && !use_object_buffer)
            {
                use_object_buffer = true;
                object_buffer.append(start, buf.position() - start);
            }

            if (buf.eof())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF while reading JSON object");

            if (use_object_buffer)
                object_buffer.push_back(*buf.position());
            ++buf.position();

            continue;
        }

        if (*buf.position() == '"')
            quotes = !quotes;
        else if (!quotes) // can be only opening_bracket or closing_bracket
            balance += *buf.position() == '{' ? 1 : -1;

        ++buf.position();

        if (balance == 0)
        {
            if (use_object_buffer)
                return object_buffer;
            return {start, buf.position()};
        }

        if (balance < 0)
            break;
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "JSON object should have equal number of opening and closing brackets");
}

template <typename ReturnType>
ReturnType readDateTextFallback(LocalDate & date, ReadBuffer & buf, const char * allowed_delimiters)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    /// This one lambda reports every way the parse below can fail - a non-digit where a digit belongs, a
    /// delimiter that is not allowed, or the value ending early - so it must not claim a particular one.
    /// `toDate('yesterday')` used to be reported as "value is too short".
    auto error = []
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATE,
                "Cannot parse date: expected a date in the YYYY-MM-DD or YYYYMMDD format");
        return ReturnType(false);
    };

    auto append_digit = [&]<typename T>(T & x)
    {
        if (!buf.eof() && isNumericASCII(*buf.position()))
        {
            x = static_cast<T>(x * 10 + (*buf.position() - '0'));
            ++buf.position();
            return true;
        }
        return false;
    };

    UInt16 year = 0;
    UInt8 month = 0;
    UInt8 day = 0;

    if (!append_digit(year)
        || !append_digit(year) // NOLINT
        || !append_digit(year) // NOLINT
        || !append_digit(year)) // NOLINT
        return error();

    if (buf.eof())
        return error();

    if (isNumericASCII(*buf.position()))
    {
        /// YYYYMMDD
        if (!append_digit(month)
            || !append_digit(month) // NOLINT
            || !append_digit(day)
            || !append_digit(day)) // NOLINT
            return error();
    }
    else
    {
        if (!isSymbolIn(*buf.position(), allowed_delimiters))
            return error();

        ++buf.position();

        if (!append_digit(month))
            return error();
        append_digit(month);

        if (!buf.eof() && !isNumericASCII(*buf.position()))
        {
            if (!isSymbolIn(*buf.position(), allowed_delimiters))
                return error();
            ++buf.position();
        }
        else
            return error();

        if (!append_digit(day))
            return error();
        append_digit(day);
    }

    date = LocalDate(year, month, day);
    return ReturnType(true);
}

template void readDateTextFallback<void>(LocalDate &, ReadBuffer &, const char * allowed_delimiters);
template bool readDateTextFallback<bool>(LocalDate &, ReadBuffer &, const char * allowed_delimiters);


template <typename ReturnType, bool dt64_mode>
NO_SANITIZE_UNDEFINED
ReturnType readDateTimeTextFallback(
    time_t & datetime,
    ReadBuffer & buf,
    const DateLUTImpl & date_lut,
    const char * allowed_date_delimiters,
    const char * allowed_time_delimiters,
    bool saturate_on_overflow,
    DateTimeFractionPrefix * fraction_prefix)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    /// YYYY-MM-DD
    static constexpr auto date_broken_down_length = 10;
    /// hh:mm:ss
    static constexpr auto time_broken_down_length = 8;
    /// YYYY-MM-DD hh:mm:ss
    static constexpr auto date_time_broken_down_length = date_broken_down_length + 1 + time_broken_down_length;

    char s[date_time_broken_down_length];
    char * s_pos = s;

    /** Read characters that could represent a unix timestamp.
      * Then look at the next character. If it is a number, treat the whole as a unix timestamp
      * (a fractional part, if any, is handled by the caller in DateTime64 mode).
      * If exactly 4 digits were read and the next character is not a number, the value can be
      * a date or a date and time in YYYY-MM-DD or YYYY-MM-DD hh:mm:ss format; check the
      * broken-down layout character by character, because the value can be split between buffers.
      * For plain DateTime, only a unix timestamp of at least 5 digits is accepted; short values,
      * possibly with a fraction, are meaningful only for DateTime64.
      */

    int negative_multiplier = 1;
    bool has_sign = false;

    if (!buf.eof() && *buf.position() == '-')
    {
        if constexpr (dt64_mode)
        {
            negative_multiplier = -1;
            has_sign = true;
            ++buf.position();
        }
        else
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
            else
                return false;
        }
    }
    else if constexpr (dt64_mode)
    {
        /// Mirror the optimistic path, which accepts an optional leading '+' for DateTime64. A sign is
        /// only valid for a unix timestamp (integer or leading-dot fraction), never for a broken-down
        /// date, so a signed value must not enter the date-layout branch below.
        if (!buf.eof() && *buf.position() == '+')
        {
            ++buf.position();
            has_sign = true;
        }
    }

    /// A piece similar to unix timestamp, maybe scaled to subsecond precision.
    while (s_pos < s + date_time_broken_down_length && !buf.eof() && isNumericASCII(*buf.position()))
    {
        *s_pos = *buf.position();
        ++s_pos;
        ++buf.position();
    }

    /// 2015-01-01 01:02:03 or 2015-01-01
    /// if negative, it is a timestamp with no ambiguity
    if (!has_sign && s_pos == s + 4 && !buf.eof() && !isNumericASCII(*buf.position()))
    {
        /// The value can be a date, or a small unix timestamp with a fractional part (e.g. 1234.5)
        /// or with other characters after it (e.g. a field delimiter of a row-based format).
        const char date_delimiter = *buf.position();

        /// Probe for the YYYY-MM-DD layout only if the next character can plausibly delimit the parts
        /// of a date. Otherwise the value is a unix timestamp, and the next character belongs to the
        /// caller, so it must not be consumed (it can be a field delimiter of a row-based format).
        /// ':' is accepted as in the optimistic path, to keep reading consistent with schema inference.
        const bool may_be_date = date_delimiter == '-' || date_delimiter == '/' || date_delimiter == '.' || date_delimiter == ':'
            || (allowed_date_delimiters != nullptr && isSymbolIn(date_delimiter, allowed_date_delimiters));

        /// Check the date layout character by character. The characters consumed while probing can be
        /// returned to the buffer on a mismatch, unless the probe had to refill the buffer.
        char * probe_start = buf.position();
        bool can_rollback = true;

        size_t pos = 4;
        bool is_date = may_be_date;
        while (is_date && pos < date_broken_down_length)
        {
            if (!buf.hasPendingData())
                can_rollback = false;

            if (buf.eof())
            {
                is_date = false;
                break;
            }

            char c = *buf.position();

            bool matches_date_layout = false;
            if (pos == 4)
                matches_date_layout = true;
            else if (pos == 7)
                matches_date_layout = (c == date_delimiter);
            else
                matches_date_layout = isNumericASCII(c);

            if (!matches_date_layout)
            {
                is_date = false;
                break;
            }

            s[pos] = c;
            ++pos;
            ++buf.position();
        }

        if (!is_date)
        {
            if constexpr (!dt64_mode)
            {
                /// For plain DateTime, only a unix timestamp of at least 5 digits is accepted; a short
                /// bare number like '2018' stays invalid (it is neither a plausible timestamp nor a date).
                /// Short values are meaningful only for DateTime64, where a small decimal timestamp
                /// like 1234.5 is valid; this rule matches the optimistic path.
                if constexpr (throw_exception)
                {
                    /// When the number is followed by a plausible date delimiter but the date layout
                    /// does not match (e.g. '2021-1-01 00:00:00'), the probed characters can be given
                    /// back: parse the numeric prefix and let the caller report the trailing
                    /// characters, so that a cast produces the usual "syntax error at position"
                    /// message with the whole value in it. A number followed by a non-date character
                    /// (e.g. a field delimiter of a row-based format) stays rejected here, otherwise
                    /// a short bare number would be silently accepted as a unix timestamp.
                    if (may_be_date && can_rollback)
                    {
                        datetime = 0;
                        for (const char * digit_pos = s; digit_pos < s_pos; ++digit_pos)
                            datetime = datetime * 10 + *digit_pos - '0';

                        buf.position() = probe_start;
                        return ReturnType(true);
                    }

                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime {}", std::string_view(s, pos));
                }
                else
                    return false;
            }

            datetime = 0;
            for (const char * digit_pos = s; digit_pos < s_pos; ++digit_pos)
                datetime = datetime * 10 + *digit_pos - '0';

            if (can_rollback)
            {
                /// The value is a small unix timestamp; return the characters consumed while probing,
                /// and let the caller handle whatever follows the digits (a fractional part, a field
                /// delimiter, or an error), the same as the optimistic path does.
                buf.position() = probe_start;
                return ReturnType(true);
            }

            /// In DateTime64 mode, a string like 1234.5 is a valid timestamp with a fractional part.
            /// While checking for the date layout, the dot and up to two fractional digits could have
            /// been consumed from the buffer and cannot be returned because the buffer was refilled;
            /// pass them to the caller.
            if (dt64_mode && date_delimiter == '.' && pos <= 7 && fraction_prefix != nullptr)
            {
                fraction_prefix->has_fraction = true;
                for (size_t i = 5; i < pos; ++i)
                {
                    fraction_prefix->digits[fraction_prefix->count] = s[i];
                    ++fraction_prefix->count;
                }
                return ReturnType(true);
            }

            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime {}", std::string_view(s, pos));
            else
                return false;
        }

        if constexpr (!throw_exception)
        {
            if (!isSymbolIn(s[4], allowed_date_delimiters))
                return false;
        }

        UInt16 year = (s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0');
        UInt8 month = (s[5] - '0') * 10 + (s[6] - '0');
        UInt8 day = (s[8] - '0') * 10 + (s[9] - '0');

        UInt8 hour = 0;
        UInt8 minute = 0;
        UInt8 second = 0;

        if (!buf.eof() && (*buf.position() == ' ' || *buf.position() == 'T'))
        {
            ++buf.position();
            size_t size = buf.read(s, time_broken_down_length);

            if (size != time_broken_down_length)
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse time component of DateTime {}", std::string_view(s, size));
                else
                    return false;
            }

            if constexpr (!throw_exception)
            {
                if (!isNumericASCII(s[0]) || !isNumericASCII(s[1]) || !isNumericASCII(s[3]) || !isNumericASCII(s[4])
                    || !isNumericASCII(s[6]) || !isNumericASCII(s[7]))
                    return false;

                if (!isSymbolIn(s[2], allowed_time_delimiters) || !isSymbolIn(s[5], allowed_time_delimiters))
                    return false;
            }

            hour = (s[0] - '0') * 10 + (s[1] - '0');
            minute = (s[3] - '0') * 10 + (s[4] - '0');
            second = (s[6] - '0') * 10 + (s[7] - '0');
        }

        if (saturate_on_overflow)
        {
            /// Use saturating version - makeDateTime saturates out-of-range years
            if (unlikely(year == 0))
                datetime = 0;
            else
                datetime = makeDateTime(date_lut, year, month, day, hour, minute, second);
        }
        else
        {
            /// Use non-saturating version - report out-of-range values instead of clamping them
            auto datetime_maybe = tryToMakeDateTime(date_lut, year, month, day, hour, minute, second);
            if (!datetime_maybe)
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
                else
                    return false;
            }

            if constexpr (!dt64_mode)
            {
                if (*datetime_maybe < 0 || *datetime_maybe > static_cast<Int64>(UINT32_MAX))
                {
                    if constexpr (throw_exception)
                        throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", *datetime_maybe);
                    else
                        return false;
                }
            }

            datetime = *datetime_maybe;
        }
    }
    else
    {
        if (s_pos == s)
        {
            if (buf.eof())
            {
                /// There is nothing to read.
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
                else
                    return false;
            }

            /// In DateTime64 mode a value like ".5" or "-.5" is a valid timestamp: a fractional part
            /// with no integer digits (optionally signed). Leave the whole part at zero and let the caller
            /// read the fraction, so the non-throwing entrypoints (toDateTime64OrNull, schema inference)
            /// agree with the throwing ones.
            if (dt64_mode && fraction_prefix != nullptr && *buf.position() == '.')
            {
                /// Require at least one digit after the dot so a bare "."/"+."/"-." is not accepted as
                /// the epoch. Consume the dot and let the caller read the fraction (via fraction_prefix).
                ++buf.position();
                if (!buf.eof() && isNumericASCII(*buf.position()))
                {
                    datetime = 0;
                    fraction_prefix->has_fraction = true;
                    return ReturnType(true);
                }

                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
                else
                    return false;
            }

            if (negative_multiplier == -1)
            {
                /// Match readIntText, which throws for a sign without any digits.
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Cannot parse number without any digits");
                else
                    return false;
            }

            /// The value starts with a character that can be neither a date nor a timestamp.
            /// Fail instead of leaving zero, because not every caller checks that the buffer
            /// was fully consumed, and would silently turn garbage into the unix epoch
            /// (e.g. the `timestamp` function or the binary formats).
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
            else
                return false;
        }

        if constexpr (!dt64_mode)
        {
            /// For plain DateTime, only a unix timestamp of at least 5 digits is accepted,
            /// the same as in the branches above.
            if (s_pos - s <= 4)
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
                else
                    return false;
            }
        }

        /// A unix timestamp. Not very efficient.
        datetime = 0;
        for (const char * digit_pos = s; digit_pos < s_pos; ++digit_pos)
            datetime = datetime * 10 + *digit_pos - '0';

        datetime *= negative_multiplier;

        return checkParsedDateTimeRange<ReturnType, dt64_mode>(datetime, saturate_on_overflow);
    }

    return ReturnType(true);
}

template void readDateTimeTextFallback<void, false>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *, bool, DateTimeFractionPrefix *);
template void readDateTimeTextFallback<void, true>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *, bool, DateTimeFractionPrefix *);
template bool readDateTimeTextFallback<bool, false>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *, bool, DateTimeFractionPrefix *);
template bool readDateTimeTextFallback<bool, true>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *, bool, DateTimeFractionPrefix *);


template <typename ReturnType, bool t64_mode>
NO_SANITIZE_UNDEFINED
ReturnType readTimeTextFallback(time_t & time, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_date_delimiters, const char * allowed_time_delimiters)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    /// hhh:mm:ss
    static constexpr auto time_broken_down_length = 9;

    char s[time_broken_down_length];
    char * s_pos = s;

    int negative_multiplier = 1;

    if (!buf.eof() && *buf.position() == '-')
    {
        negative_multiplier = -1;
        ++buf.position();
    }

    /// A piece similar to unix timestamp, maybe scaled to subsecond precision.
    while (s_pos < s + time_broken_down_length && !buf.eof() && isNumericASCII(*buf.position()))
    {
        *s_pos = *buf.position();
        ++s_pos;
        ++buf.position();
    }

    if (!t64_mode && s_pos == s + 4 && !buf.eof() && !isNumericASCII(*buf.position()))
    {
        const auto already_read_length = s_pos - s;
        const size_t remaining_time_size = time_broken_down_length - already_read_length;

        size_t size = buf.read(s_pos, remaining_time_size);

        if constexpr (!throw_exception)
        {
            if (!isNumericASCII(s[0]) || !isNumericASCII(s[1]) || !isNumericASCII(s[2]) || !isNumericASCII(s[4])
                || !isNumericASCII(s[5]) || !isNumericASCII(s[7]) || !isNumericASCII(s[8]))
                return false;

            if (!isSymbolIn(s[4], allowed_date_delimiters) || !isSymbolIn(s[7], allowed_date_delimiters))
                return false;
        }

        uint64_t hour = 0;
        UInt8 minute = 0;
        UInt8 second = 0;

        if (!buf.eof() && (*buf.position() == ' ' || *buf.position() == 'T'))
        {
            ++buf.position();

            if (size != time_broken_down_length)
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time {}", std::string_view(s, size));
                else
                    return false;
            }

            if constexpr (!throw_exception)
            {
                if (!isNumericASCII(s[0]) || !isNumericASCII(s[1]) || !isNumericASCII(s[2]) || !isNumericASCII(s[4]) || !isNumericASCII(s[5])
                    || !isNumericASCII(s[7]) || !isNumericASCII(s[8]))
                    return false;

                if (!isSymbolIn(s[3], allowed_time_delimiters) || !isSymbolIn(s[6], allowed_time_delimiters))
                    return false;
            }

            hour = (s[0] - '0') * 100 + (s[1] - '0') * 10 + (s[2] - '0');
            minute = (s[4] - '0') * 10 + (s[5] - '0');
            second = (s[7] - '0') * 10 + (s[8] - '0');
        }

        time = date_lut.makeTime(hour, minute, second) * negative_multiplier;
    }
    else
    {
        time = 0;
        bool too_short = s_pos - s <= 4;

        if (!too_short || t64_mode)
        {
            for (const char * digit_pos = s; digit_pos < s_pos; ++digit_pos)
            {
                if constexpr (!throw_exception)
                {
                    if (!isNumericASCII(*digit_pos))
                        return false;
                }

                time = time * 10 + *digit_pos - '0';
            }
        }
        time *= negative_multiplier;

        if (too_short && negative_multiplier != -1)
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time");
            else
                return false;
        }

    }

    return ReturnType(true);
}

template void readTimeTextFallback<void, false>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *);
template void readTimeTextFallback<void, true>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *);
template bool readTimeTextFallback<bool, false>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *);
template bool readTimeTextFallback<bool, true>(time_t &, ReadBuffer &, const DateLUTImpl &, const char *, const char *);

template <typename ReturnType>
ReturnType skipJSONFieldImpl(ReadBuffer & buf, std::string_view name_of_field, const FormatSettings::JSON & settings, size_t current_depth)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (unlikely(current_depth > settings.max_depth))
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "JSON is too deep for key '{}'", name_of_field);
        return ReturnType(false);
    }

    if (unlikely(current_depth > 0 && current_depth % 1024 == 0))
        checkStackSize();

    if (buf.eof())
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF for key '{}'", name_of_field);
        return ReturnType(false);
    }
    if (*buf.position() == '"') /// skip double-quoted string
    {
        NullOutput sink;
        if constexpr (throw_exception)
            readJSONStringInto(sink, buf, settings);
        else if (!tryReadJSONStringInto(sink, buf, settings))
            return ReturnType(false);
    }
    else if (isNumericASCII(*buf.position()) || *buf.position() == '-' || *buf.position() == '+' || *buf.position() == '.') /// skip number
    {
        if (*buf.position() == '+')
            ++buf.position();

        double v = 0;
        if (!tryReadFloatTextPrecise(v, buf))
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Expected a number field for key '{}'", name_of_field);
            return ReturnType(false);
        }
    }
    else if (*buf.position() == 'n') /// skip null
    {
        if constexpr (throw_exception)
            assertString("null", buf);
        else if (!checkString("null", buf))
            return ReturnType(false);
    }
    else if (*buf.position() == 't') /// skip true
    {
        if constexpr (throw_exception)
            assertString("true", buf);
        else if (!checkString("true", buf))
            return ReturnType(false);
    }
    else if (*buf.position() == 'f') /// skip false
    {
        if constexpr (throw_exception)
            assertString("false", buf);
        else if (!checkString("false", buf))
            return ReturnType(false);
    }
    else if (*buf.position() == '[')
    {
        ++buf.position();
        skipWhitespaceIfAny(buf);

        if (!buf.eof() && *buf.position() == ']') /// skip empty array
        {
            ++buf.position();
            return ReturnType(true);
        }

        while (true)
        {
            if constexpr (throw_exception)
                skipJSONFieldImpl<ReturnType>(buf, name_of_field, settings, current_depth + 1);
            else if (!skipJSONFieldImpl<ReturnType>(buf, name_of_field, settings, current_depth + 1))
                return ReturnType(false);

            skipWhitespaceIfAny(buf);

            if (!buf.eof() && *buf.position() == ',')
            {
                ++buf.position();
                skipWhitespaceIfAny(buf);
            }
            else if (!buf.eof() && *buf.position() == ']')
            {
                ++buf.position();
                break;
            }
            else
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected symbol for key '{}'", name_of_field);
                return ReturnType(false);
            }
        }
    }
    else if (*buf.position() == '{') /// skip whole object
    {
        ++buf.position();
        skipWhitespaceIfAny(buf);

        while (!buf.eof() && *buf.position() != '}')
        {
            // field name
            if (*buf.position() == '"')
            {
                NullOutput sink;
                if constexpr (throw_exception)
                    readJSONStringInto(sink, buf, settings);
                else if (!tryReadJSONStringInto(sink, buf, settings))
                    return ReturnType(false);
            }
            else
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected symbol for key '{}'", name_of_field);
                return ReturnType(false);
            }

            // ':'
            skipWhitespaceIfAny(buf);
            if (buf.eof() || !(*buf.position() == ':'))
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected symbol for key '{}'", name_of_field);
                return ReturnType(false);
            }
            ++buf.position();
            skipWhitespaceIfAny(buf);

            if constexpr (throw_exception)
                skipJSONFieldImpl<ReturnType>(buf, name_of_field, settings, current_depth + 1);
            else if (!skipJSONFieldImpl<ReturnType>(buf, name_of_field, settings, current_depth + 1))
                return ReturnType(false);

            skipWhitespaceIfAny(buf);

            // optional ','
            if (!buf.eof() && *buf.position() == ',')
            {
                ++buf.position();
                skipWhitespaceIfAny(buf);
            }
        }

        if (buf.eof())
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected EOF for key '{}'", name_of_field);
            return ReturnType(false);
        }
        ++buf.position();
    }
    else
    {
        if constexpr (throw_exception)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot read JSON field here: '{}'. Unexpected symbol '{}'{}",
                String(buf.position(), std::min(buf.available(), size_t(10))),
                std::string(1, *buf.position()),
                name_of_field.empty() ? "" : " for key " + String{name_of_field});

        return ReturnType(false);
    }

    return ReturnType(true);
}

void skipJSONField(ReadBuffer & buf, std::string_view name_of_field, const FormatSettings::JSON & settings)
{
    skipJSONFieldImpl<void>(buf, name_of_field, settings, 0);
}

bool trySkipJSONField(ReadBuffer & buf, std::string_view name_of_field, const FormatSettings::JSON & settings)
{
    return skipJSONFieldImpl<bool>(buf, name_of_field, settings, 0);
}


template <typename Allocator>
void readStringGrowing(std::basic_string<char, std::char_traits<char>, Allocator> & s, size_t size, ReadBuffer & buf)
{
    while (s.size() < size)
    {
        if (buf.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                "Cannot read all data. Bytes read: {}. Bytes expected: {}.", s.size(), size);

        const size_t bytes_to_copy = std::min(size - s.size(), buf.available());
        if (s.capacity() < s.size() + bytes_to_copy)
            s.reserve(std::min(size, std::max(s.size() + bytes_to_copy, 2 * s.capacity())));
        s.append(buf.position(), bytes_to_copy);
        buf.position() += bytes_to_copy;
    }
}

template void readStringGrowing<std::allocator<char>>(String & s, size_t size, ReadBuffer & buf);
template void readStringGrowing<AllocatorWithMemoryTracking<char>>(
    std::basic_string<char, std::char_traits<char>, AllocatorWithMemoryTracking<char>> & s, size_t size, ReadBuffer & buf);

void readStringBinaryGrowing(String & s, ReadBuffer & buf, size_t max_string_size)
{
    size_t size = 0;
    readVarUInt(size, buf);

    if (size > max_string_size)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size.");

    s.clear();
    while (s.size() < size)
    {
        if (buf.eof())
            throwReadAfterEOF();

        const size_t bytes_to_copy = std::min(size - s.size(), buf.available());
        s.append(buf.position(), bytes_to_copy);
        buf.position() += bytes_to_copy;
    }
}

Exception readException(ReadBuffer & buf, const String & additional_message, bool remote_exception)
{
    int code = 0;
    String name;
    String message;
    String stack_trace;
    bool has_nested = false;    /// Obsolete

    readBinaryLittleEndian(code, buf);
    /// This is the first thing read from a server during the handshake, and the sizes of these
    /// strings come from the other side, so read them without preallocating the declared size.
    readStringBinaryGrowing(name, buf);
    readStringBinaryGrowing(message, buf);
    readStringBinaryGrowing(stack_trace, buf);
    readBinary(has_nested, buf);

    WriteBufferFromOwnString out;

    if (!additional_message.empty())
        out << additional_message << ". ";

    if (name != "DB::Exception")
        out << name << ". ";

    out << message << ".";

    if (!stack_trace.empty())
        out << " Stack trace:\n\n" << stack_trace;

    return Exception::createDeprecated(out.str(), code, remote_exception);
}

void readAndThrowException(ReadBuffer & buf, const String & additional_message)
{
    readException(buf, additional_message).rethrow();
}


void skipToCarriageReturnOrEOF(ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\r'>(buf.position(), buf.buffer().end());
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\r')
        {
            ++buf.position();
            return;
        }
    }
}


void skipBOMIfExists(ReadBuffer & buf)
{
    static constexpr std::string_view bom = "\xEF\xBB\xBF";

    if (buf.eof())
        return;

    if (buf.available() >= bom.size())
    {
        if (std::string_view(buf.position(), bom.size()) == bom)
            buf.position() += bom.size();
        return;
    }

    if (auto * peekable_buf = dynamic_cast<PeekableReadBuffer *>(&buf))
    {
        PeekableReadBufferCheckpoint checkpoint(*peekable_buf);
        if (!checkString(bom.data(), *peekable_buf)) // NOLINT(bugprone-suspicious-stringview-data-usage)
            peekable_buf->rollbackToCheckpoint();
    }
}


void skipToNextLineOrEOF(ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\n'>(buf.position(), buf.buffer().end());
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\n')
        {
            ++buf.position();
            return;
        }
    }
}


void skipWhitespaceAndSQLComments(ReadBuffer & buf)
{
    while (true)
    {
        skipWhitespaceIfAny(buf);
        if (buf.eof())
            break;
        if (buf.buffer().end() - buf.position() < 2)
            break;
        if (buf.position()[0] == '-' && buf.position()[1] == '-')
        {
            buf.position() += 2;
            skipToNextLineOrEOF(buf);
        }
        else if (buf.position()[0] == '/' && buf.position()[1] == '*')
        {
            buf.position() += 2;
            while (!buf.eof())
            {
                char * star = find_first_symbols<'*'>(buf.position(), buf.buffer().end());
                buf.position() = star;
                if (star == buf.buffer().end())
                    continue;
                ++buf.position();
                if (buf.eof())
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "Unterminated block comment: expected '*/' before end of input");
                if (*buf.position() == '/')
                {
                    ++buf.position();
                    break;
                }
            }
            if (buf.eof())
                throw Exception(ErrorCodes::SYNTAX_ERROR, "Unterminated block comment: expected '*/' before end of input");
        }
        else
            break;
    }
}


void skipToUnescapedNextLineOrEOF(ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\n', '\\'>(buf.position(), buf.buffer().end());
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\n')
        {
            ++buf.position();
            return;
        }

        if (*buf.position() == '\\')
        {
            ++buf.position();
            if (buf.eof())
                return;

            /// Skip escaped character. We do not consider escape sequences with more than one character after backslash (\x01).
            /// It's ok for the purpose of this function, because we are interested only in \n and \\.
            ++buf.position();
            continue;
        }
    }
}

void skipNullTerminated(ReadBuffer & buf)
{
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\0'>(buf.position(), buf.buffer().end());
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\0')
        {
            ++buf.position();
            return;
        }
    }
}


void saveUpToPosition(ReadBuffer & in, Memory<> & memory, char * current)
{
    chassert(current >= in.position());
    chassert(current <= in.buffer().end());

    const size_t old_bytes = memory.size();
    const size_t additional_bytes = current - in.position();
    const size_t new_bytes = old_bytes + additional_bytes;

    /// Nothing to append, and `in.position()` may be null.
    if (additional_bytes == 0)
        return;

    chassert(in.position() + additional_bytes <= in.buffer().end());
    memory.resizeAmortized(new_bytes);
    memcpy(memory.data() + old_bytes, in.position(), additional_bytes);
    in.position() = current;
}

bool loadAtPositionSlow(ReadBuffer & in, Memory<> & memory, char * & current)
{
    saveUpToPosition(in, memory, current);

    bool loaded_more = !in.eof();
    // A sanity check. Buffer position may be in the beginning of the buffer
    // (normal case), or have some offset from it (AIO).
    chassert(in.position() >= in.buffer().begin());
    chassert(in.position() <= in.buffer().end());
    current = in.position();

    return loaded_more;
}

/// Searches for delimiter in input stream and sets buffer position after delimiter (if found) or EOF (if not)
static void findAndSkipNextDelimiter(PeekableReadBuffer & buf, const String & delimiter)
{
    if (delimiter.empty())
        return;

    while (!buf.eof())
    {
        void * pos = memchr(buf.position(), delimiter[0], buf.available());
        if (!pos)
        {
            buf.position() += buf.available();
            continue;
        }

        buf.position() = static_cast<ReadBuffer::Position>(pos);

        PeekableReadBufferCheckpoint checkpoint{buf};
        if (checkString(delimiter, buf))
            return;

        buf.rollbackToCheckpoint();
        ++buf.position();
    }
}

void skipToNextRowOrEof(PeekableReadBuffer & buf, const String & row_after_delimiter, const String & row_between_delimiter, bool skip_spaces)
{
    if (row_after_delimiter.empty())
    {
        findAndSkipNextDelimiter(buf, row_between_delimiter);
        return;
    }

    while (true)
    {
        findAndSkipNextDelimiter(buf, row_after_delimiter);

        if (skip_spaces)
            skipWhitespaceIfAny(buf);

        if (buf.eof() || checkString(row_between_delimiter, buf))
            break;
    }
}

// Use PeekableReadBuffer to copy field to string after parsing.
template <typename ReturnType, typename Vector, typename ParseFunc>
static ReturnType readParsedValueInto(Vector & s, ReadBuffer & buf, ParseFunc parse_func)
{
    PeekableReadBuffer peekable_buf(buf);
    peekable_buf.setCheckpoint();
    if constexpr (std::is_same_v<ReturnType, void>)
        parse_func(peekable_buf);
    else if (!parse_func(peekable_buf))
        return ReturnType(false);
    peekable_buf.makeContinuousMemoryFromCheckpointToPos();
    auto * end = peekable_buf.position();
    peekable_buf.rollbackToCheckpoint();
    s.append(peekable_buf.position(), end);
    peekable_buf.position() = end;
    return ReturnType(true);
}

void readParsedValueIntoString(String & s, ReadBuffer & buf, std::function<void(ReadBuffer &)> parse_func)
{
    readParsedValueInto<void>(s, buf, std::move(parse_func));
}

template <typename ReturnType = void, typename Vector>
static ReturnType readQuotedStringFieldInto(Vector & s, ReadBuffer & buf)
{
    if constexpr (std::is_same_v<ReturnType, void>)
        assertChar('\'', buf);
    else if (!checkChar('\'', buf))
        return ReturnType(false);

    s.push_back('\'');
    while (!buf.eof())
    {
        char * next_pos = find_first_symbols<'\\', '\''>(buf.position(), buf.buffer().end());

        s.append(buf.position(), next_pos);
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\'')
            break;

        s.push_back(*buf.position());
        if (*buf.position() == '\\')
        {
            ++buf.position();
            if (!buf.eof())
            {
                s.push_back(*buf.position());
                ++buf.position();
            }
        }
    }

    if (buf.eof())
        return ReturnType(false);

    ++buf.position();
    s.push_back('\'');
    return ReturnType(true);
}

template <typename ReturnType = void, char opening_bracket, char closing_bracket, typename Vector>
static ReturnType readQuotedFieldInBracketsInto(Vector & s, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if constexpr (throw_exception)
        assertChar(opening_bracket, buf);
    else if (!checkChar(opening_bracket, buf))
        return ReturnType(false);

    s.push_back(opening_bracket);

    size_t balance = 1;

    while (!buf.eof() && balance)
    {
        char * next_pos = find_first_symbols<'\'', opening_bracket, closing_bracket>(buf.position(), buf.buffer().end());
        appendToStringOrVector(s, buf, next_pos);
        buf.position() = next_pos;

        if (!buf.hasPendingData())
            continue;

        if (*buf.position() == '\'')
        {
            if constexpr (throw_exception)
                readQuotedStringFieldInto<void>(s, buf);
            else if (!readQuotedStringFieldInto<bool>(s, buf))
                return ReturnType(false);
        }
        else if (*buf.position() == opening_bracket)
        {
            s.push_back(opening_bracket);
            ++balance;
            ++buf.position();
        }
        else if (*buf.position() == closing_bracket)
        {
            s.push_back(closing_bracket);
            --balance;
            ++buf.position();
        }
    }

    if (balance)
        return ReturnType(false);

    return ReturnType(true);
}

template <typename ReturnType, typename Vector>
ReturnType readQuotedFieldInto(Vector & s, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (buf.eof())
        return ReturnType(false);

    /// Possible values in 'Quoted' field:
    /// - Strings: '...'
    /// - Arrays: [...]
    /// - Tuples: (...)
    /// - Maps: {...}
    /// - NULL
    /// - Bool: true/false
    /// - Number: integer, float, decimal.

    if (*buf.position() == '\'')
        return readQuotedStringFieldInto<ReturnType>(s, buf);
    if (*buf.position() == '[')
        return readQuotedFieldInBracketsInto<ReturnType, '[', ']'>(s, buf);
    if (*buf.position() == '(')
        return readQuotedFieldInBracketsInto<ReturnType, '(', ')'>(s, buf);
    if (*buf.position() == '{')
        return readQuotedFieldInBracketsInto<ReturnType, '{', '}'>(s, buf);
    if (checkCharCaseInsensitive('n', buf))
    {
        /// NULL or NaN
        if (checkCharCaseInsensitive('u', buf))
        {
            if constexpr (throw_exception)
                assertStringCaseInsensitive("ll", buf);
            else if (!checkStringCaseInsensitive("ll", buf))
                return ReturnType(false);
            s.append("NULL");
        }
        else
        {
            if constexpr (throw_exception)
                assertStringCaseInsensitive("an", buf);
            else if (!checkStringCaseInsensitive("an", buf))
                return ReturnType(false);
            s.append("NaN");
        }
    }
    else if (checkCharCaseInsensitive('t', buf))
    {
        if constexpr (throw_exception)
            assertStringCaseInsensitive("rue", buf);
        else if (!checkStringCaseInsensitive("rue", buf))
            return ReturnType(false);
        s.append("true");
    }
    else if (checkCharCaseInsensitive('f', buf))
    {
        if constexpr (throw_exception)
            assertStringCaseInsensitive("alse", buf);
        else if (!checkStringCaseInsensitive("alse", buf))
            return ReturnType(false);
        s.append("false");
    }
    else
    {
        /// It's an integer, float or decimal. They all can be parsed as float.
        /// This only tokenizes: the parsed value is discarded (we keep the consumed text), so use
        /// the non-throwing parser. A non-numeric field then consumes nothing and is left for the
        /// caller to handle, instead of raising a "cannot read float" error.
        auto parse_func = [](ReadBuffer & in)
        {
            Float64 tmp = 0;
            return tryReadFloatTextPrecise(tmp, in);
        };

        return readParsedValueInto<ReturnType>(s, buf, parse_func);
    }

    return ReturnType(true);
}

template void readQuotedFieldInto<void, NullOutput>(NullOutput & s, ReadBuffer & buf);

void readQuotedField(String & s, ReadBuffer & buf)
{
    s.clear();
    readQuotedFieldInto(s, buf);
}

bool tryReadQuotedField(String & s, ReadBuffer & buf)
{
    s.clear();
    return readQuotedFieldInto<bool>(s, buf);
}

void readJSONField(String & s, ReadBuffer & buf, const FormatSettings::JSON & settings)
{
    s.clear();
    auto parse_func = [&settings](ReadBuffer & in) { skipJSONField(in, "", settings); };
    readParsedValueInto<void>(s, buf, parse_func);
}

bool tryReadJSONField(String & s, ReadBuffer & buf, const FormatSettings::JSON & settings)
{
    s.clear();
    auto parse_func = [&settings](ReadBuffer & in) { return trySkipJSONField(in, "", settings); };
    return readParsedValueInto<bool>(s, buf, parse_func);
}

void readTSVField(String & s, ReadBuffer & buf)
{
    s.clear();
    readEscapedStringIntoImpl<String, false, false>(s, buf);
}

void readTSVFieldCRLF(String & s, ReadBuffer & buf)
{
    s.clear();
    readEscapedStringIntoImpl<String, false, true>(s, buf);
}

namespace
{

/// Whether `pos` starts `%2E` or `%25`, the two sequences that unescapeDotInJSONKey decodes.
bool isEscapeInJSONKey(const char * pos, const char * end)
{
    return end - pos >= 3 && pos[0] == '%' && pos[1] == '2' && (pos[2] == 'E' || pos[2] == '5');
}

}

void escapeDotInJSONKey(String & out, std::string_view key)
{
    /// `.` -> `%2E`, and `%` -> `%25` where it starts `%2E` or `%25`, so the result has no dots and decodes back
    /// to the same key. A key without `.`, `%2E` and `%25` is its own escaped form.
    const char * pos = key.data();
    const char * const end = key.data() + key.size();
    while (true)
    {
        const char * special = find_first_symbols<'.', '%'>(pos, end);
        out.append(pos, special);
        if (special == end)
            break;
        if (*special == '.')
            out.append("%2E");
        else if (isEscapeInJSONKey(special, end))
            out.append("%25");
        else
            out.push_back('%');
        pos = special + 1;
    }
}

String escapeDotInJSONKey(const String & key)
{
    String res;
    escapeDotInJSONKey(res, key);
    return res;
}

String unescapeDotInJSONKey(const String & key)
{
    /// `%2E` -> `.` and `%25` -> `%`; any other `%` is kept as is.
    String result;
    result.reserve(key.size());
    for (size_t i = 0; i < key.size(); ++i)
    {
        if (isEscapeInJSONKey(key.data() + i, key.data() + key.size()))
        {
            result += key[i + 2] == 'E' ? '.' : '%';
            i += 2;
        }
        else
            result += key[i];
    }
    return result;
}

namespace
{

/// The number is read into a 128-bit temporary (holding up to `max_precision<Decimal128>` = 38 digits)
/// rather than the target width, so a value near the boundary is range-checked instead of wrapping around.

/// Scale `value` to whole seconds and clamp it to the `DateTime` range. The multiplication is bound-checked
/// with truncating division rather than `common::mulOverflow`, a no-op stub for big-int types.
/// Whether `value` scaled to whole seconds fits the DateTime range, using the same truncating bound
bool datetimeSecondsInRange(Int128 value, UInt32 unread_scale)
{
    static constexpr Int128 max_seconds = 0xFFFFFFFF;
    if (value < 0)
        return false;
    return value <= max_seconds / DecimalUtils::scaleMultiplier<Int128>(unread_scale);
}

time_t datetimeSecondsFromNumber(Int128 value, UInt32 unread_scale)
{
    static constexpr Int128 max_seconds = 0xFFFFFFFF;
    if (value < 0)
        return 0;
    const Int128 multiplier = DecimalUtils::scaleMultiplier<Int128>(unread_scale);
    if (value > max_seconds / multiplier)
        return static_cast<time_t>(max_seconds);
    return static_cast<time_t>(value * multiplier);
}

/// Scale `value` by the pending decimal places to `DateTime64` ticks and store it; false on overflow. Bound
/// is checked with truncating division rather than `common::mulOverflow`, a no-op stub for big-int types.
bool datetime64TicksFromNumber(DateTime64 & x, Int128 value, UInt32 unread_scale)
{
    const Int128 multiplier = DecimalUtils::scaleMultiplier<Int128>(unread_scale);
    if (value > std::numeric_limits<DateTime64::NativeType>::max() / multiplier
        || value < std::numeric_limits<DateTime64::NativeType>::min() / multiplier)
        return false;
    x.value = static_cast<DateTime64::NativeType>(value * multiplier);
    return true;
}

template <typename ReturnType>
ReturnType readDateTimeAsNumberImpl(time_t & x, ReadBuffer & buf, bool saturate_on_overflow)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    Decimal128 tmp;
    UInt32 unread_scale = 0;
    /// `digits_only = false` also accepts a token with no digits (`.`, `-`, `e9`), reading it as zero;
    /// `has_digits` lets us reject such a malformed value instead of storing the epoch.
    bool has_digits = false;
    if constexpr (throw_exception)
        readDecimalText<Decimal128>(buf, tmp, DecimalUtils::max_precision<Decimal128>, unread_scale, /*digits_only=*/false, &has_digits);
    else if (!readDecimalText<Decimal128, bool>(buf, tmp, DecimalUtils::max_precision<Decimal128>, unread_scale, /*digits_only=*/false, &has_digits))
        return ReturnType(false);

    if (!has_digits)
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse a number for DateTime timestamp");
        else
            return ReturnType(false);
    }
    if (!saturate_on_overflow && !datetimeSecondsInRange(tmp.value, unread_scale))
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value is out of bounds of type DateTime");
        else
            return ReturnType(false);
    }

    x = datetimeSecondsFromNumber(tmp.value, unread_scale);
    return ReturnType(true);
}

template <typename ReturnType>
ReturnType readDateTimeAsRawValueImpl(time_t & x, ReadBuffer & buf, bool saturate_on_overflow)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    /// Saturating 128-bit read: a plain `readIntText` does not check overflow, so an out-of-range value would
    /// wrap and then clamp to the wrong end. The saturated value keeps its sign, so the clamp is correct.
    Int128 tmp = 0;
    if constexpr (throw_exception)
        readIntText128Saturating(tmp, buf);
    else if (!readIntText128Saturating<bool>(tmp, buf))
        return ReturnType(false);

    if (!saturate_on_overflow && !datetimeSecondsInRange(tmp, 0))
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value is out of bounds of type DateTime");
        else
            return ReturnType(false);
    }

    x = datetimeSecondsFromNumber(tmp, 0);
    return ReturnType(true);
}

template <typename ReturnType>
ReturnType readDateTime64AsNumberImpl(DateTime64 & x, UInt32 scale, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    Decimal128 tmp;
    UInt32 unread_scale = scale;
    bool has_digits = false;
    if constexpr (throw_exception)
        readDecimalText<Decimal128>(buf, tmp, DecimalUtils::max_precision<Decimal128>, unread_scale, /*digits_only=*/false, &has_digits);
    else if (!readDecimalText<Decimal128, bool>(buf, tmp, DecimalUtils::max_precision<Decimal128>, unread_scale, /*digits_only=*/false, &has_digits))
        return ReturnType(false);

    if (!has_digits)
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse a number for DateTime64 timestamp");
        else
            return ReturnType(false);
    }
    if (!datetime64TicksFromNumber(x, tmp.value, unread_scale))
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric value is out of range for DateTime64");
        else
            return ReturnType(false);
    }

    return ReturnType(true);
}

template <typename ReturnType>
ReturnType readDateTime64AsRawValueImpl(DateTime64 & x, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    Int128 tmp = 0;
    if constexpr (throw_exception)
        readIntText128Saturating(tmp, buf);
    else if (!readIntText128Saturating<bool>(tmp, buf))
        return ReturnType(false);

    if (!datetime64TicksFromNumber(x, tmp, /*unread_scale=*/0))
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric value is out of range for DateTime64");
        else
            return ReturnType(false);
    }

    return ReturnType(true);
}

}

void readDateTimeAsNumber(time_t & x, ReadBuffer & buf, bool saturate_on_overflow) { readDateTimeAsNumberImpl<void>(x, buf, saturate_on_overflow); }
bool tryReadDateTimeAsNumber(time_t & x, ReadBuffer & buf, bool saturate_on_overflow) { return readDateTimeAsNumberImpl<bool>(x, buf, saturate_on_overflow); }
void readDateTimeAsRawValue(time_t & x, ReadBuffer & buf, bool saturate_on_overflow) { readDateTimeAsRawValueImpl<void>(x, buf, saturate_on_overflow); }
bool tryReadDateTimeAsRawValue(time_t & x, ReadBuffer & buf, bool saturate_on_overflow) { return readDateTimeAsRawValueImpl<bool>(x, buf, saturate_on_overflow); }

void readDateTime64AsNumber(DateTime64 & x, UInt32 scale, ReadBuffer & buf) { readDateTime64AsNumberImpl<void>(x, scale, buf); }
bool tryReadDateTime64AsNumber(DateTime64 & x, UInt32 scale, ReadBuffer & buf) { return readDateTime64AsNumberImpl<bool>(x, scale, buf); }
void readDateTime64AsRawValue(DateTime64 & x, ReadBuffer & buf) { readDateTime64AsRawValueImpl<void>(x, buf); }
bool tryReadDateTime64AsRawValue(DateTime64 & x, ReadBuffer & buf) { return readDateTime64AsRawValueImpl<bool>(x, buf); }

bool isDateTimeText(std::string_view text)
{
    ReadBufferFromMemory buf(text);
    DateTime64 value;
    /// The scale does not change which text is accepted: extra fractional digits are skipped.
    return tryReadDateTime64Text(value, /* scale */ 0, buf, DateLUT::instance("UTC")) && buf.eof();
}

}
