#pragma once

#include <cstring>
#include <string>
#include <string_view>
#include <limits>
#include <bit>
#include <span>
#include <type_traits>

#include <Common/FramePointers.h>
#include <Common/formatIPv6.h>
#include <Common/DateLUT.h>
#include <Common/LocalDate.h>
#include <Common/LocalDateTime.h>
#include <Common/transformEndianness.h>
#include <base/arithmeticOverflow.h>
#include <base/unit.h>

#include <Core/Types.h>
#include <Core/DecimalFunctions.h>
#include <base/IPv4andIPv6.h>

#include <Common/Allocator.h>
#include <Common/Exception.h>
#include <Common/Concepts.h>
#include <Common/StringUtils.h>
#include <Common/exp10_i32.h>

#include <Core/Defines.h>
#include <Core/Names.h>

#include <IO/IsTriviallySerializable.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/VarInt.h>
#include <IO/readIntText.h>

static constexpr auto DEFAULT_MAX_STRING_SIZE = 1_GiB;

namespace DB
{

struct CSVFormatSettings;
struct JSONFormatSettings;

template <typename Allocator>
struct Memory;
class PeekableReadBuffer;

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_DATE;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int CANNOT_PARSE_BOOL;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int CANNOT_PARSE_UUID;
    extern const int CANNOT_PARSE_IPV4;
    extern const int CANNOT_PARSE_IPV6;
    extern const int CANNOT_READ_ARRAY_FROM_TEXT;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int SIZE_OF_FIXED_STRING_DOESNT_MATCH;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

/// Helper functions for formatted input.

inline char parseEscapeSequence(char c)
{
    switch (c)
    {
        case 'a':
            return '\a';
        case 'b':
            return '\b';
        case 'e':
            return '\x1B';      /// \e escape sequence is non standard for C and C++ but supported by clang.
        case 'f':
            return '\f';
        case 'n':
            return '\n';
        case 'r':
            return '\r';
        case 't':
            return '\t';
        case 'v':
            return '\v';
        case '0':
            return '\0';
        default:
            return c;
    }
}


/// Function throwReadAfterEOF is located in VarInt.h


inline void readChar(char & x, ReadBuffer & buf)
{
    if (buf.eof()) [[unlikely]]
        throwReadAfterEOF();
    x = *buf.position();
    ++buf.position();
}


/// Read bytes from buffer
inline void readNBytes(char * output, size_t size, ReadBuffer & buf)
{
    /// If the whole value fits in buffer do not call readStrict and copy with
    /// __builtin_memcpy since it is faster than generic memcpy for small copies.
    /// Use a difference-based check to avoid pointer overflow UB when `size` is large
    /// (e.g. when reading a whole vector at once via readVectorBinary).
    if (buf.position() && size <= static_cast<size_t>(buf.buffer().end() - buf.position())) [[likely]]
    {
        __builtin_memcpy(output, buf.position(), size);
        buf.position() += size;
    }
    else
    {
        buf.readStrict(output, size);
    }
}


/// Read POD-type in native format
template <typename T>
inline void readPODBinary(T & x, ReadBuffer & buf)
{
    static constexpr size_t size = sizeof(T); /// NOLINT
    readNBytes(reinterpret_cast<char *>(&x), size, buf);
}

inline void readUUIDBinary(UUID & x, ReadBuffer & buf)
{
    auto & uuid = x.toUnderType();
    readPODBinary(uuid.items[0], buf);
    readPODBinary(uuid.items[1], buf);
}

template <typename T>
inline void readIntBinary(T & x, ReadBuffer & buf)
{
    readPODBinary(x, buf);
}

template <typename T>
inline void readFloatBinary(T & x, ReadBuffer & buf)
{
    readPODBinary(x, buf);
}

/// Appends bytes to `s` until it holds `size` of them, extending it only by what the buffer already has.
template <typename Allocator>
void readStringGrowing(std::basic_string<char, std::char_traits<char>, Allocator> & s, size_t size, ReadBuffer & buf);

/// Templated on the allocator so this works with both `std::string` and
/// `StringWithMemoryTracking`.
template <typename Allocator>
inline void readStringBinary(std::basic_string<char, std::char_traits<char>, Allocator> & s, ReadBuffer & buf, size_t max_string_size = DEFAULT_MAX_STRING_SIZE)
{
    size_t size = 0;
    readVarUInt(size, buf);

    if (size > max_string_size)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size.");

    s.clear();
    readStringGrowing(s, size, buf);
}

inline void skipStringBinary(ReadBuffer & buf)
{
    size_t size = 0;
    readVarUInt(size, buf);
    buf.ignore(size);
}

/// The same as `readStringBinary`, but input that ends before the declared size throws
/// `ATTEMPT_TO_READ_AFTER_EOF` instead of `CANNOT_READ_ALL_DATA`.
void readStringBinaryGrowing(String & s, ReadBuffer & buf, size_t max_string_size = DEFAULT_MAX_STRING_SIZE);

/// For historical reasons we store IPv6 as a String
inline void readIPv6Binary(IPv6 & ip, ReadBuffer & buf)
{
    size_t size = 0;
    readVarUInt(size, buf);

    if (size != sizeof(IPv6::UnderlyingType))
        throw Exception(
            ErrorCodes::SIZE_OF_FIXED_STRING_DOESNT_MATCH,
            "Size of the string {} doesn't match size of binary IPv6 {}",
            size,
            sizeof(IPv6::UnderlyingType));

    buf.readStrict(reinterpret_cast<char*>(&ip.toUnderType()), size);
}

/// The element count is read from `buf`. A vector of `String` grows as its elements arrive, any other vector
/// is resized to the count first, so where the count comes from an untrusted peer, pass a `max_size` that the data
/// can plausibly have instead of relying on the default. `max_element_size` bounds the size of a `String` element.
template <StdVector V>
void readVectorBinary(V & v, ReadBuffer & buf, size_t max_size = DEFAULT_MAX_STRING_SIZE, size_t max_element_size = DEFAULT_MAX_STRING_SIZE)
{
    using T = typename V::value_type;

    size_t size = 0;
    readVarUInt(size, buf);

    if (size > max_size)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                        "Too large array size (maximum: {})", max_size);

    if constexpr (std::is_same_v<T, String>)
    {
        v.clear();
        for (size_t i = 0; i < size; ++i)
            readStringBinary(v.emplace_back(), buf, max_element_size);
    }
    else
    {
        v.resize(size);

        /// std::vector<bool> is bit-packed and has no contiguous element storage, so it cannot use the bulk path.
        if constexpr (is_trivially_serializable<T> && !std::is_same_v<T, bool>)
            readNBytes(reinterpret_cast<char *>(v.data()), size * sizeof(T), buf);
        else
            for (size_t i = 0; i < size; ++i)
                readBinary(v[i], buf);
    }
}


void assertString(const char * s, ReadBuffer & buf);
void assertEOF(ReadBuffer & buf);
void assertNotEOF(ReadBuffer & buf);

/// Consume a fractional-seconds tail of a date and time value, if there is one, and drop it.
/// A plain `DateTime` has no place for subsecond precision, so `readDateTimeText` stops in front of
/// the dot, while external sources such as MySQL, SQLite, Redis or PostgreSQL render the fraction
/// anyway. Callers that read a complete, already isolated value follow this with `assertEOF`, so the
/// tail has to be recognized here to avoid rejecting a legitimate value. A dot with no digit after
/// it is not a fraction and is rejected instead of being silently accepted.
void skipDateTimeFractionalSeconds(ReadBuffer & buf);

[[noreturn]] void throwAtAssertionFailed(const char * s, ReadBuffer & buf);

inline bool checkChar(char c, ReadBuffer & buf)
{
    char a = 0;
    if (!buf.peek(a) || a != c)
        return false;
    buf.ignore();
    return true;
}

inline void assertChar(char symbol, ReadBuffer & buf)
{
    if (!checkChar(symbol, buf))
    {
        char err[2] = {symbol, '\0'};
        throwAtAssertionFailed(err, buf);
    }
}

inline bool checkCharCaseInsensitive(char c, ReadBuffer & buf)
{
    char a = 0;
    if (!buf.peek(a) || !equalsCaseInsensitive(a, c))
        return false;
    buf.ignore();
    return true;
}

inline void assertString(const String & s, ReadBuffer & buf)
{
    assertString(s.c_str(), buf);
}

bool checkString(const char * s, ReadBuffer & buf);
inline bool checkString(const String & s, ReadBuffer & buf)
{
    return checkString(s.c_str(), buf);
}

bool checkStringCaseInsensitive(const char * s, ReadBuffer & buf);
inline bool checkStringCaseInsensitive(const String & s, ReadBuffer & buf)
{
    return checkStringCaseInsensitive(s.c_str(), buf);
}

void assertStringCaseInsensitive(const char * s, ReadBuffer & buf);
inline void assertStringCaseInsensitive(const String & s, ReadBuffer & buf)
{
    assertStringCaseInsensitive(s.c_str(), buf);
}

/** Check that next character in buf matches first character of s.
  * If true, then check all characters in s and throw exception if it doesn't match.
  * If false, then return false, and leave position in buffer unchanged.
  */
bool checkStringByFirstCharacterAndAssertTheRestSlow(const char * s, ReadBuffer & buf);
bool checkStringByFirstCharacterAndAssertTheRestCaseInsensitiveSlow(const char * s, ReadBuffer & buf);

inline bool checkStringByFirstCharacterAndAssertTheRest(const char * s, ReadBuffer & buf)
{
    if (buf.hasPendingData() && *buf.position() != *s)
        return false;
    return checkStringByFirstCharacterAndAssertTheRestSlow(s, buf);
}

inline bool checkStringByFirstCharacterAndAssertTheRestCaseInsensitive(const char * s, ReadBuffer & buf)
{
    if (buf.hasPendingData() && !equalsCaseInsensitive(*s, *buf.position()))
        return false;
    return checkStringByFirstCharacterAndAssertTheRestCaseInsensitiveSlow(s, buf);
}

inline bool checkStringByFirstCharacterAndAssertTheRest(const String & s, ReadBuffer & buf)
{
    return checkStringByFirstCharacterAndAssertTheRest(s.c_str(), buf);
}

inline bool checkStringByFirstCharacterAndAssertTheRestCaseInsensitive(const String & s, ReadBuffer & buf)
{
    return checkStringByFirstCharacterAndAssertTheRestCaseInsensitive(s.c_str(), buf);
}


inline void readBoolText(bool & x, ReadBuffer & buf)
{
    char tmp = '0';
    readChar(tmp, buf);
    x = tmp != '0';

    if (!buf.eof() && isAlphaASCII(tmp))
    {
        if (tmp == 't' || tmp == 'T')
        {
            assertStringCaseInsensitive("rue", buf);
            x = true;
        }
        else if (tmp == 'f' || tmp == 'F')
        {
            assertStringCaseInsensitive("alse", buf);
            x = false;
        }
    }
}

template <typename ReturnType = void>
inline ReturnType readBoolTextWord(bool & x, ReadBuffer & buf, bool support_upper_case = false)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (buf.eof()) [[unlikely]]
    {
        if constexpr (throw_exception)
            throwReadAfterEOF();
        else
            return ReturnType(false);
    }

    switch (*buf.position())
    {
        case 't':
            if constexpr (throw_exception)
                assertString("true", buf);
            else if (!checkString("true", buf))
                return ReturnType(false);
            x = true;
            break;
        case 'f':
            if constexpr (throw_exception)
                assertString("false", buf);
            else if (!checkString("false", buf))
                return ReturnType(false);
            x = false;
            break;
        case 'T':
        {
            if (support_upper_case)
            {
                if constexpr (throw_exception)
                    assertString("TRUE", buf);
                else if (!checkString("TRUE", buf))
                    return ReturnType(false);
                x = true;
                break;
            }
            [[fallthrough]];
        }
        case 'F':
        {
            if (support_upper_case)
            {
                if constexpr (throw_exception)
                    assertString("FALSE", buf);
                else if (!checkString("FALSE", buf))
                    return ReturnType(false);
                x = false;
                break;
            }
            [[fallthrough]];
        }
        default:
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Unexpected Bool value");
            else
                return ReturnType(false);
        }
    }

    return ReturnType(true);
}


/// Look at readFloatText.h
template <typename T> void readFloatTextPrecise(T & x, ReadBuffer & in);
template <typename T> bool tryReadFloatTextPrecise(T & x, ReadBuffer & in);
template <typename T> void readFloatImpreciseForCompatibility(T & x, ReadBuffer & in);
template <typename T> bool tryReadFloatImpreciseForCompatibility(T & x, ReadBuffer & in);


/// simple: all until '\n' or '\t'
void readString(String & s, ReadBuffer & buf);

/// Reads maximum n bytes to string.
void readString(String & s, ReadBuffer & buf, size_t n);

void readEscapedString(String & s, ReadBuffer & buf);

void readEscapedStringCRLF(String & s, ReadBuffer & buf);

void readQuotedString(String & s, ReadBuffer & buf);
void readQuotedStringWithSQLStyle(String & s, ReadBuffer & buf);

bool tryReadQuotedString(String & s, ReadBuffer & buf);
bool tryReadQuotedStringWithSQLStyle(String & s, ReadBuffer & buf);

void readDoubleQuotedString(String & s, ReadBuffer & buf);
void readDoubleQuotedStringWithSQLStyle(String & s, ReadBuffer & buf);

bool tryReadDoubleQuotedString(String & s, ReadBuffer & buf);
bool tryReadDoubleQuotedStringWithSQLStyle(String & s, ReadBuffer & buf);

void readJSONString(String & s, ReadBuffer & buf, const JSONFormatSettings & settings);

void readBackQuotedString(String & s, ReadBuffer & buf);
bool tryReadBackQuotedString(String & s, ReadBuffer & buf);
void readBackQuotedStringWithSQLStyle(String & s, ReadBuffer & buf);

void readStringUntilEOF(String & s, ReadBuffer & buf);

// Reads the line until EOL, unescaping backslash escape sequences.
// Buffer pointer is left at EOL, don't forget to advance it.
void readEscapedStringUntilEOL(String & s, ReadBuffer & buf);

/// Only 0x20 as whitespace character
void readStringUntilWhitespace(String & s, ReadBuffer & buf);
void skipStringUntilWhitespace(ReadBuffer & buf);

void readStringUntilAmpersand(String & s, ReadBuffer & buf);
void readStringUntilEquals(String & s, ReadBuffer & buf);
void readStringUntilColon(String & s, ReadBuffer & buf);

void readStringUntilWhitespaceDelimiter(String & s, ReadBuffer & buf);

/** Read string in CSV format.
  * Parsing rules:
  * - string could be placed in quotes; quotes could be single: ' if FormatSettings::CSV::allow_single_quotes is true
  *   or double: " if FormatSettings::CSV::allow_double_quotes is true;
  * - or string could be unquoted - this is determined by first character;
  * - if string is unquoted, then:
  *     - If settings.custom_delimiter is not specified, it is read until next settings.delimiter, either until end of line (CR or LF) or until end of stream;
  *     - If settings.custom_delimiter is specified it reads until first occurrences of settings.custom_delimiter in buffer.
  *       This works only if provided buffer is PeekableReadBuffer.
  *   but spaces and tabs at begin and end of unquoted string are consumed but ignored (note that this behaviour differs from RFC).
  * - if string is in quotes, then it will be read until closing quote,
  *   but sequences of two consecutive quotes are parsed as single quote inside string;
  */
void readCSVString(String & s, ReadBuffer & buf, const CSVFormatSettings & settings);

/// Differ from readCSVString in that it doesn't remove quotes around field if any.
void readCSVField(String & s, ReadBuffer & buf, const CSVFormatSettings & settings);

/// Read string in CSV format until the first occurrence of first_delimiter or second_delimiter.
/// Similar to readCSVString if string is in quotes, we read only data in quotes.
String readCSVStringWithTwoPossibleDelimiters(PeekableReadBuffer & buf, const CSVFormatSettings & settings, const String & first_delimiter, const String & second_delimiter);

/// Same as above but includes quotes in the result if any.
String readCSVFieldWithTwoPossibleDelimiters(PeekableReadBuffer & buf, const CSVFormatSettings & settings, const String & first_delimiter, const String & second_delimiter);

/// Read and append result to array of characters.
template <typename Vector>
void readStringInto(Vector & s, ReadBuffer & buf);

template <typename Vector>
void readNullTerminated(Vector & s, ReadBuffer & buf);

template <typename Vector, bool support_crlf>
void readEscapedStringInto(Vector & s, ReadBuffer & buf);

template <bool enable_sql_style_quoting, typename Vector>
void readQuotedStringInto(Vector & s, ReadBuffer & buf);

template <bool enable_sql_style_quoting, typename Vector>
void readDoubleQuotedStringInto(Vector & s, ReadBuffer & buf);

template <bool enable_sql_style_quoting, typename Vector>
void readBackQuotedStringInto(Vector & s, ReadBuffer & buf);

template <typename Vector>
void readStringUntilEOFInto(Vector & s, ReadBuffer & buf);

template <typename Vector, bool include_quotes = false, bool allow_throw = true>
void readCSVStringInto(Vector & s, ReadBuffer & buf, const CSVFormatSettings & settings);

/// ReturnType is either bool or void. If bool, the function will return false instead of throwing an exception.
template <typename Vector, typename ReturnType = void>
ReturnType readJSONStringInto(Vector & s, ReadBuffer & buf, const JSONFormatSettings & settings);

template <typename Vector>
bool tryReadJSONStringInto(Vector & s, ReadBuffer & buf, const JSONFormatSettings & settings)
{
    return readJSONStringInto<Vector, bool>(s, buf, settings);
}

template <bool enable_sql_style_quoting, typename Vector>
bool tryReadQuotedStringInto(Vector & s, ReadBuffer & buf);

/// Reads chunk of data between {} in that way,
/// that it has balanced parentheses sequence of {}.
/// So, it may form a JSON object, but it can be incorrenct.
template <typename Vector, typename ReturnType = void>
ReturnType readJSONObjectPossiblyInvalid(Vector & s, ReadBuffer & buf);

template <typename Vector, typename ReturnType = void>
ReturnType readJSONArrayInto(Vector & s, ReadBuffer & buf);

/// Similar to readJSONObjectPossiblyInvalid but avoids copying the data if JSON object fits into current read buffer
/// If copying is unavoidable, it copies data into provided object_buffer and returns string_view to it.
std::string_view readJSONObjectAsViewPossiblyInvalid(ReadBuffer & buf, String & object_buffer, size_t max_size = 0);

template <typename Vector>
void readStringUntilWhitespaceInto(Vector & s, ReadBuffer & buf);

template <typename Vector>
void readStringUntilNewlineInto(Vector & s, ReadBuffer & buf);

/// This could be used as template parameter for functions above, if you want to just skip data.
struct NullOutput
{
    void append(const char *, size_t) {}
    void append(const char *) {}
    void append(const char *, const char *) {}
    void push_back(char) {} /// NOLINT
    [[nodiscard]] size_t size() const { return 0; }
};

template <typename ReturnType>
ReturnType readDateTextFallback(LocalDate & date, ReadBuffer & buf, const char * allowed_delimiters);

inline bool isSymbolIn(char symbol, const char * symbols)
{
    if (symbols == nullptr)
        return true;

    const char * pos = symbols;
    while (*pos)
    {
        if (*pos == symbol)
            return true;
        ++pos;
    }
    return false;
}

/// In YYYY-MM-DD format.
/// For convenience, Month and Day parts can have single digit instead of two digits.
/// Any separators other than '-' are supported.
template <typename ReturnType = void>
inline ReturnType readDateTextImpl(LocalDate & date, ReadBuffer & buf, const char * allowed_delimiters = nullptr)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    /// Optimistic path, when whole value is in buffer.
    if (!buf.eof() && buf.buffer().end() - buf.position() >= 10)
    {
        char * pos = buf.position();

        auto error = [&]
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATE, "Cannot parse date here: {}", String(buf.position(), 10));
            return ReturnType(false);
        };

        /// YYYY-MM-DD
        /// YYYY-MM-D
        /// YYYY-M-DD
        /// YYYY-M-D
        /// YYYYMMDD

        /// The delimiters can be arbitrary characters, like YYYY/MM!DD, but obviously not digits.

        if (!isNumericASCII(pos[0]) || !isNumericASCII(pos[1]) || !isNumericASCII(pos[2]) || !isNumericASCII(pos[3]))
            return error();

        UInt16 year = (pos[0] - '0') * 1000 + (pos[1] - '0') * 100 + (pos[2] - '0') * 10 + (pos[3] - '0');
        UInt8 month = 0;
        UInt8 day = 0;
        pos += 5;

        if (isNumericASCII(pos[-1]))
        {
            /// YYYYMMDD
            if (!isNumericASCII(pos[0]) || !isNumericASCII(pos[1]) || !isNumericASCII(pos[2]))
                return error();

            month = (pos[-1] - '0') * 10 + (pos[0] - '0');
            day = (pos[1] - '0') * 10 + (pos[2] - '0');
            pos += 3;
        }
        else
        {
            if (!isSymbolIn(pos[-1], allowed_delimiters))
                return error();

            if (!isNumericASCII(pos[0]))
                return error();

            month = pos[0] - '0';
            if (isNumericASCII(pos[1]))
            {
                month = static_cast<UInt8>(month * 10 + pos[1] - '0');
                pos += 3;
            }
            else
                pos += 2;

            if (isNumericASCII(pos[-1]) || !isNumericASCII(pos[0]))
                return error();

            if (!isSymbolIn(pos[-1], allowed_delimiters))
                return error();

            day = pos[0] - '0';
            if (isNumericASCII(pos[1]))
            {
                day = static_cast<UInt8>(day * 10 + pos[1] - '0');
                pos += 2;
            }
            else
                pos += 1;
        }

        buf.position() = pos;
        date = LocalDate(year, month, day);
        return ReturnType(true);
    }
    return readDateTextFallback<ReturnType>(date, buf, allowed_delimiters);
}

inline void convertToDayNum(DayNum & date, ExtendedDayNum & from)
{
    if (from < 0) [[unlikely]]
        date = 0;
    else if (from > 0xFFFF) [[unlikely]]
        date = 0xFFFF;
    else
        date = static_cast<UInt16>(from);
}

inline bool tryToConvertToDayNum(DayNum & date, ExtendedDayNum & from)
{
    if (from < 0 || from > 0xFFFF) [[unlikely]]
        return false;

    date = static_cast<UInt16>(from);
    return true;
}

template <typename ReturnType = void>
inline ReturnType readDateTextImpl(DayNum & date, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_delimiters = nullptr, bool saturate_on_overflow = true)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    LocalDate local_date;

    if constexpr (throw_exception)
        readDateTextImpl<ReturnType>(local_date, buf, allowed_delimiters);
    else if (!readDateTextImpl<ReturnType>(local_date, buf, allowed_delimiters))
        return false;

    if (saturate_on_overflow)
    {
        /// Use saturating versions - makeDayNum saturates out-of-range years, convertToDayNum saturates to 0 or 0xFFFF
        ExtendedDayNum ret = makeDayNum(date_lut, local_date.year(), local_date.month(), local_date.day());
        convertToDayNum(date, ret);
        return ReturnType(true);
    }

    auto ret = tryToMakeDayNum(date_lut, local_date.year(), local_date.month(), local_date.day());
    if (!ret)
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATE, "Cannot parse date");
        else
            return false;
    }

    if (!tryToConvertToDayNum(date, *ret))
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", ret->toUnderType());
        else
            return false;
    }

    return ReturnType(true);
}

template <typename ReturnType = void>
inline ReturnType readDateTextImpl(ExtendedDayNum & date, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_delimiters = nullptr, bool saturate_on_overflow = true)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    LocalDate local_date;

    if constexpr (throw_exception)
        readDateTextImpl<ReturnType>(local_date, buf, allowed_delimiters);
    else if (!readDateTextImpl<ReturnType>(local_date, buf, allowed_delimiters))
        return false;

    if (!saturate_on_overflow)
    {
        /// Every four-digit year fits into Date32, so only a calendar-invalid date can fail here
        auto ret = tryToMakeDayNum(date_lut, local_date.year(), local_date.month(), local_date.day());
        if (!ret)
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATE, "Cannot parse date");
            else
                return false;
        }

        date = *ret;
        return ReturnType(true);
    }

    /// A calendar-invalid date (e.g. month 13) yields 1900-01-01 (-getDayNumOffsetEpoch(), -25567) for Date32 and 1970-01-01 for Date.
    date = makeDayNum(date_lut, local_date.year(), local_date.month(), local_date.day(), -static_cast<Int32>(getDayNumOffsetEpoch()));
    return ReturnType(true);
}


inline void readDateText(LocalDate & date, ReadBuffer & buf)
{
    readDateTextImpl<void>(date, buf);
}

inline void readDateText(DayNum & date, ReadBuffer & buf, const DateLUTImpl & date_lut = DateLUT::instance(), bool saturate_on_overflow = true)
{
    readDateTextImpl<void>(date, buf, date_lut, nullptr, saturate_on_overflow);
}

inline void readDateText(ExtendedDayNum & date, ReadBuffer & buf, const DateLUTImpl & date_lut = DateLUT::instance(), bool saturate_on_overflow = true)
{
    readDateTextImpl<void>(date, buf, date_lut, nullptr, saturate_on_overflow);
}

inline bool tryReadDateText(LocalDate & date, ReadBuffer & buf, const char * allowed_delimiters = nullptr)
{
    return readDateTextImpl<bool>(date, buf, allowed_delimiters);
}

inline bool tryReadDateText(DayNum & date, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), const char * allowed_delimiters = nullptr, bool saturate_on_overflow = true)
{
    return readDateTextImpl<bool>(date, buf, time_zone, allowed_delimiters, saturate_on_overflow);
}

inline bool tryReadDateText(ExtendedDayNum & date, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), const char * allowed_delimiters = nullptr, bool saturate_on_overflow = true)
{
    return readDateTextImpl<bool>(date, buf, time_zone, allowed_delimiters, saturate_on_overflow);
}

UUID parseUUID(std::span<const UInt8> src);
bool tryParseUUID(std::span<const UInt8> src, UUID & uuid);

template <typename ReturnType = void>
inline ReturnType readUUIDTextImpl(UUID & uuid, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    char s[36];
    size_t size = buf.read(s, 32);

    if (size == 32)
    {
        if (s[8] == '-')
        {
            size += buf.read(&s[32], 4);

            if (size != 36)
            {
                s[std::min(size, size_t(35))] = 0;

                if constexpr (throw_exception)
                {
                    throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Cannot parse uuid {}", s);
                }
                else
                {
                    return ReturnType(false);
                }
            }
        }

        if constexpr (throw_exception)
        {
            uuid = parseUUID({reinterpret_cast<const UInt8 *>(s), size});
        }
        else
        {
            if (!tryParseUUID({reinterpret_cast<const UInt8 *>(s), size}, uuid))
                return ReturnType(false);
        }
        return ReturnType(true);
    }

    s[std::min(size, size_t(35))] = 0;

    if constexpr (throw_exception)
    {
        throw Exception(ErrorCodes::CANNOT_PARSE_UUID, "Cannot parse uuid {}", s);
    }
    else
    {
        return ReturnType(false);
    }
}

inline void readUUIDText(UUID & uuid, ReadBuffer & buf)
{
    readUUIDTextImpl<void>(uuid, buf);
}

inline bool tryReadUUIDText(UUID & uuid, ReadBuffer & buf)
{
    return readUUIDTextImpl<bool>(uuid, buf);
}

template <typename ReturnType = void>
inline ReturnType readIPv4TextImpl(IPv4 & ip, ReadBuffer & buf)
{
    if (parseIPv4(buf.position(), [&buf]{ return buf.eof(); }, reinterpret_cast<unsigned char *>(&ip.toUnderType())))
        return ReturnType(true);

    if constexpr (std::is_same_v<ReturnType, void>)
        throw Exception(ErrorCodes::CANNOT_PARSE_IPV4, "Cannot parse IPv4 {}", std::string_view(buf.position(), std::min(buf.available(), 15uz))); /// 15 = max IPv4 address length
    else
        return ReturnType(false);
}

inline void readIPv4Text(IPv4 & ip, ReadBuffer & buf)
{
    readIPv4TextImpl<void>(ip, buf);
}

inline bool tryReadIPv4Text(IPv4 & ip, ReadBuffer & buf)
{
    return readIPv4TextImpl<bool>(ip, buf);
}

template <typename ReturnType = void>
inline ReturnType readIPv6TextImpl(IPv6 & ip, ReadBuffer & buf)
{
    if (parseIPv6orIPv4(buf.position(), [&buf](){ return buf.eof(); }, reinterpret_cast<unsigned char *>(ip.toUnderType().items)))
        return ReturnType(true);

    if constexpr (std::is_same_v<ReturnType, void>)
        throw Exception(ErrorCodes::CANNOT_PARSE_IPV6, "Cannot parse IPv6 {}", std::string_view(buf.position(), std::min(buf.available(), 45uz))); /// 45 = max IPv6 address length
                                                                                                                                                   /// https://stackoverflow.com/a/166157
    else
        return ReturnType(false);
}

inline void readIPv6Text(IPv6 & ip, ReadBuffer & buf)
{
    readIPv6TextImpl<void>(ip, buf);
}

inline bool tryReadIPv6Text(IPv6 & ip, ReadBuffer & buf)
{
    return readIPv6TextImpl<bool>(ip, buf);
}

template <typename T>
inline T parse(const char * data, size_t size);

template <typename T>
inline T parseWithoutAssertEOF(const char * data, size_t size);

template <typename T>
inline T parseFromString(std::string_view str)
{
    return parse<T>(str.data(), str.size());
}

template <typename T>
inline T parseFromStringWithoutAssertEOF(std::string_view str)
{
    return parseWithoutAssertEOF<T>(str.data(), str.size());
}

/// A digit-only timestamp is read as a plain integer, so its range has to be checked separately
template <typename ReturnType, bool dt64_mode>
inline ReturnType checkParsedDateTimeRange(time_t datetime, bool saturate_on_overflow)
{
    if constexpr (!dt64_mode)
    {
        if (!saturate_on_overflow && (datetime < 0 || datetime > static_cast<Int64>(UINT32_MAX)))
        {
            if constexpr (std::is_same_v<ReturnType, void>)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", datetime);
            else
                return false;
        }
    }
    return ReturnType(true);
}

template <typename ReturnType = void, bool t64_mode = false>
ReturnType readTimeTextFallback(time_t & time, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr);

/// While disambiguating a small decimal unix timestamp (e.g. 1234.5) from a YYYY-MM-DD date,
/// `readDateTimeTextFallback` may consume the dot and up to two fractional digits from the buffer.
/// They are passed to the DateTime64 parsing code through this struct.
struct DateTimeFractionPrefix
{
    bool has_fraction = false;
    UInt8 count = 0;
    char digits[2]{};
};

template <typename ReturnType = void, bool dt64_mode = false>
ReturnType readDateTimeTextFallback(time_t & datetime, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr, bool saturate_on_overflow = true, DateTimeFractionPrefix * fraction_prefix = nullptr);

/** In YYYY-MM-DD hh:mm:ss or YYYY-MM-DD format, according to specified time zone.
  * As an exception, also supported parsing of unix timestamp in form of decimal number.
  */
template <typename ReturnType = void, bool dt64_mode = false>
inline ReturnType readDateTimeTextImpl(time_t & datetime, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr, bool saturate_on_overflow = true, DateTimeFractionPrefix * fraction_prefix = nullptr)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if constexpr (!dt64_mode)
    {
        if (!buf.eof() && !isNumericASCII(*buf.position()))
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse datetime");
            else
                return false;
        }
    }

    /// Optimistic path, when whole value is in buffer.
    const char * s = buf.position();

    /// YYYY-MM-DD hh:mm:ss
    static constexpr auto date_time_broken_down_length = 19;
    /// YYYY-MM-DD
    static constexpr auto date_broken_down_length = 10;

    /// If the buffer does not contain a whole broken-down date and time, the value may still continue
    /// beyond the end of the current buffer (e.g. it is read from a stream and is split between two
    /// buffers), so parse it character by character.
    /// Compare lengths as integers; forming `s + date_time_broken_down_length` when fewer bytes remain
    /// would create a pointer more than one past the buffer (undefined behavior) for short/split inputs.
    if (buf.buffer().end() - s < date_time_broken_down_length)
        return readDateTimeTextFallback<ReturnType, dt64_mode>(datetime, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters, saturate_on_overflow, fraction_prefix);

    /// In DateTime64 mode a value like ".5" or "-.5" has no integer part: the whole part is zero and the
    /// caller reads the fraction. Handle it before the date/integer classification below, because zero
    /// padding (FixedString) or a long fractional tail can make s[4] == s[7] look like a date delimiter,
    /// which the fallback avoids but this optimistic path would otherwise reject.
    if constexpr (dt64_mode)
    {
        /// Require a digit after the dot so a bare "."/"+."/"-." is not accepted as the epoch.
        if ((s[0] == '.' && isNumericASCII(s[1]))
            || ((s[0] == '-' || s[0] == '+') && s[1] == '.' && isNumericASCII(s[2])))
        {
            if (s[0] == '-' || s[0] == '+')
                ++buf.position();
            datetime = 0;
            return ReturnType(true);
        }
    }

    /// Mirror the fallback: only the YYYY-MM-DD layout with a plausible date delimiter (the same one at
    /// positions 4 and 7) starts a broken-down date. A field delimiter such as a tab must not be treated as
    /// a date separator, and the digits must be checked too, otherwise a small decimal timestamp followed by
    /// another field (e.g. '1234.5<TAB>.25') would be parsed across the following columns.
    /// ':' is accepted too, because schema inference (`tryInferDateTime`) infers such values as dates,
    /// and reading them must succeed as well.
    const bool may_be_date = s[4] == '-' || s[4] == '/' || s[4] == '.' || s[4] == ':'
        || (allowed_date_delimiters != nullptr && isSymbolIn(s[4], allowed_date_delimiters));
    const bool is_date_layout = may_be_date && s[4] == s[7]
        && isNumericASCII(s[0]) && isNumericASCII(s[1]) && isNumericASCII(s[2]) && isNumericASCII(s[3])
        && isNumericASCII(s[5]) && isNumericASCII(s[6]) && isNumericASCII(s[8]) && isNumericASCII(s[9]);
    if (!is_date_layout)
    {
        /// Not a YYYY-MM-DD date, so it is a unix timestamp, possibly with a fractional part that is handled by the caller.

        /// A value that starts with a character that can be neither a date nor a timestamp is an error.
        /// Do not leave zero (as readIntText would), because not every caller checks that the buffer
        /// was fully consumed, and would silently turn garbage into the unix epoch
        /// (e.g. the `timestamp` function or the binary formats).
        if (!isNumericASCII(s[0]) && s[0] != '-' && s[0] != '+')
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
            else
                return ReturnType(false);
        }

        if constexpr (!dt64_mode)
        {
            /// For plain DateTime, only a unix timestamp of at least 5 digits is accepted; a shorter
            /// bare number like '2018' stays invalid (it is neither a plausible timestamp nor a date).
            /// Short values are meaningful only for DateTime64, where a small decimal timestamp like
            /// 1234.5 is valid; this rule matches the fallback.
            /// When the fifth character after the optional sign is a digit, the value is not a bare short
            /// number: the digit run was interrupted by other characters (e.g. '01-02-2020 20:00:00').
            /// Parse the numeric prefix and let the caller report the trailing characters, so that a cast
            /// produces the usual "syntax error at position" message with the whole value in it.
            const char * digits_begin = s + (isNumericASCII(s[0]) ? 0 : 1);
            const char * digit_pos = digits_begin;
            /// The buffer holds at least 19 characters here, so a digit run shorter than 5 has really ended.
            while (digit_pos < digits_begin + 5 && isNumericASCII(*digit_pos))
                ++digit_pos;

            if (digit_pos - digits_begin < 5 && !isNumericASCII(digits_begin[4]))
            {
                if constexpr (throw_exception)
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime");
                else
                    return ReturnType(false);
            }
        }

        /// Why not `readIntTextUnsafe`? Because that reader cannot check for overflow.
        if constexpr (throw_exception)
            readIntTextImpl<time_t, ReturnType, ReadIntTextCheckOverflow::CHECK_OVERFLOW>(datetime, buf);
        else if (!readIntTextImpl<time_t, ReturnType, ReadIntTextCheckOverflow::CHECK_OVERFLOW>(datetime, buf))
            return false;

        return checkParsedDateTimeRange<ReturnType, dt64_mode>(datetime, saturate_on_overflow);
    }

    if constexpr (!throw_exception)
    {
        if (!isNumericASCII(s[0]) || !isNumericASCII(s[1]) || !isNumericASCII(s[2]) || !isNumericASCII(s[3])
            || !isNumericASCII(s[5]) || !isNumericASCII(s[6]) || !isNumericASCII(s[8]) || !isNumericASCII(s[9]))
            return ReturnType(false);

        if (!isSymbolIn(s[4], allowed_date_delimiters) || !isSymbolIn(s[7], allowed_date_delimiters))
            return ReturnType(false);
    }

    UInt16 year = (s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0');
    UInt8 month = (s[5] - '0') * 10 + (s[6] - '0');
    UInt8 day = (s[8] - '0') * 10 + (s[9] - '0');
    UInt8 hour = 0;
    UInt8 minute = 0;
    UInt8 second = 0;

    UInt8 bytes_read = date_broken_down_length;

    /// Simply determine whether it is YYYY-MM-DD hh:mm:ss or YYYY-MM-DD by the content of the tenth character in an optimistic scenario
    if (s[10] == ' ' || s[10] == 'T')
    {
        if constexpr (!throw_exception)
        {
            if (!isNumericASCII(s[11]) || !isNumericASCII(s[12]) || !isNumericASCII(s[14]) || !isNumericASCII(s[15])
                || !isNumericASCII(s[17]) || !isNumericASCII(s[18]))
                return ReturnType(false);

            if (!isSymbolIn(s[13], allowed_time_delimiters) || !isSymbolIn(s[16], allowed_time_delimiters))
                return ReturnType(false);
        }

        hour = (s[11] - '0') * 10 + (s[12] - '0');
        minute = (s[14] - '0') * 10 + (s[15] - '0');
        second = (s[17] - '0') * 10 + (s[18] - '0');

        bytes_read += date_time_broken_down_length - date_broken_down_length;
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
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse datetime");
            else
                return false;
        }

        /// For usual DateTime check if value is within supported range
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

    buf.position() += bytes_read;
    return ReturnType(true);
}

template <typename ReturnType = void, bool t64_mode = false>
inline ReturnType readTimeTextImpl(time_t & time, ReadBuffer & buf, const DateLUTImpl & date_lut,
                                    const char * allowed_date_delimiters = nullptr,
                                    const char * allowed_time_delimiters = nullptr);

/// The value is cut off by the end of the buffer, so copy it and parse the copy. Out of line to keep the in-buffer path small.
template <typename ReturnType, bool t64_mode>
NO_INLINE ReturnType readTimeTextSplit(time_t & time, ReadBuffer & buf, int negative_multiplier, const DateLUTImpl & date_lut,
                             const char * allowed_date_delimiters, const char * allowed_time_delimiters)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    /// Look ahead past the buffer end, then consume only what the value takes, as if it were all in the buffer.
    if (auto * peekable = dynamic_cast<PeekableReadBuffer *>(&buf))
    {
        PeekableReadBufferCheckpoint checkpoint(*peekable);
        char lookahead[9];
        size_t lookahead_size = 0;
        while (lookahead_size < sizeof(lookahead) && !peekable->eof()
            && (isNumericASCII(*peekable->position()) || isSymbolIn(*peekable->position(), allowed_time_delimiters)))
        {
            lookahead[lookahead_size] = *peekable->position();
            ++lookahead_size;
            ++peekable->position();
        }
        peekable->rollbackToCheckpoint();

        ReadBufferFromMemory lookahead_buf(lookahead, lookahead_size);
        if constexpr (throw_exception)
            readTimeTextImpl<ReturnType, t64_mode>(time, lookahead_buf, date_lut, allowed_date_delimiters, allowed_time_delimiters);
        else if (!readTimeTextImpl<ReturnType, t64_mode>(time, lookahead_buf, date_lut, allowed_date_delimiters, allowed_time_delimiters))
            return false;

        peekable->ignore(lookahead_buf.position() - lookahead);
        time *= negative_multiplier;
        return ReturnType(true);
    }

    /// hhh:mm:ss. Copy at most this, so a field delimiter after the value (like ':' in CustomSeparated) is left unread.
    char token[9];
    size_t token_size = 0;
    auto copy_digits = [&](size_t max_digits)
    {
        for (size_t i = 0; i < max_digits && !buf.eof() && isNumericASCII(*buf.position()); ++i)
        {
            token[token_size] = *buf.position();
            ++token_size;
            ++buf.position();
        }
    };

    copy_digits(3);
    for (size_t group = 0; group < 2 && !buf.eof() && isSymbolIn(*buf.position(), allowed_time_delimiters); ++group)
    {
        /// Take the delimiter only if two digits follow it. If they are past the end of the buffer, assume they are digits.
        const char * pos = buf.position();
        const char * end = buf.buffer().end();
        if ((pos + 1 < end && !isNumericASCII(pos[1])) || (end - pos > 2 && !isNumericASCII(pos[2])))
            break;

        token[token_size] = *pos;
        ++token_size;
        ++buf.position();
        copy_digits(2);
    }

    ReadBufferFromMemory token_buf(token, token_size);
    if constexpr (throw_exception)
        readTimeTextImpl<ReturnType, t64_mode>(time, token_buf, date_lut, allowed_date_delimiters, allowed_time_delimiters);
    else if (!readTimeTextImpl<ReturnType, t64_mode>(time, token_buf, date_lut, allowed_date_delimiters, allowed_time_delimiters))
        return false;

    if (token_buf.position() != token + token_size)
    {
        /// Otherwise the Time64 caller reads the fraction after the failed value, as for -.5
        while (!buf.eof() && *buf.position() == '.')
            ++buf.position();

        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time {}", std::string_view(token, token_size));
        else
            return false;
    }

    time *= negative_multiplier;
    return ReturnType(true);
}

/** In hhh:mm:ss format, according to specified time zone.
  * As an exception, also supported parsing of unix timestamp in form of decimal number.
  */
template <typename ReturnType, bool t64_mode>
inline ReturnType readTimeTextImpl(time_t & time, ReadBuffer & buf, const DateLUTImpl & date_lut,
                                    const char * allowed_date_delimiters,
                                    const char * allowed_time_delimiters)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (!allowed_time_delimiters)
        allowed_time_delimiters = ":";

    time = 0;

    if (buf.eof())
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse time from empty string");
        else
            return false;
    }

    /// check first character validity
    if constexpr (!t64_mode)
    {
        if (!isNumericASCII(*buf.position()) && *buf.position() != '-')
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse time: invalid first character");
            else
                return false;
        }
    }

    int negative_multiplier = 1;
    if (*buf.position() == '-')
    {
        negative_multiplier = -1;
        ++buf.position();

        /// Check if we have data after the minus sign
        if (buf.eof())
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse time: unexpected end after minus sign");
            else
                return false;
        }

        // after minus sign, we must have a numeric character
        if (!isNumericASCII(*buf.position()))
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse time: non-numeric character after minus sign");
            else
                return false;
        }
    }

    /// Optimistic path, when whole value is in buffer.
    const char * s = buf.position();
    const char * buf_end = buf.buffer().end();

    /// A value can be split only by the end of a buffer that has at most hhh:mm:ss left. In-memory buffers hold the whole value.
    if (buf_end - s <= 9 && !buf.isMemoryBuffer())
    {
        const char * token_end = s;
        while (token_end < buf_end && (isNumericASCII(*token_end) || isSymbolIn(*token_end, allowed_time_delimiters)))
            ++token_end;

        if (token_end == buf_end)
            return readTimeTextSplit<ReturnType, t64_mode>(time, buf, negative_multiplier, date_lut, allowed_date_delimiters, allowed_time_delimiters);
    }

    // Additional safety check for buffer boundaries
    size_t available_bytes = buf_end - s;

    // For time-only formats, we need sufficient bytes available
    // - hh:mm:ss needs 8 characters
    // - h:mm:ss needs 7 characters
    // - hhh:mm:ss needs 9 characters

    if (available_bytes > 0) // Always try optimistic path if we have some bytes
    {
        uint64_t hour = 0;
        UInt8 minute = 0;
        UInt8 second = 0;

        // try to handle various time formats
        // HHH:MM:SS
        if (available_bytes >= 9 && isNumericASCII(s[0]) && isNumericASCII(s[1]) && isNumericASCII(s[2]) &&
            isSymbolIn(s[3], allowed_time_delimiters) &&
            isNumericASCII(s[4]) && isNumericASCII(s[5]) &&
            isSymbolIn(s[6], allowed_time_delimiters) &&
            isNumericASCII(s[7]) && isNumericASCII(s[8]))
        {
            hour = (s[0] - '0') * 100 + (s[1] - '0') * 10 + (s[2] - '0');
            minute = (s[4] - '0') * 10 + (s[5] - '0');
            second = (s[7] - '0') * 10 + (s[8] - '0');

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 9;

            return ReturnType(true);
        }
        // HH:MM:SS
        else if (available_bytes >= 8 && isNumericASCII(s[0]) && isNumericASCII(s[1]) &&
                 isSymbolIn(s[2], allowed_time_delimiters) &&
                 isNumericASCII(s[3]) && isNumericASCII(s[4]) &&
                 isSymbolIn(s[5], allowed_time_delimiters) &&
                 isNumericASCII(s[6]) && isNumericASCII(s[7]))
        {
            hour = (s[0] - '0') * 10 + (s[1] - '0');
            minute = (s[3] - '0') * 10 + (s[4] - '0');
            second = (s[6] - '0') * 10 + (s[7] - '0');

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 8;

            return ReturnType(true);
        }
        // H:MM:SS
        else if (available_bytes >= 7 && isNumericASCII(s[0]) &&
                 isSymbolIn(s[1], allowed_time_delimiters) &&
                 isNumericASCII(s[2]) && isNumericASCII(s[3]) &&
                 isSymbolIn(s[4], allowed_time_delimiters) &&
                 isNumericASCII(s[5]) && isNumericASCII(s[6]))
        {
            hour = (s[0] - '0');
            minute = (s[2] - '0') * 10 + (s[3] - '0');
            second = (s[5] - '0') * 10 + (s[6] - '0');

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 7;

            return ReturnType(true);
        }
        // MM:SS
        else if (available_bytes >= 5 && isNumericASCII(s[0]) && isNumericASCII(s[1]) &&
                 isSymbolIn(s[2], allowed_time_delimiters) &&
                 isNumericASCII(s[3]) && isNumericASCII(s[4]))
        {
            hour = 0;
            minute = (s[0] - '0') * 10 + (s[1] - '0');
            second = (s[3] - '0') * 10 + (s[4] - '0');

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 5;

            return ReturnType(true);
        }
        // M:SS
        else if (available_bytes >= 4 && isNumericASCII(s[0]) &&
                 isSymbolIn(s[1], allowed_time_delimiters) &&
                 isNumericASCII(s[2]) && isNumericASCII(s[3]))
        {
            hour = 0;
            minute = s[0] - '0';
            second = (s[2] - '0') * 10 + (s[3] - '0');

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 4;

            return ReturnType(true);
        }
        // SS
        else if (available_bytes >= 2 && isNumericASCII(s[0]) && isNumericASCII(s[1]))
        {
            hour = 0;
            minute = 0;
            second = (s[0] - '0') * 10 + (s[1] - '0');

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 2;

            return ReturnType(true);
        }
        // S
        else if (available_bytes >= 1 && isNumericASCII(s[0]))
        {
            hour = 0;
            minute = 0;
            second = s[0] - '0';

            time = makeTime(date_lut, hour, minute, second) * negative_multiplier;
            buf.position() += 1;

            return ReturnType(true);
        }
        return readIntTextImpl<time_t, ReturnType, ReadIntTextCheckOverflow::CHECK_OVERFLOW>(time, buf);
    }
    return readTimeTextFallback<ReturnType, t64_mode>(time, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters);
}

template <typename ReturnType>
inline ReturnType readDateTimeTextImpl(DateTime64 & datetime64, UInt32 scale, ReadBuffer & buf, const DateLUTImpl & date_lut, const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr, bool saturate_on_overflow = true)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    time_t whole = 0;
    bool is_negative_timestamp = (!buf.eof() && *buf.position() == '-');
    bool is_empty = buf.eof();
    DateTimeFractionPrefix fraction_prefix;
    bool consumed_trailing_dot = false;

    /// A value with no integer digits, like ".5" or "-.5", is handled by both the optimistic path and the
    /// fallback of the whole part parser, so any exception from it is a real parse error and propagates.
    /// It must not be recovered from at a dot: the fallback can consume a date-shaped prefix across a
    /// buffer refill and fail at a later dot (e.g. '1234.56..78' or '2025-01-.5'), and accepting the rest
    /// as a fraction would turn a malformed value into an unrelated timestamp depending on read boundaries.
    if (!is_empty)
    {
        if constexpr (throw_exception)
        {
            readDateTimeTextImpl<ReturnType, true>(whole, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters, saturate_on_overflow, &fraction_prefix);
        }
        else
        {
            if (!readDateTimeTextImpl<ReturnType, true>(whole, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters, saturate_on_overflow, &fraction_prefix))
                return ReturnType(false);
        }
    }

    int negative_fraction_multiplier = 1;

    DB::DecimalUtils::DecimalComponents<DateTime64> components{static_cast<DateTime64::NativeType>(whole), 0};

    /// A fractional separator must be followed by at least one digit: a bare '.', like in '1234.' or
    /// '2025-01-02 03:04:05.', must not become zero subseconds. When the character after an unconsumed dot
    /// is available in the buffer and is not a digit, leave the dot unread, so the caller reports it as
    /// trailing characters, the same as for any other unexpected character after the value.
    bool has_unconsumed_dot = !fraction_prefix.has_fraction && !consumed_trailing_dot && !buf.eof() && *buf.position() == '.';
    bool left_bare_dot = false;
    if (has_unconsumed_dot && buf.position() + 1 < buf.buffer().end() && !isNumericASCII(buf.position()[1]))
    {
        has_unconsumed_dot = false;
        left_bare_dot = true;
    }
    else if (has_unconsumed_dot && buf.position() + 1 == buf.buffer().end())
    {
        /// The dot is the last character in the buffer. It has to be consumed to look at the next one.
        ++buf.position();
        if (buf.eof() || !isNumericASCII(*buf.position()))
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime64: no digits after the fractional separator");
            else
                return ReturnType(false);
        }
        /// The dot is consumed now, so the fraction is read below.
        has_unconsumed_dot = false;
        consumed_trailing_dot = true;
    }

    if (fraction_prefix.has_fraction || consumed_trailing_dot || has_unconsumed_dot)
    {
        /// The dot has already been consumed when the fallback pre-read the fraction prefix
        /// or when it was the last character in the buffer.
        if (has_unconsumed_dot)
            ++buf.position();

        /// The fallback consumes the dot while probing for a date, so it may not have seen the next character.
        if (fraction_prefix.has_fraction && fraction_prefix.count == 0 && (buf.eof() || !isNumericASCII(*buf.position())))
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime64: no digits after the fractional separator");
            else
                return ReturnType(false);
        }

        /// Read digits, up to 'scale' positions, starting with the digits that were already consumed
        /// from the buffer while disambiguating the value from a YYYY-MM-DD date.
        size_t prefix_pos = 0;
        for (size_t i = 0; i < scale; ++i)
        {
            if (prefix_pos < fraction_prefix.count)
            {
                components.fractional *= 10;
                components.fractional += fraction_prefix.digits[prefix_pos] - '0';
                ++prefix_pos;
            }
            else if (!buf.eof() && isNumericASCII(*buf.position()))
            {
                components.fractional *= 10;
                components.fractional += *buf.position() - '0';
                ++buf.position();
            }
            else
            {
                /// Adjust to scale.
                components.fractional *= 10;
            }
        }

        /// Ignore digits that are out of precision.
        while (!buf.eof() && isNumericASCII(*buf.position()))
            ++buf.position();

        /// Fractional part (subseconds) is treated as positive by users, but represented as a negative number.
        /// E.g. `1925-12-12 13:14:15.123` is represented internally as timestamp `-1390214744.877`.
        /// Thus need to convert <negative_timestamp>.<fractional> to <negative_timestamp+1>.<1-0.<fractional>>
        /// Also, setting fractional part to be negative when whole is 0 results in wrong value, in this case multiply result by -1.
        if (!is_negative_timestamp && components.whole < 0 && components.fractional != 0)
        {
            const auto scale_multiplier = DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale);
            ++components.whole;
            components.fractional = scale_multiplier - components.fractional;
            if (!components.whole)
            {
                negative_fraction_multiplier = -1;
            }
        }

        /// A value in (-1, 0), e.g. `-0.1`, has a zero whole part, so its sign is lost in the components.
        /// Restore it the same way the Time64 path does.
        if (is_negative_timestamp && components.whole == 0 && components.fractional != 0)
            negative_fraction_multiplier = -1;
    }
    /// 253402300800 is the time_t value for 10000-01-01 UTC (a bit over the last year supported by DateTime64).
    /// A whole-seconds value at or above it cannot be a date (DateTime64 goes up to 9999), so it is interpreted
    /// as a Unix timestamp with subsecond precision already scaled to an integer.
    else if (!left_bare_dot && whole >= 253402300800LL)
    {
        /// Unix timestamp with subsecond precision, already scaled to integer.
        components.fractional =  components.whole % common::exp10_i32(scale);
        components.whole = components.whole / common::exp10_i32(scale);
    }

    bool is_ok = true;
    if constexpr (std::is_same_v<ReturnType, void>)
    {
        datetime64 = DecimalUtils::decimalFromComponents<DateTime64>(components, scale) * negative_fraction_multiplier;
    }
    else
    {
        is_ok = DecimalUtils::tryGetDecimalFromComponents<DateTime64>(components, scale, datetime64);
        if (is_ok)
            datetime64 *= negative_fraction_multiplier;
    }

    return ReturnType(is_ok);
}

template <typename ReturnType>
inline ReturnType readTimeTextImpl(Time64 & time64, UInt32 scale, ReadBuffer & buf,
                                  const DateLUTImpl & date_lut,
                                  const char * allowed_date_delimiters = nullptr,
                                  const char * allowed_time_delimiters = nullptr)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    time64 = Time64(0);
    time_t whole = 0;

    // check if buffer is empty
    if (buf.eof())
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time64 from empty string");
        else
            return ReturnType(false);
    }

    bool is_negative_timestamp = (*buf.position() == '-');

    // Check if input is a valid time string before proceeding
    if (!isNumericASCII(*buf.position()) && *buf.position() != '-')
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time64: string does not begin with a digit or minus sign");
        else
            return ReturnType(false);
    }

    // try to parse the whole part
    bool parse_success = false;
    if constexpr (throw_exception)
    {
        try
        {
            readTimeTextImpl<ReturnType, true>(whole, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters);
            parse_success = true;
        }
        catch (const DB::Exception & e)
        {
            /// A failed read cancels the buffer, and a canceled buffer cannot be read again.
            if (buf.isCanceled())
                throw;

            // Check if we can continue with fractional part parsing
            if (buf.eof() || *buf.position() != '.')
            {
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time64: {}", e.message());
            }
            // If there's a dot, we'll try to parse as decimal below
            parse_success = false;
        }
    }
    else
    {
        auto ok = readTimeTextImpl<ReturnType, true>(whole, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters);
        parse_success = ok;
        if (!ok && (buf.eof() || *buf.position() != '.'))
            return ReturnType(false);
    }

    int negative_fraction_multiplier = 1;

    DB::DecimalUtils::DecimalComponents<Time64> components{static_cast<Time64::NativeType>(whole), 0};

    /// parse fractional part if present
    if (!buf.eof() && *buf.position() == '.')
    {
        ++buf.position();

        /// Read digits, up to 'scale' positions.
        for (size_t i = 0; i < scale; ++i)
        {
            if (!buf.eof() && isNumericASCII(*buf.position()))
            {
                components.fractional *= 10;
                components.fractional += *buf.position() - '0';
                ++buf.position();
            }
            else
            {
                /// Adjust to scale.
                components.fractional *= 10;
            }
        }

        /// Ignore digits that are out of precision.
        while (!buf.eof() && isNumericASCII(*buf.position()))
            ++buf.position();

        /// Fractional part (subseconds) is treated as positive by users, but represented as a negative number.
        /// E.g. `hhh:mm:ss.123` is represented internally as timestamp `-<timestamp>.877` when timestamp is negative.
        /// Thus need to convert <negative_timestamp>.<fractional> to <negative_timestamp+1>.<1-0.<fractional>>
        /// Also, setting fractional part to be negative when whole is 0 results in wrong value, in this case multiply result by -1.
        if (!is_negative_timestamp && components.whole < 0 && components.fractional != 0)
        {
            const auto scale_multiplier = DecimalUtils::scaleMultiplier<Time64::NativeType>(scale);
            ++components.whole;
            components.fractional = scale_multiplier - components.fractional;
            if (!components.whole)
            {
                negative_fraction_multiplier = -1;
            }
        }

        if (is_negative_timestamp && components.whole == 0 && components.fractional != 0)
            negative_fraction_multiplier = -1;
    }
    /// prevent overflow (taken from DateTime)
    else if (parse_success && whole >= 10413792000LL)
    {
        /// Unix timestamp with subsecond precision, already scaled to integer.
        /// For disambiguation we support only time since 2001-09-09 01:46:40 UTC and less than 30 000 years in future.
        components.fractional = components.whole % common::exp10_i32(scale);
        components.whole = components.whole / common::exp10_i32(scale);
    }
    else if (!parse_success)
    {
        // If we couldn't parse anything, return error
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse Time64 value");
        else
            return ReturnType(false);
    }

    bool is_ok = true;
    if constexpr (std::is_same_v<ReturnType, void>)
    {
        time64 = DecimalUtils::decimalFromComponents<Time64>(components, scale) * negative_fraction_multiplier;
    }
    else
    {
        is_ok = DecimalUtils::tryGetDecimalFromComponents<Time64>(components, scale, time64);
        if (is_ok)
            time64 *= negative_fraction_multiplier;
    }

    return ReturnType(is_ok);
}

inline void readDateTimeText(time_t & datetime, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), bool saturate_on_overflow = true)
{
    readDateTimeTextImpl<void>(datetime, buf, time_zone, nullptr, nullptr, saturate_on_overflow);
}

inline void readTimeText(time_t & datetime, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance())
{
    readTimeTextImpl<void>(datetime, buf, time_zone);
}

inline void readDateTime64Text(DateTime64 & datetime64, UInt32 scale, ReadBuffer & buf, const DateLUTImpl & date_lut = DateLUT::instance())
{
    readDateTimeTextImpl<void>(datetime64, scale, buf, date_lut);
}

inline void readTime64Text(Time64 & time64, UInt32 scale, ReadBuffer & buf, const DateLUTImpl & date_lut = DateLUT::instance())
{
    readTimeTextImpl<void>(time64, scale, buf, date_lut);
}

inline bool tryReadTimeText(time_t & time, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr)
{
    return readTimeTextImpl<bool>(time, buf, time_zone, allowed_date_delimiters, allowed_time_delimiters);
}

inline bool tryReadDateTimeText(time_t & datetime, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr, bool saturate_on_overflow = true)
{
    return readDateTimeTextImpl<bool>(datetime, buf, time_zone, allowed_date_delimiters, allowed_time_delimiters, saturate_on_overflow);
}

inline bool tryReadDateTime64Text(DateTime64 & datetime64, UInt32 scale, ReadBuffer & buf, const DateLUTImpl & date_lut = DateLUT::instance(), const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr, bool saturate_on_overflow = true)
{
    return readDateTimeTextImpl<bool>(datetime64, scale, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters, saturate_on_overflow);
}

inline bool tryReadTime64Text(Time64 & time64, UInt32 scale, ReadBuffer & buf, const DateLUTImpl & date_lut = DateLUT::instance(), const char * allowed_date_delimiters = nullptr, const char * allowed_time_delimiters = nullptr)
{
    return readTimeTextImpl<bool>(time64, scale, buf, date_lut, allowed_date_delimiters, allowed_time_delimiters);
}

/// Whether the whole `text` is a `DateTime64` value, so that a conversion to `Date` can ignore its time of day.
bool isDateTimeText(std::string_view text);

/// Reading a `DateTime`/`DateTime64` column from an unquoted number in the `JSON`, `Values` and similar text
/// formats (see `SerializationDateTime`/`SerializationDateTime64`). The number is a Unix timestamp (seconds
/// since the epoch, with optional sub-second precision for `DateTime64`), consistent with `CAST`,
/// `toDateTime64` and the `Values` format. Parsing stops at the first character that is not part of the
/// number (e.g. the `,` or `}` following the value in JSON). The `AsRawValue` variants implement the legacy
/// behavior, where the number is the raw underlying value.
void readDateTimeAsNumber(time_t & x, ReadBuffer & buf, bool saturate_on_overflow = true);
bool tryReadDateTimeAsNumber(time_t & x, ReadBuffer & buf, bool saturate_on_overflow = true);
void readDateTimeAsRawValue(time_t & x, ReadBuffer & buf, bool saturate_on_overflow = true);
bool tryReadDateTimeAsRawValue(time_t & x, ReadBuffer & buf, bool saturate_on_overflow = true);

void readDateTime64AsNumber(DateTime64 & x, UInt32 scale, ReadBuffer & buf);
bool tryReadDateTime64AsNumber(DateTime64 & x, UInt32 scale, ReadBuffer & buf);
void readDateTime64AsRawValue(DateTime64 & x, ReadBuffer & buf);
bool tryReadDateTime64AsRawValue(DateTime64 & x, ReadBuffer & buf);

inline void readDateTimeText(LocalDateTime & datetime, ReadBuffer & buf)
{
    char s[10];
    size_t size = buf.read(s, 10);
    if (10 != size)
    {
        s[size] = 0;
        throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime {}", s);
    }

    datetime.year((s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0'));
    datetime.month((s[5] - '0') * 10 + (s[6] - '0'));
    datetime.day((s[8] - '0') * 10 + (s[9] - '0'));

    /// Allow to read Date as DateTime
    if (buf.eof() || !(*buf.position() == ' ' || *buf.position() == 'T'))
        return;

    ++buf.position();
    size = buf.read(s, 8);
    if (8 != size)
    {
        s[size] = 0;
        throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse time component of DateTime {}", s);
    }

    datetime.hour((s[0] - '0') * 10 + (s[1] - '0'));
    datetime.minute((s[3] - '0') * 10 + (s[4] - '0'));
    datetime.second((s[6] - '0') * 10 + (s[7] - '0'));
}

/// In h*:mm:ss format.
template <typename ReturnType = void>
inline ReturnType readTimeTextImpl(time_t & time, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    int16_t hours = 0;
    int16_t minutes = 0;
    int16_t seconds = 0;

    readIntText(hours, buf);

    int negative_multiplier = hours < 0 ? -1 : 1;

    // :mm:ss
    const size_t remaining_time_size = 6;

    char s[remaining_time_size];

    size_t size = buf.read(s, remaining_time_size);
    if (size != remaining_time_size)
    {
        s[size] = 0;

        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse DateTime {}", s);
        else
            return false;
    }

    minutes = (s[1] - '0') * 10 + (s[2] - '0');
    seconds = (s[4] - '0') * 10 + (s[5] - '0');

    time = hours * 3600 + (minutes * 60 + seconds) * negative_multiplier;

    return ReturnType(true);
}

template <typename ReturnType>
inline ReturnType readTimeTextImpl(Decimal64 & time64, UInt32 scale, ReadBuffer & buf)
{
    time_t whole = 0;
    if (!readTimeTextImpl<bool>(whole, buf))
    {
        return ReturnType(false);
    }

    DB::DecimalUtils::DecimalComponents<Decimal64> components{static_cast<Decimal64::NativeType>(whole), 0};

    if (!buf.eof() && *buf.position() == '.')
    {
        ++buf.position();

        /// Read digits, up to 'scale' positions.
        for (size_t i = 0; i < scale; ++i)
        {
            if (!buf.eof() && isNumericASCII(*buf.position()))
            {
                components.fractional *= 10;
                components.fractional += *buf.position() - '0';
                ++buf.position();
            }
            else
            {
                /// Adjust to scale.
                components.fractional *= 10;
            }
        }

        /// Ignore digits that are out of precision.
        while (!buf.eof() && isNumericASCII(*buf.position()))
            ++buf.position();
    }

    bool is_ok = true;
    if constexpr (std::is_same_v<ReturnType, void>)
    {
        time64 = DecimalUtils::decimalFromComponents<Decimal64>(components, scale);
    }
    else
    {
        is_ok = DecimalUtils::tryGetDecimalFromComponents<Decimal64>(components, scale, time64);
    }

    return ReturnType(is_ok);
}

inline void readTime64Text(Decimal64 & time64, UInt32 scale, ReadBuffer & buf)
{
    readTimeTextImpl<void>(time64, scale, buf);
}

/// Generic methods to read value in native binary format.
template <is_trivially_serializable T>
inline void readBinary(T & x, ReadBuffer & buf) { readPODBinary(x, buf); }

inline void readBinary(bool & x, ReadBuffer & buf)
{
    /// When deserializing a bool it might trigger UBSAN if the input is not 0 or 1, so it's better to treat it as an Int8
    static_assert(sizeof(bool) == sizeof(Int8));
    Int8 flag = 0;
    readBinary(flag, buf);
    x = (flag != 0);
}

inline void readBinary(String & x, ReadBuffer & buf) { readStringBinary(x, buf); }

inline void readBinary(UUID & x, ReadBuffer & buf)
{
    readUUIDBinary(x, buf);
}

inline void readBinary(CityHash_v1_0_2::uint128 & x, ReadBuffer & buf)
{
    readPODBinary(x.low64, buf);
    readPODBinary(x.high64, buf);
}

inline void readBinary(FramePointers & x, ReadBuffer & buf) { readPODBinary(x, buf); }

template <std::endian endian, typename T>
inline void readBinaryEndian(T & x, ReadBuffer & buf)
{
    readBinary(x, buf);
    transformEndianness<endian>(x);
}

template <typename T>
inline void readBinaryEndian(T & x, ReadBuffer & buf, std::endian endian)
{
    switch (endian)
    {
    case std::endian::little:
        readBinaryLittleEndian(x, buf);
        break;
    case std::endian::big:
        readBinaryBigEndian(x, buf);
        break;
    }
}

template <typename T>
inline void readBinaryLittleEndian(T & x, ReadBuffer & buf)
{
    readBinaryEndian<std::endian::little>(x, buf);
}

template <typename T>
inline void readBinaryBigEndian(T & x, ReadBuffer & buf)
{
    readBinaryEndian<std::endian::big>(x, buf);
}


/// Generic methods to read value in text tab-separated format.

inline void readText(is_integer auto & x, ReadBuffer & buf)
{
    if constexpr (std::is_same_v<decltype(x), bool &>)
        readBoolText(x, buf);
    else
        readIntText(x, buf);
}

inline bool tryReadText(is_integer auto & x, ReadBuffer & buf)
{
    return tryReadIntText(x, buf);
}

inline bool tryReadText(is_floating_point auto & x, ReadBuffer & buf)
{
    return tryReadFloatTextPrecise(x, buf);
}

inline bool tryReadText(UUID & x, ReadBuffer & buf) { return tryReadUUIDText(x, buf); }
inline bool tryReadText(IPv4 & x, ReadBuffer & buf) { return tryReadIPv4Text(x, buf); }
inline bool tryReadText(IPv6 & x, ReadBuffer & buf) { return tryReadIPv6Text(x, buf); }

template <typename T>
requires is_floating_point<T>
inline void readText(T & x, ReadBuffer & buf) { readFloatTextPrecise(x, buf); }

inline void readText(String & x, ReadBuffer & buf) { readEscapedString(x, buf); }

inline void readText(DayNum & x, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), bool saturate_on_overflow = true) { readDateText(x, buf, time_zone, saturate_on_overflow); }
inline bool tryReadText(DayNum & x, ReadBuffer & buf, const DateLUTImpl & time_zone = DateLUT::instance(), bool saturate_on_overflow = true) { return tryReadDateText(x, buf, time_zone, nullptr, saturate_on_overflow); }

inline void readText(LocalDate & x, ReadBuffer & buf) { readDateText(x, buf); }
inline bool tryReadText(LocalDate & x, ReadBuffer & buf) { return tryReadDateText(x, buf); }
inline void readText(LocalDateTime & x, ReadBuffer & buf) { readDateTimeText(x, buf); }
inline bool tryReadText(LocalDateTime & x, ReadBuffer & buf)
{
    time_t time = 0;
    if (!tryReadDateTimeText(time, buf))
        return false;
    x = LocalDateTime(time, DateLUT::instance());
    return true;
}

inline void readText(UUID & x, ReadBuffer & buf) { readUUIDText(x, buf); }
inline void readText(IPv4 & x, ReadBuffer & buf) { readIPv4Text(x, buf); }
inline void readText(IPv6 & x, ReadBuffer & buf) { readIPv6Text(x, buf); }

/// Generic methods to read value in text format,
///  possibly in single quotes (only for data types that use quotes in VALUES format of INSERT statement in SQL).
template <typename T>
requires is_arithmetic_v<T>
inline void readQuoted(T & x, ReadBuffer & buf) { readText(x, buf); }

template <typename T>
requires is_arithmetic_v<T>
inline void readQuoted(T & x, ReadBuffer & buf, const DateLUTImpl & time_zone) { readText(x, buf, time_zone); }

inline void readQuoted(String & x, ReadBuffer & buf) { readQuotedString(x, buf); }

inline void readQuoted(LocalDate & x, ReadBuffer & buf)
{
    assertChar('\'', buf);
    readDateText(x, buf);
    assertChar('\'', buf);
}

inline void readQuoted(LocalDateTime & x, ReadBuffer & buf)
{
    assertChar('\'', buf);
    readDateTimeText(x, buf);
    assertChar('\'', buf);
}

inline void readQuoted(UUID & x, ReadBuffer & buf)
{
    assertChar('\'', buf);
    readUUIDText(x, buf);
    assertChar('\'', buf);
}

inline void readQuoted(IPv4 & x, ReadBuffer & buf)
{
    assertChar('\'', buf);
    readIPv4Text(x, buf);
    assertChar('\'', buf);
}

inline void readQuoted(IPv6 & x, ReadBuffer & buf)
{
    assertChar('\'', buf);
    readIPv6Text(x, buf);
    assertChar('\'', buf);
}

/// Same as above, but in double quotes.
template <typename T>
requires is_arithmetic_v<T>
inline void readDoubleQuoted(T & x, ReadBuffer & buf) { readText(x, buf); }

template <typename T>
requires is_arithmetic_v<T>
inline void readDoubleQuoted(T & x, ReadBuffer & buf, const DateLUTImpl & time_zone) { readText(x, buf, time_zone); }

inline void readDoubleQuoted(String & x, ReadBuffer & buf) { readDoubleQuotedString(x, buf); }

inline void readDoubleQuoted(LocalDate & x, ReadBuffer & buf)
{
    assertChar('"', buf);
    readDateText(x, buf);
    assertChar('"', buf);
}

inline void readDoubleQuoted(LocalDateTime & x, ReadBuffer & buf)
{
    assertChar('"', buf);
    readDateTimeText(x, buf);
    assertChar('"', buf);
}

/// CSV for numbers: quotes are optional, no special escaping rules.
template <typename T, typename ReturnType = void>
inline ReturnType readCSVSimple(T & x, ReadBuffer & buf)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (buf.eof()) [[unlikely]]
    {
        if constexpr (throw_exception)
            throwReadAfterEOF();
        return ReturnType(false);
    }

    char maybe_quote = *buf.position();

    if (maybe_quote == '\'' || maybe_quote == '\"')
        ++buf.position();

    if constexpr (throw_exception)
        readText(x, buf);
    else if (!tryReadText(x, buf))
        return ReturnType(false);

    if (maybe_quote == '\'' || maybe_quote == '\"')
    {
        if constexpr (throw_exception)
            assertChar(maybe_quote, buf);
        else if (!checkChar(maybe_quote, buf))
            return ReturnType(false);
    }

    return ReturnType(true);
}

// standalone overload for dates: to avoid instantiating DateLUTs while parsing other types
template <typename T, typename ReturnType = void>
inline ReturnType readCSVSimple(T & x, ReadBuffer & buf, const DateLUTImpl & time_zone, bool saturate_on_overflow = true)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (buf.eof()) [[unlikely]]
    {
        if constexpr (throw_exception)
            throwReadAfterEOF();
        return ReturnType(false);
    }

    char maybe_quote = *buf.position();

    if (maybe_quote == '\'' || maybe_quote == '\"')
        ++buf.position();

    if constexpr (throw_exception)
        readText(x, buf, time_zone, saturate_on_overflow);
    else if (!tryReadText(x, buf, time_zone, saturate_on_overflow))
        return ReturnType(false);

    if (maybe_quote == '\'' || maybe_quote == '\"')
    {
        if constexpr (throw_exception)
            assertChar(maybe_quote, buf);
        else if (!checkChar(maybe_quote, buf))
            return ReturnType(false);
    }

    return ReturnType(true);
}

template <typename T>
requires is_arithmetic_v<T>
inline void readCSV(T & x, ReadBuffer & buf)
{
    readCSVSimple(x, buf);
}

template <typename T>
requires is_arithmetic_v<T>
inline bool tryReadCSV(T & x, ReadBuffer & buf)
{
    return readCSVSimple<T, bool>(x, buf);
}

inline void readCSV(String & x, ReadBuffer & buf, const CSVFormatSettings & settings) { readCSVString(x, buf, settings); }
inline bool tryReadCSV(String & x, ReadBuffer & buf, const CSVFormatSettings & settings)
{
    x.clear();
    readCSVStringInto<String, false, false>(x, buf, settings);
    return true;
}

inline void readCSV(LocalDate & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(LocalDate & x, ReadBuffer & buf) { return readCSVSimple<LocalDate, bool>(x, buf); }

inline void readCSV(DayNum & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(DayNum & x, ReadBuffer & buf) { return readCSVSimple<DayNum, bool>(x, buf); }
inline void readCSV(DayNum & x, ReadBuffer & buf, const DateLUTImpl & time_zone, bool saturate_on_overflow = true) { readCSVSimple(x, buf, time_zone, saturate_on_overflow); }
inline bool tryReadCSV(DayNum & x, ReadBuffer & buf, const DateLUTImpl & time_zone, bool saturate_on_overflow = true) { return readCSVSimple<DayNum, bool>(x, buf, time_zone, saturate_on_overflow); }

inline void readCSV(LocalDateTime & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(LocalDateTime & x, ReadBuffer & buf) { return readCSVSimple<LocalDateTime, bool>(x, buf); }

inline void readCSV(UUID & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(UUID & x, ReadBuffer & buf) { return readCSVSimple<UUID, bool>(x, buf); }

inline void readCSV(IPv4 & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(IPv4 & x, ReadBuffer & buf) { return readCSVSimple<IPv4, bool>(x, buf); }

inline void readCSV(IPv6 & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(IPv6 & x, ReadBuffer & buf) { return readCSVSimple<IPv6, bool>(x, buf); }

inline void readCSV(UInt128 & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(UInt128 & x, ReadBuffer & buf) { return readCSVSimple<UInt128, bool>(x, buf); }

inline void readCSV(Int128 & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(Int128 & x, ReadBuffer & buf) { return readCSVSimple<Int128, bool>(x, buf); }

inline void readCSV(UInt256 & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(UInt256 & x, ReadBuffer & buf) { return readCSVSimple<UInt256, bool>(x, buf); }

inline void readCSV(Int256 & x, ReadBuffer & buf) { readCSVSimple(x, buf); }
inline bool tryReadCSV(Int256 & x, ReadBuffer & buf) { return readCSVSimple<Int256, bool>(x, buf); }

template <StdVector V>
void readBinary(V & x, ReadBuffer & buf)
{
    size_t size = 0;
    readVarUInt(size, buf);

    if (size > DEFAULT_MAX_STRING_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                        "Too large array size {} (maximum: {})", size, DEFAULT_MAX_STRING_SIZE);

    x.resize(size);
    for (size_t i = 0; i < size; ++i)
        readBinary(x[i], buf);
}

template <StdVector V>
void readQuoted(V & x, ReadBuffer & buf)
{
    bool first = true;
    assertChar('[', buf);
    while (!buf.eof() && *buf.position() != ']')
    {
        if (!first)
        {
            if (*buf.position() == ',')
                ++buf.position();
            else
                throw Exception(ErrorCodes::CANNOT_READ_ARRAY_FROM_TEXT, "Cannot read array from text");
        }

        first = false;

        x.emplace_back();
        readQuoted(x.back(), buf);
    }
    assertChar(']', buf);
}

template <StdVector V>
void readDoubleQuoted(V & x, ReadBuffer & buf)
{
    bool first = true;
    assertChar('[', buf);
    while (!buf.eof() && *buf.position() != ']')
    {
        if (!first)
        {
            if (*buf.position() == ',')
                ++buf.position();
            else
                throw Exception(ErrorCodes::CANNOT_READ_ARRAY_FROM_TEXT, "Cannot read array from text");
        }

        first = false;

        x.emplace_back();
        readDoubleQuoted(x.back(), buf);
    }
    assertChar(']', buf);
}

template <StdVector V>
void readText(V & x, ReadBuffer & buf)
{
    readQuoted(x, buf);
}


/// Skip whitespace characters.
inline void skipWhitespaceIfAny(ReadBuffer & buf, bool one_line = false)
{
    if (!one_line)
        while (!buf.eof() && isWhitespaceASCII(*buf.position()))
            ++buf.position();
    else
        while (!buf.eof() && isWhitespaceASCIIOneLine(*buf.position()))
            ++buf.position();
}

/// Skips json value.
void skipJSONField(ReadBuffer & buf, std::string_view name_of_field, const JSONFormatSettings & settings);
bool trySkipJSONField(ReadBuffer & buf, std::string_view name_of_field, const JSONFormatSettings & settings);


/** Read serialized exception.
  * During serialization/deserialization some information is lost
  * (type is cut to base class, 'message' replaced by 'displayText', and stack trace is appended to 'message')
  * Some additional message could be appended to exception (example: you could add information about from where it was received).
  */
Exception readException(ReadBuffer & buf, const String & additional_message = "", bool remote_exception = false);
void readAndThrowException(ReadBuffer & buf, const String & additional_message = "");


/** Helper function for implementation.
  */
template <ReadIntTextCheckOverflow check_overflow = ReadIntTextCheckOverflow::CHECK_OVERFLOW, typename T>
static inline const char * tryReadIntText(T & x, const char * pos, const char * end)
{
    ReadBufferFromMemory in(pos, end - pos);
    tryReadIntText<check_overflow>(x, in);
    return pos + in.count();
}


/// Convenient methods for reading something from string in text format.
template <typename T>
inline T parse(const char * data, size_t size)
{
    T res{};
    ReadBufferFromMemory buf(data, size);
    readText(res, buf);
    assertEOF(buf);
    return res;
}

/// This function is used in one place (parseRemoteDescriptionForExternalDataba)
/// where we need to preserve backward compatibility.
template <typename T>
inline T parseWithoutAssertEOF(const char * data, size_t size)
{
    T res;
    ReadBufferFromMemory buf(data, size);
    readText(res, buf);
    return res;
}

template <typename T>
inline bool tryParse(T & res, const char * data, size_t size)
{
    ReadBufferFromMemory buf(data, size);
    if (!tryReadText(res, buf))
        return false;
    return buf.eof();
}

template <typename T>
inline void readTextWithSizeSuffix(T & x, ReadBuffer & buf) { readText(x, buf); }

template <is_integer T>
inline void readTextWithSizeSuffix(T & x, ReadBuffer & buf)
{
    const auto number_start = buf.count();
    readIntText<ReadIntTextCheckOverflow::CHECK_OVERFLOW>(x, buf);
    if (buf.eof())
        return;

    const bool has_digits = buf.count() != number_start;
    /// Updates x depending on the suffix
    auto finish = [&buf, &x, has_digits] (UInt64 base, int power_of_two) mutable
    {
        ++buf.position();
        UInt64 multiplier = 0;
        if (buf.eof())
        {
            multiplier = base; /// For decimal suffixes, such as k, M, G etc.
        }
        else if (*buf.position() == 'i')
        {
            multiplier = 1ULL << power_of_two; /// For binary suffixes, such as ki, Mi, Gi, etc.
            ++buf.position();
        }
        else
            return;

        if (!has_digits)
            throwNumberWithoutDigits();
        if (x == 0)
            return;

        /// The multiplier can be wider than T (e.g. 'T' or 'Ti' for a 32-bit setting).
        bool overflow = false;
        if constexpr (sizeof(T) < sizeof(UInt64))
            overflow = multiplier > static_cast<UInt64>(std::numeric_limits<T>::max());
        if (overflow || common::mulOverflow(x, static_cast<T>(multiplier), x))
            throw Exception(ErrorCodes::CANNOT_PARSE_NUMBER, "Overflow while parsing a number with a size suffix");
    };

    switch (*buf.position())
    {
        case 'k': [[fallthrough]];
        case 'K':
            finish(1000, 10);
            break;
        case 'M':
            finish(1000000, 20);
            break;
        case 'G':
            finish(1000000000, 30);
            break;
        case 'T':
            finish(1000000000000ULL, 40);
            break;
        default:
            return;
    }
}

/// Read something from text format and trying to parse the suffix.
/// If the suffix is not valid gives an error
/// For example: 723145 -- ok, 213MB -- not ok, but 213Mi -- ok
template <typename T>
inline T parseWithSizeSuffix(const char * data, size_t size)
{
    T res;
    ReadBufferFromMemory buf(data, size);
    readTextWithSizeSuffix(res, buf);
    assertEOF(buf);
    return res;
}

template <typename T>
inline T parseWithSizeSuffix(std::string_view s)
{
    return parseWithSizeSuffix<T>(s.data(), s.size());
}

template <typename T>
inline T parseWithSizeSuffix(const char * data)
{
    return parseWithSizeSuffix<T>(data, strlen(data));
}

template <typename T>
inline T parse(const char * data)
{
    return parse<T>(data, strlen(data));
}

template <typename T>
inline T parse(const String & s)
{
    return parse<T>(s.data(), s.size());
}

template <typename T>
inline T parse(std::string_view s)
{
    return parse<T>(s.data(), s.size());
}

template <typename T>
inline bool tryParse(T & res, const char * data)
{
    return tryParse(res, data, strlen(data));
}

template <typename T>
inline bool tryParse(T & res, const String & s)
{
    return tryParse(res, s.data(), s.size());
}

template <typename T>
inline bool tryParse(T & res, std::string_view s)
{
    return tryParse(res, s.data(), s.size());
}


/** Skip UTF-8 BOM if it is under cursor.
  * If BOM is split between buffers, it is skipped only for PeekableReadBuffer,
  *  because other buffers cannot return to the start of BOM if it is not there.
  */
void skipBOMIfExists(ReadBuffer & buf);


/// Skip to next character after next \n. If no \n in stream, skip to end.
void skipToNextLineOrEOF(ReadBuffer & buf);

/// Skip whitespace and SQL-style comments (-- to end of line, /* */ blocks).
/// Used so that trailing comments after the last row in VALUES format do not cause parse errors.
void skipWhitespaceAndSQLComments(ReadBuffer & buf);

/// Skip to next character after next \r. If no \r in stream, skip to end.
void skipToCarriageReturnOrEOF(ReadBuffer & buf);

/// Skip to next character after next unescaped \n. If no \n in stream, skip to end. Does not throw on invalid escape sequences.
void skipToUnescapedNextLineOrEOF(ReadBuffer & buf);

/// Skip to next character after next \0. If no \0 in stream, skip to end.
void skipNullTerminated(ReadBuffer & buf);

/** This function just copies the data from buffer's position (in.position())
  * to current position (from arguments) appending into memory.
  */
void saveUpToPosition(ReadBuffer & in, Memory<Allocator<false>> & memory, char * current);

/** This function is negative to eof().
  * In fact it returns whether the data was loaded to internal ReadBuffers's buffer or not.
  * And saves data from buffer's position to current if there is no pending data in buffer.
  * Why we have to use this strange function? Consider we have buffer's internal position in the middle
  * of our buffer and the current cursor in the end of the buffer. When we call eof() it calls next().
  * And this function can fill the buffer with new data, so we will lose the data from previous buffer state.
  */
bool loadAtPositionSlow(ReadBuffer & in, Memory<Allocator<false>> & memory, char * & current);

inline bool loadAtPosition(ReadBuffer & in, Memory<Allocator<false>> & memory, char * & current)
{
    chassert(current <= in.buffer().end());

    if (current < in.buffer().end())
        return true;

    return loadAtPositionSlow(in, memory, current);
}

/// Skip data until start of the next row or eof (the end of row is determined by two delimiters:
/// row_after_delimiter and row_between_delimiter).
void skipToNextRowOrEof(PeekableReadBuffer & buf, const String & row_after_delimiter, const String & row_between_delimiter, bool skip_spaces);

void readParsedValueIntoString(String & s, ReadBuffer & buf, std::function<void(ReadBuffer &)> parse_func);

template <typename ReturnType = void, typename Vector>
ReturnType readQuotedFieldInto(Vector & s, ReadBuffer & buf);

void readQuotedField(String & s, ReadBuffer & buf);
bool tryReadQuotedField(String & s, ReadBuffer & buf);

void readJSONField(String & s, ReadBuffer & buf, const JSONFormatSettings & settings);
bool tryReadJSONField(String & s, ReadBuffer & buf, const JSONFormatSettings & settings);

void readTSVField(String & s, ReadBuffer & buf);
void readTSVFieldCRLF(String & s, ReadBuffer & buf);

String escapeDotInJSONKey(const String & key);
void escapeDotInJSONKey(String & out, std::string_view key);
String unescapeDotInJSONKey(const String & key);

/** Parse the escape sequence, which can be simple (one character after backslash) or more complex (multiple characters).
  * It is assumed that the cursor is located on the `\` symbol
  */
bool parseComplexEscapeSequence(String & s, ReadBuffer & buf);

}
