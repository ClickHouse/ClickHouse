#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <base/arithmeticOverflow.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/parseDateTimeBestEffort.h>

#include <cstring>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int CANNOT_PARSE_DATETIME;
extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}


namespace
{

inline size_t readDigits(char * res, size_t max_chars, ReadBuffer & in)
{
    size_t num_chars = 0;
    while (!in.eof() && isNumericASCII(*in.position()) && num_chars < max_chars)
    {
        res[num_chars] = *in.position() - '0';
        ++num_chars;
        ++in.position();
    }
    return num_chars;
}

/// Reads the digits of a fractional part: the first `max_chars` into `res`, the ones out of precision are skipped.
inline size_t readFractionalDigits(char * res, size_t max_chars, ReadBuffer & in)
{
    size_t num_chars = readDigits(res, max_chars, in);
    while (!in.eof() && isNumericASCII(*in.position()))
        ++in.position();
    return num_chars;
}

inline size_t readAlpha(char * res, size_t max_chars, ReadBuffer & in)
{
    size_t num_chars = 0;
    while (!in.eof() && isAlphaASCII(*in.position()) && num_chars < max_chars)
    {
        res[num_chars] = *in.position();
        ++num_chars;
        ++in.position();
    }
    return num_chars;
}

template <size_t digit, size_t power_of_ten, typename T>
inline void readDecimalNumberImpl(T & res, const char * src)
{
    res += src[digit] * power_of_ten;
    if constexpr (digit > 0)
        readDecimalNumberImpl<digit - 1, power_of_ten * 10>(res, src);
}

template <size_t num_digits, typename T>
inline void readDecimalNumber(T & res, const char * src)
{
    readDecimalNumberImpl<num_digits - 1, 1>(res, src);
}

template <typename T>
inline void readDecimalNumber(T & res, size_t num_digits, const char * src)
{
#define READ_DECIMAL_NUMBER(N) \
    do \
    { \
        res *= common::exp10_i32(N); \
        readDecimalNumber<N>(res, src); \
        src += (N); \
        num_digits -= (N); \
    } while (false)
    while (num_digits)
    {
        switch (num_digits)
        {
            case 3: READ_DECIMAL_NUMBER(3); break;
            case 2: READ_DECIMAL_NUMBER(2); break;
            case 1: READ_DECIMAL_NUMBER(1); break;
            default: READ_DECIMAL_NUMBER(4); break;
        }
    }
#undef READ_DECIMAL_NUMBER
}

struct DateTimeSubsecondPart
{
    Int64 value;
    UInt8 digits;
};

inline bool readDigitPair(const char * p, UInt8 & value)
{
    const auto tens = static_cast<UInt8>(p[0] - '0');
    const auto units = static_cast<UInt8>(p[1] - '0');
    if (tens > 9 || units > 9)
        return false;
    value = static_cast<UInt8>(10 * tens + units);
    return true;
}

struct CanonicalDateTime
{
    UInt16 year = 0;
    UInt8 month = 0;
    UInt8 day = 0;
    UInt8 hour = 0;
    UInt8 minute = 0;
    UInt8 second = 0;

    /// The caller has checked that at least ten bytes are available for `YYYY-MM-DD`.
    bool readDate(const char * s)
    {
        UInt8 century = 0;
        UInt8 short_year = 0;
        if (s[4] != '-' || s[7] != '-' || !readDigitPair(s, century) || !readDigitPair(s + 2, short_year)
            || !readDigitPair(s + 5, month) || !readDigitPair(s + 8, day))
            return false;
        year = static_cast<UInt16>(century * 100 + short_year);
        return true;
    }

    /// The caller has checked that at least nineteen bytes are available for `YYYY-MM-DD hh:mm:ss`.
    bool readTime(const char * s)
    {
        return (s[10] == ' ' || s[10] == 'T') && s[13] == ':' && s[16] == ':'
            && readDigitPair(s + 11, hour) && readDigitPair(s + 14, minute) && readDigitPair(s + 17, second);
    }
};

/// Complete the common timestamp layouts in the current buffer. On a partial match the general
/// parser must still see the original input, including any fractional digits or time zone.
ALWAYS_INLINE bool tryFinishCanonicalDateTime(
    time_t & res,
    ReadBuffer & in,
    const DateLUTImpl & local_time_zone,
    const DateLUTImpl & utc_time_zone,
    DateTimeSubsecondPart * fractional,
    const CanonicalDateTime & date,
    size_t length,
    size_t available)
{
    if (date.year < DATE_LUT_MIN_YEAR || date.year > DATE_LUT_MAX_YEAR
        || date.month < 1 || date.month > 12 || date.day < 1 || date.day > 31)
        return false;

    const char * s = in.position();
    UInt32 fraction = 0;
    UInt8 digits = 0;
    if (length < available && s[length] == '.')
    {
        ++length;
        /// Read complete groups of three digits for milliseconds, microseconds and nanoseconds.
        while (available - length >= 3 && digits < 9 && isNumericASCII(s[length])
            && isNumericASCII(s[length + 1]) && isNumericASCII(s[length + 2]))
        {
            const auto group = (s[length] - '0') * 100 + (s[length + 1] - '0') * 10 + (s[length + 2] - '0');
            fraction = fraction * 1000 + static_cast<UInt32>(group);
            digits += 3;
            length += 3;
        }
        while (length < available && isNumericASCII(s[length]) && digits < 9)
        {
            fraction = fraction * 10 + static_cast<UInt32>(s[length] - '0');
            ++digits;
            ++length;
        }
        if (!digits)
            return false;
    }

    Int32 offset = 0;
    const DateLUTImpl * zone = &local_time_zone;
    if (length < available && s[length] == 'Z')
    {
        zone = &utc_time_zone;
        ++length;
    }
    else if (length < available && (s[length] == '+' || s[length] == '-'))
    {
        UInt8 hours = 0;
        UInt8 minutes = 0;
        if (available - length < 6 || s[length + 3] != ':'
            || !readDigitPair(s + length + 1, hours) || !readDigitPair(s + length + 4, minutes))
            return false;
        offset = (s[length] == '-' ? -1 : 1) * (hours * 3600 + minutes * 60);
        zone = &utc_time_zone;
        length += 6;
    }

    /// A refill can extend the last field or supply a time zone.
    if (length == available)
    {
        if (!in.isMemoryBuffer())
            return false;
    }
    else if (s[length] != ',' && s[length] != '"' && s[length] != '\t' && s[length] != '\n' && s[length] != '\r')
        return false;

    if (date.day > 28 && date.day > zone->daysInMonth(date.year, date.month))
        return false;

    res = zone->makeDateTime(date.year, date.month, date.day, date.hour, date.minute, date.second) - offset;
    if (fractional)
        *fractional = {fraction, digits};
    in.position() += length;
    return true;
}

template <typename ReturnType, bool is_us_style, bool strict = false, bool is_64 = false>
ReturnType parseDateTimeBestEffortImpl(
    time_t & res,
    ReadBuffer & in,
    const DateLUTImpl & local_time_zone,
    const DateLUTImpl & utc_time_zone,
    DateTimeSubsecondPart * fractional,
    const char * allowed_date_delimiters = nullptr,
    bool * has_explicit_zero_year = nullptr,
    DateTimeOverflow overflow = DateTimeOverflow::Saturate)
{
    auto on_error = [&]<typename... FmtArgs>(
                        int error_code [[maybe_unused]],
                        FormatStringHelper<FmtArgs...> fmt_string [[maybe_unused]],
                        FmtArgs &&... fmt_args [[maybe_unused]])
    {
        if constexpr (std::is_same_v<ReturnType, void>)
            throw Exception(error_code, std::move(fmt_string), std::forward<FmtArgs>(fmt_args)...);
        else
            return false;
    };

    res = 0;
    UInt16 year = 0;

    /// A year field of `0` is indistinguishable from "the year is not specified" in the code below, so an
    /// explicitly written year of `0000` is silently replaced with the current (or previous) year. Remember
    /// that this happened, so that a caller which must not accept a value it was not given can reject it -
    /// see the `has_explicit_zero_year` parameter.
    bool zero_year_was_read = false;
    auto note_year_was_read = [&] { zero_year_was_read |= !year; };

    /// Year after a date delimiter: four digits, or two digits meaning 1970..2069. `year` must still be zero.
    auto read_year_after_date_delimiter = [&](const char * year_digits, size_t num_year_digits)
    {
        if (num_year_digits == 4)
        {
            readDecimalNumber<4>(year, year_digits);
            note_year_was_read();
        }
        else if (num_year_digits == 2)
        {
            readDecimalNumber<2>(year, year_digits);

            if (year >= 70)
                year += 1900;
            else
                year += 2000;
        }
        else
            return false;
        return true;
    };

    UInt8 month = 0;
    UInt8 day_of_month = 0;
    UInt8 hour = 0;
    UInt8 minute = 0;
    UInt8 second = 0;

    bool has_time = false;
    bool has_fractional = false;

    bool has_time_zone_offset = false;
    bool time_zone_offset_negative = false;
    UInt8 time_zone_offset_hour = 0;
    UInt8 time_zone_offset_minute = 0;

    bool is_am = false;
    bool is_pm = false;

    bool has_comma_between_date_and_time = false;

    auto read_alpha_month = [&month] (const auto & alpha)
    {
        if (0 == strncasecmp(alpha, "Jan", 3)) month = 1;
        else if (0 == strncasecmp(alpha, "Feb", 3)) month = 2;
        else if (0 == strncasecmp(alpha, "Mar", 3)) month = 3;
        else if (0 == strncasecmp(alpha, "Apr", 3)) month = 4;
        else if (0 == strncasecmp(alpha, "May", 3)) month = 5;
        else if (0 == strncasecmp(alpha, "Jun", 3)) month = 6;
        else if (0 == strncasecmp(alpha, "Jul", 3)) month = 7;
        else if (0 == strncasecmp(alpha, "Aug", 3)) month = 8;
        else if (0 == strncasecmp(alpha, "Sep", 3)) month = 9;
        else if (0 == strncasecmp(alpha, "Oct", 3)) month = 10;
        else if (0 == strncasecmp(alpha, "Nov", 3)) month = 11;
        else if (0 == strncasecmp(alpha, "Dec", 3)) month = 12;
        else
            return false;
        return true;
    };

    /// Validate that a word is a known full month or weekday name (not just a prefix match).
    /// For example, "March" is valid but "Married" is not, even though both start with "Mar".
    auto is_valid_month_or_weekday_name = [] (const char * word, size_t len)
    {
        return (len == 7 && 0 == strncasecmp(word, "January", 7))
            || (len == 8 && 0 == strncasecmp(word, "February", 8))
            || (len == 5 && 0 == strncasecmp(word, "March", 5))
            || (len == 5 && 0 == strncasecmp(word, "April", 5))
            || (len == 4 && 0 == strncasecmp(word, "June", 4))
            || (len == 4 && 0 == strncasecmp(word, "July", 4))
            || (len == 6 && 0 == strncasecmp(word, "August", 6))
            || (len == 9 && 0 == strncasecmp(word, "September", 9))
            || (len == 7 && 0 == strncasecmp(word, "October", 7))
            || (len == 8 && 0 == strncasecmp(word, "November", 8))
            || (len == 8 && 0 == strncasecmp(word, "December", 8))
            || (len == 6 && 0 == strncasecmp(word, "Monday", 6))
            || (len == 7 && 0 == strncasecmp(word, "Tuesday", 7))
            || (len == 9 && 0 == strncasecmp(word, "Wednesday", 9))
            || (len == 8 && 0 == strncasecmp(word, "Thursday", 8))
            || (len == 6 && 0 == strncasecmp(word, "Friday", 6))
            || (len == 8 && 0 == strncasecmp(word, "Saturday", 8))
            || (len == 6 && 0 == strncasecmp(word, "Sunday", 6));
    };

    /// Read the canonical `YYYY-MM-DD hh:mm:ss` or `YYYY-MM-DD` prefix. Finish complete tokens here
    /// and leave other suffixes to the general parser.
    ///
    /// Prime the working buffer before reading position()/buffer().end(): an unprimed ReadBuffer has a
    /// null/empty buffer, so `s + date_length` would be pointer arithmetic on null. eof() is cheap on the
    /// hot path (ReadBufferFromMemory is already primed and returns false without refilling).
    if (!in.eof())
    {
        const char * const s = in.position();
        const char * const buffer_end = in.buffer().end();
        static constexpr size_t date_length = 10;       /// YYYY-MM-DD
        static constexpr size_t date_time_length = 19;  /// YYYY-MM-DD hh:mm:ss

        /// Gate every fixed-offset access on the available byte count. `s + date_length` would form an
        /// out-of-range pointer (undefined behavior) when the working buffer holds fewer than date_length
        /// bytes, e.g. a one-byte value like '1'. `buffer_end - s` is an in-bounds subtraction (both point
        /// into the primed working buffer) and is non-negative since position() never passes buffer().end().
        const size_t available = static_cast<size_t>(buffer_end - s);

        /// A ten-byte memory buffer may contain either a date or a complete Unix timestamp.
        if constexpr (!strict)
        {
            if (available == 10 && s[4] != '-' && overflow == DateTimeOverflow::Saturate && in.isMemoryBuffer())
            {
                UInt64 value = 0;
                size_t i = 0;
                for (; i < 10 && isNumericASCII(s[i]); ++i)
                    value = value * 10 + static_cast<UInt64>(s[i] - '0');
                if (i == 10)
                {
                    res = static_cast<time_t>(value);
                    in.position() += 10;
                    return ReturnType(true);
                }
            }
        }

        CanonicalDateTime date;
        if (available >= date_length && date.readDate(s) && isSymbolIn('-', allowed_date_delimiters))
        {
            const bool time_matches = available >= date_time_length && date.readTime(s);
            const size_t length = time_matches ? date_time_length : date_length;

            if constexpr (!strict)
            {
                /// A date followed by a comma may still have a time part.
                if ((time_matches || available == date_length) && overflow == DateTimeOverflow::Saturate
                    && tryFinishCanonicalDateTime(res, in, local_time_zone, utc_time_zone, fractional, date, length, available))
                    return ReturnType(true);
            }

            const char * const next = s + length;
            bool engage = true;

            if (next < buffer_end)
            {
                /// The byte after the prefix is known. Defer to the general parser if it extends the last field
                /// (a digit) or, after a date-only match, starts an uncovered time part (' '/'T').
                if (isNumericASCII(*next) || (!time_matches && (*next == ' ' || *next == 'T')))
                    engage = false;
            }
            else
            {
                /// next == buffer_end: the follower byte is in the next ReadBuffer chunk (or this is true EOF).
                /// Advance and refill via eof() to inspect it. A digit is an over-long field, which the general
                /// parser also rejects. A refill cannot be rewound, so instead of deferring we commit the
                /// captured fields and continue - that reaches the same state the general parser would here.
                in.position() += length;
                if (!in.eof() && isNumericASCII(*in.position()))
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected digit after the canonical date/time prefix");
            }

            if (engage)
            {
                year = date.year;
                note_year_was_read();
                month = date.month;
                day_of_month = date.day;
                if (time_matches)
                {
                    hour = date.hour;
                    minute = date.minute;
                    second = date.second;
                    has_time = true;
                }
                /// The boundary branch already advanced to buffer_end (and any refill kept the position there).
                if (next < buffer_end)
                    in.position() += length;
            }
        }
    }

    while (!in.eof())
    {
        if ((year && !has_time) || (!year && has_time))
        {
            if (*in.position() == ',')
            {
                has_comma_between_date_and_time = true;
                ++in.position();

                if (in.eof())
                    break;
            }
        }

        char digits[std::numeric_limits<UInt64>::digits10];

        size_t num_digits = 0;

        if (!year || !has_time)
        {
            num_digits = readDigits(digits, sizeof(digits), in);

            /// Unix timestamps with subsecond precision are matched on exact digit count, assuming a 10-digit
            /// seconds part (timestamps on/after 2001-09-09 01:46:40 UTC). This keeps parsing unambiguous.
            /// Without it, a 9-digit input could be a pre-2001 second timestamp or a microsecond timestamp from
            /// 1970. The trade-off is that pre-2001 subsecond timestamps (12-digit ms, 15-digit us, 18-digit ns)
            /// are rejected here; resolving that would require make this function aware of `scale` argument so we could
            /// split from the right instead.
            if (num_digits == 13 && !year && !has_time)
            {
                /// This is unix timestamp with millisecond.
                readDecimalNumber<10>(res, digits);
                if (fractional)
                {
                    fractional->digits = 3;
                    readDecimalNumber<3>(fractional->value, digits + 10);
                }
                else if constexpr (strict)
                {
                    /// Fractional part is not allowed.
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected fractional part");
                }
                return checkParsedDateTimeRange<ReturnType, is_64>(res, overflow == DateTimeOverflow::Saturate);
            }
            if (num_digits == 16 && !year && !has_time)
            {
                /// This is unix timestamp with microsecond.
                readDecimalNumber<10>(res, digits);
                if (fractional)
                {
                    fractional->digits = 6;
                    readDecimalNumber<6>(fractional->value, digits + 10);
                }
                else if constexpr (strict)
                {
                    /// Fractional part is not allowed.
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected fractional part");
                }
                return checkParsedDateTimeRange<ReturnType, is_64>(res, overflow == DateTimeOverflow::Saturate);
            }
            if (num_digits == 19 && !year && !has_time)
            {
                /// This is unix timestamp with nanosecond.
                readDecimalNumber<10>(res, digits);
                if (fractional)
                {
                    fractional->digits = 9;
                    readDecimalNumber<9>(fractional->value, digits + 10);
                }
                else if constexpr (strict)
                {
                    /// Fractional part is not allowed.
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected fractional part");
                }
                return checkParsedDateTimeRange<ReturnType, is_64>(res, overflow == DateTimeOverflow::Saturate);
            }
            if (num_digits == 10 && !year && !has_time)
            {
                if constexpr (strict)
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Strict best effort parsing doesn't allow timestamps");

                /// This is unix timestamp.
                readDecimalNumber<10>(res, digits);
                if (fractional && !in.eof() && *in.position() == '.')
                {
                    ++in.position();
                    // Prevent numeric overflow
                    using FractionalType = typename std::decay_t<decltype(fractional->value)>;
                    fractional->digits = static_cast<UInt8>(std::min(
                        static_cast<size_t>(std::numeric_limits<FractionalType>::digits10),
                        readFractionalDigits(digits, sizeof(digits), in)));
                    readDecimalNumber(fractional->value, fractional->digits, digits);
                }
                return checkParsedDateTimeRange<ReturnType, is_64>(res, overflow == DateTimeOverflow::Saturate);
            }
            if (num_digits == 9 && !year && !has_time)
            {
                if constexpr (strict)
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Strict best effort parsing doesn't allow timestamps");

                /// This is unix timestamp.
                readDecimalNumber<9>(res, digits);
                if (fractional && !in.eof() && *in.position() == '.')
                {
                    ++in.position();
                    // Prevent numeric overflow
                    using FractionalType = typename std::decay_t<decltype(fractional->value)>;
                    fractional->digits = static_cast<UInt8>(std::min(
                        static_cast<size_t>(std::numeric_limits<FractionalType>::digits10),
                        readFractionalDigits(digits, sizeof(digits), in)));
                    readDecimalNumber(fractional->value, fractional->digits, digits);
                }
                return checkParsedDateTimeRange<ReturnType, is_64>(res, overflow == DateTimeOverflow::Saturate);
            }
            if (num_digits == 14 && !year && !has_time)
            {
                if constexpr (strict)
                    return on_error(
                        ErrorCodes::CANNOT_PARSE_DATETIME, "Strict best effort parsing doesn't allow date times without separators");

                /// This is YYYYMMDDhhmmss
                readDecimalNumber<4>(year, digits);
                note_year_was_read();
                readDecimalNumber<2>(month, digits + 4);
                readDecimalNumber<2>(day_of_month, digits + 6);
                readDecimalNumber<2>(hour, digits + 8);
                readDecimalNumber<2>(minute, digits + 10);
                readDecimalNumber<2>(second, digits + 12);
                has_time = true;
            }
            else if (num_digits == 8 && !year)
            {
                if constexpr (strict)
                    return on_error(
                        ErrorCodes::CANNOT_PARSE_DATETIME, "Strict best effort parsing doesn't allow date times without separators");

                /// This is YYYYMMDD
                readDecimalNumber<4>(year, digits);
                note_year_was_read();
                readDecimalNumber<2>(month, digits + 4);
                readDecimalNumber<2>(day_of_month, digits + 6);
            }
            else if (num_digits == 6)
            {
                if constexpr (strict)
                    return on_error(
                        ErrorCodes::CANNOT_PARSE_DATETIME, "Strict best effort parsing doesn't allow date times without separators");

                /// This is YYYYMM or hhmmss
                if (!year && !month)
                {
                    readDecimalNumber<4>(year, digits);
                    note_year_was_read();
                    readDecimalNumber<2>(month, digits + 4);
                }
                else if (!has_time)
                {
                    readDecimalNumber<2>(hour, digits);
                    readDecimalNumber<2>(minute, digits + 2);
                    readDecimalNumber<2>(second, digits + 4);
                    has_time = true;
                }
                else
                    return on_error(
                        ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: ambiguous 6 digits, it can be YYYYMM or hhmmss");
            }
            else if (num_digits == 4 && !year)
            {
                /// YYYY
                /// YYYY*MM
                /// YYYY*MM*DD
                /// YYYY*M
                /// YYYY*M*DD
                /// YYYY*M*D

                readDecimalNumber<4>(year, digits);
                note_year_was_read();

                if (!in.eof())
                {
                    char delimiter_after_year = *in.position();

                    if (delimiter_after_year < 0x20 || delimiter_after_year == ',' || delimiter_after_year == ';'
                        || delimiter_after_year == '\'' || delimiter_after_year == '"')
                        break;

                    if (month)
                        continue;

                    ++in.position();

                    num_digits = readDigits(digits, sizeof(digits), in);

                    if (num_digits == 2)
                        readDecimalNumber<2>(month, digits);
                    else if (num_digits == 1)
                        readDecimalNumber<1>(month, digits);
                    else if (delimiter_after_year == ' ')
                        continue;
                    else
                        return on_error(
                            ErrorCodes::CANNOT_PARSE_DATETIME,
                            "Cannot read DateTime: unexpected number of decimal digits after year: {}",
                            num_digits);

                    /// Only the same delimiter.
                    if (!day_of_month && checkChar(delimiter_after_year, in))
                    {
                        num_digits = readDigits(digits, sizeof(digits), in);

                        if (num_digits == 2)
                            readDecimalNumber<2>(day_of_month, digits);
                        else if (num_digits == 1)
                            readDecimalNumber<1>(day_of_month, digits);
                        else if (delimiter_after_year == ' ')
                            continue;
                        else
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits after year and month: {}",
                                num_digits);
                    }

                    if (!isSymbolIn(delimiter_after_year, allowed_date_delimiters))
                        return on_error(
                            ErrorCodes::CANNOT_PARSE_DATETIME,
                            "Cannot read DateTime: '{}' delimiter between date parts is not allowed",
                            delimiter_after_year);
                }
            }
            else if (num_digits == 2 || num_digits == 1)
            {
                /// hh:mm:ss
                /// hh:mm
                /// hh - only if already have day of month
                /// DD/MM/YYYY
                /// DD/MM/YY
                /// DD.MM.YYYY
                /// DD.MM.YY
                /// DD-MM-YYYY
                /// DD-MM-YY
                /// DD

                UInt8 hour_or_day_of_month_or_month = 0;
                if (num_digits == 2)
                    readDecimalNumber<2>(hour_or_day_of_month_or_month, digits);
                else if (num_digits == 1)
                    readDecimalNumber<1>(hour_or_day_of_month_or_month, digits);
                else
                    return on_error(ErrorCodes::LOGICAL_ERROR, "Cannot read DateTime: logical error, unexpected branch in code");

                if (checkChar(':', in))
                {
                    if (has_time)
                        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: time component is duplicated");

                    hour = hour_or_day_of_month_or_month;
                    has_time = true;

                    num_digits = readDigits(digits, sizeof(digits), in);

                    if (num_digits == 2)
                        readDecimalNumber<2>(minute, digits);
                    else if (num_digits == 1)
                        readDecimalNumber<1>(minute, digits);
                    else
                        return on_error(
                            ErrorCodes::CANNOT_PARSE_DATETIME,
                            "Cannot read DateTime: unexpected number of decimal digits after hour: {}",
                            num_digits);

                    if (checkChar(':', in))
                    {
                        num_digits = readDigits(digits, sizeof(digits), in);

                        if (num_digits == 2)
                            readDecimalNumber<2>(second, digits);
                        else if (num_digits == 1)
                            readDecimalNumber<1>(second, digits);
                        else
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits after hour and minute: {}",
                                num_digits);
                    }
                }
                else if (checkChar(',', in))
                {
                    if (month && !day_of_month)
                        day_of_month = hour_or_day_of_month_or_month;
                }
                else if (
                    (!in.eof() && isSymbolIn(*in.position(), allowed_date_delimiters))
                    && (checkChar('/', in) || checkChar('.', in) || checkChar('-', in)))
                {
                    if (day_of_month)
                        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: day of month is duplicated");

                    if (month)
                        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: month is duplicated");

                    /// Only numeric day and month are ambiguous. A month name (e.g. 08-Nov-2024) is parsed the same way in both styles.
                    if (is_us_style && !in.eof() && isNumericASCII(*in.position()))
                    {
                        month = hour_or_day_of_month_or_month;
                        num_digits = readDigits(digits, sizeof(digits), in);
                        if (num_digits == 2)
                            readDecimalNumber<2>(day_of_month, digits);
                        else if (num_digits == 1)
                            readDecimalNumber<1>(day_of_month, digits);
                        else
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits after month: {}",
                                num_digits);
                    }
                    else
                    {
                        day_of_month = hour_or_day_of_month_or_month;

                        num_digits = readDigits(digits, sizeof(digits), in);

                        if (num_digits == 2)
                            readDecimalNumber<2>(month, digits);
                        else if (num_digits == 1)
                            readDecimalNumber<1>(month, digits);
                        else if (num_digits == 0)
                        {
                            /// Month in alphabetical form

                            char alpha[9]; /// The longest month name: September
                            size_t num_alpha = readAlpha(alpha, sizeof(alpha), in);

                            if (num_alpha < 3)
                                return on_error(
                                    ErrorCodes::CANNOT_PARSE_DATETIME,
                                    "Cannot read DateTime: unexpected number of alphabetical characters after day of month: {}",
                                    num_alpha);

                            if (!read_alpha_month(alpha))
                                return on_error(
                                    ErrorCodes::CANNOT_PARSE_DATETIME,
                                    "Cannot read DateTime: alphabetical characters after day of month don't look like month: {}",
                                    std::string(alpha, 3));

                            /// If there are still more alphabetical characters, the word is longer than any known month name.
                            if (!in.eof() && isAlphaASCII(*in.position()))
                                return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");

                            /// If the word is longer than 3 characters, validate that it is a known full month name.
                            if (num_alpha > 3 && !is_valid_month_or_weekday_name(alpha, num_alpha))
                                return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");
                        }
                        else
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits after day of month: {}",
                                num_digits);
                    }

                    if (month > 12)
                        std::swap(month, day_of_month);

                    if ((!in.eof() && isSymbolIn(*in.position(), allowed_date_delimiters))
                        && (checkChar('/', in) || checkChar('.', in) || checkChar('-', in)))
                    {
                        if (year)
                            return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: year component is duplicated");

                        num_digits = readDigits(digits, sizeof(digits), in);

                        if (!read_year_after_date_delimiter(digits, num_digits))
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits after day of month and month: {}",
                                num_digits);
                    }
                }
                else
                {
                    if (day_of_month)
                    {
                        if constexpr (strict)
                            if (hour)
                                return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: hour component is duplicated");

                        hour = hour_or_day_of_month_or_month;
                    }
                    else
                    {
                        day_of_month = hour_or_day_of_month_or_month;
                    }
                }
            }
            else if (num_digits != 0)
                return on_error(
                    ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected number of decimal digits: {}", num_digits);
        }

        if (num_digits == 0)
        {
            if (in.eof())
                break;

            char c = *in.position();

            /// 'T' is a separator between date and time according to ISO 8601.
            /// But don't skip it if we didn't read the date part yet, because 'T' is also a prefix for 'Tue' and 'Thu'.

            if (c == ' ' || (c == 'T' && year && !has_time))
            {
                ++in.position();
            }
            else if (c == 'Z')
            {
                ++in.position();
                has_time_zone_offset = true;
            }
            else if (c == '.')  /// We don't support comma (ISO 8601:2004) for fractional part of second to not mess up with CSV separator.
            {
                if (!has_time)
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected point symbol");
                if (has_fractional)
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: duplicate fractional part");
                has_fractional = true;

                ++in.position();
                num_digits = readFractionalDigits(digits, sizeof(digits), in);
                if (fractional)
                {
                    using FractionalType = typename std::decay_t<decltype(fractional->value)>;
                    // Reading more decimal digits than fits into FractionalType would cause an
                    // overflow, so it is better to skip all digits from the right side that do not
                    // fit into result type. To provide less precise value rather than bogus one.
                    num_digits = std::min(static_cast<size_t>(std::numeric_limits<FractionalType>::digits10), num_digits);

                    fractional->digits = static_cast<UInt8>(num_digits);
                    readDecimalNumber(fractional->value, num_digits, digits);
                }
                else if constexpr (strict)
                {
                    /// Fractional part is not allowed.
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected fractional part");
                }
            }
            else if (c == '+' || c == '-')
            {
                ++in.position();
                num_digits = readDigits(digits, sizeof(digits), in);

                if (num_digits == 6 && !has_time && year && month && day_of_month)
                {
                    /// It looks like hhmmss
                    readDecimalNumber<2>(hour, digits);
                    readDecimalNumber<2>(minute, digits + 2);
                    readDecimalNumber<2>(second, digits + 4);
                    has_time = true;
                }
                else
                {
                    /// It looks like time zone offset
                    has_time_zone_offset = true;
                    if (c == '-')
                        time_zone_offset_negative = true;

                    if (num_digits == 4)
                    {
                        readDecimalNumber<2>(time_zone_offset_hour, digits);
                        readDecimalNumber<2>(time_zone_offset_minute, digits + 2);
                    }
                    else if (num_digits == 3)
                    {
                        readDecimalNumber<1>(time_zone_offset_hour, digits);
                        readDecimalNumber<2>(time_zone_offset_minute, digits + 1);
                    }
                    else if (num_digits == 2)
                    {
                        readDecimalNumber<2>(time_zone_offset_hour, digits);
                    }
                    else if (num_digits == 1)
                    {
                        readDecimalNumber<1>(time_zone_offset_hour, digits);
                    }
                    else
                        return on_error(
                            ErrorCodes::CANNOT_PARSE_DATETIME,
                            "Cannot read DateTime: unexpected number of decimal digits for time zone offset: {}",
                            num_digits);

                    if (num_digits < 3 && checkChar(':', in))
                    {
                        num_digits = readDigits(digits, sizeof(digits), in);

                        if (num_digits == 2)
                        {
                            readDecimalNumber<2>(time_zone_offset_minute, digits);
                        }
                        else if (num_digits == 1)
                        {
                            readDecimalNumber<1>(time_zone_offset_minute, digits);
                        }
                        else
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits for time zone offset in minutes: {}",
                                num_digits);
                    }
                }
            }
            else
            {
                char alpha[3];

                size_t num_alpha = readAlpha(alpha, sizeof(alpha), in);

                if (!num_alpha)
                {
                    break;
                }
                if (num_alpha == 1)
                {
                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected alphabetical character");
                }
                if (num_alpha == 2)
                {
                    if (alpha[1] == 'M' || alpha[1] == 'm')
                    {
                        if (alpha[0] == 'A' || alpha[0] == 'a')
                        {
                            is_am = true;
                        }
                        else if (alpha[0] == 'P' || alpha[0] == 'p')
                        {
                            is_pm = true;
                        }
                        else
                            return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");
                    }
                    else
                        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");
                }
                else if (num_alpha == 3)
                {
                    bool has_day_of_week = false;
                    const bool is_month_name = read_alpha_month(alpha);

                    if (is_month_name)
                    {
                    }
                    else if (0 == strncasecmp(alpha, "UTC", 3))
                        has_time_zone_offset = true; // NOLINT
                    else if (0 == strncasecmp(alpha, "GMT", 3))
                        has_time_zone_offset = true;
                    else if (0 == strncasecmp(alpha, "MSK", 3))
                    {
                        has_time_zone_offset = true;
                        time_zone_offset_hour = 3;
                    }
                    else if (0 == strncasecmp(alpha, "MSD", 3))
                    {
                        has_time_zone_offset = true;
                        time_zone_offset_hour = 4;
                    }

                    else if (0 == strncasecmp(alpha, "Mon", 3))
                        has_day_of_week = true; // NOLINT
                    else if (0 == strncasecmp(alpha, "Tue", 3))
                        has_day_of_week = true;
                    else if (0 == strncasecmp(alpha, "Wed", 3))
                        has_day_of_week = true;
                    else if (0 == strncasecmp(alpha, "Thu", 3))
                        has_day_of_week = true;
                    else if (0 == strncasecmp(alpha, "Fri", 3))
                        has_day_of_week = true;
                    else if (0 == strncasecmp(alpha, "Sat", 3))
                        has_day_of_week = true;
                    else if (0 == strncasecmp(alpha, "Sun", 3))
                        has_day_of_week = true;

                    else
                        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");

                    /// Read remaining alphabetical characters of the word.
                    /// For example, "March" after reading "Mar", or "Monday" after reading "Mon".
                    char rest[7]; /// Longest valid suffix: "tember" or "nesday" (6 chars)
                    size_t num_rest = readAlpha(rest, sizeof(rest), in);

                    /// If there are still more alphabetical characters, the word is longer than any known name.
                    if (!in.eof() && isAlphaASCII(*in.position()))
                    {
                        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");
                    }

                    /// If the word is longer than 3 characters, validate that it is a known full month or weekday name.
                    /// For example, "March" is valid but "Married" is not, even though both start with "Mar".
                    if (num_rest > 0)
                    {
                        char full_word[10];
                        memcpy(full_word, alpha, 3);
                        memcpy(full_word + 3, rest, num_rest);
                        size_t full_len = 3 + num_rest;

                        if (!is_valid_month_or_weekday_name(full_word, full_len))
                            return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word");
                    }

                    /// For RFC 2822
                    if (has_day_of_week)
                        checkChar(',', in);

                    /// Mmm-DD-YYYY, Mmm/DD/YYYY, Mmm-YYYY, DD Mmm-YYYY: read the date here, otherwise the dash means a time zone offset.
                    if (is_month_name && !(day_of_month && year) && !in.eof() && (*in.position() == '-' || *in.position() == '/')
                        && isSymbolIn(*in.position(), allowed_date_delimiters))
                    {
                        const char delimiter_after_month = *in.position();
                        ++in.position();

                        num_digits = readDigits(digits, sizeof(digits), in);
                        if (day_of_month)
                        {
                            /// DD Mmm-YYYY, DD Mmm-YY: the year, as in 'DD-Mmm-YYYY'.
                            if (!read_year_after_date_delimiter(digits, num_digits))
                                return on_error(
                                    ErrorCodes::CANNOT_PARSE_DATETIME,
                                    "Cannot read DateTime: unexpected number of decimal digits after day of month and month: {}",
                                    num_digits);
                        }
                        else if (num_digits == 4)
                        {
                            /// Mmm-YYYY, like 'Mmm YYYY': the day of month is not specified.
                            if (year)
                                return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: year component is duplicated");

                            read_year_after_date_delimiter(digits, num_digits);
                        }
                        else if (num_digits == 2 || num_digits == 1)
                        {
                            if (num_digits == 2)
                                readDecimalNumber<2>(day_of_month, digits);
                            else
                                readDecimalNumber<1>(day_of_month, digits);

                            if (checkChar(delimiter_after_month, in))
                            {
                                if (year)
                                    return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: year component is duplicated");

                                num_digits = readDigits(digits, sizeof(digits), in);
                                if (!read_year_after_date_delimiter(digits, num_digits))
                                    return on_error(
                                        ErrorCodes::CANNOT_PARSE_DATETIME,
                                        "Cannot read DateTime: unexpected number of decimal digits after month and day of month: {}",
                                        num_digits);
                            }
                        }
                        else
                            return on_error(
                                ErrorCodes::CANNOT_PARSE_DATETIME,
                                "Cannot read DateTime: unexpected number of decimal digits after month: {}",
                                num_digits);
                    }
                }
                else
                    return on_error(ErrorCodes::LOGICAL_ERROR, "Cannot read DateTime: logical error, unexpected branch in code");
            }
        }
    }

    //// Date like '2022/03/04, ' should parse fail?
    if (has_comma_between_date_and_time && (!has_time || !year || !month || !day_of_month))
        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: unexpected word after Date");

    /// If neither Date nor Time is parsed successfully, it should fail
    if (!year && !month && !day_of_month && !has_time)
        return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: neither Date nor Time was parsed successfully");

    if (!day_of_month)
    {
        if constexpr (strict)
            return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: day of month is required");
        day_of_month = 1;
    }

    if (!month)
    {
        if constexpr (strict)
            return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: month is required");
        month = 1;
    }

    if (!year)
    {
        /// The year is either absent or explicitly written as `0000`; in the latter case the value returned
        /// below is not the one the caller asked for, so report it to a caller that wants to know.
        if (has_explicit_zero_year)
            *has_explicit_zero_year = zero_year_was_read;

        /// Year 0000 is outside DateTime and the substitution below would hide that, which `throw` forbids
        if (!is_64 && zero_year_was_read && overflow == DateTimeOverflow::Report)
            return on_error(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Year 0000 is out of bounds of type DateTime");

        if constexpr (strict)
            return on_error(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot read DateTime: year is required");

        /// If year is not specified, it will be the current year if the date is unknown or not greater than today,
        /// otherwise it will be the previous year.
        /// This convoluted logic is needed to parse the syslog format, which looks as follows: "Mar  3 01:33:48".
        /// If you have questions, ask Victor Krasnov, https://www.linkedin.com/in/vickr/

        time_t now = time(nullptr);
        auto today = local_time_zone.toDayNum(now);
        UInt16 curr_year = local_time_zone.toYear(today);
        year = local_time_zone.makeDayNum(curr_year, month, day_of_month) <= today ? curr_year : curr_year - 1;
    }

    auto is_leap_year = (year % 400 == 0) || (year % 100 != 0 && year % 4 == 0);

    auto check_date = [](const auto & is_leap_year_, const auto & month_, const auto & day_)
    {
        if ((month_ == 1 || month_ == 3 || month_ == 5 || month_ == 7 || month_ == 8 || month_ == 10 || month_ == 12) && day_ >= 1
            && day_ <= 31)
            return true;
        if (month_ == 2 && ((is_leap_year_ && day_ >= 1 && day_ <= 29) || (!is_leap_year_ && day_ >= 1 && day_ <= 28)))
            return true;
        if ((month_ == 4 || month_ == 6 || month_ == 9 || month_ == 11) && day_ >= 1 && day_ <= 30)
            return true;
        return false;
    };

    if (!check_date(is_leap_year, month, day_of_month))
        return on_error(
            ErrorCodes::CANNOT_PARSE_DATETIME,
            "Cannot read DateTime: unexpected date: {}-{}-{}",
            year,
            static_cast<UInt16>(month),
            static_cast<UInt16>(day_of_month));

    if (is_am && hour == 12)
        hour = 0;

    if (is_pm && hour < 12)
        hour += 12;

    auto adjust_time_zone = [&]
    {
        if (time_zone_offset_hour)
        {
            if (time_zone_offset_negative)
                res += time_zone_offset_hour * 3600;
            else
                res -= time_zone_offset_hour * 3600;
        }

        if (time_zone_offset_minute)
        {
            if (time_zone_offset_negative)
                res += time_zone_offset_minute * 60;
            else
                res -= time_zone_offset_minute * 60;
        }
    };

    /// `strict` always range-checks, otherwise only when the caller asked not to saturate
    if (overflow == DateTimeOverflow::Saturate && !(strict && std::is_same_v<ReturnType, bool>))
    {
        if (has_time_zone_offset)
        {
            res = utc_time_zone.makeDateTime(year, month, day_of_month, hour, minute, second);
            adjust_time_zone();
        }
        else
        {
            res = local_time_zone.makeDateTime(year, month, day_of_month, hour, minute, second);
        }

        return ReturnType(true);
    }

    const DateLUTImpl & time_zone = has_time_zone_offset ? utc_time_zone : local_time_zone;
    auto res_maybe = time_zone.tryToMakeDateTime(year, month, day_of_month, hour, minute, second);
    if (!res_maybe)
        return on_error(
            ErrorCodes::CANNOT_PARSE_DATETIME,
            "Cannot read DateTime: unexpected date: {}-{}-{}",
            year,
            static_cast<UInt16>(month),
            static_cast<UInt16>(day_of_month));

    res = *res_maybe;

    if (has_time_zone_offset)
        adjust_time_zone();

    /// Only the adjusted value has to be in range: "2106-02-07 07:28:15+01:00" is past the maximum before the
    /// offset is applied and is exactly the maximum after it, and the same holds at the lower bound.
    if constexpr (!is_64)
    {
        if (res < 0 || res > UINT32_MAX)
            return on_error(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", res);
    }

    return ReturnType(true);
}

template <typename ReturnType, bool is_us_style, bool strict = false>
ReturnType parseDateTime64BestEffortImpl(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, const char * allowed_date_delimiters = nullptr)
{
    time_t whole = 0;
    DateTimeSubsecondPart subsecond = {0, 0}; // needs to be explicitly initialized sine it could be missing from input string

    if constexpr (std::is_same_v<ReturnType, bool>)
    {
        if (!parseDateTimeBestEffortImpl<bool, is_us_style, strict, true>(whole, in, local_time_zone, utc_time_zone, &subsecond, allowed_date_delimiters))
            return false;
    }
    else
    {
        parseDateTimeBestEffortImpl<ReturnType, is_us_style, strict, true>(whole, in, local_time_zone, utc_time_zone, &subsecond, allowed_date_delimiters);
    }


    DateTime64::NativeType fractional = subsecond.value;
    if (scale < subsecond.digits)
    {
        fractional /= common::exp10_i64(subsecond.digits - scale);
    }
    else if (scale > subsecond.digits)
    {
        fractional *= common::exp10_i64(scale - subsecond.digits);
    }

    if constexpr (std::is_same_v<ReturnType, bool>)
        return DecimalUtils::tryGetDateTimeFromComponents(whole, fractional, scale, res);

    res = DecimalUtils::dateTimeFromComponents(whole, fractional, scale);
    return ReturnType(true);
}

}

void parseDateTimeBestEffort(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone)
{
    parseDateTimeBestEffort(res, in, local_time_zone, utc_time_zone, DateTimeOverflow::Saturate);
}

void parseDateTimeBestEffort(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, DateTimeOverflow overflow)
{
    parseDateTimeBestEffortImpl<void, false>(res, in, local_time_zone, utc_time_zone, nullptr, nullptr, nullptr, overflow);
}

void parseDateTimeBestEffort(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, bool & has_explicit_zero_year)
{
    has_explicit_zero_year = false;
    parseDateTimeBestEffortImpl<void, false>(res, in, local_time_zone, utc_time_zone, nullptr, nullptr, &has_explicit_zero_year);
}

void parseDateTimeBestEffortUS(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, DateTimeOverflow overflow)
{
    parseDateTimeBestEffortImpl<void, true>(res, in, local_time_zone, utc_time_zone, nullptr, nullptr, nullptr, overflow);
}

bool tryParseDateTimeBestEffort(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, DateTimeOverflow overflow)
{
    return parseDateTimeBestEffortImpl<bool, false>(res, in, local_time_zone, utc_time_zone, nullptr, nullptr, nullptr, overflow);
}

bool tryParseDateTimeBestEffortUS(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, DateTimeOverflow overflow)
{
    return parseDateTimeBestEffortImpl<bool, true>(res, in, local_time_zone, utc_time_zone, nullptr, nullptr, nullptr, overflow);
}

void parseDateTime64BestEffort(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone)
{
    parseDateTime64BestEffortImpl<void, false>(res, scale, in, local_time_zone, utc_time_zone);
}

void parseDateTime64BestEffortUS(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone)
{
    parseDateTime64BestEffortImpl<void, true>(res, scale, in, local_time_zone, utc_time_zone);
}

bool tryParseDateTime64BestEffort(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone)
{
    return parseDateTime64BestEffortImpl<bool, false>(res, scale, in, local_time_zone, utc_time_zone);
}

bool tryParseDateTime64BestEffortUS(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone)
{
    return parseDateTime64BestEffortImpl<bool, true>(res, scale, in, local_time_zone, utc_time_zone);
}

bool tryParseDateTimeBestEffortStrict(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, const char * allowed_date_delimiters)
{
    return parseDateTimeBestEffortImpl<bool, false, true>(res, in, local_time_zone, utc_time_zone, nullptr, allowed_date_delimiters);
}

bool tryParseDateTimeBestEffortUSStrict(time_t & res, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, const char * allowed_date_delimiters)
{
    return parseDateTimeBestEffortImpl<bool, true, true>(res, in, local_time_zone, utc_time_zone, nullptr, allowed_date_delimiters);
}

bool tryParseDateTime64BestEffortStrict(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, const char * allowed_date_delimiters)
{
    return parseDateTime64BestEffortImpl<bool, false, true>(res, scale, in, local_time_zone, utc_time_zone, allowed_date_delimiters);
}

bool tryParseDateTime64BestEffortUSStrict(DateTime64 & res, UInt32 scale, ReadBuffer & in, const DateLUTImpl & local_time_zone, const DateLUTImpl & utc_time_zone, const char * allowed_date_delimiters)
{
    return parseDateTime64BestEffortImpl<bool, true, true>(res, scale, in, local_time_zone, utc_time_zone, allowed_date_delimiters);
}

}
