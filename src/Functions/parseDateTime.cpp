#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Common/CacheLine.h>
#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/StringHelpers.h>
#include <Functions/castTypeToEither.h>
#include <Functions/numLiteralChars.h>

#include <Interpreters/Context.h>

#include <IO/WriteHelpers.h>

#include <boost/algorithm/string/case_conv.hpp>

#include <base/sanitizer_defs.h>

#include <expected>
#include <limits>


namespace DB
{
namespace Setting
{
    extern const SettingsBool formatdatetime_parsedatetime_m_is_month_name;
    extern const SettingsBool parsedatetime_parse_without_leading_zeros;
    extern const SettingsBool parsedatetime_e_requires_space_padding;
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{
    using Pos = const char *;

    enum class ParseSyntax : uint8_t
    {
        MySQL,
        Joda
    };

    enum class ErrorHandling : uint8_t
    {
        Exception,
        Zero,
        Null
    };

    enum class ReturnType: uint8_t
    {
        DateTime,
        DateTime64
    };

    /// A day of week or month name: the three letters of its short form, the rest of its full form, and its number.
    struct DateName
    {
        std::string_view prefix;
        std::string_view rest;
        Int32 value;
    };

    constexpr DateName day_of_week_names[] = {
        {"mon", "day", 1},
        {"tue", "sday", 2},
        {"wed", "nesday", 3},
        {"thu", "rsday", 4},
        {"fri", "day", 5},
        {"sat", "urday", 6},
        {"sun", "day", 7},
    };

    constexpr DateName month_names[] = {
        {"jan", "uary", 1},
        {"feb", "ruary", 2},
        {"mar", "ch", 3},
        {"apr", "il", 4},
        {"may", "", 5},
        {"jun", "e", 6},
        {"jul", "y", 7},
        {"aug", "ust", 8},
        {"sep", "tember", 9},
        {"oct", "ober", 10},
        {"nov", "ember", 11},
        {"dec", "ember", 12},
    };

    /// Finds the name whose short form equals the three bytes at `text`, ignoring the case of ASCII letters.
    template <size_t N>
    const DateName * findDateName(const DateName (&names)[N], const char * text)
    {
        for (const auto & name : names)
        {
            if (equalsCaseInsensitive(std::string_view(text, 3), name.prefix))
                return &name;
        }
        return nullptr;
    }

    /// key: month, value: total days of current month if current year is leap year.
    constexpr Int32 leapDays[] = {0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};

    /// key: month, value: total days of current month if current year is not leap year.
    constexpr Int32 normalDays[] = {0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};

    /// key: month, value: cumulative days from January to current month(inclusive) if current year is leap year.
    constexpr Int32 cumulativeLeapDays[] = {0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335, 366};

    /// key: month, value: cumulative days from January to current month(inclusive) if current year is not leap year.
    constexpr Int32 cumulativeDays[] = {0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365};

    struct ErrorCodeAndMessage
    {
        int error_code;
        String error_message;

        explicit ErrorCodeAndMessage(int error_code_)
            : error_code(error_code_)
        {}

        template <typename... Args>
        ErrorCodeAndMessage(int error_code_, FormatStringHelper<Args...> formatter, Args &&... args)
            : error_code(error_code_)
            , error_message(formatter.format(std::forward<Args>(args)...))
        {}
    };

    using VoidOrError  = std::expected<void,  ErrorCodeAndMessage>;
    using PosOrError   = std::expected<Pos,   ErrorCodeAndMessage>;
    using Int32OrError = std::expected<Int32, ErrorCodeAndMessage>;
    using Int64OrError = std::expected<Int64, ErrorCodeAndMessage>;


/// Returns an error based on the error handling mode.
/// As an optimization, for error_handling = Zero/Null, we only care that
/// an error happened but not which one specifically. This removes the need
/// to copy the error string.
#define RETURN_ERROR(error_code, ...)                                         \
{                                                                             \
    if constexpr (error_handling == ErrorHandling::Exception)                 \
        return std::unexpected(ErrorCodeAndMessage(error_code, __VA_ARGS__)); \
    else                                                                      \
        return std::unexpected(ErrorCodeAndMessage(error_code));              \
}

/// Run a function and return an error if the call failed.
#define RETURN_ERROR_IF_FAILED(function_call)             \
{                                                         \
    if (auto result = function_call; !result.has_value()) \
        return std::unexpected(result.error());           \
}

/// Run a function and either assign the result (if successful) or return an error.
#define ASSIGN_RESULT_OR_RETURN_ERROR(res, function_call) \
{                                                         \
    if (auto result = function_call; !result.has_value()) \
        return std::unexpected(result.error());           \
    else                                                  \
        (res) = *result;                                  \
}

    template <ErrorHandling error_handling, ReturnType return_type>
    struct alignas(CH_CACHE_LINE_SIZE) ParsedValue
    {
        static constexpr Int32 min_year = return_type == ReturnType::DateTime64 ? 0 : 1970;
        /// The local year of a valid `DateTime` can be 1969, for example 1969-12-31 19:00:00 in America/New_York is the epoch.
        /// `buildDateTime` checks the instant.
        static constexpr Int32 min_local_year = return_type == ReturnType::DateTime64 ? 0 : 1969;
        static constexpr Int32 max_year = return_type == ReturnType::DateTime64 ? 9999 : 2106;

        /// The date is built from year, month and day, from year and day of year, or from week-year, week and day of week.
        /// Which one is decided by dateMode().
        Int32 year = 1970; /// year, range [1970, 2106]
        Int32 month = 1; /// month of year, range [1, 12]
        Int32 day = 1; /// day of month, range [1, 31]

        Int32 week = 1; /// ISO week of year, range [1, 53]
        Int32 day_of_week = 1; /// day of week, range [1, 7], 1 represents Monday, 2 represents Tuesday...

        Int32 day_of_year = 1; /// day of year, range [1, 366]

        bool is_year_of_era = false; /// If true, year is calculated from era and year of era, the latter cannot be zero or negative.
        bool has_year = false; /// Whether a calendar year was parsed (a century alone or a week-year does not count).
        bool has_century = false; /// Whether a century (`%C`, Joda `C`) was parsed. It is stored in `year` if no calendar year was.

        Int32 week_year = 1970; /// ISO week-year (`%G`, `%g`, Joda `xxxx`), kept apart from `year`: they differ near January 1.
        bool has_week_year = false;
        bool week_year_starts_week_date = false; /// Whether a week-year alone means a week date (Joda `xxxx`) or a plain year (`%G`).

        /// Which date fields were parsed. Setters only record them; the date is built from them in buildDateTime.
        bool has_month = false;
        bool has_day_of_month = false;
        bool has_day_of_year = false;
        bool has_week = false;
        bool has_day_of_week = false;

        /// If hour_starts_at_1 = true, is_hour_of_half_day = true, hour's range is [1, 12]
        /// If hour_starts_at_1 = true, is_hour_of_half_day = false, hour's range is [1, 24]
        /// If hour_starts_at_1 = false, is_hour_of_half_day = true, hour's range is [0, 11]
        /// If hour_starts_at_1 = false, is_hour_of_half_day = false, hour's range is [0, 23]
        Int32 hour = 0;
        Int32 minute = 0; /// range [0, 59]
        Int32 second = 0; /// range [0, 59]
        Int32 microsecond = 0; /// range [0, 999999]
        UInt32 scale = 0; /// scale of the result DateTime64. Always 6 for ParseSytax == MySQL, [0, 6] for ParseSyntax == Joda.

        bool is_am = true; /// If is_hour_of_half_day = true and is_am = false (i.e. pm) then add 12 hours to the result DateTime
        bool hour_starts_at_1 = false; /// Whether the hour is clockhour
        bool is_hour_of_half_day = false; /// Whether the hour is of half day

        bool has_time_zone_offset = false; /// If true, timezone offset is explicitly specified.
        Int64 time_zone_offset = 0; /// Offset in seconds between current timezone to UTC.

        static bool yearIsInValidRange(Int32 y) { return y >= min_local_year && y <= max_year; }

        void reset()
        {
            year = 1970;
            month = 1;
            day = 1;

            week = 1;
            day_of_week = 1;

            day_of_year = 1;

            is_year_of_era = false;
            has_year = false;
            has_century = false;

            week_year = 1970;
            has_week_year = false;
            week_year_starts_week_date = false;

            has_month = false;
            has_day_of_month = false;
            has_day_of_year = false;
            has_week = false;
            has_day_of_week = false;

            hour = 0;
            minute = 0;
            second = 0;
            microsecond = 0;
            scale = 0;

            is_am = true;
            hour_starts_at_1 = false;
            is_hour_of_half_day = false;

            has_time_zone_offset = false;
            time_zone_offset = 0;
        }

        /// Input text is expected to be lowered by caller
        [[nodiscard]]
        VoidOrError setEra(const String & text)
        {
            if (text == "bc")
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Era BC exceeds the range of DateTime")
            else if (text != "ad")
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Unknown era {} (expected 'ad' or 'bc')", text)
            return {};
        }

        [[nodiscard]]
        VoidOrError setCentury(Int32 century)
        {
            if (century < 0 || century > 99)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for century must be in the range [0, 99]", century)

            /// A parsed year wins over the century in any order, as `setYear` does when it comes after the century.
            if (!has_year)
                year = 100 * century;
            has_century = true;
            return {};
        }

        [[nodiscard]]
        VoidOrError setYear(Int32 year_, bool is_year_of_era_ = false)
        {
            if (!yearIsInValidRange(year_))
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for year must be in the range [{}, {}]", year_, min_year, max_year)

            year = year_;
            has_year = true;
            is_year_of_era = is_year_of_era_;
            return {};
        }

        [[nodiscard]]
        VoidOrError setWeekYear(Int32 week_year_, bool starts_week_date)
        {
            if (!yearIsInValidRange(week_year_))
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for year must be in the range [{}, {}]", week_year_, min_year, max_year)

            week_year = week_year_;
            has_week_year = true;
            week_year_starts_week_date = starts_week_date;
            return {};
        }

        [[nodiscard]]
        VoidOrError setYear2(Int32 year_, bool is_week_year = false)
        {
            if (year_ >= 70 && year_ < 100)
                year_ += 1900;
            else if (year_ >= 0 && year_ < 70)
                year_ += 2000;
            else
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for year2 must be in the range [0, 99]", year_)

            if (is_week_year)
            {
                RETURN_ERROR_IF_FAILED(setWeekYear(year_, /* starts_week_date = */ false))
            }
            else
            {
                RETURN_ERROR_IF_FAILED(setYear(year_))
            }
            return {};
        }

        [[nodiscard]]
        VoidOrError setMonth(Int32 month_)
        {
            if (month_ < 1 || month_ > 12)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for month of year must be in the range [1, 12]", month_)

            month = month_;
            has_month = true;
            return {};
        }

        [[nodiscard]]
        VoidOrError setWeek(Int32 week_)
        {
            if (week_ < 1 || week_ > 53)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for week of week year must be in the range [1, 53]", week_)

            week = week_;
            has_week = true;
            return {};
        }

        [[nodiscard]]
        VoidOrError setDayOfYear(Int32 day_of_year_)
        {
            if (day_of_year_ < 1 || day_of_year_ > 366)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for day of year must be in the range [1, 366]", day_of_year_)

            day_of_year = day_of_year_;
            has_day_of_year = true;
            return {};
        }

        [[nodiscard]]
        VoidOrError setDayOfMonth(Int32 day_of_month)
        {
            if (day_of_month < 1 || day_of_month > 31)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for day of month must be in the range [1, 31]", day_of_month)

            day = day_of_month;
            has_day_of_month = true;
            return {};
        }

        [[nodiscard]]
        VoidOrError setDayOfWeek(Int32 day_of_week_)
        {
            if (day_of_week_ < 1 || day_of_week_ > 7)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for day of week must be in the range [1, 7]", day_of_week_)

            day_of_week = day_of_week_;
            has_day_of_week = true;
            return {};
        }

        /// Input text is expected to be lowered by caller
        [[nodiscard]]
        VoidOrError setAMPM(const String & text)
        {
            if (text == "am")
                is_am = true;
            else if (text == "pm")
                is_am = false;
            else
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Unknown half day of day: {}", text)
            return {};
        }

        [[nodiscard]]
        VoidOrError setHour(Int32 hour_, bool is_hour_of_half_day_ = false, bool hour_starts_at_1_ = false)
        {
            Int32 max_hour; // NOLINT(cppcoreguidelines-init-variables) -- assigned in every branch below before first read, hot path
            Int32 min_hour; // NOLINT(cppcoreguidelines-init-variables)
            Int32 new_hour = hour_;
            if (!is_hour_of_half_day_ && !hour_starts_at_1_)
            {
                max_hour = 23;
                min_hour = 0;
            }
            else if (!is_hour_of_half_day_ && hour_starts_at_1_)
            {
                max_hour = 24;
                min_hour = 1;
                new_hour = hour_ % 24;
            }
            else if (is_hour_of_half_day_ && !hour_starts_at_1_)
            {
                max_hour = 11;
                min_hour = 0;
            }
            else
            {
                max_hour = 12;
                min_hour = 1;
                new_hour = hour_ % 12;
            }

            if (hour_ < min_hour || hour_ > max_hour)
                RETURN_ERROR(
                    ErrorCodes::CANNOT_PARSE_DATETIME,
                    "Value {} for hour must be in the range [{}, {}] if_hour_of_half_day={} and hour_starts_at_1={}",
                    hour,
                    max_hour,
                    min_hour,
                    is_hour_of_half_day_,
                    hour_starts_at_1_)

            hour = new_hour;
            is_hour_of_half_day = is_hour_of_half_day_;
            hour_starts_at_1 = hour_starts_at_1_;
            return {};
        }

        [[nodiscard]]
        VoidOrError setMinute(Int32 minute_)
        {
            if (minute_ < 0 || minute_ > 59)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for minute must be in the range [0, 59]", minute_)

            minute = minute_;
            return {};
        }

        [[nodiscard]]
        VoidOrError setSecond(Int32 second_)
        {
            if (second_ < 0 || second_ > 59)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for second must be in the range [0, 59]", second_)

            second = second_;
            return {};
        }

        [[nodiscard]]
        VoidOrError setMicrosecond(Int32 microsecond_)
        {
            if (microsecond_ < 0 || microsecond_ > 999999)
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for microsecond must be in the range [0, 999999]", microsecond_)

            microsecond = microsecond_;
            return {};
        }

        void setScale(UInt32 scale_, ParseSyntax parse_syntax_)
        {
            /// Because the scale argument for parseDateTime*() is constant, always throw an exception (don't allow continuing to the
            /// next row like in other set* functions)
            if (parse_syntax_ == ParseSyntax::MySQL && scale_ != 6)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Precision {} is invalid (must be 6)", scale);
            else if (parse_syntax_ == ParseSyntax::Joda && scale_ > 6)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Precision {} is invalid (must be [0, 6])", scale_);

            scale = scale_;
        }

        /// For debug
        [[nodiscard]] [[maybe_unused]] String toString() const
        {
            String res;
            res += "year:" + std::to_string(year);
            res += ",";
            res += "month:" + std::to_string(month);
            res += ",";
            res += "day:" + std::to_string(day);
            res += ",";
            res += "hour:" + std::to_string(hour);
            res += ",";
            res += "minute:" + std::to_string(minute);
            res += ",";
            res += "second:" + std::to_string(second);
            res += ",";
            res += "AM:" + std::to_string(is_am);
            return res;
        }

        [[nodiscard]]
        static bool isLeapYear(Int32 year_) { return year_ % 4 == 0 && (year_ % 100 != 0 || year_ % 400 == 0); }

        [[nodiscard]]
        static bool isDateValid(Int32 year_, Int32 month_, Int32 day_)
        {
            /// The range of month[1, 12] and day[1, 31] already checked before
            bool leap = isLeapYear(year_);
            return (yearIsInValidRange(year_)) && ((leap && day_ <= leapDays[month_]) || (!leap && day_ <= normalDays[month_]));
        }

        [[nodiscard]]
        static bool isDayOfYearValid(Int32 year_, Int32 day_of_year_)
        {
            /// The range of day_of_year[1, 366] already checked before
            bool leap = isLeapYear(year_);
            return (yearIsInValidRange(year_)) && (day_of_year_ <= 365 + (leap ? 1 : 0));
        }

        [[nodiscard]]
        static Int32 extractISODayOfTheWeek(Int32 days_since_epoch)
        {
            if (days_since_epoch < 0)
            {
                // negative date: start off at 4 and cycle downwards
                return (7 - ((-days_since_epoch + 3) % 7));
            }

            // positive date: start off at 4 and cycle upwards
            return ((days_since_epoch + 3) % 7) + 1;
        }

        /// NOLINTBEGIN(readability-else-after-return)
        [[nodiscard]]
        static Int32OrError daysSinceEpochFromWeekDate(int32_t week_year_, int32_t week_of_year_, int32_t day_of_week_)
        {
            /// The range of week_of_year[1, 53], day_of_week[1, 7] already checked before
            if (!yearIsInValidRange(week_year_))
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Invalid week year {}", week_year_)

            if (week_of_year_ == 53)
            {
                Int32 days_since_epoch_of_jan_first = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(days_since_epoch_of_jan_first, (daysSinceEpochFromDate(week_year_, 1, 1)))
                Int32 first_day_of_week_year = extractISODayOfTheWeek(days_since_epoch_of_jan_first);
                if (first_day_of_week_year != 4 && !(isLeapYear(week_year_) && first_day_of_week_year == 3))
                    RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Invalid week 53 for ISO week year {}", week_year_)
            }

            Int32 days_since_epoch_of_jan_fourth = 0;
            ASSIGN_RESULT_OR_RETURN_ERROR(days_since_epoch_of_jan_fourth, (daysSinceEpochFromDate(week_year_, 1, 4)))
            Int32 first_day_of_week_year = extractISODayOfTheWeek(days_since_epoch_of_jan_fourth);
            return days_since_epoch_of_jan_fourth - (first_day_of_week_year - 1) + 7 * (week_of_year_ - 1) + day_of_week_ - 1;
        }

        [[nodiscard]]
        static Int32OrError daysSinceEpochFromDayOfYear(Int32 year_, Int32 day_of_year_)
        {
            if (!isDayOfYearValid(year_, day_of_year_))
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Invalid day of year, out of range (year: {} day of year: {})", year_, day_of_year_)

            Int32 res = 0;
            ASSIGN_RESULT_OR_RETURN_ERROR(res, (daysSinceEpochFromDate(year_, 1, 1)))
            res += day_of_year_ - 1;
            return res;
        }

        [[nodiscard]]
        static ALWAYS_INLINE Int32OrError daysSinceEpochFromDate(Int32 year_, Int32 month_, Int32 day_)
        {
            if (!isDateValid(year_, month_, day_))
                RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Invalid date, out of range (year: {} month: {} day_of_month: {})", year_, month_, day_)
            /// Days from the epoch (1970-01-01) to the first day of `year_`, in the proleptic Gregorian
            /// calendar (Howard Hinnant's days_from_civil specialised to January 1). Computed rather than
            /// looked up in a table so the whole supported [0000, 9999] range works, not just years near the epoch.
            const Int32 y = year_ - 1;
            const Int32 era = (y >= 0 ? y : y - 399) / 400;
            const Int32 year_of_era = y - era * 400;
            Int32 res = era * 146097 + (year_of_era * 365 + year_of_era / 4 - year_of_era / 100) + 306 - 719468;
            res += isLeapYear(year_) ? cumulativeLeapDays[month_ - 1] : cumulativeDays[month_ - 1];
            res += day_ - 1;
            return res;
        }

        enum class DateMode : uint8_t
        {
            Calendar, /// year, month, day of month
            DayOfYear, /// year, day of year
            WeekDate, /// ISO week-year, week, day of week
        };

        /// Decides how the date is built from the parsed fields, independent of the order of the specifiers.
        /// The most specific fields win: a month or day of month, then a day of year, then a week or day of week.
        /// Fields of the other forms are ignored. A week-year alone gives a week date only for Joda `xxxx`.
        [[nodiscard]]
        DateMode dateMode() const
        {
            if (has_month || has_day_of_month)
                return DateMode::Calendar;
            if (has_day_of_year)
                return DateMode::DayOfYear;
            if (has_week || has_day_of_week || (has_week_year && week_year_starts_week_date))
                return DateMode::WeekDate;
            return DateMode::Calendar;
        }

        /// The year used when the format has none: 2000 if any date field was parsed, otherwise 1970.
        [[nodiscard]]
        Int32 defaultYear() const
        {
            const bool has_date_field = has_month || has_day_of_month || has_day_of_year || has_week || has_day_of_week;
            return has_date_field ? 2000 : 1970;
        }

        /// The year of a calendar date or a day of the year: the parsed year, else the week-year, else the century.
        [[nodiscard]]
        Int32 calendarYear() const
        {
            if (has_year)
                return year;
            if (has_week_year)
                return week_year;
            if (has_century)
                return year;
            return defaultYear();
        }

        /// The year of an ISO week date: the week-year, else the parsed year or century.
        [[nodiscard]]
        Int32 isoWeekYear() const
        {
            if (has_week_year)
                return week_year;
            if (has_year || has_century)
                return year;
            return defaultYear();
        }

        [[nodiscard]]
        NO_SANITIZE_UNSIGNED_OVERFLOW
        Int64OrError buildDateTime(const DateLUTImpl & time_zone)
        {
            /// The hour of a half-day clock is stored in [0, 11], and PM adds 12 hours to it. They are added to a copy: for a
            /// time zone name in the string (`z` in Joda syntax), this function also runs before the final conversion, so
            /// adding them to `hour` itself added them twice.
            const Int32 hour_of_day = is_hour_of_half_day && !is_am ? hour + 12 : hour;

            // Convert the parsed date/time into a timestamp.
            const DateMode mode = dateMode();
            const Int32 calendar_year = calendarYear();
            Int32 days_since_epoch = 0;
            switch (mode)
            {
                case DateMode::WeekDate:
                    ASSIGN_RESULT_OR_RETURN_ERROR(days_since_epoch, daysSinceEpochFromWeekDate(isoWeekYear(), week, day_of_week))
                    break;
                case DateMode::DayOfYear:
                    ASSIGN_RESULT_OR_RETURN_ERROR(days_since_epoch, daysSinceEpochFromDayOfYear(calendar_year, day_of_year))
                    break;
                case DateMode::Calendar:
                    ASSIGN_RESULT_OR_RETURN_ERROR(days_since_epoch, daysSinceEpochFromDate(calendar_year, month, day))
                    break;
            }

            Int64 seconds_since_epoch = days_since_epoch * 86400UZ + hour_of_day * 3600UZ + minute * 60UZ + second;

            /// Time zone is not specified, use local time zone
            if (!has_time_zone_offset)
            {
                /// Convert the local time as `toDateTime` does. The offset at `seconds_since_epoch`, which is the local
                /// time read as UTC, can be the one from the other side of a daylight saving time change.
                auto local_year = static_cast<Int16>(calendar_year);
                auto local_month = static_cast<UInt8>(month);
                auto local_day = static_cast<UInt8>(day);
                /// For a week date or a day of the year, take the calendar date from the day number.
                if (mode != DateMode::Calendar)
                {
                    const auto values = time_zone.getValues(ExtendedDayNum(days_since_epoch));
                    local_year = values.year;
                    local_month = values.month;
                    local_day = values.day_of_month;
                }
                time_zone_offset = seconds_since_epoch
                    - time_zone.makeDateTime(
                        local_year,
                        local_month,
                        local_day,
                        static_cast<UInt8>(hour_of_day),
                        static_cast<UInt8>(minute),
                        static_cast<UInt8>(second));
            }

            /// Time zone is specified in format string.
            seconds_since_epoch -= time_zone_offset;
            if constexpr (return_type == ReturnType::DateTime)
            {
                if (seconds_since_epoch < 0)
                {
                    /// The year was accepted for a time zone west of UTC. A value before the epoch with a year
                    /// before 1970 still reports the year, as it did before.
                    const Int32 parsed_year = mode == DateMode::WeekDate ? isoWeekYear() : calendar_year;
                    if (parsed_year < 1970)
                        RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Value {} for year must be in the range [{}, {}]", parsed_year, min_year, max_year)
                    RETURN_ERROR(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Seconds since epoch is negative")
                }
            }

            return seconds_since_epoch;
        }
    };

    /// _FUNC_(str[, format, timezone])
    template <typename Name, ParseSyntax parse_syntax, ReturnType return_type, ErrorHandling error_handling>
    class FunctionParseDateTimeImpl final : public IFunction
    {
    public:
        const bool mysql_M_is_month_name;
        const bool mysql_parse_ckl_without_leading_zeros;
        const bool mysql_e_requires_space_padding;

        static constexpr auto name = Name::name;
        static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionParseDateTimeImpl>(context); }

        static constexpr FunctionResultSetting mysql_result_settings[]
            = {Setting::formatdatetime_parsedatetime_m_is_month_name,
               Setting::parsedatetime_parse_without_leading_zeros,
               Setting::parsedatetime_e_requires_space_padding,
               Setting::session_timezone};
        static constexpr FunctionResultSetting joda_result_settings[] = {Setting::session_timezone};
        static constexpr FunctionResultSettings result_settings
            = parse_syntax == ParseSyntax::MySQL ? FunctionResultSettings(mysql_result_settings) : FunctionResultSettings(joda_result_settings);

        /// A nonempty time zone argument, after the text and the format, places the parsed time instead of the session, unless a Joda
        /// format reads the time zone from the text, which can be empty.
        [[nodiscard]] bool resultSettingsDependOnConstants() const override { return true; }

        [[nodiscard]] bool resultDependsOnSettingOfConstants(
            const FunctionResultSetting & setting, const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/) const override
        {
            if (setting != FunctionResultSetting(Setting::session_timezone) || arguments.size() < 3 || !arguments[2].column)
                return true;
            const Field time_zone = (*arguments[2].column)[0];
            if (time_zone.getType() != Field::Types::String || time_zone.safeGet<String>().empty())
                return true;
            if constexpr (parse_syntax == ParseSyntax::Joda)
            {
                if (!arguments[1].column)
                    return true;
                const Field format = (*arguments[1].column)[0];
                return format.getType() != Field::Types::String || format.safeGet<String>().contains('z');
            }
            return false;
        }

        explicit FunctionParseDateTimeImpl(ContextPtr context)
            : mysql_M_is_month_name(context->getSettingsRef()[Setting::formatdatetime_parsedatetime_m_is_month_name])
            , mysql_parse_ckl_without_leading_zeros(context->getSettingsRef()[Setting::parsedatetime_parse_without_leading_zeros])
            , mysql_e_requires_space_padding(context->getSettingsRef()[Setting::parsedatetime_e_requires_space_padding])
        {
        }

        [[nodiscard]] String getName() const override { return name; }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
        /// A `LowCardinality` dictionary always holds the type's default value at index 0, even when no
        /// row references it, so the throwing variant must not be executed on the whole dictionary -
        /// the empty string is not a date and it would fail on entirely valid data.
        [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return error_handling != ErrorHandling::Exception; }
        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
        [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2}; }
        [[nodiscard]] bool isVariadic() const override { return true; }
        [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

        /// Documentation-only — the override below is authoritative (it computes
        /// the DateTime64 scale from the number of `S` placeholders in the
        /// format string, and attaches the timezone from the optional third arg).
        [[nodiscard]] String getSignatureString() const override
        {
            String result;
            if constexpr (return_type == ReturnType::DateTime)
                result = "DateTime";
            else
                result = "DateTime64";
            if constexpr (error_handling == ErrorHandling::Null)
                result = "Nullable(" + result + ")";
            return "(String, [const String], [const String]) -> " + result;
        }

        /// There is no types-only answer: the result type depends on the *values* of the optional
        /// arguments — the timezone comes from the third argument and, for the `DateTime64`
        /// non-MySQL syntax, the scale is the number of `S` placeholders in the format string.
        /// Decline this entry point instead of letting the documentation-only signature above
        /// answer with a timezone-less `DateTime`/scale-0 `DateTime64`.
        [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & /*arguments*/) const override
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "getReturnType is not implemented for {}: the result type can only be derived "
                "when the values of the format and timezone arguments are known",
                getName());
        }

        [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
        {
            FunctionArgumentDescriptors mandatory_args{
                {"time", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), nullptr, "String"}
            };
            FunctionArgumentDescriptors optional_args{
                {"format", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String"},
                {"timezone", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isString), &isConstArgumentColumn, "const String"}
            };
            validateFunctionArguments(*this, arguments, mandatory_args, optional_args);

            String time_zone_name = getTimeZone(arguments).getTimeZone();
            DataTypePtr data_type;
            if constexpr (return_type == ReturnType::DateTime)
            {
                data_type = make_intrusive<DataTypeDateTime>(time_zone_name);
            }
            else
            {
                if constexpr (parse_syntax == ParseSyntax::MySQL)
                {
                    data_type = make_intrusive<DataTypeDateTime64>(6, time_zone_name);
                }
                else
                {
                    /// The precision of the return type is the number of 'S' placeholders.
                    String format = getFormat(arguments);
                    VectorWithMemoryTracking<Instruction> instructions = parseFormat(format);
                    size_t s_count = 0;
                    for (const auto & instruction : instructions)
                    {
                        const String & fragment = instruction.getFragment();
                        for (char c : fragment)
                        {
                            if (c == 'S')
                                ++s_count;
                            else
                                break;
                        }
                        if (s_count > 0)
                            break;
                    }
                    data_type = make_intrusive<DataTypeDateTime64>(static_cast<UInt32>(s_count), time_zone_name);
                }
            }

            if (error_handling == ErrorHandling::Null)
                return make_intrusive<DataTypeNullable>(data_type);
            return data_type;
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
        {
            DataTypePtr result_type_without_nullable;
            if constexpr (error_handling == ErrorHandling::Null)
                result_type_without_nullable = removeNullable(result_type); /// Remove Nullable wrapper. It will be added back later.
            else
                result_type_without_nullable = result_type;

            if constexpr (return_type == ReturnType::DateTime)
            {
                MutableColumnPtr col_res = ColumnDateTime::create(input_rows_count);
                ColumnDateTime * col_datetime = assert_cast<ColumnDateTime *>(col_res.get());
                return executeImpl2<DataTypeDateTime::FieldType>(arguments, result_type, input_rows_count, col_res, col_datetime->getData());
            }
            else
            {
                const auto * result_type_without_nullable_cast = checkAndGetDataType<DataTypeDateTime64>(result_type_without_nullable.get());
                MutableColumnPtr col_res = ColumnDateTime64::create(input_rows_count, result_type_without_nullable_cast->getScale());
                ColumnDateTime64 * col_datetime64 = assert_cast<ColumnDateTime64 *>(col_res.get());
                return executeImpl2<DataTypeDateTime64::FieldType>(arguments, result_type, input_rows_count, col_res, col_datetime64->getData());
            }
        }

        template<typename T>
        ColumnPtr executeImpl2(
            const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count,
            MutableColumnPtr & col_res, PaddedPODArray<T> & res_data) const
        {
            const auto * col_str = checkAndGetColumn<ColumnString>(arguments[0].column.get());
            if (!col_str)
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal type in 1st ('time') argument of function {}. Must be String.",
                    getName());

            Int64 multiplier = 0;
            UInt32 scale = 0;
            if constexpr (return_type == ReturnType::DateTime64)
            {
                const DataTypeDateTime64 * result_type_without_nullable_cast = checkAndGetDataType<DataTypeDateTime64>(removeNullable(result_type).get());
                scale = result_type_without_nullable_cast->getScale();
                multiplier = DecimalUtils::scaleMultiplier<DateTime64>(scale);
            }

            ColumnUInt8::MutablePtr col_null_map;
            if constexpr (error_handling == ErrorHandling::Null)
                col_null_map = ColumnUInt8::create(input_rows_count, false);

            const String format = getFormat(arguments);
            const VectorWithMemoryTracking<Instruction> instructions = parseFormat(format);
            const auto & time_zone = getTimeZone(arguments);

            ParsedValue<error_handling, return_type> datetime;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                datetime.reset();
                if constexpr (return_type == ReturnType::DateTime64)
                    datetime.setScale(scale, parse_syntax);

                std::string_view str_ref = col_str->getDataAt(i);
                Pos cur = str_ref.data();
                Pos end = str_ref.data() + str_ref.size();
                bool error = false;

                for (const auto & instruction : instructions)
                {
                    if (auto result = instruction.perform(cur, end, datetime); result.has_value())
                    {
                        cur = *result;
                    }
                    else
                    {
                        if constexpr (error_handling == ErrorHandling::Zero)
                        {
                            res_data[i] = 0;
                            error = true;
                            break;
                        }
                        else if constexpr (error_handling == ErrorHandling::Null)
                        {
                            res_data[i] = 0;
                            col_null_map->getData()[i] = 1;
                            error = true;
                            break;
                        }
                        else
                        {
                            static_assert(error_handling == ErrorHandling::Exception);
                            const ErrorCodeAndMessage & err = result.error();
                            throw Exception(err.error_code, "{}", err.error_message);
                        }
                    }
                }

                if (error)
                    continue;

                Int64OrError result = 0;
                /// Ensure all input was consumed
                if (cur < end)
                {
                    result = std::unexpected(ErrorCodeAndMessage(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Invalid format input {} is malformed at {}",
                        str_ref,
                        std::string_view(cur, end - cur)));
                }

                if (result.has_value())
                {
                    if (result = datetime.buildDateTime(time_zone); result.has_value())
                    {
                        if constexpr (return_type == ReturnType::DateTime)
                        {
                            if (*result > std::numeric_limits<UInt32>::max()) [[unlikely]]
                                result = std::unexpected(ErrorCodeAndMessage(
                                    ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Seconds since epoch exceeds the maximum DateTime value"));
                            else
                                res_data[i] = static_cast<UInt32>(*result);
                        }
                        else
                            res_data[i] = static_cast<Int64>(*result) * multiplier + datetime.microsecond;
                    }
                }

                if (!result.has_value())
                {
                    if constexpr (error_handling == ErrorHandling::Zero)
                    {
                        res_data[i] = 0;
                    }
                    else if constexpr (error_handling == ErrorHandling::Null)
                    {
                        res_data[i] = 0;
                        col_null_map->getData()[i] = 1;
                    }
                    else
                    {
                        static_assert(error_handling == ErrorHandling::Exception);
                        const ErrorCodeAndMessage & err = result.error();
                        throw Exception(err.error_code, "{}", err.error_message);
                    }
                }
            }
            if constexpr (error_handling == ErrorHandling::Null)
                return ColumnNullable::create(std::move(col_res), std::move(col_null_map));
            else
                return std::move(col_res);
        }

    private:
        class Instruction
        {
        private:
            enum class NeedCheckSpace : uint8_t
            {
                Yes,
                No
            };

            using Func = std::conditional_t<
                parse_syntax == ParseSyntax::MySQL,
                PosOrError (*)(Pos, Pos, const String &, ParsedValue<error_handling, return_type> &),
                std::function<PosOrError(Pos, Pos, const String &, ParsedValue<error_handling, return_type> &)>>;
            const Func func{};
            const String func_name;
            const String literal; /// Only used when current instruction parses literal
            const String fragment; /// Parsed fragments in MySQL or Joda format string

        public:
            explicit Instruction(Func && func_, const char * func_name_, const std::string_view & fragment_)
                : func(std::move(func_)), func_name(func_name_), fragment(fragment_)
            {
            }

            explicit Instruction(const String & literal_) : literal(literal_), fragment("LITERAL") { }
            explicit Instruction(String && literal_) : literal(std::move(literal_)), fragment("LITERAL") { }

            [[nodiscard]] const String & getFragment() const { return fragment; }

            /// For debug
            [[nodiscard]] [[maybe_unused]] String toString() const
            {
                if (func)
                    return "func:" + func_name + ",fragment:" + fragment;
                return "literal:" + literal + ",fragment:" + fragment;
            }

            [[nodiscard]]
            PosOrError perform(Pos cur, Pos end, ParsedValue<error_handling, return_type> & parsed_value) const
            {
                if (func)
                    return func(cur, end, fragment, parsed_value);

                /// literal:
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, literal.size(), "insufficient space to parse literal", fragment))
                if (literal.size() == 1 ? *cur != literal[0] : std::string_view(cur, literal.size()) != literal)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because literal {} is expected but {} provided",
                        fragment,
                        std::string_view(cur, end - cur),
                        literal,
                        std::string_view(cur, literal.size()))
                cur += literal.size();
                return cur;
            }

            template <typename T, NeedCheckSpace need_check_space>
            [[nodiscard]]
            static ALWAYS_INLINE PosOrError readNumber2(Pos cur, Pos end, [[maybe_unused]] const String & fragment, T & res)
            {
                if constexpr (need_check_space == NeedCheckSpace::Yes)
                    RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 2, "readNumber2 requires size >= 2", fragment))

                res = (*cur - '0');
                ++cur;
                res = res * 10 + (*cur - '0');
                ++cur;
                return cur;
            }

            [[nodiscard]]
            static ALWAYS_INLINE PosOrError readDayOfMonthNumber(Pos cur, Pos end, const String & fragment, Int32 & day_of_month)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 2, "two digits are expected for day of month", fragment))
                if (cur[0] < '0' || cur[0] > '9' || cur[1] < '0' || cur[1] > '9') [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because two digits are expected for day of month",
                        fragment,
                        std::string_view(cur, end - cur))

                return readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, day_of_month);
            }

            template <typename T, NeedCheckSpace need_check_space>
            [[nodiscard]]
            static ALWAYS_INLINE PosOrError readNumber3(Pos cur, Pos end, [[maybe_unused]] const String & fragment, T & res)
            {
                if constexpr (need_check_space == NeedCheckSpace::Yes)
                    RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 3, "readNumber3 requires size >= 3", fragment))
                res = (*cur - '0');
                ++cur;
                res = res * 10 + (*cur - '0');
                ++cur;
                res = res * 10 + (*cur - '0');
                ++cur;
                return cur;
            }

            template <typename T, NeedCheckSpace need_check_space>
            [[nodiscard]]
            static ALWAYS_INLINE PosOrError readNumber4(Pos cur, Pos end, [[maybe_unused]] const String & fragment, T & res)
            {
                if constexpr (need_check_space == NeedCheckSpace::Yes)
                    RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 4, "readNumber4 requires size >= 4", fragment))

                res = (*cur - '0');
                ++cur;
                res = res * 10 + (*cur - '0');
                ++cur;
                res = res * 10 + (*cur - '0');
                ++cur;
                res = res * 10 + (*cur - '0');
                ++cur;
                return cur;
            }

            [[nodiscard]]
            static VoidOrError checkSpace(Pos cur, Pos end, size_t len, std::string_view msg, const String & fragment)
            {
                if (cur > end || static_cast<size_t>(end - cur) < len) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        msg)
                return {};
            }

            template <NeedCheckSpace need_check_space>
            [[nodiscard]]
            static PosOrError assertChar(Pos cur, Pos end, char expected, const String & fragment)
            {
                if constexpr (need_check_space == NeedCheckSpace::Yes)
                    RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 1, "assertChar requires size >= 1", fragment))

                if (*cur != expected) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because char {} is expected but {} provided",
                        fragment,
                        std::string_view(cur, end - cur),
                        String(1, expected),
                        String(1, *cur))

                ++cur;
                return cur;
            }

            template <NeedCheckSpace need_check_space>
            [[nodiscard]]
            static PosOrError assertNumber(Pos cur, Pos end, const String & fragment)
            {
                if constexpr (need_check_space == NeedCheckSpace::Yes)
                    RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 1, "assertNumber requires size >= 1", fragment))

                if (*cur < '0' || *cur > '9') [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because {} is not a number",
                        fragment,
                        std::string_view(cur, end - cur),
                        String(1, *cur))

                ++cur;
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfWeekTextShort(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 3, "mysqlDayOfWeekTextShort requires size >= 3", fragment))

                const DateName * date_name = findDateName(day_of_week_names, cur);
                if (!date_name)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because of unknown day of week short text {} ",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur, 3)))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfWeek(date_name->value))
                cur += 3;
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlMonthOfYearTextShort(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 3, "mysqlMonthOfYearTextShort requires size >= 3", fragment))

                const DateName * date_name = findDateName(month_names, cur);
                if (!date_name)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because of unknown month of year short text {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur, 3)))

                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(date_name->value))
                cur += 3;
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlMonthOfYearTextLong(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 3, "mysqlMonthOfYearTextLong requires size >= 3", fragment))
                const DateName * date_name = findDateName(month_names, cur);
                if (!date_name)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse first part of fragment {} from {} because of unknown month of year text: {}",
                        fragment, std::string_view(cur, end - cur), toLowerCopyASCII(std::string_view(cur, 3)))
                cur += 3;

                size_t expected_remaining_size = date_name->rest.size();
                if (cur > end || static_cast<size_t>(end - cur) < expected_remaining_size) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because mysqlMonthOfYearTextLong requires the second part size >= {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        expected_remaining_size)
                if (!equalsCaseInsensitive(std::string_view(cur, expected_remaining_size), date_name->rest))
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse second part of fragment {} from {} because of unknown month of year text: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur - 3, 3 + expected_remaining_size)))
                cur += expected_remaining_size;

                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(date_name->value))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlMonth(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, month)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(month))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlMonthWithoutLeadingZero(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, readNumberWithVariableLength(cur, end, false, false, false, 1, 2, fragment, month))
                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(month))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlCentury(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 century = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, century)))
                RETURN_ERROR_IF_FAILED(parsed_value.setCentury(century))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfMonth(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 day_of_month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, readDayOfMonthNumber(cur, end, fragment, day_of_month))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfMonth(day_of_month))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlAmericanDate(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 8, "mysqlAmericanDate requires size >= 8", fragment))

                Int32 month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, month)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, '/', fragment)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(month))

                Int32 day = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, readDayOfMonthNumber(cur, end, fragment, day))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, '/', fragment)))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfMonth(day))

                Int32 year = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setYear(year + 2000))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfMonthMandatorySpacePadding(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 2, "mysqlDayOfMonthMandatorySpacePadding requires size >= 2", fragment))

                Int32 day_of_month = *cur == ' ' ? 0 : (*cur - '0');
                ++cur;

                day_of_month = 10 * day_of_month + (*cur - '0');
                ++cur;

                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfMonth(day_of_month))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfMonthOptionalSpacePadding(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 1, "mysqlDayOfMonthOptionalSpacePadding requires size >= 1", fragment))

                while (cur < end && *cur == ' ')
                    ++cur;

                Int32 day_of_month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, readNumberWithVariableLength(cur, end, false, false, false, 1, 2, fragment, day_of_month))

                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfMonth(day_of_month))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlISO8601Date(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 10, "mysqlISO8601Date requires size >= 10", fragment))

                Int32 year = 0;
                Int32 month = 0;
                Int32 day = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber4<Int32, NeedCheckSpace::No>(cur, end, fragment, year)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, '-', fragment)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, month)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, '-', fragment)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, readDayOfMonthNumber(cur, end, fragment, day))

                RETURN_ERROR_IF_FAILED(parsed_value.setYear(year))
                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(month))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfMonth(day))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlISO8601Year2(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 year2 = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, year2)))
                RETURN_ERROR_IF_FAILED(parsed_value.setYear2(year2, /* is_week_year = */ true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlISO8601Year4(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 year = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber4<Int32, NeedCheckSpace::Yes>(cur, end, fragment, year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setWeekYear(year, /* starts_week_date = */ false))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfYear(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 day_of_year = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber3<Int32, NeedCheckSpace::Yes>(cur, end, fragment, day_of_year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfYear(day_of_year))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfWeek(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 1, "mysqlDayOfWeek requires size >= 1", fragment))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfWeek(*cur - '0'))
                ++cur;
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlISO8601Week(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 week = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, week)))
                RETURN_ERROR_IF_FAILED(parsed_value.setWeek(week))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfWeek0To6(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 1, "mysqlDayOfWeek0To6 requires size >= 1", fragment))

                Int32 day_of_week = *cur - '0';
                if (day_of_week == 0)
                    day_of_week = 7;

                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfWeek(day_of_week))
                ++cur;
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlDayOfWeekTextLong(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 6, "mysqlDayOfWeekTextLong requires size >= 6", fragment))
                const DateName * date_name = findDateName(day_of_week_names, cur);
                if (!date_name)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse first part of fragment {} from {} because of unknown day of week text: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur, 3)))
                cur += 3;

                size_t expected_remaining_size = date_name->rest.size();
                if (cur > end || static_cast<size_t>(end - cur) < expected_remaining_size) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because mysqlDayOfWeekTextLong requires the second part size >= {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        expected_remaining_size)
                if (!equalsCaseInsensitive(std::string_view(cur, expected_remaining_size), date_name->rest))
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse second part of fragment {} from {} because of unknown day of week text: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur - 3, 3 + expected_remaining_size)))
                cur += expected_remaining_size;

                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfWeek(date_name->value))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlYear2(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 year2 = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, year2)))
                RETURN_ERROR_IF_FAILED(parsed_value.setYear2(year2))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlYear4(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 year = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber4<Int32, NeedCheckSpace::Yes>(cur, end, fragment, year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setYear(year))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlTimezoneOffset(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 5, "mysqlTimezoneOffset requires size >= 5", fragment))

                Int32 sign = 0;
                if (*cur == '-')
                    sign = -1;
                else if (*cur == '+')
                    sign = 1;
                else
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because of unknown sign time zone offset: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        std::string_view(cur, 1))
                ++cur;

                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, hour)))
                if (hour < 0 || hour > 23)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because the hour of time zone offset not in range [0, 23]: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        hour)

                Int32 minute = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, minute)))
                if (minute < 0 || minute > 59)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because the minute of time zone offset not in range [0, 59]: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        minute)

                parsed_value.has_time_zone_offset = true;
                parsed_value.time_zone_offset = sign * (hour * 3600 + minute * 60);
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlMinute(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 minute = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, minute)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMinute(minute))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlAMPM(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 2, "mysqlAMPM requires size >= 2", fragment))

                String text(cur, 2);
                boost::to_lower(text);
                RETURN_ERROR_IF_FAILED(parsed_value.setAMPM(text))
                cur += 2;
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlHHMM12(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 8, "mysqlHHMM12 requires size >= 8", fragment))

                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, hour)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, ':', fragment)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, true, true))
                Int32 minute = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, minute)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, ' ', fragment)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMinute(minute))

                ASSIGN_RESULT_OR_RETURN_ERROR(cur, mysqlAMPM(cur, end, fragment, parsed_value))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlHHMM24(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 5, "mysqlHHMM24 requires size >= 5", fragment))

                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, hour)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, ':', fragment)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, false, false))
                Int32 minute = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, minute)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMinute(minute))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlSecond(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 second = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, second)))
                RETURN_ERROR_IF_FAILED(parsed_value.setSecond(second))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlMicrosecond(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                /// Like MySQL's `STR_TO_DATE`, `%f` accepts between 1 and 6 fractional digits and interprets them as
                /// left-aligned microseconds, i.e. a shorter fragment is right-padded with zeros ('123' means 123000).
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 1, "mysqlMicrosecond requires size >= 1", fragment))

                Int32 microsecond = 0;
                size_t num_digits = 0;
                for (; num_digits < 6 && cur < end && *cur >= '0' && *cur <= '9'; ++num_digits)
                {
                    microsecond = microsecond * 10 + (*cur - '0');
                    ++cur;
                }

                if (num_digits == 0)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because read number failed",
                        fragment,
                        std::string_view(cur, end - cur))

                if constexpr (return_type != ReturnType::DateTime)
                {
                    if (parsed_value.scale != 6)
                        RETURN_ERROR(
                            ErrorCodes::CANNOT_PARSE_DATETIME,
                            "Unable to parse fragment {} from {} because the datetime scale {} is not 6",
                            fragment,
                            std::string_view(cur, end - cur),
                            std::to_string(parsed_value.scale))

                    for (size_t i = num_digits; i < 6; ++i)
                        microsecond *= 10;
                    RETURN_ERROR_IF_FAILED(parsed_value.setMicrosecond(microsecond))
                }
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlISO8601Time(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 8, "mysqlISO8601Time requires size >= 8", fragment))

                Int32 hour = 0;
                Int32 minute = 0;
                Int32 second = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, hour)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, ':', fragment)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, minute)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (assertChar<NeedCheckSpace::No>(cur, end, ':', fragment)))
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::No>(cur, end, fragment, second)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, false, false))
                RETURN_ERROR_IF_FAILED(parsed_value.setMinute(minute))
                RETURN_ERROR_IF_FAILED(parsed_value.setSecond(second))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlHour12(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, true, true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlHour12WithoutLeadingZero(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, 1, 2, fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, true, true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlHour24(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumber2<Int32, NeedCheckSpace::Yes>(cur, end, fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, false, false))
                return cur;
            }

            [[nodiscard]]
            static PosOrError mysqlHour24WithoutLeadingZero(Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, 1, 2, fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, false, false))
                return cur;
            }

            [[nodiscard]]
            static PosOrError readNumberWithVariableLength(
                Pos cur,
                Pos end,
                bool allow_negative,
                bool allow_plus_sign,
                bool is_year,
                size_t repetitions,
                size_t max_digits_to_read,
                const String & fragment,
                Int32 & result)
            {

                bool negative = false;
                if (allow_negative && cur < end && *cur == '-')
                {
                    negative = true;
                    ++cur;
                }
                else if (allow_plus_sign && cur < end && *cur == '+')
                {
                    negative = false;
                    ++cur;
                }

                Int64 number = 0;
                const Pos start = cur;

                /// Avoid integer overflow in (*)
                if (max_digits_to_read >= std::numeric_limits<decltype(number)>::digits10) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because max_digits_to_read is too big",
                        fragment,
                        std::string_view(start, cur - start))

                if (is_year && repetitions == 2)
                {
                    // If abbreviated two year digit is provided in format string, try to read
                    // in two digits of year and convert to appropriate full length year The
                    // two-digit mapping is as follows: [00, 69] -> [2000, 2069]
                    //                                  [70, 99] -> [1970, 1999]
                    // If more than two digits are provided, then simply read in full year
                    // normally without conversion
                    size_t count = 0;
                    while (cur < end && static_cast<size_t>(cur - start) < max_digits_to_read && *cur >= '0' && *cur <= '9')
                    {
                        number = number * 10 + (*cur - '0'); /// (*)
                        ++cur;
                        ++count;
                    }
                    if (count == 2)
                    {
                        if (number >= 70)
                            number += 1900;
                        else if (number >= 0 && number < 70)
                            number += 2000;
                    }
                    else
                    {
                        while (cur < end && static_cast<size_t>(cur - start) < max_digits_to_read && *cur >= '0' && *cur <= '9')
                        {
                            number = number * 10 + (*cur - '0'); /// (*)
                            ++cur;
                        }
                    }
                }
                else
                {
                    while (cur < end && static_cast<size_t>(cur - start) < max_digits_to_read && *cur >= '0' && *cur <= '9')
                    {
                        number = number * 10 + (*cur - '0');
                        ++cur;
                    }
                }

                if (negative)
                    number *= -1;

                /// Need to have read at least one digit.
                if (cur == start) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because read number failed",
                        fragment,
                        std::string_view(cur, end - cur))

                /// Check if number exceeds the range of Int32
                if (number < std::numeric_limits<Int32>::min() || number > std::numeric_limits<Int32>::max()) [[unlikely]]
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because number is out of range of Int32",
                        fragment,
                        std::string_view(start, cur - start))

                result = static_cast<Int32>(number);

                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaEra(int, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 2, "jodaEra requires size >= 2", fragment))

                String era(cur, 2);
                boost::to_lower(era);
                RETURN_ERROR_IF_FAILED(parsed_value.setEra(era))
                cur += 2;
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaCenturyOfEra(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 century = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, repetitions, fragment, century)))
                RETURN_ERROR_IF_FAILED(parsed_value.setCentury(century))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaYearOfEra(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 year_of_era = 0;
                size_t max_digits = repetitions > 2 ? std::max<size_t>(repetitions, 4) : repetitions;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, true, repetitions, max_digits, fragment, year_of_era)))
                RETURN_ERROR_IF_FAILED(parsed_value.setYear(year_of_era, true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaWeekYear(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 week_year = 0;
                size_t max_digits = repetitions > 2 ? std::max<size_t>(repetitions, 4) : repetitions;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, true, true, true, repetitions, max_digits, fragment, week_year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setWeekYear(week_year, /* starts_week_date = */ true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaWeekOfWeekYear(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 week = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, week)))
                RETURN_ERROR_IF_FAILED(parsed_value.setWeek(week))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaDayOfWeek1Based(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 day_of_week = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, repetitions, fragment, day_of_week)))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfWeek(day_of_week))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaDayOfWeekText(size_t /*min_represent_digits*/, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 3, "jodaDayOfWeekText requires size >= 3", fragment))

                const DateName * date_name = findDateName(day_of_week_names, cur);
                if (!date_name)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because of unknown day of week text: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur, 3)))
                cur += 3;
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfWeek(date_name->value))

                size_t expected_remaining_size = date_name->rest.size();
                if (static_cast<size_t>(end - cur) >= expected_remaining_size && equalsCaseInsensitive(std::string_view(cur, expected_remaining_size), date_name->rest))
                    cur += expected_remaining_size;
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaYear(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 year = 0;
                size_t max_digits = repetitions > 2 ? std::max<size_t>(repetitions, 4) : repetitions;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, true, true, true, repetitions, max_digits, fragment, year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setYear(year))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaDayOfYear(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 day_of_year = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 3uz), fragment, day_of_year)))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfYear(day_of_year))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaMonthOfYear(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, 2, fragment, month)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(month))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaMonthOfYearText(int, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 3, "jodaMonthOfYearText requires size >= 3", fragment))
                const DateName * date_name = findDateName(month_names, cur);
                if (!date_name)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because of unknown month of year text: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        toLowerCopyASCII(std::string_view(cur, 3)))
                cur += 3;
                RETURN_ERROR_IF_FAILED(parsed_value.setMonth(date_name->value))

                size_t expected_remaining_size = date_name->rest.size();
                if (static_cast<size_t>(end - cur) >= expected_remaining_size && equalsCaseInsensitive(std::string_view(cur, expected_remaining_size), date_name->rest))
                    cur += expected_remaining_size;
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaDayOfMonth(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 day_of_month = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(
                    cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, day_of_month)))
                RETURN_ERROR_IF_FAILED(parsed_value.setDayOfMonth(day_of_month))

                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaHalfDayOfDay(int, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 2, "jodaHalfDayOfDay requires size >= 2", fragment))

                String text(cur, 2);
                boost::to_lower(text);
                RETURN_ERROR_IF_FAILED(parsed_value.setAMPM(text))
                cur += 2;
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaHourOfHalfDay(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, true, false))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaClockHourOfHalfDay(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, true, true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaHourOfDay(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, false, false))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaClockHourOfDay(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, hour)))
                RETURN_ERROR_IF_FAILED(parsed_value.setHour(hour, false, true))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaMinuteOfHour(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 minute = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, minute)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMinute(minute))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaSecondOfMinute(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 second = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, second)))
                RETURN_ERROR_IF_FAILED(parsed_value.setSecond(second))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaMicrosecondOfSecond(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                Int32 microsecond = 0;
                /// 'S' is the fractional second with exactly `repetitions` digits of scale: the value is
                /// a fraction, not a padded integer, so reading the two-digit minimum the other fields
                /// use swallows the next character and overflows into the seconds (issue #104716).
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, repetitions, fragment, microsecond)))
                RETURN_ERROR_IF_FAILED(parsed_value.setMicrosecond(microsecond))
                return cur;
            }

            [[nodiscard]]
            static PosOrError jodaTimezone(size_t, Pos cur, Pos end, const String &, ParsedValue<error_handling, return_type> & parsed_value)
            {
                std::string_view read_time_zone{cur, end};
                if (read_time_zone.empty())
                    RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Expected a time zone name for Joda pattern 'z'")

                const DateLUTImpl * date_time_zone = DateLUT::tryInstance(read_time_zone);
                if (!date_time_zone)
                    RETURN_ERROR(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Unable to parse date time because time zone {} is not supported. Use a name from `system.time_zones`",
                        read_time_zone)
                const bool has_offset_before_time_zone = parsed_value.has_time_zone_offset;
                const auto result = parsed_value.buildDateTime(*date_time_zone);
                if (result.has_value())
                {
                    /// An offset parsed before the time zone name selects the instant, for example one of the two occurrences
                    /// of a repeated local time, and the time zone gives its offset at that instant. Without such an offset,
                    /// keep the offset that `buildDateTime` resolved for the local time: the offset at the resulting instant
                    /// differs from it for a local time that does not exist.
                    if (has_offset_before_time_zone)
                        parsed_value.time_zone_offset = date_time_zone->timezoneOffset(*result);
                    parsed_value.has_time_zone_offset = true;
                    return end;
                }
                else
                    RETURN_ERROR(ErrorCodes::CANNOT_PARSE_DATETIME, "Unable to parse date time from timezone {}", read_time_zone)
            }

            [[nodiscard]]
            static PosOrError jodaTimezoneOffset(size_t repetitions, Pos cur, Pos end, const String & fragment, ParsedValue<error_handling, return_type> & parsed_value)
            {
                RETURN_ERROR_IF_FAILED(checkSpace(cur, end, 5, "jodaTimezoneOffset requires size >= 5", fragment))

                Int32 sign = 0;
                if (*cur == '-')
                    sign = -1;
                else if (*cur == '+')
                    sign = 1;
                else
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because of unknown sign in time zone offset: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        std::string_view(cur, 1))
                ++cur;

                Int32 hour = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, hour)))
                if (hour < 0 || hour > 23)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because the hour of datetime not in range [0, 23]: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        std::string_view(cur, 1))
                Int32 minute = 0;
                ASSIGN_RESULT_OR_RETURN_ERROR(cur, (readNumberWithVariableLength(cur, end, false, false, false, repetitions, std::max(repetitions, 2uz), fragment, minute)))
                if (minute < 0 || minute > 59)
                    RETURN_ERROR(
                        ErrorCodes::CANNOT_PARSE_DATETIME,
                        "Unable to parse fragment {} from {} because the minute of datetime not in range [0, 59]: {}",
                        fragment,
                        std::string_view(cur, end - cur),
                        std::string_view(cur, 1))
                parsed_value.has_time_zone_offset = true;
                parsed_value.time_zone_offset = sign * (hour * 3600 + minute * 60);
                return cur;
            }
        };
        /// NOLINTEND(readability-else-after-return)

        [[nodiscard]] VectorWithMemoryTracking<Instruction> parseFormat(const String & format) const
        {
            static_assert(
                parse_syntax == ParseSyntax::MySQL || parse_syntax == ParseSyntax::Joda,
                "parse syntax must be one of MySQL or Joda");

            if constexpr (parse_syntax == ParseSyntax::MySQL)
                return parseMysqlFormat(format);
            else
                return parseJodaFormat(format);
        }

        [[nodiscard]] VectorWithMemoryTracking<Instruction> parseMysqlFormat(const String & format) const
        {
#define ACTION_ARGS(func) &(func), #func, std::string_view(pos - 1, 2)

            Pos pos = format.data();
            Pos end = format.data() + format.size();

            VectorWithMemoryTracking<Instruction> instructions;
            while (true)
            {
                Pos next_percent_pos = find_first_symbols<'%'>(pos, end);

                if (next_percent_pos < end)
                {
                    if (pos < next_percent_pos)
                        instructions.emplace_back(String(pos, next_percent_pos - pos));

                    pos = next_percent_pos + 1;
                    if (pos >= end)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS, "'%' must not be the last character in the format string, use '%%' instead");

                    switch (*pos)
                    {
                        // Abbreviated weekday [Mon...Sun]
                        case 'a':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfWeekTextShort));
                            break;

                        // Abbreviated month [Jan...Dec]
                        case 'b':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMonthOfYearTextShort));
                            break;

                        // Month as a decimal number:
                        // - if parsedatetime_parse_without_leading_zeros = true: possibly without leading zero, i.e. 1-12
                        // - else: with leading zero required, i.e. 01-12
                        case 'c':
                            if (mysql_parse_ckl_without_leading_zeros)
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMonthWithoutLeadingZero));
                            else
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMonth));
                            break;

                        // Year, divided by 100, zero-padded
                        case 'C':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlCentury));
                            break;

                        // Day of month, zero-padded (01-31)
                        case 'd':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfMonth));
                            break;

                        // Short MM/DD/YY date, equivalent to %m/%d/%y
                        case 'D':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlAmericanDate));
                            break;

                        // Day of month
                        case 'e':
                            if (mysql_e_requires_space_padding)
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfMonthMandatorySpacePadding)); /// ' 1' - '31'
                            else
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfMonthOptionalSpacePadding));  /// '1' (or ' 1') - '31'
                            break;

                        // Fractional seconds
                        case 'f':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMicrosecond));
                            break;

                        // Short YYYY-MM-DD date, equivalent to %Y-%m-%d   2001-08-23
                        case 'F':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlISO8601Date));
                            break;

                        // Last two digits of year of ISO 8601 week number (see %G)
                        case 'g':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlISO8601Year2));
                            break;

                        // Year of ISO 8601 week number (see %V)
                        case 'G':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlISO8601Year4));
                            break;

                        // Day of the year (001-366)   235
                        case 'j':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfYear));
                            break;

                        // Month as a decimal number (01-12)
                        case 'm':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMonth));
                            break;

                        // ISO 8601 weekday as number with Monday as 1 (1-7)
                        case 'u':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfWeek));
                            break;

                        // ISO 8601 week number (01-53)
                        case 'V':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlISO8601Week));
                            break;

                        // Weekday as an integer number with Sunday as 0 (0-6)  4
                        case 'w':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfWeek0To6));
                            break;

                        // Full weekday [Monday...Sunday]
                        case 'W':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlDayOfWeekTextLong));
                            break;

                        // Two digits year
                        case 'y':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlYear2));
                            break;

                        // Four digits year
                        case 'Y':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlYear4));
                            break;

                        // Quarter (1-4)
                        case 'Q':
                            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "format is not supported for quarter");
                            break;

                        // Offset from UTC timezone as +hhmm or -hhmm
                        case 'z':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlTimezoneOffset));
                            break;

                        // Depending on a setting
                        // - Full month [January...December]
                        // - Minute (00-59) OR
                        case 'M':
                            if (mysql_M_is_month_name)
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMonthOfYearTextLong));
                            else
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMinute));
                            break;

                        // AM or PM
                        case 'p':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlAMPM));
                            break;

                        // 12-hour HH:MM time, equivalent to %h:%i %p 2:55 PM
                        case 'r':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHHMM12));
                            break;

                        // 24-hour HH:MM time, equivalent to %H:%i 14:55
                        case 'R':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHHMM24));
                            break;

                        // Seconds
                        case 's':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlSecond));
                            break;

                        // Seconds
                        case 'S':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlSecond));
                            break;

                        // ISO 8601 time format (HH:MM:SS), equivalent to %H:%i:%S 14:55:02
                        case 'T':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlISO8601Time));
                            break;

                        // Hour in 12h format (01-12)
                        case 'h':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour12));
                            break;

                        // Hour in 24h format (00-23)
                        case 'H':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour24));
                            break;

                        // Minute of hour range [0, 59]
                        case 'i':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlMinute));
                            break;

                        // Hour in 12h format (01-12)
                        case 'I':
                            instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour12));
                            break;

                        // Hour in 24h format:
                        // - if parsedatetime_parse_without_leading_zeros = true, possibly without leading zero: i.e. 0-23
                        // - else with leading zero required: i.e. 00-23
                        case 'k':
                            if (mysql_parse_ckl_without_leading_zeros)
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour24WithoutLeadingZero));
                            else
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour24));
                            break;

                        // Hour in 12h format:
                        // - if parsedatetime_parse_without_leading_zeros = true: possibly without leading zero, i.e. 0-12
                        // - else with leading zero required: i.e. 00-12
                        case 'l':
                            if (mysql_parse_ckl_without_leading_zeros)
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour12WithoutLeadingZero));
                            else
                                instructions.emplace_back(ACTION_ARGS(Instruction::mysqlHour12));
                            break;

                        case 't':
                            instructions.emplace_back("\t");
                            break;

                        case 'n':
                            instructions.emplace_back("\n");
                            break;

                        // Escaped literal characters.
                        case '%':
                            instructions.emplace_back("%");
                            break;

                        /// Unimplemented

                        /// Fractional seconds
                        case 'U':
                            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "format is not supported for WEEK (Sun-Sat)");
                        case 'v':
                            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "format is not supported for WEEK (Mon-Sun)");
                        case 'x':
                            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "format is not supported for YEAR for week (Mon-Sun)");
                        case 'X':
                            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "format is not supported for YEAR for week (Sun-Sat)");
                        default:
                            throw Exception(
                                ErrorCodes::BAD_ARGUMENTS,
                                "Incorrect syntax '{}', symbol is not supported '{}' for function {}",
                                format,
                                *pos,
                                getName());
                    }

                    ++pos;
                }
                else
                {
                    /// Handle characters after last %
                    if (pos < end)
                        instructions.emplace_back(String(pos, end - pos));
                    break;
                }
            }
            return instructions;
#undef ACTION_ARGS
        }

        [[nodiscard]] VectorWithMemoryTracking<Instruction> parseJodaFormat(const String & format) const
        {
#define ACTION_ARGS_WITH_BIND(func, arg) std::bind_front(&(func), (arg)), #func, std::string_view(cur_token, repetitions)

            Pos pos = format.data();
            Pos end = format.data() + format.size();

            VectorWithMemoryTracking<Instruction> instructions;
            while (pos < end)
            {
                Pos cur_token = pos;

                // Literal case
                if (*cur_token == '\'')
                {
                    // Case 1: 2 consecutive single quote
                    if (pos + 1 < end && *(pos + 1) == '\'')
                    {
                        instructions.emplace_back(String(cur_token, 1));
                        pos += 2;
                    }
                    else
                    {
                        // Case 2: find closing single quote
                        Int64 count = numLiteralChars(cur_token + 1, end);
                        if (count == -1)
                            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No closing single quote for literal");

                        for (Int64 i = 1; i <= count; i++)
                        {
                            instructions.emplace_back(String(cur_token + i, 1));
                            if (*(cur_token + i) == '\'')
                                i += 1;
                        }
                        pos += count + 2;
                    }
                }
                else
                {
                    size_t repetitions = 1;
                    ++pos;
                    while (pos < end && *cur_token == *pos)
                    {
                        ++repetitions;
                        ++pos;
                    }
                    switch (*cur_token)
                    {
                        case 'G':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaEra, repetitions));
                            break;
                        case 'C':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaCenturyOfEra, repetitions));
                            break;
                        case 'Y':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaYearOfEra, repetitions));
                            break;
                        case 'x':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaWeekYear, repetitions));
                            break;
                        case 'w':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaWeekOfWeekYear, repetitions));
                            break;
                        case 'e':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaDayOfWeek1Based, repetitions));
                            break;
                        case 'E':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaDayOfWeekText, repetitions));
                            break;
                        case 'y':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaYear, repetitions));
                            break;
                        case 'D':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaDayOfYear, repetitions));
                            break;
                        case 'M':
                            if (repetitions <= 2)
                                instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaMonthOfYear, repetitions));
                            else
                                instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaMonthOfYearText, repetitions));
                            break;
                        case 'd':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaDayOfMonth, repetitions));
                            break;
                        case 'a':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaHalfDayOfDay, repetitions));
                            break;
                        case 'K':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaHourOfHalfDay, repetitions));
                            break;
                        case 'h':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaClockHourOfHalfDay, repetitions));
                            break;
                        case 'H':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaHourOfDay, repetitions));
                            break;
                        case 'k':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaClockHourOfDay, repetitions));
                            break;
                        case 'm':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaMinuteOfHour, repetitions));
                            break;
                        case 's':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaSecondOfMinute, repetitions));
                            break;
                        case 'S':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaMicrosecondOfSecond, repetitions));
                            break;
                        case 'z':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaTimezone, repetitions));
                            break;
                        case 'Z':
                            instructions.emplace_back(ACTION_ARGS_WITH_BIND(Instruction::jodaTimezoneOffset, repetitions));
                            break;
                        default:
                            if (isalpha(*cur_token))
                                throw Exception(
                                    ErrorCodes::NOT_IMPLEMENTED, "format is not supported for {}", String(cur_token, repetitions));

                            instructions.emplace_back(String(cur_token, pos - cur_token));
                            break;
                    }
                }
            }
            return instructions;
#undef ACTION_ARGS_WITH_BIND
        }


        [[nodiscard]] String getFormat(const ColumnsWithTypeAndName & arguments) const
        {
            if (arguments.size() == 1)
            {
                if constexpr (parse_syntax == ParseSyntax::MySQL)
                {
                    if constexpr (return_type == ReturnType::DateTime)
                        return "%Y-%m-%d %H:%i:%s";
                    else
                        return "%Y-%m-%d %H:%i:%s.%f";
                }
                else
                    return "yyyy-MM-dd HH:mm:ss";
            }
            else
            {
                const auto * col_format = checkAndGetColumnConst<ColumnString>(arguments[1].column.get());
                if (!col_format)
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN,
                        "Illegal type in 'format' argument of function {}. Must be constant String.",
                        getName());
                return col_format->getValue<String>();
            }
        }

        [[nodiscard]] const DateLUTImpl & getTimeZone(const ColumnsWithTypeAndName & arguments) const
        {
            if (arguments.size() < 3)
                return DateLUT::instance();

            const auto * col = checkAndGetColumnConst<ColumnString>(arguments[2].column.get());
            if (!col)
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Illegal type in 'timezone' argument of function {}. Must be constant String.",
                    getName());

            String time_zone = col->getValue<String>();
            return DateLUT::instance(time_zone);
        }
    };

    struct NameParseDateTime
    {
        static constexpr auto name = "parseDateTime";
    };

    struct NameParseDateTimeOrZero
    {
        static constexpr auto name = "parseDateTimeOrZero";
    };

    struct NameParseDateTimeOrNull
    {
        static constexpr auto name = "parseDateTimeOrNull";
    };

    struct NameParseDateTimeInJodaSyntax
    {
        static constexpr auto name = "parseDateTimeInJodaSyntax";
    };

    struct NameParseDateTimeInJodaSyntaxOrZero
    {
        static constexpr auto name = "parseDateTimeInJodaSyntaxOrZero";
    };

    struct NameParseDateTimeInJodaSyntaxOrNull
    {
        static constexpr auto name = "parseDateTimeInJodaSyntaxOrNull";
    };

    struct NameParseDateTime64
    {
        static constexpr auto name = "parseDateTime64";
    };

    struct NameParseDateTime64OrZero
    {
        static constexpr auto name = "parseDateTime64OrZero";
    };

    struct NameParseDateTime64OrNull
    {
        static constexpr auto name = "parseDateTime64OrNull";
    };

    struct NameParseDateTime64InJodaSyntax
    {
        static constexpr auto name = "parseDateTime64InJodaSyntax";
    };

    struct NameParseDateTime64InJodaSyntaxOrZero
    {
        static constexpr auto name = "parseDateTime64InJodaSyntaxOrZero";
    };

    struct NameParseDateTime64InJodaSyntaxOrNull
    {
        static constexpr auto name = "parseDateTime64InJodaSyntaxOrNull";
    };

    using FunctionParseDateTime = FunctionParseDateTimeImpl<NameParseDateTime, ParseSyntax::MySQL, ReturnType::DateTime, ErrorHandling::Exception>;
    using FunctionParseDateTimeOrZero = FunctionParseDateTimeImpl<NameParseDateTimeOrZero, ParseSyntax::MySQL, ReturnType::DateTime, ErrorHandling::Zero>;
    using FunctionParseDateTimeOrNull = FunctionParseDateTimeImpl<NameParseDateTimeOrNull, ParseSyntax::MySQL, ReturnType::DateTime, ErrorHandling::Null>;
    using FunctionParseDateTime64 = FunctionParseDateTimeImpl<NameParseDateTime64, ParseSyntax::MySQL, ReturnType::DateTime64, ErrorHandling::Exception>;
    using FunctionParseDateTime64OrZero = FunctionParseDateTimeImpl<NameParseDateTime64OrZero, ParseSyntax::MySQL, ReturnType::DateTime64, ErrorHandling::Zero>;
    using FunctionParseDateTime64OrNull = FunctionParseDateTimeImpl<NameParseDateTime64OrNull, ParseSyntax::MySQL, ReturnType::DateTime64, ErrorHandling::Null>;
    using FunctionParseDateTimeInJodaSyntax = FunctionParseDateTimeImpl<NameParseDateTimeInJodaSyntax, ParseSyntax::Joda, ReturnType::DateTime, ErrorHandling::Exception>;
    using FunctionParseDateTimeInJodaSyntaxOrZero = FunctionParseDateTimeImpl<NameParseDateTimeInJodaSyntaxOrZero, ParseSyntax::Joda, ReturnType::DateTime, ErrorHandling::Zero>;
    using FunctionParseDateTimeInJodaSyntaxOrNull = FunctionParseDateTimeImpl<NameParseDateTimeInJodaSyntaxOrNull, ParseSyntax::Joda, ReturnType::DateTime, ErrorHandling::Null>;
    using FunctionParseDateTime64InJodaSyntax = FunctionParseDateTimeImpl<NameParseDateTime64InJodaSyntax, ParseSyntax::Joda, ReturnType::DateTime64, ErrorHandling::Exception>;
    using FunctionParseDateTime64InJodaSyntaxOrZero = FunctionParseDateTimeImpl<NameParseDateTime64InJodaSyntaxOrZero, ParseSyntax::Joda, ReturnType::DateTime64, ErrorHandling::Zero>;
    using FunctionParseDateTime64InJodaSyntaxOrNull = FunctionParseDateTimeImpl<NameParseDateTime64InJodaSyntaxOrNull, ParseSyntax::Joda, ReturnType::DateTime64, ErrorHandling::Null>;
}

REGISTER_FUNCTION(ParseDateTime)
{
    /// parseDateTime documentation
    FunctionDocumentation::Description parseDateTime_description = R"(
Parses a date and time string according to a MySQL date format string.

This function is the inverse of [`formatDateTime`](/reference/functions/regular-functions/date-time-functions).
It parses a String argument using a format String. Returns a DateTime type.
    )";
    FunctionDocumentation::Syntax parseDateTime_syntax = "parseDateTime(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime_arguments = {
        {"time_string", "String to be parsed into DateTime.", {"String"}},
        {"format", "Format string specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime_returned_value = {"Returns a DateTime parsed from the input string according to the MySQL style format string.", {"DateTime"}};
    FunctionDocumentation::Examples parseDateTime_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime('2025-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')
        )",
        R"(
┌─parseDateTime('2025-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')─┐
│                                       2025-01-04 23:00:00 │
└───────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime_introduced_in = {23, 3};
    FunctionDocumentation::Category parseDateTime_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime_documentation = {parseDateTime_description, parseDateTime_syntax, parseDateTime_arguments, {}, parseDateTime_returned_value, parseDateTime_examples, parseDateTime_introduced_in, parseDateTime_category};

    /// parseDateTimeOrZero documentation
    FunctionDocumentation::Description parseDateTimeOrZero_description = R"(
Same as [`parseDateTime`](#parseDateTime) but returns zero date when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTimeOrZero_syntax = "parseDateTimeOrZero(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTimeOrZero_arguments = {
        {"time_string", "String to be parsed into DateTime.", {"String"}},
        {"format", "Format string specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTimeOrZero_returned_value = {"Returns DateTime parsed from input string, or zero DateTime if parsing fails.", {"DateTime"}};
    FunctionDocumentation::Examples parseDateTimeOrZero_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTimeOrZero('2025-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')
        )",
        R"(
┌─parseDateTimeOrZero('2025-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')─┐
│                                             2025-01-04 23:00:00 │
└─────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTimeOrZero_introduced_in = {23, 3};
    FunctionDocumentation::Category parseDateTimeOrZero_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTimeOrZero_documentation = {parseDateTimeOrZero_description, parseDateTimeOrZero_syntax, parseDateTimeOrZero_arguments, {}, parseDateTimeOrZero_returned_value, parseDateTimeOrZero_examples, parseDateTimeOrZero_introduced_in, parseDateTimeOrZero_category};

    /// parseDateTimeOrNull documentation
    FunctionDocumentation::Description parseDateTimeOrNull_description = R"(
Same as [`parseDateTime`](#parseDateTime) but returns `NULL` when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTimeOrNull_syntax = "parseDateTimeOrNull(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTimeOrNull_arguments = {
        {"time_string", "String to be parsed into DateTime.", {"String"}},
        {"format", "Format string specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTimeOrNull_returned_value = {"Returns DateTime parsed from input string, or NULL if parsing fails.", {"Nullable(DateTime)"}};
    FunctionDocumentation::Examples parseDateTimeOrNull_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTimeOrNull('2025-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')
        )",
        R"(
┌─parseDateTimeOrNull('2025-01-04+23:00:00', '%Y-%m-%d+%H:%i:%s')─┐
│                                             2025-01-04 23:00:00 │
└─────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTimeOrNull_introduced_in = {23, 3};
    FunctionDocumentation::Category parseDateTimeOrNull_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTimeOrNull_documentation = {parseDateTimeOrNull_description, parseDateTimeOrNull_syntax, parseDateTimeOrNull_arguments, {}, parseDateTimeOrNull_returned_value, parseDateTimeOrNull_examples, parseDateTimeOrNull_introduced_in, parseDateTimeOrNull_category};

    /// parseDateTime64 documentation
    FunctionDocumentation::Description parseDateTime64_description = R"(
Parses a date and time string with sub-second precision according to a MySQL date format string.

This function is the inverse of [`formatDateTime`](/reference/functions/regular-functions/date-time-functions) for DateTime64.
It parses a String argument using a format String. Returns a DateTime64 type which can represent dates from 0000 to 9999 with sub-second precision (high precisions cover a narrower range because the value is stored in an `Int64` number of ticks: precision 8 reaches about 4892 and precision 9 spans 1677 to 2262).
    )";
    FunctionDocumentation::Syntax parseDateTime64_syntax = "parseDateTime64(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime64_arguments = {
        {"time_string", "String to be parsed into DateTime64.", {"String"}},
        {"format", "Format string specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime64_returned_value = {"Returns a DateTime64 parsed from the input string according to the MySQL style format string.", {"DateTime64"}};
    FunctionDocumentation::Examples parseDateTime64_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime64('2025-01-04 23:00:00.123', '%Y-%m-%d %H:%i:%s.%f')
        )",
        R"(
┌─parseDateTime64('2025-01-04 23:00:00.123', '%Y-%m-%d %H:%i:%s.%f')─┐
│                                         2025-01-04 23:00:00.123000 │
└────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime64_introduced_in = {24, 11};
    FunctionDocumentation::Category parseDateTime64_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime64_documentation = {parseDateTime64_description, parseDateTime64_syntax, parseDateTime64_arguments, {}, parseDateTime64_returned_value, parseDateTime64_examples, parseDateTime64_introduced_in, parseDateTime64_category};

    /// parseDateTime64OrZero documentation
    FunctionDocumentation::Description parseDateTime64OrZero_description = R"(
Same as [`parseDateTime64`](#parseDateTime64) but returns zero date when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTime64OrZero_syntax = "parseDateTime64OrZero(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime64OrZero_arguments = {
        {"time_string", "String to be parsed into DateTime64.", {"String"}},
        {"format", "Format string specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime64OrZero_returned_value = {"Returns DateTime64 parsed from input string, or zero DateTime64 if parsing fails.", {"DateTime64"}};
    FunctionDocumentation::Examples parseDateTime64OrZero_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime64OrZero('2025-01-04 23:00:00.123', '%Y-%m-%d %H:%i:%s.%f')
        )",
        R"(
┌─parseDateTime64OrZero('2025-01-04 23:00:00.123', '%Y-%m-%d %H:%i:%s.%f')─┐
│                                               2025-01-04 23:00:00.123000 │
└──────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime64OrZero_introduced_in = {24, 11};
    FunctionDocumentation::Category parseDateTime64OrZero_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime64OrZero_documentation = {parseDateTime64OrZero_description, parseDateTime64OrZero_syntax, parseDateTime64OrZero_arguments, {}, parseDateTime64OrZero_returned_value, parseDateTime64OrZero_examples, parseDateTime64OrZero_introduced_in, parseDateTime64OrZero_category};

    /// parseDateTime64OrNull documentation
    FunctionDocumentation::Description parseDateTime64OrNull_description = R"(
Same as [`parseDateTime64`](#parseDateTime64) but returns `NULL` when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTime64OrNull_syntax = "parseDateTime64OrNull(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime64OrNull_arguments = {
        {"time_string", "String to be parsed into DateTime64.", {"String"}},
        {"format", "Format string specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime64OrNull_returned_value = {"Returns DateTime64 parsed from input string, or NULL if parsing fails.", {"Nullable(DateTime64)"}};
    FunctionDocumentation::Examples parseDateTime64OrNull_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime64OrNull('2025-01-04 23:00:00.123', '%Y-%m-%d %H:%i:%s.%f')
        )",
        R"(
┌─parseDateTime64OrNull('2025-01-04 23:00:00.123', '%Y-%m-%d %H:%i:%s.%f')─┐
│                                               2025-01-04 23:00:00.123000 │
└──────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime64OrNull_introduced_in = {24, 11};
    FunctionDocumentation::Category parseDateTime64OrNull_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime64OrNull_documentation = {parseDateTime64OrNull_description, parseDateTime64OrNull_syntax, parseDateTime64OrNull_arguments, {}, parseDateTime64OrNull_returned_value, parseDateTime64OrNull_examples, parseDateTime64OrNull_introduced_in, parseDateTime64OrNull_category};

    /// parseDateTimeInJodaSyntax documentation
    FunctionDocumentation::Description parseDateTimeInJodaSyntax_description = R"(
Parses a date and time string according to a Joda date format string.

This function is the inverse of [`formatDateTimeInJodaSyntax`](/reference/functions/regular-functions/date-time-functions#formatDateTimeInJodaSyntax).
It parses a String argument using a Joda-style format String. Returns a DateTime type.

Refer to [Joda Time documentation](https://joda-time.sourceforge.net/apidocs/org/joda/time/format/DateTimeFormat.html) for the format patterns.
    )";
    FunctionDocumentation::Syntax parseDateTimeInJodaSyntax_syntax = "parseDateTimeInJodaSyntax(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTimeInJodaSyntax_arguments = {
        {"time_string", "String to be parsed into DateTime.", {"String"}},
        {"format", "Format string in Joda syntax specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTimeInJodaSyntax_returned_value = {"Returns a DateTime parsed from the input string according to the Joda style format string.", {"DateTime"}};
    FunctionDocumentation::Examples parseDateTimeInJodaSyntax_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTimeInJodaSyntax('2025-01-04 23:00:00', 'yyyy-MM-dd HH:mm:ss')
        )",
        R"(
┌─parseDateTimeInJodaSyntax('2025-01-04 23:00:00', 'yyyy-MM-dd HH:mm:ss')─┐
│                                                     2025-01-04 23:00:00 │
└─────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTimeInJodaSyntax_introduced_in = {23, 3};
    FunctionDocumentation::Category parseDateTimeInJodaSyntax_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTimeInJodaSyntax_documentation = {parseDateTimeInJodaSyntax_description, parseDateTimeInJodaSyntax_syntax, parseDateTimeInJodaSyntax_arguments, {}, parseDateTimeInJodaSyntax_returned_value, parseDateTimeInJodaSyntax_examples, parseDateTimeInJodaSyntax_introduced_in, parseDateTimeInJodaSyntax_category};

    /// parseDateTimeInJodaSyntaxOrZero documentation
    FunctionDocumentation::Description parseDateTimeInJodaSyntaxOrZero_description = R"(
Same as [`parseDateTimeInJodaSyntax`](#parseDateTimeInJodaSyntax) but returns zero date when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTimeInJodaSyntaxOrZero_syntax = "parseDateTimeInJodaSyntaxOrZero(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTimeInJodaSyntaxOrZero_arguments = {
        {"time_string", "String to be parsed into DateTime.", {"String"}},
        {"format", "Format string in Joda syntax specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTimeInJodaSyntaxOrZero_returned_value = {"Returns DateTime parsed from input string, or zero DateTime if parsing fails.", {"DateTime"}};
    FunctionDocumentation::Examples parseDateTimeInJodaSyntaxOrZero_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTimeInJodaSyntaxOrZero('2025-01-04 23:00:00', 'yyyy-MM-dd HH:mm:ss')
        )",
        R"(
┌─parseDateTimeInJodaSyntaxOrZero('2025-01-04 23:00:00', 'yyyy-MM-dd HH:mm:ss')─┐
│                                                           2025-01-04 23:00:00 │
└───────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTimeInJodaSyntaxOrZero_introduced_in = {23, 3};
    FunctionDocumentation::Category parseDateTimeInJodaSyntaxOrZero_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTimeInJodaSyntaxOrZero_documentation = {parseDateTimeInJodaSyntaxOrZero_description, parseDateTimeInJodaSyntaxOrZero_syntax, parseDateTimeInJodaSyntaxOrZero_arguments, {}, parseDateTimeInJodaSyntaxOrZero_returned_value, parseDateTimeInJodaSyntaxOrZero_examples, parseDateTimeInJodaSyntaxOrZero_introduced_in, parseDateTimeInJodaSyntaxOrZero_category};

    /// parseDateTimeInJodaSyntaxOrNull documentation
    FunctionDocumentation::Description parseDateTimeInJodaSyntaxOrNull_description = R"(
Same as [`parseDateTimeInJodaSyntax`](#parseDateTimeInJodaSyntax) but returns `NULL` when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTimeInJodaSyntaxOrNull_syntax = "parseDateTimeInJodaSyntaxOrNull(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTimeInJodaSyntaxOrNull_arguments = {
        {"time_string", "String to be parsed into DateTime.", {"String"}},
        {"format", "Format string in Joda syntax specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTimeInJodaSyntaxOrNull_returned_value = {"Returns DateTime parsed from input string, or NULL if parsing fails.", {"Nullable(DateTime)"}};
    FunctionDocumentation::Examples parseDateTimeInJodaSyntaxOrNull_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTimeInJodaSyntaxOrNull('2025-01-04 23:00:00', 'yyyy-MM-dd HH:mm:ss')
        )",
        R"(
┌─parseDateTimeInJodaSyntaxOrNull('2025-01-04 23:00:00', 'yyyy-MM-dd HH:mm:ss')─┐
│                                                           2025-01-04 23:00:00 │
└───────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTimeInJodaSyntaxOrNull_introduced_in = {23, 3};
    FunctionDocumentation::Category parseDateTimeInJodaSyntaxOrNull_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTimeInJodaSyntaxOrNull_documentation = {parseDateTimeInJodaSyntaxOrNull_description, parseDateTimeInJodaSyntaxOrNull_syntax, parseDateTimeInJodaSyntaxOrNull_arguments, {}, parseDateTimeInJodaSyntaxOrNull_returned_value, parseDateTimeInJodaSyntaxOrNull_examples, parseDateTimeInJodaSyntaxOrNull_introduced_in, parseDateTimeInJodaSyntaxOrNull_category};

    /// parseDateTime64InJodaSyntax documentation
    FunctionDocumentation::Description parseDateTime64InJodaSyntax_description = R"(
Parses a date and time string with sub-second precision according to a Joda date format string.

This function is the inverse of [`formatDateTimeInJodaSyntax`](/reference/functions/regular-functions/date-time-functions#formatDateTimeInJodaSyntax) for DateTime64.
It parses a String argument using a Joda-style format String. Returns a DateTime64 type which can represent dates from 0000 to 9999 with sub-second precision (high precisions cover a narrower range because the value is stored in an `Int64` number of ticks: precision 8 reaches about 4892 and precision 9 spans 1677 to 2262).

Refer to [Joda Time documentation](https://joda-time.sourceforge.net/apidocs/org/joda/time/format/DateTimeFormat.html) for the format patterns.
    )";
    FunctionDocumentation::Syntax parseDateTime64InJodaSyntax_syntax = "parseDateTime64InJodaSyntax(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime64InJodaSyntax_arguments = {
        {"time_string", "String to be parsed into DateTime64.", {"String"}},
        {"format", "Format string in Joda syntax specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime64InJodaSyntax_returned_value = {"Returns a DateTime64 parsed from the input string according to the Joda style format string.", {"DateTime64"}};
    FunctionDocumentation::Examples parseDateTime64InJodaSyntax_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime64InJodaSyntax('2025-01-04 23:00:00.123', 'yyyy-MM-dd HH:mm:ss.SSS')
        )",
        R"(
┌─parseDateTime64InJodaSyntax('2025-01-04 23:00:00.123', 'yyyy-MM-dd HH:mm:ss.SSS')─┐
│                                                           2025-01-04 23:00:00.123 │
└───────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime64InJodaSyntax_introduced_in = {24, 10};
    FunctionDocumentation::Category parseDateTime64InJodaSyntax_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime64InJodaSyntax_documentation = {parseDateTime64InJodaSyntax_description, parseDateTime64InJodaSyntax_syntax, parseDateTime64InJodaSyntax_arguments, {}, parseDateTime64InJodaSyntax_returned_value, parseDateTime64InJodaSyntax_examples, parseDateTime64InJodaSyntax_introduced_in, parseDateTime64InJodaSyntax_category};

    /// parseDateTime64InJodaSyntaxOrZero documentation
    FunctionDocumentation::Description parseDateTime64InJodaSyntaxOrZero_description = R"(
Same as [`parseDateTime64InJodaSyntax`](#parseDateTime64InJodaSyntax) but returns zero date when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTime64InJodaSyntaxOrZero_syntax = "parseDateTime64InJodaSyntaxOrZero(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime64InJodaSyntaxOrZero_arguments = {
        {"time_string", "String to be parsed into DateTime64.", {"String"}},
        {"format", "Format string in Joda syntax specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime64InJodaSyntaxOrZero_returned_value = {"Returns DateTime64 parsed from input string, or zero DateTime64 if parsing fails.", {"DateTime64"}};
    FunctionDocumentation::Examples parseDateTime64InJodaSyntaxOrZero_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime64InJodaSyntaxOrZero('2025-01-04 23:00:00.123', 'yyyy-MM-dd HH:mm:ss.SSS')
        )",
        R"(
┌─parseDateTime64InJodaSyntaxOrZero('2025-01-04 23:00:00.123', 'yyyy-MM-dd HH:mm:ss.SSS')─┐
│                                                                 2025-01-04 23:00:00.123 │
└─────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime64InJodaSyntaxOrZero_introduced_in = {24, 10};
    FunctionDocumentation::Category parseDateTime64InJodaSyntaxOrZero_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime64InJodaSyntaxOrZero_documentation = {parseDateTime64InJodaSyntaxOrZero_description, parseDateTime64InJodaSyntaxOrZero_syntax, parseDateTime64InJodaSyntaxOrZero_arguments, {}, parseDateTime64InJodaSyntaxOrZero_returned_value, parseDateTime64InJodaSyntaxOrZero_examples, parseDateTime64InJodaSyntaxOrZero_introduced_in, parseDateTime64InJodaSyntaxOrZero_category};

    /// parseDateTime64InJodaSyntaxOrNull documentation
    FunctionDocumentation::Description parseDateTime64InJodaSyntaxOrNull_description = R"(
Same as [`parseDateTime64InJodaSyntax`](#parseDateTime64InJodaSyntax) but returns `NULL` when it encounters an unparsable date format.
    )";
    FunctionDocumentation::Syntax parseDateTime64InJodaSyntaxOrNull_syntax = "parseDateTime64InJodaSyntaxOrNull(time_string, format[, timezone])";
    FunctionDocumentation::Arguments parseDateTime64InJodaSyntaxOrNull_arguments = {
        {"time_string", "String to be parsed into DateTime64.", {"String"}},
        {"format", "Format string in Joda syntax specifying how to parse time_string.", {"String"}},
        {"timezone", "Optional. Timezone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue parseDateTime64InJodaSyntaxOrNull_returned_value = {"Returns DateTime64 parsed from input string, or NULL if parsing fails.", {"Nullable(DateTime64)"}};
    FunctionDocumentation::Examples parseDateTime64InJodaSyntaxOrNull_examples = {
    {
        "Usage example",
        R"(
SELECT parseDateTime64InJodaSyntaxOrNull('2025-01-04 23:00:00.123', 'yyyy-MM-dd HH:mm:ss.SSS')
        )",
        R"(
┌─parseDateTime64InJodaSyntaxOrNull('2025-01-04 23:00:00.123', 'yyyy-MM-dd HH:mm:ss.SSS')─┐
│                                                                 2025-01-04 23:00:00.123 │
└─────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn parseDateTime64InJodaSyntaxOrNull_introduced_in = {24, 10};
    FunctionDocumentation::Category parseDateTime64InJodaSyntaxOrNull_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation parseDateTime64InJodaSyntaxOrNull_documentation = {parseDateTime64InJodaSyntaxOrNull_description, parseDateTime64InJodaSyntaxOrNull_syntax, parseDateTime64InJodaSyntaxOrNull_arguments, {}, parseDateTime64InJodaSyntaxOrNull_returned_value, parseDateTime64InJodaSyntaxOrNull_examples, parseDateTime64InJodaSyntaxOrNull_introduced_in, parseDateTime64InJodaSyntaxOrNull_category};

    factory.registerFunction<FunctionParseDateTime>(parseDateTime_documentation);
    factory.registerAlias("TO_UNIXTIME", FunctionParseDateTime::name, FunctionFactory::Case::Insensitive);
    factory.registerFunction<FunctionParseDateTimeOrZero>(parseDateTimeOrZero_documentation);
    factory.registerFunction<FunctionParseDateTimeOrNull>(parseDateTimeOrNull_documentation);
    factory.registerAlias("str_to_date", FunctionParseDateTimeOrNull::name, FunctionFactory::Case::Insensitive);
    factory.registerFunction<FunctionParseDateTimeInJodaSyntax>(parseDateTimeInJodaSyntax_documentation);
    factory.registerFunction<FunctionParseDateTimeInJodaSyntaxOrZero>(parseDateTimeInJodaSyntaxOrZero_documentation);
    factory.registerFunction<FunctionParseDateTimeInJodaSyntaxOrNull>(parseDateTimeInJodaSyntaxOrNull_documentation);

    factory.registerFunction<FunctionParseDateTime64InJodaSyntax>(parseDateTime64InJodaSyntax_documentation);
    factory.registerFunction<FunctionParseDateTime64InJodaSyntaxOrZero>(parseDateTime64InJodaSyntaxOrZero_documentation);
    factory.registerFunction<FunctionParseDateTime64InJodaSyntaxOrNull>(parseDateTime64InJodaSyntaxOrNull_documentation);
    factory.registerFunction<FunctionParseDateTime64>(parseDateTime64_documentation);
    factory.registerFunction<FunctionParseDateTime64OrZero>(parseDateTime64OrZero_documentation);
    factory.registerFunction<FunctionParseDateTime64OrNull>(parseDateTime64OrNull_documentation);
}


}
