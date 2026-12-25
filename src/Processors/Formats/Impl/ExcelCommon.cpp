#include <Processors/Formats/Impl/ExcelCommon.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/intExp10.h>
#include <Common/Hex.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>
#include <DataTypes/DataTypeFactory.h>

#include <cmath>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int INCORRECT_DATA;
}

namespace Excel
{

namespace
{

/// The number of days between 1899-12-30 (day 0 of the 1900 date system, as most software counts it) and 1970-01-01.
constexpr Int64 DAYS_FROM_1900_EPOCH_TO_UNIX_EPOCH = 25569;
/// The number of days between 1904-01-01 and 1970-01-01.
constexpr Int64 DAYS_FROM_1904_EPOCH_TO_UNIX_EPOCH = 24107;
/// The serial number of 9999-12-31 in the 1900 date system, the last day Excel can represent.
constexpr Int64 MAX_SERIAL = 2958465;
constexpr Int64 MAX_SERIAL_1904 = MAX_SERIAL - (DAYS_FROM_1900_EPOCH_TO_UNIX_EPOCH - DAYS_FROM_1904_EPOCH_TO_UNIX_EPOCH);

constexpr UInt32 MILLISECONDS_IN_DAY = 86400000;

/// http://howardhinnant.github.io/date_algorithms.html#civil_from_days
void civilFromDays(Int64 days, Int64 & year, UInt32 & month, UInt32 & day)
{
    days += 719468;
    const Int64 era = (days >= 0 ? days : days - 146096) / 146097;
    const UInt32 day_of_era = static_cast<UInt32>(days - era * 146097);
    const UInt32 year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    year = static_cast<Int64>(year_of_era) + era * 400;
    const UInt32 day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const UInt32 shifted_month = (5 * day_of_year + 2) / 153;
    day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    month = shifted_month < 10 ? shifted_month + 3 : shifted_month - 9;
    if (month <= 2)
        ++year;
}

/// http://howardhinnant.github.io/date_algorithms.html#days_from_civil
Int64 daysFromCivil(Int64 year, UInt32 month, UInt32 day)
{
    if (month <= 2)
        --year;
    const Int64 era = (year >= 0 ? year : year - 399) / 400;
    const UInt32 year_of_era = static_cast<UInt32>(year - era * 400);
    const UInt32 day_of_year = (153 * (month > 2 ? month - 3 : month + 9) + 2) / 5 + day - 1;
    const UInt32 day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    return era * 146097 + static_cast<Int64>(day_of_era) - 719468;
}

bool readDigits(std::string_view text, size_t & pos, size_t count, UInt32 & value)
{
    if (pos + count > text.size())
        return false;
    value = 0;
    for (size_t i = 0; i < count; ++i)
    {
        if (!isNumericASCII(text[pos + i]))
            return false;
        value = value * 10 + static_cast<UInt32>(text[pos + i] - '0');
    }
    pos += count;
    return true;
}

void writeTwoDigits(UInt32 value, String & out)
{
    out += static_cast<char>('0' + value / 10);
    out += static_cast<char>('0' + value % 10);
}

void formatLocalDateTime(const LocalDateTime & value, NumberFormatKind kind, String & out)
{
    UInt32 ms = value.milliseconds_of_day;
    UInt32 hours = ms / 3600000;
    UInt32 minutes = ms / 60000 % 60;
    UInt32 seconds = ms / 1000 % 60;
    UInt32 fraction = ms % 1000;

    bool write_date = kind != NumberFormatKind::Time;
    bool write_time = kind == NumberFormatKind::Time || ms != 0;

    if (write_date)
    {
        Int64 year = 0;
        UInt32 month = 0;
        UInt32 day = 0;
        civilFromDays(value.days_since_epoch, year, month, day);
        out += fmt::format("{:04}-", year);
        writeTwoDigits(month, out);
        out += '-';
        writeTwoDigits(day, out);
    }
    if (write_time)
    {
        if (write_date)
            out += ' ';
        writeTwoDigits(hours, out);
        out += ':';
        writeTwoDigits(minutes, out);
        out += ':';
        writeTwoDigits(seconds, out);
        if (fraction)
            out += fmt::format(".{:03}", fraction);
    }
}

void formatNumber(double value, String & out)
{
    WriteBufferFromString buf(out, AppendModeTag{});
    writeFloatText(value, buf);
    buf.finalize();
}

/// Formats a duration in days as the total number of hours, minutes and seconds, like `[h]:mm:ss` displays it: 2.5 is `60:00:00`.
void formatDuration(double days, String & out)
{
    if (days < 0)
    {
        out += '-';
        days = -days;
    }
    /// Excel stores times with the precision of milliseconds.
    UInt64 total_milliseconds = static_cast<UInt64>(std::llround(days * MILLISECONDS_IN_DAY));
    UInt64 hours = total_milliseconds / 3600000;
    UInt32 minutes = static_cast<UInt32>(total_milliseconds / 60000 % 60);
    UInt32 seconds = static_cast<UInt32>(total_milliseconds / 1000 % 60);
    UInt32 fraction = static_cast<UInt32>(total_milliseconds % 1000);
    out += fmt::format("{:02}:", hours);
    writeTwoDigits(minutes, out);
    out += ':';
    writeTwoDigits(seconds, out);
    if (fraction)
        out += fmt::format(".{:03}", fraction);
}

bool isBuiltinDateFormat(UInt32 id, NumberFormatKind & kind)
{
    if ((id >= 14 && id <= 17) || (id >= 27 && id <= 31) || id == 36 || (id >= 50 && id <= 54) || id == 57 || id == 58)
        kind = NumberFormatKind::Date;
    else if ((id >= 18 && id <= 21) || (id >= 32 && id <= 35) || id == 45 || id == 47 || id == 55 || id == 56)
        kind = NumberFormatKind::Time;
    else if (id == 46) /// `[h]:mm:ss`
        kind = NumberFormatKind::Duration;
    else if (id == 22)
        kind = NumberFormatKind::DateTime;
    else
        return false;
    return true;
}

/// Inserts a value given as text by using the text deserialization of the type.
void insertText(IColumn & column, const SerializationPtr & serialization, std::string_view text, const FormatSettings & format_settings)
{
    ReadBufferFromMemory buf(text.data(), text.size());
    serialization->deserializeWholeText(column, buf, format_settings);
}

bool tryInsertText(IColumn & column, const SerializationPtr & serialization, std::string_view text, const FormatSettings & format_settings)
{
    ReadBufferFromMemory buf(text.data(), text.size());
    return serialization->tryDeserializeWholeText(column, buf, format_settings);
}

/// Appends a number written as a plain decimal (like `-12.50`, without an exponent) without the trailing zeros of the fraction.
/// Returns false and appends nothing if the text is not a plain decimal with a fraction.
bool appendPlainDecimalText(std::string_view text, String & out)
{
    size_t pos = 0;
    if (pos < text.size() && text[pos] == '-')
        ++pos;
    size_t integer_begin = pos;
    while (pos < text.size() && isNumericASCII(text[pos]))
        ++pos;
    if (pos == integer_begin || pos == text.size() || text[pos] != '.')
        return false;
    size_t point = pos;
    ++pos;
    while (pos < text.size() && isNumericASCII(text[pos]))
        ++pos;
    if (pos != text.size())
        return false;

    size_t end = text.find_last_not_of('0');
    /// An integer like `1.00` is handled by `numberTextToInteger`.
    if (end == point)
        return false;
    out.append(text.substr(0, end + 1));
    return true;
}

/// Converts the textual representation of an integral number, like `1.0`, `-12E2` or `9007199254740993.0`,
/// to the decimal notation of the integer (`1`, `-1200`, `9007199254740993`) with exact arithmetic.
/// Returns false if the text is not a number or the number is not an integer.
bool numberTextToInteger(std::string_view text, String & out)
{
    /// No integer data type has more digits.
    constexpr size_t max_digits = 100;

    size_t pos = 0;
    bool negative = false;
    if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
    {
        negative = text[pos] == '-';
        ++pos;
    }

    String digits;
    size_t integer_begin = pos;
    while (pos < text.size() && isNumericASCII(text[pos]))
        ++pos;
    digits.append(text.substr(integer_begin, pos - integer_begin));

    size_t fraction_size = 0;
    if (pos < text.size() && text[pos] == '.')
    {
        ++pos;
        size_t fraction_begin = pos;
        while (pos < text.size() && isNumericASCII(text[pos]))
            ++pos;
        fraction_size = pos - fraction_begin;
        digits.append(text.substr(fraction_begin, fraction_size));
    }
    if (digits.empty())
        return false;

    Int64 exponent = 0;
    if (pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
    {
        ++pos;
        bool negative_exponent = false;
        if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
        {
            negative_exponent = text[pos] == '-';
            ++pos;
        }
        size_t exponent_begin = pos;
        while (pos < text.size() && isNumericASCII(text[pos]))
        {
            /// Saturate: such exponents produce either zero or a number that is too large for any data type.
            if (exponent < 1000000)
                exponent = exponent * 10 + (text[pos] - '0');
            ++pos;
        }
        if (pos == exponent_begin)
            return false;
        if (negative_exponent)
            exponent = -exponent;
    }
    if (pos != text.size())
        return false;

    /// The value is `digits * 10^exponent`.
    exponent -= static_cast<Int64>(fraction_size);

    size_t first_nonzero = digits.find_first_not_of('0');
    if (first_nonzero == String::npos)
    {
        out = "0";
        return true;
    }
    digits.erase(0, first_nonzero);

    if (exponent < 0)
    {
        size_t drop = static_cast<size_t>(-exponent);
        /// The dropped digits must be zeros. The first digit is not zero, so all digits cannot be dropped.
        if (drop >= digits.size() || digits.find_first_not_of('0', digits.size() - drop) != String::npos)
            return false;
        digits.resize(digits.size() - drop);
    }
    else
    {
        if (digits.size() + static_cast<size_t>(exponent) > max_digits)
            return false;
        digits.append(static_cast<size_t>(exponent), '0');
    }

    out.clear();
    if (negative)
        out += '-';
    out += digits;
    return true;
}

LocalDateTime serialToLocalDateTimeOrThrow(double serial, bool date1904)
{
    auto result = serialToLocalDateTime(serial, date1904);
    if (!result)
        throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "The number {} is not a valid Excel date", serial);
    return *result;
}

Int64 makeDateTime(const DateLUTImpl & time_zone, const LocalDateTime & value)
{
    Int64 year = 0;
    UInt32 month = 0;
    UInt32 day = 0;
    civilFromDays(value.days_since_epoch, year, month, day);
    UInt32 seconds = value.milliseconds_of_day / 1000;
    return time_zone.makeDateTime(
        static_cast<Int16>(year),
        static_cast<UInt8>(month),
        static_cast<UInt8>(day),
        static_cast<UInt8>(seconds / 3600),
        static_cast<UInt8>(seconds / 60 % 60),
        static_cast<UInt8>(seconds % 60));
}

/// Inserts a number cell into a column of a date or date-time type. Returns false if the type is not a date or date-time type.
bool tryInsertSerialDate(IColumn & column, const IDataType & type, double serial, bool date1904)
{
    WhichDataType which(type);
    if (which.isDate())
    {
        auto value = serialToLocalDateTimeOrThrow(serial, date1904);
        if (value.days_since_epoch < 0 || value.days_since_epoch > DATE_LUT_MAX_DAY_NUM)
            throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "The Excel date {} is out of the range of the `Date` type", serial);
        assert_cast<ColumnDate &>(column).getData().push_back(static_cast<UInt16>(value.days_since_epoch));
        return true;
    }
    if (which.isDate32())
    {
        auto value = serialToLocalDateTimeOrThrow(serial, date1904);
        assert_cast<ColumnDate32 &>(column).getData().push_back(static_cast<Int32>(value.days_since_epoch));
        return true;
    }
    if (which.isDateTime())
    {
        auto value = serialToLocalDateTimeOrThrow(serial, date1904);
        /// Round to whole seconds.
        if (value.milliseconds_of_day % 1000 >= 500)
        {
            value.milliseconds_of_day += 1000;
            if (value.milliseconds_of_day >= MILLISECONDS_IN_DAY)
            {
                value.milliseconds_of_day -= MILLISECONDS_IN_DAY;
                ++value.days_since_epoch;
            }
        }
        Int64 time = makeDateTime(assert_cast<const DataTypeDateTime &>(type).getTimeZone(), value);
        if (time < 0 || time > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "The Excel date {} is out of the range of the `DateTime` type", serial);
        assert_cast<ColumnDateTime &>(column).getData().push_back(static_cast<UInt32>(time));
        return true;
    }
    if (which.isDateTime64())
    {
        const auto & date_time64_type = assert_cast<const DataTypeDateTime64 &>(type);
        auto value = serialToLocalDateTimeOrThrow(serial, date1904);
        Int64 time = makeDateTime(date_time64_type.getTimeZone(), value);
        UInt32 scale = date_time64_type.getScale();
        Int64 milliseconds = value.milliseconds_of_day % 1000;
        Int64 fraction = scale >= 3 ? milliseconds * intExp10(scale - 3) : milliseconds / intExp10(3 - scale);
        /// The range of Excel dates is wider than the range of `DateTime64` with a high scale.
        Int64 scaled = 0;
        if (common::mulOverflow(time, static_cast<Int64>(intExp10(scale)), scaled) || common::addOverflow(scaled, fraction, scaled))
            throw Exception(
                ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED,
                "The Excel date {} is out of the range of the `DateTime64({})` type", serial, scale);
        assert_cast<ColumnDateTime64 &>(column).getData().push_back(DateTime64(scaled));
        return true;
    }
    return false;
}

void insertNotNullCell(
    IColumn & column,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    const Cell & cell,
    bool date1904,
    const FormatSettings & format_settings)
{
    WhichDataType which(type);

    if (which.isString())
    {
        if (cell.type == CellType::String)
        {
            assert_cast<ColumnString &>(column).insertData(cell.text.data(), cell.text.size());
        }
        else
        {
            String text;
            cellToString(cell, date1904, text);
            assert_cast<ColumnString &>(column).insertData(text.data(), text.size());
        }
        return;
    }

    if (cell.type == CellType::String)
    {
        insertText(column, serialization, cell.text, format_settings);
        return;
    }

    if (cell.type == CellType::Bool)
    {
        if (which.isNativeInteger() || which.isFloat() || which.isDecimal())
            insertText(column, serialization, cell.number != 0 ? "1" : "0", format_settings);
        else
            insertText(column, serialization, cell.number != 0 ? "true" : "false", format_settings);
        return;
    }

    chassert(cell.type == CellType::Number);

    if (which.isFloat64())
    {
        assert_cast<ColumnFloat64 &>(column).getData().push_back(cell.number);
        return;
    }
    if (which.isFloat32())
    {
        assert_cast<ColumnFloat32 &>(column).getData().push_back(static_cast<Float32>(cell.number));
        return;
    }
    if (tryInsertSerialDate(column, *type, cell.number, date1904))
        return;

    if (which.isIntegerOrDecimal())
    {
        /// The original text is exact, while the double may be rounded (e.g. for integers above 2^53).
        if (cell.text.empty())
        {
            String text;
            formatNumber(cell.number, text);
            insertText(column, serialization, text, format_settings);
            return;
        }
        if (tryInsertText(column, serialization, cell.text, format_settings))
            return;
        /// The original text may be like `1.0` or `1E+3`, which is not a valid integer. Convert it exactly.
        /// If the number is not an integer, the deserialization of the original text throws an exception.
        String integer_text;
        if (numberTextToInteger(cell.text, integer_text))
            insertText(column, serialization, integer_text, format_settings);
        else
            insertText(column, serialization, cell.text, format_settings);
        return;
    }

    String text;
    cellToString(cell, date1904, text);
    insertText(column, serialization, text, format_settings);
}

}

String columnName(UInt32 column)
{
    String result;
    UInt64 value = static_cast<UInt64>(column) + 1;
    while (value)
    {
        --value;
        result.insert(result.begin(), static_cast<char>('A' + value % 26));
        value /= 26;
    }
    return result;
}

bool parseCellReference(std::string_view reference, std::optional<UInt64> & row, std::optional<UInt32> & column)
{
    row.reset();
    column.reset();

    size_t pos = 0;
    if (pos < reference.size() && reference[pos] == '$')
        ++pos;

    UInt64 column_number = 0;
    size_t column_begin = pos;
    while (pos < reference.size() && isAlphaASCII(reference[pos]))
    {
        column_number = column_number * 26 + (toUpperIfAlphaASCII(reference[pos]) - 'A' + 1);
        if (column_number > XLSX_MAX_COLUMNS)
            return false;
        ++pos;
    }
    if (pos > column_begin)
        column = static_cast<UInt32>(column_number - 1);

    if (pos < reference.size() && reference[pos] == '$')
        ++pos;

    UInt64 row_number = 0;
    size_t row_begin = pos;
    while (pos < reference.size() && isNumericASCII(reference[pos]))
    {
        row_number = row_number * 10 + (reference[pos] - '0');
        if (row_number > XLSX_MAX_ROWS)
            return false;
        ++pos;
    }
    if (pos > row_begin)
    {
        if (row_number == 0)
            return false;
        row = row_number - 1;
    }

    return pos == reference.size() && (row || column);
}

CellRange parseCellRange(std::string_view range)
{
    auto throw_bad = [&]
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid cell range '{}'. Expected a range like 'B2:D10', 'B2:D', 'A:C', '3:10', or a top-left cell like 'B2'",
            range);
    };

    CellRange result;
    auto colon = range.find(':');
    std::string_view first = range.substr(0, colon);
    std::optional<UInt64> row;
    std::optional<UInt32> column;
    if (!parseCellReference(first, row, column))
        throw_bad();
    result.first_row = row.value_or(0);
    result.first_column = column.value_or(0);

    if (colon != std::string_view::npos)
    {
        if (!parseCellReference(range.substr(colon + 1), row, column))
            throw_bad();
        result.last_row = row;
        result.last_column = column;
        if ((result.last_row && *result.last_row < result.first_row) || (result.last_column && *result.last_column < result.first_column))
            throw_bad();
    }

    return result;
}

NumberFormatKind classifyNumberFormat(UInt32 builtin_id, std::string_view format_code)
{
    NumberFormatKind kind = NumberFormatKind::Number;
    if (format_code.empty())
    {
        isBuiltinDateFormat(builtin_id, kind);
        return kind;
    }

    bool has_date = false;
    bool has_time = false;
    bool has_month_or_minute = false;
    bool has_elapsed_time = false;

    for (size_t pos = 0; pos < format_code.size(); ++pos)
    {
        char c = format_code[pos];
        if (c == ';')
            break; /// Only the first section (for positive numbers) matters.
        if (c == '"')
        {
            auto end = format_code.find('"', pos + 1);
            if (end == std::string_view::npos)
                break;
            pos = end;
        }
        else if (c == '\\' || c == '_' || c == '*')
        {
            ++pos; /// The next character is a literal (or a padding character).
        }
        else if (c == '[')
        {
            auto end = format_code.find(']', pos + 1);
            if (end == std::string_view::npos)
                break;
            /// Elapsed time like `[h]:mm:ss`; other brackets are colors, conditions and locales.
            std::string_view content = format_code.substr(pos + 1, end - pos - 1);
            if (!content.empty() && content.find_first_not_of("hHmMsS") == std::string_view::npos)
            {
                has_time = true;
                has_elapsed_time = true;
            }
            pos = end;
        }
        else if (c == 'y' || c == 'Y' || c == 'd' || c == 'D')
            has_date = true;
        else if (c == 'h' || c == 'H' || c == 's' || c == 'S')
            has_time = true;
        else if (c == 'm' || c == 'M')
            has_month_or_minute = true;
        else if ((c == 'a' || c == 'A') && (format_code.substr(pos, 5) == "AM/PM" || format_code.substr(pos, 5) == "am/pm"
                     || format_code.substr(pos, 3) == "A/P" || format_code.substr(pos, 3) == "a/p"))
            has_time = true;
    }

    /// `m` is a month unless it is next to hours or seconds, in which case it is minutes.
    if (has_month_or_minute && !has_time)
        has_date = true;

    if (has_elapsed_time && !has_date)
        return NumberFormatKind::Duration;
    if (has_date && has_time)
        return NumberFormatKind::DateTime;
    if (has_date)
        return NumberFormatKind::Date;
    if (has_time)
        return NumberFormatKind::Time;
    return NumberFormatKind::Number;
}

std::optional<LocalDateTime> serialToLocalDateTime(double serial, bool date1904)
{
    if (!std::isfinite(serial) || serial < 0 || serial >= MAX_SERIAL + 1)
        return {};

    /// Excel stores times with the precision of milliseconds, but the double may be slightly off.
    Int64 total_milliseconds = std::llround(serial * MILLISECONDS_IN_DAY);
    Int64 days = total_milliseconds / MILLISECONDS_IN_DAY;
    /// Rounding to milliseconds can carry a time on the last day into the next year.
    if (days > (date1904 ? MAX_SERIAL_1904 : MAX_SERIAL))
        return {};

    LocalDateTime result;
    result.milliseconds_of_day = static_cast<UInt32>(total_milliseconds % MILLISECONDS_IN_DAY);
    if (date1904)
        result.days_since_epoch = days - DAYS_FROM_1904_EPOCH_TO_UNIX_EPOCH;
    else if (days < 61)
        /// Excel considers 1900 a leap year (for compatibility with Lotus 1-2-3), so the serial numbers before 1900-03-01 are off by one day.
        /// The non-existent 1900-02-29 (serial 60) becomes 1900-03-01.
        result.days_since_epoch = days - DAYS_FROM_1900_EPOCH_TO_UNIX_EPOCH + 1;
    else
        result.days_since_epoch = days - DAYS_FROM_1900_EPOCH_TO_UNIX_EPOCH;
    return result;
}

std::optional<double> localDateTimeToSerial(Int64 days_since_epoch, double seconds_of_day)
{
    Int64 serial_days = days_since_epoch + DAYS_FROM_1900_EPOCH_TO_UNIX_EPOCH;
    if (serial_days < 61)
        --serial_days;
    if (serial_days < 1 || serial_days > MAX_SERIAL)
        return {};
    return static_cast<double>(serial_days) + seconds_of_day / 86400.0;
}

std::optional<double> localDateTimeToSerial(Int64 days_since_epoch, double seconds_of_day, bool date1904)
{
    if (!date1904)
        return localDateTimeToSerial(days_since_epoch, seconds_of_day);
    Int64 serial_days = days_since_epoch + DAYS_FROM_1904_EPOCH_TO_UNIX_EPOCH;
    if (serial_days < 0 || serial_days > MAX_SERIAL_1904)
        return {};
    return static_cast<double>(serial_days) + seconds_of_day / 86400.0;
}

bool parseISO8601Cell(std::string_view text, bool date1904, Cell & cell)
{
    auto malformed = [&]
    {
        return Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse the date '{}' of a cell of the date type in an XLSX sheet", text);
    };

    size_t pos = 0;
    bool has_date = false;
    bool has_time = false;
    UInt32 year = 0;
    UInt32 month = 1;
    UInt32 day = 1;
    UInt32 hours = 0;
    UInt32 minutes = 0;
    UInt32 seconds = 0;
    double fraction = 0;

    auto skip_char = [&](char c)
    {
        if (pos >= text.size() || text[pos] != c)
            return false;
        ++pos;
        return true;
    };

    /// A time without a date is either `Thh:mm:ss` or `hh:mm:ss`.
    if (!text.empty() && text[0] != 'T' && !(text.size() > 2 && text[2] == ':'))
    {
        if (!readDigits(text, pos, 4, year) || !skip_char('-') || !readDigits(text, pos, 2, month) || !skip_char('-')
            || !readDigits(text, pos, 2, day))
            throw malformed();
        static constexpr UInt32 days_in_month[] = {31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
        bool leap_year = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
        if (month < 1 || month > 12 || day < 1 || day > days_in_month[month - 1] || (month == 2 && day == 29 && !leap_year))
            throw malformed();
        has_date = true;
    }

    if (pos < text.size() && (text[pos] == 'T' || (!has_date && text[pos] != 'Z')))
    {
        if (text[pos] == 'T')
            ++pos;
        if (!readDigits(text, pos, 2, hours) || !skip_char(':') || !readDigits(text, pos, 2, minutes))
            throw malformed();
        if (pos < text.size() && text[pos] == ':')
        {
            ++pos;
            if (!readDigits(text, pos, 2, seconds))
                throw malformed();
            if (pos < text.size() && text[pos] == '.')
            {
                ++pos;
                double scale = 0.1;
                size_t first_digit = pos;
                while (pos < text.size() && isNumericASCII(text[pos]))
                {
                    fraction += (text[pos] - '0') * scale;
                    scale /= 10;
                    ++pos;
                }
                if (pos == first_digit)
                    throw malformed();
            }
        }
        /// 24:00:00 is the end of the day.
        if (hours > 24 || minutes > 59 || seconds > 59 || (hours == 24 && (minutes || seconds || fraction != 0)))
            throw malformed();
        has_time = true;
    }

    if (!has_date && !has_time)
        throw malformed();

    if (pos < text.size() && (text[pos] == 'Z' || text[pos] == '+' || text[pos] == '-') && has_time)
    {
        /// The time zone designator must be well-formed: `Z`, `+hh`, `+hhmm` or `+hh:mm` (or the same with `-`).
        if (text[pos] == 'Z')
        {
            ++pos;
        }
        else
        {
            ++pos;
            UInt32 offset_hours = 0;
            UInt32 offset_minutes = 0;
            if (!readDigits(text, pos, 2, offset_hours))
                throw malformed();
            if (pos < text.size())
            {
                skip_char(':');
                if (!readDigits(text, pos, 2, offset_minutes))
                    throw malformed();
            }
            if (offset_hours > 23 || offset_minutes > 59)
                throw malformed();
        }
        if (pos != text.size())
            throw malformed();
        /// Excel dates do not have a time zone, and there is no way to convert a time in UTC or with an offset to a local
        /// time without knowing the time zone of the reader. Keep such values as strings, so the time zone is not lost.
        return false;
    }
    if (pos < text.size() && text[pos] == 'Z')
        ++pos;
    if (pos != text.size())
        throw malformed();

    double seconds_of_day = hours * 3600.0 + minutes * 60.0 + seconds + fraction;

    if (!has_date)
    {
        /// The time `24:00:00` would be the same number as `00:00:00`. Keep it as a string, which is the type of the times anyway.
        if (hours == 24)
            return false;
        cell.type = CellType::Number;
        cell.format = NumberFormatKind::Time;
        cell.number = seconds_of_day / 86400.0;
        return true;
    }

    auto serial = localDateTimeToSerial(daysFromCivil(year, month, day), seconds_of_day, date1904);
    if (!serial)
        /// Excel cannot represent dates before 1900 (or 1904) as numbers, but they are valid in the cells of the date type.
        return false;

    cell.type = CellType::Number;
    cell.format = has_time ? NumberFormatKind::DateTime : NumberFormatKind::Date;
    cell.number = *serial;
    return true;
}

void cellToString(const Cell & cell, bool date1904, String & out)
{
    switch (cell.type)
    {
        case CellType::Empty:
        case CellType::Error:
            return;
        case CellType::String:
            out += cell.text;
            return;
        case CellType::Bool:
            out += cell.number != 0 ? "true" : "false";
            return;
        case CellType::Number:
            if (cell.format == NumberFormatKind::Duration && std::isfinite(cell.number))
            {
                formatDuration(cell.number, out);
                return;
            }
            if (cell.format != NumberFormatKind::Number)
            {
                if (auto value = serialToLocalDateTime(cell.number, date1904))
                {
                    formatLocalDateTime(*value, cell.format, out);
                    return;
                }
            }
            /// The original text is exact, while the double may be rounded (e.g. for integers above 2^53).
            /// Write such numbers exactly, but in the canonical form (`1E+3` is `1000` and `1.50` is `1.5`, like the double is formatted).
            if (!cell.text.empty())
            {
                String integer_text;
                if (numberTextToInteger(cell.text, integer_text))
                {
                    out += integer_text;
                    return;
                }
                if (appendPlainDecimalText(cell.text, out))
                    return;
            }
            formatNumber(cell.number, out);
            return;
    }
}

void decodeOOXMLEscapes(String & str)
{
    size_t pos = str.find("_x");
    if (pos == String::npos)
        return;

    /// Returns the UTF-16 code unit of an escape sequence `_xHHHH_` at the position, if there is one.
    auto escape_at = [&](size_t at) -> std::optional<UInt32>
    {
        if (at + 7 > str.size() || str[at] != '_' || str[at + 1] != 'x' || str[at + 6] != '_')
            return {};
        UInt32 code_unit = 0;
        for (size_t i = 2; i < 6; ++i)
        {
            if (!isHexDigit(str[at + i]))
                return {};
            code_unit = code_unit * 16 + unhex(str[at + i]);
        }
        return code_unit;
    };

    String result;
    result.reserve(str.size());
    size_t copied = 0;
    while (pos != String::npos)
    {
        auto code_unit = escape_at(pos);
        if (!code_unit)
        {
            pos = str.find("_x", pos + 1);
            continue;
        }

        result.append(str, copied, pos - copied);
        size_t end = pos + 7;
        UInt32 code_point = *code_unit;
        if (code_point >= 0xD800 && code_point < 0xE000)
        {
            /// Characters outside of the Basic Multilingual Plane are escaped as a pair of UTF-16 surrogates, like `_xD83D__xDE00_`.
            auto low = code_point < 0xDC00 ? escape_at(end) : std::nullopt;
            if (low && *low >= 0xDC00 && *low < 0xE000)
            {
                code_point = 0x10000 + ((code_point - 0xD800) << 10) + (*low - 0xDC00);
                end += 7;
            }
            else
                code_point = 0xFFFD; /// An unpaired surrogate cannot be represented in UTF-8.
        }

        if (code_point < 0x80)
            result += static_cast<char>(code_point);
        else if (code_point < 0x800)
        {
            result += static_cast<char>(0xC0 | (code_point >> 6));
            result += static_cast<char>(0x80 | (code_point & 0x3F));
        }
        else if (code_point < 0x10000)
        {
            result += static_cast<char>(0xE0 | (code_point >> 12));
            result += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
            result += static_cast<char>(0x80 | (code_point & 0x3F));
        }
        else
        {
            result += static_cast<char>(0xF0 | (code_point >> 18));
            result += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
            result += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
            result += static_cast<char>(0x80 | (code_point & 0x3F));
        }
        copied = end;
        pos = str.find("_x", copied);
    }
    result.append(str, copied, String::npos);
    str = std::move(result);
}

DataTypePtr resolveImplicitTimeZones(const DataTypePtr & type)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
        return make_intrusive<DataTypeNullable>(resolveImplicitTimeZones(nullable_type->getNestedType()));
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return make_intrusive<DataTypeLowCardinality>(resolveImplicitTimeZones(low_cardinality_type->getDictionaryType()));
    if (const auto * date_time_type = typeid_cast<const DataTypeDateTime *>(type.get()); date_time_type && !date_time_type->hasExplicitTimeZone())
        return make_intrusive<DataTypeDateTime>(DateLUT::instance().getTimeZone());
    if (const auto * date_time64_type = typeid_cast<const DataTypeDateTime64 *>(type.get()); date_time64_type && !date_time64_type->hasExplicitTimeZone())
        return make_intrusive<DataTypeDateTime64>(date_time64_type->getScale(), DateLUT::instance().getTimeZone());
    return type;
}

bool insertCell(
    IColumn & column,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    const Cell & cell,
    bool date1904,
    const FormatSettings & format_settings)
{
    /// Convert the cell to the dictionary type (keeping its nullability and the exact conversions of its type),
    /// and then insert the result into the `LowCardinality` column.
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
    {
        const auto & dictionary_type = low_cardinality_type->getDictionaryType();
        auto value = dictionary_type->createColumn();
        bool inserted = insertCell(*value, dictionary_type, dictionary_type->getDefaultSerialization(), cell, date1904, format_settings);
        assert_cast<ColumnLowCardinality &>(column).insertFromFullColumn(*value, 0);
        return inserted;
    }

    if (cell.isNull())
    {
        if (canContainNull(*type))
        {
            column.insertDefault();
            return true;
        }
        if (!format_settings.null_as_default)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot insert an empty cell into a column of non-Nullable type {}. "
                "Enable the setting `input_format_null_as_default` to insert the default value instead",
                type->getName());
        type->insertDefaultInto(column);
        return false;
    }

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(column);
        const auto & nested_type = nullable_type->getNestedType();
        insertNotNullCell(
            nullable_column.getNestedColumn(), nested_type, nested_type->getDefaultSerialization(), cell, date1904, format_settings);
        nullable_column.getNullMapData().push_back(false);
        return true;
    }

    insertNotNullCell(column, type, serialization, cell, date1904, format_settings);
    return true;
}

void ColumnTypeInferrer::add(const Cell & cell, bool date1904)
{
    switch (cell.type)
    {
        case CellType::Empty:
        case CellType::Error:
            has_empty = true;
            return;
        case CellType::String:
            has_string = true;
            return;
        case CellType::Bool:
            has_bool = true;
            return;
        case CellType::Number:
            switch (cell.format)
            {
                case NumberFormatKind::Time:
                case NumberFormatKind::Duration:
                    /// There are no data types for a time of day and a duration by default, so they are read as text like `12:30:00` or `60:00:00`.
                    has_string = true;
                    return;
                case NumberFormatKind::Date:
                case NumberFormatKind::DateTime:
                    /// A number that is not a valid Excel date (Excel shows `#####` for it) is read as a plain number.
                    if (serialToLocalDateTime(cell.number, date1904))
                    {
                        if (cell.format == NumberFormatKind::Date)
                            has_date = true;
                        else
                            has_date_time = true;
                        return;
                    }
                    [[fallthrough]];
                case NumberFormatKind::Number:
                    if (cell.text.empty())
                    {
                        /// 2^63 is exactly representable as a double.
                        if (cell.number == std::trunc(cell.number) && std::abs(cell.number) < 9223372036854775808.0)
                            has_integer = true;
                        else
                            has_float = true;
                    }
                    else
                    {
                        /// The original text is exact, while the double may be rounded: `9007199254740993.5` is read as an integer double,
                        /// and `9223372036854775807` as 2^63. So both the integrality and the range are checked on the text.
                        String integer_text;
                        Int64 integer = 0;
                        if (numberTextToInteger(cell.text, integer_text) && tryParse(integer, integer_text))
                            has_integer = true;
                        else
                            has_float = true;
                    }
                    return;
            }
    }
}

DataTypePtr ColumnTypeInferrer::getType(const FormatSettings & format_settings) const
{
    DataTypePtr type;
    size_t kinds = has_string + has_bool + (has_integer || has_float) + (has_date || has_date_time);
    if (kinds != 1 || has_string)
        type = make_intrusive<DataTypeString>();
    else if (has_bool)
        type = DataTypeFactory::instance().get("Bool");
    else if (has_date_time)
        type = make_intrusive<DataTypeDateTime64>(3);
    else if (has_date)
        type = make_intrusive<DataTypeDate32>();
    else if (has_float || !format_settings.try_infer_integers)
        type = make_intrusive<DataTypeFloat64>();
    else
        type = make_intrusive<DataTypeInt64>();

    /// 0 - never `Nullable`, 2 - `Nullable` if there are empty cells, 1 and 3 - always `Nullable` (the format has no metadata about nullability).
    bool make_nullable = format_settings.schema_inference_make_columns_nullable == 1 || format_settings.schema_inference_make_columns_nullable == 3
        || (format_settings.schema_inference_make_columns_nullable == 2 && (has_empty || kinds == 0));
    if (make_nullable)
        type = make_intrusive<DataTypeNullable>(type);
    return type;
}

std::optional<UInt32> findFirstUsedColumn(ISheetReader & sheet_reader)
{
    std::optional<UInt32> first_column;
    Row row;
    while (sheet_reader.readRow(row))
    {
        for (const auto & [column, cell] : row.cells)
        {
            if (!cell.isBlank() && (!first_column || column < *first_column))
                first_column = column;
        }
    }
    return first_column;
}

RangeReader::RangeReader(std::unique_ptr<ISheetReader> sheet_reader_, const FormatSettings & format_settings)
    : sheet_reader(std::move(sheet_reader_))
    , skip_empty_rows(format_settings.excel.skip_empty_rows)
    , date1904(sheet_reader->isDate1904())
{
    if (!format_settings.excel.range.empty())
    {
        range = parseCellRange(format_settings.excel.range);
        explicit_range = true;
    }
    else if (auto dimension = sheet_reader->getDimension())
        /// Use only the top-left corner of the used range: the cells to the left of it are empty.
        range.first_column = dimension->first_column;
}

bool RangeReader::readNonEmptyRow()
{
    while (true)
    {
        if (!sheet_reader->readRow(row))
            return false;
        if (row.index < range.first_row)
            continue;
        if (range.last_row && row.index > *range.last_row)
            return false;
        if (previous_row_index && row.index <= *previous_row_index)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Rows of the sheet are not ordered: row {} follows row {}", row.index + 1, *previous_row_index + 1);

        bool has_value = false;
        for (const auto & [column, cell] : row.cells)
        {
            if (column >= range.first_column && (!range.last_column || column <= *range.last_column) && !cell.isBlank())
            {
                has_value = true;
                break;
            }
        }
        if (has_value)
            return true;
    }
}

void RangeReader::setEmptyRow(VectorWithMemoryTracking<Cell> & cells) const
{
    cells.clear();
    /// A range with the last column has all its columns in every row, including the empty rows.
    if (range.last_column)
        cells.resize(*range.last_column - range.first_column + 1);
}

bool RangeReader::next(VectorWithMemoryTracking<Cell> & cells)
{
    if (finished)
        return false;

    for (auto & cell : cells)
        cell.reset();

    if (pending_empty_rows)
    {
        --pending_empty_rows;
        setEmptyRow(cells);
        return true;
    }

    if (reached_end)
    {
        finished = true;
        return false;
    }

    if (!has_pending_row)
    {
        /// The index of the row that follows the previous one. The rows of an explicit range start at its first row,
        /// while the default range starts at the first row with a value.
        std::optional<UInt64> next_row_index;
        if (previous_row_index)
            next_row_index = *previous_row_index + 1;
        else if (explicit_range)
            next_row_index = range.first_row;

        if (!readNonEmptyRow())
        {
            reached_end = true;
            /// Empty rows at the end of an explicit range with the last row.
            if (!skip_empty_rows && explicit_range && range.last_row && *next_row_index <= *range.last_row)
            {
                pending_empty_rows = *range.last_row - *next_row_index;
                setEmptyRow(cells);
                return true;
            }
            finished = true;
            return false;
        }

        /// Empty rows before a non-empty row: rows that are missing in the file or have only empty cells.
        if (!skip_empty_rows && next_row_index && row.index > *next_row_index)
        {
            pending_empty_rows = row.index - *next_row_index;
            has_pending_row = true;
            previous_row_index = row.index;
            --pending_empty_rows;
            setEmptyRow(cells);
            return true;
        }
        previous_row_index = row.index;
    }

    has_pending_row = false;

    /// The cells of a row are not necessarily ordered by column: the cells of `XLSX` with explicit references
    /// are in the order of the file. So the width is determined by the maximum column, not by the last cell.
    /// The width is the last column with a value: cells without a value (that have only formatting) between the values
    /// are kept as empty cells, but trailing ones do not add columns. A range with the last column has all its columns.
    size_t width = 0;
    if (range.last_column)
        width = *range.last_column - range.first_column + 1;
    else
        for (const auto & [column, cell] : row.cells)
            if (!cell.isBlank() && column >= range.first_column)
                width = std::max<size_t>(width, column - range.first_column + 1);

    cells.resize(width);
    for (auto & [column, cell] : row.cells)
        if (column >= range.first_column && column - range.first_column < width)
            std::swap(cells[column - range.first_column], cell);

    return true;
}

bool isHeaderRow(const VectorWithMemoryTracking<Cell> & cells, const FormatSettings & format_settings)
{
    if (format_settings.excel.header)
        return *format_settings.excel.header;

    /// Automatic detection: the first row is a header if all its cells that are not blank are strings.
    /// A cell with an error is not blank and not a string, so a row with it is not a header.
    bool has_value = false;
    for (const auto & cell : cells)
    {
        if (cell.isBlank())
            continue;
        if (cell.type != CellType::String)
            return false;
        has_value = true;
    }
    return has_value;
}

}

}
