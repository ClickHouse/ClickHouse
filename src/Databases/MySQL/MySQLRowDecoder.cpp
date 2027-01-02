#include <Databases/MySQL/MySQLRowDecoder.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <Core/MySQL/MySQLBinaryDecimal.h>
#include <Core/MySQL/MySQLBinaryJSON.h>
#include <Core/MySQL/MySQLReplicationReader.h>
#include <Core/MySQL/MySQLTemporal.h>
#include <DataTypes/DataTypeNullable.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/readFloatText.h>
#include <IO/WriteBufferFromString.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace MySQLReplication
{

namespace
{

using Kind = ColumnDataType::Kind;

/// The range of the dates and of the times with a date in ClickHouse: from 1900-01-01 to 2299-12-31.
/// MySQL has the years from 0 to 9999 and the "zero" values; what is out of the range is saturated.
constexpr Int64 min_day = -25567;
constexpr Int64 max_day = 120529;
constexpr Int64 seconds_in_day = 86400;

constexpr Int64 powers_of_ten[] = {1, 10, 100, 1000, 10000, 100000, 1000000};

struct Temporal
{
    bool negative = false;
    UInt32 year = 0;
    UInt32 month = 0;
    UInt32 day = 0;
    UInt32 hour = 0;
    UInt32 minute = 0;
    UInt32 second = 0;
    UInt32 microsecond = 0;
};

/// The binary forms have more bits than the ranges of the parts need, and the servers write only the values
/// of the ranges: a value which is out of them is damaged, or is of a form which is not known here.
void checkDateTime(const Temporal & value)
{
    if (const char * what = findInvalidPartOfDateTime(
            value.year, value.month, value.day, value.hour, value.minute, value.second, value.microsecond))
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A value of a date or of a date with a time of MySQL is not one which a server writes ({}): "
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
            what, value.year, value.month, value.day, value.hour, value.minute, value.second, value.microsecond);
}

void checkTime(const Temporal & value)
{
    if (const char * what = findInvalidPartOfTime(value.hour, value.minute, value.second, value.microsecond))
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A value of the TIME type of MySQL is not one which a server writes ({}): {}{:02}:{:02}:{:02}.{:06}",
            what, value.negative ? "-" : "", value.hour, value.minute, value.second, value.microsecond);
}

/// The number of days since 1970-01-01 in the proleptic Gregorian calendar.
Int64 getDayNumber(Int64 year, UInt32 month, UInt32 day)
{
    /// The year begins in March here, so that the day of a leap year is the last one. All the numbers are signed:
    /// the month is shifted back.
    year -= month <= 2;
    const Int64 era = (year >= 0 ? year : year - 399) / 400;
    const Int64 year_of_era = year - era * 400;
    const Int64 shifted_month = static_cast<Int64>(month) + (month > 2 ? -3 : 9);
    const Int64 day_of_year = (153 * shifted_month + 2) / 5 + static_cast<Int64>(day) - 1;
    const Int64 day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    return era * 146097 + day_of_era - 719468;
}

/// A date of MySQL can have a zero month and a zero day: they are taken as the first ones.
Int64 getDayNumber(const Temporal & value)
{
    return getDayNumber(value.year, std::clamp<UInt32>(value.month, 1, 12), std::clamp<UInt32>(value.day, 1, 31));
}

void insertDate(IColumn & column, const Temporal & value)
{
    const Int64 day = std::clamp(getDayNumber(value), min_day, max_day);
    assert_cast<ColumnInt32 &>(column).insertValue(static_cast<Int32>(day));
}

/// For `DATETIME`: the date and the time are taken as if they were in UTC.
void insertDateTime(IColumn & column, const Temporal & value, UInt32 scale)
{
    const Int64 day = getDayNumber(value);
    Int64 seconds = 0;
    Int64 fraction = 0;
    if (day < min_day)
    {
        seconds = min_day * seconds_in_day;
    }
    else if (day > max_day)
    {
        seconds = (max_day + 1) * seconds_in_day - 1;
        fraction = powers_of_ten[scale] - 1;
    }
    else
    {
        seconds = day * seconds_in_day + value.hour * 3600 + value.minute * 60 + value.second;
        fraction = value.microsecond / powers_of_ten[6 - scale];
    }

    assert_cast<ColumnDecimal<DateTime64> &>(column).insertValue(DateTime64(seconds * powers_of_ten[scale] + fraction));
}

/// For `TIMESTAMP`: a number of seconds since the epoch.
void insertTimestamp(IColumn & column, Int64 seconds, UInt32 microsecond, UInt32 scale)
{
    if (scale == 0)
    {
        assert_cast<ColumnUInt32 &>(column).insertValue(static_cast<UInt32>(std::clamp<Int64>(seconds, 0, std::numeric_limits<UInt32>::max())));
        return;
    }

    assert_cast<ColumnDecimal<DateTime64> &>(column).insertValue(
        DateTime64(seconds * powers_of_ten[scale] + microsecond / powers_of_ten[6 - scale]));
}

void insertTime(IColumn & column, const Temporal & value, UInt32 scale)
{
    const Int64 seconds = static_cast<Int64>(value.hour) * 3600 + value.minute * 60 + value.second;
    const Int64 sign = value.negative ? -1 : 1;

    if (scale == 0)
        assert_cast<ColumnInt32 &>(column).insertValue(static_cast<Int32>(sign * seconds));
    else
        assert_cast<ColumnDecimal<Time64> &>(column).insertValue(
            Time64(sign * (seconds * powers_of_ten[scale] + value.microsecond / powers_of_ten[6 - scale])));
}

void insertYear(IColumn & column, UInt32 year)
{
    assert_cast<ColumnUInt16 &>(column).insertValue(static_cast<UInt16>(year));
}

/// `max_elements` is the number of the type: a vector of MySQL has up to that many elements (`VECTOR(3)` holds
/// a vector of two elements and does not hold one of four), and a vector of MariaDB has exactly that many.
void insertVector(IColumn & column, std::string_view bytes, size_t max_elements)
{
    if (bytes.size() % sizeof(Float32) != 0 || (max_elements && bytes.size() / sizeof(Float32) > max_elements))
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Invalid size {} of a value of the VECTOR({}) type", bytes.size(), max_elements);

    auto & array = assert_cast<ColumnArray &>(column);
    auto & data = assert_cast<ColumnFloat32 &>(array.getData()).getData();
    const size_t elements = bytes.size() / sizeof(Float32);
    for (size_t i = 0; i < elements; ++i)
    {
        UInt32 bits = 0;
        for (size_t j = 0; j < sizeof(Float32); ++j)
            bits |= static_cast<UInt32>(static_cast<UInt8>(bytes[i * sizeof(Float32) + j])) << (8 * j);
        Float32 value = 0;
        memcpy(&value, &bits, sizeof(value));
        data.push_back(value);
    }
    array.getOffsets().push_back(data.size());
}

void insertBit(IColumn & column, std::string_view bytes)
{
    if (bytes.size() > 8)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid size {} of a value of the BIT type", bytes.size());

    UInt64 value = 0;
    for (char c : bytes)
        value = (value << 8) | static_cast<UInt8>(c);
    assert_cast<ColumnUInt64 &>(column).insertValue(value);
}

[[noreturn]] void throwCannotParse(const ColumnDefinition & definition, std::string_view text)
{
    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
        "Cannot parse the value '{}' of the column {} of the type {} of MySQL", text, definition.name, definition.type.toString());
}

/// Reads a number of at most `max_digits` digits. Returns the number of the digits.
size_t readDigits(const char *& pos, const char * end, UInt32 & value, size_t max_digits)
{
    value = 0;
    size_t digits = 0;
    while (pos < end && isNumericASCII(*pos) && digits < max_digits)
    {
        value = value * 10 + (*pos - '0');
        ++pos;
        ++digits;
    }
    return digits;
}

/// The digits after the decimal point as microseconds.
UInt32 readMicroseconds(const char *& pos, const char * end)
{
    if (pos == end || *pos != '.')
        return 0;
    ++pos;

    UInt32 value = 0;
    const size_t digits = readDigits(pos, end, value, 6);
    for (size_t i = digits; i < 6; ++i)
        value *= 10;
    /// More digits than the microseconds are not possible in MySQL, but they must not break the parsing.
    while (pos < end && isNumericASCII(*pos))
        ++pos;
    return value;
}

bool skipChar(const char *& pos, const char * end, char c)
{
    if (pos == end || *pos != c)
        return false;
    ++pos;
    return true;
}

/// `YYYY-MM-DD`
bool parseDateText(const char *& pos, const char * end, Temporal & value)
{
    return readDigits(pos, end, value.year, 4) && skipChar(pos, end, '-') && readDigits(pos, end, value.month, 2)
        && skipChar(pos, end, '-') && readDigits(pos, end, value.day, 2);
}

/// `hh:mm:ss[.ffffff]`, the hours can have three digits.
bool parseTimeText(const char *& pos, const char * end, Temporal & value)
{
    if (!readDigits(pos, end, value.hour, 3) || !skipChar(pos, end, ':') || !readDigits(pos, end, value.minute, 2)
        || !skipChar(pos, end, ':') || !readDigits(pos, end, value.second, 2))
        return false;
    value.microsecond = readMicroseconds(pos, end);
    return true;
}

const FormatSettings & getFormatSettings()
{
    static const FormatSettings settings;
    return settings;
}

/// The length of a value of the `STRING` type of the binary log (`CHAR` and `BINARY`) is written in one or in two bytes
/// depending on the maximum length, which is packed into the metadata together with the real type.
size_t getMaxLengthOfStringType(UInt16 metadata)
{
    const UInt32 high = metadata >> 8;
    const UInt32 low = metadata & 0xFF;
    if ((high & 0x30) != 0x30)
        return low | (((high & 0x30) ^ 0x30) << 4);
    return low;
}

ColumnType getRealStringType(UInt16 metadata)
{
    const auto real_type = static_cast<ColumnType>(metadata >> 8);
    if (real_type == ColumnType::Enum || real_type == ColumnType::Set)
        return real_type;
    return ColumnType::String;
}

/// The fraction of a second of the types with a precision: one byte for every two digits, in big endian.
UInt32 readFractionAsMicroseconds(PayloadReader & in, UInt32 scale)
{
    UInt32 microseconds = 0;
    switch (scale)
    {
        case 0:
            break;
        case 1:
        case 2:
            microseconds = static_cast<UInt32>(in.readUIntBigEndian(1)) * 10000;
            break;
        case 3:
        case 4:
            microseconds = static_cast<UInt32>(in.readUIntBigEndian(2)) * 100;
            break;
        case 5:
        case 6:
            microseconds = static_cast<UInt32>(in.readUIntBigEndian(3));
            break;
        default:
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid precision {} of a temporal type in the binary log", scale);
    }

    /// The bytes can hold more than a second.
    if (microseconds > 999999)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The fraction of a second of a temporal value in the binary log is {} microseconds: it is not a value "
            "which a server writes", microseconds);
    return microseconds;
}

Temporal readTime2(PayloadReader & in, UInt32 scale)
{
    /// The value is a signed number in a packed form with an offset; the fraction of a negative value
    /// is its complement.
    Int64 packed = 0;
    switch (scale)
    {
        case 0:
        {
            const Int64 integer_part = static_cast<Int64>(in.readUIntBigEndian(3)) - 0x800000;
            packed = integer_part * (1LL << 24);
            break;
        }
        case 1:
        case 2:
        {
            Int64 integer_part = static_cast<Int64>(in.readUIntBigEndian(3)) - 0x800000;
            Int64 fraction = static_cast<Int64>(in.readUIntBigEndian(1));
            if (integer_part < 0 && fraction)
            {
                ++integer_part;
                fraction -= 0x100;
            }
            packed = integer_part * (1LL << 24) + fraction * 10000;
            break;
        }
        case 3:
        case 4:
        {
            Int64 integer_part = static_cast<Int64>(in.readUIntBigEndian(3)) - 0x800000;
            Int64 fraction = static_cast<Int64>(in.readUIntBigEndian(2));
            if (integer_part < 0 && fraction)
            {
                ++integer_part;
                fraction -= 0x10000;
            }
            packed = integer_part * (1LL << 24) + fraction * 100;
            break;
        }
        case 5:
        case 6:
            packed = static_cast<Int64>(in.readUIntBigEndian(6)) - 0x800000000000LL;
            break;
        default:
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid precision {} of the TIME type in the binary log", scale);
    }

    Temporal res;
    res.negative = packed < 0;
    const UInt64 value = res.negative ? static_cast<UInt64>(-packed) : static_cast<UInt64>(packed);
    const UInt64 time = value >> 24;
    res.microsecond = static_cast<UInt32>(value % (1ULL << 24));
    /// All the bits above the minutes are the hours (the value has up to 24 bits before the fraction).
    res.hour = static_cast<UInt32>(time >> 12);
    res.minute = static_cast<UInt32>((time >> 6) % (1 << 6));
    res.second = static_cast<UInt32>(time % (1 << 6));
    return res;
}

Temporal readDateTime2(PayloadReader & in, UInt32 scale)
{
    const Int64 integer_part = static_cast<Int64>(in.readUIntBigEndian(5)) - 0x8000000000LL;
    Temporal res;
    res.microsecond = readFractionAsMicroseconds(in, scale);

    /// A value of `DATETIME` is not negative: the servers write the zero value as zero (the bytes 0x80 0x00 0x00 0x00 0x00),
    /// and what is less is a damaged value.
    if (integer_part < 0)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "A value of the DATETIME type in the binary log is negative");
    const UInt64 value = static_cast<UInt64>(integer_part);
    const UInt64 year_month_day = value >> 17;
    const UInt64 year_month = year_month_day >> 5;
    const UInt64 time = value % (1 << 17);

    res.day = static_cast<UInt32>(year_month_day % (1 << 5));
    res.month = static_cast<UInt32>(year_month % 13);
    res.year = static_cast<UInt32>(year_month / 13);
    res.second = static_cast<UInt32>(time % (1 << 6));
    res.minute = static_cast<UInt32>((time >> 6) % (1 << 6));
    res.hour = static_cast<UInt32>(time >> 12);
    return res;
}

template <typename T>
void insertDecimal(IColumn & column, std::string_view bytes, UInt32 precision, UInt32 scale)
{
    using NativeType = typename T::NativeType;
    assert_cast<ColumnDecimal<T> &>(column).insertValue(T(readBinaryDecimal<NativeType>(bytes, precision, scale)));
}

}

ValueConverter::ValueConverter(const ColumnDefinition & definition_)
    : definition(definition_)
    , type(getClickHouseType(definition.type, definition.nullable))
{
    if (definition.type.kind == Kind::UUID || definition.type.kind == Kind::Inet4 || definition.type.kind == Kind::Inet6)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The type {} of the column {} is not supported for the replication", definition.type.toString(), definition.name);

    column_is_nullable = type->isNullable();
    nested_type = removeNullable(type);
    nested_serialization = nested_type->getDefaultSerialization();

    if (definition.type.isCharacter() && !CharsetConverter::isCompatibleWithUTF8(definition.charset))
        charset_converter = std::make_unique<CharsetConverter>(definition.charset);
}

ValueConverter::~ValueConverter() = default;

Float64 ValueConverter::roundFloat(Float64 value) const
{
    if (!definition.type.precision || !std::isfinite(value))
        return value;

    /// As MySQL does it (`my_double_round`): the value multiplied by 10^D is rounded to the nearest whole number,
    /// to the even one of the two nearest, so `-2.5` becomes `-2` for `D` = 0, as `2.5` becomes `2`.
    const Float64 power = std::pow(10.0, static_cast<Float64>(definition.type.scale));
    const Float64 scaled = value * power;
    if (!std::isfinite(scaled))
        return value;
    const Float64 rounded = std::rint(scaled) / power;

    /// MySQL keeps the values as they are when the scale of the column is made smaller in place
    /// (`ALTER TABLE ... MODIFY k DOUBLE(10, 1)`), and two values which differ beyond the scale are different keys.
    /// A value of the key is not rounded: rows with such values could not be told apart.
    /// The values of `FLOAT` are kept in `Float32`, so they are compared as `Float32`: `1.2` of `FLOAT(10, 1)` is
    /// `1.2000000476837158` as `Float64`, and its rounded value becomes the same `Float32` again.
    const bool is_changed = definition.type.kind == Kind::Float
        ? static_cast<Float32>(rounded) != static_cast<Float32>(value)
        : rounded != value;
    if (is_key_column && is_changed)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The column {} of the key of the table of the type {} has the value {}, which has more digits than the scale "
            "of the type. Such a value is not kept exactly in ClickHouse, and the rows with such values in the key "
            "could not be told apart", definition.name, definition.type.toString(), value);

    return rounded;
}

void ValueConverter::checkKeyValueIsExact(Int64 year, UInt32 month, UInt32 day) const
{
    if (!is_key_column)
        return;

    /// MySQL can keep a day which the month does not have (`ALLOW_INVALID_DATES`): it would become a day of the next month.
    static constexpr UInt32 days_in_month[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool is_leap_year = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    const bool is_date = month >= 1 && month <= 12 && day >= 1
        && day <= days_in_month[month - 1] + (month == 2 && is_leap_year ? 1 : 0);
    const Int64 day_number = is_date ? getDayNumber(year, month, day) : 0;
    if (is_date && day_number >= min_day && day_number <= max_day)
        return;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "The column {} of the key of the table has the value {:04}-{:02}-{:02}, which is not a date from 1900-01-01 to 2299-12-31. "
        "Such a value is not kept exactly in ClickHouse, and the rows with such values in the key could not be told apart",
        definition.name, year, month, day);
}
ValueConverter::ValueConverter(ValueConverter &&) noexcept = default;

void ValueConverter::setBinlogCharset(const String & charset)
{
    if (!definition.type.isCharacter() || charset == definition.charset)
        return;

    definition.charset = charset;
    if (CharsetConverter::isCompatibleWithUTF8(charset))
        charset_converter.reset();
    else
        charset_converter = std::make_unique<CharsetConverter>(charset);
}

String ValueConverter::getSelectExpression() const
{
    String name = backQuoteMySQL(definition.name);

    /// A floating point number is shown by MySQL with a limited number of digits, unless it is a result
    /// of an expression of the double precision.
    if (definition.type.kind == Kind::Float || definition.type.kind == Kind::Double)
        return fmt::format("({} + 0e0)", name);

    /// A string of a character set which is not UTF-8 is read in its bytes, as it is in the binary log, and is
    /// converted here: the server would convert it by its own tables, and the value would depend on the way it came.
    if (charset_converter && (definition.type.kind == Kind::Char || definition.type.kind == Kind::VarChar || definition.type.kind == Kind::Text))
        return fmt::format("CAST({} AS BINARY)", name);

    return name;
}

void ValueConverter::insertNull(IColumn & column) const
{
    if (definition.type.kind == Kind::Vector)
    {
        column.insertDefault();
        return;
    }

    if (!definition.nullable)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "A NULL in the column {} of the type {} which is not nullable", definition.name, definition.type.toString());

    if (definition.type.kind == Kind::Enum)
        column.insert(Field());
    else
        column.insertDefault();
}

void ValueConverter::insertString(IColumn & column, std::string_view value, bool convert_charset)
{
    if (convert_charset && charset_converter)
    {
        buffer.clear();
        /// The rows are identified by the values of the key: two values which differ in such characters would be one value.
        if (is_key_column)
        {
            if (!charset_converter->convertKey(value, buffer))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The column {} of the key of the table has a value with a character of the character set {} which is not "
                    "in Unicode, or which is the same in Unicode as another character of this character set. Such a value "
                    "is not kept exactly in ClickHouse, and the rows with such values in the key could not be told apart",
                    definition.name, definition.charset);
        }
        else
        {
            (void)charset_converter->convert(value, buffer);
        }

        value = buffer;
    }

    column.insertData(value.data(), value.size());
}

void ValueConverter::insertTemporalFromText(IColumn & column, std::string_view text) const
{
    const char * pos = text.data();
    const char * end = pos + text.size();
    Temporal value;

    switch (definition.type.kind)
    {
        case Kind::Date:
            if (!parseDateText(pos, end, value) || pos != end)
                throwCannotParse(definition, text);
            checkDateTime(value);
            checkKeyValueIsExact(value.year, value.month, value.day);
            insertDate(column, value);
            return;

        case Kind::DateTime:
        case Kind::Timestamp:
            if (!parseDateText(pos, end, value) || !skipChar(pos, end, ' ') || !parseTimeText(pos, end, value) || pos != end)
                throwCannotParse(definition, text);
            checkDateTime(value);

            if (definition.type.kind == Kind::DateTime)
            {
                checkKeyValueIsExact(value.year, value.month, value.day);
                insertDateTime(column, value, definition.type.scale);
            }
            else
            {
                /// The "zero" value of `TIMESTAMP` is the zero number of seconds: this is how MySQL itself keeps it
                /// (the binary log has it as `0`, and `UNIX_TIMESTAMP` returns `0` for it). It is not ambiguous,
                /// because the range of `TIMESTAMP` begins at `1970-01-01 00:00:01` UTC: no other value of MySQL
                /// is the second `0`. ClickHouse shows it as `1970-01-01 00:00:00`, its own zero value of `DateTime`.
                const Int64 seconds = value.year == 0
                    ? 0
                    : getDayNumber(value) * seconds_in_day + value.hour * 3600 + value.minute * 60 + value.second;
                insertTimestamp(column, seconds, value.microsecond, definition.type.scale);
            }
            return;

        case Kind::Time:
            value.negative = skipChar(pos, end, '-');
            if (!parseTimeText(pos, end, value) || pos != end)
                throwCannotParse(definition, text);
            checkTime(value);
            insertTime(column, value, definition.type.scale);
            return;

        default:
            break;
    }

    throwCannotParse(definition, text);
}

void ValueConverter::insertFromText(IColumn & column, std::string_view text, bool strings_are_bytes_of_column)
{
    IColumn * nested = &column;
    if (column_is_nullable)
    {
        auto & nullable = assert_cast<ColumnNullable &>(column);
        nullable.getNullMapData().push_back(static_cast<UInt8>(0));
        nested = &nullable.getNestedColumn();
    }

    switch (definition.type.kind)
    {
        case Kind::TinyInt:
        case Kind::SmallInt:
        case Kind::MediumInt:
        case Kind::Int:
        case Kind::BigInt:
        case Kind::Float:
        case Kind::Double:
            if (definition.type.precision)
            {
                ReadBufferFromMemory in(text.data(), text.size());
                Float64 value = 0;
                readFloatTextPrecise(value, in);
                value = roundFloat(value);
                if (definition.type.kind == Kind::Float)
                    assert_cast<ColumnFloat32 &>(*nested).insertValue(static_cast<Float32>(value));
                else
                    assert_cast<ColumnFloat64 &>(*nested).insertValue(value);
                return;
            }
            [[fallthrough]];
        case Kind::Decimal:
        case Kind::Year:
        {
            ReadBufferFromMemory in(text.data(), text.size());
            nested_serialization->deserializeWholeText(*nested, in, getFormatSettings());
            return;
        }

        case Kind::Date:
        case Kind::DateTime:
        case Kind::Timestamp:
        case Kind::Time:
            insertTemporalFromText(*nested, text);
            return;

        case Kind::Bit:
            insertBit(*nested, text);
            return;

        case Kind::Vector:
            insertVector(*nested, text, definition.type.length);
            return;

        case Kind::Binary:
            if (definition.type.length && text.size() > definition.type.length)
                throwCannotParse(definition, text);
            nested->insertData(text.data(), text.size());
            return;

        case Kind::Char:
        case Kind::VarChar:
        case Kind::Text:
            /// The bytes of the value in the character set of the column: converted here, as the ones of the binary log.
            insertString(*nested, text, strings_are_bytes_of_column);
            return;

        case Kind::VarBinary:
        case Kind::Blob:
        case Kind::Enum:
        case Kind::Set:
        case Kind::JSON:
        case Kind::Geometry:
            /// The server has converted the text to the character set of the connection already.
            nested->insertData(text.data(), text.size());
            return;

        case Kind::UUID:
        case Kind::Inet4:
        case Kind::Inet6:
            break;
    }

    throwCannotParse(definition, text);
}

void ValueConverter::checkBinlogType(ColumnType binlog_type, UInt16 metadata) const
{
    const auto & data_type = definition.type;
    bool matches = false;

    switch (data_type.kind)
    {
        case Kind::TinyInt:
            matches = binlog_type == ColumnType::Tiny;
            break;
        case Kind::SmallInt:
            matches = binlog_type == ColumnType::Short;
            break;
        case Kind::MediumInt:
            matches = binlog_type == ColumnType::Int24;
            break;
        case Kind::Int:
            matches = binlog_type == ColumnType::Long;
            break;
        case Kind::BigInt:
            matches = binlog_type == ColumnType::LongLong;
            break;
        case Kind::Float:
            matches = binlog_type == ColumnType::Float;
            break;
        case Kind::Double:
            matches = binlog_type == ColumnType::Double;
            break;
        case Kind::Decimal:
            matches = binlog_type == ColumnType::NewDecimal && (metadata >> 8) == data_type.precision && (metadata & 0xFF) == data_type.scale;
            break;
        case Kind::Date:
            matches = binlog_type == ColumnType::Date;
            break;
        case Kind::DateTime:
            matches = (binlog_type == ColumnType::DateTime2 && metadata == data_type.scale)
                || (binlog_type == ColumnType::DateTime && data_type.scale == 0);
            break;
        case Kind::Timestamp:
            matches = (binlog_type == ColumnType::Timestamp2 && metadata == data_type.scale)
                || (binlog_type == ColumnType::Timestamp && data_type.scale == 0);
            break;
        case Kind::Time:
            matches = (binlog_type == ColumnType::Time2 && metadata == data_type.scale)
                || (binlog_type == ColumnType::Time && data_type.scale == 0);
            break;
        case Kind::Year:
            matches = binlog_type == ColumnType::Year;
            break;
        case Kind::Char:
        case Kind::Binary:
            matches = binlog_type == ColumnType::String && getRealStringType(metadata) == ColumnType::String;
            break;
        case Kind::VarChar:
        case Kind::VarBinary:
            matches = binlog_type == ColumnType::VarChar || binlog_type == ColumnType::VarString;
            break;
        case Kind::Text:
        case Kind::Blob:
            matches = binlog_type == ColumnType::Blob && metadata >= 1 && metadata <= 4;
            break;
        case Kind::Bit:
            matches = binlog_type == ColumnType::Bit;
            break;
        case Kind::Enum:
            /// The low byte of the parameters is the number of the bytes of a value, whichever way the type is written.
            matches = ((binlog_type == ColumnType::String && getRealStringType(metadata) == ColumnType::Enum) || binlog_type == ColumnType::Enum)
                && (metadata & 0xFF) >= 1 && (metadata & 0xFF) <= 2;
            break;
        case Kind::Set:
            matches = ((binlog_type == ColumnType::String && getRealStringType(metadata) == ColumnType::Set) || binlog_type == ColumnType::Set)
                && (metadata & 0xFF) >= 1 && (metadata & 0xFF) <= 8;
            break;
        case Kind::JSON:
            /// In MariaDB it is a text.
            matches = (binlog_type == ColumnType::JSON || binlog_type == ColumnType::Blob) && metadata >= 1 && metadata <= 4;
            break;
        case Kind::Geometry:
            matches = binlog_type == ColumnType::Geometry && metadata >= 1 && metadata <= 4;
            break;
        case Kind::Vector:
            matches = (binlog_type == ColumnType::Vector && metadata >= 1 && metadata <= 4)
                || binlog_type == ColumnType::VarChar || binlog_type == ColumnType::VarString;
            break;
        case Kind::UUID:
        case Kind::Inet4:
        case Kind::Inet6:
            break;
    }

    if (!matches)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The column {} has the type {} in the tracked structure of the table, but in the binary log it is written "
            "as a column of the type {} with the parameters {}",
            definition.name, data_type.toString(), static_cast<UInt32>(binlog_type), metadata);
}

void ValueConverter::insertFromBinary(IColumn & column, PayloadReader & in, ColumnType binlog_type, UInt16 metadata)
{
    IColumn * nested = &column;
    if (column_is_nullable)
    {
        auto & nullable = assert_cast<ColumnNullable &>(column);
        nullable.getNullMapData().push_back(static_cast<UInt8>(0));
        nested = &nullable.getNestedColumn();
    }

    const auto & data_type = definition.type;

    /// The length of a value is written in this number of bytes.
    auto read_length = [&](size_t bytes) { return in.readUInt(bytes); };

    switch (data_type.kind)
    {
        case Kind::TinyInt:
        {
            const UInt8 value = in.readUInt8();
            if (data_type.is_unsigned)
                assert_cast<ColumnUInt8 &>(*nested).insertValue(value);
            else
                assert_cast<ColumnInt8 &>(*nested).insertValue(static_cast<Int8>(value));
            return;
        }
        case Kind::SmallInt:
        {
            const UInt16 value = in.readUInt16();
            if (data_type.is_unsigned)
                assert_cast<ColumnUInt16 &>(*nested).insertValue(value);
            else
                assert_cast<ColumnInt16 &>(*nested).insertValue(static_cast<Int16>(value));
            return;
        }
        case Kind::MediumInt:
        {
            UInt32 value = static_cast<UInt32>(in.readUInt(3));
            if (data_type.is_unsigned)
            {
                assert_cast<ColumnUInt32 &>(*nested).insertValue(value);
            }
            else
            {
                /// Extend the sign from 24 bits.
                if (value & 0x800000)
                    value |= 0xFF000000;
                assert_cast<ColumnInt32 &>(*nested).insertValue(static_cast<Int32>(value));
            }
            return;
        }
        case Kind::Int:
        {
            const UInt32 value = in.readUInt32();
            if (data_type.is_unsigned)
                assert_cast<ColumnUInt32 &>(*nested).insertValue(value);
            else
                assert_cast<ColumnInt32 &>(*nested).insertValue(static_cast<Int32>(value));
            return;
        }
        case Kind::BigInt:
        {
            const UInt64 value = in.readUInt64();
            if (data_type.is_unsigned)
                assert_cast<ColumnUInt64 &>(*nested).insertValue(value);
            else
                assert_cast<ColumnInt64 &>(*nested).insertValue(static_cast<Int64>(value));
            return;
        }
        case Kind::Float:
        {
            const UInt32 bits = in.readUInt32();
            Float32 value = 0;
            memcpy(&value, &bits, sizeof(value));
            assert_cast<ColumnFloat32 &>(*nested).insertValue(static_cast<Float32>(roundFloat(static_cast<Float64>(value))));
            return;
        }
        case Kind::Double:
        {
            const UInt64 bits = in.readUInt64();
            Float64 value = 0;
            memcpy(&value, &bits, sizeof(value));
            assert_cast<ColumnFloat64 &>(*nested).insertValue(roundFloat(value));
            return;
        }
        case Kind::Decimal:
        {
            const UInt32 precision = data_type.precision;
            const UInt32 scale = data_type.scale;
            std::string_view bytes = in.readBytes(getBinaryDecimalSize(precision, scale));
            if (precision <= 9)
                insertDecimal<Decimal32>(*nested, bytes, precision, scale);
            else if (precision <= 18)
                insertDecimal<Decimal64>(*nested, bytes, precision, scale);
            else if (precision <= 38)
                insertDecimal<Decimal128>(*nested, bytes, precision, scale);
            else
                insertDecimal<Decimal256>(*nested, bytes, precision, scale);
            return;
        }
        case Kind::Date:
        {
            const UInt32 value = static_cast<UInt32>(in.readUInt(3));
            Temporal date;
            date.day = value & 31;
            date.month = (value >> 5) & 15;
            date.year = value >> 9;
            checkDateTime(date);
            checkKeyValueIsExact(date.year, date.month, date.day);
            insertDate(*nested, date);
            return;
        }
        case Kind::DateTime:
        {
            Temporal value;
            if (binlog_type == ColumnType::DateTime2)
            {
                value = readDateTime2(in, data_type.scale);
            }
            else
            {
                /// The old format: the decimal number YYYYMMDDhhmmss.
                UInt64 number = in.readUInt64();
                value.second = number % 100;
                number /= 100;
                value.minute = number % 100;
                number /= 100;
                value.hour = number % 100;
                number /= 100;
                value.day = number % 100;
                number /= 100;
                value.month = number % 100;
                number /= 100;
                value.year = static_cast<UInt32>(number);
            }
            checkDateTime(value);
            checkKeyValueIsExact(value.year, value.month, value.day);
            insertDateTime(*nested, value, data_type.scale);
            return;
        }
        case Kind::Timestamp:
        {
            /// The "zero" value is written as the second `0`, the same as a query reads it (`insertTemporalFromText`).
            if (binlog_type == ColumnType::Timestamp2)
            {
                const Int64 seconds = static_cast<Int64>(in.readUIntBigEndian(4));
                const UInt32 microsecond = readFractionAsMicroseconds(in, data_type.scale);
                insertTimestamp(*nested, seconds, microsecond, data_type.scale);
            }
            else
            {
                insertTimestamp(*nested, in.readUInt32(), 0, 0);
            }
            return;
        }
        case Kind::Time:
        {
            Temporal value;
            if (binlog_type == ColumnType::Time2)
            {
                value = readTime2(in, data_type.scale);
            }
            else
            {
                /// The old format: the signed decimal number hhmmss in three bytes.
                UInt32 number = static_cast<UInt32>(in.readUInt(3));
                if (number & 0x800000)
                {
                    value.negative = true;
                    number = (~number + 1) & 0xFFFFFF;
                }
                value.second = number % 100;
                value.minute = (number / 100) % 100;
                value.hour = number / 10000;
            }
            checkTime(value);
            insertTime(*nested, value, data_type.scale);
            return;
        }
        case Kind::Year:
        {
            const UInt8 value = in.readUInt8();
            insertYear(*nested, value ? 1900 + value : 0);
            return;
        }
        case Kind::Char:
        {
            const size_t length = read_length(getMaxLengthOfStringType(metadata) > 255 ? 2 : 1);
            insertString(*nested, in.readBytes(length), true);
            return;
        }
        case Kind::Binary:
        {
            /// The trailing zero bytes are not written to the binary log: the column of `FixedString` gets them back.
            const size_t length = read_length(getMaxLengthOfStringType(metadata) > 255 ? 2 : 1);
            std::string_view value = in.readBytes(length);
            if (data_type.length && value.size() > data_type.length)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "A value of {} bytes in the column {} of the type {}", value.size(), definition.name, data_type.toString());
            nested->insertData(value.data(), value.size());
            return;
        }
        case Kind::VarChar:
        case Kind::VarBinary:
        {
            const size_t length = read_length(metadata > 255 ? 2 : 1);
            insertString(*nested, in.readBytes(length), data_type.kind == Kind::VarChar);
            return;
        }
        case Kind::Text:
        case Kind::Blob:
        case Kind::Geometry:
        {
            const size_t length = read_length(metadata);
            insertString(*nested, in.readBytes(length), data_type.kind == Kind::Text);
            return;
        }
        case Kind::JSON:
        {
            const size_t length = read_length(metadata);
            std::string_view value = in.readBytes(length);
            if (binlog_type == ColumnType::JSON)
            {
                buffer.clear();
                {
                    WriteBufferFromString out(buffer);
                    convertBinaryJSONToText(value, out, json_whole_doubles_with_fraction);
                }
                nested->insertData(buffer.data(), buffer.size());
            }
            else
            {
                nested->insertData(value.data(), value.size());
            }
            return;
        }
        case Kind::Vector:
        {
            const size_t length = read_length(binlog_type == ColumnType::Vector ? metadata : (metadata > 255 ? 2 : 1));
            insertVector(*nested, in.readBytes(length), data_type.length);
            return;
        }
        case Kind::Bit:
        {
            /// The number of the bits which do not make a whole byte and the number of the whole bytes.
            const size_t bytes = (metadata >> 8) + ((metadata & 0xFF) ? 1 : 0);
            insertBit(*nested, in.readBytes(bytes));
            return;
        }
        case Kind::Enum:
        {
            const UInt64 index = in.readUInt(metadata & 0xFF);
            /// The zero index is the empty string which MySQL writes instead of a value which is not in the list.
            if (index == 0)
            {
                nested->insertData("", 0);
            }
            else if (index <= data_type.values.size())
            {
                const String & value = data_type.values[index - 1];
                nested->insertData(value.data(), value.size());
            }
            else
            {
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "The value number {} of the column {}, while its type {} has {} values",
                    index, definition.name, data_type.toString(), data_type.values.size());
            }
            return;
        }
        case Kind::Set:
        {
            const UInt64 mask = in.readUInt(metadata & 0xFF);
            if (data_type.values.size() < 64 && (mask >> data_type.values.size()) != 0)
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "The value {} of the column {} has more bits than the number of the values of its type {}",
                    mask, definition.name, data_type.toString());

            buffer.clear();
            for (size_t i = 0; i < data_type.values.size(); ++i)
            {
                if (!(mask & (1ULL << i)))
                    continue;
                if (!buffer.empty())
                    buffer += ',';
                buffer += data_type.values[i];
            }
            nested->insertData(buffer.data(), buffer.size());
            return;
        }
        case Kind::UUID:
        case Kind::Inet4:
        case Kind::Inet6:
            break;
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The type {} is not supported for the replication", data_type.toString());
}

RowDecoder::RowDecoder(
    const TableSchema & schema, const TableMapEvent & table_map_, const CollationCharsets & collations,
    bool json_whole_doubles_with_fraction)
    : column_types(table_map_.column_types)
    , column_metadata(table_map_.column_metadata)
    , column_nullable(table_map_.column_nullable)
{
    const auto & table_map = table_map_;

    if (table_map.column_types.size() != schema.columns.size())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The table has {} columns in the binary log and {} columns in its tracked structure",
            table_map.column_types.size(), schema.columns.size());

    if (table_map.column_names)
    {
        for (size_t i = 0; i < schema.columns.size(); ++i)
            if (!equalsCaseInsensitive((*table_map.column_names)[i], schema.columns[i].name))
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "The column number {} of the table is named {} in the binary log and {} in the tracked structure",
                    i + 1, (*table_map.column_names)[i], schema.columns[i].name);
    }

    converters.reserve(schema.columns.size());

    /// The optional metadata is written for the columns of some types only, in the order of the columns.
    size_t numeric_index = 0;
    size_t character_index = 0;

    for (size_t i = 0; i < schema.columns.size(); ++i)
    {
        const auto & column = schema.columns[i];
        const ColumnType binlog_type = table_map.column_types[i];
        const UInt16 metadata = table_map.column_metadata[i];

        auto & converter = converters.emplace_back(column);
        converter.checkBinlogType(binlog_type, metadata);
        converter.setJSONWholeDoublesWithFraction(json_whole_doubles_with_fraction);
        converter.setKeyColumn(schema.isKeyColumn(column.name));

        if (table_map.column_nullable[i] && !column.nullable && column.type.kind != Kind::Vector)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "The column {} is nullable in the binary log and is not nullable in the tracked structure of the table", column.name);

        ColumnType real_type = binlog_type;
        if (binlog_type == ColumnType::String)
            real_type = getRealStringType(metadata);

        switch (real_type)
        {
            case ColumnType::Tiny:
            case ColumnType::Short:
            case ColumnType::Int24:
            case ColumnType::Long:
            case ColumnType::LongLong:
            case ColumnType::NewDecimal:
            case ColumnType::Float:
            case ColumnType::Double:
            {
                /// The signedness matters only for the integers: the others are decoded in the same way.
                if (table_map.signedness && numeric_index < table_map.signedness->size()
                    && real_type != ColumnType::NewDecimal && real_type != ColumnType::Float
                    && real_type != ColumnType::Double && (*table_map.signedness)[numeric_index] != column.type.is_unsigned)
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                        "The column {} is {} in the binary log and {} in the tracked structure of the table", column.name,
                        (*table_map.signedness)[numeric_index] ? "unsigned" : "signed", column.type.is_unsigned ? "unsigned" : "signed");
                ++numeric_index;
                break;
            }
            case ColumnType::Year:
                /// It has a flag among the flags of the numeric columns, which tells nothing.
                ++numeric_index;
                break;
            case ColumnType::Enum:
            case ColumnType::Set:
                /// The values of the tracked structure are in UTF-8 already.
                break;
            case ColumnType::String:
            case ColumnType::VarString:
            case ColumnType::VarChar:
            case ColumnType::Blob:
            {
                if (table_map.column_collations && character_index < table_map.column_collations->size())
                {
                    /// The binary log knows the character set of the column for sure.
                    auto it = collations.find((*table_map.column_collations)[character_index]);
                    if (it != collations.end() && it->second != "binary")
                        converter.setBinlogCharset(it->second);
                }
                ++character_index;
                break;
            }
            case ColumnType::Geometry:
                /// Its collation, if there is one, tells nothing.
                if (table_map.geometry_has_collation)
                    ++character_index;
                break;
            default:
                break;
        }
    }
}

namespace
{

/// The number of bytes which a value takes in an image of a row.
size_t getBinaryValueSize(PayloadReader in, ColumnType type, UInt16 metadata)
{
    auto with_length = [&](size_t length_bytes) { return length_bytes + in.readUInt(length_bytes); };
    auto fraction_bytes = [&] { return (static_cast<size_t>(metadata) + 1) / 2; };

    switch (type)
    {
        case ColumnType::Tiny:
        case ColumnType::Year:
            return 1;
        case ColumnType::Short:
            return 2;
        case ColumnType::Int24:
        case ColumnType::Date:
        case ColumnType::Time:
            return 3;
        case ColumnType::Long:
        case ColumnType::Float:
        case ColumnType::Timestamp:
            return 4;
        case ColumnType::LongLong:
        case ColumnType::Double:
        case ColumnType::DateTime:
            return 8;
        case ColumnType::Timestamp2:
            return 4 + fraction_bytes();
        case ColumnType::DateTime2:
            return 5 + fraction_bytes();
        case ColumnType::Time2:
            return 3 + fraction_bytes();
        case ColumnType::NewDecimal:
            return getBinaryDecimalSize(metadata >> 8, metadata & 0xFF);
        case ColumnType::VarChar:
        case ColumnType::VarString:
            return with_length(metadata > 255 ? 2 : 1);
        case ColumnType::String:
            if (getRealStringType(metadata) != ColumnType::String)
                return metadata & 0xFF;
            return with_length(getMaxLengthOfStringType(metadata) > 255 ? 2 : 1);
        case ColumnType::Enum:
        case ColumnType::Set:
            return metadata & 0xFF;
        case ColumnType::Blob:
        case ColumnType::JSON:
        case ColumnType::Geometry:
        case ColumnType::Vector:
            if (metadata < 1 || metadata > 4)
                break;
            return with_length(metadata);
        case ColumnType::Bit:
            return (metadata >> 8) + ((metadata & 0xFF) ? 1 : 0);
        default:
            break;
    }

    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
        "Unknown type {} of a column with the parameters {} in an image of a row", static_cast<UInt32>(type), metadata);
}

}

void RowDecoder::skipRow(
    PayloadReader & in, const VectorWithMemoryTracking<bool> & columns_present, const VectorWithMemoryTracking<size_t> & positions, String & identity) const
{
    const size_t size = converters.size();
    if (columns_present.size() != size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "An event with rows has {} columns, while the table has {} columns", columns_present.size(), size);

    size_t present = 0;
    for (size_t i = 0; i < size; ++i)
        present += columns_present[i];

    std::string_view nulls = in.readBytes((present + 7) / 8);
    size_t next_position = 0;
    size_t index = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (!columns_present[i])
            continue;

        const bool is_null = (static_cast<UInt8>(nulls[index / 8]) >> (index % 8)) & 1;
        ++index;

        std::string_view value;
        if (!is_null)
            value = in.readBytes(getBinaryValueSize(in, column_types[i], column_metadata[i]));

        while (next_position < positions.size() && positions[next_position] < i)
            ++next_position;
        if (next_position < positions.size() && positions[next_position] == i)
        {
            identity += is_null ? '\1' : '\0';
            identity += value;
        }
    }
}

bool RowDecoder::matches(const TableMapEvent & other) const
{
    return column_types == other.column_types && column_metadata == other.column_metadata && column_nullable == other.column_nullable;
}

void RowDecoder::decodeRow(
    PayloadReader & in, const VectorWithMemoryTracking<bool> & columns_present, MutableColumns & columns,
    const VectorWithMemoryTracking<size_t> * identity_columns_of_deleted_row)
{
    const size_t size = converters.size();
    if (columns_present.size() != size || columns.size() < size)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "An event with rows has {} columns, while the table has {} columns", columns_present.size(), size);

    size_t present = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (columns_present[i])
        {
            ++present;
            continue;
        }

        const bool is_needed = !identity_columns_of_deleted_row
            || std::binary_search(identity_columns_of_deleted_row->begin(), identity_columns_of_deleted_row->end(), i);
        if (is_needed)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "An event with rows does not have the column {}. The rows must be written to the binary log "
                "with all their columns (`binlog_row_image = FULL`). If it is a generated column: the newer versions of MariaDB "
                "do not write the values of the generated columns of the updated rows to the binary log whatever the settings are, "
                "and a table with such columns cannot be replicated from them when its rows are updated",
                converters[i].getDefinition().name);
    }

    /// The bitmap of the nulls of the columns which are in the image, then the values which are not null.
    std::string_view nulls = in.readBytes((present + 7) / 8);
    size_t index = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (!columns_present[i])
        {
            columns[i]->insertDefault();
            continue;
        }

        const bool is_null = (static_cast<UInt8>(nulls[index / 8]) >> (index % 8)) & 1;
        ++index;
        if (is_null)
            converters[i].insertNull(*columns[i]);
        else
            converters[i].insertFromBinary(*columns[i], in, column_types[i], column_metadata[i]);
    }
}

}

}
