#include <Storages/ObjectStorage/DataLakes/DeltaLake/PartitionValues.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Common/Exception.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/readFloatText.h>
#include <Interpreters/ActionsDAG.h>

#include <boost/algorithm/string/predicate.hpp>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace DeltaLake
{

namespace
{

constexpr Int64 MICROSECONDS_IN_SECOND = 1'000'000;
constexpr Int64 SECONDS_IN_DAY = 86400;
/// The timestamps of these years fit into 64 bits of microseconds.
constexpr Int64 MAX_YEAR = 290'000;

/// The number of days since 1970-01-01 of a date of the proleptic Gregorian calendar.
Int64 daysFromCivil(Int64 year, Int64 month, Int64 day)
{
    year -= month <= 2;
    const Int64 era = (year >= 0 ? year : year - 399) / 400;
    const Int64 year_of_era = year - era * 400;
    const Int64 day_of_year = (153 * (month > 2 ? month - 3 : month + 9) + 2) / 5 + day - 1;
    const Int64 day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    return era * 146097 + day_of_era - 719468;
}

Int64 daysInMonth(Int64 year, Int64 month)
{
    static constexpr Int64 days[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool is_leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    return month == 2 && is_leap ? 29 : days[month - 1];
}

struct Cursor
{
    std::string_view str;
    size_t pos = 0;

    [[nodiscard]] bool eof() const { return pos == str.size(); }

    bool consume(char c)
    {
        if (eof() || str[pos] != c)
            return false;
        ++pos;
        return true;
    }

    /// Reads from `min_digits` to `max_digits` decimal digits.
    bool readNumber(size_t min_digits, size_t max_digits, Int64 & value)
    {
        value = 0;
        size_t digits = 0;
        while (!eof() && digits < max_digits && str[pos] >= '0' && str[pos] <= '9')
        {
            value = value * 10 + (str[pos] - '0');
            ++pos;
            ++digits;
        }
        return digits >= min_digits;
    }
};

bool parseDate(Cursor & cursor, Int64 & days)
{
    const bool is_negative = cursor.consume('-');
    if (!is_negative)
        cursor.consume('+');

    Int64 year = 0;
    Int64 month = 0;
    Int64 day = 0;
    if (!cursor.readNumber(1, 6, year) || !cursor.consume('-') || !cursor.readNumber(1, 2, month) || !cursor.consume('-')
        || !cursor.readNumber(1, 2, day))
        return false;

    if (is_negative)
        year = -year;
    if (year > MAX_YEAR || year < -MAX_YEAR || month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month))
        return false;

    days = daysFromCivil(year, month, day);
    return true;
}

[[noreturn]] void throwCannotParse(std::string_view value, const DB::DataTypePtr & type)
{
    throw DB::Exception(
        DB::ErrorCodes::INCORRECT_DATA, "Cannot parse the partition value '{}' of a Delta Lake data file as {}", value, type->getName());
}

}

std::optional<Int64> tryParseDate(std::string_view str)
{
    Cursor cursor{str};
    Int64 days = 0;
    if (!parseDate(cursor, days) || !cursor.eof())
        return {};
    return days;
}

std::optional<Int64> tryParseTimestamp(std::string_view str)
{
    Cursor cursor{str};
    Int64 days = 0;
    if (!parseDate(cursor, days))
        return {};

    Int64 seconds = 0;
    Int64 microseconds = 0;
    if (!cursor.eof())
    {
        if (!cursor.consume(' ') && !cursor.consume('T'))
            return {};

        Int64 hour = 0;
        Int64 minute = 0;
        Int64 second = 0;
        if (!cursor.readNumber(1, 2, hour) || !cursor.consume(':') || !cursor.readNumber(1, 2, minute) || !cursor.consume(':')
            || !cursor.readNumber(1, 2, second) || hour > 23 || minute > 59 || second > 59)
            return {};
        seconds = hour * 3600 + minute * 60 + second;

        if (cursor.consume('.'))
        {
            size_t digits = 0;
            while (!cursor.eof() && cursor.str[cursor.pos] >= '0' && cursor.str[cursor.pos] <= '9')
            {
                if (digits < 6)
                    microseconds = microseconds * 10 + (cursor.str[cursor.pos] - '0');
                ++digits;
                ++cursor.pos;
            }
            if (digits == 0)
                return {};
            for (; digits < 6; ++digits)
                microseconds *= 10;
        }

        if (!cursor.consume('Z') && !cursor.eof())
        {
            const bool is_negative = cursor.consume('-');
            if (!is_negative && !cursor.consume('+'))
                return {};

            Int64 offset_hours = 0;
            Int64 offset_minutes = 0;
            if (!cursor.readNumber(2, 2, offset_hours))
                return {};
            if (!cursor.eof() && (!cursor.consume(':') || !cursor.readNumber(2, 2, offset_minutes)))
                return {};
            if (offset_hours > 18 || offset_minutes > 59)
                return {};

            const Int64 offset = offset_hours * 3600 + offset_minutes * 60;
            seconds -= is_negative ? -offset : offset;
        }

        if (!cursor.eof())
            return {};
    }

    return (days * SECONDS_IN_DAY + seconds) * MICROSECONDS_IN_SECOND + microseconds;
}

DB::Field parsePartitionValue(std::string_view value, const DB::DataTypePtr & type)
{
    const DB::WhichDataType which(type);

    if (which.isString())
        return DB::Field(String(value));

    if (DB::isBool(type))
    {
        if (boost::iequals(value, "true"))
            return DB::Field(static_cast<UInt64>(1));
        if (boost::iequals(value, "false"))
            return DB::Field(static_cast<UInt64>(0));
        throwCannotParse(value, type);
    }

    if (which.isInt8() || which.isInt16() || which.isInt32() || which.isInt64())
    {
        Int64 result = 0;
        if (!DB::tryParse(result, value))
            throwCannotParse(value, type);

        const Int64 max = which.isInt8() ? std::numeric_limits<Int8>::max()
            : which.isInt16() ? std::numeric_limits<Int16>::max()
            : which.isInt32() ? std::numeric_limits<Int32>::max()
            : std::numeric_limits<Int64>::max();
        if (result > max || result < -max - 1)
            throwCannotParse(value, type);
        return DB::Field(result);
    }

    if (which.isFloat32() || which.isFloat64())
    {
        Float64 result = 0;
        DB::ReadBufferFromMemory buf(value.data(), value.size());
        if (!DB::tryReadFloatTextPrecise(result, buf) || !buf.eof())
            throwCannotParse(value, type);
        if (which.isFloat32())
            result = static_cast<Float64>(static_cast<Float32>(result));
        return DB::Field(result);
    }

    if (which.isDecimal())
    {
        auto column = type->createColumn();
        DB::ReadBufferFromMemory buf(value.data(), value.size());
        try
        {
            type->getDefaultSerialization()->deserializeWholeText(*column, buf, DB::FormatSettings{});
        }
        catch (const DB::Exception &)
        {
            throwCannotParse(value, type);
        }
        return (*column)[0];
    }

    if (which.isDate32())
    {
        const auto days = tryParseDate(value);
        if (!days)
            throwCannotParse(value, type);
        return DB::Field(*days);
    }

    if (which.isDateTime64())
    {
        const auto microseconds = tryParseTimestamp(value);
        if (!microseconds)
            throwCannotParse(value, type);
        return DB::Field(DB::DecimalField<DB::DateTime64>(DB::DateTime64(*microseconds), 6));
    }

    throw DB::Exception(
        DB::ErrorCodes::NOT_IMPLEMENTED, "Partition columns of the type {} of Delta Lake tables are not supported", type->getName());
}

std::shared_ptr<DB::ActionsDAG> makeFileTransform(const DB::NamesAndTypesList & schema, const ConstantColumns & constants)
{
    DB::ColumnsWithTypeAndName columns;
    columns.reserve(schema.size());

    for (const auto & [name, type] : schema)
    {
        const auto it = constants.find(name);
        if (it == constants.end())
        {
            columns.emplace_back(nullptr, type, name);
            continue;
        }

        const auto type_without_nullable = DB::removeNullable(type);
        if (it->second.isNull())
        {
            auto nullable_type = DB::makeNullable(type_without_nullable);
            columns.emplace_back(nullable_type->createColumnConst(0, DB::Field()), nullable_type, name);
        }
        else if (type->isNullable())
        {
            columns.emplace_back(DB::makeNullable(type_without_nullable->createColumnConst(0, it->second)), type, name);
        }
        else
        {
            columns.emplace_back(type->createColumnConst(0, it->second), type, name);
        }
    }

    return std::make_shared<DB::ActionsDAG>(columns);
}

}
