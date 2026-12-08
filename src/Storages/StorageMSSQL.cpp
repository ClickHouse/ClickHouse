#include <Storages/StorageMSSQL.h>

#include <Columns/ColumnNullable.h>
#include <Common/DateLUT.h>
#include <Common/isValidUTF8.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/parseAddress.h>
#include <Common/quoteString.h>
#include <Common/timespanFromSeconds.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/TimezoneMixin.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Sources/MSSQLSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MSSQL/MSSQLSettings.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageFactory.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/transformQueryForExternalDatabase.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_mssql;
    extern const SettingsBool external_table_functions_use_nulls;
    extern const SettingsBool transform_null_in;
}

namespace MSSQLSetting
{
    extern const MSSQLSettingsUInt64 connection_pool_size;
    extern const MSSQLSettingsUInt64 connection_wait_timeout;
    extern const MSSQLSettingsUInt64 connect_timeout;
    extern const MSSQLSettingsUInt64 read_write_timeout;
    extern const MSSQLSettingsString encrypt;
    extern const MSSQLSettingsBool trust_server_certificate;
    extern const MSSQLSettingsBool keep_identity;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// Identifiers are quoted with double quotes, with a double quote inside doubled.
/// SQL Server reads them this way in a session with `QUOTED_IDENTIFIER` on, which the client asks for at login.
String quoteIdentifier(const String & name)
{
    return doubleQuoteStringPostgreSQL(name);
}

String quoteTableName(const String & schema, const String & table)
{
    if (schema.empty())
        return quoteIdentifier(table);
    return quoteIdentifier(schema) + "." + quoteIdentifier(table);
}

/// The time zone of the local times of a column: the one of its type if it has one, otherwise the time zone of the session.
const DateLUTImpl & getTimeZone(const DataTypePtr & type)
{
    const auto nested = removeLowCardinalityAndNullable(type);
    if (const auto * with_time_zone = dynamic_cast<const TimezoneMixin *>(nested.get()); with_time_zone && with_time_zone->hasExplicitTimeZone())
        return with_time_zone->getTimeZone();
    return DateLUT::instance();
}

/// Whether a local time is the same moment of time in both time zones, such as in `UTC` and in `Etc/UTC`.
bool haveSameLocalTime(const DateLUTImpl & lhs, const DateLUTImpl & rhs)
{
    return &lhs == &rhs
        || (lhs.hasFixedOffset() && rhs.hasFixedOffset() && lhs.getOffsetAtStartOfEpoch() == rhs.getOffsetAtStartOfEpoch());
}


/// The parts of a constant of a date or of a date with time, as ClickHouse writes it: `YYYY-MM-DD[ hh:mm:ss[.fraction]]`.
struct DateTimeLiteral
{
    int year = 0;
    int month = 0;
    int day = 0;
    bool has_time = false;
    int hour = 0;
    int minute = 0;
    int second = 0;
    /// The digits after the decimal point, without trailing zeros.
    String fraction;

    bool parse(std::string_view text)
    {
        auto read_number = [&](size_t pos, size_t length, int & value)
        {
            value = 0;
            for (size_t i = pos; i < pos + length; ++i)
            {
                if (!isNumericASCII(text[i]))
                    return false;
                value = value * 10 + (text[i] - '0');
            }
            return true;
        };

        if (text.size() < 10 || !read_number(0, 4, year) || text[4] != '-' || !read_number(5, 2, month) || text[7] != '-' || !read_number(8, 2, day))
            return false;

        /// The calendar is the one of `DateLUT`, which knows the years from 0000 to 9999.
        if (year < 1 || month < 1 || month > 12 || day < 1
            || day > getCalendar().daysInMonth(static_cast<Int16>(year), static_cast<UInt8>(month)))
            return false;

        if (text.size() == 10)
            return true;

        if (text.size() < 19 || text[10] != ' ' || !read_number(11, 2, hour) || text[13] != ':' || !read_number(14, 2, minute)
            || text[16] != ':' || !read_number(17, 2, second))
            return false;

        if (hour > 23 || minute > 59 || second > 59)
            return false;

        has_time = true;
        if (text.size() == 19)
            return true;

        if (text[19] != '.' || text.size() == 20)
            return false;

        fraction = text.substr(20);
        if (!std::ranges::all_of(fraction, isNumericASCII))
            return false;

        while (!fraction.empty() && fraction.back() == '0')
            fraction.pop_back();

        return true;
    }

    /// The text of a point in time: the date and the time in UTC in the form of ISO 8601 with the `Z` suffix,
    /// as a constant of a date and time type is written (see `getASTForExternalDatabaseFromQueryTree`).
    bool parsePointInTime(std::string_view text)
    {
        static constexpr size_t date_size = 10;
        if (text.size() <= date_size + 1 || text[date_size] != 'T' || text.back() != 'Z')
            return false;

        String local_form(text.substr(0, text.size() - 1));
        local_form[date_size] = ' ';
        return parse(local_form) && has_time;
    }

    /// Replaces the date and time, which are in UTC, with the local time of the same point in time in a time zone.
    /// Returns false at the ends of the calendar, where the local time may be out of it.
    bool moveFromUTC(const DateLUTImpl & time_zone)
    {
        if (year <= 1 || year >= 9999)
            return false;

        const auto time = getCalendar().makeDateTime(
            static_cast<Int16>(year), static_cast<UInt8>(month), static_cast<UInt8>(day),
            static_cast<UInt8>(hour), static_cast<UInt8>(minute), static_cast<UInt8>(second));

        year = time_zone.toYear(time);
        month = time_zone.toMonth(time);
        day = time_zone.toDayOfMonth(time);
        hour = static_cast<int>(time_zone.toHour(time));
        minute = static_cast<int>(time_zone.toMinute(time));
        second = static_cast<int>(time_zone.toSecond(time));
        return true;
    }

    /// Moves the date by a number of days. Returns false if the year leaves the range from 1 to 9999.
    bool addDays(Int64 delta)
    {
        const auto & calendar = getCalendar();

        /// `DateLUT` does not go out of its range but stays at its end, so the range is checked here.
        const Int64 first_day = calendar.makeDayNum(1, 1, 1);
        const Int64 last_day = calendar.makeDayNum(9999, 12, 31);
        const Int64 moved = calendar.makeDayNum(static_cast<Int16>(year), static_cast<UInt8>(month), static_cast<UInt8>(day)) + delta;
        if (moved < first_day || moved > last_day)
            return false;

        const ExtendedDayNum day_num(static_cast<ExtendedDayNum::UnderlyingType>(moved));
        year = calendar.toYear(day_num);
        month = calendar.toMonth(day_num);
        day = calendar.toDayOfMonth(day_num);
        return true;
    }

    /// The dates of a constant have no time zone: they are the dates of the calendar.
    [[nodiscard]] static const DateLUTImpl & getCalendar() { return DateLUT::instance("UTC"); }

    /// The form that SQL Server reads the same way with any language and date format of the session.
    [[nodiscard]] String format() const
    {
        String res = fmt::format("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}", year, month, day, hour, minute, second);
        if (!fraction.empty())
            res += "." + fraction;
        return res;
    }
};

/// The offsets of a time zone from UTC differ by less than this.
constexpr Int64 TIME_ZONE_OFFSET_MARGIN_DAYS = 2;

/// Whether the offset of the time zone from UTC is the same for two days before and after a local time.
bool hasStableOffsetAround(const DateLUTImpl & time_zone, const DateTimeLiteral & value)
{
    const auto time = time_zone.makeDateTime(
        static_cast<Int16>(value.year), static_cast<UInt8>(value.month), static_cast<UInt8>(value.day),
        static_cast<UInt8>(value.hour), static_cast<UInt8>(value.minute), static_cast<UInt8>(value.second));

    static constexpr Int64 window = TIME_ZONE_OFFSET_MARGIN_DAYS * 86400;
    const auto offset = time_zone.timezoneOffset(time);
    return time_zone.timezoneOffset(time - window) == offset && time_zone.timezoneOffset(time + window) == offset;
}

/// A constant compared with a column of a type of date and time. `max_fraction_digits` is the scale of the SQL Server type.
/// `constants_are_points_in_time` tells that the constants of the date and time types were written as points in time
/// (see `getASTForExternalDatabaseFromQueryTree`).
template <typename IsExact>
std::optional<Field> convertDateTimeLiteralForPushDown(
    const String & function, bool negated, bool is_ordering, const DataTypePtr & type, const Field & literal,
    UInt32 scale, size_t max_fraction_digits, IsExact && is_exact, bool constants_are_points_in_time,
    bool & has_inexact_condition)
{
    if (!WhichDataType(type).isDateTime64() || assert_cast<const DataTypeDateTime64 &>(*type).getScale() != scale)
        return {};

    if (literal.getType() != Field::Types::String)
        return {};

    /// SQL Server compares the constant with the local times of the column, which ClickHouse reads in this time zone.
    const DateLUTImpl & time_zone = getTimeZone(type);
    const auto & text = literal.safeGet<String>();

    DateTimeLiteral value;
    if (DateTimeLiteral point_in_time; point_in_time.parsePointInTime(text))
    {
        /// A point in time is sent as its local time in the time zone of the column.
        if (!point_in_time.moveFromUTC(time_zone))
            return {};
        value = std::move(point_in_time);
    }
    else if (value.parse(text))
    {
        /// A string with a date and time is read by ClickHouse in the time zone of the column: it is a local time of
        /// the column as it is written. But if the constants of the date and time types were not written as points in
        /// time, such a constant is here as well, as the text of a local time of the session, which is the same point
        /// in time only if the two time zones agree.
        if (!constants_are_points_in_time && !haveSameLocalTime(time_zone, DateLUT::instance()))
            return {};
    }
    else
        return {};

    if (value.fraction.size() > max_fraction_digits || !is_exact(value))
        return {};

    if (hasStableOffsetAround(time_zone, value))
        return Field(value.format());

    /// Two points in time are in the order of their local times if these are more than two days apart.
    if (!is_ordering)
        return {};

    const bool is_upper_bound = (function == "less" || function == "lessOrEquals") != negated;
    if (!value.addDays(is_upper_bound ? TIME_ZONE_OFFSET_MARGIN_DAYS : -TIME_ZONE_OFFSET_MARGIN_DAYS) || !is_exact(value))
        return {};

    has_inexact_condition = true;
    return Field(value.format());
}

/** Decides whether a comparison of a column with a constant gives the same result in SQL Server and in ClickHouse,
  * so that it can be sent to SQL Server, and returns the constant in the form to send.
  *
  * The comparison is sent only if the column has the ClickHouse type that holds the values of the SQL Server type
  * as they are, and the constant is a value of the SQL Server type that needs no rounding. Otherwise SQL Server
  * rounds the constant to the type of the column (a `datetime` is counted in 1/300 of a second, a `smalldatetime`
  * in minutes, a `date` has no time), or compares values that ClickHouse has changed while reading them,
  * and the two comparisons may differ for some rows.
  *
  * Strings are compared by SQL Server with the collation of the column, which usually ignores the case and the
  * trailing spaces. So only an equality is sent for them, and only where matching more rows is harmless:
  * ClickHouse applies its own comparison to the rows that it receives. `has_inexact_condition` is set then.
  *
  * A local time of SQL Server is read as a point in time in the time zone of the column (see `getTimeZone`).
  * Where the offset of the time zone changes, some local times do not exist and some repeat, so the points in time
  * are not compared like the local times. Close to such a change an equality is not sent, and a bound of a range
  * is sent moved by two days to the side that matches more rows, with `has_inexact_condition` set.
  */
std::optional<Field> convertLiteralForPushDown(
    const String & function, bool negated, const DataTypePtr & column_type, const MSSQL::TypeInfo & remote_type,
    const Field & literal, bool date_time_constants_are_points_in_time, bool & has_inexact_condition)
{
    using namespace MSSQL;

    const DataTypePtr type = removeLowCardinalityAndNullable(column_type);
    const WhichDataType which(type);

    const bool is_integer_literal = literal.getType() == Field::Types::UInt64 || literal.getType() == Field::Types::Int64;
    const bool is_ordering = function == "less" || function == "greater" || function == "lessOrEquals" || function == "greaterOrEquals";

    auto as_is = [&] { return std::optional<Field>(literal); };

    /// A column that is not as wide as the SQL Server type holds values that were changed by the conversion.
    auto check_integer = [&](bool type_is_wide_enough)
    {
        return type_is_wide_enough && is_integer_literal ? as_is() : std::nullopt;
    };

    auto check_decimal = [&](UInt32 precision, UInt32 scale)
    {
        const bool type_matches = isDecimal(type) && getDecimalScale(*type) == scale && getDecimalPrecision(*type) >= precision;

        /// A decimal constant is written with all its digits, and SQL Server compares decimals exactly.
        const bool literal_is_exact = is_integer_literal || literal.getType() == Field::Types::Decimal32
            || literal.getType() == Field::Types::Decimal64 || literal.getType() == Field::Types::Decimal128;

        return type_matches && literal_is_exact ? as_is() : std::nullopt;
    };

    /// The types of date and time. `max_fraction_digits` is the scale of the SQL Server type.
    auto check_date_time = [&](UInt32 scale, size_t max_fraction_digits, auto && is_exact)
    {
        return convertDateTimeLiteralForPushDown(
            function, negated, is_ordering, type, literal, scale, max_fraction_digits, is_exact,
            date_time_constants_are_points_in_time, has_inexact_condition);
    };

    switch (remote_type.id)
    {
        case TypeId::INT1:
        case TypeId::INT2:
        case TypeId::INT4:
        case TypeId::INT8:
        case TypeId::INT_N:
            /// A `Bool` column holds 0 or 1 for any number of SQL Server that is not zero.
            if (isBool(type))
                return {};

            /// `tinyint` is from 0 to 255.
            if (remote_type.size == 1)
                return check_integer(which.isNativeUInt() || which.isInt16() || which.isInt32() || which.isInt64());
            if (remote_type.size == 2)
                return check_integer(which.isInt16() || which.isInt32() || which.isInt64());
            if (remote_type.size == 4)
                return check_integer(which.isInt32() || which.isInt64());
            return check_integer(which.isInt64());

        case TypeId::BIT:
        case TypeId::BIT_N:
        {
            /// SQL Server converts any non-zero number to 1 in a comparison with `bit`.
            if (!which.isUInt8())
                return {};
            if (literal.getType() == Field::Types::Bool)
                return Field(static_cast<UInt64>(literal.safeGet<bool>()));
            if (literal.getType() == Field::Types::UInt64 && literal.safeGet<UInt64>() <= 1)
                return as_is();
            return {};
        }

        case TypeId::DECIMAL_N:
        case TypeId::NUMERIC_N:
            return check_decimal(remote_type.precision, remote_type.scale);
        case TypeId::MONEY:
        case TypeId::MONEY4:
        case TypeId::MONEY_N:
            return check_decimal(remote_type.size == 4 ? 10 : 19, 4);

        case TypeId::DATE_N:
        {
            /// A constant with a time (e.g. the value of `now`) is compared by ClickHouse as a time, while SQL Server cuts it to a date.
            if (!which.isDate32())
                return {};

            DateTimeLiteral value;
            if (literal.getType() != Field::Types::String || !value.parse(literal.safeGet<String>()) || value.has_time)
                return {};
            return as_is();
        }

        case TypeId::DATETIME2_N:
            return check_date_time(remote_type.scale, remote_type.scale, [](const DateTimeLiteral &) { return true; });

        case TypeId::DATETIME:
        case TypeId::DATETIME4:
        case TypeId::DATETIME_N:
        {
            if (remote_type.size == 4)
            {
                /// `smalldatetime` is counted in minutes, from 1900-01-01 to 2079-06-06.
                return check_date_time(0, 0, [](const DateTimeLiteral & value)
                {
                    return value.second == 0 && value.year >= 1900 && value.year <= 2078;
                });
            }

            /// `datetime` is counted in 1/300 of a second from 1753-01-01, which gives the milliseconds that end with 0, 3 and 7.
            return check_date_time(3, 3, [](const DateTimeLiteral & value)
            {
                String milliseconds = value.fraction;
                milliseconds.resize(3, '0');
                return value.year >= 1753 && (milliseconds[2] == '0' || milliseconds[2] == '3' || milliseconds[2] == '7');
            });
        }

        case TypeId::GUID:
        {
            /// The order of `uniqueidentifier` differs from the order of `UUID`.
            if (!which.isUUID() || is_ordering || literal.getType() != Field::Types::String)
                return {};

            const auto & text = literal.safeGet<String>();
            if (text.size() != 36)
                return {};
            for (size_t i = 0; i < text.size(); ++i)
            {
                const bool is_separator = i == 8 || i == 13 || i == 18 || i == 23;
                if (is_separator ? text[i] != '-' : !isHexDigit(text[i]))
                    return {};
            }
            return as_is();
        }

        case TypeId::BIG_VARCHAR:
        case TypeId::BIG_CHAR:
        case TypeId::NVARCHAR:
        case TypeId::NCHAR:
        {
            if (!which.isString() || literal.getType() != Field::Types::String)
                return {};

            /// A collation makes more strings equal than ClickHouse does, never fewer:
            /// the equality may be sent where the rows that it matches in addition are filtered out by ClickHouse.
            if (negated || (function != "equals" && function != "in"))
                return {};

            /// What cannot be read from SQL Server as a character - a half of a surrogate pair of UTF-16, a byte that
            /// is not a character of its code page - is read as U+FFFD, so a string with it stands for other strings
            /// of SQL Server too. And a string that is not UTF-8 cannot be written into a query.
            const auto & text = literal.safeGet<String>();
            if (text.contains("\xEF\xBF\xBD") || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(text.data()), text.size()))
                return {};

            /// A constant of a date and time type is written as a point in time, which is not the text
            /// that ClickHouse compares with a string.
            if (DateTimeLiteral().parsePointInTime(text))
                return {};

            has_inexact_condition = true;
            return as_is();
        }

        default:
            return {};
    }
}

/** The columns of the remote table, asked from SQL Server when the first condition needs them.
  * Only the columns that the query reads are asked about, and a column of a condition that is not among them:
  * the user may have no permission for the other columns of the table.
  */
class RemoteColumns
{
public:
    RemoteColumns(MSSQL::ConnectionPoolPtr pool_, String table_name_, Names columns_to_read_)
        : pool(std::move(pool_)), table_name(std::move(table_name_)), columns_to_read(std::move(columns_to_read_))
    {
    }

    const MSSQL::ColumnInfo * tryGet(const String & column_name)
    {
        if (auto it = columns.find(column_name); it != columns.end())
            return &it->second;

        /// The first time, all the columns of the query are described with one request.
        Names names;
        if (columns.empty())
            names = columns_to_read;
        if (std::ranges::find(names, column_name) == names.end())
            names.push_back(column_name);

        WriteBufferFromOwnString query;
        query << "SELECT TOP 0 ";
        for (size_t i = 0; i < names.size(); ++i)
            query << (i ? ", " : "") << quoteIdentifier(names[i]);
        query << " FROM " << table_name;

        auto connection = pool->get();
        for (auto & column : connection->describe(query.str()))
        {
            String name = column.name;
            columns.emplace(std::move(name), std::move(column));
        }

        auto it = columns.find(column_name);
        return it == columns.end() ? nullptr : &it->second;
    }

private:
    MSSQL::ConnectionPoolPtr pool;
    String table_name;
    Names columns_to_read;
    UnorderedMapWithMemoryTracking<String, MSSQL::ColumnInfo> columns;
};


class ReadFromMSSQL final : public SourceStepWithFilter
{
public:
    ReadFromMSSQL(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        size_t max_block_size_,
        String remote_schema_,
        TableNameOrQuery remote_table_or_query_,
        NameSet local_only_columns_,
        MSSQL::ConnectionPoolPtr pool_)
        : SourceStepWithFilter(std::move(sample_block), column_names_, query_info_, storage_snapshot_, context_)
        , log(getLogger("ReadFromMSSQL"))
        , max_block_size(max_block_size_)
        , remote_schema(std::move(remote_schema_))
        , remote_table_or_query(std::move(remote_table_or_query_))
        , local_only_columns(std::move(local_only_columns_))
        , pool(std::move(pool_))
    {
    }

    [[nodiscard]] std::string getName() const override { return "ReadFromMSSQL"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<ReadFromMSSQL>(
            requiredSourceColumns(),
            query_info,
            storage_snapshot,
            context,
            getOutputHeader(),
            max_block_size,
            remote_schema,
            remote_table_or_query,
            local_only_columns,
            pool);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        String query;
        auto column_matching = MSSQLSource::ColumnMatching::ByPosition;
        if (remote_table_or_query.isQuery())
        {
            /// The query of the user is sent as it is, and nothing of the outer query is pushed down into it.
            /// It is not put into a subquery that selects the columns: Transact-SQL accepts less in a subquery than
            /// in a statement, no common table expression, no `ORDER BY`, no hints, no call of a procedure.
            /// So the result has all its columns, and the ones that are needed are found by their names.
            rejectOuterFilterForQueryBackedExternalSourceIfStrict(
                query_info,
                storage_snapshot->metadata->getColumns().getAllPhysical(),
                context,
                storage_snapshot->storage.getStorageID(),
                local_only_columns);
            query = remote_table_or_query.getQuery();
            column_matching = MSSQLSource::ColumnMatching::ByName;
        }
        else
        {
            std::optional<size_t> transform_query_limit;
            if (limit && !filter_actions_dag)
                transform_query_limit = limit;

            RemoteColumns remote_columns(
                pool, quoteTableName(remote_schema, remote_table_or_query.getTableName()), required_source_columns);
            bool has_inexact_condition = false;

            /// The constants of the date and time types of a query that is known as a query tree are written
            /// as points in time. Otherwise they are written as local times of the session.
            const bool date_time_constants_are_points_in_time = !query_info.syntax_analyzer_result;

            auto literal_converter = [&](const String & function, bool negated, const NameAndTypePair & column, const Field & literal)
            {
                std::optional<Field> result;
                const auto * remote_column = remote_columns.tryGet(column.name);

                /// A `NULL` is read into a column that is not `Nullable` as the default value of its type,
                /// which a condition may match, while no comparison of SQL Server matches a `NULL`.
                if (!remote_column || (remote_column->isNullable() && !removeLowCardinality(column.type)->isNullable()))
                    return result;

                if (function == "isNull" || function == "isNotNull")
                    result = literal;
                else
                    result = convertLiteralForPushDown(
                        function, negated, column.type, remote_column->type, literal,
                        date_time_constants_are_points_in_time, has_inexact_condition);
                return result;
            };

            /// `LIKE` has other wildcards and follows the collation in SQL Server.
            /// `NOT IN`, and `IN` with `transform_null_in`, treat a `NULL` differently: in SQL Server
            /// the result is unknown and the row is dropped, in ClickHouse a `NULL` is a value like the others.
            NameSet unsupported_functions{"like", "notLike", "notIn"};
            if (context->getSettingsRef()[Setting::transform_null_in])
                unsupported_functions.insert("in");

            std::optional<size_t> limit_to_push_down;
            query = transformQueryForExternalDatabase(
                query_info,
                required_source_columns,
                storage_snapshot->metadata->getColumns().getAllPhysical(),
                IdentifierQuotingStyle::DoubleQuotesPostgreSQL,
                LiteralEscapingStyle::MSSQL,
                remote_schema,
                remote_table_or_query.getTableName(),
                storage_snapshot->storage.getStorageID(),
                context,
                transform_query_limit,
                unsupported_functions,
                local_only_columns,
                /* require_dialect_neutral_literals= */ false,
                /* allow_limit_push_down= */ true,
                &limit_to_push_down,
                literal_converter);

            /// The limit counts the rows that pass the filter of ClickHouse. If SQL Server may return other rows too,
            /// the limit applied by it would cut off the rows that are needed.
            if (limit_to_push_down && !has_inexact_condition)
            {
                static constexpr std::string_view select_keyword = "SELECT ";
                if (!query.starts_with(select_keyword))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected query for SQL Server: {}", query);
                query.insert(select_keyword.size(), fmt::format("TOP ({}) ", *limit_to_push_down));
            }
        }

        LOG_TRACE(log, "Query: {}", query);

        pipeline.init(Pipe(std::make_shared<MSSQLSource>(pool, query, getOutputHeader(), max_block_size, column_matching)));
    }

private:
    LoggerPtr log;
    size_t max_block_size;
    String remote_schema;
    TableNameOrQuery remote_table_or_query;
    NameSet local_only_columns;
    MSSQL::ConnectionPoolPtr pool;
};


/** Inserts rows with the bulk load of SQL Server: the `INSERT BULK` statement followed by a stream of rows.
  * All the blocks of an `INSERT` query make one stream, so the query is one statement for SQL Server,
  * which inserts either all its rows or none. If the connection is lost before SQL Server confirms the statement,
  * the outcome is not known.
  */
class MSSQLSink final : public SinkToStorage
{
public:
    MSSQLSink(
        const StorageMetadataPtr & metadata_snapshot_,
        MSSQL::ConnectionPoolPtr pool_,
        const String & remote_schema_,
        const String & remote_table_,
        bool keep_identity_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , pool(std::move(pool_))
        , table_name(quoteTableName(remote_schema_, remote_table_))
        , keep_identity(keep_identity_)
        , log(getLogger("MSSQLSink"))
    {
    }

    ~MSSQLSink() override
    {
        /// An unfinished bulk load holds locks in SQL Server until the connection is closed.
        std::lock_guard lock(connection_mutex);
        if (connection)
            (*connection)->disconnect();
    }

    void onCancel() noexcept override
    {
        std::lock_guard lock(connection_mutex);
        if (connection)
            (*connection)->cancel();
    }

    String getName() const override { return "MSSQLSink"; }

    void consume(Chunk & chunk) override
    {
        const auto & header = getHeader();
        if (!connection)
            start(header);

        const size_t num_rows = chunk.getNumRows();
        const auto & source_columns = chunk.getColumns();

        /// The values are converted to the types that the writers take. These are the types of the columns themselves,
        /// except for the types that SQL Server does not have: e.g. `UInt64` is sent as a decimal number.
        Columns columns(writers.size());
        VectorWithMemoryTracking<const ColumnNullable *> nullable_columns(writers.size(), nullptr);
        VectorWithMemoryTracking<const IColumn *> nested_columns(writers.size(), nullptr);

        for (size_t i = 0; i < writers.size(); ++i)
        {
            const auto & writer = writers[i];
            const auto & source = header.getByPosition(writer.position);

            const auto source_type = recursiveRemoveLowCardinality(source.type);
            const auto source_column = recursiveRemoveLowCardinality(source_columns[writer.position]->convertToFullColumnIfConst());
            const auto target_type = source_type->isNullable() ? makeNullable(writer.type) : writer.type;

            columns[i] = source_type->equals(*target_type)
                ? source_column
                : castColumnAccurate(ColumnWithTypeAndName(source_column, source_type, source.name), target_type);

            nullable_columns[i] = typeid_cast<const ColumnNullable *>(columns[i].get());
            nested_columns[i] = nullable_columns[i] ? &nullable_columns[i]->getNestedColumn() : columns[i].get();
        }

        WriteBuffer & out = (*connection)->getBulkOut();
        for (size_t row = 0; row < num_rows; ++row)
        {
            writeBinaryLittleEndian(MSSQL::Token::ROW, out);
            for (size_t i = 0; i < writers.size(); ++i)
            {
                if (nullable_columns[i] && nullable_columns[i]->isNullAt(row))
                    writers[i].writer->writeNull(out);
                else
                    writers[i].writer->write(*nested_columns[i], row, out);
            }
        }

        total_rows += num_rows;
    }

    void onFinish() override
    {
        if (!connection)
            return;

        const UInt64 inserted_rows = (*connection)->finishBulkLoad();
        {
            std::lock_guard lock(connection_mutex);
            connection.reset();
        }

        LOG_TRACE(log, "Sent {} rows to {}, SQL Server inserted {}", total_rows, table_name, inserted_rows);
    }

private:
    struct ColumnWriter
    {
        /// The position of the column in the block.
        size_t position = 0;
        /// The type that the values are converted to before they are written.
        DataTypePtr type;
        std::unique_ptr<MSSQL::ValueWriter> writer;
    };

    void start(const Block & header)
    {
        /// Connecting may take time: the connection is made reachable for `onCancel` first, and it is connected without the mutex.
        auto entry = pool->getNotConnected();
        {
            std::lock_guard lock(connection_mutex);
            connection.emplace(std::move(entry));
            if (isCancelled())
                (*connection)->cancel();
        }

        auto & session = **connection;
        session.ensureConnected();

        WriteBufferFromOwnString select;
        select << "SELECT TOP 0 ";
        for (size_t i = 0; i < header.columns(); ++i)
            select << (i ? ", " : "") << quoteIdentifier(header.getByPosition(i).name);
        select << " FROM " << table_name;

        const auto remote_columns = session.describe(select.str());
        if (remote_columns.size() != header.columns())
            throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                "SQL Server described {} columns of the table {} instead of {}", remote_columns.size(), table_name, header.columns());

        MSSQL::ColumnsInfo bulk_columns;
        WriteBufferFromOwnString insert;
        insert << "INSERT BULK " << table_name << " (";

        for (size_t i = 0; i < remote_columns.size(); ++i)
        {
            const auto & remote_column = remote_columns[i];
            const auto & source = header.getByPosition(i);

            /// SQL Server makes the values of these columns itself and does not accept other ones.
            /// The values of an identity column that are sent are inserted as they are.
            if (remote_column.isComputed() || remote_column.isRowVersion() || (remote_column.isIdentity() && !keep_identity))
                continue;

            ColumnWriter writer;
            writer.position = i;
            writer.writer = std::make_unique<MSSQL::ValueWriter>(
                source.type, remote_column.type, session.getDatabaseCollation(), source.name, getTimeZone(source.type));
            writer.type = writer.writer->getInputType();

            MSSQL::ColumnInfo bulk_column;
            bulk_column.name = source.name;
            bulk_column.type = writer.writer->getBulkType();
            bulk_column.flags = MSSQL::ColumnFlags::UPDATEABLE | (remote_column.isNullable() ? MSSQL::ColumnFlags::NULLABLE : 0);

            insert << (bulk_columns.empty() ? "" : ", ") << quoteIdentifier(source.name) << " " << bulk_column.type.getName();

            bulk_columns.push_back(std::move(bulk_column));
            writers.push_back(std::move(writer));
        }

        if (writers.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The table {} of SQL Server has no columns to insert into", table_name);

        /// A bulk load skips the constraints and the triggers of the table and replaces a `NULL` with the default
        /// of the column unless it is told otherwise. Make it behave like an ordinary `INSERT`.
        insert << ") WITH (CHECK_CONSTRAINTS, FIRE_TRIGGERS, KEEP_NULLS)";

        LOG_TRACE(log, "Query: {}", insert.str());
        session.startBulkLoad(insert.str(), bulk_columns);
    }

    MSSQL::ConnectionPoolPtr pool;
    const String table_name;
    const bool keep_identity;
    LoggerPtr log;

    /// The connection is interrupted by `onCancel` from another thread.
    std::mutex connection_mutex;
    std::optional<MSSQL::ConnectionPool::Entry> connection;
    VectorWithMemoryTracking<ColumnWriter> writers;
    UInt64 total_rows = 0;
};

}


StorageMSSQL::StorageMSSQL(
    const StorageID & table_id_,
    MSSQL::ConnectionPoolPtr pool_,
    const TableNameOrQuery & remote_table_or_query_,
    const String & remote_schema_,
    bool keep_identity_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_)
    : StorageWithCommonVirtualColumns(table_id_)
    , pool(std::move(pool_))
    , remote_table_or_query(remote_table_or_query_)
    , remote_schema(remote_schema_)
    , keep_identity(keep_identity_)
    , log(getLogger("StorageMSSQL (" + table_id_.getFullTableName() + ")"))
{
    StorageInMemoryMetadata storage_metadata;

    if (columns_.empty())
        storage_metadata.setColumns(getTableStructureFromData(pool, remote_table_or_query, remote_schema, context_));
    else
        storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageMSSQL::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

ColumnsDescription StorageMSSQL::getTableStructureFromData(
    const MSSQL::ConnectionPoolPtr & pool, const TableNameOrQuery & table_or_query, const String & schema, const ContextPtr & context)
{
    const bool use_nulls = context->getSettingsRef()[Setting::external_table_functions_use_nulls];

    /// The description of the result is all that is needed. SQL Server gives it for a query without running it,
    /// and no rows are asked for from a table.
    auto connection = pool->get();
    MSSQL::ColumnsInfo remote_columns;
    if (table_or_query.isQuery())
    {
        try
        {
            remote_columns = connection->describeQuery(table_or_query.getQuery());
        }
        catch (Exception & e)
        {
            /// SQL Server cannot describe every query that it can run, and its message does not tell what to do here.
            e.addMessage("While asking SQL Server for the structure of the result of the query. "
                "If SQL Server can run the query and cannot describe its result, create a table with the `MSSQL` engine and declare its columns");
            throw;
        }
    }
    else
        remote_columns = connection->describe("SELECT TOP 0 * FROM " + quoteTableName(schema, table_or_query.getTableName()));

    if (remote_columns.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SQL Server returned no columns for {}", table_or_query.format());

    NamesAndTypesList columns;
    NameSet names;
    for (const auto & remote_column : remote_columns)
    {
        if (remote_column.name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A column of {} in SQL Server has no name. Give a name to every expression of the query", table_or_query.format());

        if (!names.insert(remote_column.name).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{} in SQL Server has more than one column with the name {}", table_or_query.format(), backQuote(remote_column.name));

        auto type = MSSQL::getNaturalDataType(remote_column.type, remote_column.name);
        if (use_nulls && remote_column.isNullable())
            type = makeNullable(type);

        columns.emplace_back(remote_column.name, std::move(type));
    }

    return ColumnsDescription{columns};
}

void StorageMSSQL::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);

    Block sample_block;
    for (const String & column_name : column_names)
    {
        auto column_data = storage_snapshot->metadata->getColumns().getPhysical(column_name);
        sample_block.insert({column_data.type, column_data.name});
    }

    auto reading = std::make_unique<ReadFromMSSQL>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        std::make_shared<const Block>(sample_block),
        max_block_size,
        remote_schema,
        remote_table_or_query,
        getLocalOnlyColumnNames(storage_snapshot->metadata),
        pool);
    query_plan.addStep(std::move(reading));
}

SinkToStoragePtr StorageMSSQL::write(
    const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr /*context*/, bool /*async_insert*/)
{
    if (remote_table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot write into a table of the `MSSQL` engine that represents the result of a query");

    return std::make_shared<MSSQLSink>(metadata_snapshot, pool, remote_schema, remote_table_or_query.getTableName(), keep_identity);
}

MSSQL::ConnectionPoolPtr StorageMSSQL::createConnectionPool(const Configuration & configuration, const MSSQLSettings & settings)
{
    MSSQL::ConnectionParameters parameters;
    parameters.host = configuration.host;
    parameters.port = configuration.port;
    parameters.database = configuration.database;
    parameters.user = configuration.username;
    parameters.password = configuration.password;
    parameters.trust_server_certificate = settings[MSSQLSetting::trust_server_certificate];
    parameters.connect_timeout = timespanFromSeconds(settings[MSSQLSetting::connect_timeout].value);
    parameters.read_write_timeout = timespanFromSeconds(settings[MSSQLSetting::read_write_timeout].value);

    const String & encrypt = settings[MSSQLSetting::encrypt];
    if (encrypt == "mandatory")
        parameters.encryption = MSSQL::EncryptionMode::Mandatory;
    else if (encrypt == "optional")
        parameters.encryption = MSSQL::EncryptionMode::Optional;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown value of the setting `encrypt`: '{}'. It is either 'mandatory' or 'optional'", encrypt);

    if (!settings[MSSQLSetting::connection_pool_size])
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `connection_pool_size` cannot be zero");

    /// The addresses are checked again when a connection is made: SQL Server may redirect the client to another address.
    auto host_checker = [](const String & host, UInt16 port)
    {
        Context::getGlobalContextInstance()->getRemoteHostFilter().checkHostAndPort(host, toString(port));
    };

    return std::make_shared<MSSQL::ConnectionPool>(
        std::move(parameters),
        std::move(host_checker),
        settings[MSSQLSetting::connection_pool_size],
        settings[MSSQLSetting::connection_wait_timeout] * 1000);
}

StorageMSSQL::Configuration StorageMSSQL::getConfiguration(
    ASTs engine_args, ContextPtr context, MSSQLSettings & settings, const StorageID * table_id, const ASTSetQuery * settings_ast,
    ASTs * definition_args)
{
    Configuration configuration;

    if (auto named_collection = tryGetNamedCollectionWithOverrides(
            engine_args, context, /* throw_unknown_collection= */ true, /* complex_args= */ nullptr, table_id, settings_ast))
    {
        /// A collection is found, so the first argument is its name.
        configuration.named_collection_name = engine_args.front()->as<ASTIdentifier &>().name();

        ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> required_arguments = {"host", "hostname", "user", "username", "password", "database", "db"};
        /// The data is either a table or a query that is sent to SQL Server as it is.
        required_arguments.insert(named_collection->has("query") ? "query" : "table");

        ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> optional_arguments = {"port", "schema"};
        for (const auto & name : settings.getAllRegisteredNames())
            optional_arguments.insert(name);

        validateNamedCollection<ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>>(*named_collection, required_arguments, optional_arguments);

        configuration.host = named_collection->getAny<String>({"host", "hostname"});
        const UInt64 port = named_collection->getOrDefault<UInt64>("port", 1433);
        if (port == 0 || port > std::numeric_limits<UInt16>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The port {} of SQL Server in a named collection is not a port number", port);

        configuration.port = static_cast<UInt16>(port);
        configuration.username = named_collection->getAny<String>({"username", "user"});
        configuration.password = named_collection->get<String>("password");
        configuration.database = named_collection->getAny<String>({"db", "database"});
        configuration.schema = named_collection->getOrDefault<String>("schema", "");

        if (named_collection->has("query"))
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::QUERY, named_collection->get<String>("query"));
        else
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::TABLE, named_collection->get<String>("table"));

        settings.loadFromNamedCollection(*named_collection);
    }
    else
    {
        if (engine_args.size() < 5 || engine_args.size() > 6)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "The `MSSQL` table engine and the `mssql` table function require 5 or 6 arguments: "
                "MSSQL('host:port', 'database', 'table' (or query('...')), 'user', 'password'[, 'schema']). Got: {}",
                engine_args.size());

        /// The third argument is the name of a table, or a query that is sent to SQL Server as it is.
        /// A subquery is not accepted in place of the latter: it would have to be written in the dialect of ClickHouse
        /// and translated to Transact-SQL, which differs too much (`TOP` instead of `LIMIT`, other functions).
        if (engine_args[2]->as<ASTSubquery>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A subquery cannot be the source of data in SQL Server. Pass the query in Transact-SQL as a string: query('SELECT ...')");

        auto query = tryGetQueryFunctionArgument(engine_args[2], context);
        for (size_t i = 0; i < engine_args.size(); ++i)
        {
            if (i == 2 && query)
                continue;
            engine_args[i] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[i], context);
            if (definition_args && !(*definition_args)[i]->as<ASTLiteral>() && !(*definition_args)[i]->as<ASTIdentifier>())
                (*definition_args)[i] = engine_args[i];
        }
        if (definition_args && query)
            storeQueryFunctionArgument((*definition_args)[2], *query);

        const auto address = parseAddress(checkAndGetLiteralArgument<String>(engine_args[0], "host:port"), 1433);
        configuration.host = address.first;
        configuration.port = address.second;
        configuration.database = checkAndGetLiteralArgument<String>(engine_args[1], "database");

        if (query)
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::QUERY, *query);
        else
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::TABLE, checkAndGetLiteralArgument<String>(engine_args[2], "table"));

        configuration.username = checkAndGetLiteralArgument<String>(engine_args[3], "user");
        configuration.password = checkAndGetLiteralArgument<String>(engine_args[4], "password");

        if (engine_args.size() >= 6)
            configuration.schema = checkAndGetLiteralArgument<String>(engine_args[5], "schema");
    }

    if (configuration.table_or_query.isQuery() && !configuration.schema.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The schema cannot be specified together with a query for SQL Server: write the names of the tables with their schema in the query");

    context->getRemoteHostFilter().checkHostAndPort(configuration.host, toString(configuration.port));

    return configuration;
}


void registerStorageMSSQL(StorageFactory & factory);
void registerStorageMSSQL(StorageFactory & factory)
{
    factory.registerStorage("MSSQL", [](const StorageFactory::Arguments & args)
    {
        if (isFreshDefinition(args.mode) && !args.getLocalContext()->getSettingsRef()[Setting::enable_mssql])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The `MSSQL` table engine is experimental. Set the setting `enable_mssql` to enable it");

        /// The settings in the `SETTINGS` clause take precedence over those of a named collection.
        MSSQLSettings settings;
        auto configuration = StorageMSSQL::getConfiguration(
            args.engine_args, args.getLocalContext(), settings, &args.table_id, args.storage_def->settings,
            isNewTableDefinition(args) ? &args.engine_args : nullptr);
        settings.loadFromQuery(*args.storage_def);

        return std::make_shared<StorageMSSQL>(
            args.table_id,
            StorageMSSQL::createConnectionPool(configuration, settings),
            configuration.table_or_query,
            configuration.schema,
            settings[MSSQLSetting::keep_identity],
            args.columns,
            args.constraints,
            args.comment,
            args.getContext());
    },
    mysqlPostgreSQLSecretArguments(4),
    {
        .supports_settings = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::MSSQL,
        .has_builtin_setting_fn = MSSQLSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
The `MSSQL` engine allows `SELECT` and `INSERT` queries on data that is stored in Microsoft SQL Server or Azure SQL.

ClickHouse connects to SQL Server itself, with its own implementation of the Tabular Data Stream protocol.
Neither an ODBC driver nor `clickhouse-odbc-bridge` is needed. SQL Server 2012 and newer versions are supported.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `MSSQL` table engine and the `mssql` table function with the setting [enable_mssql](/reference/settings/session-settings/enable#enable_mssql):

`SET enable_mssql = 1`.
</Info>

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 type1 [DEFAULT|MATERIALIZED|ALIAS expr1],
    name2 type2 [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = MSSQL({host:port, database, table, user, password[, schema] | named_collection[, option=value [,..]]})
[SETTINGS name=value, ...]
```

The list of columns can be omitted: then ClickHouse asks SQL Server for the columns of the table.

If the columns are listed:

- The names of the columns have to be the names of the columns of the table in SQL Server. A subset of the columns can be listed, in any order.
- The types of the columns may differ from the types that correspond to the types in SQL Server (see [Data types](#data-types)). A value is converted with the rules of [CAST](/reference/functions/regular-functions/type-conversion-functions#cast) when it is read, and by SQL Server when it is written (see [Inserting data](#inserting-data)).
- If a column is not [Nullable](/reference/data-types/nullable), a `NULL` from SQL Server is replaced with the default value of the type of the column.

**Engine Parameters**

- `host:port` — The address of SQL Server. The default port is 1433.
- `database` — The name of the database.
- `table` — The name of the table, or a query to send to SQL Server as it is (see [Passing a query instead of a table name](#passing-a-query)).
- `user` — The name of a login of SQL Server (SQL Server authentication).
- `password` — The password of the login.
- `schema` — The schema of the table. Optional: without it SQL Server takes the default schema of the user, usually `dbo`.

[Named collections](/concepts/features/configuration/server-config/named-collections) are recommended for production. The keys are `host`, `port`, `database`, `user`, `password`, `table` or `query`, `schema`, and the settings listed below:

```sql
CREATE NAMED COLLECTION mssql_creds AS host = 'mssql.example.com', port = 1433, user = 'reader', password = '...', database = 'sales';
CREATE TABLE orders ENGINE = MSSQL(mssql_creds, table = 'orders');
```

## Settings {#settings}

The settings are specified in the `SETTINGS` clause of the table, or as keys of a named collection.

### `encrypt` {#encrypt}

What to encrypt in a connection:

- `mandatory` — everything. A server that does not agree to encrypt the connection is refused.
- `optional` — only the login, unless the server requires to encrypt everything. The data is sent as plain text then.

Default value: `mandatory`.

### `trust_server_certificate` {#trust-server-certificate}

Do not verify the TLS certificate of SQL Server.

By default the certificate has to be issued for the host name by a certificate authority that ClickHouse trusts as a client (the `openSSL.client` section of the server configuration; by default, the certificate authorities of the operating system). SQL Server generates a self-signed certificate when no certificate is installed, and a connection to such a server needs this setting. It leaves the connection open to an attacker in the path of the network.

Default value: `false`.

### `connect_timeout` {#connect-timeout}

The timeout of connecting and logging in to SQL Server, in seconds. It is for all of it together: the attempts for every address of the host, the login, and a redirect of the server.

Default value: `10`.

### `read_write_timeout` {#read-write-timeout}

The timeout of waiting for data from SQL Server and of sending data to it, in seconds. It limits how long SQL Server may take to return the first row of a result.

Default value: `300`.

### `connection_pool_size` {#connection-pool-size}

The maximum number of connections to SQL Server that a table keeps. If all of them are in use, a query waits for a free one.

Default value: `16`.

### `connection_wait_timeout` {#connection-wait-timeout}

How long to wait for a free connection when all the connections are in use, in seconds. Zero means to wait without a limit.

Default value: `5`.

### `keep_identity` {#keep-identity}

Insert the values of an identity column as they are. By default the values for an identity column are not sent, and SQL Server generates them.

Default value: `false`.

Example:

```sql
CREATE TABLE orders ENGINE = MSSQL('mssql.example.com:1433', 'sales', 'orders', 'reader', '...')
SETTINGS trust_server_certificate = 1, read_write_timeout = 600;
```

## Data types {#data-types}

| SQL Server                                   | ClickHouse                                    |
|----------------------------------------------|-----------------------------------------------|
| `tinyint`                                    | `UInt8`                                       |
| `smallint`                                   | `Int16`                                       |
| `int`                                        | `Int32`                                       |
| `bigint`                                     | `Int64`                                       |
| `bit`                                        | `Bool`                                        |
| `real`                                       | `Float32`                                     |
| `float`                                      | `Float64`                                     |
| `decimal(p, s)`, `numeric(p, s)`             | `Decimal(p, s)`                               |
| `money`                                      | `Decimal(19, 4)`                              |
| `smallmoney`                                 | `Decimal(10, 4)`                              |
| `date`                                       | `Date32`                                      |
| `time(s)`                                    | `Time64(s)`                                   |
| `datetime2(s)`                               | `DateTime64(s, 'UTC')`                        |
| `datetime`                                   | `DateTime64(3, 'UTC')`                        |
| `smalldatetime`                              | `DateTime64(0, 'UTC')`                        |
| `datetimeoffset(s)`                          | `DateTime64(s, 'UTC')`                        |
| `uniqueidentifier`                           | `UUID`                                        |
| `char`, `varchar`, `text`                    | `String`                                      |
| `nchar`, `nvarchar`, `ntext`, `xml`          | `String`                                      |
| `binary`, `varbinary`, `image`, `rowversion` | `String`                                      |
| `geometry`, `geography`, `hierarchyid`       | `String` (the binary representation)          |

A column that allows `NULL` is [Nullable](/reference/data-types/nullable) if the [external_table_functions_use_nulls](/reference/settings/session-settings/external-table#external_table_functions_use_nulls) setting is enabled, which it is by default.

- The values of `datetime2`, `datetime` and `smalldatetime` have no time zone in SQL Server. They are read as local times of the time zone of the column in ClickHouse, and written the same way. By default it is `UTC`: a value is shown as it is in SQL Server, and a string is compared with it as it is written, with any time zone of the session and of the server. A column of another type, such as `String` or `Date`, gets its value converted from this type, so it has the date and time as they are in SQL Server as well. A point in time, such as the value of `now()`, is written as its local time in the time zone of the column. If the values are local times of another time zone, declare the column with it in a table with the `MSSQL` engine, for example `DateTime64(3, 'Europe/Amsterdam')`. Write the time zone in such a type: a type without a time zone takes the time zone of the session that creates or attaches the table (the time zone of the server when it starts), which is used to show the values, while they are read as local times of the time zone of the session of the query.
- A `datetimeoffset` value is a point in time: it is read as such, and its time zone offset is not kept. It is written with the zero offset.
- The `char`, `varchar` and `text` values are converted from the code page of their collation to UTF-8, to the same text that SQL Server gives when it converts them to `nvarchar`. The single-byte code pages and the UTF-8 collations of SQL Server 2019 are supported in every build of ClickHouse. The double-byte code pages (932, 936, 949 and 950: Japanese, Chinese and Korean) require ICU, which the official builds have; bytes that are not a character of such a code page are replaced with U+FFFD.
- An `nvarchar` value is UTF-16 that SQL Server does not validate. A surrogate without its pair is replaced with U+FFFD.
- `sql_variant` is not supported: convert the column to a particular type in a query passed to SQL Server.

## Implementation details {#implementation-details}

A `SELECT` query reads the rows as SQL Server produces them. Only the columns that the query needs are requested from a table.

### Conditions executed by SQL Server {#conditions-executed-by-sql-server}

A condition of `WHERE` is sent to SQL Server only if it gives the same result there as in ClickHouse, so that sending it never changes the result of a query. These are the comparisons `=`, `!=`, `<`, `<=`, `>`, `>=` and `IN` of a column with a constant, `IS NULL`, `IS NOT NULL`, and their combinations with `AND`, `OR` and `NOT`, under the following conditions:

- The column has the ClickHouse type from the table above, or, for an integer, a wider one.
- The constant is a value of the type of the column in SQL Server: an integer for an integer column; a date without a time for `date`; for `datetime2(s)`, `datetime` and `smalldatetime`, a time that the type can hold (not more fractional digits than `s`; a number of milliseconds that ends with 0, 3 or 7 for `datetime`, which counts in 1/300 of a second; whole minutes for `smalldatetime`).
- A constant of a date and time type, such as the value of `now()`, is a point in time: it is sent as its local time in the time zone of the column. A string and a date are compared by ClickHouse in the time zone of the column and are sent as they are written.
- The values of `datetime2`, `datetime` and `smalldatetime` are local times, which ClickHouse reads as points in time in the time zone of the column. Within two days of a change of the offset of this time zone from UTC (a transition to or from daylight saving time), where some local times do not exist and some repeat, `=`, `!=` and `IN` for such a column are not sent, and `<`, `<=`, `>`, `>=` are sent with the constant moved by two days, so that SQL Server returns all the rows that the condition matches and some more. ClickHouse filters them out. With a time zone without such changes, like UTC, this never happens.
- A column that is not [Nullable](/reference/data-types/nullable) in ClickHouse and allows `NULL` in SQL Server has no conditions sent, also not `IS NULL` and `IS NOT NULL`: its `NULL` values are read as the default value of the type, which a condition may match.
- For `char`, `varchar`, `nchar` and `nvarchar` columns only `=` and `IN` are sent, and not under `NOT`. SQL Server compares strings with the collation of the column, which usually ignores the case and the trailing spaces, so it may return more rows than the condition matches in ClickHouse. ClickHouse filters them out.
- `uniqueidentifier` columns are compared for equality only.

Transact-SQL has no boolean type, so a column or a constant is not sent in place of a condition, and a condition is not sent in place of a value. The only exception is a constant that is true or false (`true`, `false`, 1, 0) next to `AND`, `OR` or `NOT`: it is sent as `1 = 1` or `1 = 0`.

Everything else is executed by ClickHouse after the rows are read: conditions on `real`, `float`, `time`, `datetimeoffset`, binary and large object columns, `LIKE`, `NOT IN`, comparisons of two columns, and all functions. With [external_table_strict_query](/reference/settings/session-settings/external-table#external_table_strict_query) such a query fails instead.

`LIMIT` is sent as `TOP` when [external_storage_push_down_limit](/reference/settings/session-settings/external-storage#external_storage_push_down_limit) allows it and the whole `WHERE` is executed by SQL Server exactly.

To have SQL Server do more of the work, pass a query.

### Passing a query instead of a table name {#passing-a-query}

Instead of the name of a table, the third argument can be a query in Transact-SQL, wrapped into the `query` function. It is sent to SQL Server as it is, and the structure of the table is the structure of its result:

```sql
CREATE TABLE totals ENGINE = MSSQL('mssql.example.com:1433', 'sales', query('SELECT customer_id, SUM(amount) AS total FROM dbo.orders GROUP BY customer_id'), 'reader', '...');
```

With a named collection, pass the query in the `query` key instead of `table`.

The query is a batch of Transact-SQL statements that returns one result set. It is not put into a subquery, so it can be a `SELECT` with a common table expression (`WITH`), with `ORDER BY` or with query hints (`OPTION`), or a call of a stored procedure (`EXEC`):

```sql
SELECT * FROM mssql('mssql.example.com:1433', 'sales', query('WITH recent AS (SELECT * FROM dbo.orders WHERE created >= ''2026-01-01'') SELECT customer_id, COUNT(*) AS orders FROM recent GROUP BY customer_id OPTION (MAXDOP 4)'), 'reader', '...');
SELECT * FROM mssql('mssql.example.com:1433', 'sales', query('EXEC dbo.monthly_report @year = 2026'), 'reader', '...');
```

Such a table is read-only. Nothing of the outer ClickHouse query is sent to SQL Server: no condition, no `LIMIT`, and no list of columns. SQL Server runs the query as it is written and sends all the columns of its result. ClickHouse finds the columns that it needs by their names, in which the case of the letters matters, so every such column has to have a name that no other column of the result has, and it skips the values of the other columns, whatever their types are.

ClickHouse asks SQL Server for the structure of the result with the system procedure `sp_describe_first_result_set` (SQL Server 2012 and newer), which does not run the query. SQL Server cannot describe some batches, for example one that fills a temporary table and reads it in another statement, or a procedure that does so. For such a query, create a table with the `MSSQL` engine and declare its columns: then the structure is not asked for.

The query runs with the permissions of the login, whatever its statements do, so give the login only the permissions that the queries need.

### Inserting data {#inserting-data}

An `INSERT` uses the bulk load of SQL Server (`INSERT BULK`, the mechanism of `bcp`). All the rows of one `INSERT` query are one statement for SQL Server, which inserts either all of them or none. The constraints are checked, the triggers are fired, and a `NULL` is inserted as `NULL`, like with an ordinary `INSERT`.

The login needs the permissions that SQL Server requires for a bulk load with `bcp`: `INSERT` and `SELECT` on the table. `SELECT` is needed because ClickHouse asks SQL Server about the columns of the table before the load: about their types, and about which of them are identity, computed or `rowversion` columns. According to the documentation of SQL Server, a bulk load that sends the values of an identity column (the `keep_identity` setting) also needs the `ALTER` permission on the table.

If the connection is lost after all the rows are sent and before SQL Server confirms the statement, the `INSERT` query fails with a network error, and ClickHouse does not know whether the rows are inserted. Repeating the query may then insert them the second time, unless a unique key of the table in SQL Server prevents it.

A value is sent as a value of the SQL Server type that corresponds to its ClickHouse type, and SQL Server converts it to the type of the column of its table with its own rules, like in an ordinary `INSERT`. A number or a time with more digits than the column has is rounded. A number out of range, a string that is longer than the column, and a string that is not a number for a numeric column are errors.

| ClickHouse                               | Sent as                                                                |
|------------------------------------------|------------------------------------------------------------------------|
| `UInt8`                                  | `tinyint`                                                              |
| `Int8`, `Int16`                          | `smallint`                                                             |
| `UInt16`, `Int32`                        | `int`                                                                  |
| `UInt32`, `Int64`                        | `bigint`                                                               |
| `UInt64`                                 | `decimal(20, 0)`                                                       |
| `Bool`                                   | `bit`                                                                  |
| `Float32`, `Float64`                     | `real`, `float`                                                        |
| `Decimal(P, S)` with `P` up to 38        | `decimal(P, S)`                                                        |
| `Date`, `Date32`                         | `date`                                                                 |
| `DateTime`, `DateTime64(S)`              | `datetime2(S)`; `datetimeoffset(S)` for a `datetimeoffset` column      |
| `Time`, `Time64(S)`                      | `time(S)`                                                              |
| `UUID`                                   | `uniqueidentifier`                                                     |
| `String`, `FixedString`                  | `nvarchar(max)`; `varbinary(max)` for a binary column                  |
| `Enum`, `IPv4`, `IPv6`                   | `nvarchar(max)`, the text representation                               |
| `Int128`, `UInt128`, `Int256`, `UInt256`, `Decimal(P, S)` with `P` over 38 | `nvarchar(max)`, the text representation: SQL Server has no numbers of more than 38 digits |

A time is sent with at most seven fractional digits. Values of other types, such as arrays, tuples and maps, cannot be inserted. A string that goes into a column of characters has to be valid UTF-8. SQL Server replaces a character that the code page of a `char` or `varchar` column does not have with `?`.

The values for an identity column are not sent, and SQL Server generates them, unless the `keep_identity` setting is enabled. The values for the computed columns and for a `rowversion` column are never sent.

### Connections {#connections}

A table keeps a pool of connections. A connection that was idle for more than a minute is replaced with a new one.

If SQL Server redirects the client to another address when it logs in, as the gateway of Azure SQL does with the `Redirect` connection policy, ClickHouse follows the redirect once. The new address has to be allowed by [remote_url_allow_hosts](/reference/settings/server-settings/settings#remote_url_allow_hosts), like the address of the table.

## Limitations {#limitations}

- Authentication is SQL Server authentication with a login and a password. Windows authentication (Kerberos, NTLM) and Microsoft Entra ID are not supported.
- The strict encryption of TDS 8.0 (`Encrypt=strict`) and TLS 1.3 are not supported: the connection is encrypted with TLS 1.2.
- A named instance cannot be addressed by its name: specify the port of the instance.

## Usage example {#usage-example}

A table in SQL Server:

```sql
CREATE TABLE dbo.orders (id int NOT NULL PRIMARY KEY, customer nvarchar(100) NOT NULL, amount decimal(18, 2) NULL, created datetime2(3) NOT NULL);
INSERT INTO dbo.orders VALUES (1, N'Müller', 10.50, '2026-01-01 12:00:00');
```

The table in ClickHouse, with the columns asked from SQL Server:

```sql
CREATE TABLE orders ENGINE = MSSQL('mssql.example.com:1433', 'sales', 'orders', 'reader', '...');

DESCRIBE TABLE orders;
```

```text
┌─name─────┬─type──────────────────────┐
│ id       │ Int32                     │
│ customer │ String                    │
│ amount   │ Nullable(Decimal(18, 2))  │
│ created  │ DateTime64(3)             │
└──────────┴───────────────────────────┘
```

```sql
SELECT * FROM orders WHERE id = 1;

INSERT INTO orders VALUES (2, 'Dupont', 20, '2026-01-02 00:00:00');
```

**See Also**

- [The `mssql` table function](/reference/functions/table-functions/mssql)
)DOCS_MD",
        .syntax = "ENGINE = MSSQL('host:port', 'database', 'table', 'user', 'password'[, 'schema'])",
        .related = {"MySQL", "PostgreSQL", "ODBC"}});
}

}
