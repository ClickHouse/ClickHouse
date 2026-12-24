#include <Storages/MergeTree/ServerTimeZoneDependence.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/IAggregateFunctionCombinator.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <Functions/FunctionFactory.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/quoteString.h>

#include <string_view>
#include <unordered_set>

#include <fmt/format.h>


namespace DB
{

namespace
{

/// The functions that do not look at a calendar whatever the types of their arguments are. A function of a `DateTime`
/// is here only if it takes the value as the number that it is: `toUInt32(time)`, `cityHash64(time)`, `time + 1`.
/// A function that can make a text of a value or a value of a text is not here: `toString`, `concat`, `CAST`.
const std::unordered_set<std::string_view> functions_without_calendar = {
    /// Arithmetic. An interval is made by a function that is not here, so `time + INTERVAL 1 MONTH` is not accepted.
    "plus", "minus", "multiply", "divide", "intDiv", "intDivOrZero", "modulo", "moduloLegacy", "moduloOrZero", "positiveModulo",
    "negate", "abs", "bitAnd", "bitOr", "bitXor", "bitNot", "bitShiftLeft", "bitShiftRight",
    /// Hash functions: of the bytes of a string and of the value of a number.
    "cityHash64", "sipHash64", "sipHash128", "intHash32", "intHash64", "xxHash32", "xxHash64", "xxh3",
    "murmurHash2_32", "murmurHash2_64", "murmurHash3_32", "murmurHash3_64", "murmurHash3_128", "farmHash64", "farmFingerprint64",
    "halfMD5", "MD5", "SHA1", "SHA256", "CRC32",
    /// Conversions to numbers: a string is read as a number, a `Date` and a `DateTime` are the numbers of days and seconds.
    "toUInt8", "toUInt16", "toUInt32", "toUInt64", "toInt8", "toInt16", "toInt32", "toInt64", "toFloat32", "toFloat64",
    /// Strings.
    "lower", "upper", "lowerUTF8", "upperUTF8", "length", "lengthUTF8", "substring", "reverse", "empty", "notEmpty",
    /// Parts of composite values.
    "tuple", "tupleElement", "arrayElement", "mapKeys", "mapValues", "identity",
};

/// The aggregate functions whose states keep the values as they are, or counts and sums of them.
const std::unordered_set<std::string_view> aggregate_functions_without_calendar = {
    "count", "sum", "sumWithOverflow", "min", "max", "avg", "any", "anyLast", "argMin", "argMax",
    "uniq", "uniqExact", "uniqCombined", "uniqCombined64", "uniqHLL12", "groupArray", "groupUniqArray",
    "quantile", "quantiles", "quantileExact", "quantileTDigest", "quantileTiming", "median",
};

bool isAggregateFunctionWithoutCalendar(String name)
{
    const auto & aggregate_functions = AggregateFunctionFactory::instance();
    if (!aggregate_functions.isAggregateFunctionName(name))
        return false;

    /// `sumIf`, `uniqExactState`, `argMaxIfState`.
    while (true)
    {
        if (aggregate_functions_without_calendar.contains(aggregate_functions.getCanonicalNameIfAny(name)))
            return true;

        const auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name);
        if (!combinator)
            return false;
        name.resize(name.size() - combinator->getName().size());
    }
}

/// The functions of dates and times that take a time zone as their last argument. If it is there, the function takes
/// this time zone, not the one of the server. A string that names a time zone is not enough to tell it:
/// `concat(time, 'UTC')` appends it to the text of the time, which is made in the time zone of the server.
const std::unordered_set<std::string_view> functions_with_time_zone_argument = {
    "toDate", "toDate32", "toDateTime", "toDateTime64", "toUnixTimestamp", "toString", "toTimeZone", "toTime",
    "toYear", "toQuarter", "toMonth", "toDayOfYear", "toDayOfMonth", "toDayOfWeek", "toHour", "toMinute", "toSecond",
    "toYYYYMM", "toYYYYMMDD", "toYYYYMMDDhhmmss", "toISOWeek", "toISOYear", "toWeek", "toYearWeek",
    "toMonday", "toLastDayOfMonth", "toStartOfMinute", "toStartOfFiveMinutes", "toStartOfTenMinutes", "toStartOfFifteenMinutes",
    "toStartOfHour", "toStartOfDay", "toStartOfWeek", "toStartOfMonth", "toStartOfQuarter", "toStartOfYear", "toStartOfISOYear",
    "toStartOfInterval", "dateTrunc", "formatDateTime",
};

bool isLiteralWithTimeZone(const ASTPtr & ast)
{
    const auto * literal = ast->as<ASTLiteral>();
    return literal && literal->value.getType() == Field::Types::String
        && DateLUTImpl::isSupportedTimeZoneName(literal->value.safeGet<String>());
}

/// `toYYYYMM(time, 'America/New_York')`.
bool hasTimeZoneArgument(const ASTFunction & function, const String & canonical_name)
{
    return functions_with_time_zone_argument.contains(canonical_name) && function.arguments
        && function.arguments->children.size() >= 2 && isLiteralWithTimeZone(function.arguments->children.back());
}

/// `INTERVAL 1 DAY`, which is the function `toIntervalDay(1)`. An interval is not accepted in general:
/// `time + INTERVAL 1 MONTH` goes by the calendar.
bool isIntervalLiteral(const ASTPtr & ast)
{
    const auto * function = ast->as<ASTFunction>();
    return function && function->name.starts_with("toInterval") && function->arguments
        && function->arguments->children.size() == 1 && function->arguments->children.front()->as<ASTLiteral>();
}

/// The name as the function is registered: `MOD` and `mod` are `modulo`.
String getCanonicalName(const ASTFunction & function)
{
    const auto & functions = FunctionFactory::instance();
    return functions.getCanonicalNameIfAny(functions.getAliasToOrName(function.name));
}

class Finder
{
public:
    explicit Finder(const ColumnsDescription & columns_) : columns(columns_) {}

    std::optional<String> find(const ASTPtr & ast)
    {
        if (const auto * function = ast->as<ASTFunction>())
        {
            const String name = getCanonicalName(*function);

            if (hasTimeZoneArgument(*function, name))
            {
                /// The interval of `toStartOfInterval(time, INTERVAL 1 DAY, 'America/New_York')` is in this time zone too.
                for (const auto & argument : function->arguments->children)
                {
                    if (isIntervalLiteral(argument))
                        continue;
                    if (auto res = find(argument))
                        return res;
                }
                return {};
            }

            if (!functions_without_calendar.contains(name) && !isAggregateFunctionWithoutCalendar(function->name))
                return function->name;
        }
        else if (const auto * identifier = ast->as<ASTIdentifier>())
        {
            /// An `ALIAS` column is not in the data parts: it is the expression that stands for it.
            const auto * column = columns.tryGet(identifier->name());
            if (column && column->default_desc.kind == ColumnDefaultKind::Alias && column->default_desc.expression
                && visited_aliases.emplace(column->name).second)
            {
                if (auto res = find(column->default_desc.expression))
                    return res;
            }
        }

        for (const auto & child : ast->children)
        {
            if (!child)
                continue;
            if (auto res = find(child))
                return res;
        }
        return {};
    }

private:
    const ColumnsDescription & columns;
    std::unordered_set<String> visited_aliases;
};

}

std::optional<String> findFunctionDependentOnServerTimeZone(const ASTPtr & expression, const ColumnsDescription & columns)
{
    if (!expression)
        return {};
    return Finder(columns).find(expression);
}

String findWhatDependsOnServerTimeZone(const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();

    if (const auto function = findFunctionDependentOnServerTimeZone(metadata.getSortingKeyAST(), columns))
        return fmt::format("The sorting key has the function {}", backQuote(*function));

    for (const auto & index : metadata.getSecondaryIndices())
    {
        if (const auto function = findFunctionDependentOnServerTimeZone(index.expression_list_ast, columns))
            return fmt::format("The index {} has the function {}", backQuote(index.name), backQuote(*function));
    }

    /// The data part of a projection keeps the rows that its `WHERE` has chosen and the values of all expressions
    /// of its query, so the whole query is looked at.
    for (const auto & projection : metadata.getProjections())
    {
        auto function = findFunctionDependentOnServerTimeZone(projection.query_ast, columns);
        if (!function)
            function = findFunctionDependentOnServerTimeZone(projection.where_clause_ast, columns);
        if (function)
            return fmt::format("The projection {} has the function {}", backQuote(projection.name), backQuote(*function));
    }

    return {};
}

std::optional<MissingColumnDependentOnServerTimeZone>
findMissingColumnDependentOnServerTimeZone(const ColumnsDescription & columns, const NamesAndTypesList & part_columns)
{
    for (const auto & column : columns)
    {
        const auto kind = column.default_desc.kind;
        if (!column.default_desc.expression || (kind != ColumnDefaultKind::Default && kind != ColumnDefaultKind::Materialized))
            continue;

        if (part_columns.contains(column.name))
            continue;

        if (auto function = findFunctionDependentOnServerTimeZone(column.default_desc.expression, columns))
            return MissingColumnDependentOnServerTimeZone{.column = column.name, .function = std::move(*function)};
    }
    return {};
}

bool isSameTimeZone(const String & other_name, const DateLUTImpl & mine)
{
    if (other_name == mine.getTimeZone())
        return true;
    if (!DateLUTImpl::isSupportedTimeZoneName(other_name))
        return false;

    /// The midnights of all days that `DateLUTImpl` has in its table are the same moments in both time zones.
    const auto & other = DateLUT::instance(other_name);
    const Int32 first_day = mine.makeDayNum(DATE_LUT_MIN_YEAR, 1, 1);
    const Int32 last_day = mine.makeDayNum(DATE_LUT_MAX_YEAR, 12, 31);
    for (Int32 day = first_day; day <= last_day; ++day)
    {
        if (other.fromDayNum(ExtendedDayNum(day)) != mine.fromDayNum(ExtendedDayNum(day)))
            return false;
    }
    return true;
}

}
