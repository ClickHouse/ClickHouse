#include <Storages/MergeTree/ServerTimeZoneDependence.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/IAggregateFunctionCombinator.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <string_view>
#include <unordered_set>

#include <fmt/format.h>


namespace DB
{

namespace
{

/// The functions that give the values that they are given. They do not look at a calendar whatever the types
/// of their arguments are.
const std::unordered_set<std::string_view> functions_that_keep_values = {
    "tuple", "tupleElement", "arrayElement", "mapKeys", "mapValues", "identity",
};

/// The hash functions: of the bytes of a string, of the number that a `DateTime` is. They do not look at a calendar
/// either, and they give a number whatever they are given.
const std::unordered_set<std::string_view> hash_functions = {
    "cityHash64", "sipHash64", "sipHash128", "intHash32", "intHash64", "xxHash32", "xxHash64", "xxh3",
    "murmurHash2_32", "murmurHash2_64", "murmurHash3_32", "murmurHash3_64", "murmurHash3_128", "farmHash64", "farmFingerprint64",
    "halfMD5", "MD5", "SHA1", "SHA256", "CRC32",
};

/// The functions that do not look at a calendar if nothing that they calculate with is a date or a time.
/// With a date or a time they can: `date + time_of_day` is the moment of that day in the time zone of the server,
/// and `time + INTERVAL 1 MONTH` is a month later by the calendar. So they are accepted only for numbers and strings,
/// see `isFreeOfDatesAndTimes`. A function that can make a text of any value or a value of a text is not here at all:
/// `toString`, `concat`, `CAST`.
const std::unordered_set<std::string_view> functions_of_numbers_and_strings = {
    "plus", "minus", "multiply", "divide", "intDiv", "intDivOrZero", "modulo", "moduloLegacy", "moduloOrZero", "positiveModulo",
    "negate", "abs", "bitAnd", "bitOr", "bitXor", "bitNot", "bitShiftLeft", "bitShiftRight",
    "toUInt8", "toUInt16", "toUInt32", "toUInt64", "toInt8", "toInt16", "toInt32", "toInt64", "toFloat32", "toFloat64",
    "lower", "upper", "lowerUTF8", "upperUTF8", "length", "lengthUTF8", "substring", "reverse", "empty", "notEmpty",
};

/// The aggregate functions whose states keep the values as they are, or counts and sums of them.
const std::unordered_set<std::string_view> aggregate_functions_that_keep_values = {
    "count", "sum", "sumWithOverflow", "min", "max", "avg", "any", "anyLast", "argMin", "argMax",
    "uniq", "uniqExact", "uniqCombined", "uniqCombined64", "uniqHLL12", "groupArray", "groupUniqArray",
    "quantile", "quantiles", "quantileExact", "quantileTDigest", "quantileTiming", "median",
};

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

bool isAggregateFunctionThatKeepsValues(String name)
{
    const auto & aggregate_functions = AggregateFunctionFactory::instance();
    if (!aggregate_functions.isAggregateFunctionName(name))
        return false;

    /// `sumIf`, `uniqExactState`, `argMaxIfState`.
    while (true)
    {
        if (aggregate_functions_that_keep_values.contains(aggregate_functions.getCanonicalNameIfAny(name)))
            return true;

        const auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name);
        if (!combinator)
            return false;
        name.resize(name.size() - combinator->getName().size());
    }
}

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
String getCanonicalName(const String & name)
{
    const auto & functions = FunctionFactory::instance();
    return functions.getCanonicalNameIfAny(functions.getAliasToOrName(name));
}

String getCanonicalName(const ASTFunction & function)
{
    return getCanonicalName(function.name);
}

/// `*`, `COLUMNS('^time$')`, `t.COLUMNS(time, x)`: the columns that they stand for are not known here,
/// and they can be dates and times.
bool isMatcherOfColumns(const ASTPtr & ast)
{
    return ast->as<ASTAsterisk>() || ast->as<ASTQualifiedAsterisk>() || ast->as<ASTColumnsRegexpMatcher>()
        || ast->as<ASTColumnsListMatcher>() || ast->as<ASTQualifiedColumnsRegexpMatcher>() || ast->as<ASTQualifiedColumnsListMatcher>();
}

/** What a type has of dates and times. It is told by the name of the type, so that a date or a time is found inside
  * any type that can have one (`Nullable`, `Array`, `Tuple`, `Map`, `Variant`, the argument of an aggregate function),
  * and nothing here has to know all such types. A name that only looks like one (a value of an `Enum`) counts too.
  */
struct DatesAndTimesInType
{
    /// `Date`, `Date32`, `Time`, `Time64`.
    bool date_or_time_of_day = false;
    /// `DateTime`, `DateTime64`.
    bool moment = false;
    /// A `DateTime` or a `DateTime64` that does not name its time zone.
    bool moment_without_time_zone = false;

    [[nodiscard]] bool any() const { return date_or_time_of_day || moment; }
};

DatesAndTimesInType findDatesAndTimesInType(const DataTypePtr & type)
{
    const String name = type->getName();

    /// A value of such a type can be of any type.
    if (name.contains("Dynamic") || name.contains("JSON") || name.contains("Object"))
        return {.date_or_time_of_day = true, .moment = true, .moment_without_time_zone = true};

    static constexpr std::string_view date = "Date";
    static constexpr std::string_view time = "Time";
    static constexpr std::string_view date_time = "DateTime";

    DatesAndTimesInType res;

    for (size_t pos = name.find(date); pos != String::npos; pos = name.find(date, pos + 1))
    {
        if (name.compare(pos, date_time.size(), date_time) != 0)
        {
            res.date_or_time_of_day = true;
            continue;
        }

        res.moment = true;

        /// `DateTime`, `DateTime('UTC')`, `DateTime64(3)`, `DateTime64(3, 'UTC')`: the time zone is the argument in quotes.
        size_t end = pos + date_time.size();
        if (name.compare(end, 2, "64") == 0)
            end += 2;

        bool has_time_zone = false;
        if (end < name.size() && name[end] == '(')
        {
            const size_t closing = name.find(')', end);
            const size_t quote = name.find('\'', end);
            has_time_zone = quote != String::npos && closing != String::npos && quote < closing;
        }
        res.moment_without_time_zone |= !has_time_zone;
    }

    /// `Time`, `Time64`: not the second half of `DateTime`.
    for (size_t pos = name.find(time); pos != String::npos; pos = name.find(time, pos + 1))
    {
        if (pos < date.size() || name.compare(pos - date.size(), date.size(), date) != 0)
            res.date_or_time_of_day = true;
    }

    return res;
}

/// The type of a column or of a subcolumn (`tuple.element`, `json.path`) that an identifier names, if it names one.
DataTypePtr tryGetTypeOfIdentifier(const ASTIdentifier & identifier, const ColumnsDescription & columns)
{
    const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, identifier.name());
    return column ? column->type : nullptr;
}

/** Whether nothing in the expression is a date or a time: it is made of the columns without dates and times in their
  * types, of constants and of the functions which give no date and no time of such arguments.
  * What an identifier names is not always known (an alias of the query of a projection): it can be a date then.
  */
bool isFreeOfDatesAndTimes(const ASTPtr & ast, const ColumnsDescription & columns, std::unordered_set<String> & visited_aliases)
{
    if (const auto * function = ast->as<ASTFunction>())
    {
        const String name = getCanonicalName(*function);

        /// A number, whatever its arguments are.
        if (hash_functions.contains(name))
            return true;

        if (!functions_of_numbers_and_strings.contains(name) && !functions_that_keep_values.contains(name))
            return false;
    }
    else if (isMatcherOfColumns(ast))
    {
        return false;
    }
    else if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const auto type = tryGetTypeOfIdentifier(*identifier, columns);
        if (!type || findDatesAndTimesInType(type).any())
            return false;

        /// The expression of an `ALIAS` column is converted to the type of the column, which has no dates and times.
        const auto * column = columns.tryGet(identifier->name());
        if (column && column->default_desc.kind == ColumnDefaultKind::Alias && column->default_desc.expression
            && visited_aliases.emplace(column->name).second
            && !isFreeOfDatesAndTimes(column->default_desc.expression, columns, visited_aliases))
            return false;
    }

    return std::ranges::all_of(
        ast->children, [&](const ASTPtr & child) { return !child || isFreeOfDatesAndTimes(child, columns, visited_aliases); });
}

bool mentionsColumnWithMomentWithoutTimeZone(const ASTPtr & ast, const ColumnsDescription & columns)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const auto type = tryGetTypeOfIdentifier(*identifier, columns);
        if (!type || findDatesAndTimesInType(type).moment_without_time_zone)
            return true;
    }

    return std::ranges::any_of(
        ast->children, [&](const ASTPtr & child) { return child && mentionsColumnWithMomentWithoutTimeZone(child, columns); });
}

/** The values of a column with a `DEFAULT`, `MATERIALIZED` or `ALIAS` expression are the values of the expression
  * converted to the type of the column, and this conversion is written nowhere:
  * `ts DateTime DEFAULT '2026-11-15 12:00:00'` reads the string in the time zone of the server.
  * The type of the expression is not known here, so the answer goes by what is known and is conservative.
  */
bool conversionToTypeOfColumnCanDependOnServerTimeZone(const ColumnDescription & column, const ColumnsDescription & columns)
{
    const auto & expression = column.default_desc.expression;

    /// Another column of the same type: nothing is converted.
    if (const auto * identifier = expression->as<ASTIdentifier>())
    {
        const auto type = tryGetTypeOfIdentifier(*identifier, columns);
        if (type && type->equals(*column.type))
            return false;
    }

    const auto in_type = findDatesAndTimesInType(column.type);

    /// Something becomes a moment in the time zone of the server.
    if (in_type.moment_without_time_zone)
        return true;

    /// A string is read as a date in no time zone. A number can be a number of seconds since the epoch,
    /// and a moment has its date in a time zone.
    if (in_type.date_or_time_of_day)
    {
        const auto * literal = expression->as<ASTLiteral>();
        return !literal || literal->value.getType() != Field::Types::String;
    }

    /// A moment in the time zone of the server becomes a text.
    return mentionsColumnWithMomentWithoutTimeZone(expression, columns);
}

String describeFunction(const ASTFunction & function)
{
    return fmt::format("the function {}", backQuote(function.name));
}

String describeConversionToTypeOfColumn(const ColumnDescription & column)
{
    return fmt::format("the conversion of the expression of the column {} to its type {}", backQuote(column.name), column.type->getName());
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

            if (functions_of_numbers_and_strings.contains(name))
            {
                std::unordered_set<String> visited_aliases_of_function;
                if (!isFreeOfDatesAndTimes(ast, columns, visited_aliases_of_function))
                    return fmt::format("{} of dates or times", describeFunction(*function));
            }
            else if (!functions_that_keep_values.contains(name) && !hash_functions.contains(name)
                && !isAggregateFunctionThatKeepsValues(function->name))
            {
                return describeFunction(*function);
            }
        }
        else if (const auto * apply = ast->as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
        {
            /// `COLUMNS('^time$') APPLY toDate` applies a function that is not a node of the tree to the columns
            /// that the matcher stands for. Their types are not known here, so only a function that does not look
            /// at a calendar whatever it is given is accepted. A lambda, `APPLY(x -> toDate(x))`, is a child.
            const String name = getCanonicalName(apply->func_name);
            if (!functions_that_keep_values.contains(name) && !hash_functions.contains(name)
                && !isAggregateFunctionThatKeepsValues(apply->func_name))
                return fmt::format("the function {} of APPLY", backQuote(apply->func_name));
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
                if (conversionToTypeOfColumnCanDependOnServerTimeZone(*column, columns))
                    return describeConversionToTypeOfColumn(*column);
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

std::optional<String> findDependenceOnServerTimeZone(const ASTPtr & expression, const ColumnsDescription & columns)
{
    if (!expression)
        return {};
    return Finder(columns).find(expression);
}

String findWhatDependsOnServerTimeZone(const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();

    if (const auto dependence = findDependenceOnServerTimeZone(metadata.getSortingKeyAST(), columns))
        return fmt::format("The sorting key has {}", *dependence);

    for (const auto & index : metadata.getSecondaryIndices())
    {
        if (const auto dependence = findDependenceOnServerTimeZone(index.expression_list_ast, columns))
            return fmt::format("The index {} has {}", backQuote(index.name), *dependence);
    }

    /// The data part of a projection keeps the rows that its `WHERE` has chosen and the values of all expressions
    /// of its query, so the whole query is looked at.
    for (const auto & projection : metadata.getProjections())
    {
        auto dependence = findDependenceOnServerTimeZone(projection.query_ast, columns);
        if (!dependence)
            dependence = findDependenceOnServerTimeZone(projection.where_clause_ast, columns);
        if (dependence)
            return fmt::format("The projection {} has {}", backQuote(projection.name), *dependence);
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

        if (auto dependence = findDependenceOnServerTimeZone(column.default_desc.expression, columns))
            return MissingColumnDependentOnServerTimeZone{.column = column.name, .dependence = std::move(*dependence)};

        if (conversionToTypeOfColumnCanDependOnServerTimeZone(column, columns))
            return MissingColumnDependentOnServerTimeZone{.column = column.name, .dependence = describeConversionToTypeOfColumn(column)};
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
