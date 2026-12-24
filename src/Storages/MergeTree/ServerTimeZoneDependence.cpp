#include <Storages/MergeTree/ServerTimeZoneDependence.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/IAggregateFunctionCombinator.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TimezoneMixin.h>
#include <Functions/FunctionFactory.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>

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

/// What a type has of dates and times, also inside a composite type.
struct DatesAndTimesInType
{
    bool date = false;
    /// A `DateTime` or a `DateTime64` that does not name its time zone.
    bool moment_without_time_zone = false;
};

void findDatesAndTimesInType(const DataTypePtr & type, DatesAndTimesInType & res)
{
    if (const auto * with_time_zone = dynamic_cast<const TimezoneMixin *>(type.get()))
    {
        res.moment_without_time_zone |= !with_time_zone->hasExplicitTimeZone();
    }
    else if (isDateOrDate32(type))
    {
        res.date = true;
    }
    else if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        findDatesAndTimesInType(nullable->getNestedType(), res);
    }
    else if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
    {
        findDatesAndTimesInType(low_cardinality->getDictionaryType(), res);
    }
    else if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
    {
        findDatesAndTimesInType(array->getNestedType(), res);
    }
    else if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & element : tuple->getElements())
            findDatesAndTimesInType(element, res);
    }
    else if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
    {
        findDatesAndTimesInType(map->getKeyType(), res);
        findDatesAndTimesInType(map->getValueType(), res);
    }
}

bool mentionsColumnWithMomentWithoutTimeZone(const ASTPtr & ast, const ColumnsDescription & columns)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        if (const auto * column = columns.tryGet(identifier->name()))
        {
            DatesAndTimesInType in_type;
            findDatesAndTimesInType(column->type, in_type);
            if (in_type.moment_without_time_zone)
                return true;
        }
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
        const auto * source = columns.tryGet(identifier->name());
        if (source && source->type->equals(*column.type))
            return false;
    }

    DatesAndTimesInType in_type;
    findDatesAndTimesInType(column.type, in_type);

    /// Something becomes a moment in the time zone of the server.
    if (in_type.moment_without_time_zone)
        return true;

    /// A string is read as a date in no time zone. A number can be a number of seconds since the epoch,
    /// and a moment has its date in a time zone.
    if (in_type.date)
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

            if (!functions_without_calendar.contains(name) && !isAggregateFunctionWithoutCalendar(function->name))
                return describeFunction(*function);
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
