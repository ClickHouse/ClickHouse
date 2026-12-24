#include <Storages/MergeTree/ServerTimeZoneDependence.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnConst.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TimezoneMixin.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/ASTFunction.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>

#include <algorithm>

#include <fmt/format.h>


namespace DB
{

namespace
{

/// A moment: a value of `DateTime` or `DateTime64`, also inside another type.
struct MomentInType
{
    bool has = false;
    /// The type does not name its time zone, so the functions take the time zone of the server for it.
    bool without_time_zone = false;
};

void findMomentInType(const DataTypePtr & type, MomentInType & res)
{
    if (const auto * with_time_zone = dynamic_cast<const TimezoneMixin *>(type.get()))
    {
        res.has = true;
        res.without_time_zone |= !with_time_zone->hasExplicitTimeZone();
    }
    else if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        findMomentInType(nullable->getNestedType(), res);
    }
    else if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
    {
        findMomentInType(low_cardinality->getDictionaryType(), res);
    }
    else if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
    {
        findMomentInType(array->getNestedType(), res);
    }
    else if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & element : tuple->getElements())
            findMomentInType(element, res);
    }
    else if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
    {
        findMomentInType(map->getKeyType(), res);
        findMomentInType(map->getValueType(), res);
    }
}

/// The functions that convert a date to a number through a moment, which is the midnight of the date
/// in the time zone of the server: `dateDiff('hour', date1, date2)` counts the hours of a day with a clock shift.
bool convertsDateThroughMoment(const String & function_name)
{
    static constexpr std::string_view names[]
        = {"dateDiff", "age", "toRelativeHourNum", "toRelativeMinuteNum", "toRelativeSecondNum"};
    return std::ranges::find(names, function_name) != std::end(names);
}

/** Whether a function takes the time zone of the server. The types of its arguments and of its result tell it:
  * the function converts between a moment (`DateTime`, `DateTime64`, a number of seconds since the epoch)
  * and a calendar date or time (`Date`, a string, the parts of a date) in one direction or in the other,
  * and nothing names the time zone: neither the type of the moment, nor an argument of the function.
  */
bool functionTakesServerTimeZone(const ActionsDAG::Node & node)
{
    MomentInType moment_in_arguments;
    bool has_date = false;
    bool has_number = false;

    for (const auto * argument : node.children)
    {
        const auto type = removeNullable(removeLowCardinality(argument->result_type));

        /// An argument that names a time zone: `toYYYYMM(time, 'America/New_York')`.
        if (isString(type) && argument->column && DateLUTImpl::isSupportedTimeZoneName(argument->column->getField().safeGet<String>()))
            return false;

        findMomentInType(argument->result_type, moment_in_arguments);
        has_date |= isDateOrDate32(type);
        has_number |= isNumber(type);
    }

    const String name = node.function_base ? node.function_base->getName() : String();

    /// The number of seconds since the epoch of a moment is the same in every time zone,
    /// while a date or a string becomes a moment first, in the time zone of the server.
    if (name.starts_with("toUnixTimestamp"))
        return !moment_in_arguments.has;

    /// A function of a moment whose type does not name the time zone: `toYYYYMM(time)`, `toDate(time)`.
    if (moment_in_arguments.without_time_zone)
        return true;

    /// A moment made of something that is not one: `toDateTime(string)`, `toStartOfDay(date)`.
    MomentInType moment_in_result;
    findMomentInType(node.result_type, moment_in_result);
    if (moment_in_result.without_time_zone)
        return true;

    if (has_date && convertsDateThroughMoment(name))
        return true;

    /// A date made of a number, which is a number of seconds since the epoch if it is large: `toDate(timestamp)`.
    return isDateOrDate32(removeNullable(removeLowCardinality(node.result_type))) && has_number && !has_date && !moment_in_arguments.has;
}

/** Whether a query of a projection has a function that is not an aggregate function. The data parts of a projection
  * keep the values of all expressions of its query, and its rows are the ones that its `WHERE` has chosen,
  * so every function of the query matters. The types of their arguments are not known here, so every function is taken
  * to depend on the time zone. `tuple` is what the sorting key of the stored query is wrapped in.
  */
bool hasFunctionBesidesAggregate(const ASTPtr & ast)
{
    if (const auto * function = ast->as<ASTFunction>())
    {
        if (function->name != "tuple" && !AggregateFunctionFactory::instance().isAggregateFunctionName(function->name))
            return true;
    }

    return std::ranges::any_of(ast->children, [](const ASTPtr & child) { return child && hasFunctionBesidesAggregate(child); });
}

}

bool expressionDependsOnServerTimeZone(const ActionsDAG & actions)
{
    return std::ranges::any_of(actions.getNodes(), [](const ActionsDAG::Node & node)
    {
        return node.type == ActionsDAG::ActionType::FUNCTION && functionTakesServerTimeZone(node);
    });
}

String findWhatDependsOnServerTimeZone(const StorageInMemoryMetadata & metadata)
{
    if (metadata.hasSortingKey() && expressionDependsOnServerTimeZone(metadata.getSortingKey().expression->getActionsDAG()))
        return "The sorting key";

    for (const auto & index : metadata.getSecondaryIndices())
    {
        if (index.expression && expressionDependsOnServerTimeZone(index.expression->getActionsDAG()))
            return fmt::format("The index {}", backQuote(index.name));
    }

    for (const auto & projection : metadata.getProjections())
    {
        if ((projection.query_ast && hasFunctionBesidesAggregate(projection.query_ast))
            || (projection.where_clause_ast && hasFunctionBesidesAggregate(projection.where_clause_ast)))
            return fmt::format("The projection {}", backQuote(projection.name));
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
