#include <Processors/QueryPlan/Optimizations/projectionDayKeys.h>

#include <Columns/ColumnConst.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>

#include <algorithm>
#include <optional>
#include <string_view>

namespace DB
{

namespace
{

/// A function that has one value over a calendar day of its first argument, a `DateTime`.
struct FunctionOfDay
{
    std::string_view name;
    /// The position of the optional argument with the time zone. The arguments before it, such as the week mode,
    /// are constants as well.
    size_t time_zone_argument;
};

/// `CAST` to `Date` and to `Date32` is one more such function. `toDaysSinceYearZero` is not in the list: it takes the day in
/// another time zone than its arguments say.
constexpr FunctionOfDay functions_of_day[] = {
    {"toDate", 1},
    {"toDate32", 1},
    {"toStartOfDay", 1},
    {"toMonday", 1},
    {"toStartOfWeek", 2},
    {"toLastDayOfWeek", 2},
    {"toStartOfMonth", 1},
    {"toLastDayOfMonth", 1},
    {"toStartOfQuarter", 1},
    {"toStartOfYear", 1},
    {"toStartOfISOYear", 1},
    {"toYear", 1},
    {"toQuarter", 1},
    {"toMonth", 1},
    {"toDayOfMonth", 1},
    {"toDayOfWeek", 2},
    {"toDayOfYear", 1},
    {"toISOYear", 1},
    {"toISOWeek", 1},
    {"toWeek", 2},
    {"toYearWeek", 2},
    {"toYYYYMM", 1},
    {"toYYYYMMDD", 1},
    {"toRelativeYearNum", 1},
    {"toRelativeQuarterNum", 1},
    {"toRelativeMonthNum", 1},
    {"toRelativeWeekNum", 1},
    {"toRelativeDayNum", 1},
    {"toDaysInMonth", 1},
    {"toYearNumSinceEpoch", 1},
    {"toMonthNumSinceEpoch", 1},
};

/// A call of a function of a day.
struct FunctionOfDayCall
{
    const ActionsDAG::Node * node = nullptr;
    /// The moment whose day the function takes.
    const ActionsDAG::Node * moment = nullptr;
    /// The time zone the day is taken in.
    const DateLUTImpl * time_zone = nullptr;
    /// The number of the arguments up to the time zone: the moment and the constants after it, such as the week mode.
    size_t arguments_before_time_zone = 1;
    bool is_cast = false;
};

std::optional<FunctionOfDayCall> tryGetFunctionOfDayCall(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.empty())
        return {};

    /// The moment is the first argument, and the other arguments are constants.
    const auto * moment = node.children.front();
    if (moment->column || !isDateTime(moment->result_type))
        return {};

    if (!std::all_of(node.children.begin() + 1, node.children.end(), [](const auto * child) { return child->column != nullptr; }))
        return {};

    FunctionOfDayCall call{.node = &node, .moment = moment};
    const auto & moment_time_zone = assert_cast<const DataTypeDateTime &>(*moment->result_type).getTimeZone();
    const auto name = node.function_base->getName();

    if (name == "CAST" || name == "_CAST")
    {
        /// A cast of a `DateTime` to a date takes the day in the time zone of the `DateTime`.
        if (node.children.size() != 2 || !isDateOrDate32(node.result_type))
            return {};

        call.time_zone = &moment_time_zone;
        call.is_cast = true;
        return call;
    }

    const auto * function = std::ranges::find(functions_of_day, name, &FunctionOfDay::name);
    if (function == std::end(functions_of_day) || node.children.size() > function->time_zone_argument + 1)
        return {};

    call.arguments_before_time_zone = std::min(node.children.size(), function->time_zone_argument);

    if (node.children.size() == function->time_zone_argument + 1)
    {
        const auto * time_zone_column = checkAndGetColumnConstStringOrFixedString(node.children.back()->column.get());
        if (!time_zone_column)
            return {};

        const auto time_zone_name = time_zone_column->getValue<String>();
        if (time_zone_name.empty())
            return {};

        call.time_zone = &DateLUT::instance(time_zone_name);
    }
    else
        call.time_zone = &moment_time_zone;

    return call;
}

/// Whether distinct days give distinct values of the function, so that a key with this function has a group per day.
bool isDayKey(const FunctionOfDayCall & call)
{
    if (call.is_cast)
        return true;

    const auto name = call.node->function_base->getName();
    return name == "toStartOfDay" || name == "toDate" || name == "toDate32";
}

/// A key of a projection that is the day of a moment.
struct DayKey
{
    /// The key under the name of the column of the projection.
    const ActionsDAG::Node * key = nullptr;
    FunctionOfDayCall call;
};

/// Adds to `dag` the node that computes the function from the key that `key_input` reads.
/// Returns nullptr if the function of the key has another type than the function of the moment.
const ActionsDAG::Node * addFunctionOfKey(
    ActionsDAG & dag, const FunctionOfDayCall & call, const ActionsDAG::Node & key_input, const ContextPtr & context)
{
    const auto & node = *call.node;

    auto add_constant = [&](const ActionsDAG::Node & constant)
    {
        return &dag.addColumn(constant.column, constant.result_type, constant.result_name);
    };

    const ActionsDAG::Node * res = nullptr;
    if (isDateTime(key_input.result_type))
    {
        /// The key is the start of the day, a moment of the same day, so the function itself is applied to it.
        /// The type of the key can name the time zone in another way than the type of the moment does.
        const auto * start_of_day = &key_input;
        if (start_of_day->result_type->getName() != call.moment->result_type->getName())
            start_of_day = &dag.addCast(*start_of_day, call.moment->result_type, {}, context);

        ActionsDAG::NodeRawConstPtrs children{start_of_day};
        for (size_t i = 1; i < node.children.size(); ++i)
            children.push_back(add_constant(*node.children[i]));

        res = &dag.addFunction(node.function_base, std::move(children), node.result_name);
    }
    else if (call.is_cast)
    {
        res = &dag.addCast(key_input, node.result_type, node.result_name, context);
    }
    else
    {
        /// The key is the date. A function of a date does not need a time zone and, if it returns a date, does not
        /// accept one. Only the start of the day needs it, and it is the time zone of the type of the result.
        ActionsDAG::NodeRawConstPtrs children{&key_input};
        for (size_t i = 1; i < call.arguments_before_time_zone; ++i)
            children.push_back(add_constant(*node.children[i]));

        const auto * date_time = typeid_cast<const DataTypeDateTime *>(node.result_type.get());
        if (date_time && date_time->hasExplicitTimeZone())
        {
            const auto & time_zone_name = date_time->getTimeZone().getTimeZone();
            auto type = std::make_shared<DataTypeString>();
            ColumnConstPtr column = type->createColumnConst(0, time_zone_name);
            children.push_back(&dag.addColumn(std::move(column), std::move(type), "'" + time_zone_name + "'"));
        }

        auto function = FunctionFactory::instance().get(node.function_base->getName(), context);
        res = &dag.addFunction(function, std::move(children), node.result_name);
    }

    /// `equals` does not compare the time zones.
    if (!res->result_type->equals(*node.result_type) || res->result_type->getName() != node.result_type->getName())
        return nullptr;

    return res;
}

/// The value of the function for the zero moment.
ColumnWithTypeAndName evaluateOnZeroMoment(const FunctionOfDayCall & call)
{
    const auto & moment = *call.moment;

    ActionsDAG::IntermediateExecutionResult values;
    values.emplace(&moment, ColumnWithTypeAndName(moment.result_type->createColumnConstWithDefaultValue(1), moment.result_type, moment.result_name));

    /// A constant argument can be a function of a column, such as `toTypeName(x)`: its value is known, and the column is not.
    for (size_t i = 1; i < call.node->children.size(); ++i)
    {
        const auto & argument = *call.node->children[i];
        values.emplace(&argument, ColumnWithTypeAndName(argument.column->cloneResized(1), argument.result_type, argument.result_name));
    }

    return ActionsDAG::evaluatePartialResult(values, {call.node}, /*input_rows_count=*/ 1, {.throw_on_error = true}).front();
}

/// Whether the function of the zero moment has the same value when it is computed from the key.
///
/// The functions of a day differ from each other only in what they do with the moments before the first midnight
/// of 1970 in the time zone, which are in the day of the zero moment or do not exist: `toStartOfDay` gives the next
/// midnight for them, `toDate` gives 1970-01-01, and `toYear` gives 1969 to the west of UTC. For every other moment,
/// a function computed from the key is the function of the moment.
bool agreeOnZeroMoment(
    const FunctionOfDayCall & call, const DayKey & day_key, const ActionsDAG::Node & key_input, const ActionsDAG::Node & function_of_key)
{
    const auto function_of_moment = evaluateOnZeroMoment(call);

    ActionsDAG::IntermediateExecutionResult values;
    values.emplace(&key_input, evaluateOnZeroMoment(day_key.call));
    const auto function_of_key_value
        = ActionsDAG::evaluatePartialResult(values, {&function_of_key}, /*input_rows_count=*/ 1, {.throw_on_error = true}).front();

    /// A value is not known if a type in the expressions is not the type its function was resolved for.
    if (!function_of_moment.column || !function_of_key_value.column)
        return false;

    const auto lhs = function_of_moment.column->convertToFullColumnIfConst();
    const auto rhs = function_of_key_value.column->convertToFullColumnIfConst();
    return lhs->compareAt(0, 0, *rhs, /*nan_direction_hint=*/ 1) == 0;
}

}

FunctionsOfDayFromKeys computeFunctionsOfDayFromKeys(
    const ActionsDAG & query_dag,
    const MatchedTrees::Matches & matches,
    const ActionsDAG::NodeRawConstPtrs & keys,
    const ContextPtr & context)
{
    FunctionsOfDayFromKeys res;

    VectorWithMemoryTracking<DayKey> day_keys;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> key_nodes;
    for (const auto * key : keys)
    {
        const auto * key_node = skipAliases(key);
        key_nodes.insert(key_node);

        if (auto call = tryGetFunctionOfDayCall(*key_node); call && isDayKey(*call))
            day_keys.push_back({.key = key, .call = *call});
    }

    if (day_keys.empty())
        return res;

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> key_inputs;

    for (const auto & node : query_dag.getNodes())
    {
        const auto call = tryGetFunctionOfDayCall(node);
        if (!call)
            continue;

        /// The function itself is a key of the projection.
        if (auto match = matches.find(&node);
            match != matches.end() && !match->second.monotonicity && key_nodes.contains(match->second.node))
            continue;

        auto moment_match = matches.find(call->moment);
        if (moment_match == matches.end() || !moment_match->second.node || moment_match->second.monotonicity)
            continue;

        for (const auto & day_key : day_keys)
        {
            /// The key has to be the day of the same moment in the same time zone.
            if (skipAliases(day_key.call.moment) != moment_match->second.node || day_key.call.time_zone != call->time_zone)
                continue;

            auto & key_input = key_inputs[day_key.key];
            if (!key_input)
            {
                key_input = &res.dag.addInput(day_key.key->result_name, day_key.key->result_type);
                res.inputs.emplace(key_input, day_key.key);
            }

            const auto * function_of_key = addFunctionOfKey(res.dag, *call, *key_input, context);
            if (!function_of_key || !agreeOnZeroMoment(*call, day_key, *key_input, *function_of_key))
                continue;

            res.substitutions.emplace(&node, function_of_key);
            break;
        }
    }

    return res;
}

}
