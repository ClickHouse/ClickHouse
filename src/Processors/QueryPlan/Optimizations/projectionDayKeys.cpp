#include <Processors/QueryPlan/Optimizations/projectionDayKeys.h>

#include <Columns/ColumnConst.h>
#include <Interpreters/Context.h>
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
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Storages/VirtualColumnUtils.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <string_view>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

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
    /// Whether the expression names the time zone, in an argument or in a type. Otherwise it is the time zone of the session
    /// that computes the expression.
    bool time_zone_is_explicit = false;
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
    const auto & moment_type = assert_cast<const DataTypeDateTime &>(*moment->result_type);
    const auto & moment_time_zone = moment_type.getTimeZone();
    const auto name = node.function_base->getName();

    if (name == "CAST" || name == "_CAST")
    {
        /// A cast of a `DateTime` to a date takes the day in the time zone of the `DateTime`.
        if (node.children.size() != 2 || !isDateOrDate32(node.result_type))
            return {};

        call.time_zone = &moment_time_zone;
        call.time_zone_is_explicit = moment_type.hasExplicitTimeZone();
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
        call.time_zone_is_explicit = true;
    }
    else
    {
        call.time_zone = &moment_time_zone;
        call.time_zone_is_explicit = moment_type.hasExplicitTimeZone();
    }

    /// A function that returns a `DateTime`, such as `toStartOfDay`, takes the day in the time zone of its result. Without an
    /// argument with the time zone, it is the time zone of the session when the type of the moment does not name one, and it
    /// can differ from the time zone bound to the moment, in which `toDate` takes the day.
    if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(node.result_type.get()))
    {
        call.time_zone = &date_time->getTimeZone();
        call.time_zone_is_explicit = date_time->hasExplicitTimeZone();
    }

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

/// Whether a key gives the same values whatever the session that computes it is.
///
/// A key of a projection is computed with the settings of the `INSERT`, and the projection is analyzed with the settings of the
/// query, and nothing tells what the settings of the `INSERT` were. So a key is taken for other functions of the day only if
/// its value cannot depend on them:
/// - the moment is a column, and not an expression, which can depend on settings, such as a cast of a `String` on
///   `cast_string_to_date_time_mode`;
/// - the expression names the time zone, in an argument or in the type of the column, instead of taking the time zone of the
///   session;
/// - the expression is deterministic: an argument with the time zone can be a constant folded from a function such as
///   `currentDatabase`, whose value in the query is not the one of the `INSERT`.
/// - the other arguments, such as the time zone, are literals: a constant computed from deterministic functions can still
///   depend on settings, as `toTypeName(toStartOfDay(toDateTime64(t, 3, 'UTC')))` does on
///   `enable_extended_results_for_datetime_functions`. A constant that refers to a column is a function in the actions with
///   a folded value, and it is rejected here. A constant folded from constants only is a column in the actions, and the
///   actions do not tell it from a literal, so the caller does not use the day keys of a projection whose keys have such
///   constants in the query tree.
bool isStableAcrossSessions(const FunctionOfDayCall & call)
{
    if (!call.time_zone_is_explicit || skipAliases(call.moment)->type != ActionsDAG::ActionType::INPUT)
        return false;

    for (const auto * argument : call.node->children)
        if (argument != call.moment && skipAliases(argument)->type != ActionsDAG::ActionType::COLUMN)
            return false;

    return VirtualColumnUtils::isDeterministic(call.node);
}

/// A key of a projection that is the day of a moment.
struct DayKey
{
    /// The key under the name of the column of the projection.
    const ActionsDAG::Node * key = nullptr;
    FunctionOfDayCall call;
};

/// A comparison of a moment with a constant, such as `t >= '2024-03-01 00:00:00'`.
struct ComparisonWithMoment
{
    const ActionsDAG::Node * node = nullptr;
    const ActionsDAG::Node * moment = nullptr;
    /// The moment where the comparison is expected to change its value.
    UInt32 threshold = 0;
    /// The comparison is expected to be true starting from the threshold, as `t >= c` is, and not before it, as `t < c` is.
    bool from_threshold = false;
};

/// The moment that a constant is expected to stand for in a comparison with a `DateTime` of the time zone.
std::optional<Int64> tryGetMomentOfConstant(const ActionsDAG::Node & constant, const DateLUTImpl & time_zone)
{
    Field value;
    constant.column->get(0, value);
    if (value.isNull())
        return {};

    const WhichDataType which(constant.result_type);
    if (which.isDateTime())
        return static_cast<Int64>(value.safeGet<UInt64>());

    if (which.isDate())
        return static_cast<Int64>(time_zone.fromDayNum(DayNum(static_cast<UInt16>(value.safeGet<UInt64>()))));

    if (which.isString())
    {
        ReadBufferFromString in(value.safeGet<String>());
        time_t moment = 0;
        if (tryReadDateTimeText(moment, in, time_zone, nullptr, nullptr, /*saturate_on_overflow=*/ false) && in.eof())
            return static_cast<Int64>(moment);
    }

    return {};
}

std::optional<ComparisonWithMoment> tryGetComparisonWithMoment(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.size() != 2)
        return {};

    /// Whether the left argument is on the greater side, and whether the sides can be equal.
    bool left_is_greater = false;
    bool or_equals = false;
    const auto name = node.function_base->getName();
    if (name == "greaterOrEquals")
    {
        left_is_greater = true;
        or_equals = true;
    }
    else if (name == "greater")
        left_is_greater = true;
    else if (name == "lessOrEquals")
        or_equals = true;
    else if (name != "less")
        return {};

    const auto * moment = node.children[0];
    const auto * constant = node.children[1];
    bool moment_is_greater = left_is_greater;
    if (moment->column)
    {
        /// The constant is on the left: `c < t` is `t > c`.
        std::swap(moment, constant);
        moment_is_greater = !left_is_greater;
    }

    if (moment->column || !constant->column || !isDateTime(moment->result_type))
        return {};

    const auto & time_zone = assert_cast<const DataTypeDateTime &>(*moment->result_type).getTimeZone();
    const auto moment_of_constant = tryGetMomentOfConstant(*constant, time_zone);
    if (!moment_of_constant)
        return {};

    /// A `DateTime` is a whole number of seconds: `t > c` is `t >= c + 1`, and `t <= c` is `t < c + 1`.
    const Int64 threshold = *moment_of_constant + (moment_is_greater != or_equals ? 1 : 0);
    if (threshold <= 0 || threshold > std::numeric_limits<UInt32>::max())
        return {};

    return ComparisonWithMoment{
        .node = &node, .moment = moment, .threshold = static_cast<UInt32>(threshold), .from_threshold = moment_is_greater};
}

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
            auto type = make_intrusive<DataTypeString>();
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

/// The value of a function for the given values of its arguments.
///
/// With `date_time_overflow_behavior = 'throw'`, a function of a date can throw on a value out of the range of its type, such as
/// `toDate` on the day before 1970-01-01, where the function of the moment returns a value. Then the two functions do not
/// agree, and the value is reported as not known instead of failing the query, which can have nothing to do with that moment.
ColumnWithTypeAndName evaluateOrUnknown(ActionsDAG::IntermediateExecutionResult & values, const ActionsDAG::Node & function)
{
    try
    {
        return ActionsDAG::evaluatePartialResult(values, {&function}, /*input_rows_count=*/ 1, {.throw_on_error = true}).front();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE)
            throw;
        return {nullptr, function.result_type, function.result_name};
    }
}

/// The value of a function of a moment and of constants for the given moment.
ColumnWithTypeAndName evaluateOnMoment(const ActionsDAG::Node & function, const ActionsDAG::Node & moment, UInt32 value)
{
    ActionsDAG::IntermediateExecutionResult values;
    values.emplace(
        &moment,
        ColumnWithTypeAndName(moment.result_type->createColumnConst(1, Field(static_cast<UInt64>(value))), moment.result_type, moment.result_name));

    /// A constant argument can be a function of a column, such as `toTypeName(x)`: its value is known, and the column is not.
    for (const auto * argument : function.children)
        if (argument != &moment)
            values.emplace(argument, ColumnWithTypeAndName(argument->column->cloneResized(1), argument->result_type, argument->result_name));

    return evaluateOrUnknown(values, function);
}

/// The value of a function of a key for the key of the given moment.
ColumnWithTypeAndName evaluateOnKeyOfMoment(
    const ActionsDAG::Node & function_of_key, const ActionsDAG::Node & key_input, const DayKey & day_key, UInt32 value)
{
    auto key = evaluateOnMoment(*day_key.call.node, *day_key.call.moment, value);
    if (!key.column)
        return {nullptr, function_of_key.result_type, function_of_key.result_name};

    ActionsDAG::IntermediateExecutionResult values;
    values.emplace(&key_input, std::move(key));
    return evaluateOrUnknown(values, function_of_key);
}

bool haveSameValue(const ColumnWithTypeAndName & lhs, const ColumnWithTypeAndName & rhs)
{
    /// A value is not known if a type in the expressions is not the type its function was resolved for.
    if (!lhs.column || !rhs.column)
        return false;

    const auto lhs_column = lhs.column->convertToFullColumnIfConst();
    const auto rhs_column = rhs.column->convertToFullColumnIfConst();
    return lhs_column->compareAt(0, 0, *rhs_column, /*nan_direction_hint=*/ 1) == 0;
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
    return haveSameValue(
        evaluateOnMoment(*call.node, *call.moment, 0), evaluateOnKeyOfMoment(function_of_key, key_input, day_key, 0));
}

/// Adds to `dag` the comparison of the key with the key of the threshold: `t >= c` as `key(t) >= key(c)`, `t < c` as
/// `key(t) < key(c)`. Returns nullptr if it cannot be built.
const ActionsDAG::Node * addComparisonOfKey(
    ActionsDAG & dag,
    const ComparisonWithMoment & comparison,
    const DayKey & day_key,
    const ActionsDAG::Node & key_input,
    const ContextPtr & context)
{
    const auto & key_call = *day_key.call.node;
    auto key_of_threshold = evaluateOnMoment(key_call, *day_key.call.moment, comparison.threshold);
    if (!key_of_threshold.column)
        return nullptr;

    const auto & key_of_threshold_node = dag.addColumn(
        ColumnConst::create(key_of_threshold.column->convertToFullColumnIfConst(), 1),
        key_of_threshold.type,
        fmt::format("{}({})", key_call.function_base->getName(), comparison.threshold));

    auto function = FunctionFactory::instance().get(comparison.from_threshold ? "greaterOrEquals" : "less", context);
    const auto & res = dag.addFunction(function, {&key_input, &key_of_threshold_node}, comparison.node->result_name);

    const auto & expected_type = *comparison.node->result_type;
    if (!res.result_type->equals(expected_type) || res.result_type->getName() != expected_type.getName())
        return nullptr;

    return &res;
}

/// Whether the comparison of the moment and the comparison of the key have the same value for every moment.
///
/// A day key does not decrease when the moment grows. So if the comparison of the moment changes its value on the
/// threshold, and the comparison of the key has the same values on the threshold and on the moment before it, then
/// the threshold is the first moment of its key, and both comparisons tell the moments before the threshold from the
/// other ones. It is so when the threshold is the start of a day in the time zone of the key. It is not so for the
/// first midnight of 1970 in the time zone: the moments before it have the same key.
bool agreeAroundThreshold(
    const ComparisonWithMoment & comparison, const DayKey & day_key, const ActionsDAG::Node & key_input, const ActionsDAG::Node & comparison_of_key)
{
    const auto before = evaluateOnMoment(*comparison.node, *comparison.moment, comparison.threshold - 1);
    const auto after = evaluateOnMoment(*comparison.node, *comparison.moment, comparison.threshold);
    if (!before.column || !after.column || haveSameValue(before, after))
        return false;

    return haveSameValue(before, evaluateOnKeyOfMoment(comparison_of_key, key_input, day_key, comparison.threshold - 1))
        && haveSameValue(after, evaluateOnKeyOfMoment(comparison_of_key, key_input, day_key, comparison.threshold));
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

        if (auto call = tryGetFunctionOfDayCall(*key_node); call && isDayKey(*call) && isStableAcrossSessions(*call))
            day_keys.push_back({.key = key, .call = *call});
    }

    if (day_keys.empty())
        return res;

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> key_inputs;

    for (const auto & node : query_dag.getNodes())
    {
        const auto call = tryGetFunctionOfDayCall(node);
        const auto comparison = call ? std::nullopt : tryGetComparisonWithMoment(node);
        if (!call && !comparison)
            continue;

        /// The function itself is a key of the projection.
        if (auto match = matches.find(&node);
            match != matches.end() && !match->second.monotonicity && key_nodes.contains(match->second.node))
            continue;

        const auto * moment = call ? call->moment : comparison->moment;
        auto moment_match = matches.find(moment);
        if (moment_match == matches.end() || !moment_match->second.node || moment_match->second.monotonicity)
            continue;

        for (const auto & day_key : day_keys)
        {
            /// The key has to be the day of the same moment. A function takes the day in a time zone, and the key has to
            /// take it in the same one. A comparison does not have a time zone: only its threshold matters.
            if (skipAliases(day_key.call.moment) != moment_match->second.node)
                continue;

            if (call && day_key.call.time_zone != call->time_zone)
                continue;

            auto & key_input = key_inputs[day_key.key];
            if (!key_input)
            {
                key_input = &res.dag.addInput(day_key.key->result_name, day_key.key->result_type);
                res.inputs.emplace(key_input, day_key.key);
            }

            const ActionsDAG::Node * function_of_key = nullptr;
            if (call)
            {
                function_of_key = addFunctionOfKey(res.dag, *call, *key_input, context);
                if (!function_of_key || !agreeOnZeroMoment(*call, day_key, *key_input, *function_of_key))
                    continue;
            }
            else
            {
                function_of_key = addComparisonOfKey(res.dag, *comparison, day_key, *key_input, context);
                if (!function_of_key || !agreeAroundThreshold(*comparison, day_key, *key_input, *function_of_key))
                    continue;
            }

            res.substitutions.emplace(&node, function_of_key);
            break;
        }
    }

    return res;
}

}
