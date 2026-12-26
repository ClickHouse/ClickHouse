#include <Processors/QueryPlan/Optimizations/projectionTimeKeys.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/IntervalKind.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeInterval.h>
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

#include <Poco/String.h>
#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{

constexpr UInt32 seconds_of_day = 86400;

/// A function that has one value over a calendar day of its first argument, a `DateTime`.
struct FunctionOfDay
{
    std::string_view name;
    /// The position of the optional argument with the time zone. The arguments before it, such as the week mode,
    /// are constants as well.
    size_t time_zone_argument;
};

/// `CAST` to `Date` and to `Date32` is one more such function, and so are `toStartOfInterval` and `dateTrunc` with a unit
/// that is not shorter than a day. `toDaysSinceYearZero` is not in the list: it takes the day in another time zone than
/// its arguments say.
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

/// A function that has one value over a part of a calendar day of its first argument, a `DateTime`. The optional second
/// argument is the time zone.
struct FunctionOfPartOfDay
{
    std::string_view name;
    /// The length of the part in seconds.
    UInt32 seconds;
    /// The function returns the first moment of the part.
    bool returns_start;
};

/// `toStartOfInterval` and `dateTrunc` with a unit shorter than a day are such functions as well. `toRelativeHourNum` and
/// `toRelativeMinuteNum` are not in the list: they count the hours and the minutes from the epoch with the offset that the
/// time zone had at the epoch, so their parts do not follow the clock of a time zone that has changed the minutes of its offset.
constexpr FunctionOfPartOfDay functions_of_part_of_day[] = {
    {"toStartOfMinute", 60, true},
    {"toStartOfFiveMinutes", 300, true},
    {"toStartOfTenMinutes", 600, true},
    {"toStartOfFifteenMinutes", 900, true},
    {"timeSlot", 1800, true},
    {"toStartOfHour", 3600, true},
    {"toMinute", 60, false},
    {"toHour", 3600, false},
};

/// A call of a function of time: a function of a day or of a part of a day.
struct FunctionOfTimeCall
{
    const ActionsDAG::Node * node = nullptr;
    /// The moment whose day or part of the day the function takes.
    const ActionsDAG::Node * moment = nullptr;
    /// The position of the moment among the arguments. The other arguments are constants.
    size_t moment_argument = 0;
    /// The time zone the day is taken in.
    const DateLUTImpl * time_zone = nullptr;
    /// The time zone is named by an argument or by a type. Otherwise it is the default time zone, which is the time
    /// zone of the session when the query is planned, and was not necessarily the same when the parts were written.
    bool has_explicit_time_zone = false;
    /// The number of the arguments up to the time zone: the moment and the constants, such as the week mode.
    size_t arguments_before_time_zone = 1;
    bool is_cast = false;
    /// The length of the part of the day in seconds. Zero for a function of a day.
    UInt32 seconds_of_part = 0;
    /// The function of a part of a day returns the first moment of the part.
    bool returns_start_of_part = false;

    [[nodiscard]] bool isFunctionOfDay() const { return seconds_of_part == 0; }
};

/// Sets what a function that rounds a moment down to a number of intervals, such as `toStartOfInterval`, is a function of.
bool trySetIntervals(FunctionOfTimeCall & call, IntervalKind kind, Int64 number)
{
    if (number <= 0)
        return false;

    UInt32 seconds_of_interval = 0;
    switch (kind.getKind())
    {
        case IntervalKind::Kind::Second:
            seconds_of_interval = 1;
            break;
        case IntervalKind::Kind::Minute:
            seconds_of_interval = 60;
            break;
        case IntervalKind::Kind::Hour:
            seconds_of_interval = 3600;
            break;
        case IntervalKind::Kind::Day:
        case IntervalKind::Kind::Week:
        case IntervalKind::Kind::Month:
        case IntervalKind::Kind::Quarter:
        case IntervalKind::Kind::Year:
            /// A function of a day.
            return true;
        default:
            /// A `DateTime` does not have parts of a second.
            return false;
    }

    /// A part of a day is shorter than the day.
    if (static_cast<UInt64>(number) >= seconds_of_day / seconds_of_interval)
        return false;

    call.seconds_of_part = static_cast<UInt32>(number) * seconds_of_interval;
    call.returns_start_of_part = true;
    return true;
}

std::optional<FunctionOfTimeCall> tryGetFunctionOfTimeCall(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION)
        return {};

    const auto name = node.function_base->getName();

    /// The moment is the first argument of every function but `dateTrunc`, and the other arguments are constants.
    FunctionOfTimeCall call{.node = &node, .moment_argument = name == "dateTrunc" ? 1u : 0u};
    if (node.children.size() <= call.moment_argument)
        return {};

    call.moment = node.children[call.moment_argument];
    if (call.moment->column || !isDateTime(call.moment->result_type))
        return {};

    for (size_t i = 0; i < node.children.size(); ++i)
        if (i != call.moment_argument && !node.children[i]->column)
            return {};

    const auto & moment_type = assert_cast<const DataTypeDateTime &>(*call.moment->result_type);
    call.time_zone = &moment_type.getTimeZone();
    call.has_explicit_time_zone = moment_type.hasExplicitTimeZone();

    if (name == "CAST" || name == "_CAST")
    {
        /// A cast of a `DateTime` to a date takes the day in the time zone of the `DateTime`.
        if (node.children.size() != 2 || !isDateOrDate32(node.result_type))
            return {};

        call.is_cast = true;
        return call;
    }

    size_t time_zone_argument = 0;
    /// `toStartOfInterval` and `dateTrunc`, which calls it, take the time zone from the arguments, as `toDate` does, and not
    /// from the type of the result.
    bool takes_time_zone_from_arguments = false;
    if (name == "toStartOfInterval")
    {
        /// `toStartOfInterval(t, INTERVAL 15 MINUTE[, time_zone])`. With an origin, the intervals are not counted from a midnight.
        const auto * interval_type = node.children.size() < 2 ? nullptr : typeid_cast<const DataTypeInterval *>(node.children[1]->result_type.get());
        if (!interval_type || !trySetIntervals(call, interval_type->getKind(), node.children[1]->column->getInt(0)))
            return {};

        time_zone_argument = 2;
        takes_time_zone_from_arguments = true;
    }
    else if (name == "dateTrunc")
    {
        /// `dateTrunc('hour', t[, time_zone])`.
        const auto * unit_column = checkAndGetColumnConstStringOrFixedString(node.children[0]->column.get());
        IntervalKind kind;
        if (!unit_column || !IntervalKind::tryParseString(Poco::toLower(unit_column->getValue<String>()), kind) || !trySetIntervals(call, kind, 1))
            return {};

        time_zone_argument = 2;
        takes_time_zone_from_arguments = true;
    }
    else if (const auto * function_of_day = std::ranges::find(functions_of_day, name, &FunctionOfDay::name);
        function_of_day != std::end(functions_of_day))
    {
        time_zone_argument = function_of_day->time_zone_argument;
    }
    else if (const auto * function_of_part = std::ranges::find(functions_of_part_of_day, name, &FunctionOfPartOfDay::name);
        function_of_part != std::end(functions_of_part_of_day))
    {
        call.seconds_of_part = function_of_part->seconds;
        call.returns_start_of_part = function_of_part->returns_start;
        time_zone_argument = 1;
    }
    else
        return {};

    if (node.children.size() > time_zone_argument + 1)
        return {};

    call.arguments_before_time_zone = std::min(node.children.size(), time_zone_argument);

    if (node.children.size() == time_zone_argument + 1)
    {
        const auto * time_zone_column = checkAndGetColumnConstStringOrFixedString(node.children.back()->column.get());
        if (!time_zone_column)
            return {};

        const auto time_zone_name = time_zone_column->getValue<String>();
        if (time_zone_name.empty())
            return {};

        call.time_zone = &DateLUT::instance(time_zone_name);
        call.has_explicit_time_zone = true;
    }

    /// Another function that returns a `DateTime`, such as `toStartOfDay`, takes the day in the time zone of its result.
    /// Without an argument with the time zone, it is the time zone of the session when the type of the moment does not name
    /// one, and it can differ from the time zone bound to the moment, in which `toDate` takes the day.
    if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(node.result_type.get()); date_time && !takes_time_zone_from_arguments)
    {
        call.time_zone = &date_time->getTimeZone();
        call.has_explicit_time_zone = date_time->hasExplicitTimeZone();
    }

    return call;
}

/// The settings of the `INSERT` that computed the key are unknown. Even when the query uses the server time zone,
/// the `INSERT` could have used another one. A cast of a string can also depend on `cast_string_to_date_time_mode`.
/// Require a column and an explicit time zone. A constant computed over a column stays a function in the actions.
/// The caller checks the query tree for constants folded into literals before the actions were built.
bool isStableAcrossSessions(const FunctionOfTimeCall & call)
{
    if (!call.has_explicit_time_zone || skipAliases(call.moment)->type != ActionsDAG::ActionType::INPUT)
        return false;

    for (const auto * argument : call.node->children)
        if (argument != call.moment && skipAliases(argument)->type != ActionsDAG::ActionType::COLUMN)
            return false;

    return VirtualColumnUtils::isDeterministic(call.node);
}

/// Whether distinct days give distinct values of the function, so that a key with this function has a group per day.
bool isDayKey(const FunctionOfTimeCall & call)
{
    if (call.is_cast)
        return true;

    const auto name = call.node->function_base->getName();
    return name == "toStartOfDay" || name == "toDate" || name == "toDate32";
}

/// Whether the function says that it does not decrease when the moment grows.
bool saysItDoesNotDecrease(const FunctionOfTimeCall & call)
{
    /// A cast of a `DateTime` to a date is `toDate`.
    if (call.is_cast)
        return true;

    const auto & function = *call.node->function_base;
    if (!function.hasInformationAboutMonotonicity())
        return false;

    const auto monotonicity = function.getMonotonicityForRange(
        *call.moment->result_type, Field(static_cast<UInt64>(0)), Field(static_cast<UInt64>(std::numeric_limits<UInt32>::max())));

    return monotonicity.is_monotonic && monotonicity.is_positive;
}

/// A key of a projection that is a function of time.
struct KeyOfTime
{
    /// The key under the name of the column of the projection.
    const ActionsDAG::Node * key = nullptr;
    FunctionOfTimeCall call;
    /// The key has a group per day.
    bool is_day = false;
    /// The key is a day or a moment of the day or of the part of the day that it is a function of, so that a function of
    /// the moment can be computed from the key.
    bool is_day_or_moment = false;
    /// The function of the key says that it does not decrease when the moment grows.
    bool is_non_decreasing = false;
    /// Whether the key was seen not to decrease on the moments where it could. Not known until it is checked.
    std::optional<bool> was_seen_not_to_decrease;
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
    ActionsDAG & dag, const FunctionOfTimeCall & call, const ActionsDAG::Node & key_input, const ContextPtr & context)
{
    const auto & node = *call.node;

    auto add_constant = [&](const ActionsDAG::Node & constant)
    {
        return &dag.addColumn(constant.column, constant.result_type, constant.result_name);
    };

    const ActionsDAG::Node * res = nullptr;
    if (isDateTime(key_input.result_type))
    {
        /// The key is a moment of the same day or of the same part of it, so the function itself is applied to it.
        /// The type of the key can name the time zone in another way than the type of the moment does.
        const auto * moment_of_key = &key_input;
        if (moment_of_key->result_type->getName() != call.moment->result_type->getName())
            moment_of_key = &dag.addCast(*moment_of_key, call.moment->result_type, {}, context);

        ActionsDAG::NodeRawConstPtrs children;
        children.reserve(node.children.size());
        for (size_t i = 0; i < node.children.size(); ++i)
            children.push_back(i == call.moment_argument ? moment_of_key : add_constant(*node.children[i]));

        res = &dag.addFunction(node.function_base, std::move(children), node.result_name);
    }
    else if (call.is_cast)
    {
        res = &dag.addCast(key_input, node.result_type, node.result_name, context);
    }
    else
    {
        /// The key is a date. A function of a date does not need a time zone and, if it returns a date, does not
        /// accept one. Only the start of the day needs it, and it is the time zone of the type of the result.
        ActionsDAG::NodeRawConstPtrs children;
        children.reserve(node.children.size());
        for (size_t i = 0; i < call.arguments_before_time_zone; ++i)
            children.push_back(i == call.moment_argument ? &key_input : add_constant(*node.children[i]));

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

/// The values of nodes for the given values of the nodes they depend on, such as the moment or the key.
using ValuesOfNodes = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, ColumnWithTypeAndName>;

/// The values of a node in `rows` rows. Every input that the node depends on must have its values in `values`.
///
/// With `date_time_overflow_behavior = 'throw'`, a function of a date can throw on a value out of the range of its type, such as
/// `toDate` on the day before 1970-01-01, where the function of the moment returns a value. Then the two functions do not
/// agree, and the values are reported as not known, which is a result without a column, instead of failing the query, which
/// can have nothing to do with that moment.
ColumnWithTypeAndName evaluate(const ActionsDAG::Node & node, ValuesOfNodes & values, size_t rows)
{
    if (auto it = values.find(&node); it != values.end())
        return it->second;

    ColumnWithTypeAndName res{nullptr, node.result_type, node.result_name};

    if (node.column)
    {
        /// A constant. It can be a function of a column, such as `toTypeName(x)`: its value is known, and the column is not.
        res.column = node.column->cloneResized(rows);
    }
    else if (node.type == ActionsDAG::ActionType::ALIAS)
    {
        res.column = evaluate(*node.children.front(), values, rows).column;
    }
    else if (node.type == ActionsDAG::ActionType::FUNCTION)
    {
        ColumnsWithTypeAndName arguments;
        arguments.reserve(node.children.size());
        for (const auto * child : node.children)
            arguments.push_back(evaluate(*child, values, rows));

        if (std::ranges::all_of(arguments, [](const auto & argument) { return argument.column != nullptr; }))
        {
            try
            {
                res.column = node.function_base->execute(arguments, node.result_type, rows, /*dry_run=*/ false);
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE)
                    throw;
            }
        }
    }

    values.emplace(&node, res);
    return res;
}

/// The values of a function of a moment and of constants for the given moments.
ColumnWithTypeAndName evaluateOnMoments(const ActionsDAG::Node & function, const ActionsDAG::Node & moment, const ColumnPtr & moments)
{
    ValuesOfNodes values;
    values.emplace(&moment, ColumnWithTypeAndName(moments, moment.result_type, moment.result_name));
    return evaluate(function, values, moments->size());
}

/// The values of a function of a key for the keys of the given moments.
ColumnWithTypeAndName evaluateOnKeysOfMoments(
    const ActionsDAG::Node & function_of_key, const ActionsDAG::Node & key_input, const KeyOfTime & key, const ColumnPtr & moments)
{
    auto keys = evaluateOnMoments(*key.call.node, *key.call.moment, moments);
    if (!keys.column)
        return {nullptr, function_of_key.result_type, function_of_key.result_name};

    ValuesOfNodes values;
    values.emplace(&key_input, std::move(keys));
    return evaluate(function_of_key, values, moments->size());
}

bool haveSameValues(const ColumnWithTypeAndName & lhs, const ColumnWithTypeAndName & rhs)
{
    /// The values are not known.
    if (!lhs.column || !rhs.column)
        return false;

    const auto lhs_column = lhs.column->convertToFullColumnIfConst();
    const auto rhs_column = rhs.column->convertToFullColumnIfConst();
    const size_t rows = lhs_column->size();
    if (rows != rhs_column->size())
        return false;

    /// Numbers, dates and times are compared at once.
    if (lhs_column->isFixedAndContiguous() && rhs_column->isFixedAndContiguous() && lhs_column->structureEquals(*rhs_column))
        return lhs_column->getRawData() == rhs_column->getRawData();

    for (size_t i = 0; i < rows; ++i)
        if (lhs_column->compareAt(i, i, *rhs_column, /*nan_direction_hint=*/ 1) != 0)
            return false;

    return true;
}

/// The moments of a time zone on which a function of time is compared with the function computed from a key.
struct MomentsOfTimeZone
{
    /// One moment of every day that a `DateTime` can hold: the zero moment and every midnight after it.
    ColumnPtr days;
    /// The first ones of them. Most of the functions that a key does not compute differ from it here already.
    ColumnPtr first_days;
    /// The moments when the offset from UTC changes, as the functions see it, together with the moments before them.
    ColumnPtr around_offset_changes;
    /// The moments where a function with a whole number of parts in 86400 seconds can start to count the parts of a day in
    /// another way, together with the moments before them. Counted from the midnights, such parts start in the same way
    /// on the next day unless the day is not 86400 seconds long, so these are the offset changes and the midnights after
    /// the days of another length. The last moment that a `DateTime` can hold closes the list.
    ColumnPtr around_days_of_other_length;
    /// The same for any other function: every midnight and every offset change. It is filled when it is needed.
    ColumnPtr around_days;
};

MomentsOfTimeZone getMomentsOfTimeZone(const DateLUTImpl & time_zone)
{
    constexpr Int64 max_moment = std::numeric_limits<UInt32>::max();
    constexpr size_t num_first_days = 400;

    auto days = ColumnUInt32::create();
    auto around_offset_changes = ColumnUInt32::create();
    auto around_days_of_other_length = ColumnUInt32::create();

    auto & days_data = days->getData();
    days_data.reserve(static_cast<size_t>(max_moment / seconds_of_day) + 2);
    days_data.push_back(0);

    /// Adds the moment and the one before it.
    auto add_around = [&](ColumnUInt32 & moments, Int64 moment)
    {
        if (moment > 0 && moment <= max_moment)
        {
            moments.getData().push_back(static_cast<UInt32>(moment - 1));
            moments.getData().push_back(static_cast<UInt32>(moment));
        }
    };

    /// The zero moment is in the day before 1970-01-01 to the west of UTC.
    auto values = time_zone.getValues(ExtendedDayNum(-1));
    for (Int32 day = -1; day <= DATE_LUT_MAX_DAY_NUM && values.date <= max_moment; ++day)
    {
        if (values.date > 0)
            days_data.push_back(static_cast<UInt32>(values.date));

        const auto next_values = time_zone.getValues(ExtendedDayNum(day + 1));
        const bool has_offset_change = values.amount_of_offset_change() != 0;
        if (has_offset_change)
        {
            const Int64 offset_change = values.date + values.time_at_offset_change();
            add_around(*around_offset_changes, offset_change);
            add_around(*around_days_of_other_length, offset_change);
        }

        if (has_offset_change || next_values.date - values.date != seconds_of_day)
            add_around(*around_days_of_other_length, next_values.date);

        values = next_values;
    }

    around_days_of_other_length->getData().push_back(static_cast<UInt32>(max_moment));

    MomentsOfTimeZone res;
    res.first_days = days->cut(0, std::min(num_first_days, days_data.size()));
    res.days = std::move(days);
    res.around_offset_changes = std::move(around_offset_changes);
    res.around_days_of_other_length = std::move(around_days_of_other_length);
    return res;
}

/// Every midnight and every offset change, together with the moments before them, and the last moment that a `DateTime` can hold.
ColumnPtr getMomentsAroundDays(const MomentsOfTimeZone & moments)
{
    const auto & days = assert_cast<const ColumnUInt32 &>(*moments.days).getData();
    const auto & around_offset_changes = assert_cast<const ColumnUInt32 &>(*moments.around_offset_changes).getData();

    auto res = ColumnUInt32::create();
    auto & res_data = res->getData();
    res_data.reserve(days.size() * 2 + around_offset_changes.size() + 1);

    for (const UInt32 day : days)
    {
        /// The first one is the zero moment.
        if (day > 0)
        {
            res_data.push_back(day - 1);
            res_data.push_back(day);
        }
    }

    res_data.insert(around_offset_changes.begin(), around_offset_changes.end());
    res_data.push_back(std::numeric_limits<UInt32>::max());
    return res;
}

using MomentsOfTimeZones = UnorderedMapWithMemoryTracking<const DateLUTImpl *, MomentsOfTimeZone>;

MomentsOfTimeZone & getMomentsOfTimeZone(const DateLUTImpl & time_zone, MomentsOfTimeZones & moments_of_time_zones)
{
    auto [it, is_new] = moments_of_time_zones.try_emplace(&time_zone);
    if (is_new)
        it->second = getMomentsOfTimeZone(time_zone);
    return it->second;
}

/// Whether the function of the moment has the same values on the given moments when it is computed from the key.
bool agreeOnMoments(
    const FunctionOfTimeCall & call,
    const KeyOfTime & key,
    const ActionsDAG::Node & key_input,
    const ActionsDAG::Node & function_of_key,
    const ColumnPtr & moments)
{
    if (moments->empty())
        return true;

    return haveSameValues(
        evaluateOnMoments(*call.node, *call.moment, moments), evaluateOnKeysOfMoments(function_of_key, key_input, key, moments));
}

/// Whether the function, which returns the first moment of a part of a day, returns each of the given moments for itself,
/// so that each of them is the first moment of a part.
bool startsPartsAtMoments(const FunctionOfTimeCall & call, const ColumnPtr & moments)
{
    if (moments->empty())
        return true;

    const auto starts = evaluateOnMoments(*call.node, *call.moment, moments);
    return isDateTime(starts.type) && haveSameValues(starts, ColumnWithTypeAndName(moments, starts.type, starts.name));
}

/// The first moment of the part of a day that has the given moment, for parts that are counted on the clock of the time zone
/// from the midnight, as a function that reads the clock, such as `toHour`, counts them.
struct StartOfPartOnClock
{
    UInt32 moment = 0;
    /// The part starts where the clock starts or is moved: at the zero moment, at a midnight or at an offset change.
    /// Otherwise it starts when the clock shows a whole number of parts.
    bool is_start_of_clock = false;
};

StartOfPartOnClock getStartOfPartOnClock(const DateLUTImpl & time_zone, UInt32 moment, UInt32 seconds)
{
    const auto values = time_zone.getValues(static_cast<DateLUTImpl::Time>(moment));
    const Int64 time = static_cast<Int64>(moment) - values.date;
    const Int64 time_at_offset_change = values.time_at_offset_change();
    const Int64 amount_of_offset_change = values.amount_of_offset_change();

    /// The clock shows this time, and it has shown the time since the midnight or since the offset change.
    Int64 time_on_clock = time;
    Int64 time_since_start_of_clock = time;
    if (amount_of_offset_change != 0 && time >= time_at_offset_change)
    {
        time_on_clock += amount_of_offset_change;
        time_since_start_of_clock -= time_at_offset_change;
    }

    Int64 time_since_start_of_part = time_on_clock % seconds;
    if (time_since_start_of_part < 0)
        time_since_start_of_part += seconds;

    /// The zero moment is not a midnight to the west of UTC.
    time_since_start_of_clock = std::min<Int64>(time_since_start_of_clock, moment);

    if (time_since_start_of_part >= time_since_start_of_clock)
        return {.moment = static_cast<UInt32>(moment - time_since_start_of_clock), .is_start_of_clock = true};

    return {.moment = static_cast<UInt32>(moment - time_since_start_of_part), .is_start_of_clock = false};
}

/// The first moments of the parts of the function that have the given moments, or nullptr if they are not known.
///
/// A function that returns the first moment of its part tells them. A function that reads the clock, such as `toHour`,
/// does not, so the parts are counted on the clock of its time zone, and the function confirms every start that is not
/// the start of the clock: it has the same value there as on the moment, and another value on the moment before.
ColumnPtr getStartsOfParts(const FunctionOfTimeCall & call, const ColumnPtr & moments)
{
    const auto values = evaluateOnMoments(*call.node, *call.moment, moments);
    if (!values.column)
        return nullptr;

    if (call.returns_start_of_part)
        return isDateTime(values.type) ? values.column->convertToFullColumnIfConst() : nullptr;

    const auto & moments_data = assert_cast<const ColumnUInt32 &>(*moments).getData();
    const size_t rows = moments_data.size();

    auto starts = ColumnUInt32::create();
    auto before_starts = ColumnUInt32::create();
    auto & starts_data = starts->getData();
    auto & before_starts_data = before_starts->getData();
    starts_data.reserve(rows);
    before_starts_data.reserve(rows);

    VectorWithMemoryTracking<UInt8> are_starts_of_clock;
    are_starts_of_clock.reserve(rows);

    for (const UInt32 moment : moments_data)
    {
        const auto start = getStartOfPartOnClock(*call.time_zone, moment, call.seconds_of_part);
        starts_data.push_back(start.moment);
        before_starts_data.push_back(start.moment == 0 ? 0 : start.moment - 1);
        are_starts_of_clock.push_back(start.is_start_of_clock || start.moment == 0);
    }

    const auto values_on_starts = evaluateOnMoments(*call.node, *call.moment, starts->getPtr());
    const auto values_before_starts = evaluateOnMoments(*call.node, *call.moment, before_starts->getPtr());
    if (!values_on_starts.column || !values_before_starts.column)
        return nullptr;

    const auto column = values.column->convertToFullColumnIfConst();
    const auto column_on_starts = values_on_starts.column->convertToFullColumnIfConst();
    const auto column_before_starts = values_before_starts.column->convertToFullColumnIfConst();
    for (size_t i = 0; i < rows; ++i)
    {
        if (column_on_starts->compareAt(i, i, *column, /*nan_direction_hint=*/ 1) != 0)
            return nullptr;

        if (!are_starts_of_clock[i] && column_before_starts->compareAt(i, i, *column_on_starts, /*nan_direction_hint=*/ 1) == 0)
            return nullptr;
    }

    return starts;
}

/// Whether the parts of the function that have the given moments start together with parts of the key.
bool startPartsOfKeyAtMoments(const FunctionOfTimeCall & call, const FunctionOfTimeCall & key_call, const ColumnPtr & moments)
{
    if (moments->empty())
        return true;

    const auto starts = getStartsOfParts(call, moments);
    return starts && startsPartsAtMoments(key_call, starts);
}

/// Whether the key does not decrease when the moment grows, so that it does not put a moment before an earlier one.
///
/// Its function says so, but not about every moment:
/// - A function of a day follows the number of the day, and some of them do not have a value for the day before
///   1970-01-01, which is the day of the zero moment to the west of UTC: `toRelativeDayNum` gives 65535 for it. So the key
///   is checked on one moment of every day.
/// - A function that starts a part of a day follows the clock: `toStartOfInterval(t, INTERVAL 2 HOUR)` rounds the time on
///   the clock, and when the clock is moved back by two hours, as it is in `Antarctica/Troll`, the hours that repeat get the
///   start of a part that was over before. The clock is moved only when the offset from UTC changes, so the key is checked
///   on the moments before these changes and on the moments of them.
bool doesNotDecrease(KeyOfTime & key, MomentsOfTimeZones & moments_of_time_zones)
{
    if (!key.is_non_decreasing)
        return false;

    if (!key.was_seen_not_to_decrease)
    {
        const auto & moments_of_time_zone = getMomentsOfTimeZone(*key.call.time_zone, moments_of_time_zones);
        const auto & moments = key.call.isFunctionOfDay() ? moments_of_time_zone.days : moments_of_time_zone.around_offset_changes;

        bool res = true;
        if (!moments->empty())
        {
            /// The moments are in the order of time.
            const auto keys = evaluateOnMoments(*key.call.node, *key.call.moment, moments);
            res = keys.column != nullptr;
            if (res)
            {
                const auto column = keys.column->convertToFullColumnIfConst();
                for (size_t i = 0; i + 1 < column->size() && res; ++i)
                    res = column->compareAt(i, i + 1, *column, /*nan_direction_hint=*/ 1) <= 0;
            }
        }

        key.was_seen_not_to_decrease = res;
    }

    return *key.was_seen_not_to_decrease;
}

/// Whether a key can compute the function, as far as it is known without looking at the time zones.
bool canComputeFromKey(const FunctionOfTimeCall & call, const KeyOfTime & key)
{
    if (!key.is_day_or_moment)
        return false;

    /// A key that is a function of a day computes functions of a day. Both take the day in a time zone, and the key has
    /// to take it in the same one.
    if (key.call.isFunctionOfDay())
        return call.isFunctionOfDay() && key.call.time_zone == call.time_zone;

    /// A key that is the start of a part of a day computes functions of a day and of a whole number of its parts.
    return call.isFunctionOfDay() || call.seconds_of_part % key.call.seconds_of_part == 0;
}

/// Whether the function of the moment has the same value for every moment when it is computed from the key.
bool agreeOnEveryMoment(
    const FunctionOfTimeCall & call,
    const KeyOfTime & key,
    const ActionsDAG::Node & key_input,
    const ActionsDAG::Node & function_of_key,
    MomentsOfTimeZones & moments_of_time_zones)
{
    /// The functions of a day differ from each other in what they do with the moments before the first midnight of
    /// 1970 in the time zone, which are in the day of the zero moment or do not exist: `toStartOfDay` gives the next
    /// midnight for them, `toDate` gives 1970-01-01, and `toYear` gives 1969 to the west of UTC. All these moments have
    /// the same values of a function, so the zero moment stands for them.
    if (!agreeOnMoments(call, key, key_input, function_of_key, ColumnUInt32::create(1, 0)))
        return false;

    /// A key with a group per day differs from a function of a day only in the day of the zero moment.
    if (key.is_day)
        return true;

    const auto & moments = getMomentsOfTimeZone(*call.time_zone, moments_of_time_zones);

    if (key.call.isFunctionOfDay())
    {
        /// Both are functions of a day, so they agree if they do on one moment of every day.
        return agreeOnMoments(call, key, key_input, function_of_key, moments.first_days)
            && agreeOnMoments(call, key, key_input, function_of_key, moments.days);
    }

    /// The key is the first moment of a part of a day: it is not after the moment and, as it was checked, does not decrease
    /// when the moment grows. So the key of a moment is not before the last start of a part of the key.
    if (call.isFunctionOfDay())
    {
        /// If every midnight starts a part of the key, the key of a moment is not before the midnight of its day: it is
        /// a moment of the same day and has the same value of a function of a day.
        return startsPartsAtMoments(key.call, moments.first_days) && startsPartsAtMoments(key.call, moments.days);
    }

    /// In the same way, a function of a part of a day has the same value for the key of a moment if every part of the
    /// function starts together with a part of the key. The part of the function is a whole number of the parts of the
    /// key, and each of the two counts its parts from 1970-01-01 00:00:00 UTC, from the midnight, or on the clock, which is
    /// moved when the offset from UTC changes. So between two moments where one of them can start to count in another
    /// way, the parts of the function start together with parts of the key if one of them does, and it is checked for
    /// the last part before every such moment and for the part of the moment itself, in both time zones.
    const bool has_whole_number_of_parts_in_day = seconds_of_day % call.seconds_of_part == 0;
    auto start_parts_of_key_in_time_zone = [&](const DateLUTImpl & time_zone)
    {
        auto & moments_of_time_zone = getMomentsOfTimeZone(time_zone, moments_of_time_zones);
        if (!has_whole_number_of_parts_in_day && !moments_of_time_zone.around_days)
            moments_of_time_zone.around_days = getMomentsAroundDays(moments_of_time_zone);

        const auto & around_days
            = has_whole_number_of_parts_in_day ? moments_of_time_zone.around_days_of_other_length : moments_of_time_zone.around_days;

        return startPartsOfKeyAtMoments(call, key.call, around_days)
            && agreeOnMoments(call, key, key_input, function_of_key, moments_of_time_zone.around_offset_changes);
    };

    return start_parts_of_key_in_time_zone(*call.time_zone)
        && (key.call.time_zone == call.time_zone || start_parts_of_key_in_time_zone(*key.call.time_zone));
}

/// The value of a function of a moment and of constants for the given moment.
ColumnWithTypeAndName evaluateOnMoment(const ActionsDAG::Node & function, const ActionsDAG::Node & moment, UInt32 value)
{
    return evaluateOnMoments(function, moment, ColumnUInt32::create(1, value));
}

/// Adds to `dag` the comparison of the key with the key of the threshold: `t >= c` as `key(t) >= key(c)`, `t < c` as
/// `key(t) < key(c)`. Returns nullptr if it cannot be built.
const ActionsDAG::Node * addComparisonOfKey(
    ActionsDAG & dag,
    const ComparisonWithMoment & comparison,
    const KeyOfTime & key,
    const ActionsDAG::Node & key_input,
    const ContextPtr & context)
{
    const auto & key_call = *key.call.node;
    auto key_of_threshold = evaluateOnMoment(key_call, *key.call.moment, comparison.threshold);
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
/// The key does not decrease when the moment grows. So if the comparison of the moment changes its value on the
/// threshold, and the comparison of the key has the same values on the threshold and on the moment before it, then
/// the threshold is the first moment of its key, and both comparisons tell the moments before the threshold from the
/// other ones. It is so when the threshold is the start of an hour for the key `toStartOfHour(t)`, or the start of a day
/// in the time zone of the key `toDate(t)`. It is not so for the first midnight of 1970 in a time zone east of UTC and
/// the key `toStartOfDay(t)`: the moments before it have the same key.
bool agreeAroundThreshold(
    const ComparisonWithMoment & comparison, const KeyOfTime & key, const ActionsDAG::Node & key_input, const ActionsDAG::Node & comparison_of_key)
{
    const ColumnPtr before_threshold = ColumnUInt32::create(1, comparison.threshold - 1);
    const ColumnPtr on_threshold = ColumnUInt32::create(1, comparison.threshold);

    const auto before = evaluateOnMoments(*comparison.node, *comparison.moment, before_threshold);
    const auto after = evaluateOnMoments(*comparison.node, *comparison.moment, on_threshold);
    if (!before.column || !after.column || haveSameValues(before, after))
        return false;

    return haveSameValues(before, evaluateOnKeysOfMoments(comparison_of_key, key_input, key, before_threshold))
        && haveSameValues(after, evaluateOnKeysOfMoments(comparison_of_key, key_input, key, on_threshold));
}

}

FunctionsOfTimeFromKeys computeFunctionsOfTimeFromKeys(
    const ActionsDAG & query_dag,
    const MatchedTrees::Matches & matches,
    const ActionsDAG::NodeRawConstPtrs & keys,
    const ContextPtr & context)
{
    FunctionsOfTimeFromKeys res;

    VectorWithMemoryTracking<KeyOfTime> keys_of_time;
    for (const auto * key : keys)
    {
        const auto * key_node = skipAliases(key);
        if (key_node->type == ActionsDAG::ActionType::INPUT)
        {
            res.stable_keys.insert(key_node);
            continue;
        }

        auto call = tryGetFunctionOfTimeCall(*key_node);
        if (!call || !isStableAcrossSessions(*call))
            continue;
        res.stable_keys.insert(key_node);

        KeyOfTime key_of_time;
        key_of_time.key = key;
        key_of_time.call = *call;
        key_of_time.is_day = isDayKey(*call);
        key_of_time.is_non_decreasing = saysItDoesNotDecrease(*call);

        const WhichDataType key_type(key_node->result_type);
        if (call->isFunctionOfDay())
            key_of_time.is_day_or_moment = key_type.isDate() || key_type.isDate32() || key_type.isDateTime();
        else
            key_of_time.is_day_or_moment = call->returns_start_of_part && key_type.isDateTime();

        if (key_of_time.is_day_or_moment || key_of_time.is_non_decreasing)
            keys_of_time.push_back(std::move(key_of_time));
    }

    if (keys_of_time.empty())
        return res;

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> key_inputs;
    MomentsOfTimeZones moments_of_time_zones;

    for (const auto & node : query_dag.getNodes())
    {
        const auto call = tryGetFunctionOfTimeCall(node);
        const auto comparison = call ? std::nullopt : tryGetComparisonWithMoment(node);
        if (!call && !comparison)
            continue;

        /// The function itself is a key of the projection.
        if (auto match = matches.find(&node);
            match != matches.end() && !match->second.monotonicity && res.stable_keys.contains(match->second.node))
            continue;

        const auto * moment = call ? call->moment : comparison->moment;
        auto moment_match = matches.find(moment);
        if (moment_match == matches.end() || !moment_match->second.node || moment_match->second.monotonicity)
            continue;

        for (auto & key : keys_of_time)
        {
            /// The key has to be a function of the same moment.
            if (skipAliases(key.call.moment) != moment_match->second.node)
                continue;

            if (call && !canComputeFromKey(*call, key))
                continue;

            /// A comparison is computed from a key that does not decrease, and so is a function of time from a key
            /// that starts a part of a day. Two functions of a day are compared on every day instead.
            if ((!call || !key.call.isFunctionOfDay()) && !doesNotDecrease(key, moments_of_time_zones))
                continue;

            auto & key_input = key_inputs[key.key];
            if (!key_input)
            {
                key_input = &res.dag.addInput(key.key->result_name, key.key->result_type);
                res.inputs.emplace(key_input, key.key);
            }

            const ActionsDAG::Node * function_of_key = nullptr;
            if (call)
            {
                function_of_key = addFunctionOfKey(res.dag, *call, *key_input, context);
                if (!function_of_key || !agreeOnEveryMoment(*call, key, *key_input, *function_of_key, moments_of_time_zones))
                    continue;
            }
            else
            {
                /// A comparison does not have a time zone: only its threshold matters.
                function_of_key = addComparisonOfKey(res.dag, *comparison, key, *key_input, context);
                if (!function_of_key || !agreeAroundThreshold(*comparison, key, *key_input, *function_of_key))
                    continue;
            }

            res.substitutions.emplace(&node, function_of_key);
            break;
        }
    }

    return res;
}

}
