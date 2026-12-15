#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Formats/FormatSettings.h>
#include <Functions/DateTimeTransforms.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/toStartOfInterval.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
}

namespace Setting
{
    extern const SettingsBool enable_extended_results_for_datetime_functions;
    extern const SettingsUInt64 function_date_trunc_return_type_behavior;
    extern const SettingsTimezone session_timezone;
}

namespace
{

class FunctionDateTrunc final : public IFunction
{
public:
    static constexpr auto name = "dateTrunc";

    FunctionDateTrunc(
        FunctionOverloadResolverPtr to_start_of_interval_,
        IntervalKind::Kind datepart_kind_,
        std::optional<Date32RoundingNarrowing> date32_narrowing_)
        : to_start_of_interval(to_start_of_interval_), datepart_kind(datepart_kind_), date32_narrowing(date32_narrowing_) {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        /// Not called through the overload resolver path.
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} should only be used through the overload resolver", getName());
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 2}; }

    /// A `Date` truncated to a time becomes a time in `session_timezone`, e.g. `dateTrunc('day', d)`.
    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        if (arguments.size() < 2)
            return true;
        /// A sub-second unit always gives a `DateTime64`.
        const bool sub_second = datepart_kind == IntervalKind::Kind::Millisecond || datepart_kind == IntervalKind::Kind::Microsecond
            || datepart_kind == IntervalKind::Kind::Nanosecond;
        if (sub_second
            && (setting == FunctionResultSetting(Setting::function_date_trunc_return_type_behavior)
                || setting == FunctionResultSetting(Setting::enable_extended_results_for_datetime_functions)))
            return false;
        /// Only the result type of a `DateTime64` or a `Date32` changes with it.
        if (setting == FunctionResultSetting(Setting::function_date_trunc_return_type_behavior))
        {
            const auto type = removeLowCardinalityAndNullable(arguments[1]);
            return isDateTime64(type) || isDate32(type);
        }
        return conversionResultDependsOnSetting(setting, arguments[1], result_type, /*creates_result_type=*/ false);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnsWithTypeAndName temp_columns(arguments.size());
        temp_columns[0] = arguments[1];

        const UInt16 interval_value = 1;
        const ColumnPtr interval_column = ColumnConst::create(ColumnInt64::create(1, interval_value), input_rows_count);
        temp_columns[1] = {interval_column, make_intrusive<DataTypeInterval>(datepart_kind), ""};

        if (arguments.size() == 2)
            return to_start_of_interval->build(temp_columns)->execute(temp_columns, result_type, input_rows_count, /* dry_run = */ false);

        temp_columns[2] = arguments[2];
        return to_start_of_interval->build(temp_columns)->execute(temp_columns, result_type, input_rows_count, /* dry_run = */ false);
    }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override
    {
        return true;
    }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType &, const Field & left, const Field & right) const override
    {
        if (date32_narrowing)
            return getDate32RoundingMonotonicity(*date32_narrowing, left, right);
        return { .is_monotonic = true, .is_always_monotonic = true };
    }

private:
    FunctionOverloadResolverPtr to_start_of_interval;
    IntervalKind::Kind datepart_kind;
    std::optional<Date32RoundingNarrowing> date32_narrowing;
};


class FunctionDateTruncOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = "dateTrunc";

    static constexpr FunctionResultSetting result_settings[]
        = {Setting::function_date_trunc_return_type_behavior, Setting::enable_extended_results_for_datetime_functions,
           Setting::session_timezone};

    explicit FunctionDateTruncOverloadResolver(ContextPtr context)
        /// `dateTrunc` has its own result type, and its results must not depend on `to_start_of_interval_preserves_argument_type`,
        /// which also changes how `toStartOfInterval` clamps values near the epoch.
        : to_start_of_interval(createLegacyToStartOfIntervalOverloadResolver(context))
        , function_date_trunc_return_type_behavior(context->getSettingsRef()[Setting::function_date_trunc_return_type_behavior])
    {
    }

    static FunctionOverloadResolverPtr create(ContextPtr context) { return std::make_unique<FunctionDateTruncOverloadResolver>(context); }

    String getName() const override { return name; }

    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 2}; }

    /// Documentation-only, and intentionally so: like CAST, `dateTrunc` computes a result type that
    /// is not a pure function of its argument types. `dateTrunc(unit, datetime[, timezone])` maps the
    /// const `unit` string (year/quarter/month/week -> `Date`; day/hour/minute/second -> `DateTime`;
    /// millisecond/microsecond/nanosecond -> `DateTime64` with scale 3/6/9) and then, when the source
    /// is a negative-capable `Date32`/`DateTime64`, widens `Date` -> `Date32` and `DateTime` ->
    /// `DateTime64` — but only under the `function_date_trunc_return_type_behavior` setting. That
    /// widening depends on a query setting, which the declarative signature machinery (and its type
    /// functions) cannot see, so the legacy `getReturnTypeImpl` below stays authoritative. The
    /// signature string is purely descriptive; it is only rendered, never applied.
    String getSignatureString() const override
    {
        return "(const unit String, DateOrDateTime, [const timezone String]) -> Date | Date32 | DateTime | DateTime64";
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// The first argument is a constant string with the name of datepart.

        enum ResultType
        {
            Date,
            Date32,
            DateTime,
            DateTime64,
        };
        ResultType result_type = {};

        IntervalKind datepart_kind;

        String datepart_param;
        auto check_first_argument = [&] {
            const ColumnConst * datepart_column = checkAndGetColumnConst<ColumnString>(arguments[0].column.get());
            if (!datepart_column)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument for function {} must be constant string: "
                    "name of datepart", getName());

            datepart_param = Poco::toLower(datepart_column->getValue<String>());
            if (datepart_param.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "First argument (name of datepart) for function {} cannot be empty",
                    getName());

            if (!IntervalKind::tryParseString(datepart_param, datepart_kind))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} doesn't look like datepart name in {}", datepart_param, getName());

            if ((datepart_kind == IntervalKind::Kind::Year) || (datepart_kind == IntervalKind::Kind::Quarter)
                || (datepart_kind == IntervalKind::Kind::Month) || (datepart_kind == IntervalKind::Kind::Week))
                result_type = ResultType::Date;
            else if ((datepart_kind == IntervalKind::Kind::Day) || (datepart_kind == IntervalKind::Kind::Hour)
                    || (datepart_kind == IntervalKind::Kind::Minute) || (datepart_kind == IntervalKind::Kind::Second))
                result_type = ResultType::DateTime;
            else
                result_type = ResultType::DateTime64;
        };

        bool second_argument_is_date = false;
        auto check_second_argument = [&] {
            if (!isDateOrDate32(arguments[1].type) && !isDateTime(arguments[1].type) && !isDateTime64(arguments[1].type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of 2nd argument of function {}. "
                    "Should be a date or a date with time", arguments[1].type->getName(), getName());

            second_argument_is_date = isDateOrDate32(arguments[1].type);

            if (second_argument_is_date && ((datepart_kind == IntervalKind::Kind::Hour)
                || (datepart_kind == IntervalKind::Kind::Minute) || (datepart_kind == IntervalKind::Kind::Second)))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for function {}", arguments[1].type->getName(), getName());

            /// If we have a DateTime64 or Date32 as an input, it can be negative.
            /// In this case, we should provide the corresponding return type, which supports negative values.
            /// For compatibility, we do it under a setting.
            if ((isDateTime64(arguments[1].type) || isDate32(arguments[1].type)) && function_date_trunc_return_type_behavior == 0)
            {
                if (result_type == ResultType::Date)
                    result_type = Date32;
                else if (result_type == ResultType::DateTime)
                    result_type = DateTime64;
            }
        };

        auto check_timezone_argument = [&] {
            if (!WhichDataType(arguments[2].type).isString())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}. "
                    "This argument is optional and must be a constant string with timezone name",
                    arguments[2].type->getName(), getName());

            if (second_argument_is_date && result_type == ResultType::Date)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "The timezone argument of function {} with datepart '{}' "
                                "is allowed only when the 2nd argument has the type DateTime",
                                getName(), datepart_param);
        };

        if (arguments.size() == 2)
        {
            check_first_argument();
            check_second_argument();
        }
        else if (arguments.size() == 3)
        {
            check_first_argument();
            check_second_argument();
            check_timezone_argument();
        }
        else
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 2 or 3",
                getName(), arguments.size());
        }

        if (result_type == ResultType::Date)
            return make_intrusive<DataTypeDate>();
        if (result_type == ResultType::Date32)
            return make_intrusive<DataTypeDate32>();
        if (result_type == ResultType::DateTime)
            return make_intrusive<DataTypeDateTime>(extractTimeZoneNameFromFunctionArguments(arguments, 2, 1, false));

        size_t scale = 0;
        if (datepart_kind == IntervalKind::Kind::Millisecond)
            scale = 3;
        else if (datepart_kind == IntervalKind::Kind::Microsecond)
            scale = 6;
        else if (datepart_kind == IntervalKind::Kind::Nanosecond)
            scale = 9;
        return make_intrusive<DataTypeDateTime64>(static_cast<UInt32>(scale), extractTimeZoneNameFromFunctionArguments(arguments, 2, 1, false));
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        /// buildImpl receives original arguments which may still have Nullable and/or LowCardinality wrappers.
        auto args = createBlockWithNestedColumns(arguments);
        for (auto & arg : args)
        {
            arg.type = recursiveRemoveLowCardinality(arg.type);
            arg.column = recursiveRemoveLowCardinality(arg.column);
        }
        const ColumnConst * datepart_column = checkAndGetColumnConst<ColumnString>(args[0].column.get());
        if (!datepart_column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument for function {} must be constant string: "
                "name of datepart", getName());

        String datepart_param = Poco::toLower(datepart_column->getValue<String>());
        IntervalKind datepart_kind;
        if (!IntervalKind::tryParseString(datepart_param, datepart_kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} doesn't look like datepart name in {}", datepart_param, getName());

        std::optional<Date32RoundingNarrowing> date32_narrowing;
        if (args.size() >= 2 && isDate32(removeLowCardinalityAndNullable(args[1].type)))
            date32_narrowing = describeDate32RoundingNarrowing(return_type, datepart_kind, 1);

        auto function = std::make_shared<FunctionDateTrunc>(to_start_of_interval, datepart_kind, date32_narrowing);

        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;

        return std::make_unique<FunctionToFunctionBaseAdaptor>(function, data_types, return_type);
    }

private:
    FunctionOverloadResolverPtr to_start_of_interval;
    UInt64 function_date_trunc_return_type_behavior;
};

}


REGISTER_FUNCTION(DateTrunc)
{
    FunctionDocumentation::Description description = R"(
Truncates a date and time value to the specified part of the date.
    )";
    FunctionDocumentation::Syntax syntax = R"(
dateTrunc(unit, datetime[, timezone])
    )";
    FunctionDocumentation::Arguments arguments = {
{"unit",
R"(
The type of interval to truncate the result. Possible values: `nanosecond` (only DateTime64), `microsecond` (only DateTime64), `millisecond` (only DateTime64), `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter`, `year`.
)", {"String"}},
{"datetime", "Date and time.", {"Date", "Date32", "DateTime", "DateTime64"}},
{"timezone", "Optional. Timezone name for the returned datetime. If not specified, the function uses the timezone of the `datetime` parameter.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
      R"(
Returns the truncated date and time value.

| Unit Argument               | `datetime` Argument                   | Return Type                                                                            |
|-----------------------------|---------------------------------------|----------------------------------------------------------------------------------------|
| Year, Quarter, Month, Week  | `Date32` or `DateTime64` or `Date` or `DateTime` | [`Date32`](/reference/data-types/date32) or [`Date`](/reference/data-types/date)                 |
| Day, Hour, Minute, Second   | `Date32`, `DateTime64`, `Date`, or `DateTime` | [`DateTime64`](/reference/data-types/datetime64) or [`DateTime`](/reference/data-types/datetime) |
| Millisecond, Microsecond,   | Any                                   | [`DateTime64`](/reference/data-types/datetime64)                                            |
| Nanosecond                  |                                       | with scale 3, 6, or 9                                                                  |
      )", {}};
    FunctionDocumentation::Examples examples = {
        {"Truncate without timezone", R"(
SELECT now(), dateTrunc('hour', now());
        )",
        R"(
┌───────────────now()─┬─dateTrunc('hour', now())──┐
│ 2020-09-28 10:40:45 │       2020-09-28 10:00:00 │
└─────────────────────┴───────────────────────────┘
        )"},
        {"Truncate with specified timezone", R"(
SELECT now(), dateTrunc('hour', now(), 'Asia/Istanbul');
        )",
        R"(
┌───────────────now()─┬─dateTrunc('hour', now(), 'Asia/Istanbul')──┐
│ 2020-09-28 10:46:26 │                        2020-09-28 13:00:00 │
└─────────────────────┴────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionDateTruncOverloadResolver>(documentation);

    /// Compatibility alias.
    factory.registerAlias("DATE_TRUNC", "dateTrunc", FunctionFactory::Case::Insensitive);
}

}
