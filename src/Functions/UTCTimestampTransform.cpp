#include <base/arithmeticOverflow.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/LocalDateTime.h>
#include <Common/logger_useful.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TimezoneMixin.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Interpreters/Context.h>

namespace DB
{
namespace Setting
{
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
    class UTCTimestampTransform final : public IFunction
    {
    public:
        UTCTimestampTransform(const char * name_, bool to_utc_) : function_name(name_), to_utc(to_utc_) {}

        static FunctionPtr create(ContextPtr, const char * name, bool to_utc)
        {
            return std::make_shared<UTCTimestampTransform>(name, to_utc);
        }

        [[nodiscard]] String getName() const override { return function_name; }

        [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

        [[nodiscard]] bool resultSettingsDependOnConstants() const override { return true; }

        /// Only an empty time zone argument is the time zone of the session.
        [[nodiscard]] bool resultDependsOnSettingOfConstants(
            const FunctionResultSetting & setting, const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/) const override
        {
            if (!(setting == FunctionResultSetting(Setting::session_timezone)) || arguments.size() < 2 || !arguments[1].column)
                return true;
            const Field time_zone = (*arguments[1].column)[0];
            return time_zone.getType() != Field::Types::String || time_zone.safeGet<String>().empty();
        }

        [[nodiscard]] String getSignatureString() const override
        {
            return
                "(DateTime, const String) -> DateTime"
                " OR (T : DateTime64, const String) -> DateTime64(scaleOf(T))";
        }

        /// Restore the legacy invariant that the first argument must not have an explicit
        /// timezone. The DSL has no way to express "DateTime/DateTime64 without explicit tz",
        /// so enforce it here before delegating to the DSL, on both resolution entry points.
        /// Each entry point then delegates to its own base overload: the types-only path must
        /// not be routed through the column-aware one, because the latter applies the signature
        /// with the constness check enabled and would wrongly reject the `const String` position.
        void checkFirstArgumentHasNoExplicitTimeZone(const IDataType * first_argument_type) const
        {
            if (const auto * mixin = dynamic_cast<const TimezoneMixin *>(first_argument_type))
            {
                if (mixin->hasExplicitTimeZone())
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {}'s 1st argument should not have explicit time zone.", function_name);
            }
        }

        [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
        {
            checkFirstArgumentHasNoExplicitTimeZone(arguments.empty() ? nullptr : arguments[0].get());
            return IFunction::getReturnTypeImpl(arguments);
        }

        [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
        {
            checkFirstArgumentHasNoExplicitTimeZone(arguments.empty() ? nullptr : arguments[0].type.get());
            return IFunction::getReturnTypeImpl(arguments);
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            const ColumnWithTypeAndName & arg1 = arguments[0];
            const ColumnWithTypeAndName & arg2 = arguments[1];

            /// Legacy enforced this in getReturnTypeImpl; mirror it at execute time so the
            /// declarative signature doesn't have to encode \"DateTime without explicit timezone\".
            if (dynamic_cast<const TimezoneMixin *>(arg1.type.get())->hasExplicitTimeZone())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {}'s 1st argument should not have explicit time zone.", function_name);

            const auto * time_zone_const_col = checkAndGetColumnConstData<ColumnString>(arg2.column.get());
            if (!time_zone_const_col)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of 2nd argument of function {}. Excepted const(String).", arg2.column->getName(), function_name);
            String time_zone_val{time_zone_const_col->getDataAt(0)};
            const DateLUTImpl & time_zone = DateLUT::instance(time_zone_val);
            if (WhichDataType(arg1.type).isDateTime())
            {
                const auto & date_time_col = checkAndGetColumn<ColumnDateTime>(*arg1.column);
                using ColVecTo = DataTypeDateTime::ColumnType;

                typename ColVecTo::MutablePtr result_column = ColVecTo::create(input_rows_count);
                typename ColVecTo::Container & result_data = result_column->getData();

                auto safe_add = [](UInt32 value, UInt32 offset) -> UInt32
                {
                    if (value > std::numeric_limits<UInt32>::max() - offset)
                        return std::numeric_limits<UInt32>::max();
                    return value + offset;
                };

                auto safe_subtract = [](UInt32 value, UInt32 offset) -> UInt32
                {
                    if (value < offset)
                        return 0;
                    return value - offset;
                };

                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    UInt32 date_time_val = date_time_col.getElement(i);
                    auto time_zone_offset = to_utc ? time_zone.timezoneOffsetAtLocalTime(date_time_val) : time_zone.timezoneOffset(date_time_val);
                    UInt32 abs_offset = static_cast<UInt32>(std::abs(time_zone_offset));

                    if (to_utc)
                    {
                        // Convert from local time to UTC
                        // UTC = Local - Offset (for positive offsets like UTC+3)
                        // UTC = Local + |Offset| (for negative offsets like UTC-5)
                        result_data[i] = (time_zone_offset >= 0)
                            ? safe_subtract(date_time_val, abs_offset)
                            : safe_add(date_time_val, abs_offset);
                    }
                    else
                    {
                        // Convert from UTC to local time
                        // Local = UTC + Offset (for positive offsets like UTC+3)
                        // Local = UTC - |Offset| (for negative offsets like UTC-5)
                        result_data[i] = (time_zone_offset >= 0)
                            ? safe_add(date_time_val, abs_offset)
                            : safe_subtract(date_time_val, abs_offset);
                    }
                }
                return result_column;
            }
            if (WhichDataType(arg1.type).isDateTime64())
            {
                const auto & date_time_col = checkAndGetColumn<ColumnDateTime64>(*arg1.column);
                const DataTypeDateTime64 * date_time_type = static_cast<const DataTypeDateTime64 *>(arg1.type.get());
                UInt32 col_scale = date_time_type->getScale();
                Int64 scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(col_scale);
                using ColDecimalTo = DataTypeDateTime64::ColumnType;
                typename ColDecimalTo::MutablePtr result_column = ColDecimalTo::create(input_rows_count, col_scale);
                typename ColDecimalTo::Container & result_data = result_column->getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    DateTime64 date_time_val = date_time_col.getElement(i);
                    Int64 seconds = date_time_val.value / scale_multiplier;
                    /// Truncating division rounds toward zero, so a negative sub-second remainder
                    /// lands on the next second up. Floor it, otherwise the offset is looked up for the
                    /// next second, which can be on the other side of an offset change.
                    if (date_time_val.value % scale_multiplier < 0)
                        seconds -= 1;
                    auto time_zone_offset = to_utc ? time_zone.timezoneOffsetAtLocalTime(seconds) : time_zone.timezoneOffset(seconds);
                    /// Shifting the floored seconds by the offset and reassembling is the same as
                    /// shifting the underlying value by `offset * scale_multiplier`. That product fits
                    /// Int64 (|offset| < 2^18, scale_multiplier <= 10^9); only the shift can overflow.
                    Int64 offset_scaled = time_zone_offset * scale_multiplier;
                    Int64 res = 0;
                    if (to_utc ? common::subOverflow(date_time_val.value, offset_scaled, res)
                               : common::addOverflow(date_time_val.value, offset_scaled, res))
                    {
                        /// The sign of the applied shift tells which end the true value ran past.
                        const bool shift_is_negative = to_utc ? (offset_scaled > 0) : (offset_scaled < 0);
                        res = shift_is_negative ? std::numeric_limits<Int64>::min() : std::numeric_limits<Int64>::max();
                    }
                    result_data[i] = DateTime64(res);
                }
                return result_column;
            }
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {}'s 1st argument can only be DateTime/DateTime64. ", function_name);
        }

    private:
        const char * function_name;
        bool to_utc;
    };
}

REGISTER_FUNCTION(UTCTimestampTransform)
{
    FunctionDocumentation::Description description_toUTCTimestamp = R"(
Converts a date or date with time value from one time zone to UTC timezone timestamp. This function is mainly included for compatibility with Apache Spark and similar frameworks.
A local time that happens twice or does not exist because of a daylight saving time change is converted as `toDateTime` does.
    )";
    FunctionDocumentation::Syntax syntax_toUTCTimestamp = R"(
toUTCTimestamp(datetime, time_zone)
    )";
    FunctionDocumentation::Arguments arguments_toUTCTimestamp = {
        {"datetime", "A date or date with time type const value or an expression.", {"DateTime", "DateTime64"}},
        {"time_zone", "A String type const value or an expression representing the time zone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_toUTCTimestamp = {"Returns a date or date with time in UTC timezone.", {"DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples_toUTCTimestamp = {
        {"Convert timezone to UTC", R"(
SELECT toUTCTimestamp(toDateTime('2023-03-16'), 'Asia/Shanghai')
        )",
        R"(
┌─toUTCTimestamp(toDateTime('2023-03-16'), 'Asia/Shanghai')─┐
│                                       2023-03-15 16:00:00 │
└───────────────────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_toUTCTimestamp = {23, 8};
    FunctionDocumentation::Category category_toUTCTimestamp = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation_toUTCTimestamp = {description_toUTCTimestamp, syntax_toUTCTimestamp, arguments_toUTCTimestamp, {}, returned_value_toUTCTimestamp, examples_toUTCTimestamp, introduced_in_toUTCTimestamp, category_toUTCTimestamp};

    /// `session_timezone`: an empty time zone argument is the time zone of the session.
    constexpr FunctionResultSetting utc_timestamp_result_settings[] = {Setting::session_timezone};

    factory.registerFunction("toUTCTimestamp", [](ContextPtr){ return UTCTimestampTransform::create({}, "toUTCTimestamp", true); }, documentation_toUTCTimestamp, FunctionFactory::Case::Sensitive, utc_timestamp_result_settings);
    factory.registerAlias("to_utc_timestamp", "toUTCTimestamp", FunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description description_fromUTCTimestamp = R"(
Converts a date or date with time value from UTC timezone to a date or date with time value with the specified time zone. This function is mainly included for compatibility with Apache Spark and similar frameworks.
    )";
    FunctionDocumentation::Syntax syntax_fromUTCTimestamp = R"(
fromUTCTimestamp(datetime, time_zone)
    )";
    FunctionDocumentation::Arguments arguments_fromUTCTimestamp = {
        {"datetime", "A date or date with time const value or an expression.", {"DateTime", "DateTime64"}},
        {"time_zone", "A String type const value or an expression representing the time zone.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_fromUTCTimestamp = {"Returns DateTime/DateTime64 in the specified timezone.", {"DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples_fromUTCTimestamp = {
        {"Convert UTC timezone to specified timezone", R"(
SELECT fromUTCTimestamp(toDateTime64('2023-03-16 10:00:00', 3), 'Asia/Shanghai')
        )",
        R"(
┌─fromUTCTimestamp(toDateTime64('2023-03-16 10:00:00', 3), 'Asia/Shanghai')─┐
│                                                   2023-03-16 18:00:00.000 │
└───────────────────────────────────────────────────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_fromUTCTimestamp = {22, 1};
    FunctionDocumentation::Category category_fromUTCTimestamp = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation_fromUTCTimestamp = {description_fromUTCTimestamp, syntax_fromUTCTimestamp, arguments_fromUTCTimestamp, {}, returned_value_fromUTCTimestamp, examples_fromUTCTimestamp, introduced_in_fromUTCTimestamp, category_fromUTCTimestamp};

    factory.registerFunction("fromUTCTimestamp", [](ContextPtr){ return UTCTimestampTransform::create({}, "fromUTCTimestamp", false); }, documentation_fromUTCTimestamp, FunctionFactory::Case::Sensitive, utc_timestamp_result_settings);
    factory.registerAlias("from_utc_timestamp", "fromUTCTimestamp", FunctionFactory::Case::Insensitive);
}

}
