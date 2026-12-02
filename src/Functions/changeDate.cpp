#include <limits>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Common/DateLUT.h>
#include <Core/Settings.h>
#include <Functions/FunctionResultSetting.h>
#include <Common/typeid_cast.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>

#include <memory>

namespace DB
{

namespace Setting
{
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr FunctionResultSetting change_date_result_settings[] = {Setting::session_timezone};

enum class Component
{
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second
};

}

class FunctionChangeDate final : public IFunction
{
public:
    FunctionChangeDate(const char * name_, Component component_) : function_name(name_), component(component_) {}

    static FunctionPtr create(const char * name, Component component)
    {
        return std::make_shared<FunctionChangeDate>(name, component);
    }

    [[nodiscard]] String getName() const override { return function_name; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    /// A `Date` with a changed time is a time in the time zone of the session, e.g. `changeHour(d, 5)`.
    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return arguments.empty() || conversionResultDependsOnSetting(setting, arguments[0], result_type, /*creates_result_type=*/ false);
    }

    [[nodiscard]] String getSignatureString() const override
    {
        /// When the component is a time-of-day field (Hour/Minute/Second), date-only inputs
        /// are promoted: Date -> DateTime, Date32 -> DateTime64(3). Other inputs keep their type.
        if (component == Component::Hour || component == Component::Minute || component == Component::Second)
            return
                "(Date, NativeInteger) -> DateTime"
                " OR (Date32, NativeInteger) -> DateTime64(3)"
                " OR (T : DateTime | DateTime64, NativeInteger) -> T";
        return "(T : DateOrDateTime, NativeInteger) -> T";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto & input_type = arguments[0].type;
        if (isDate(input_type))
        {
            if (component == Component::Hour || component == Component::Minute || component == Component::Second)
                return execute<DataTypeDate, DataTypeDateTime>(arguments, input_type, result_type, input_rows_count);
            return execute<DataTypeDate, DataTypeDate>(arguments, input_type, result_type, input_rows_count);
        }
        if (isDate32(input_type))
        {
            if (component == Component::Hour || component == Component::Minute || component == Component::Second)
                return execute<DataTypeDate32, DataTypeDateTime64>(arguments, input_type, result_type, input_rows_count);
            return execute<DataTypeDate32, DataTypeDate32>(arguments, input_type, result_type, input_rows_count);
        }
        if (isDateTime(input_type))
            return execute<DataTypeDateTime, DataTypeDateTime>(arguments, input_type, result_type, input_rows_count);
        if (isDateTime64(input_type))
            return execute<DataTypeDateTime64, DataTypeDateTime64>(arguments, input_type, result_type, input_rows_count);

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid input type");
    }

    template <typename InputDataType, typename ResultDataType>
    [[nodiscard]] ColumnPtr execute(const ColumnsWithTypeAndName & arguments, const DataTypePtr & input_type, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        typename ResultDataType::ColumnType::MutablePtr result_col;
        if constexpr (std::is_same_v<ResultDataType, DataTypeDateTime64>)
        {
            /// result_type is the DateTime64 this function returns; its scale is the scale the
            /// result column must carry (the values below are computed at this scale). The previous
            /// guard `is_same_v<InputDataType, DateTime64>` was always false (InputDataType is a
            /// DataType class while DateTime64 is a value-type alias), so the column was built at the
            /// hardcoded default_scale 3 and a DateTime64(N != 3) result was structurally inconsistent.
            const auto scale = static_cast<UInt8>(typeid_cast<const DataTypeDateTime64 &>(*result_type).getScale());
            result_col = ResultDataType::ColumnType::create(input_rows_count, scale);
        }
        else
            result_col = ResultDataType::ColumnType::create(input_rows_count);

        auto date_time_col = arguments[0].column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        const auto & date_time_col_data = typeid_cast<const typename InputDataType::ColumnType &>(*date_time_col).getData();

        auto value_col = castColumn(arguments[1], std::make_shared<DataTypeFloat64>());
        value_col = value_col->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        const auto & value_col_data = typeid_cast<const ColumnFloat64 &>(*value_col).getData();

        auto & result_col_data = result_col->getData();

        if constexpr (std::is_same_v<InputDataType, DataTypeDateTime64>)
        {
            const auto scale = typeid_cast<const DataTypeDateTime64 &>(*result_type).getScale();
            const auto & date_lut = typeid_cast<const DataTypeDateTime64 &>(*result_type).getTimeZone();

            Int64 deg = 1;
            for (size_t j = 0; j < scale; ++j)
                deg *= 10;

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                /// Split into whole seconds and a non-negative fraction, rounding the whole-seconds part
                /// toward negative infinity. Plain '/' and '%' truncate toward zero, which for pre-epoch
                /// sub-second values would attribute the last fractional second to the next calendar boundary
                /// (for example, '1969-12-31 23:59:59.500' would decompose as '1970-01-01 00:00:00' minus
                /// 500 ms), shifting the untouched calendar fields of the result.
                Int64 whole_seconds = date_time_col_data[i] / deg;
                Int64 fraction = date_time_col_data[i] % deg;
                if (fraction < 0)
                {
                    fraction += deg;
                    --whole_seconds;
                }

                Int64 time = date_lut.toNumYYYYMMDDhhmmss(whole_seconds);
                result_col_data[i] = getChangedDate(time, value_col_data[i], result_type, date_lut, scale, fraction);
            }
        }
        else if constexpr (std::is_same_v<InputDataType, DataTypeDate32> && std::is_same_v<ResultDataType, DataTypeDateTime64>)
        {
            const auto & date_lut = typeid_cast<const DataTypeDateTime64 &>(*result_type).getTimeZone();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                Int64 time = static_cast<Int64>(date_lut.toNumYYYYMMDD(ExtendedDayNum(date_time_col_data[i]))) * 1'000'000;
                result_col_data[i] = getChangedDate(time, value_col_data[i], result_type, date_lut, 3, 0);
            }
        }
        else if constexpr (std::is_same_v<InputDataType, DataTypeDate> && std::is_same_v<ResultDataType, DataTypeDateTime>)
        {
            const auto & date_lut = typeid_cast<const DataTypeDateTime &>(*result_type).getTimeZone();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                Int64 time = static_cast<Int64>(date_lut.toNumYYYYMMDD(ExtendedDayNum(date_time_col_data[i]))) * 1'000'000;
                result_col_data[i] = static_cast<UInt32>(getChangedDate(time, value_col_data[i], result_type, date_lut));
            }
        }
        else if constexpr (std::is_same_v<InputDataType, DataTypeDateTime>)
        {
            const auto & date_lut = typeid_cast<const DataTypeDateTime &>(*result_type).getTimeZone();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                Int64 time = date_lut.toNumYYYYMMDDhhmmss(date_time_col_data[i]);
                result_col_data[i] = static_cast<UInt32>(getChangedDate(time, value_col_data[i], result_type, date_lut));
            }
        }
        else
        {
            const auto & date_lut = DateLUT::instance();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                Int64 time = 0;
                if (isDate(input_type))
                    time = static_cast<Int64>(date_lut.toNumYYYYMMDD(DayNum(static_cast<UInt16>(date_time_col_data[i])))) * 1'000'000;
                else
                    time = static_cast<Int64>(date_lut.toNumYYYYMMDD(ExtendedDayNum(date_time_col_data[i]))) * 1'000'000;

                if (isDate(result_type))
                    result_col_data[i] = static_cast<UInt16>(getChangedDate(time, value_col_data[i], result_type, date_lut));
                else
                    result_col_data[i] = static_cast<ResultDataType::FieldType>(getChangedDate(time, value_col_data[i], result_type, date_lut));
            }
        }

        return result_col;
    }

    [[nodiscard]] Int64 getChangedDate(Int64 time, Float64 new_value, const DataTypePtr & result_type, const DateLUTImpl & date_lut, Int64 scale = 0, Int64 fraction = 0) const
    {
        auto year = static_cast<UInt16>(time / 10'000'000'000);
        auto month = static_cast<UInt8>((time % 10'000'000'000) / 100'000'000);
        auto day = static_cast<UInt8>((time % 100'000'000) / 1'000'000);
        auto hours = static_cast<UInt8>((time % 1'000'000) / 10'000);
        auto minutes = static_cast<UInt8>((time % 10'000) / 100);
        auto seconds = static_cast<UInt8>(time % 100);

        Int64 min_date = 0;
        Int64 max_date = 0;
        Int16 min_year = 0;
        Int16 max_year = 0;
        /// For DateTime64 the boundary years are only partially representable at high precision (ticks are stored in an
        /// Int64), so a candidate that passes the [min_year, max_year] check can still have whole seconds outside the
        /// representable window. These hold that window in whole seconds and are only consulted on the DateTime64 path.
        Int64 min_whole_seconds = std::numeric_limits<Int64>::min();
        Int64 max_whole_seconds = std::numeric_limits<Int64>::max();
        if (isDate(result_type))
        {
            min_date = date_lut.makeDayNum(1970, 1, 1);
            max_date = date_lut.makeDayNum(2149, 6, 6);
            min_year = 1970;
            max_year = 2149;
        }
        else if (isDate32(result_type))
        {
            min_date = date_lut.makeDayNum(DATE_LUT_MIN_REPRESENTABLE_YEAR, 1, 1);
            max_date = date_lut.makeDayNum(DATE_LUT_MAX_REPRESENTABLE_YEAR, 12, 31);
            min_year = DATE_LUT_MIN_REPRESENTABLE_YEAR;
            max_year = DATE_LUT_MAX_REPRESENTABLE_YEAR;
        }
        else if (isDateTime(result_type))
        {
            min_date = 0;
            max_date = 0x0FFFFFFFFLL;
            min_year = 1970;
            max_year = 2106;
        }
        else
        {
            Int64 deg = 1;
            for (Int64 j = 0; j < scale; ++j)
                deg *= 10;

            /// DateTime64 spans [0000-01-01, 9999-12-31], further limited by what fits in Int64 ticks at this scale
            /// (precision 8 and 9 cannot reach 9999). Saturate the clamp bounds to the representable window; the
            /// whole-second calendar boundaries are obtained from makeDateTime so we do not depend on extra constants.
            const Int64 max_seconds = date_lut.makeDateTime(DATE_LUT_MAX_REPRESENTABLE_YEAR, 12, 31, 23, 59, 59);
            const Int64 min_seconds = date_lut.makeDateTime(DATE_LUT_MIN_REPRESENTABLE_YEAR, 1, 1, 0, 0, 0);

            /// The bound ticks are computed directly (`seconds * 10^scale (+ 10^scale - 1)`) rather than via
            /// DecimalUtils::dateTimeFromComponents to avoid a clang-analyzer false positive on `% scale_multiplier`.
            if (max_seconds <= (std::numeric_limits<Int64>::max() - (deg - 1)) / deg)
            {
                max_date = max_seconds * deg + (deg - 1);   /// last tick of 9999-12-31 at this scale
                max_year = DATE_LUT_MAX_REPRESENTABLE_YEAR;
                max_whole_seconds = max_seconds;
            }
            else
            {
                max_date = std::numeric_limits<Int64>::max();
                max_year = date_lut.toYear(static_cast<time_t>(std::numeric_limits<Int64>::max() / deg));
                /// Largest whole second whose last tick (`whole * deg + deg - 1`) still fits in the Int64.
                max_whole_seconds = (std::numeric_limits<Int64>::max() - (deg - 1)) / deg;
            }

            if (min_seconds >= std::numeric_limits<Int64>::min() / deg)
            {
                min_date = min_seconds * deg;               /// first tick of 0000-01-01 at this scale
                min_year = DATE_LUT_MIN_REPRESENTABLE_YEAR;
                min_whole_seconds = min_seconds;
            }
            else
            {
                min_date = std::numeric_limits<Int64>::min();
                min_year = date_lut.toYear(static_cast<time_t>(std::numeric_limits<Int64>::min() / deg));
                /// Smallest whole second whose first tick (`whole * deg`) still fits in the Int64.
                min_whole_seconds = std::numeric_limits<Int64>::min() / deg;
            }
        }

        switch (component)
        {
            case Component::Year:
                if (new_value < min_year)
                    return min_date;
                else if (new_value > max_year)
                    return max_date;
                year = static_cast<Int16>(new_value);
                break;
            case Component::Month:
                if (new_value < 1 || new_value > 12)
                    return min_date;
                month = static_cast<UInt8>(new_value);
                break;
            case Component::Day:
                if (new_value < 1 || new_value > 31)
                    return min_date;
                day = static_cast<UInt8>(new_value);
                break;
            case Component::Hour:
                if (new_value < 0 || new_value > 23)
                    return min_date;
                hours = static_cast<UInt8>(new_value);
                break;
            case Component::Minute:
                if (new_value < 0 || new_value > 59)
                    return min_date;
                minutes = static_cast<UInt8>(new_value);
                break;
            case Component::Second:
                if (new_value < 0 || new_value > 59)
                    return min_date;
                seconds = static_cast<UInt8>(new_value);
                break;
        }

        Int64 result = 0;
        if (isDate(result_type) || isDate32(result_type))
            result = date_lut.makeDayNum(year, month, day);
        else if (isDateTime(result_type))
            result = date_lut.makeDateTime(year, month, day, hours, minutes, seconds);
        else
        {
            /// DateTime64: saturate before constructing the value. A candidate that passed the [min_year, max_year]
            /// check can still have whole seconds outside the representable window at high precision (e.g. only up to
            /// 2262-04-11 at scale 9), and multiplying such a value by 10^scale inside 'dateTimeFromComponents' would
            /// overflow the Int64 and raise DECIMAL_OVERFLOW instead of clamping.
            const Int64 whole = date_lut.makeDateTime(year, month, day, hours, minutes, seconds);
            if (whole > max_whole_seconds)
                return max_date;
            if (whole < min_whole_seconds)
                return min_date;
#ifndef __clang_analyzer__
            /// ^^ This looks funny. It is the least terrible suppression of a false positive reported by clang-analyzer (a sub-class
            /// of clang-tidy checks) deep down in 'decimalFromComponents'. Usual suppressions of the form NOLINT* don't work here (they
            /// would only affect code in _this_ file), and suppressing the issue in 'decimalFromComponents' may suppress true positives.
            result = DecimalUtils::dateTimeFromComponents(whole, fraction, static_cast<UInt32>(scale));
#else
            UNUSED(fraction);
            result = 0;
#endif
        }

        if (result < min_date)
            return min_date;

        if (result > max_date)
            return max_date;

        return result;
    }

    const char * function_name;
    Component component;
};

REGISTER_FUNCTION(ChangeDate)
{
    {
        FunctionDocumentation::Description description = "Changes the year component of a date or date time.";
        FunctionDocumentation::Syntax syntax = "changeYear(date_or_datetime, value)";
        FunctionDocumentation::Arguments arguments = {
            {"date_or_datetime", "The value to change.", {"Date", "Date32", "DateTime", "DateTime64"}},
            {"value", "The new value.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of the same type as `date_or_datetime` with modified year component.", {"Date", "Date32", "DateTime", "DateTime64"}};
        FunctionDocumentation::Examples example = {
            {"Usage example", "SELECT changeYear('2024-01-01'::DateTime, 2023)", "2023-01-01 00:00:00"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {24, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
        FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};
        factory.registerFunction("changeYear", [](ContextPtr){ return FunctionChangeDate::create("changeYear", Component::Year); }, function_documentation,
            FunctionFactory::Case::Sensitive, change_date_result_settings);
    }
    {
        FunctionDocumentation::Description description = "Changes the month component of a date or date time.";
        FunctionDocumentation::Syntax syntax = "changeMonth(date_or_datetime, value)";
        FunctionDocumentation::Arguments arguments = {
            {"date_or_datetime", "The value to change.", {"Date", "Date32", "DateTime", "DateTime64"}},
            {"value", "The new value.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of the same type as `date_or_datetime` with modified month component.", {"Date", "Date32", "DateTime", "DateTime64"}};
        FunctionDocumentation::Examples example = {
            {"Usage example", "SELECT changeMonth('2024-01-01'::DateTime, 12)", "2024-12-01 00:00:00"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {24, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
        FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};
        factory.registerFunction("changeMonth", [](ContextPtr){ return FunctionChangeDate::create("changeMonth", Component::Month); }, function_documentation,
            FunctionFactory::Case::Sensitive, change_date_result_settings);
    }
    {
        FunctionDocumentation::Description description = "Changes the day component of a date or date time.";
        FunctionDocumentation::Syntax syntax = "changeDay(date_or_datetime, value)";
        FunctionDocumentation::Arguments arguments = {
            {"date_or_datetime", "The value to change.", {"Date", "Date32", "DateTime", "DateTime64"}},
            {"value", "The new value.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of the same type as `date_or_datetime` with modified day component.", {"Date", "Date32", "DateTime", "DateTime64"}};
        FunctionDocumentation::Examples example = {
            {"Usage example", "SELECT changeDay('2024-01-31'::DateTime, 15)", "2024-01-15 00:00:00"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {24, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
        FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};
        factory.registerFunction("changeDay", [](ContextPtr){ return FunctionChangeDate::create("changeDay", Component::Day); }, function_documentation,
            FunctionFactory::Case::Sensitive, change_date_result_settings);
    }
    {
        FunctionDocumentation::Description description = "Changes the hour component of a date or date time.";
        FunctionDocumentation::Syntax syntax = "changeHour(date_or_datetime, value)";
        FunctionDocumentation::Arguments arguments = {
            {"date_or_datetime", "The value to change.", {"Date", "Date32", "DateTime", "DateTime64"}},
            {"value", "The new value.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of the same type as `date_or_datetime` with modified hour component.", {"DateTime", "DateTime64"}};
        FunctionDocumentation::Examples example = {
            {"Usage example", "SELECT changeHour('2024-01-01 12:00:00'::DateTime, 5)", "2024-01-01 05:00:00"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {24, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
        FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};
        factory.registerFunction("changeHour", [](ContextPtr){ return FunctionChangeDate::create("changeHour", Component::Hour); }, function_documentation,
            FunctionFactory::Case::Sensitive, change_date_result_settings);
    }
    {
        FunctionDocumentation::Description description = "Changes the minute component of a `date or date time`.";
        FunctionDocumentation::Syntax syntax = "changeMinute(date_or_datetime, value)";
        FunctionDocumentation::Arguments arguments = {
            {"date_or_datetime", "The value to change.", {"Date", "Date32", "DateTime", "DateTime64"}},
            {"value", "The new value.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of the same type as `date_or_datetime` with modified minute component.", {"DateTime", "DateTime64"}};
        FunctionDocumentation::Examples example = {
            {"Usage example", "SELECT changeMinute('2024-01-01 12:30:00'::DateTime, 45)", "2024-01-01 12:45:00"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {24, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
        FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};
        factory.registerFunction("changeMinute", [](ContextPtr){ return FunctionChangeDate::create("changeMinute", Component::Minute); }, function_documentation,
            FunctionFactory::Case::Sensitive, change_date_result_settings);
    }
    {
        FunctionDocumentation::Description description = "Changes the second component of a date or date time.";
        FunctionDocumentation::Syntax syntax = "changeSecond(date_or_datetime, value)";
        FunctionDocumentation::Arguments arguments = {
            {"date_or_datetime", "The value to change.", {"Date", "Date32", "DateTime", "DateTime64"}},
            {"value", "The new value.", {"(U)Int*"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of the same type as `date_or_datetime` with modified seconds component.", {"DateTime", "DateTime64"}};
        FunctionDocumentation::Examples example = {
            {"Usage example", "SELECT changeSecond('2024-01-01 12:30:45'::DateTime, 15)", "2024-01-01 12:30:15"}
        };
        FunctionDocumentation::IntroducedIn introduced_in = {24, 7};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
        FunctionDocumentation function_documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};
        factory.registerFunction("changeSecond", [](ContextPtr){ return FunctionChangeDate::create("changeSecond", Component::Second); }, function_documentation,
            FunctionFactory::Case::Sensitive, change_date_result_settings);
    }
}

}
