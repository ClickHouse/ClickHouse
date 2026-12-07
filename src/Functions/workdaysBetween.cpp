#include <Columns/ColumnConst.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>

#include <algorithm>
#include <array>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Counts workdays before a day number (days since 1970-01-01, can be negative).
class WorkdayCalendar
{
public:
    /// `weekend_days` are numbered as in `toDayOfWeek`: 1 is Monday, 7 is Sunday.
    /// `holiday_days` can be unsorted, repeated and can fall on weekends.
    WorkdayCalendar(const VectorWithMemoryTracking<Int64> & weekend_days, VectorWithMemoryTracking<Int64> holiday_days)
    {
        std::array<bool, 7> is_weekend{};
        for (Int64 day_of_week : weekend_days)
            is_weekend[day_of_week - 1] = true;

        for (size_t i = 0; i < 7; ++i)
            workdays_in_week_prefix[i + 1] = workdays_in_week_prefix[i] + !is_weekend[i];

        /// A holiday on a weekend is not a workday anyway, so it must not be subtracted.
        std::erase_if(holiday_days, [&](Int64 day) { return !isWorkdayOfWeek(day); });
        std::sort(holiday_days.begin(), holiday_days.end());
        holiday_days.erase(std::unique(holiday_days.begin(), holiday_days.end()), holiday_days.end());
        holidays = std::move(holiday_days);
    }

    /// The number of workdays between Monday 1969-12-29 and `day`, not counting `day`.
    /// The number of workdays in [from, to) is `workdaysBefore(to) - workdaysBefore(from)`.
    [[nodiscard]] Int64 workdaysBefore(Int64 day) const
    {
        auto [weeks, day_of_week] = splitToWeeks(day);
        Int64 holidays_before = std::lower_bound(holidays.begin(), holidays.end(), day) - holidays.begin();
        return weeks * workdays_in_week_prefix[7] + workdays_in_week_prefix[day_of_week] - holidays_before;
    }

private:
    /// Splits a day number into the number of whole weeks since Monday 1969-12-29 and the day of that week (0 is Monday).
    static std::pair<Int64, Int64> splitToWeeks(Int64 day)
    {
        /// 1970-01-01 is Thursday.
        Int64 days_since_monday = day + 3;
        Int64 weeks = days_since_monday / 7;
        Int64 day_of_week = days_since_monday % 7;
        if (day_of_week < 0)
        {
            day_of_week += 7;
            --weeks;
        }
        return {weeks, day_of_week};
    }

    [[nodiscard]] bool isWorkdayOfWeek(Int64 day) const
    {
        Int64 day_of_week = splitToWeeks(day).second;
        return workdays_in_week_prefix[day_of_week + 1] != workdays_in_week_prefix[day_of_week];
    }

    /// workdays_in_week_prefix[i] is the number of workdays among the first i days of a week that starts on Monday.
    std::array<Int64, 8> workdays_in_week_prefix{};

    /// Sorted, unique, without weekend days.
    VectorWithMemoryTracking<Int64> holidays;
};


bool isArrayOfDatesOrEmptyArray(const IDataType & type)
{
    const auto * array_type = checkAndGetDataType<DataTypeArray>(&type);
    return array_type && (isDateOrDate32(array_type->getNestedType()) || isNothing(array_type->getNestedType()));
}

bool isArrayOfIntegersOrEmptyArray(const IDataType & type)
{
    const auto * array_type = checkAndGetDataType<DataTypeArray>(&type);
    return array_type && (isNativeInteger(array_type->getNestedType()) || isNothing(array_type->getNestedType()));
}


class FunctionWorkdaysBetween final : public IFunction
{
public:
    static constexpr auto name = "workdaysBetween";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionWorkdaysBetween>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {2, 3}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptors mandatory_args{
            {"start_date", &isDateOrDate32OrDateTimeOrDateTime64, nullptr, "Date, Date32, DateTime or DateTime64"},
            {"end_date", &isDateOrDate32OrDateTimeOrDateTime64, nullptr, "Date, Date32, DateTime or DateTime64"}
        };
        /// The arrays must be constants, but it is not checked here: a constant from a subquery has no column yet.
        /// It is checked before `executeImpl`, see `getArgumentsThatAreAlwaysConstant`.
        FunctionArgumentDescriptors optional_args{
            {"holidays", &isArrayOfDatesOrEmptyArray, nullptr, "const Array(Date) or const Array(Date32)"},
            {"weekend", &isArrayOfIntegersOrEmptyArray, nullptr, "const Array of integers"}
        };
        validateFunctionArguments(*this, arguments, mandatory_args, optional_args);

        return std::make_shared<DataTypeInt64>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        VectorWithMemoryTracking<Int64> holidays;
        if (arguments.size() > 2)
            holidays = getConstantArray(arguments[2]);

        VectorWithMemoryTracking<Int64> weekend{6, 7};
        if (arguments.size() > 3)
        {
            weekend = getConstantArray(arguments[3]);
            for (Int64 day_of_week : weekend)
                if (day_of_week < 1 || day_of_week > 7)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Argument 4 of function {} contains {}, but days of the week must be from 1 (Monday) to 7 (Sunday)",
                        getName(), day_of_week);
        }

        WorkdayCalendar calendar(weekend, std::move(holidays));

        /// The cast uses the time zone of the argument for DateTime and DateTime64.
        auto date_type = std::make_shared<DataTypeDate32>();
        ColumnPtr col_from = castColumn(arguments[0], date_type);
        ColumnPtr col_to = castColumn(arguments[1], date_type);

        auto col_res = ColumnInt64::create(input_rows_count);
        auto & res_data = col_res->getData();

        if (const auto * to_const = checkAndGetColumnConst<ColumnDate32>(col_to.get()))
        {
            /// Like `workdaysBetween(created_at, today())`.
            Int64 workdays_before_to = calendar.workdaysBefore(to_const->getValue<Int32>());
            const auto & from_data = assert_cast<const ColumnDate32 &>(*col_from).getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                res_data[i] = workdays_before_to - calendar.workdaysBefore(from_data[i]);
        }
        else if (const auto * from_const = checkAndGetColumnConst<ColumnDate32>(col_from.get()))
        {
            Int64 workdays_before_from = calendar.workdaysBefore(from_const->getValue<Int32>());
            const auto & to_data = assert_cast<const ColumnDate32 &>(*col_to).getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                res_data[i] = calendar.workdaysBefore(to_data[i]) - workdays_before_from;
        }
        else
        {
            const auto & from_data = assert_cast<const ColumnDate32 &>(*col_from).getData();
            const auto & to_data = assert_cast<const ColumnDate32 &>(*col_to).getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                res_data[i] = calendar.workdaysBefore(to_data[i]) - calendar.workdaysBefore(from_data[i]);
        }

        return col_res;
    }

private:
    /// The argument is a constant array, see `getArgumentsThatAreAlwaysConstant`.
    static VectorWithMemoryTracking<Int64> getConstantArray(const ColumnWithTypeAndName & argument)
    {
        Array array = assert_cast<const ColumnConst &>(*argument.column).getValue<Array>();
        VectorWithMemoryTracking<Int64> res;
        res.reserve(array.size());
        for (const Field & element : array)
        {
            if (element.getType() == Field::Types::UInt64)
                res.push_back(static_cast<Int64>(element.safeGet<UInt64>()));
            else
                res.push_back(element.safeGet<Int64>());
        }
        return res;
    }
};

}

REGISTER_FUNCTION(WorkdaysBetween)
{
    FunctionDocumentation::Description description = R"(
Returns the number of workdays between `start_date` and `end_date`.
`start_date` is counted and `end_date` is not, the same as in `dateDiff('day', start_date, end_date)`.
To count both, pass `end_date + INTERVAL 1 DAY`.

A day is a workday if it is not a weekend day and is not listed in `holidays`.
By default, the weekend is Saturday and Sunday.

If `start_date` is after `end_date`, the result is negative.
For `DateTime` and `DateTime64` arguments only the date in the time zone of the argument is used.
    )";
    FunctionDocumentation::Syntax syntax = R"(
workdaysBetween(start_date, end_date[, holidays[, weekend]])
    )";
    FunctionDocumentation::Arguments arguments =
    {
        {"start_date", "The first day of the range.", {"Date", "Date32", "DateTime", "DateTime64"}},
        {"end_date", "The day after the last day of the range.", {"Date", "Date32", "DateTime", "DateTime64"}},
        {"holidays", "Optional. Dates which are not workdays. Must be a constant. Dates can be in any order, can repeat and can fall on weekends.", {"Array(Date)", "Array(Date32)"}},
        {"weekend", "Optional. Days of the week which are not workdays, numbered from 1 (Monday) to 7 (Sunday) as in `toDayOfWeek`. Must be a constant. Default: `[6, 7]`.", {"Array((U)Int*)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the number of workdays from `start_date` up to but not including `end_date`.", {"Int64"}};
    FunctionDocumentation::Examples examples =
    {
        {"Monday to Friday", R"(
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04')) AS res
        )",
        R"(
┌─res─┐
│  10 │
└─────┘
        )"},
        {"With holidays", R"(
SELECT workdaysBetween(
    toDate('2026-12-21'),
    toDate('2027-01-04'),
    [toDate('2026-12-24'), toDate('2026-12-25'), toDate('2026-12-26'), toDate('2027-01-01')]) AS res
        )",
        R"(
┌─res─┐
│   7 │
└─────┘
        )"},
        {"With a Friday and Saturday weekend", R"(
SELECT workdaysBetween(toDate('2026-12-21'), toDate('2027-01-04'), [], [5, 6]) AS res
        )",
        R"(
┌─res─┐
│  10 │
└─────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::DateAndTime;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionWorkdaysBetween>(documentation);
}

}
