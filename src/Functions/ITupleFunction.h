#pragma once

#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <Core/Settings.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool decimal_check_overflow;
    extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

class ITupleFunction : public IFunction
{
protected:
    ContextPtr context;

public:
    /// The elements are computed by `plus`, `minus` and the other arithmetic functions, which declare these settings.
    static constexpr FunctionResultSetting result_settings[]
        = {Setting::decimal_check_overflow, Setting::date_time_overflow_behavior, Setting::session_timezone};

    explicit ITupleFunction(ContextPtr context_) : context(context_) {}

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return arithmeticResultDependsOnSetting(setting, arguments, result_type);
    }

    [[nodiscard]] Columns getTupleElements(const IColumn & column) const
    {
        if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
            return convertConstTupleToConstantElements(*const_column);

        if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column))
        {
            Columns columns(column_tuple->tupleSize());
            for (size_t i = 0; i < columns.size(); ++i)
                columns[i] = column_tuple->getColumnPtr(i);
            return columns;
        }

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument of function {} should be tuples, got {}",
                        getName(), column.getName());
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// The scalar functions applied to the elements throw for some values (a zero divisor, a decimal
    /// overflow, a string that is not a date), so only the values that the rows hold may be evaluated.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
};
}
