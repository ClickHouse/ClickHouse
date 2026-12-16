#pragma once

#include <Core/Settings.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{
namespace Setting
{
    extern const SettingsTimezone session_timezone;
}


/// arrayConcat(arr1, ...) - concatenate arrays.
class FunctionArrayConcat final : public IFunction
{
public:
    static constexpr auto name = "arrayConcat";
    /// `session_timezone`: the common type of a `Date32` and a `DateTime` is a `DateTime64` in the time zone of the session.
    static constexpr FunctionResultSetting result_settings[] = {Setting::session_timezone};

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return setting == FunctionResultSetting(Setting::session_timezone) && commonTypeResultDependsOnSetting(setting, arguments, result_type);
    }
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayConcat>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(T : Array, ...) -> leastSupertype(T, ...)";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
};

}
