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


class FunctionArrayResize final : public IFunction
{
public:
    static constexpr auto name = "arrayResize";
    /// `session_timezone`: the common type of a `Date32` and a `DateTime` is a `DateTime64` in the time zone of the session.
    static constexpr FunctionResultSetting result_settings[] = {Setting::session_timezone};

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return commonTypeResultDependsOnSetting(setting, arguments, result_type);
    }
    static FunctionPtr createImpl() { return std::make_shared<FunctionArrayResize>(); }
    static FunctionPtr create(ContextPtr) { return createImpl(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Documentation-only signature (the function overrides
    /// `getReturnTypeImpl(ColumnsWithTypeAndName)` so the DSL is bypassed at
    /// type-check time). The runtime additionally rejects a Nullable size argument.
    [[nodiscard]] String getSignatureString() const override
    {
        return
            "(NULL, Any, Any) -> NULL"
            " OR (NULL, Any) -> NULL"
            " OR (Array(T), Number) -> Array(T)"
            " OR (Array(T), Number, V) -> Array(leastSupertype(T, V))";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override;
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type, size_t input_rows_count) const override;
};

}
