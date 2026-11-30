#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <Core/ColumnNumbers.h>
#include <Core/Settings.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool allow_lossy_numeric_supertype;
    extern const SettingsTimezone session_timezone;
}

namespace
{

/// ifNotFinite(x, y) is equivalent to isFinite(x) ? x : y.
class FunctionIfNotFinite final : public IFunction
{
public:
    static constexpr auto name = "ifNotFinite";

    /// Of the `if` it is computed with.
    static constexpr FunctionResultSetting result_settings[]
        = {Setting::use_variant_as_common_type, Setting::allow_lossy_numeric_supertype, Setting::session_timezone};

    explicit FunctionIfNotFinite(ContextPtr context)
        : is_finite(FunctionFactory::instance().get("isFinite", context))
        , if_function(FunctionFactory::instance().get("if", context))
    {
    }

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionIfNotFinite>(context);
    }

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return commonTypeResultDependsOnSetting(setting, arguments, result_type);
    }

    [[nodiscard]] std::string getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t /*number_of_arguments*/) const override { return {0}; }

    /// The result type is that of `if` built in the query context, so it follows
    /// `use_variant_as_common_type` and `allow_lossy_numeric_supertype`; a declarative
    /// `leastSupertype` signature would ignore these settings.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto is_finite_type = is_finite->build({arguments[0]})->getResultType();
        auto if_type = if_function->build({{nullptr, is_finite_type, ""}, arguments[0], arguments[1]})->getResultType();
        return if_type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnsWithTypeAndName is_finite_columns{arguments[0]};
        auto is_finite_func = is_finite->build(is_finite_columns);
        auto res = is_finite_func->execute(is_finite_columns, is_finite_func->getResultType(), input_rows_count, /* dry_run = */ false);

        ColumnsWithTypeAndName if_columns
        {
            {res, is_finite_func->getResultType(), ""},
            arguments[0],
            arguments[1],
        };

        auto func_if = if_function->build(if_columns);
        return func_if->execute(if_columns, result_type, input_rows_count, /* dry_run = */ false);
    }

private:
    FunctionOverloadResolverPtr is_finite;
    FunctionOverloadResolverPtr if_function;
};

}

REGISTER_FUNCTION(IfNotFinite)
{
    FunctionDocumentation::Description description = R"(
Checks whether a floating point value is finite.

You can get a similar result by using the [ternary operator](/reference/functions/regular-functions/conditional-functions#if): `isFinite(x) ? x : y`.
    )";
    FunctionDocumentation::Syntax syntax = "ifNotFinite(x,y)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Value to check if infinite.", {"Float*"}},
        {"y", "Fallback value.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {R"(
- `x` if `x` is finite.
- `y` if `x` is not finite.
    )"};
    FunctionDocumentation::Examples examples = {{"Usage example","SELECT 1/0 AS infimum, ifNotFinite(infimum,42)","inf\t42"}};
    FunctionDocumentation::IntroducedIn introduced_in = {20, 3};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionIfNotFinite>(documentation);
}

}

