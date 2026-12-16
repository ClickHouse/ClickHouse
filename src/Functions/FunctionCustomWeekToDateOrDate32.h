#pragma once
#include <Core/Settings.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunctionCustomWeek.h>
#include <Interpreters/Context.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_extended_results_for_datetime_functions;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

template <typename Transform>
class FunctionCustomWeekToDateOrDate32 final : public IFunctionCustomWeek<Transform>
{
private:
    const bool enable_extended_results_for_datetime_functions = false;

public:
    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionCustomWeekToDateOrDate32>(context);
    }

    explicit FunctionCustomWeekToDateOrDate32(ContextPtr context)
        : enable_extended_results_for_datetime_functions(context->getSettingsRef()[Setting::enable_extended_results_for_datetime_functions])
    {
    }

    /// Documentation-only — covers `toStartOfWeek` and `toLastDayOfWeek`.
    /// The result is `Date` by default, or `Date32` when the input is
    /// `Date32`/`DateTime64` and `enable_extended_results_for_datetime_functions`
    /// is set — a runtime-setting-dependent choice the DSL can't express.
    [[nodiscard]] String getSignatureString() const override
    {
        /// The optional `mode` and `timezone` arguments are positional (see
        /// `IFunctionCustomWeek::checkArguments`): argument 2 is always the `week_mode` (`UInt8`)
        /// and argument 3 the `timezone` (`String`); both are always constant
        /// (see `IFunctionCustomWeek::getArgumentsThatAreAlwaysConstant`), so encode them as `const`.
        /// Spell the legal arities as explicit alternatives rather than two independent optional
        /// groups `[const UInt8], [const String]`, which would let a two-argument call skip the
        /// `UInt8` mode and bind a timezone string in the mode position.
        return "(Date | Date32 | DateTime | DateTime64 | String) -> Date"
               " OR (Date | Date32 | DateTime | DateTime64 | String, const UInt8) -> Date"
               " OR (Date | Date32 | DateTime | DateTime64 | String, const UInt8, const String) -> Date";
    }

    /// Only a `Date32` or a `DateTime64` argument gets a wider result with `enable_extended_results_for_datetime_functions`.
    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return arguments.empty() || conversionResultDependsOnSetting(setting, arguments[0], result_type, /*creates_result_type=*/ false);
    }

    /// The declarative signature above is documentation-only: the exact result type is not
    /// expressible in the DSL, so the `ColumnsWithTypeAndName` override below is authoritative.
    /// Route the types-only path to it as well, so the base
    /// `IFunction::getReturnTypeImpl(DataTypes)` never applies the documentation string (which
    /// would reject valid calls or evaluate an uncaptured return-type name).
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        this->checkArguments(arguments, /*is_result_type_date_or_date32*/ true, Transform::value_may_be_string);

        const IDataType * from_type = arguments[0].type.get();
        WhichDataType which(from_type);
        if ((which.isDate32() || which.isDateTime64()) && enable_extended_results_for_datetime_functions)
            return make_intrusive<DataTypeDate32>();
        return make_intrusive<DataTypeDate>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IDataType * from_type = arguments[0].type.get();
        WhichDataType which(from_type);

        if (which.isDate())
            return CustomWeekTransformImpl<DataTypeDate, DataTypeDate>::execute(arguments, result_type, input_rows_count, Transform{});
        if (which.isDate32())
        {
            if (enable_extended_results_for_datetime_functions)
                return CustomWeekTransformImpl<DataTypeDate32, DataTypeDate32, /*is_extended_result*/ true>::execute(
                    arguments, result_type, input_rows_count, Transform{});
            return CustomWeekTransformImpl<DataTypeDate32, DataTypeDate>::execute(arguments, result_type, input_rows_count, Transform{});
        }
        if (which.isDateTime())
            return CustomWeekTransformImpl<DataTypeDateTime, DataTypeDate>::execute(arguments, result_type, input_rows_count, Transform{});
        if (which.isDateTime64())
        {
            if (enable_extended_results_for_datetime_functions)
                return CustomWeekTransformImpl<DataTypeDateTime64, DataTypeDate32, /*is_extended_result*/ true>::execute(
                    arguments,
                    result_type,
                    input_rows_count,
                    TransformDateTime64<Transform>{assert_cast<const DataTypeDateTime64 *>(from_type)->getScale()});
            return CustomWeekTransformImpl<DataTypeDateTime64, DataTypeDate>::execute(
                arguments,
                result_type,
                input_rows_count,
                TransformDateTime64<Transform>{assert_cast<const DataTypeDateTime64 *>(from_type)->getScale()});
        }
        if (Transform::value_may_be_string && which.isString())
            return CustomWeekTransformImpl<DataTypeString, DataTypeDate>::execute(
                arguments, result_type, input_rows_count, Transform{}); // TODO
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument of function {}",
            arguments[0].type->getName(),
            this->getName());
    }

};

}
