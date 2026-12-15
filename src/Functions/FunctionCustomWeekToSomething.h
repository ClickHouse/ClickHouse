#pragma once
#include <Core/Settings.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/IFunctionCustomWeek.h>

namespace DB
{
namespace Setting
{
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}


/// See CustomWeekTransforms.h
template <typename ToDataType, typename Transform>
class FunctionCustomWeekToSomething final : public IFunctionCustomWeek<Transform>
{
public:
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionCustomWeekToSomething>(); }

    /// `session_timezone`: text without a time zone argument is parsed in the time zone of the session.
    static constexpr FunctionResultSetting result_settings[] = {Setting::session_timezone};

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & /*setting*/, const DataTypes & arguments, const DataTypePtr & /*result_type*/) const override
    {
        return !arguments.empty() && arguments.size() < 3 && isStringOrFixedString(removeNullable(removeLowCardinality(arguments[0])));
    }

    [[nodiscard]] String getSignatureString() const override
    {
        const String to = ToDataType{}.getName();
        const String input_matcher = Transform::value_may_be_string
            ? "Date | Date32 | DateTime | DateTime64 | String"
            : "Date | Date32 | DateTime | DateTime64";
        /// The optional `mode` and `timezone` arguments are positional (see
        /// `IFunctionCustomWeek::checkArguments`): argument 2 is always the `week_mode` (`UInt8`)
        /// and argument 3 the `timezone` (`String`). Both are always constant
        /// (see `IFunctionCustomWeek::getArgumentsThatAreAlwaysConstant`), so encode them as `const`.
        /// Spell the legal arities as explicit alternatives rather than two independent optional
        /// groups `[const UInt8], [const String]`, which would let a two-argument call skip the
        /// `UInt8` mode and bind a timezone string in the mode position — e.g.
        /// `toYearWeek(ts, 'Asia/Istanbul')` must be rejected, not silently treated as a mode.
        return "(" + input_matcher + ") -> " + to
             + " OR (" + input_matcher + ", const UInt8) -> " + to
             + " OR (" + input_matcher + ", const UInt8, const String) -> " + to;
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<ToDataType>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IDataType * from_type = arguments[0].type.get();
        WhichDataType which(from_type);

        if (which.isDate())
            return CustomWeekTransformImpl<DataTypeDate, ToDataType>::execute(arguments, result_type, input_rows_count, Transform{});
        if (which.isDate32())
            return CustomWeekTransformImpl<DataTypeDate32, ToDataType>::execute(arguments, result_type, input_rows_count, Transform{});
        if (which.isDateTime())
            return CustomWeekTransformImpl<DataTypeDateTime, ToDataType>::execute(arguments, result_type, input_rows_count, Transform{});
        if (which.isDateTime64())
            return CustomWeekTransformImpl<DataTypeDateTime64, ToDataType>::execute(
                arguments,
                result_type,
                input_rows_count,
                TransformDateTime64<Transform>{assert_cast<const DataTypeDateTime64 *>(from_type)->getScale()});
        if (Transform::value_may_be_string && which.isString())
            return CustomWeekTransformImpl<DataTypeString, ToDataType>::execute(arguments, result_type, input_rows_count, Transform{});
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument of function {}",
            arguments[0].type->getName(),
            this->getName());
    }

};

}
