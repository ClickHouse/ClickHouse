#pragma once

#include <Core/Settings.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/IFunctionDateOrDateTime.h>
#include <Interpreters/Context.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_extended_results_for_datetime_functions;
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

template <typename Transform>
class FunctionDateOrDateTimeToDateTimeOrDateTime64 final : public IFunctionDateOrDateTime<Transform>
{
private:
    const bool enable_extended_results_for_datetime_functions = false;

public:
    static constexpr FunctionResultSetting result_settings[]
        = {Setting::enable_extended_results_for_datetime_functions, Setting::session_timezone};

    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionDateOrDateTimeToDateTimeOrDateTime64>(context_);
    }

    explicit FunctionDateOrDateTimeToDateTimeOrDateTime64(ContextPtr context_)
        : enable_extended_results_for_datetime_functions(context_->getSettingsRef()[Setting::enable_extended_results_for_datetime_functions])
    {
    }

    [[nodiscard]] String getSignatureString() const override
    {
        /// When extended results are enabled, Date32 and DateTime64 inputs get a DateTime64 return
        /// whose scale comes from the source (or default 3 for Date32). Other inputs return DateTime.
        if (enable_extended_results_for_datetime_functions)
        {
            const String date = transformSupportsDate<Transform>() ? "Date | " : "";
            const String date32 = transformSupportsDate<Transform>() ? "Date32 | " : "";
            return
                "(T : " + date + "DateTime) -> DateTime(timezoneOf(T))"
                " OR (" + date + "DateTime, const tz String) -> DateTime(tz)"
                " OR (T : " + date32 + "DateTime64) -> DateTime64(scaleOf(T), timezoneOf(T))"
                " OR (T : " + date32 + "DateTime64, const tz String) -> DateTime64(scaleOf(T), tz)";
        }
        const String arg{firstArgumentTypeClass<Transform>()};
        return
            "(T : " + arg + ") -> DateTime(timezoneOf(T))"
            " OR (" + arg + ", const tz String) -> DateTime(tz)";
    }

    /// A `Date` becomes a time in the time zone of the session, e.g. `toStartOfDay(d)`.
    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return arguments.empty() || conversionResultDependsOnSetting(setting, arguments[0], result_type, /*creates_result_type=*/ false);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// Preserve the legacy rejection of an explicitly provided empty timezone; the DSL
        /// `DateTime(tz)` / `DateTime64(scale, tz)` type functions silently fall back to the
        /// server timezone when tz == ''.
        /// The check runs after the signature has accepted the arguments, so a 2nd argument of a
        /// wrong type is reported by the signature, not by the timezone extractor.
        auto result = IFunction::getReturnTypeImpl(arguments);
        if (arguments.size() == 2 && extractTimeZoneNameFromFunctionArguments(arguments, 1, 0, false).empty())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Function {} supports a 2nd argument (optional) that must be a valid time zone",
                this->getName());
        return result;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IDataType * from_type = arguments[0].type.get();
        WhichDataType which(from_type);
        if (which.isDate())
            return DateTimeTransformImpl<DataTypeDate, DataTypeDateTime, Transform>::execute(arguments, result_type, input_rows_count);
        if (which.isDate32())
        {
            if (enable_extended_results_for_datetime_functions)
                return DateTimeTransformImpl<DataTypeDate32, DataTypeDateTime64, Transform, /*is_extended_result*/ true>::execute(
                    arguments, result_type, input_rows_count);
            return DateTimeTransformImpl<DataTypeDate32, DataTypeDateTime, Transform>::execute(arguments, result_type, input_rows_count);
        }
        if (which.isDateTime())
            return DateTimeTransformImpl<DataTypeDateTime, DataTypeDateTime, Transform>::execute(arguments, result_type, input_rows_count);
        if (which.isDateTime64())
        {
            const auto scale = static_cast<const DataTypeDateTime64 *>(from_type)->getScale();

            const TransformDateTime64<Transform> transformer(scale);
            if (enable_extended_results_for_datetime_functions)
                return DateTimeTransformImpl<DataTypeDateTime64, DataTypeDateTime64, decltype(transformer), /*is_extended_result*/ true>::
                    execute(arguments, result_type, input_rows_count, transformer);
            return DateTimeTransformImpl<DataTypeDateTime64, DataTypeDateTime, decltype(transformer)>::execute(
                arguments, result_type, input_rows_count, transformer);
        }
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument of function {}",
            arguments[0].type->getName(),
            this->getName());
    }

};

}
