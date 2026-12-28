#pragma once
#include <Core/Settings.h>
#include <Functions/IFunctionDateOrDateTime.h>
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
class FunctionDateOrDateTimeToDateOrDate32 final : public IFunctionDateOrDateTime<Transform>
{
private:
    const bool enable_extended_results_for_datetime_functions = false;

public:
    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionDateOrDateTimeToDateOrDate32>(context_);
    }

    explicit FunctionDateOrDateTimeToDateOrDate32(ContextPtr context_)
        : enable_extended_results_for_datetime_functions(context_->getSettingsRef()[Setting::enable_extended_results_for_datetime_functions])
    {
    }

    [[nodiscard]] bool isIdempotent(const ColumnsWithTypeAndName & sample_columns) const override
    {
        /// The result, a date, cannot be the argument of a call with a time zone. Without extended results, a value outside of the range
        /// of `Date` is clamped to its limit, which can be in the middle of the period.
        const WhichDataType which(removeLowCardinalityAndNullable(sample_columns[0].type));
        return sample_columns.size() == 1 && (which.isDate() || which.isDateTime() || enable_extended_results_for_datetime_functions);
    }

    [[nodiscard]] String getSignatureString() const override
    {
        /// `checkArguments(..., is_result_type_date_or_date32=true)` originally disallowed a
        /// timezone arg when the 1st argument was Date or Date32; only DateTime/DateTime64
        /// inputs accept the optional 2nd argument. The return type doesn't carry the timezone
        /// (Date and Date32 have no tz field), so `[const tz String]` is enough.
        ///
        /// When extended results are enabled, Date32 and DateTime64 inputs return Date32
        /// instead of Date.
        if (enable_extended_results_for_datetime_functions)
        {
            return
                "(Date) -> Date"
                " OR (DateTime, [const tz String]) -> Date"
                " OR (Date32) -> Date32"
                " OR (DateTime64, [const tz String]) -> Date32";
        }
        return
            "(Date | Date32) -> Date"
            " OR (DateTime | DateTime64, [const tz String]) -> Date";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// Preserve the legacy rejection of an explicitly provided empty timezone for the
        /// DateTime/DateTime64 inputs that accept the optional 2nd argument.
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
            return DateTimeTransformImpl<DataTypeDate, DataTypeDate, Transform>::execute(arguments, result_type, input_rows_count);
        if (which.isDate32())
        {
            if (enable_extended_results_for_datetime_functions)
                return DateTimeTransformImpl<DataTypeDate32, DataTypeDate32, Transform, /*is_extended_result*/ true>::execute(
                    arguments, result_type, input_rows_count);
            return DateTimeTransformImpl<DataTypeDate32, DataTypeDate, Transform>::execute(arguments, result_type, input_rows_count);
        }
        if (which.isDateTime())
            return DateTimeTransformImpl<DataTypeDateTime, DataTypeDate, Transform>::execute(arguments, result_type, input_rows_count);
        if (which.isDateTime64())
        {
            const auto scale = static_cast<const DataTypeDateTime64 *>(from_type)->getScale();

            const TransformDateTime64<Transform> transformer(scale);
            if (enable_extended_results_for_datetime_functions)
                return DateTimeTransformImpl<DataTypeDateTime64, DataTypeDate32, decltype(transformer), /*is_extended_result*/ true>::
                    execute(arguments, result_type, input_rows_count, transformer);
            return DateTimeTransformImpl<DataTypeDateTime64, DataTypeDate, decltype(transformer)>::execute(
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
