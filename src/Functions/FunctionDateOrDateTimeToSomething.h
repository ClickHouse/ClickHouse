#pragma once
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/IFunctionDateOrDateTime.h>
#include <Interpreters/castColumn.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NOT_IMPLEMENTED;
}

/// See DateTimeTransforms.h
template <typename ToDataType, typename Transform>
class FunctionDateOrDateTimeToSomething : public IFunctionDateOrDateTime<Transform>
{
public:
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionDateOrDateTimeToSomething>(); }

    [[nodiscard]] String getSignatureString() const override
    {
        const String arg{firstArgumentTypeClass<Transform>()};
        if constexpr (std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            /// Timezone is optional. When the 2nd argument is present it is attached to the
            /// return type; otherwise the source argument's own time zone is propagated
            /// (e.g. `toStartOfHour(x::DateTime('UTC'))` stays `DateTime('UTC')`).
            return "(T : " + arg + ") -> DateTime(timezoneOf(T))"
                   " OR (T : " + arg + ", const tz String) -> DateTime(tz)";
        }
        else if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
        {
            /// Scale is the source scale (default 3 for non-DateTime64 sources), possibly
            /// bumped up by transforms that operate at finer-than-source precision.
            String min_scale;
            if constexpr (std::is_same_v<ToStartOfMillisecondImpl, Transform>)
                min_scale = "3";
            else if constexpr (std::is_same_v<ToStartOfMicrosecondImpl, Transform>)
                min_scale = "6";
            else if constexpr (std::is_same_v<ToStartOfNanosecondImpl, Transform>)
                min_scale = "9";

            const String scale_expr = min_scale.empty()
                ? "scaleOf(T)"
                : "max(scaleOf(T), " + min_scale + ")";

            return "(T : " + arg + ") -> DateTime64(" + scale_expr + ", timezoneOf(T))"
                   " OR (T : " + arg + ", const tz String) -> DateTime64(" + scale_expr + ", tz)";
        }
        else if constexpr (std::is_same_v<ToDataType, DataTypeTime64>)
        {
            String min_scale;
            if constexpr (std::is_same_v<ToStartOfMillisecondImpl, Transform>)
                min_scale = "3";
            else if constexpr (std::is_same_v<ToStartOfMicrosecondImpl, Transform>)
                min_scale = "6";
            else if constexpr (std::is_same_v<ToStartOfNanosecondImpl, Transform>)
                min_scale = "9";

            const String scale_expr = min_scale.empty()
                ? "scaleOf(T)"
                : "max(scaleOf(T), " + min_scale + ")";

            /// DataTypeTime64 doesn't carry a timezone of its own, but the 2nd arg is still
            /// accepted. Since both branches return the same shape, an optional group works.
            return "(T : " + arg + ", [const tz String]) -> Time64(" + scale_expr + ")";
        }
        else
        {
            return "(" + arg + ", [String]) -> " + ToDataType{}.getName();
        }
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
        /// For Interval operands, validate the kind match here (at type
        /// analysis) rather than only in `executeImpl`, so an invalid
        /// expression like `toHour(<IntervalDay>)` is rejected before it can
        /// be captured in a view's column type. Return the raw stored value
        /// as `Int64`: the function's natural return type (e.g. `UInt8` for
        /// `toDayOfMonth`) is sized for a calendar-field range (1..31), not
        /// for arbitrary interval magnitudes or negative values, so widening
        /// to `Int64` avoids silent overflow/wrap. The DSL signature describes
        /// only the date/time argument shapes, so Interval is handled here.
        if (!arguments.empty() && isInterval(arguments[0].type))
        {
            /// The signature is bypassed in this branch, so enforce the argument count and
            /// reject a timezone argument here, as for the date/time shapes.
            constexpr bool result_is_date_or_date32 = (std::is_same_v<ToDataType, DataTypeDate> || std::is_same_v<ToDataType, DataTypeDate32>);
            this->checkArguments(arguments, result_is_date_or_date32);

            IntervalKind required;
            if (!IntervalKind::tryParseFromNameOfFunctionExtractTimePart(this->getName(), required))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} does not support Interval arguments",
                    this->getName());

            const auto & interval_type = static_cast<const DataTypeInterval &>(*arguments[0].type);
            if (interval_type.getKind() != required)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Cannot extract {} from {}: the interval's unit does not match the requested unit",
                    required.toLowercasedKeyword(),
                    interval_type.getName());

            return make_intrusive<DataTypeInt64>();
        }

        /// Preserve the legacy rejection of an explicitly provided empty timezone for the
        /// `DateTime`-returning transforms; the DSL `DateTime(tz)` type function silently
        /// falls back to the server timezone when tz == ''. The `DateTime64` / `Time64`
        /// transforms accepted an empty 2nd argument on master, so they are left untouched.
        /// The check runs after the signature has accepted the arguments, so a 2nd argument of a
        /// wrong type is reported by the signature, not by the timezone extractor.
        auto result = IFunction::getReturnTypeImpl(arguments);
        if constexpr (std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            if (arguments.size() == 2 && extractTimeZoneNameFromFunctionArguments(arguments, 1, 0, false).empty())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} supports a 2nd argument (optional) that must be a valid time zone", this->getName());
        }
        return result;
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        /// If result type is DateTime or DateTime64 we don't know the timezone and scale without argument types.
        /// Keep this branch as the `if constexpr` so `make_intrusive<ToDataType>()` is not instantiated
        /// for types without a default constructor (e.g. DataTypeDateTime64).
        if constexpr (std::is_same_v<ToDataType, DataTypeDateTime> || std::is_same_v<ToDataType, DataTypeTime> || std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>)
            return nullptr;
        else
        {
            /// Extract-capable functions widen to Int64 for Interval; the narrow `ToDataType`
            /// would wrap an out-of-range interval. Int64 fits every supported result.
            if (this->acceptsIntervalArgument())
                return make_intrusive<DataTypeInt64>();
            return make_intrusive<ToDataType>();
        }
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IDataType * from_type = arguments[0].type.get();

        if (isInterval(*from_type))
            return executeOnInterval(arguments, result_type, input_rows_count);
        if (isDate(*from_type))
            return DateTimeTransformImpl<DataTypeDate, ToDataType, Transform>::execute(arguments, result_type, input_rows_count);
        if (isDate32(*from_type))
            return DateTimeTransformImpl<DataTypeDate32, ToDataType, Transform>::execute(arguments, result_type, input_rows_count);
        if (isTime(*from_type))
            return DateTimeTransformImpl<DataTypeTime, ToDataType, Transform>::execute(arguments, result_type, input_rows_count);
        if (isTime64(*from_type))
        {
            const auto scale = static_cast<const DataTypeTime64 *>(from_type)->getScale();
            const TransformTime64<Transform> transformer(scale);
            return DateTimeTransformImpl<DataTypeTime64, ToDataType, decltype(transformer)>::execute(
                arguments, result_type, input_rows_count, transformer);
        }
        if (isDateTime(*from_type))
            return DateTimeTransformImpl<DataTypeDateTime, ToDataType, Transform>::execute(arguments, result_type, input_rows_count);
        if (isDateTime64(*from_type))
        {
            const auto scale = static_cast<const DataTypeDateTime64 *>(from_type)->getScale();
            const TransformDateTime64<Transform> transformer(scale);
            return DateTimeTransformImpl<DataTypeDateTime64, ToDataType, decltype(transformer)>::execute(
                arguments, result_type, input_rows_count, transformer);
        }
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument of function {}",
            arguments[0].type->getName(),
            this->getName());
    }

private:
    /// PostgreSQL-style `EXTRACT(<unit> FROM INTERVAL ...)`: kind matching is
    /// validated in `getReturnTypeImpl`, so here we just return the underlying
    /// Int64 values cast to the function's result type.
    [[nodiscard]] ColumnPtr executeOnInterval(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t /*input_rows_count*/) const
    {
        return castColumn(arguments[0], result_type);
    }

public:
    [[nodiscard]] bool hasInformationAboutPreimage() const override { return Transform::hasPreimage(); }

    [[nodiscard]] FieldIntervalPtr getPreimage(const IDataType & type, const Field & point) const override
    {
        if constexpr (Transform::hasPreimage())
            return Transform::getPreimage(type, point);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Function {} has no information about its preimage",
                Transform::name);
    }

};

/// A call with a time zone argument runs in that time zone, not in the time zone of its first argument,
/// so a `DateTime` argument is asked about monotonicity in that time zone.
template <typename Function>
class FunctionDateOrDateTimeWithTimeZone final : public Function
{
public:
    explicit FunctionDateOrDateTimeWithTimeZone(const ColumnPtr & time_zone)
    {
        if (const auto * constant = checkAndGetColumn<ColumnConst>(time_zone.get()))
        {
            const Field value = constant->getField();
            if (value.getType() == Field::Types::String && DateLUTImpl::isSupportedTimeZoneName(value.safeGet<String>()))
                type_with_time_zone = make_intrusive<DataTypeDateTime>(value.safeGet<String>());
        }
    }

    [[nodiscard]] IFunction::Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        if (!isDateTime(removeNullable(removeLowCardinality(type))))
            return Function::getMonotonicityForRange(type, left, right);
        if (!type_with_time_zone)
            return {};
        return Function::getMonotonicityForRange(*type_with_time_zone, left, right);
    }

private:
    DataTypePtr type_with_time_zone;
};

/// Builds a call with a time zone argument as `FunctionDateOrDateTimeWithTimeZone`.
template <typename Function>
class FunctionDateOrDateTimeOverloadResolver final : public FunctionToOverloadResolverAdaptor
{
public:
    static constexpr auto name = Function::name;
    using FunctionToOverloadResolverAdaptor::FunctionToOverloadResolverAdaptor;

    static FunctionOverloadResolverPtr create(ContextPtr context)
    {
        return std::make_unique<FunctionDateOrDateTimeOverloadResolver>(Function::create(context));
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
    {
        if (arguments.size() != 2)
            return FunctionToOverloadResolverAdaptor::buildImpl(arguments, result_type);
        auto function = std::make_shared<FunctionDateOrDateTimeWithTimeZone<Function>>(arguments[1].column);
        return FunctionToOverloadResolverAdaptor(std::move(function)).buildImpl(arguments, result_type);
    }
};

}
