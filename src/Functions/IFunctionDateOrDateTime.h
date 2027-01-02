#pragma once
#include <Common/IntervalKind.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>

#include <Functions/IFunction.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <Functions/DateTimeTransforms.h>
#include <Functions/TransformDateTime64.h>

#include <Functions/TransformTime64.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

class FunctionDateOrDateTimeBase : public IFunction
{
    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override
    {
        return true;
    }

protected:
    /// True iff this function is a calendar-field extractor (`toYear`, `toMonth`,
    /// `toDayOfMonth`, ...) that supports PostgreSQL-style
    /// `EXTRACT(<unit> FROM INTERVAL ...)` on a matching-kind interval. Other
    /// `FunctionDateOrDateTimeToSomething`-shaped transforms (e.g.
    /// `toStartOfDay`, `toUnixTimestamp`) keep rejecting `Interval`.
    [[nodiscard]] bool acceptsIntervalArgument() const
    {
        IntervalKind unused;
        return IntervalKind::tryParseFromNameOfFunctionExtractTimePart(getName(), unused);
    }

    static bool isAcceptableFirstArgument(const DataTypePtr & type, bool accept_interval)
    {
        return isDateOrDate32OrDateTimeOrDateTime64(type) || (accept_interval && isInterval(type));
    }

    void checkArguments(const ColumnsWithTypeAndName & arguments, bool is_result_type_date_or_date32) const
    {
        const bool accept_interval = acceptsIntervalArgument();
        const char * expected = accept_interval
            ? "Date, Date32, DateTime, DateTime64 or Interval"
            : "Date, Date32, DateTime or DateTime64";
        if (arguments.size() == 1)
        {
            if (!isAcceptableFirstArgument(arguments[0].type, accept_interval))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument of function {}. Should be {}",
                    arguments[0].type->getName(), getName(), expected);
        }
        else if (arguments.size() == 2)
        {
            if (!isAcceptableFirstArgument(arguments[0].type, accept_interval))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument of function {}. Should be {}",
                    arguments[0].type->getName(), getName(), expected);
            if (!isString(arguments[1].type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} supports 1 or 2 arguments. The optional 2nd argument must be "
                    "a constant string with a timezone name",
                    getName());
            if (isInterval(arguments[0].type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "The timezone argument of function {} is not allowed when the 1st argument is an Interval",
                    getName());
            if (isDateOrDate32(arguments[0].type) && is_result_type_date_or_date32)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "The timezone argument of function {} is allowed only when the 1st argument has the type DateTime or DateTime64",
                    getName());
        }
        else
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 1 or 2",
                getName(), arguments.size());
    }
};

template <typename Transform>
class IFunctionDateOrDateTime : public FunctionDateOrDateTimeBase
{
public:
    static constexpr auto name = Transform::name;
    [[nodiscard]] String getName() const override { return name; }

    /// The result is calculated in a time zone, so it is as stable as the time zone. See `getStabilityOfDateTimeFunction`.
    /// A transform that does not use the time zone (such as `toStartOfSecond`) is stable: a time zone of the argument
    /// or an explicit time zone argument only labels the result and does not change the stored value.
    [[nodiscard]] FunctionStability getStability(const ColumnsWithTypeAndName & arguments) const override
    {
        if constexpr (requires { Transform::uses_time_zone; })
        {
            if constexpr (!Transform::uses_time_zone)
                return FunctionStability::Stable;
        }
        return getStabilityOfDateTimeFunction(arguments, /*time_zone_arg_num=*/ 1, /*datetime_arg_num=*/ 0, usesTimeZoneForDates());
    }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        if constexpr (std::is_same_v<typename Transform::FactorTransform, ZeroTransform>)
        {
            return { .is_monotonic = true, .is_always_monotonic = true };
        }
        else
        {
            const IFunction::Monotonicity is_monotonic = { .is_monotonic = true };
            const IFunction::Monotonicity is_not_monotonic;

            if (left.isNull() || right.isNull())
                return is_not_monotonic;

            const auto * type_ptr = &type;

            if (const auto * lc_type = checkAndGetDataType<DataTypeLowCardinality>(type_ptr))
                type_ptr = lc_type->getDictionaryType().get();

            if (const auto * nullable_type = checkAndGetDataType<DataTypeNullable>(type_ptr))
                type_ptr = nullable_type->getNestedType().get();

            /// `LowCardinality` and `Nullable` carry no time zone of their own.
            const DateLUTImpl * date_lut = &DateLUT::instance();
            if (const auto * timezone = dynamic_cast<const TimezoneMixin *>(type_ptr))
                date_lut = &timezone->getTimeZone();

            /// The function is monotonous on the [left, right] segment, if the factor transformation returns the same values for them.

            if (checkAndGetDataType<DataTypeDate>(type_ptr))
            {
                return Transform::FactorTransform::execute(UInt16(left.safeGet<UInt64>()), *date_lut)
                    == Transform::FactorTransform::execute(UInt16(right.safeGet<UInt64>()), *date_lut)
                    ? is_monotonic : is_not_monotonic;
            }
            if (checkAndGetDataType<DataTypeDate32>(type_ptr))
            {
                return extendedFactorForMonotonicity<typename Transform::FactorTransform>(Int32(left.safeGet<UInt64>()), *date_lut)
                        == extendedFactorForMonotonicity<typename Transform::FactorTransform>(Int32(right.safeGet<UInt64>()), *date_lut)
                    ? is_monotonic
                    : is_not_monotonic;
            }
            if (checkAndGetDataType<DataTypeDateTime>(type_ptr))
            {
                return Transform::FactorTransform::execute(UInt32(left.safeGet<UInt64>()), *date_lut)
                        == Transform::FactorTransform::execute(UInt32(right.safeGet<UInt64>()), *date_lut)
                    ? is_monotonic
                    : is_not_monotonic;
            }
            if (checkAndGetDataType<DataTypeTime>(type_ptr))
            {
                return Transform::FactorTransform::execute(UInt32(left.safeGet<UInt64>()), *date_lut)
                        == Transform::FactorTransform::execute(UInt32(right.safeGet<UInt64>()), *date_lut)
                    ? is_monotonic
                    : is_not_monotonic;
            }
            if (checkAndGetDataType<DataTypeTime64>(type_ptr))
            {
                const auto & left_time = left.safeGet<Time64>();
                TransformTime64<typename Transform::FactorTransform> transformer_left(left_time.getScale());

                const auto & right_time = right.safeGet<Time64>();
                TransformTime64<typename Transform::FactorTransform> transformer_right(right_time.getScale());

                return transformer_left.execute(left_time.getValue(), *date_lut)
                        == transformer_right.execute(right_time.getValue(), *date_lut)
                    ? is_monotonic
                    : is_not_monotonic;
            }

            if (!checkAndGetDataType<DataTypeDateTime64>(type_ptr))
                return is_not_monotonic;

            const auto & left_date_time = left.safeGet<DateTime64>();
            TransformDateTime64<typename Transform::FactorTransform> transformer_left(left_date_time.getScale());

            const auto & right_date_time = right.safeGet<DateTime64>();
            TransformDateTime64<typename Transform::FactorTransform> transformer_right(right_date_time.getScale());

            /// Use the unclamped extended result so pre-epoch values keep distinct, order-preserving
            /// factors (see extendedFactorForMonotonicity).
            if constexpr (requires { Transform::FactorTransform::executeExtendedResult(Int64{}, *date_lut); })
                return transformer_left.executeExtendedResult(left_date_time.getValue(), *date_lut)
                        == transformer_right.executeExtendedResult(right_date_time.getValue(), *date_lut)
                    ? is_monotonic
                    : is_not_monotonic;
            else
                return transformer_left.execute(left_date_time.getValue(), *date_lut)
                        == transformer_right.execute(right_date_time.getValue(), *date_lut)
                    ? is_monotonic
                    : is_not_monotonic;
        }
    }

    [[nodiscard]] bool hasInformationAboutPreimage() const override
    {
        if constexpr (requires { Transform::hasPreimage(); })
            return Transform::hasPreimage();

        return false;
    }

    [[nodiscard]] FieldIntervalPtr getPreimage(const IDataType & type, const Field & point) const override
    {
        if constexpr (requires { Transform::hasPreimage(); })
        {
            if constexpr (Transform::hasPreimage())
                return Transform::getPreimage(type, point);
        }

        return IFunction::getPreimage(type, point);
    }

protected:
    /// Whether the function turns a `Date` or a `Date32` into a point in time, which takes the time zone.
    /// The calendar functions, such as `toYYYYMM` and `toMonday`, do not: for a date they give the same result
    /// in every time zone. A transform that does declares `uses_time_zone_for_dates`, and a function
    /// that returns a date with time overrides this.
    [[nodiscard]] virtual bool usesTimeZoneForDates() const
    {
        return requires { Transform::uses_time_zone_for_dates; };
    }
};

}
