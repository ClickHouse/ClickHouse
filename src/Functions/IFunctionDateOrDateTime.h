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

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>

#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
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

public:
    /// Whether `function` is a function of this family, which takes an optional constant time zone as its second argument.
    static bool isDateOrDateTimeFunction(const IFunctionBase & function)
    {
        const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(&function);
        return adaptor && dynamic_cast<const FunctionDateOrDateTimeBase *>(adaptor->getFunction().get());
    }

    /// The name of the time zone in the constant time zone argument `column` named `name`, or `std::nullopt`
    /// if it is NULL, so the function returns NULL for every row. The argument can be `Nullable` or
    /// `LowCardinality`: the default implementation for NULLs unwraps it when the function is executed.
    static std::optional<String> tryGetConstantTimeZoneName(const ColumnPtr & column, const String & name)
    {
        ColumnPtr value = isColumnConst(*column)
            ? assert_cast<const ColumnConst &>(*column).getDataColumnPtr()
            : column->cloneResized(1);
        value = value->convertToFullColumnIfLowCardinality();
        if (value->isNullAt(0))
            return std::nullopt;
        value = removeNullable(value);
        return extractTimeZoneNameFromColumn(ColumnConst::create(value, 1).get(), name);
    }

    /// The monotonicity of the function on the range [left, right] of an argument of the type `type`,
    /// when the function is evaluated in the time zone `time_zone`. `nullptr` means the time zone of
    /// the type, or the default time zone if the type has none, as in `getMonotonicityForRange`.
    [[nodiscard]] virtual Monotonicity getMonotonicityForRangeInTimeZone(
        const IDataType & type, const Field & left, const Field & right, const DateLUTImpl * time_zone) const = 0;

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        return getMonotonicityForRangeInTimeZone(type, left, right, nullptr);
    }

    /// The monotonicity of `f(x, time_zone)` for a function `f` of this family, see `isDateOrDateTimeFunction`.
    /// `getMonotonicityForRange` takes the time zone from the type of the argument, but the function
    /// is evaluated in the time zone of its constant argument. `type` is the type of `x`.
    static IFunctionBase::Monotonicity getMonotonicityForRangeWithTimeZone(
        const IFunctionBase & function, const IDataType & type, const String & time_zone, const Field & left, const Field & right)
    {
        const auto & adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor &>(function);
        const auto & date_function = dynamic_cast<const FunctionDateOrDateTimeBase &>(*adaptor.getFunction());
        return date_function.getMonotonicityForRangeInTimeZone(type, left, right, &DateLUT::instance(time_zone));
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

    [[nodiscard]] Monotonicity getMonotonicityForRangeInTimeZone(
        const IDataType & type, const Field & left, const Field & right, const DateLUTImpl * time_zone) const override
    {
        if constexpr (std::is_same_v<typename Transform::FactorTransform, ZeroTransform>)
        {
            return { .is_monotonic = true, .is_always_monotonic = true };
        }
        else
        {
            const IFunction::Monotonicity is_monotonic = { .is_monotonic = true };
            const IFunction::Monotonicity is_not_monotonic;

            const auto * type_ptr = &type;

            if (const auto * lc_type = checkAndGetDataType<DataTypeLowCardinality>(type_ptr))
                type_ptr = lc_type->getDictionaryType().get();

            if (const auto * nullable_type = checkAndGetDataType<DataTypeNullable>(type_ptr))
                type_ptr = nullable_type->getNestedType().get();

            if (left.isNull() || right.isNull())
            {
                /// A non-decreasing factor is the same on an unbounded range if it is the same
                /// on the range up to the end of the domain of the type.
                if constexpr (requires { Transform::FactorTransform::is_non_decreasing; })
                {
                    if (Transform::FactorTransform::is_non_decreasing)
                    {
                        Field domain_min;
                        Field domain_max;
                        if (checkAndGetDataType<DataTypeDate>(type_ptr))
                        {
                            domain_min = UInt64(0);
                            domain_max = UInt64(DATE_LUT_MAX_DAY_NUM);
                        }
                        else if (checkAndGetDataType<DataTypeDate32>(type_ptr))
                        {
                            domain_min = Int64(-DAYNUM_OFFSET_EPOCH);
                            domain_max = Int64(DATE_LUT_MAX_EXTEND_DAY_NUM);
                        }
                        else if (checkAndGetDataType<DataTypeDateTime>(type_ptr))
                        {
                            domain_min = UInt64(0);
                            domain_max = UInt64(std::numeric_limits<UInt32>::max());
                        }
                        else if (const auto * date_time64_type = checkAndGetDataType<DataTypeDateTime64>(type_ptr))
                        {
                            const UInt32 scale = date_time64_type->getScale();
                            domain_min = DecimalField<DateTime64>(std::numeric_limits<Int64>::min(), scale);
                            domain_max = DecimalField<DateTime64>(std::numeric_limits<Int64>::max(), scale);
                        }
                        else
                            return is_not_monotonic;

                        auto result = getMonotonicityForRangeInTimeZone(
                            type, left.isNull() ? domain_min : left, right.isNull() ? domain_max : right, time_zone);
                        /// The factor is constant on the whole domain of the type (for example, `DateTime` holds only
                        /// unsigned timestamps, which are all after the epoch), so the function is always monotonic.
                        if (result.is_monotonic && left.isNull() && right.isNull())
                            result.is_always_monotonic = true;
                        return result;
                    }
                }
                return is_not_monotonic;
            }

            /// `LowCardinality` and `Nullable` carry no time zone of their own.
            const DateLUTImpl * date_lut = time_zone;
            if (!date_lut)
            {
                date_lut = &DateLUT::instance();
                if (const auto * timezone = dynamic_cast<const TimezoneMixin *>(type_ptr))
                    date_lut = &timezone->getTimeZone();
            }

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
};

}
