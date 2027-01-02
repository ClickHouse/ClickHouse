#include <Interpreters/convertFieldToType.h>
#include <Interpreters/parseStringForConversion.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Common/assert_cast.h>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/Serializations/SerializationQBit.h>

#include <Core/AccurateComparison.h>
#include <Core/DecimalScaleBounds.h>

#include <Functions/DateTimeTransforms.h>

#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>
#include <Common/DateLUTImpl.h>
#include <Common/NaNUtils.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/FieldVisitorToString.h>
#include <Common/DateLUT.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int BAD_ARGUMENTS;
    extern const int DECIMAL_OVERFLOW;
    extern const int LOGICAL_ERROR;
    extern const int TYPE_MISMATCH;
    extern const int UNEXPECTED_DATA_AFTER_PARSED_VALUE;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}


/** Checking for a `Field from` of `From` type falls to a range of values of type `To`.
  * `From` and `To` - numeric types. They can be floating-point types.
  * `From` is one of UInt64, Int64, Float64,
  *  whereas `To` can also be 8, 16, 32 bit.
  *
  * If falls into a range, then `from` is converted to the `Field` closest to the `To` type.
  * If not, return Field(Null).
  */

namespace
{

template <typename From, typename To>
Field convertNumericTypeImpl(const Field & from, bool strict, bool convert_inexact_floats)
{
    To result{};

    /// Conversion to a floating-point type is inherently lossy: most decimal literals
    /// (e.g. `0.1`) are not exactly representable, so requiring exact equality after the
    /// conversion would reject otherwise valid values. The `values` table function, the `VALUES`
    /// section and `INSERT` opt into this with `convert_inexact_floats`, accepting the nearest
    /// representable value to match `CAST`. The range check inside `accurate::convertNumeric`
    /// still rejects out-of-range values (e.g. `1e300` -> `Float32`), and conversions to integer
    /// or `Decimal` types stay exact.
    ///
    /// By default `convert_inexact_floats` is false, so a value that is not exactly representable
    /// in the target floating-point type returns Null. This is what optimizer/pruning callers
    /// (`KeyCondition`, sharding-key rewrite, ...) and the strict `IN` operator rely on: rounding
    /// the constant and then treating it as an exact comparison bound could prune a mark or a shard
    /// that actually contains a matching row. Keeping the conversion exact there makes the caller
    /// fall back to not using the bound instead of building a wrong one, and keeps set membership
    /// consistent with the `=` operator: `toFloat32(0.1) IN (0.1)` is `0`, like `toFloat32(0.1) = 0.1`.
    ///
    /// `is_floating_point` here is the ClickHouse concept (`base/base/extended_types.h`), defined as
    /// `std::is_floating_point_v<T> || std::is_same_v<T, BFloat16>`. So `BFloat16` is a floating-point
    /// type here too and takes the same lossy path when `convert_inexact_floats` is set (e.g.
    /// `values('x BFloat16', 0.1)` rounds to the nearest `BFloat16` like `CAST`, rather than being rejected).
    const bool exact = strict || !convert_inexact_floats || !is_floating_point<To>;

    /// A `NaN` or infinity is not representable in an integer type, and `accurate::convertNumeric` would cast a
    /// `NaN` before noticing (undefined behavior). The same guard as in the accurate `CAST` (`convertNumericGeneral`).
    if constexpr (is_floating_point<From> && !is_floating_point<To>)
    {
        if (!isFinite(from.safeGet<From>()))
            return {};
    }

    const bool converted = exact
        ? accurate::convertNumeric<From, To, true>(from.safeGet<From>(), result)
        : accurate::convertNumeric<From, To, false>(from.safeGet<From>(), result);

    if (!converted)
        return {};
    return result;
}

template <typename To>
Field convertNumericType(const Field & from, const IDataType & type, bool strict, bool convert_inexact_floats)
{
    if (from.getType() == Field::Types::UInt64 || from.getType() == Field::Types::Bool)
        return convertNumericTypeImpl<UInt64, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::Int64)
        return convertNumericTypeImpl<Int64, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::Float64)
        return convertNumericTypeImpl<Float64, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::UInt128)
        return convertNumericTypeImpl<UInt128, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::Int128)
        return convertNumericTypeImpl<Int128, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::UInt256)
        return convertNumericTypeImpl<UInt256, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::Int256)
        return convertNumericTypeImpl<Int256, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::UInt512)
        return convertNumericTypeImpl<UInt512, To>(from, strict, convert_inexact_floats);
    if (from.getType() == Field::Types::Int512)
        return convertNumericTypeImpl<Int512, To>(from, strict, convert_inexact_floats);

    throw Exception(ErrorCodes::TYPE_MISMATCH, "Type mismatch in IN or VALUES section. Expected: {}. Got: {}",
        type.getName(), from.getType());
}


template <typename From, typename T>
Field convertIntToDecimalType(const Field & from, const DataTypeDecimal<T> & type)
{
    From value = from.safeGet<From>();
    if (!type.canStoreWhole(value))
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Number is too big to place in {}", type.getName());

    T scaled_value = type.getScaleMultiplier() * T(static_cast<typename T::NativeType>(value));
    return DecimalField<T>(scaled_value, type.getScale());
}


template <typename T>
Field convertStringToDecimalType(const Field & from, const DataTypeDecimal<T> & type)
{
    const String & str_value = from.safeGet<String>();
    T value = type.parseFromString(str_value);
    return DecimalField<T>(value, type.getScale());
}

template <typename From, typename T>
Field convertDecimalToDecimalType(const Field & from, const DataTypeDecimal<T> & type, bool strict)
{
    auto field = from.safeGet<DecimalField<From>>();
    T value{};
    if (!strict)
        value = convertDecimals<DataTypeDecimal<From>, DataTypeDecimal<T>>(field.getValue(), field.getScale(), type.getScale());
    /// Does not fit `type`, so it equals none of its values.
    else if (!tryConvertDecimals<DataTypeDecimal<From>, DataTypeDecimal<T>>(field.getValue(), field.getScale(), type.getScale(), value))
        return {};
    return DecimalField<T>(value, type.getScale());
}

template <typename From, typename T>
Field convertFloatToDecimalType(const Field & from, const DataTypeDecimal<T> & type)
{
    From value = from.safeGet<From>();
    if (!type.canStoreWhole(value))
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Number is too big to place in {}", type.getName());

    UInt32 scale = type.getScale();

    auto scaled_value = convertToDecimal<DataTypeNumber<From>, DataTypeDecimal<T>>(value, scale);
    return DecimalField<T>(scaled_value, scale);
}

/// When `strict` is true, rejects lossy Decimal conversions by returning Null.
/// This is used by the IN operator to avoid false positives from precision loss.
///
/// For Decimal -> Decimal conversions, `convertFieldToType` may round/truncate (e.g. due to different scales).
/// Strict mode rejects any lossy conversion by requiring exact equality after conversion.
/// Example:
///   SELECT CAST('33.3', 'Decimal64(1)') IN (CAST('33.33', 'Decimal64(2)')); -- 0 (would be 1 without strict check)
///   SELECT CAST('33.3', 'Decimal64(1)') IN (CAST('33.30', 'Decimal64(2)')); -- 1
///
/// For Float64 -> Decimal conversions, the strictness check is done by converting the Decimal back to Float64
/// and comparing with the original Float64. This prevents surprising membership results like:
/// Example:
///   SELECT CAST('33.3', 'Decimal64(1)') IN (33.33); -- 0 (RHS would round to 33.3 without strict check)
///   SELECT CAST('33.3', 'Decimal64(1)') IN (33.3);  -- 1
template <typename To>
Field convertDecimalType(const Field & from, const To & type, bool strict)
{
    using T = typename To::FieldType;
    Field result;

    if (from.getType() == Field::Types::UInt64)
        result = convertIntToDecimalType<UInt64>(from, type);
    else if (from.getType() == Field::Types::Int64)
        result = convertIntToDecimalType<Int64>(from, type);
    else if (from.getType() == Field::Types::UInt128)
        result = convertIntToDecimalType<UInt128>(from, type);
    else if (from.getType() == Field::Types::Int128)
        result = convertIntToDecimalType<Int128>(from, type);
    else if (from.getType() == Field::Types::UInt256)
        result = convertIntToDecimalType<UInt256>(from, type);
    else if (from.getType() == Field::Types::Int256)
        result = convertIntToDecimalType<Int256>(from, type);
    else if (from.getType() == Field::Types::UInt512)
        result = convertIntToDecimalType<UInt512>(from, type);
    else if (from.getType() == Field::Types::Int512)
        result = convertIntToDecimalType<Int512>(from, type);
    else if (from.getType() == Field::Types::String)
        result = convertStringToDecimalType(from, type);
    else if (from.getType() == Field::Types::Decimal32)
        result = convertDecimalToDecimalType<Decimal32>(from, type, strict);
    else if (from.getType() == Field::Types::Decimal64)
        result = convertDecimalToDecimalType<Decimal64>(from, type, strict);
    else if (from.getType() == Field::Types::Decimal128)
        result = convertDecimalToDecimalType<Decimal128>(from, type, strict);
    else if (from.getType() == Field::Types::Decimal256)
        result = convertDecimalToDecimalType<Decimal256>(from, type, strict);
    else if (from.getType() == Field::Types::Decimal512)
        result = convertDecimalToDecimalType<Decimal512>(from, type, strict);
    else if (from.getType() == Field::Types::Float64)
        result = convertFloatToDecimalType<Float64>(from, type);
    else
        throw Exception(
            ErrorCodes::TYPE_MISMATCH, "Type mismatch in IN or VALUES section. Expected: {}. Got: {}", type.getName(), from.getType());

    if (strict)
    {
        if (result.isNull())
            return result;

        if (Field::isDecimal(from.getType()) && !accurateEquals(from, result))
            return {};

        if (from.getType() == Field::Types::Float64)
        {
            auto decimal_field = result.safeGet<DecimalField<T>>();
            auto decimal_to_float = DecimalUtils::convertTo<Float64>(decimal_field.getValue(), decimal_field.getScale());
            if (decimal_to_float != from.safeGet<Float64>())
                return {};
        }
    }

    return result;
}


/// The constant sources a `DateTime64` / `Time64` accepts on the `Field` path: a plain `Decimal` of any width (already
/// a tick count at some scale), an integer count of whole seconds of any width, or a `Float64` count of seconds (the
/// carrier of a literal such as `1.5`) - the same carriers `ConvertImpl` accepts, so an exact `IN` constant and the
/// `VALUES` expression fallback behave like their `CAST`.
bool isDateTime64TicksSourceFieldType(Field::Types::Which which)
{
    switch (which)
    {
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::UInt512:
        case Field::Types::Int512:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
        case Field::Types::Decimal512:
        case Field::Types::Float64:
            return true;
        default:
            return false;
    }
}

bool isWideIntegerFieldType(Field::Types::Which which)
{
    switch (which)
    {
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::UInt512:
        case Field::Types::Int512:
            return true;
        default:
            return false;
    }
}

/// `value` as an `Int64`, or nullopt when it is outside the `Int64` range.
template <typename T>
std::optional<Int64> int64FromInteger(const T & value)
{
    if (accurate::greaterOp(value, std::numeric_limits<Int64>::max()) || accurate::lessOp(value, std::numeric_limits<Int64>::min()))
        return std::nullopt;
    return static_cast<Int64>(value);
}

/// The ticks of a `Decimal` at the target scale, or nullopt when they do not fit the `Int64` ticks. The shrinking
/// direction truncates like the plain `Decimal` conversion, except under `strict`, where a value that loses its
/// fraction cannot equal any stored value (`toTime64('00:00:01', 0) IN (1.9)` is 0, as `CAST('33.3', 'Decimal64(1)')
/// IN (33.33)` is). The arithmetic is done in `Int256`, or in `Int512` for a `Decimal512`: wide enough for the carrier.
template <typename DecimalType>
std::optional<Int64> ticksFromDecimalField(const DecimalField<DecimalType> & from, Int64 scale_multiplier_to, bool strict)
{
    using Wide = std::conditional_t<(sizeof(DecimalType) > sizeof(Int256)), Int512, Int256>;

    const Wide value = static_cast<Wide>(from.getValue().value);
    const Wide scale_multiplier_from = static_cast<Wide>(from.getScaleMultiplier().value);
    const Wide multiplier_to = static_cast<Wide>(scale_multiplier_to);

    Wide ticks = 0;
    if (scale_multiplier_from == multiplier_to)
    {
        ticks = value;
    }
    else if (scale_multiplier_from > multiplier_to)
    {
        const Wide divisor = scale_multiplier_from / multiplier_to;
        if (strict && value % divisor != 0)
            return std::nullopt;
        ticks = value / divisor;
    }
    else if (DecimalScaleBounds<Wide>(multiplier_to / scale_multiplier_from).mulOverflow(value, ticks))
    {
        return std::nullopt;
    }

    return int64FromInteger(ticks);
}

/// The ticks of an integer count of whole seconds at the target scale, or nullopt when they do not fit the `Int64` ticks.
template <typename T>
std::optional<Int64> ticksFromIntegerField(const T & whole_seconds, Int64 scale_multiplier_to)
{
    const auto seconds = int64FromInteger(whole_seconds);
    if (!seconds)
        return std::nullopt;

    Int64 result = 0;
    if (common::mulOverflow(*seconds, scale_multiplier_to, result))
        return std::nullopt;
    return result;
}

/// The ticks of a `Float64` count of seconds at the target scale, or nullopt when the value is not finite or the
/// ticks do not fit the `Int64`. The scaled product is truncated toward zero, exactly as `convertToDecimal` does on
/// the `CAST` path (`CAST(1.25 AS DateTime64(1))` is `00:00:01.2`), so the `VALUES` expression fallback materializes
/// the same value as `CAST`. Under `strict`, this follows the `Float64` -> `Decimal` rule of `convertDecimalType`:
/// ticks that do not read back as the original `Float64` lost precision and cannot equal any stored value, so
/// `toDateTime64('1970-01-01 00:00:01.2', 1, 'UTC') IN (1.25)` is 0 while `IN (1.5)` at scale 1 is 1.
/// The `Int64` limits are brought into the `Float64` domain with the same `floatBoundNotBelow` / `floatBoundNotAbove`
/// as `ToDateTime64TransformFloat`, and both ends are inclusive: `-9223372036.854776` at scale 9 scales to exactly
/// `Int64::min`, the smallest tick of a `DateTime64(9)`, and `CAST` accepts it, so the `IN` and `VALUES` paths must too.
std::optional<Int64> ticksFromFloatField(Float64 from, Int64 scale_multiplier_to, bool strict)
{
    if (!isFinite(from))
        return std::nullopt;

    static const Float64 min_ticks_in_float_domain = floatBoundNotBelow<Float64>(std::numeric_limits<Int64>::min());
    static const Float64 max_ticks_in_float_domain = floatBoundNotAbove<Float64>(std::numeric_limits<Int64>::max());

    const Float64 scaled = from * static_cast<Float64>(scale_multiplier_to);
    if (scaled < min_ticks_in_float_domain || scaled > max_ticks_in_float_domain)
        return std::nullopt;

    const Int64 ticks = static_cast<Int64>(scaled);
    if (strict && static_cast<Float64>(ticks) / static_cast<Float64>(scale_multiplier_to) != from)
        return std::nullopt;
    return ticks;
}

/// Whether a `DateTime64` / `Time64` constant source lies below zero. Decides the side a value that does not fit the
/// `Int64` ticks at all saturates to. `src` must satisfy `isDateTime64TicksSourceFieldType`.
bool isNegativeDateTime64TicksSource(const Field & src)
{
    switch (src.getType())
    {
        case Field::Types::UInt64:
        case Field::Types::UInt128:
        case Field::Types::UInt256:
        case Field::Types::UInt512:
            return false;
        case Field::Types::Int64:
            return src.safeGet<Int64>() < 0;
        case Field::Types::Int128:
            return src.safeGet<Int128>() < 0;
        case Field::Types::Int256:
            return src.safeGet<Int256>() < 0;
        case Field::Types::Int512:
            return src.safeGet<Int512>() < 0;
        case Field::Types::Decimal32:
            return src.safeGet<DecimalField<Decimal32>>().getValue().value < 0;
        case Field::Types::Decimal64:
            return src.safeGet<DecimalField<Decimal64>>().getValue().value < 0;
        case Field::Types::Decimal128:
            return src.safeGet<DecimalField<Decimal128>>().getValue().value < 0;
        case Field::Types::Decimal256:
            return src.safeGet<DecimalField<Decimal256>>().getValue().value < 0;
        case Field::Types::Decimal512:
            return src.safeGet<DecimalField<Decimal512>>().getValue().value < 0;
        case Field::Types::Float64:
            return src.safeGet<Float64>() < 0;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected field type {} for a DateTime64 / Time64 constant", src.getTypeName());
    }
}

/// A `DateTime64` / `Time64` constant whose ticks (`ticks`, nullopt when they do not even fit the `Int64`) fall
/// outside the `[min_ticks, max_ticks]` window of `type`.
///
/// Under `strict` the caller is deciding exact set membership or a key range: such a value cannot equal any stored
/// value, so it is Null ("cannot convert") and the caller leaves it out of the set or of the range. The same holds for
/// the non-strict comparison-bound callers that keep the exact default of `convert_inexact_floats` (`KeyCondition`,
/// the skip indexes, the sharding-key rewrite, ...): clamping the constant there would turn "matches no row" into
/// "matches the rows at the boundary".
///
/// A materialization caller (`convert_inexact_floats`: the `INSERT ... VALUES` expression fallback in
/// `ValuesBlockInputFormat`, the `values` table function and a numeric `WITH FILL FROM` / `TO` bound of a `DateTime64`
/// sort key, converted in `PlannerSorting`) consumes the `Field` as the value to store and does not retry through
/// `CAST`, so it applies `date_time_overflow_behavior` the way `ConvertImpl` does for the very same constant: `throw`
/// raises `VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE`, while both `saturate` and the default `ignore` clamp to the nearest end
/// of the window, i.e. the extreme representable tick. A `NaN` has no side to saturate to and throws under every mode,
/// like `CAST`. The other
/// `convert_inexact_floats` callers never get here: `FillingTransform` converts a `DateTime64` bound into a plain
/// `Decimal64` and rejects `Time64`, and a `RANGE` window frame offset is not implemented for either type (a
/// `Nullable` key gets as far as converting the offset in the `WindowTransform` constructor, but the first compared
/// row throws `NOT_IMPLEMENTED`, so the converted offset is never used).
template <typename DecimalType>
Field dateTime64OutOfWindow(
    const Field & src,
    const IDataType & type,
    std::optional<Int64> ticks,
    Int64 min_ticks,
    Int64 max_ticks,
    UInt32 scale,
    const FormatSettings & format_settings,
    bool strict,
    bool convert_inexact_floats)
{
    if (strict || !convert_inexact_floats)
        return {};

    /// A `NaN` has no side to saturate to, and `CAST` rejects it under every mode. It must not become Null either:
    /// the `VALUES` expression fallback with `input_format_null_as_default` would silently insert the column default.
    if (src.getType() == Field::Types::Float64 && isNaN(src.safeGet<Float64>()))
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow. Cannot convert infinity or NaN to decimal", type.getName());

    if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "Value {} is out of bounds of type {}", applyVisitor(FieldVisitorToString(), src), type.getName());

    const bool below = ticks ? *ticks < min_ticks : isNegativeDateTime64TicksSource(src);
    return DecimalField<DecimalType>(DecimalType(below ? min_ticks : max_ticks), scale);
}

/// The ticks of `src` at the target scale, or nullopt when they do not fit the `Int64` ticks. Whether the ticks are
/// inside the calendar / clock window is up to the caller. `src` must satisfy `isDateTime64TicksSourceFieldType`.
std::optional<Int64> dateTime64TicksFromField(const Field & src, Int64 scale_multiplier_to, bool strict)
{
    switch (src.getType())
    {
        case Field::Types::UInt64:
            return ticksFromIntegerField(src.safeGet<UInt64>(), scale_multiplier_to);
        case Field::Types::Int64:
            return ticksFromIntegerField(src.safeGet<Int64>(), scale_multiplier_to);
        case Field::Types::UInt128:
            return ticksFromIntegerField(src.safeGet<UInt128>(), scale_multiplier_to);
        case Field::Types::Int128:
            return ticksFromIntegerField(src.safeGet<Int128>(), scale_multiplier_to);
        case Field::Types::UInt256:
            return ticksFromIntegerField(src.safeGet<UInt256>(), scale_multiplier_to);
        case Field::Types::Int256:
            return ticksFromIntegerField(src.safeGet<Int256>(), scale_multiplier_to);
        case Field::Types::UInt512:
            return ticksFromIntegerField(src.safeGet<UInt512>(), scale_multiplier_to);
        case Field::Types::Int512:
            return ticksFromIntegerField(src.safeGet<Int512>(), scale_multiplier_to);
        case Field::Types::Decimal32:
            return ticksFromDecimalField(src.safeGet<DecimalField<Decimal32>>(), scale_multiplier_to, strict);
        case Field::Types::Decimal64:
            return ticksFromDecimalField(src.safeGet<DecimalField<Decimal64>>(), scale_multiplier_to, strict);
        case Field::Types::Decimal128:
            return ticksFromDecimalField(src.safeGet<DecimalField<Decimal128>>(), scale_multiplier_to, strict);
        case Field::Types::Decimal256:
            return ticksFromDecimalField(src.safeGet<DecimalField<Decimal256>>(), scale_multiplier_to, strict);
        case Field::Types::Decimal512:
            return ticksFromDecimalField(src.safeGet<DecimalField<Decimal512>>(), scale_multiplier_to, strict);
        case Field::Types::Float64:
            return ticksFromFloatField(src.safeGet<Float64>(), scale_multiplier_to, strict);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected field type {} for a DateTime64 / Time64 constant", src.getTypeName());
    }
}

/// Only `to_type` is unwrapped by `convertFieldToType`, so the source type hint can still be wrapped
/// into `Nullable` or `LowCardinality`, which do not change the `Field` representation of the value.
bool typeContainsUUID2(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & t) { return WhichDataType(t).isUUID2(); });
}

const IDataType * removeNullableAndLowCardinalityFromHint(const IDataType * from_type_hint)
{
    const IDataType * unwrapped_hint = from_type_hint;
    while (unwrapped_hint)
    {
        if (const auto * nullable_hint = typeid_cast<const DataTypeNullable *>(unwrapped_hint))
            unwrapped_hint = nullable_hint->getNestedType().get();
        else if (const auto * low_cardinality_hint = typeid_cast<const DataTypeLowCardinality *>(unwrapped_hint))
            unwrapped_hint = low_cardinality_hint->getDictionaryType().get();
        else
            break;
    }
    return unwrapped_hint;
}

/// The type, `UUID` or `UUID2`, of a `Field::UUID` value of the source type `hint`, or nothing if the hint does not tell.
/// A `Variant` value loses its discriminator when it becomes a `Field`, so the layout of the value is known only if
/// the `Variant` has a single alternative of these types; with both of them the value is ambiguous.
/// A `Field` of a `Dynamic` value keeps its `UUID` values in the layout of `UUID` (see `ColumnDynamic::get`).
std::optional<TypeIndex> getUUIDSourceType(const IDataType * hint)
{
    hint = removeNullableAndLowCardinalityFromHint(hint);
    if (!hint)
        return {};

    const WhichDataType which(*hint);
    if (which.isUUID() || which.isUUID2())
        return which.idx;

    if (which.isDynamic())
        return TypeIndex::UUID;

    if (const auto * variant_hint = typeid_cast<const DataTypeVariant *>(hint))
    {
        std::optional<TypeIndex> res;
        for (const auto & alternative : variant_hint->getVariants())
        {
            auto alternative_type = getUUIDSourceType(alternative.get());
            if (!alternative_type)
                continue;
            if (res && *res != *alternative_type)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot convert a UUID value of type {}: it is not known whether the value is a UUID or a UUID2",
                    hint->getName());
            res = alternative_type;
        }
        return res;
    }

    return {};
}

bool fieldContainsUUID(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::UUID:
            return true;
        case Field::Types::Array:
            return std::ranges::any_of(value.safeGet<Array>(), fieldContainsUUID);
        case Field::Types::Tuple:
            return std::ranges::any_of(value.safeGet<Tuple>(), fieldContainsUUID);
        case Field::Types::Map:
            return std::ranges::any_of(value.safeGet<Map>(), fieldContainsUUID);
        case Field::Types::Object:
            return std::ranges::any_of(value.safeGet<Object>(), [](const auto & path_value) { return fieldContainsUUID(path_value.second); });
        default:
            return false;
    }
}

bool isUUIDOrUUID2(const IDataType & t)
{
    return WhichDataType(t).isUUID() || WhichDataType(t).isUUID2();
}

/// A `Variant` value loses its discriminator when it becomes a `Field`, so the type of an array, a tuple, a map or
/// a `JSON` value of a `Variant` is its only alternative of this kind. Returns nullptr if there is no such alternative or several.
const IDataType * findVariantAlternativeOfFieldKind(const Field & value, const DataTypeVariant & variant_type, size_t & num_matching)
{
    const auto has_kind = [&value](const IDataType & alternative)
    {
        const IDataType * unwrapped = removeNullableAndLowCardinalityFromHint(&alternative);
        switch (value.getType())
        {
            case Field::Types::Array: return typeid_cast<const DataTypeArray *>(unwrapped) != nullptr;
            case Field::Types::Tuple: return typeid_cast<const DataTypeTuple *>(unwrapped) != nullptr;
            case Field::Types::Map: return typeid_cast<const DataTypeMap *>(unwrapped) != nullptr;
            case Field::Types::Object: return typeid_cast<const DataTypeObject *>(unwrapped) != nullptr;
            default: return false;
        }
    };

    const IDataType * matching_alternative = nullptr;
    num_matching = 0;
    for (const auto & alternative : variant_type.getVariants())
    {
        if (has_kind(*alternative))
        {
            matching_alternative = alternative.get();
            ++num_matching;
        }
    }
    return num_matching == 1 ? matching_alternative : nullptr;
}

/// `FieldVisitorToString` does not know the type and formats a `Field::UUID` with the historical `UUID` layout.
/// Bring the `UUID2` leaves of `src` (of type `src_type`) to that layout, so that the text keeps the identifier.
Field uuid2LeavesToUUIDLayout(const Field & src, const IDataType & src_type)
{
    const IDataType * unwrapped_type = removeNullableAndLowCardinalityFromHint(&src_type);
    if (src.isNull() || !unwrapped_type)
        return src;

    if (src.getType() == Field::Types::UUID)
    {
        if (getUUIDSourceType(unwrapped_type) == TypeIndex::UUID2)
            return UUIDHelpers::swapHalves(src.safeGet<UUID>());
        return src;
    }

    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(unwrapped_type))
    {
        size_t num_matching = 0;
        if (const auto * alternative = findVariantAlternativeOfFieldKind(src, *variant_type, num_matching))
            return uuid2LeavesToUUIDLayout(src, *alternative);

        if (num_matching > 1 && fieldContainsUUID(src) && anyInTypeTree(*variant_type, isUUIDOrUUID2))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot convert a value of type {}: it is not known whether the nested UUID values are UUID or UUID2. "
                "Cast the value to a concrete type first",
                src_type.getName());
        return src;
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(unwrapped_type); array_type && src.getType() == Field::Types::Array)
    {
        Array res = src.safeGet<Array>();
        for (auto & element : res)
            element = uuid2LeavesToUUIDLayout(element, *array_type->getNestedType());
        return res;
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(unwrapped_type); tuple_type && src.getType() == Field::Types::Tuple)
    {
        Tuple res = src.safeGet<Tuple>();
        const auto & element_types = tuple_type->getElements();
        for (size_t i = 0; i < res.size() && i < element_types.size(); ++i)
            res[i] = uuid2LeavesToUUIDLayout(res[i], *element_types[i]);
        return res;
    }

    if (const auto * map_type = typeid_cast<const DataTypeMap *>(unwrapped_type); map_type && src.getType() == Field::Types::Map)
    {
        Map res = src.safeGet<Map>();
        for (auto & key_value : res)
        {
            auto & pair = key_value.safeGet<Tuple>();
            pair[0] = uuid2LeavesToUUIDLayout(pair[0], *map_type->getKeyType());
            pair[1] = uuid2LeavesToUUIDLayout(pair[1], *map_type->getValueType());
        }
        return res;
    }

    /// The values of the dynamic paths of a `JSON` value come from `ColumnDynamic::get`, so they are already in the
    /// layout of `UUID`, but the values of the typed paths keep the layout of their types.
    if (const auto * object_type = typeid_cast<const DataTypeObject *>(unwrapped_type); object_type && src.getType() == Field::Types::Object)
    {
        Object res = src.safeGet<Object>();
        for (const auto & [path, path_type] : object_type->getTypedPaths())
        {
            if (auto it = res.find(path); it != res.end())
                it->second = uuid2LeavesToUUIDLayout(it->second, *path_type);
        }
        return res;
    }

    return src;
}

/// Converts the values of a `JSON` value of type `from_type` to the paths of `to_type`. A typed path keeps its value
/// in the layout of its type, while a dynamic path keeps it in the layout of `UUID` (see `ColumnDynamic::get`).
/// Only the paths with `UUID2` on either side are converted: the representation of other values does not depend on
/// the type.
Field convertObjectFieldUUIDLayouts(
    const Object & src,
    const DataTypeObject & from_type,
    const DataTypeObject & to_type,
    const FormatSettings & format_settings)
{
    static const DataTypePtr dynamic_type = make_intrusive<DataTypeDynamic>();
    const auto & from_typed_paths = from_type.getTypedPaths();
    const auto & to_typed_paths = to_type.getTypedPaths();

    Object res = src;
    for (auto & [path, value] : res)
    {
        auto from_it = from_typed_paths.find(path);
        auto to_it = to_typed_paths.find(path);
        const DataTypePtr & from_path_type = from_it != from_typed_paths.end() ? from_it->second : dynamic_type;
        const DataTypePtr & to_path_type = to_it != to_typed_paths.end() ? to_it->second : dynamic_type;
        if (value.isNull() || (!typeContainsUUID2(*from_path_type) && !typeContainsUUID2(*to_path_type)))
            continue;

        if (to_it == to_typed_paths.end())
            value = uuid2LeavesToUUIDLayout(value, *from_path_type);
        else
            value = convertFieldToType(value, *to_path_type, from_path_type.get(), format_settings);
    }
    return res;
}

/// The source type of a nested element `value` (an element of an array, a tuple or a map), for the conversion of its
/// `UUID` leaves to `type`. A `Variant` value loses its discriminator when it becomes a `Field`, so a `Variant` hint
/// is resolved to its only alternative that can hold a value of this kind. When the hint does not tell the type
/// (a `Variant` with several such alternatives) and the value has `UUID` leaves to convert to `UUID` or `UUID2`,
/// the layout of these leaves is unknown, and the conversion is rejected instead of guessing. A `Field` of a `Dynamic`
/// value has the layout of the type inferred from it (see `ColumnDynamic::get`).
const IDataType * resolveNestedSourceTypeHint(
    const Field & value, const IDataType & type, const IDataType * hint, DataTypePtr & inferred_type_holder)
{
    const IDataType * unwrapped_hint = removeNullableAndLowCardinalityFromHint(hint);
    if (!unwrapped_hint || value.isNull())
        return hint;

    if (isDynamic(*unwrapped_hint))
    {
        /// `getUUIDSourceType` resolves a scalar value by itself.
        if (value.getType() == Field::Types::UUID || !fieldContainsUUID(value))
            return hint;
        inferred_type_holder = applyVisitor(FieldToDataType<LeastSupertypeOnError::Dynamic>(), value);
        return inferred_type_holder.get();
    }

    const auto * variant_hint = typeid_cast<const DataTypeVariant *>(unwrapped_hint);
    if (!variant_hint)
        return hint;

    if (value.getType() == Field::Types::UUID)
    {
        /// The conversion of the element may return the value untouched when the hint equals `type`, before looking
        /// at the hint, e.g. for an element of `Array(Variant(UUID, UUID2))`, so resolve the hint here: reject an
        /// ambiguous `Variant` (`getUUIDSourceType` throws), and pass its only `UUID` or `UUID2` alternative instead.
        if (!anyInTypeTree(type, isUUIDOrUUID2))
            return hint;
        const auto source_type = getUUIDSourceType(variant_hint);
        if (!source_type)
            return hint;
        for (const auto & alternative : variant_hint->getVariants())
            if (getUUIDSourceType(alternative.get()) == *source_type)
                return alternative.get();
        return hint;
    }

    size_t num_matching = 0;
    if (const auto * alternative = findVariantAlternativeOfFieldKind(value, *variant_hint, num_matching))
        return alternative;

    if (fieldContainsUUID(value) && anyInTypeTree(type, isUUIDOrUUID2))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot convert a value of type {} to {}: it is not known whether the nested UUID values are UUID or UUID2. "
            "Cast the value to a concrete type first",
            hint->getName(), type.getName());

    return hint;
}

/// Splits a decimal integer literal into sign and magnitude; `magnitude_overflowed` leaves only the sign meaningful.
bool parseDecimalIntegerLiteral(std::string_view literal, bool & negative, UInt512 & magnitude, bool & magnitude_overflowed)
{
    negative = false;
    magnitude = 0;
    magnitude_overflowed = false;

    if (!literal.empty() && (literal.front() == '-' || literal.front() == '+'))
    {
        negative = literal.front() == '-';
        literal.remove_prefix(1);
    }

    if (literal.empty() || literal.find_first_not_of("0123456789") != std::string_view::npos)
        return false;

    /// `common::mulOverflow` does not report overflow for the widest integers, so room is checked instead.
    const UInt512 max_magnitude = std::numeric_limits<UInt512>::max();
    for (char c : literal)
    {
        const UInt512 digit = static_cast<UInt512>(c - '0');
        if (magnitude > (max_magnitude - digit) / 10)
        {
            magnitude_overflowed = true;
            break;
        }
        magnitude = magnitude * 10 + digit;
    }

    return true;
}

template <typename T>
IntegerLiteralRange classifyAgainstIntegerType(bool negative, const UInt512 & magnitude, bool magnitude_overflowed)
{
    if (negative)
    {
        if constexpr (is_unsigned_v<T>)
            return magnitude_overflowed || magnitude != 0 ? IntegerLiteralRange::BelowMin : IntegerLiteralRange::NotApplicable;
        else
        {
            /// The minimum of an integer type fits no unsigned type, but its magnitude `max + 1` fits `UInt512`.
            const UInt512 min_magnitude = static_cast<UInt512>(std::numeric_limits<T>::max()) + 1;
            if (magnitude_overflowed || accurate::greaterOp(magnitude, min_magnitude))
                return IntegerLiteralRange::BelowMin;
            return IntegerLiteralRange::InRange;
        }
    }

    if (magnitude_overflowed || accurate::greaterOp(magnitude, std::numeric_limits<T>::max()))
        return IntegerLiteralRange::AboveMax;
    return IntegerLiteralRange::InRange;
}

/// The 256-bit integer an integer element is read as: the one of its own signedness, the signed one unless the element is `UInt256`
/// (every element then keeps a common type with its original, which comparing a `Map` needs), or always the signed or the unsigned one.
enum class WideIntegerCarrier : uint8_t
{
    SameSignedness,
    SignedExceptUInt256,
    Signed,
    Unsigned,
};

/// `nullptr` when no integer element of `type` changes.
DataTypePtr widenIntegerElements(const DataTypePtr & type, WideIntegerCarrier carrier)
{
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        auto nested = widenIntegerElements(nullable->getNestedType(), carrier);
        return nested ? makeNullable(nested) : nullptr;
    }

    if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return widenIntegerElements(low_cardinality->getDictionaryType(), carrier);

    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
    {
        auto nested = widenIntegerElements(array->getNestedType(), carrier);
        return nested ? make_intrusive<DataTypeArray>(nested) : nullptr;
    }

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        DataTypes elements = tuple->getElements();
        bool widened = false;
        for (auto & element : elements)
        {
            if (auto wider = widenIntegerElements(element, carrier))
            {
                element = wider;
                widened = true;
            }
        }
        if (!widened)
            return nullptr;
        return tuple->hasExplicitNames() ? make_intrusive<DataTypeTuple>(elements, tuple->getElementNames())
                                         : make_intrusive<DataTypeTuple>(elements);
    }

    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
    {
        auto key = widenIntegerElements(map->getKeyType(), carrier);
        auto value = widenIntegerElements(map->getValueType(), carrier);
        if (!key && !value)
            return nullptr;
        return make_intrusive<DataTypeMap>(key ? key : map->getKeyType(), value ? value : map->getValueType());
    }

    const WhichDataType which(type);
    if (type->getCustomSerialization() || (!which.isInt() && !which.isUInt()))
        return nullptr;

    /// The 512-bit integers are wider than the carriers already.
    if (which.isInt512() || which.isUInt512())
        return nullptr;

    const bool to_signed = carrier == WideIntegerCarrier::Signed
        || (carrier == WideIntegerCarrier::SignedExceptUInt256 && !which.isUInt256())
        || (carrier == WideIntegerCarrier::SameSignedness && which.isInt());
    if (to_signed)
        return which.isInt256() ? nullptr : make_intrusive<DataTypeInt256>();
    return which.isUInt256() ? nullptr : make_intrusive<DataTypeUInt256>();
}

/// An integer that a materialization caller (`convert_inexact_floats`: the `INSERT ... VALUES` expression fallback in
/// `ValuesBlockInputFormat` and the `values` table function) stores into a `Date`, `Date32`, `DateTime` or `Time`
/// column under `date_time_overflow_behavior = 'throw'` or `'saturate'`. Such a caller consumes the `Field` as the
/// value to store and does not retry through `CAST`, so it gets what `ConvertImpl` gives for the same constant (see
/// `ToDateTransformFromSecondsOrDays`, `ToDate32TransformFromSecondsOrDays`, `ToDateTimeTransform64Signed` and
/// `ToTimeTransform64Signed`): `throw` raises `VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE` and `saturate` clamps to the nearest
/// end of the range. Like `CAST`, a `Date` / `Date32` constant above the greatest day number is a unix timestamp.
///
/// The default `ignore` mode does not get here: it keeps the range check of the storage type, so the constant is Null
/// ("cannot convert") for every caller, see the branches below. That is also what every exact caller gets under any
/// mode: clamping an `IN` constant, a key range bound or a partition literal would turn "matches no row" into "matches
/// the rows at the boundary".
template <typename T>
Field materializeIntegerAsDateOrTime(
    T value, const WhichDataType & which_type, const IDataType & type, FormatSettings::DateTimeOverflowBehavior overflow_behavior)
{
    /// Returns the bound to store instead, unless the mode is `throw`.
    const auto saturate = [&](Field bound) -> Field
    {
        if (overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type {}", value, type.getName());
        return bound;
    };

    if (which_type.isTime())
    {
        if (accurate::greaterOp(value, MAX_TIME_TIMESTAMP))
            return saturate(static_cast<Int64>(MAX_TIME_TIMESTAMP));
        if (accurate::lessOp(value, -MAX_TIME_TIMESTAMP))
            return saturate(static_cast<Int64>(-MAX_TIME_TIMESTAMP));
        return static_cast<Int64>(value);
    }

    if (which_type.isDateTime())
    {
        if (accurate::greaterOp(value, MAX_DATETIME_TIMESTAMP))
            return saturate(static_cast<UInt64>(MAX_DATETIME_TIMESTAMP));
        if (accurate::lessOp(value, 0))
            return saturate(static_cast<UInt64>(0));
        return static_cast<UInt64>(value);
    }

    const auto & time_zone = DateLUT::instance();

    if (which_type.isDate())
    {
        if (accurate::lessOp(value, 0))
            return saturate(static_cast<UInt64>(0));
        if (accurate::greaterOp(value, MAX_DATETIME_TIMESTAMP))
            return saturate(static_cast<UInt64>(static_cast<UInt16>(time_zone.toDayNum(MAX_DATETIME_TIMESTAMP))));
        if (accurate::greaterOp(value, DATE_LUT_MAX_DAY_NUM))
            return static_cast<UInt64>(static_cast<UInt16>(time_zone.toDayNum(static_cast<time_t>(value))));
        return static_cast<UInt64>(value);
    }

    chassert(which_type.isDate32());
    if (accurate::lessOp(value, DATE_LUT_MIN_EXTEND_DAY_NUM))
        return saturate(static_cast<Int64>(DATE_LUT_MIN_EXTEND_DAY_NUM));
    if (accurate::greaterOp(value, MAX_DATE32_TIMESTAMP))
        return saturate(static_cast<Int64>(static_cast<Int32>(time_zone.toDayNum(static_cast<DateLUTImpl::Time>(MAX_DATE32_TIMESTAMP)))));
    if (accurate::greaterOp(value, DATE_LUT_MAX_EXTEND_DAY_NUM))
        return static_cast<Int64>(static_cast<Int32>(time_zone.toDayNum(static_cast<DateLUTImpl::Time>(value))));
    return static_cast<Int64>(value);
}

/// How an integer `Field` with this source type hint is read by `materializeIntegerAsDateOrTime`. An `Int64` /
/// `UInt64` is also the carrier of a typed value - the day number of a `Date32`, the timestamp of a `DateTime`, the
/// value of an `Enum` or an `Interval` - and reading it as a raw number would store a wrong value:
/// `toDate32('2200-01-01')` would become a unix timestamp in 1970, and `toDateTime('2026-01-02 12:34:56')` a `Time`
/// duration of 56 years.
enum class IntegerSourceKind : uint8_t
{
    /// A plain number: it follows `date_time_overflow_behavior` like `CAST` of that number.
    Plain,
    /// A typed value of a known type: it keeps the conversion it gets under the default `ignore` mode (the typed
    /// sources that `CAST` converts differently, such as `Date32` -> `Date`, have their own branches above).
    Typed,
    /// Either of the two, and the `Field` does not tell which: the `Field` of a `Dynamic` constant carries no type,
    /// and the one of a `Variant` constant does not carry its discriminator, so `Variant(Int64, Date32)` is ambiguous.
    /// The callers that know the constant's column resolve the active alternative before getting here (see
    /// `resolveActiveAlternativeType` in `convertColumnToType`), but the `INSERT ... VALUES` expression fallback
    /// passes only the `Field` and an element of a composite has no column of its own. Being within the range of the
    /// target type does not make the two readings agree - the day number `10957` of `2000-01-01` is a valid `DateTime`
    /// timestamp in 1970 - so neither reading can be chosen to store a clamped or reinterpreted value. Such an integer
    /// is rejected (Null) when it is outside the range of the target type (see `integerFitsDateOrTimeAsIs`), and keeps
    /// the conversion of the default `ignore` mode otherwise, as a `Typed` one.
    Ambiguous,
};

IntegerSourceKind classifyIntegerSourceHint(const IDataType * from_type_hint)
{
    if (!from_type_hint)
        return IntegerSourceKind::Plain;
    const IDataType * hint = from_type_hint;
    while (true)
    {
        if (const auto * nullable_hint = typeid_cast<const DataTypeNullable *>(hint))
            hint = nullable_hint->getNestedType().get();
        else if (const auto * low_cardinality_hint = typeid_cast<const DataTypeLowCardinality *>(hint))
            hint = low_cardinality_hint->getDictionaryType().get();
        else
            break;
    }
    if (isDynamic(*hint))
        return IntegerSourceKind::Ambiguous;
    if (const auto * variant_hint = typeid_cast<const DataTypeVariant *>(hint))
    {
        for (const auto & alternative : variant_hint->getVariants())
        {
            const auto carrier = alternative->getDefault().getType();
            const bool integer_carrier
                = carrier == Field::Types::UInt64 || carrier == Field::Types::Int64 || carrier == Field::Types::Bool;
            if (integer_carrier && classifyIntegerSourceHint(alternative.get()) != IntegerSourceKind::Plain)
                return IntegerSourceKind::Ambiguous;
        }
        return IntegerSourceKind::Plain;
    }
    const WhichDataType which_hint(*hint);
    if ((which_hint.isNativeInt() || which_hint.isNativeUInt()) && hint->getName() != "Bool")
        return IntegerSourceKind::Plain;
    return IntegerSourceKind::Typed;
}

/// Whether an integer is within the range of a `Date`, `Date32`, `DateTime` or `Time` column, as a day number for a
/// `Date` / `Date32`. An `IntegerSourceKind::Ambiguous` integer outside it is rejected under `throw` and `saturate`:
/// it can be neither clamped nor reinterpreted as a unix timestamp, and the default `ignore` mode would store a raw
/// `Time` that no `Time` can hold.
template <typename T>
bool integerFitsDateOrTimeAsIs(T value, const WhichDataType & which_type)
{
    if (which_type.isTime())
        return !accurate::greaterOp(value, MAX_TIME_TIMESTAMP) && !accurate::lessOp(value, -MAX_TIME_TIMESTAMP);
    if (which_type.isDateTime())
        return !accurate::greaterOp(value, MAX_DATETIME_TIMESTAMP) && !accurate::lessOp(value, 0);
    if (which_type.isDate())
        return !accurate::greaterOp(value, DATE_LUT_MAX_DAY_NUM) && !accurate::lessOp(value, 0);
    chassert(which_type.isDate32());
    return !accurate::greaterOp(value, DATE_LUT_MAX_EXTEND_DAY_NUM) && !accurate::lessOp(value, DATE_LUT_MIN_EXTEND_DAY_NUM);
}

/// The hint for the elements of a composite constant whose source type is known but is not the matching composite type
/// (`elementSourceHint` gets no source type of the element): the active alternative of a `Variant` or a `Dynamic` constant, such as
/// `CAST([toDate32('2200-01-01')] AS Variant(Array(Date32), String))`. The type of its elements is not known, so they
/// get the `Dynamic` hint, which makes their integers `IntegerSourceKind::Ambiguous` instead of plain numbers. Without
/// a source type at all, or for an exact caller, the elements get no hint, as before.
const IDataType * unknownElementSourceHint(const IDataType * from_type_hint, bool strict, bool convert_inexact_floats)
{
    if (strict || !convert_inexact_floats || !from_type_hint)
        return nullptr;
    static const DataTypePtr unknown_element_type = DataTypeFactory::instance().get("Dynamic");
    return unknown_element_type.get();
}

/// The hint for an element of a composite source - an `Array`, a `Tuple` or a `Map` - whose own source type is
/// `element_source_type` (the matching part of the source type of the composite, or nullptr if it is not known).
/// A materialization caller (`convert_inexact_floats`, not `strict`) gets it, so that a typed `Date32` / `DateTime`
/// element takes the same branches as such a scalar constant instead of being read as a raw integer:
/// `values('a Array(Date)', [toDate32('2200-01-01')])` follows `date_time_overflow_behavior` like `CAST`. An exact
/// caller keeps converting the elements without a hint, except for a source type that can hold `UUID` leaves: their
/// layout (`UUID` or `UUID2`) depends on it. Without the source type of the element, see `unknownElementSourceHint`.
const IDataType * elementSourceHint(
    const IDataType * element_source_type, const IDataType * from_type_hint, bool strict, bool convert_inexact_floats)
{
    if (!element_source_type)
        return unknownElementSourceHint(from_type_hint, strict, convert_inexact_floats);
    if (!strict && convert_inexact_floats)
        return element_source_type;
    const bool may_hold_uuid = anyInTypeTree(
        *element_source_type, [](const IDataType & t) { return isUUIDOrUUID2(t) || isVariant(t) || isDynamic(t) || isObject(t); });
    return may_hold_uuid ? element_source_type : nullptr;
}

/// Whether a type has a `Bool` part (also nested). `Bool` is `UInt8` with a custom name and holds only 0 or 1, but its
/// constant is not necessarily normalized: `reinterpret(toUInt8(2), 'Bool')` holds 2.
bool containsBool(const IDataType & type)
{
    if (type.getName() == "Bool" || isSimpleAggregateFunctionOfBool(type))
        return true;
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&type))
        return containsBool(*nullable->getNestedType());
    if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type))
        return containsBool(*low_cardinality->getDictionaryType());
    if (const auto * array = typeid_cast<const DataTypeArray *>(&type))
        return containsBool(*array->getNestedType());
    if (const auto * map = typeid_cast<const DataTypeMap *>(&type))
        return containsBool(*map->getKeyType()) || containsBool(*map->getValueType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        for (const auto & element : tuple->getElements())
            if (containsBool(*element))
                return true;
    }
    return false;
}

/// The hint of a composite constant may be wrapped, e.g. `Nullable(Tuple(Enum8(...)))` from `toNullable(tuple(...))`.
/// Look through the wrappers so that the element hints are still found.
const IDataType * unwrapNullableAndLowCardinalityHint(const IDataType * hint)
{
    while (hint)
    {
        if (const auto * nullable_hint = typeid_cast<const DataTypeNullable *>(hint))
            hint = nullable_hint->getNestedType().get();
        else if (const auto * low_cardinality_hint = typeid_cast<const DataTypeLowCardinality *>(hint))
            hint = low_cardinality_hint->getDictionaryType().get();
        else
            break;
    }
    return hint;
}

bool hasEnum(const IDataType * type)
{
    type = unwrapNullableAndLowCardinalityHint(type);
    if (!type)
        return false;
    if (WhichDataType(*type).isEnum())
        return true;
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type))
        return hasEnum(array_type->getNestedType().get());
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type))
    {
        for (const auto & element : tuple_type->getElements())
            if (hasEnum(element.get()))
                return true;
        return false;
    }
    if (const auto * map_type = typeid_cast<const DataTypeMap *>(type))
        return hasEnum(map_type->getKeyType().get()) || hasEnum(map_type->getValueType().get());
    return false;
}

/// The hint for an element of a composite constant converted by an exact caller, which gets no hint from
/// `elementSourceHint`. An `Enum` element is stored as its number, so it needs its type to be converted by name
/// (to a `String`, for example). Other elements keep their hint only if it equals the target type, so an already typed
/// element stays as it is. `UInt8` equals `Bool`, but its value still needs normalizing.
const IDataType * elementHint(const IDataType * hint_type, const IDataType & element_type)
{
    if (!hint_type)
        return nullptr;
    if (hasEnum(hint_type) || (hint_type->equals(element_type) && (hint_type->getName() == "Bool") == (element_type.getName() == "Bool")))
        return hint_type;
    return nullptr;
}

/// Whether a constant of `from_type_hint` is already a value of `type`, so that it is returned as is. A materialization
/// caller (`convert_inexact_floats`, not `strict`) stores the value, so a type with a `Bool` part is never an identity
/// for it: the value is normalized to 0 or 1 like `CAST`. This covers a `UInt8` (also as an element of a composite,
/// which gets its source element type as the hint, see `elementSourceHint`) stored into a `Bool`, so that
/// `tuple(toUInt8(2))` becomes `(true)` in a `Tuple(Bool)`, and a `Bool` holding another byte, such as
/// `reinterpret(toUInt8(2), 'Bool')`. An exact caller keeps comparing the raw value, as before.
bool isIdentityConversion(const IDataType * from_type_hint, const IDataType & type, bool strict, bool convert_inexact_floats)
{
    if (!from_type_hint || !from_type_hint->equals(type))
        return false;
    /// A composite hint with an `Enum` inside may equal the target while its elements still need normalizing (`UInt8` to `Bool`).
    if (!WhichDataType(*from_type_hint).isEnum() && hasEnum(from_type_hint))
        return false;
    if (strict || !convert_inexact_floats)
        return true;
    return !containsBool(type);
}

/// Whether `src` is a string that the text of a `Variant` reads as NULL, such as 'NULL'.
bool isNullText(const Field & src)
{
    if (src.getType() != Field::Types::String)
        return false;
    ReadBufferFromString buf(src.safeGet<String>());
    return SerializationNullable::tryDeserializeNullText(buf) && buf.eof();
}

/// Whether the element `converted` from `src` makes its composite unconvertible: a NULL that `type` cannot hold, or a NULL from a
/// value. Outside `strict`, a string that a `Variant` reads as NULL, such as 'NULL', is a NULL, as in `CAST`.
bool isUnconvertibleElement(const Field & src, const Field & converted, const IDataType & type, bool strict)
{
    if (!converted.isNull())
        return false;
    if (!canContainNull(type))
        return true;
    return !src.isNull() && (strict || !isVariant(type) || !isNullText(src));
}

Field convertFieldToTypeImpl(const Field & src, const IDataType & type, const IDataType * from_type_hint, const FormatSettings & format_settings, bool strict, bool convert_inexact_floats)
{
    /// A non-Null constant of `Nullable(T)` / `LowCardinality(T)` is a plain value of `T`, and the caller only unwraps
    /// the target type. Unwrap a temporal source hint too, so that such a constant takes the typed `Date` / `DateTime`
    /// / `Time` branches below instead of being reinterpreted as a raw number - otherwise
    /// `CAST(toDate32('1970-01-02') AS Nullable(Date32))` would become one second past the epoch in a `DateTime64`.
    if (from_type_hint && !src.isNull())
    {
        const IDataType * unwrapped_hint = from_type_hint;
        while (true)
        {
            if (const auto * nullable_hint = typeid_cast<const DataTypeNullable *>(unwrapped_hint))
                unwrapped_hint = nullable_hint->getNestedType().get();
            else if (const auto * low_cardinality_hint = typeid_cast<const DataTypeLowCardinality *>(unwrapped_hint))
                unwrapped_hint = low_cardinality_hint->getDictionaryType().get();
            else
                break;
        }
        if (WhichDataType(*unwrapped_hint).isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64())
            from_type_hint = unwrapped_hint;
    }

    if (isIdentityConversion(from_type_hint, type, strict, convert_inexact_floats))
    {
        return src;
    }

    WhichDataType which_type(type);
    WhichDataType which_from_type;

    if (from_type_hint)
    {
        which_from_type = WhichDataType(*from_type_hint);
    }

    /// A `Time64` or `DateTime64` value, floored to whole seconds.
    const auto decimal64_to_seconds = [&]
    {
        const auto & decimal = src.safeGet<Decimal64>();
        const Int64 scale_multiplier = decimal.getScaleMultiplier().value;
        Int64 seconds = decimal.getValue().value / scale_multiplier;
        if (decimal.getValue().value < 0 && decimal.getValue().value % scale_multiplier)
            --seconds;
        return seconds;
    };

    /// Whether a `Time64` or `DateTime64` source value has no fractional part, i.e. whether flooring it
    /// to whole seconds loses information.
    const auto decimal64_has_whole_seconds = [&]
    {
        const auto & decimal = src.safeGet<Decimal64>();
        return decimal.getValue().value % decimal.getScaleMultiplier().value == 0;
    };

    /// A `Time` value is a signed count of seconds, so it can arrive either as `Int64` or as `UInt64`
    /// depending on how the literal was produced.
    const auto time_to_seconds = [&]() -> Int64
    {
        if (src.getType() == Field::Types::Int64)
            return src.safeGet<Int64>();
        return static_cast<Int64>(src.safeGet<UInt64>());
    };

    /// Under `strict`, mirror the accurate-cast validity checks of `Transformer` (DateTimeTransforms.h)
    /// for `Time` / `Time64` sources: a value that the lossy conversion below would truncate or wrap is
    /// not exactly representable in the target type and therefore cannot equal any stored value - the
    /// branches return Null instead, so strict `IN` semantics stay exact.
    const auto seconds_representable_as_date = [](Int64 seconds)
    {
        return seconds >= 0 && seconds <= static_cast<Int64>(0xFFFFFFFFL) && seconds % DATE_SECONDS_PER_DAY == 0;
    };
    const auto seconds_representable_as_date32 = [](Int64 seconds)
    {
        return seconds >= static_cast<Int64>(DATE_LUT_MIN_EXTEND_DAY_NUM) * DATE_SECONDS_PER_DAY
            && seconds <= MAX_DATE32_TIMESTAMP && seconds % DATE_SECONDS_PER_DAY == 0;
    };
    const auto seconds_representable_as_datetime = [](Int64 seconds)
    {
        return seconds >= 0 && seconds <= static_cast<Int64>(0xFFFFFFFFL);
    };

    /// `Time` and `Time64` are timezone-unaware, so the whole-second value is interpreted in UTC, the
    /// same way as the column path (`ToDateTransformFromTime64` / `ToDate32TransformFromTime64`).
    /// Route through `ToDateImpl` so that a `VALUES` constant and the runtime conversion of the same
    /// value agree under every `date_time_overflow_behavior`.
    const auto seconds_to_date = [&](Int64 seconds) -> Field
    {
        const auto & utc = DateLUT::instance("UTC");
        if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
            return static_cast<UInt64>(ToDateImpl<FormatSettings::DateTimeOverflowBehavior::Throw>::execute(seconds, utc));
        if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
            return static_cast<UInt64>(ToDateImpl<FormatSettings::DateTimeOverflowBehavior::Saturate>::execute(seconds, utc));
        return static_cast<UInt64>(ToDateImpl<FormatSettings::DateTimeOverflowBehavior::Ignore>::execute(seconds, utc));
    };

    /// Mirror `ToDateTimeImpl::execute(Int64)` - the column path used by `CAST` and `INSERT SELECT` - so that
    /// a `VALUES` constant and the runtime conversion of the same value agree. In particular, with the default
    /// `ignore` behavior a negative value wraps into the end of the `DateTime` range rather than being clamped
    /// to the epoch.
    const auto seconds_to_datetime = [&](Int64 seconds) -> Field
    {
        if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Ignore)
            return static_cast<UInt64>(static_cast<UInt32>(seconds));

        if (seconds < 0 || seconds > MAX_DATETIME_TIMESTAMP)
        {
            if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                return seconds < 0 ? UInt64(0) : static_cast<UInt64>(std::numeric_limits<UInt32>::max());
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", seconds);
        }
        return static_cast<UInt64>(seconds);
    };

    /// A materialization caller (`convert_inexact_floats`, not `strict`) under `date_time_overflow_behavior = 'throw'`
    /// or `'saturate'` consumes the converted value as the one to store, also as an element of an `Array`, a `Tuple`
    /// or a `Map`, where nothing checks it against the `UInt32` storage of `DateTime` afterwards.
    const bool materialize_with_overflow_behavior = !strict && convert_inexact_floats
        && format_settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore;

    /// Mirror `ToDateTimeImpl` - `CAST` of a `Date` (`execute(UInt16)`) or a `Date32` (`execute(Int32)`) to `DateTime` -
    /// for such a caller: `throw` raises for a day outside the `DateTime` range and `saturate` clamps it to that range.
    const auto day_num_to_datetime = [&](Int64 day_num, bool from_date32) -> Field
    {
        if (day_num < 0 || day_num > MAX_DATETIME_DAY_NUM)
        {
            if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", day_num);
            if (day_num < 0)
                return UInt64(0);
            day_num = MAX_DATETIME_DAY_NUM;
        }
        const auto & time_zone = static_cast<const DataTypeDateTime &>(type).getTimeZone();
        if (!from_date32)
            return static_cast<UInt64>(static_cast<UInt32>(time_zone.fromDayNum(DayNum(static_cast<UInt16>(day_num)))));
        /// The start of 1970-01-01 is negative ahead of UTC, and `ToDateTimeImpl` clamps it to the epoch.
        return static_cast<UInt64>(std::max<Int64>(time_zone.fromDayNum(ExtendedDayNum(static_cast<Int32>(day_num))), 0));
    };

    /// The timestamp of a `Date` / `Date32` converted to `DateTime`. An exact caller keeps it even outside the range of
    /// `DateTime`, see the `Date32` -> `DateTime` branch below. A materialization caller under the default `ignore` mode
    /// stores it, and a timestamp outside the `UInt32` storage of `DateTime` would be truncated modulo 2^32 by the
    /// insertion, so it is not representable (Null), the same as for such a scalar constant in `convertColumnToType`
    /// (`dateTimeValueFitsStorage`) - also as an element of an `Array`, a `Tuple` or a `Map`, which gets the source
    /// element type as its hint (see `elementSourceHint`) and so reaches the branches below.
    const auto datetime_to_store = [&](Int64 seconds) -> Field
    {
        if (!strict && convert_inexact_floats
            && (seconds < 0 || seconds > static_cast<Int64>(std::numeric_limits<UInt32>::max())))
            return {};
        return seconds;
    };

    /// `ToDate32Impl` is not parameterized by the overflow behavior - `Date32` covers the whole
    /// representable day-number range - so the column path applies no range handling either.
    const auto seconds_to_date32 = [&](Int64 seconds) -> Field
    {
        return static_cast<Int64>(ToDate32Impl::execute(seconds, DateLUT::instance("UTC")));
    };

    /// Conversion between Date and DateTime, Time and vice versa.
    if (which_type.isDate() && which_from_type.isDateTime())
    {
        return static_cast<UInt16>(static_cast<const DataTypeDateTime &>(*from_type_hint).getTimeZone().toDayNum(src.safeGet<UInt64>()).toUnderType());
    }
    if (which_type.isDate32() && which_from_type.isDateTime())
    {
        return static_cast<Int32>(
            static_cast<const DataTypeDateTime &>(*from_type_hint).getTimeZone().toDayNum(src.safeGet<UInt64>()).toUnderType());
    }
    if (which_type.isDateTime() && which_from_type.isDate())
    {
        const Int64 day_num = static_cast<UInt16>(src.safeGet<UInt64>());
        if (materialize_with_overflow_behavior)
            return day_num_to_datetime(day_num, /*from_date32=*/false);
        return datetime_to_store(static_cast<const DataTypeDateTime &>(type).getTimeZone().fromDayNum(DayNum(static_cast<UInt16>(day_num))));
    }
    if (which_type.isDateTime() && which_from_type.isDate32())
    {
        /// Use `ExtendedDayNum`: narrowing the day number to `UInt16` wraps around, so `0000-01-01`
        /// (day `-719528`) would become day `1368` and the resulting bound would spuriously match rows in
        /// 1973. The exact timestamp is kept even when it falls outside the range of `DateTime` - it is then
        /// simply outside the range of every stored value, which is what the exact-bound users
        /// (`SetUtils`, `KeyCondition`) need. This mirrors the `Date` -> `DateTime` branch above. A materialization
        /// caller under `throw` or `saturate` stores the value, so it gets what `CAST` gives instead.
        const Int32 day_num = static_cast<Int32>(src.safeGet<Int32>());
        if (materialize_with_overflow_behavior)
            return day_num_to_datetime(day_num, /*from_date32=*/true);
        return datetime_to_store(static_cast<const DataTypeDateTime &>(type).getTimeZone().fromDayNum(ExtendedDayNum(day_num)));
    }
    if (which_type.isDateTime64() && which_from_type.isDate())
    {
        const auto & date_time64_type = static_cast<const DataTypeDateTime64 &>(type);
        const auto value = date_time64_type.getTimeZone().fromDayNum(DayNum(static_cast<UInt16>(src.safeGet<UInt16>())));
        return DecimalField<DateTime64>(
            DecimalUtils::decimalFromComponentsWithMultiplier<DateTime64>(value, 0, date_time64_type.getScaleMultiplier()),
            date_time64_type.getScale());
    }
    if (which_type.isDateTime64() && which_from_type.isDate32())
    {
        const auto & date_time64_type = static_cast<const DataTypeDateTime64 &>(type);
        const auto value = date_time64_type.getTimeZone().fromDayNum(ExtendedDayNum(static_cast<Int32>(src.safeGet<Int32>())));
        /// The whole-seconds value of an extended-range date (e.g. `9999-12-31` = 253402214400) times a large
        /// scale multiplier can exceed the underlying `Int64`. Such a value is not representable in this
        /// `DateTime64` and therefore cannot equal any stored value - an exact-bound caller gets Null ("cannot
        /// convert") instead of `DECIMAL_OVERFLOW` from the multiplication, while a materialization caller gets
        /// the `date_time_overflow_behavior` outcome of the equivalent `CAST` (see `dateTime64OutOfWindow`).
        const Int64 scale_multiplier = date_time64_type.getScaleMultiplier();
        DateTime64 result;
        if (!DecimalUtils::tryGetDecimalFromComponentsWithMultiplier<DateTime64>(value, 0, scale_multiplier, result))
            return dateTime64OutOfWindow<DateTime64>(
                Field(static_cast<Int64>(value)), type, std::nullopt,
                minTicksForDateTime64(scale_multiplier), maxTicksForDateTime64(scale_multiplier),
                date_time64_type.getScale(), format_settings, strict, convert_inexact_floats);
        return DecimalField<DateTime64>(result, date_time64_type.getScale());
    }
    if (which_type.isDate() && which_from_type.isTime())
    {
        const Int64 seconds = time_to_seconds();
        if (strict && !seconds_representable_as_date(seconds))
            return {};
        return seconds_to_date(seconds);
    }
    if (which_type.isDate32() && which_from_type.isTime())
    {
        const Int64 seconds = time_to_seconds();
        if (strict && !seconds_representable_as_date32(seconds))
            return {};
        return seconds_to_date32(seconds);
    }
    if (which_type.isDate() && which_from_type.isTime64())
    {
        const Int64 seconds = decimal64_to_seconds();
        if (strict && !(decimal64_has_whole_seconds() && seconds_representable_as_date(seconds)))
            return {};
        return seconds_to_date(seconds);
    }
    if (which_type.isDate32() && which_from_type.isTime64())
    {
        const Int64 seconds = decimal64_to_seconds();
        if (strict && !(decimal64_has_whole_seconds() && seconds_representable_as_date32(seconds)))
            return {};
        return seconds_to_date32(seconds);
    }
    if (which_type.isDateTime() && which_from_type.isTime())
    {
        /// Scale-zero sibling of the `Time64` case below. Without it a `Time` constant is the one
        /// `Time` / `Time64` -> whole-second combination with no `Field` path, so `DateTime IN
        /// (CAST(... AS Time))` reports `TYPE_MISMATCH` while every sibling conversion works.
        const Int64 seconds = time_to_seconds();
        if (strict && !seconds_representable_as_datetime(seconds))
            return {};
        return seconds_to_datetime(seconds);
    }
    if (which_type.isDateTime() && which_from_type.isTime64())
    {
        const Int64 seconds = decimal64_to_seconds();
        if (strict && !(decimal64_has_whole_seconds() && seconds_representable_as_datetime(seconds)))
            return {};
        return seconds_to_datetime(seconds);
    }
    if (which_type.isDateTime() && which_from_type.isDateTime64())
    {
        const Int64 seconds = decimal64_to_seconds();
        if (strict && !(decimal64_has_whole_seconds() && seconds_representable_as_datetime(seconds)))
            return {};
        return seconds_to_datetime(seconds);
    }
    /// As `DateTime` -> `Date` above, the day in the source time zone; a `DateTime64` also covers days a `Date` cannot hold.
    if (which_type.isDate() && which_from_type.isDateTime64())
    {
        const Int64 day_num = static_cast<const DataTypeDateTime64 &>(*from_type_hint).getTimeZone().toDayNum(decimal64_to_seconds()).toUnderType();
        if (strict && (day_num < 0 || day_num > DATE_LUT_MAX_DAY_NUM))
            return {};
        /// A materialization caller gets what `ToDateImpl` gives for a `DateTime64` in `CAST`: `throw` raises and
        /// `saturate` clamps a day that `Date` cannot hold. The default `ignore` wraps it, as before.
        if (materialize_with_overflow_behavior && (day_num < 0 || day_num > DATE_LUT_MAX_DAY_NUM))
        {
            if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", decimal64_to_seconds());
            if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                return static_cast<UInt16>(day_num < 0 ? 0 : DATE_LUT_MAX_DAY_NUM);
        }
        return static_cast<UInt16>(day_num);
    }
    if (which_type.isDate32() && which_from_type.isDateTime64())
    {
        const Int64 day_num = static_cast<const DataTypeDateTime64 &>(*from_type_hint).getTimeZone().toDayNum(decimal64_to_seconds()).toUnderType();
        if (strict && (day_num < DATE_LUT_MIN_EXTEND_DAY_NUM || day_num > DATE_LUT_MAX_EXTEND_DAY_NUM))
            return {};
        return static_cast<Int32>(day_num);
    }
    if (which_type.isTime() && which_from_type.isTime64())
    {
        /// Mirror `TransformTime64<ToTimeTransform64Signed<Int64, Int32, ...>>`: floor the
        /// sub-second part towards negative infinity (already done by `decimal64_to_seconds`), then
        /// clamp to the `Time` range - which `ToTimeTransform64Signed` does for every behavior
        /// except `throw`.
        const Int64 seconds = decimal64_to_seconds();
        if (strict
            && !(decimal64_has_whole_seconds() && seconds >= -static_cast<Int64>(MAX_TIME_TIMESTAMP)
                 && seconds <= static_cast<Int64>(MAX_TIME_TIMESTAMP)))
            return {};
        if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw
            && (seconds < -MAX_TIME_TIMESTAMP || seconds > MAX_TIME_TIMESTAMP))
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time", seconds);

        return static_cast<Int64>(std::clamp(seconds, -static_cast<Int64>(MAX_TIME_TIMESTAMP), static_cast<Int64>(MAX_TIME_TIMESTAMP)));
    }
    if (which_type.isDateTime64() && which_from_type.isTime64())
    {
        /// `Time64` and `DateTime64` use the same decimal representation. Drop the type hint so the
        /// `DateTime64` tick conversion below preserves the fractional component; under `strict` it
        /// rejects values that do not survive a scale reduction.
        return convertFieldToTypeImpl(src, type, nullptr, format_settings, strict, convert_inexact_floats);
    }
    if (!strict && which_type.isTime64() && (which_from_type.isDateTime() || which_from_type.isDateTime64())
        && isDateTime64TicksSourceFieldType(src.getType()))
    {
        /// A `DateTime` / `DateTime64` source is *not* a raw tick source for `Time64` when the constant is
        /// materialized as a `Time64` value: the column path (`ToTime64Transform::execute(UInt32)` and the
        /// `DateTime64` -> `Time64` loop in `ConvertImpl`) projects the timestamp to the local seconds-of-day
        /// of the source timezone first. Without this branch the tick helper below would reinterpret the epoch
        /// value itself as a time-of-day whenever it happens to land inside the clock window, so
        /// `INSERT ... VALUES` would materialize a different `Time64` than `INSERT ... SELECT` / `CAST` for
        /// the very same constant - e.g. `toDateTime('1970-01-02 12:34:56', 'UTC')` is 131696 raw seconds,
        /// inside the clock window, and would become `36:34:56` instead of `12:34:56`.
        ///
        /// `strict` is deliberately excluded: there the caller is deciding exact set membership or key ranges,
        /// and the comparison itself happens in `getLeastSupertype(Time64, DateTime64)` = `DateTime64`, where a
        /// `Time64` is exactly its raw ticks. Reinterpreting the epoch value as ticks - what the helper below
        /// does - is therefore the answer that agrees with `=`, while projecting would make `IN` disagree with
        /// it in both directions. Both halves are pinned by `05218_datetime64_time64_in_constant_window`.

        const auto & time64_type = static_cast<const DataTypeTime64 &>(type);
        const Int64 to_scale_multiplier = time64_type.getScaleMultiplier();

        Int64 utc_seconds = 0;
        Int64 fraction_to = 0;
        const DateLUTImpl * time_zone = nullptr;

        if (which_from_type.isDateTime())
        {
            time_zone = &static_cast<const DataTypeDateTime &>(*from_type_hint).getTimeZone();
            const auto from_ticks = dateTime64TicksFromField(src, /*scale_multiplier_to=*/1, /*strict=*/false);
            if (!from_ticks)
                return {};
            utc_seconds = *from_ticks;
        }
        else
        {
            const auto & from_type = static_cast<const DataTypeDateTime64 &>(*from_type_hint);
            time_zone = &from_type.getTimeZone();

            /// Split and localize at the source scale, where the sub-second fraction is intact, exactly
            /// like the column path: rescaling first can truncate a negative fraction across the second
            /// boundary and pick the timezone offset of the next second.
            const Int64 from_scale_multiplier = from_type.getScaleMultiplier();
            const auto from_ticks = dateTime64TicksFromField(src, from_scale_multiplier, /*strict=*/false);
            if (!from_ticks)
                return {};

            utc_seconds = *from_ticks / from_scale_multiplier;
            Int64 fraction = *from_ticks % from_scale_multiplier;
            if (fraction < 0)
            {
                utc_seconds -= 1;
                fraction += from_scale_multiplier;
            }

            fraction_to = to_scale_multiplier >= from_scale_multiplier
                ? fraction * (to_scale_multiplier / from_scale_multiplier)
                : fraction / (from_scale_multiplier / to_scale_multiplier);
        }

        const Int64 offset = time_zone->timezoneOffset(utc_seconds);
        /// Reduce modulo 86400 before adding the offset: the sum overflows `Int64` for extreme inputs,
        /// and reducing first leaves the seconds-of-day unchanged.
        Int64 local_seconds = (utc_seconds % 86400 + offset) % 86400;
        if (local_seconds < 0)
            local_seconds += 86400;

        return DecimalField<Time64>(Time64(local_seconds * to_scale_multiplier + fraction_to), time64_type.getScale());
    }
    if (!strict && convert_inexact_floats && which_type.isTimeOrTime64() && which_from_type.isDateOrDate32())
    {
        /// Materialization callers set `convert_inexact_floats` and take midnight, as `CAST` does.
        /// Even a non-strict `IN` lookup needs the exact key `24:00:00` for `1970-01-02` in UTC.
        if (which_type.isTime())
            return static_cast<Int64>(0);
        return DecimalField<Time64>(Time64(0), static_cast<const DataTypeTime64 &>(type).getScale());
    }
    if (!strict && convert_inexact_floats && which_type.isTime() && which_from_type.isDateTime()
        && (src.getType() == Field::Types::UInt64 || src.getType() == Field::Types::Int64))
    {
        /// Same as the `DateTime` -> `Time64` branch above: a materialized `Time` is the local seconds-of-day of
        /// the source timezone, as `CAST` gives, not the unix timestamp read as a duration -
        /// `toDateTime('2026-01-02 12:34:56', 'UTC')` is `12:34:56`, not the greatest `Time`.
        ///
        /// Only for materialization callers (`convert_inexact_floats`): an exact lookup caller (for example the key
        /// extraction of `EmbeddedRocksDB` / `KeeperMap` in `KVStorageUtils`) compares against the constant, and
        /// `Time = DateTime` compares the raw seconds, so projecting would make it miss the matching rows.
        const Int64 utc_seconds = src.getType() == Field::Types::UInt64
            ? static_cast<Int64>(src.safeGet<UInt64>())
            : src.safeGet<Int64>();
        const Int64 offset = static_cast<const DataTypeDateTime &>(*from_type_hint).getTimeZone().timezoneOffset(utc_seconds);
        Int64 local_seconds = (utc_seconds % 86400 + offset) % 86400;
        if (local_seconds < 0)
            local_seconds += 86400;
        return local_seconds;
    }
    if (!strict && convert_inexact_floats
        && format_settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore
        && which_type.isDate() && which_from_type.isDate32()
        && (src.getType() == Field::Types::UInt64 || src.getType() == Field::Types::Int64))
    {
        /// A materialization caller that asked for `throw` or `saturate` gets what `CAST` of a `Date32` to `Date`
        /// gives: an exception, or the nearest end of the `Date` range. The default `ignore` mode keeps rejecting
        /// a day number that `Date` cannot hold, see the numeric branches below.
        const Int64 day_num = src.getType() == Field::Types::UInt64
            ? static_cast<Int64>(src.safeGet<UInt64>())
            : src.safeGet<Int64>();
        if (day_num >= 0 && day_num <= DATE_LUT_MAX_DAY_NUM)
            return static_cast<UInt64>(day_num);
        if (format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
            throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", day_num);
        return static_cast<UInt64>(day_num < 0 ? 0 : DATE_LUT_MAX_DAY_NUM);
    }
    if (which_type.isTime() && which_from_type.isDate())
    {
        return static_cast<const DataTypeTime &>(type).getTimeZone().fromDayNum(DayNum(static_cast<DayNum::UnderlyingType>(src.safeGet<UInt64>())));
    }
    if (which_type.isTime() && which_from_type.isDate32())
    {
        /// Same as above: use `ExtendedDayNum` instead of narrowing the day number to `UInt16`.
        return static_cast<const DataTypeTime &>(type).getTimeZone().fromDayNum(ExtendedDayNum(static_cast<Int32>(src.safeGet<Int32>())));
    }
    if (which_type.isTime64() && which_from_type.isDate())
    {
        const auto & time64_type = static_cast<const DataTypeTime64 &>(type);
        const auto value = time64_type.getTimeZone().fromDayNum(DayNum(static_cast<DayNum::UnderlyingType>(src.safeGet<UInt16>())));
        return DecimalField<Time64>(
            DecimalUtils::decimalFromComponentsWithMultiplier<Time64>(value, 0, time64_type.getScaleMultiplier()),
            time64_type.getScale());
    }
    if (which_type.isTime64() && which_from_type.isDate32())
    {
        const auto & time64_type = static_cast<const DataTypeTime64 &>(type);
        const auto value = time64_type.getTimeZone().fromDayNum(ExtendedDayNum(static_cast<Int32>(src.safeGet<Int32>())));
        /// Same as the `Date32` -> `DateTime64` branch above: an unrepresentable value cannot match anything.
        Time64 result;
        if (!DecimalUtils::tryGetDecimalFromComponentsWithMultiplier<Time64>(value, 0, time64_type.getScaleMultiplier(), result))
            return {};
        return DecimalField<Time64>(result, time64_type.getScale());
    }
    if (type.isValueRepresentedByNumber() && src.getType() != Field::Types::String)
    {
        /// Bool is not represented in which_type, so we need to handle it separately.
        /// See the comment for `strict` in convertFieldToType.h for details.
        if (isInt64OrUInt64orBoolFieldType(src.getType()) && (type.getName() == "Bool" || isSimpleAggregateFunctionOfBool(type)))
        {
            if (strict)
            {
                if (src.getType() == Field::Types::Int64)
                {
                    Int64 val = src.safeGet<Int64>();
                    if (val == 0 || val == 1)
                        return bool(val);
                    return {};
                }
                UInt64 val = src.safeGet<UInt64>();
                if (val <= 1)
                    return bool(val);
                return {};
            }
            return bool(src.safeGet<bool>());
        }

        if (which_type.isUInt8())
            return convertNumericType<UInt8>(src, type, strict, convert_inexact_floats);
        if (which_type.isUInt16())
            return convertNumericType<UInt16>(src, type, strict, convert_inexact_floats);
        if (which_type.isUInt32())
            return convertNumericType<UInt32>(src, type, strict, convert_inexact_floats);
        if (which_type.isUInt64())
            return convertNumericType<UInt64>(src, type, strict, convert_inexact_floats);
        if (which_type.isUInt128())
            return convertNumericType<UInt128>(src, type, strict, convert_inexact_floats);
        if (which_type.isUInt256())
            return convertNumericType<UInt256>(src, type, strict, convert_inexact_floats);
        if (which_type.isUInt512())
            return convertNumericType<UInt512>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt8())
            return convertNumericType<Int8>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt16())
            return convertNumericType<Int16>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt32())
            return convertNumericType<Int32>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt64())
            return convertNumericType<Int64>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt128())
            return convertNumericType<Int128>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt256())
            return convertNumericType<Int256>(src, type, strict, convert_inexact_floats);
        if (which_type.isInt512())
            return convertNumericType<Int512>(src, type, strict, convert_inexact_floats);
        if (which_type.isBFloat16())
            return convertNumericType<BFloat16>(src, type, strict, convert_inexact_floats);
        if (which_type.isFloat32())
            return convertNumericType<Float32>(src, type, strict, convert_inexact_floats);
        if (which_type.isFloat64())
            return convertNumericType<Float64>(src, type, strict, convert_inexact_floats);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal<Decimal32> *>(&type))
            return convertDecimalType(src, *ptype, strict);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal<Decimal64> *>(&type))
            return convertDecimalType(src, *ptype, strict);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal<Decimal128> *>(&type))
            return convertDecimalType(src, *ptype, strict);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal<Decimal256> *>(&type))
            return convertDecimalType(src, *ptype, strict);
        if (const auto * ptype = typeid_cast<const DataTypeDecimal<Decimal512> *>(&type))
            return convertDecimalType(src, *ptype, strict);

        if (which_type.isEnum() && (src.getType() == Field::Types::UInt64 || src.getType() == Field::Types::Int64))
        {
            /// Convert UInt64 or Int64 to Enum's value
            return dynamic_cast<const IDataTypeEnum &>(type).castToValue(src);
        }

        if (!strict && convert_inexact_floats
            && format_settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore
            && (which_type.isDate() || which_type.isDate32() || which_type.isDateTime() || which_type.isTime())
            && (src.getType() == Field::Types::UInt64 || src.getType() == Field::Types::Int64))
        {
            /// A materialization caller that asked for `throw` or `saturate`, see `materializeIntegerAsDateOrTime`.
            /// A `Typed` source, and an `Ambiguous` one within the range of the type, keep the conversion of the default
            /// `ignore` mode below.
            const IntegerSourceKind source_kind = classifyIntegerSourceHint(from_type_hint);
            const auto materialize = [&](auto value) -> std::optional<Field>
            {
                if (source_kind == IntegerSourceKind::Plain)
                    return materializeIntegerAsDateOrTime(value, which_type, type, format_settings.date_time_overflow_behavior);
                if (source_kind == IntegerSourceKind::Ambiguous && !integerFitsDateOrTimeAsIs(value, which_type))
                    return Field{};
                return std::nullopt;
            };
            std::optional<Field> materialized = src.getType() == Field::Types::UInt64
                ? materialize(src.safeGet<UInt64>())
                : materialize(src.safeGet<Int64>());
            if (materialized)
                return std::move(*materialized);
        }

        if (which_type.isEnum() && isWideIntegerFieldType(src.getType()))
        {
            /// Enum values fit `Int64`, so a wider integer is checked as the same `Int64` value.
            Field narrowed = convertNumericType<Int64>(src, type, strict, convert_inexact_floats);
            if (narrowed.isNull())
                return {};
            return dynamic_cast<const IDataTypeEnum &>(type).castToValue(narrowed);
        }

        if (which_type.isDate() && (src.getType() == Field::Types::UInt64 || isWideIntegerFieldType(src.getType())))
        {
            /// Date is UInt16 under the hood; range-check so out-of-range integers
            /// don't get silently truncated by the Date serializer downstream.
            return convertNumericType<UInt16>(src, type, strict, convert_inexact_floats);
        }

        /// `Int64` is not accepted: it is also the `Field` of a `Date32` or `Time` value, which is not a number of seconds since the epoch.
        if (which_type.isDateTime() && (src.getType() == Field::Types::UInt64 || isWideIntegerFieldType(src.getType())))
        {
            /// `DateTime` stores `UInt32` under the hood, so `UInt64` is the canonical `Field` type,
            /// but only a value that fits `UInt32` is representable: range-check it, or the column
            /// insertion downstream truncates it modulo 2^32 and an exact `IN` constant matches an
            /// unrelated row - `dt IN (toUInt64(4294967296))` matched the epoch row.
            return convertNumericType<UInt32>(src, type, strict, convert_inexact_floats);
        }

        if (which_type.isTime() && isWideIntegerFieldType(src.getType()))
        {
            /// A `Time` value is within `[-MAX_TIME_TIMESTAMP, MAX_TIME_TIMESTAMP]` seconds.
            Field converted = convertNumericType<Int32>(src, type, strict, convert_inexact_floats);
            if (converted.isNull())
                return {};
            const Int64 seconds = converted.safeGet<Int64>();
            if (seconds < -static_cast<Int64>(MAX_TIME_TIMESTAMP) || seconds > static_cast<Int64>(MAX_TIME_TIMESTAMP))
                return {};
            return converted;
        }

        if (which_type.isTime() && (src.getType() == Field::Types::UInt64 || src.getType() == Field::Types::Int64))
        {
            /// `Time` stores `Int32` under the hood; convert through `Int32` to produce the canonical
            /// `Int64` `Field` matching what `Time` part loading produces, and to range-check the input
            /// so out-of-range integers are not silently truncated by the `Time` serializer downstream.
            return convertNumericType<Int32>(src, type, strict, convert_inexact_floats);
        }

        if (which_type.isDate32()
            && (src.getType() == Field::Types::Int64 || src.getType() == Field::Types::UInt64 || isWideIntegerFieldType(src.getType())))
        {
            /// `Date32` stores an `Int32` day number under the hood (the canonical `Field` type is `Int64`),
            /// but only `[DATE_LUT_MIN_EXTEND_DAY_NUM, DATE_LUT_MAX_EXTEND_DAY_NUM]` = `[0000-01-01, 9999-12-31]`
            /// is representable. Reject day numbers outside that window so exact `IN` constants and the
            /// `VALUES` expression fallback cannot materialize impossible `Date32` values.
            Field converted = convertNumericType<Int64>(src, type, strict, convert_inexact_floats);
            if (!converted.isNull())
            {
                const Int64 day_num = converted.safeGet<Int64>();
                if (day_num < DATE_LUT_MIN_EXTEND_DAY_NUM || day_num > DATE_LUT_MAX_EXTEND_DAY_NUM)
                    return {};
            }
            return converted;
        }

        if (which_type.isDateTime64() && isDateTime64TicksSourceFieldType(src.getType()))
        {
            /// `DateTime64` is a `Decimal64` carrier with a calendar window narrower than its `Int64` ticks - the same
            /// window `ConvertImpl` applies. A value whose rescale overflows the ticks, or that lands outside the
            /// window, is not representable: for an exact `IN` constant or a key range that is Null ("cannot
            /// convert"), like the `Date32` branch above, while a materialization caller gets the
            /// `date_time_overflow_behavior` outcome of the equivalent `CAST` - see `dateTime64OutOfWindow`.
            const auto & date_time64_type = static_cast<const DataTypeDateTime64 &>(type);
            const Int64 scale_multiplier = date_time64_type.getScaleMultiplier();
            const Int64 min_ticks = minTicksForDateTime64(scale_multiplier);
            const Int64 max_ticks = maxTicksForDateTime64(scale_multiplier);
            const auto ticks = dateTime64TicksFromField(src, scale_multiplier, strict);
            if (!ticks || *ticks < min_ticks || *ticks > max_ticks)
                return dateTime64OutOfWindow<DateTime64>(
                    src, type, ticks, min_ticks, max_ticks, date_time64_type.getScale(), format_settings, strict, convert_inexact_floats);
            return DecimalField<DateTime64>(DateTime64(*ticks), date_time64_type.getScale());
        }

        if (which_type.isTime64() && isDateTime64TicksSourceFieldType(src.getType()))
        {
            /// Same as the `DateTime64` branch above, against the clock window of `Time64`.
            const auto & time64_type = static_cast<const DataTypeTime64 &>(type);
            const Int64 scale_multiplier = time64_type.getScaleMultiplier();
            const Int64 min_ticks = minTicksForTime64(scale_multiplier);
            const Int64 max_ticks = maxTicksForTime64(scale_multiplier);
            const auto ticks = dateTime64TicksFromField(src, scale_multiplier, strict);
            if (!ticks || *ticks < min_ticks || *ticks > max_ticks)
                return dateTime64OutOfWindow<Time64>(
                    src, type, ticks, min_ticks, max_ticks, time64_type.getScale(), format_settings, strict, convert_inexact_floats);
            return DecimalField<Time64>(Time64(*ticks), time64_type.getScale());
        }

        /// For toDate('xxx') in 1::Int64. Date is UInt16 under the hood;
        /// range-check so out-of-range integers don't get silently truncated
        /// by the Date serializer downstream.
        if (which_type.isDate() && src.getType() == Field::Types::Int64)
        {
            return convertNumericType<UInt16>(src, type, strict, convert_inexact_floats);
        }

        if (which_type.isIPv4() && src.getType() == Field::Types::IPv4)
        {
            /// Already in needed type.
            return src;
        }
        /// `IPv4` is compared only with unsigned integers.
        if (which_type.isIPv4()
            && (src.getType() == Field::Types::UInt64 || src.getType() == Field::Types::UInt128 || src.getType() == Field::Types::UInt256
                || src.getType() == Field::Types::UInt512))
        {
            /// Convert through UInt32, which is the underlying type for native IPv4.
            Field converted = convertNumericType<UInt32>(src, type, strict, convert_inexact_floats);
            if (converted.isNull())
                return {};
            return static_cast<IPv4>(converted.safeGet<UInt32>());
        }
    }
    else if ((which_type.isUUID() || which_type.isUUID2()) && src.getType() == Field::Types::UUID)
    {
        /// `UUID` and `UUID2` share the `Field` representation (`Field::Types::UUID`), but they store the value in
        /// different layouts that differ only by swapping the two 64-bit halves: `UUID` keeps the historical layout,
        /// while `UUID2` keeps the big-endian, correctly-sorting one. When the source constant came from the other
        /// type - which we can tell only from `from_type_hint` - swap the halves so the value matches the destination
        /// encoding; otherwise (same type, or no hint) it is expected to be already in the needed layout.
        /// A `Variant` source tells the type by its single `UUID` or `UUID2` alternative.
        const auto source_type = getUUIDSourceType(from_type_hint);
        if ((which_type.isUUID() && source_type == TypeIndex::UUID2) || (which_type.isUUID2() && source_type == TypeIndex::UUID))
            return UUIDHelpers::swapHalves(src.safeGet<UUID>());
        return src;
    }
    else if (which_type.isIPv6())
    {
        /// Already in needed type.
        if (src.getType() == Field::Types::IPv6)
            return src;
        /// Treat FixedString(16) as a binary representation of IPv6
        if (which_from_type.isFixedString() && assert_cast<const DataTypeFixedString *>(from_type_hint)->getN() == IPV6_BINARY_LENGTH)
        {
            const auto col = type.createColumn();
            ReadBufferFromString in_buffer(src.safeGet<String>());
            type.getDefaultSerialization()->deserializeBinary(*col, in_buffer, getDefaultFormatSettings());
            return (*col)[0];
        }
    }
    else if (which_type.isStringOrFixedString())
    {
        if (src.getType() == Field::Types::String)
        {
            if (which_type.isFixedString())
            {
                size_t n = assert_cast<const DataTypeFixedString &>(type).getN();
                const auto & src_str = src.safeGet<String>();
                if (src_str.size() < n)
                {
                    String src_str_extended = src_str;
                    src_str_extended.resize(n);
                    return src_str_extended;
                }
            }
            return src;
        }

        /// An Enum arrives as its underlying number, but `CAST(enum AS String)` uses the name.
        const IDataType * unwrapped_hint = removeNullableAndLowCardinalityFromHint(from_type_hint);

        /// Re-enter so that a `FixedString` target still zero-pads the name to its width.
        if (const auto * enum_from_type = dynamic_cast<const IDataTypeEnum *>(unwrapped_hint))
            return convertFieldToTypeImpl(
                enum_from_type->castToName(src), type, nullptr, format_settings, strict, convert_inexact_floats);

        if (from_type_hint && typeContainsUUID2(*from_type_hint))
            return applyVisitor(FieldVisitorToString(), uuid2LeavesToUUIDLayout(src, *from_type_hint));

        return applyVisitor(FieldVisitorToString(), src);
    }
    else if (const DataTypeArray * type_array = typeid_cast<const DataTypeArray *>(&type))
    {
        if (src.getType() == Field::Types::Array)
        {
            const Array & src_arr = src.safeGet<Array>();
            size_t src_arr_size = src_arr.size();

            /// The source type of the elements matters for layout-changing conversions (e.g. `UUID` -> `UUID2`,
            /// which share the `Field` representation but differ in the order of the two 64-bit halves), so thread
            /// it into the recursion. The hint can also be a `Tuple` when a caller flattened a tuple constant into
            /// an array (e.g. the list from `IN (...)` pushed down to external storages).
            const IDataType * element_from_hint = nullptr;
            const DataTypeTuple * tuple_from_hint = nullptr;
            const IDataType * unwrapped_hint = removeNullableAndLowCardinalityFromHint(from_type_hint);
            if (const auto * array_from_hint = typeid_cast<const DataTypeArray *>(unwrapped_hint))
                element_from_hint = array_from_hint->getNestedType().get();
            else if (const auto * maybe_tuple_hint = typeid_cast<const DataTypeTuple *>(unwrapped_hint);
                     maybe_tuple_hint && maybe_tuple_hint->getElements().size() == src_arr_size)
                tuple_from_hint = maybe_tuple_hint;

            const auto & element_type = *(type_array->getNestedType());
            bool have_unconvertible_element = false;
            Array res(src_arr_size);
            for (size_t i = 0; i < src_arr_size; ++i)
            {
                const IDataType * element_source_type = tuple_from_hint ? tuple_from_hint->getElements()[i].get() : element_from_hint;
                const IDataType * nested_hint = elementSourceHint(element_source_type, from_type_hint, strict, convert_inexact_floats);
                if (!nested_hint)
                    nested_hint = elementHint(element_source_type, element_type);
                DataTypePtr inferred_hint;
                res[i] = convertFieldToType(
                    src_arr[i],
                    element_type,
                    resolveNestedSourceTypeHint(src_arr[i], element_type, nested_hint, inferred_hint),
                    format_settings,
                    strict,
                    convert_inexact_floats);
                if (isUnconvertibleElement(src_arr[i], res[i], element_type, strict))
                {
                    // See the comment for Tuples below.
                    have_unconvertible_element = true;
                }
            }

            return have_unconvertible_element ? Field(Null()) : Field(res);
        }
    }
    else if (const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        if (src.getType() == Field::Types::Tuple)
        {
            const auto & src_tuple = src.safeGet<Tuple>();
            size_t src_tuple_size = src_tuple.size();
            size_t dst_tuple_size = type_tuple->getElements().size();

            if (dst_tuple_size != src_tuple_size)
                throw Exception(
                    ErrorCodes::TYPE_MISMATCH,
                    "Bad size of tuple in IN or VALUES section. "
                    "Expected size: {}, actual size: {}",
                    dst_tuple_size,
                    src_tuple_size);

            /// As for arrays above, thread the per-element source types into the recursion.
            const auto * tuple_from_hint = typeid_cast<const DataTypeTuple *>(removeNullableAndLowCardinalityFromHint(from_type_hint));
            if (tuple_from_hint && tuple_from_hint->getElements().size() != src_tuple_size)
                tuple_from_hint = nullptr;

            Tuple res(dst_tuple_size);
            bool have_unconvertible_element = false;
            for (size_t i = 0; i < dst_tuple_size; ++i)
            {
                const auto & element_type = *(type_tuple->getElements()[i]);
                const IDataType * element_source_type = tuple_from_hint ? tuple_from_hint->getElements()[i].get() : nullptr;
                const IDataType * element_hint = elementSourceHint(element_source_type, from_type_hint, strict, convert_inexact_floats);
                if (!element_hint)
                    element_hint = elementHint(element_source_type, element_type);
                DataTypePtr inferred_hint;
                res[i] = convertFieldToType(
                    src_tuple[i],
                    element_type,
                    resolveNestedSourceTypeHint(src_tuple[i], element_type, element_hint, inferred_hint),
                    format_settings,
                    strict,
                    convert_inexact_floats);
                if (isUnconvertibleElement(src_tuple[i], res[i], element_type, strict))
                {
                    /*
                     * Either the source element was Null, or the conversion did not
                     * succeed, because the source and the requested types of the
                     * element are compatible, but the value is not convertible
                     * (e.g. trying to convert -1 from Int8 to UInt8). In these
                     * cases, consider the whole tuple also compatible but not
                     * convertible. According to the specification of this function,
                     * we must return Null in this case.
                     *
                     * The following elements might be not even compatible, so it
                     * makes sense to check them to detect user errors. Remember
                     * that there is an unconvertible element, and try to process
                     * the remaining ones. The convertFieldToType for each element
                     * will throw if it detects incompatibility.
                     */
                    have_unconvertible_element = true;
                }
            }

            return have_unconvertible_element ? Field(Null()) : Field(res);
        }
    }
    else if (const DataTypeQBit * type_qbit = typeid_cast<const DataTypeQBit *>(&type))
    {
        size_t dst_dimension = type_qbit->getDimension();
        size_t dst_element_size = type_qbit->getElementSize();
        size_t dst_stride = type_qbit->getStride();
        size_t dst_num_strides = type_qbit->getNumStrides();
        /// One FixedString per (stride group, bit plane), grouped as [group][bit].
        size_t dst_num_columns = dst_element_size * dst_num_strides;
        size_t bytes_per_fixedstring = DataTypeQBit::bitsToBytes(dst_stride);
        const size_t padded_stride = bytes_per_fixedstring * 8;

        /// For tuples, we expect the input to be in the transposed format already s.t. it can by directly copied inside a QBit
        auto convert_tuple_to_qbit = [&](const auto & src_container, size_t src_size) -> Field
        {
            /// Check that we have element_size * num_strides strings (one per bit plane of each stride group)
            if (dst_num_columns != src_size)
                throw Exception(
                    ErrorCodes::TYPE_MISMATCH,
                    "Bad number of elements in IN or VALUES section when converting to QBit. Expected size: {}, actual size: {}",
                    dst_num_columns,
                    src_size);

            /// Check that each string is of expected length
            for (size_t i = 0; i < src_container.size(); i++)
            {
                const auto elem = src_container[i].template safeGet<String>();

                if (elem.size() != bytes_per_fixedstring)
                    throw Exception(
                        ErrorCodes::TYPE_MISMATCH,
                        "To construct QBit, each string within tuple must consist of {} byte{}. Got {}",
                        bytes_per_fixedstring,
                        bytes_per_fixedstring != 1 ? "s" : "",
                        elem.size());
            }
            return src_container;
        };

        /// For arrays, we expect to get normal numeric data
        auto convert_array_to_qbit = [&](const auto & src_container, size_t src_size) -> Field
        {
            if (dst_dimension != src_size)
                throw Exception(
                    ErrorCodes::TYPE_MISMATCH,
                    "Bad size of QBit in IN or VALUES section. Expected size: {}, actual size: {}",
                    dst_dimension,
                    src_size);

            for (const auto & elem : src_container)
            {
                const auto elem_type = elem.getType();
                if (elem_type != Field::Types::Int64 && elem_type != Field::Types::UInt64 && elem_type != Field::Types::Int128
                    && elem_type != Field::Types::UInt128 && elem_type != Field::Types::Int256 && elem_type != Field::Types::UInt256
                    && elem_type != Field::Types::Int512 && elem_type != Field::Types::UInt512 && elem_type != Field::Types::Float64)
                    throw Exception(
                        ErrorCodes::TYPE_MISMATCH,
                        "QBit can only be constructed from numeric values, got {}",
                        elem.getTypeName());
            }

            Tuple res(dst_num_columns);

            auto transpose_bits = [&]<typename Word, typename ElementType>() -> bool
            {
                /// Prepare output tuple buffers
                std::vector<std::string> out(dst_num_columns, std::string(bytes_per_fixedstring, '\0'));
                std::vector<char *> plane(dst_num_columns);
                for (size_t i = 0; i < dst_num_columns; ++i)
                    plane[i] = reinterpret_cast<char *>(out[i].data());

                /// Transpose each stride group independently. Dimension `i` belongs to group `i / stride` and is written into
                /// that group's element_size bit planes (tuple indices [group * element_size, group * element_size + element_size)).
                for (size_t i = 0; i < dst_dimension; ++i)
                {
                    Word w = 0;
                    ElementType v;
                    const Field & elem = src_container[i];
                    if (elem.getType() != Field::Types::Float64)
                    {
                        bool converted = true;
                        auto convert_integer = [&]<typename From>()
                        {
                            const From value = elem.safeGet<From>();
                            if constexpr (std::is_same_v<ElementType, Int8>)
                            {
                                if (strict)
                                    converted = accurate::convertNumeric<From, Int8, true>(value, v);
                                else
                                    v = static_cast<Int8>(value);
                            }
                            else if (strict || !convert_inexact_floats)
                                converted = accurate::convertNumeric<From, ElementType, true>(value, v);
                            else
                                converted = accurate::convertNumeric<From, ElementType, false>(value, v);
                        };

                        switch (elem.getType())
                        {
                            case Field::Types::UInt64: convert_integer.template operator()<UInt64>(); break;
                            case Field::Types::Int64: convert_integer.template operator()<Int64>(); break;
                            case Field::Types::UInt128: convert_integer.template operator()<UInt128>(); break;
                            case Field::Types::Int128: convert_integer.template operator()<Int128>(); break;
                            case Field::Types::UInt256: convert_integer.template operator()<UInt256>(); break;
                            case Field::Types::Int256: convert_integer.template operator()<Int256>(); break;
                            case Field::Types::UInt512: convert_integer.template operator()<UInt512>(); break;
                            default: convert_integer.template operator()<Int512>(); break;
                        }

                        /// `VALUES` and the `values` table function store the result and would turn a Null into the
                        /// column default, so an out-of-range element throws there instead of returning Null.
                        if (!converted && convert_inexact_floats && !strict)
                            throw Exception(
                                ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                                "Value {} is out of range of the {} element of QBit",
                                applyVisitor(FieldVisitorToString(), elem),
                                type_qbit->getElementType()->getName());
                        if (!converted)
                            return false;
                    }
                    else if constexpr (std::is_same_v<ElementType, Int8>)
                    {
                        /// Truncate (wrap) the numeric field to Int8 so QBit(Int8) construction has a single
                        /// contract, matching how `toInt8` / `CAST(... AS Int8)` and the VALUES / Array(Int8)
                        /// conversions handle out-of-range values (e.g. 128 -> -128). Non-finite or absurdly
                        /// large Float64 values cannot be wrapped (and casting them to a narrow integer is
                        /// undefined behaviour), so reject them explicitly, as `toInt8` does for inf/nan.
                        const Float64 f = elem.safeGet<Float64>();
                        if (!isFinite(f) || f < static_cast<Float64>(std::numeric_limits<Int64>::min())
                            || f >= static_cast<Float64>(std::numeric_limits<Int64>::max()))
                            throw Exception(
                                ErrorCodes::TYPE_MISMATCH,
                                "Cannot convert {} to the Int8 element of QBit",
                                applyVisitor(FieldVisitorToString(), elem));
                        v = static_cast<Int8>(static_cast<Int64>(f));
                    }
                    else
                        v = static_cast<ElementType>(elem.safeGet<Float64>());
                    std::memcpy(&w, &v, sizeof(Word));

                    const size_t group = i / dst_stride;
                    const size_t local_i = i - group * dst_stride;
                    SerializationQBit::transposeBits<Word>(w, local_i, padded_stride, plane.data() + group * dst_element_size);
                }

                /// Move into Fields
                for (size_t i = 0; i < dst_num_columns; ++i)
                    res[i] = Field(std::move(out[i]));
                return true;
            };

            bool transposed = false;
            if (dst_element_size == 8)
                transposed = transpose_bits.template operator()<uint8_t, Int8>();
            else if (dst_element_size == 16)
                transposed = transpose_bits.template operator()<UInt16, BFloat16>();
            else if (dst_element_size == 32)
                transposed = transpose_bits.template operator()<UInt32, Float32>();
            else
                transposed = transpose_bits.template operator()<UInt64, Float64>();

            if (!transposed)
                return {};
            return Field(res);
        };

        if (src.getType() == Field::Types::Tuple)
        {
            const auto & src_tuple = src.safeGet<Tuple>();
            return convert_tuple_to_qbit(src_tuple, src_tuple.size());
        }
        else if (src.getType() == Field::Types::Array)
        {
            const auto & src_array = src.safeGet<Array>();
            return convert_array_to_qbit(src_array, src_array.size());
        }
    }
    else if (const DataTypeMap * type_map = typeid_cast<const DataTypeMap *>(&type))
    {
        if (src.getType() == Field::Types::Map)
        {
            const auto & key_type = *type_map->getKeyType();
            const auto & value_type = *type_map->getValueType();

            /// As for arrays above, thread the source key/value types into the recursion.
            const IDataType * key_from_hint = nullptr;
            const IDataType * value_from_hint = nullptr;
            if (const auto * map_from_hint = typeid_cast<const DataTypeMap *>(removeNullableAndLowCardinalityFromHint(from_type_hint)))
            {
                key_from_hint = map_from_hint->getKeyType().get();
                value_from_hint = map_from_hint->getValueType().get();
            }

            const auto & map = src.safeGet<Map>();
            size_t map_size = map.size();

            const IDataType * key_hint = elementSourceHint(key_from_hint, from_type_hint, strict, convert_inexact_floats);
            if (!key_hint)
                key_hint = elementHint(key_from_hint, key_type);
            const IDataType * value_hint = elementSourceHint(value_from_hint, from_type_hint, strict, convert_inexact_floats);
            if (!value_hint)
                value_hint = elementHint(value_from_hint, value_type);

            Map res(map_size);

            bool have_unconvertible_element = false;

            for (size_t i = 0; i < map_size; ++i)
            {
                const auto & map_entry = map[i].safeGet<Tuple>();

                const auto & key = map_entry[0];
                const auto & value = map_entry[1];

                Tuple updated_entry(2);
                DataTypePtr inferred_hint;

                updated_entry[0] = convertFieldToType(
                    key, key_type, resolveNestedSourceTypeHint(key, key_type, key_hint, inferred_hint), format_settings, strict, convert_inexact_floats);

                if (isUnconvertibleElement(key, updated_entry[0], key_type, strict))
                    have_unconvertible_element = true;

                updated_entry[1] = convertFieldToType(
                    value, value_type, resolveNestedSourceTypeHint(value, value_type, value_hint, inferred_hint), format_settings, strict, convert_inexact_floats);
                if (isUnconvertibleElement(value, updated_entry[1], value_type, strict))
                    have_unconvertible_element = true;

                res[i] = updated_entry;
            }

            return have_unconvertible_element ? Field(Null()) : Field(res);
        }
    }
    else if (const DataTypeAggregateFunction * agg_func_type = typeid_cast<const DataTypeAggregateFunction *>(&type))
    {
        if (src.getType() != Field::Types::AggregateFunctionState)
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Cannot convert {} to {}", src.getTypeName(), agg_func_type->getName());

        const auto & name = src.safeGet<AggregateFunctionStateData>().name;
        if (agg_func_type->getName() != name
            && !DataTypeAggregateFunction::nameMatchesState(name, agg_func_type->getFunction(), agg_func_type->getVersion()))
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Cannot convert {} to {}", name, agg_func_type->getName());

        return src;
    }
    else if (const DataTypeVariant * type_variant = typeid_cast<const DataTypeVariant *>(&type))
    {
        if (src.isNull())
            return src;

        /// `UUID` and `UUID2` share the `Field` representation (`Field::Types::UUID`), so `ColumnVariant::tryInsert`
        /// stores such a value (possibly nested into an array, a tuple or a map) into the first alternative that accepts
        /// it, regardless of the source type. Convert the value for exactly that alternative, so that its layout matches
        /// the alternative. If the source type is itself another alternative of the `Variant`, the value cannot reach
        /// it through a `Field`, so throw instead of silently changing its type.
        if (from_type_hint && (typeContainsUUID2(type) || typeContainsUUID2(*from_type_hint)))
        {
            auto hint_discriminator = type_variant->tryGetVariantDiscriminator(from_type_hint->getName());
            if (!hint_discriminator)
            {
                /// A non-NULL value of `Nullable(T)` or `LowCardinality(T)` is a value of `T`, which may be an alternative.
                const IDataType * nested_hint = from_type_hint;
                if (const auto * low_cardinality_hint = typeid_cast<const DataTypeLowCardinality *>(nested_hint))
                    nested_hint = low_cardinality_hint->getDictionaryType().get();
                if (const auto * nullable_hint = typeid_cast<const DataTypeNullable *>(nested_hint))
                    nested_hint = nullable_hint->getNestedType().get();
                if (nested_hint != from_type_hint)
                    hint_discriminator = type_variant->tryGetVariantDiscriminator(nested_hint->getName());
            }

            const auto & variants = type_variant->getVariants();
            for (size_t i = 0; i < variants.size(); ++i)
            {
                auto variant_column = variants[i]->createColumn();
                if (!variant_column->tryInsert(src))
                    continue;

                if (hint_discriminator && *hint_discriminator != i)
                    throw Exception(ErrorCodes::TYPE_MISMATCH,
                        "Cannot convert a constant of type {} to {}: it would be stored as {}, because {} and {} share the value representation",
                        from_type_hint->getName(), type.getName(), variants[i]->getName(), variants[i]->getName(), from_type_hint->getName());

                return convertFieldToType(src, *variants[i], from_type_hint, format_settings, strict, convert_inexact_floats);
            }
        }

        /// If we have type hint and Variant contains such type, no need to convert field.
        if (from_type_hint && type_variant->tryGetVariantDiscriminator(from_type_hint->getName()))
            return src;

        /// Create temporary column and check if we can insert this field to the variant.
        /// If we can insert, no need to convert anything.
        auto col = type_variant->createColumn();
        if (col->tryInsert(src))
        {
            /// A date or time `Field` is a plain number, so it can land in another date or time alternative
            /// as is, e.g. a `Date` day number read as `DateTime` seconds. Convert it to that alternative.
            const auto discriminator = assert_cast<const ColumnVariant &>(*col).globalDiscriminatorAt(0);
            const auto & alternative = type_variant->getVariant(discriminator);
            const WhichDataType which_alternative(removeLowCardinality(alternative));
            if (!which_from_type.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64()
                || !which_alternative.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64())
                return src;

            Field converted = convertFieldToType(src, *alternative, from_type_hint, format_settings, strict, convert_inexact_floats);
            /// `fromDayNum` returns a signed timestamp, which the `DateTime` column of a `Variant` does not accept.
            if (converted.getType() == Field::Types::Int64 && which_alternative.isDateTime())
            {
                const Int64 seconds = converted.safeGet<Int64>();
                if (strict && !seconds_representable_as_datetime(seconds))
                    return {};
                return seconds_to_datetime(seconds);
            }
            return converted;
        }

        /// Note: the exact-alternative preference below applies only to fields that fall through to
        /// the conversion loop. A field accepted by the two fast paths above keeps `ColumnVariant`'s
        /// pre-existing alternative selection: the discriminator is chosen at column-insert time by
        /// `ColumnVariant::tryInsert`, which scans variants in sorted order. So for a suspicious
        /// `Variant(Float32, Float64)` (sorted: `Float32` before `Float64`), a `Float64` field that
        /// is exact in `Float64` but inexact in `Float32` is still stored lossily in the earlier
        /// `Float32` alternative. Making that selection lossless is a core `ColumnVariant::tryInsert`
        /// change with a far broader blast radius and is intentionally out of the scope of this fix.
        ///
        /// Otherwise try to convert field to any variant.
        /// Among the alternatives, prefer one that represents the value exactly: first try a
        /// strict (lossless) conversion across all variants, and only fall back to a lossy
        /// conversion if no alternative is exact. Without the exact-first pass, a value that
        /// fits one alternative without loss (e.g. an Int64 in `Array(Int64)`) could be stored
        /// lossily in an earlier-listed alternative (e.g. `Array(Float64)`), because non-strict
        /// conversion to a floating-point type accepts the nearest value.
        ///
        /// A strict outer conversion (the `IN` operator) must never round: it only accepts an
        /// exact alternative, so set membership stays consistent with the `=` operator. The
        /// lossy fallback therefore runs only when `strict` is false, and it only rounds floats
        /// when `convert_inexact_floats` was requested by the caller (the `values`/insert path).
        for (const auto & variant : type_variant->getVariants())
        {
            auto res = tryConvertFieldToType(src, *variant, from_type_hint, format_settings, /*strict=*/true);
            if (!res.isNull())
                return res;
        }

        if (!strict)
        {
            for (const auto & variant : type_variant->getVariants())
            {
                auto res = tryConvertFieldToType(src, *variant, from_type_hint, format_settings, /*strict=*/false, convert_inexact_floats);
                if (!res.isNull())
                    return res;
            }
        }
    }
    else if (isDynamic(type))
    {
        /// We can insert any field to Dynamic column. But `ColumnDynamic` infers the type of a new variant from the
        /// `Field` itself, and a `Field::Types::UUID` is inferred as `UUID`, while `UUID2` keeps the value in another
        /// layout. So convert a value that came from `UUID2` to the inferred type, keeping the value.
        if (from_type_hint && !src.isNull() && typeContainsUUID2(*from_type_hint))
        {
            auto inferred_type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Dynamic>(), src);
            return convertFieldToType(src, *inferred_type, from_type_hint, format_settings, strict, convert_inexact_floats);
        }
        return src;
    }
    else if (isObject(type))
    {
        if (src.getType() == Field::Types::Object)
        {
            /// The value is already of the needed kind, but the typed paths of `JSON` keep the layout of their types.
            const auto * from_object_type = typeid_cast<const DataTypeObject *>(removeNullableAndLowCardinalityFromHint(from_type_hint));
            const auto * to_object_type = typeid_cast<const DataTypeObject *>(&type);
            if (from_object_type && to_object_type && (typeContainsUUID2(*from_object_type) || typeContainsUUID2(*to_object_type)))
                return convertObjectFieldUUIDLayouts(src.safeGet<Object>(), *from_object_type, *to_object_type, format_settings);
            return src;
        }

        /// TODO: add conversion from Map/Tuple to Object.
    }

    /// Conversion from string by parsing. The parse step is shared with the column-native `convertColumnToType`.
    if (src.getType() == Field::Types::String)
    {
        const auto parsed = parseStringForConversion(src.safeGet<String>(), type, format_settings);
        if (!parsed)
            return {};

        /// The parsed value is of the parsed type, not of the original source: e.g. a `Dynamic` hint of a string would
        /// make its `UUID2` leaves, already in the layout of `UUID2`, be swapped once more as if they were `UUID`.
        const IDataType & parsed_type = parsed->promoted_type ? *parsed->promoted_type : type;
        return convertFieldToType((*parsed->column)[0], type, &parsed_type, format_settings);
    }

    throw Exception(ErrorCodes::TYPE_MISMATCH, "Type mismatch in IN or VALUES section. Expected: {}. Got: {}",
        type.getName(), src.getType());
}

}

std::optional<StringParsedForConversion> parseStringForConversion(
    std::string_view text, const IDataType & type, const FormatSettings & format_settings)
{
    const WhichDataType which_type(type);

    /// Integer text deserialization does not check for overflow: a literal too large wraps into an unrelated value.
    const auto literal_range = classifyIntegerLiteralRange(text, type);
    if (literal_range == IntegerLiteralRange::BelowMin || literal_range == IntegerLiteralRange::AboveMax)
        return {};

    /// Promote data type to avoid overflows. Note that overflows in the largest data type are still possible.
    /// But don't promote narrow floats (Float32, BFloat16): parsing the string into Float64 and narrowing back
    /// would fail the strict equality check inside `accurate::convertNumeric` for any decimal value that is not
    /// exactly representable in the narrow type, producing a Null Field and silently zero-matching comparisons
    /// like `WHERE bf16_col = '49.9'`.
    /// Also don't promote domain types (like bool) because we would otherwise use the serializer of the promoted type (e.g. UInt64 for
    /// bool, which does not allow 'true' and 'false' as input values)
    DataTypePtr promoted_type;
    if (type.canBePromoted() && !which_type.isFloat32() && !which_type.isBFloat16() && !type.getCustomSerialization())
        promoted_type = type.promoteNumericType();

    /// A composite or `Variant` type cannot be promoted, so its integer leaves are parsed at their own width.
    const bool parse_composite = which_type.isArray() || which_type.isTuple() || which_type.isMap() || which_type.isVariant();
    std::optional<FormatSettings> composite_settings;
    if (parse_composite)
    {
        composite_settings.emplace(format_settings);
        composite_settings->check_integer_text_overflow = true;
    }
    const FormatSettings & parse_settings = composite_settings ? *composite_settings : format_settings;

    /// Returns nullptr when an integer does not fit a composite type.
    auto parse = [&](const IDataType & parse_type, const FormatSettings & settings) -> MutableColumnPtr
    {
        auto column = parse_type.createColumn();
        ReadBufferFromString in_buffer(text);
        try
        {
            parse_type.getDefaultSerialization()->deserializeWholeText(*column, in_buffer, settings);
        }
        catch (Exception & e)
        {
            /// Another error with this code, such as an out-of-range date, is thrown again by the unchecked validation read below.
            if (settings.check_integer_text_overflow && e.code() == ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE)
                return nullptr;

            /// A value that ends before the deserializer expected is reported as an attempt to read after eof,
            /// which says nothing about the query - it reads like a problem with the data. Comparing a numeric
            /// column with an empty string, `WHERE n <> ''`, is a common mistake and deserves the same message
            /// as `WHERE n <> 'abc'` already gets.
            if (e.code() == ErrorCodes::UNEXPECTED_DATA_AFTER_PARSED_VALUE || e.code() == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Cannot convert string '{}' to type {}", text, type.getName());

            e.addMessage(fmt::format("while converting '{}' to {}", text, type.getName()));
            throw;
        }
        return column;
    };

    auto column = parse(promoted_type ? *promoted_type : type, parse_settings);
    if (!column)
    {
        /// The checked read stops at the integer that does not fit, so the rest of the literal is validated by an
        /// unchecked read with signed 256-bit integers, which accepts any sign and any number of digits.
        const auto signed_type = widenIntegerElements(type.getPtr(), WideIntegerCarrier::Signed);
        parse(signed_type ? *signed_type : type, format_settings);
        return {};
    }

    return StringParsedForConversion{std::move(column), std::move(promoted_type)};
}

IntegerLiteralRange classifyIntegerLiteralRange(std::string_view literal, const IDataType & to_type)
{
    /// A custom serialization reads its own text syntax: `Bool` reads `true` and `false`, not digits.
    if (to_type.getCustomSerialization())
        return IntegerLiteralRange::NotApplicable;

    const WhichDataType which_to_type(to_type);
    if (!which_to_type.isInt() && !which_to_type.isUInt())
        return IntegerLiteralRange::NotApplicable;

    bool negative = false;
    UInt512 magnitude = 0;
    bool magnitude_overflowed = false;
    if (!parseDecimalIntegerLiteral(literal, negative, magnitude, magnitude_overflowed))
        return IntegerLiteralRange::NotApplicable;

    switch (to_type.getTypeId())
    {
        case TypeIndex::UInt8:   return classifyAgainstIntegerType<UInt8>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::UInt16:  return classifyAgainstIntegerType<UInt16>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::UInt32:  return classifyAgainstIntegerType<UInt32>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::UInt64:  return classifyAgainstIntegerType<UInt64>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::UInt128: return classifyAgainstIntegerType<UInt128>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::UInt256: return classifyAgainstIntegerType<UInt256>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::UInt512: return classifyAgainstIntegerType<UInt512>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int8:    return classifyAgainstIntegerType<Int8>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int16:   return classifyAgainstIntegerType<Int16>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int32:   return classifyAgainstIntegerType<Int32>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int64:   return classifyAgainstIntegerType<Int64>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int128:  return classifyAgainstIntegerType<Int128>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int256:  return classifyAgainstIntegerType<Int256>(negative, magnitude, magnitude_overflowed);
        case TypeIndex::Int512:  return classifyAgainstIntegerType<Int512>(negative, magnitude, magnitude_overflowed);
        default:                 return IntegerLiteralRange::NotApplicable;
    }
}

Field convertFieldToTypeWithWiderIntegers(const Field & src, DataTypePtr & type, const IDataType * from_type_hint, const FormatSettings & format_settings)
{
    if (src.getType() != Field::Types::String)
        return {};

    const WhichDataType which(removeNullable(type));
    if (!which.isArray() && !which.isTuple() && !which.isMap())
        return {};

    for (auto carrier : {WideIntegerCarrier::SameSignedness, WideIntegerCarrier::SignedExceptUInt256, WideIntegerCarrier::Signed,
                         WideIntegerCarrier::Unsigned})
    {
        auto wider = widenIntegerElements(type, carrier);
        if (!wider)
            continue;

        Field converted = convertFieldToType(src, *wider, from_type_hint, format_settings);
        if (!converted.isNull())
        {
            type = wider;
            return converted;
        }
    }

    return {};
}

Field tryConvertFieldToType(const Field & from_value, const IDataType & to_type, const IDataType * from_type_hint, const FormatSettings & format_settings, bool strict, bool convert_inexact_floats)
{
    /// TODO: implement proper tryConvertFieldToType without try/catch by adding template flag to convertFieldToTypeImpl to not throw an exception.
    try
    {
        return convertFieldToType(from_value, to_type, from_type_hint, format_settings, strict, convert_inexact_floats);
    }
    catch (...) // Ok: tryConvertFieldToType is a try-pattern
    {
        return {};
    }
}

Field tryConvertFieldToTypeExact(const Field & from_value, const IDataType & to_type, const IDataType * from_type)
{
    Field converted = tryConvertFieldToType(from_value, to_type, from_type, {}, /*strict=*/ true);
    /// The conversion unwraps its target but not its hint, so the round trip is given the bare target.
    const DataTypePtr bare_to_type = removeLowCardinalityAndNullable(to_type.getPtr());
    if (converted.isNull() || !from_type || isStringOrFixedString(*from_type)
        || (isNativeNumber(*from_type) && isNativeNumber(*bare_to_type)))
        return converted;

    Field round_trip = tryConvertFieldToType(converted, *from_type, bare_to_type.get(), {}, /*strict=*/ true);
    if (round_trip.isNull() || !accurateEquals(round_trip, from_value))
        return {};
    return converted;
}

Field convertFieldToType(const Field & from_value, const IDataType & to_type, const IDataType * from_type_hint, const FormatSettings & format_settings, bool strict, bool convert_inexact_floats)
{
    checkStackSize();

    if (from_value.isNull())
        return from_value;

    if (isIdentityConversion(from_type_hint, to_type, strict, convert_inexact_floats))
        return from_value;

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(&to_type))
        return convertFieldToType(from_value, *low_cardinality_type->getDictionaryType(), from_type_hint, format_settings, strict, convert_inexact_floats);
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&to_type))
    {
        const IDataType & nested_type = *nullable_type->getNestedType();

        /// NULL remains NULL after any conversion.
        if (WhichDataType(nested_type).isNothing())
            return {};

        if (isIdentityConversion(from_type_hint, nested_type, strict, convert_inexact_floats))
            return from_value;
        return convertFieldToTypeImpl(from_value, nested_type, from_type_hint, format_settings, strict, convert_inexact_floats);
    }
    return convertFieldToTypeImpl(from_value, to_type, from_type_hint, format_settings, strict, convert_inexact_floats);
}


Field convertFieldToTypeOrThrow(const Field & from_value, const IDataType & to_type, const IDataType * from_type_hint, const FormatSettings & format_settings, bool convert_inexact_floats)
{
    bool is_null = from_value.isNull();
    if (is_null && !canContainNull(to_type))
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Cannot convert NULL to {}", to_type.getName());

    /// Value-materialization callers pass `convert_inexact_floats = true` so a decimal literal that is
    /// not exactly representable (e.g. `0.1` for a `Float32` column) is converted to the nearest
    /// representable value like `CAST` instead of being rejected. Callers that resolve an exact target -
    /// e.g. `ALTER ... PARTITION` in `MergeTreeData::getPartitionIDFromQuery` - keep the default (false)
    /// so a destructive statement never silently rounds an unrepresentable numeric literal. A quoted
    /// string literal (e.g. `DROP PARTITION '0.1'`) is still parsed into the target type by string
    /// deserialization before this exactness check and rounds there - a pre-existing string-parsing
    /// behavior shared with string-to-float comparisons, unchanged by this fix. See the header.
    Field converted = convertFieldToType(from_value, to_type, from_type_hint, format_settings, /*strict=*/false, convert_inexact_floats);

    if (!is_null && converted.isNull())
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "Cannot convert value '{}'{}: it cannot be represented as {}",
            fieldToString(from_value),
            from_type_hint ? " from " + from_type_hint->getName() : "",
            to_type.getName());

    return converted;
}

Field convertUUID2LeavesToUUIDLayout(const Field & value, const IDataType & type)
{
    if (!typeContainsUUID2(type))
        return value;
    return uuid2LeavesToUUIDLayout(value, type);
}

void convertUUID2LeavesToUUIDLayoutInPlace(Field & value, const IDataType & type)
{
    /// Only these kinds of values can have a `UUID` value (see `uuid2LeavesToUUIDLayout`).
    switch (value.getType())
    {
        case Field::Types::UUID:
        case Field::Types::Array:
        case Field::Types::Tuple:
        case Field::Types::Map:
        case Field::Types::Object:
            break;
        default:
            return;
    }

    if (!typeContainsUUID2(type))
        return;
    value = uuid2LeavesToUUIDLayout(value, type);
}

Field getColumnFieldInUUIDLayout(const IColumn & column, size_t row, const IDataType & type, bool convert_leaves_to_type)
{
    /// Object, Dynamic and Variant values nest into each other to a depth that comes from the data.
    checkStackSize();

    if (!typeContainsUUID2(type))
    {
        Field res = column[row];
        if (convert_leaves_to_type && !res.isNull())
            res = convertFieldToType(res, type);
        return res;
    }

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        const auto & column_low_cardinality = assert_cast<const ColumnLowCardinality &>(column);
        if (column_low_cardinality.isNullAt(row))
            return Null();
        return getColumnFieldInUUIDLayout(
            *column_low_cardinality.getDictionary().getNestedColumn(),
            column_low_cardinality.getIndexAt(row),
            *removeNullable(low_cardinality_type->getDictionaryType()), convert_leaves_to_type);
    }

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        const auto & column_nullable = assert_cast<const ColumnNullable &>(column);
        if (column_nullable.isNullAt(row))
            return Null();
        return getColumnFieldInUUIDLayout(column_nullable.getNestedColumn(), row, *nullable_type->getNestedType(), convert_leaves_to_type);
    }

    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(&type))
    {
        const auto & column_variant = assert_cast<const ColumnVariant &>(column);
        const auto discriminator = column_variant.globalDiscriminatorAt(row);
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            return Null();
        const auto & alternative_type = *variant_type->getVariant(discriminator);
        if (convert_leaves_to_type && !typeContainsUUID2(alternative_type))
        {
            /// The active alternative has no `UUID2` value, so convert the `Field` through the whole `Variant`, as
            /// `ColumnDynamic::get` does for a type without `UUID2`: it keeps a `Field` that the `Variant` accepts as is
            /// (e.g. a `Bool` stays `UInt64`), so the value is equal to the same value taken directly.
            Field res = column[row];
            return convertFieldToType(res, type);
        }
        /// The active alternative has a `UUID2` value. `convertFieldToType` keeps a `Field` that the `Variant` accepts
        /// as is, so only normalize the `UUID2` leaves and keep the other leaves as they are in the column (e.g. a `Bool`
        /// element of a `Tuple(Bool, UUID2)` alternative stays `UInt64`).
        return getColumnFieldInUUIDLayout(
            column_variant.getVariantByGlobalDiscriminator(discriminator),
            column_variant.offsetAt(row),
            alternative_type, /* convert_leaves_to_type = */ false);
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
    {
        const auto & column_tuple = assert_cast<const ColumnTuple &>(column);
        const auto & element_types = tuple_type->getElements();
        Tuple result;
        result.reserve(element_types.size());
        for (size_t i = 0; i < element_types.size(); ++i)
            result.push_back(getColumnFieldInUUIDLayout(column_tuple.getColumn(i), row, *element_types[i], convert_leaves_to_type));
        return result;
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
    {
        const auto & column_array = assert_cast<const ColumnArray &>(column);
        const size_t begin = column_array.getOffset(row);
        const size_t end = begin + column_array.getSize(row);
        Array result;
        result.reserve(end - begin);
        for (size_t i = begin; i < end; ++i)
            result.push_back(getColumnFieldInUUIDLayout(column_array.getData(), i, *array_type->getNestedType(), convert_leaves_to_type));
        return result;
    }

    if (const auto * map_type = typeid_cast<const DataTypeMap *>(&type))
    {
        const auto & column_map = assert_cast<const ColumnMap &>(column);
        const auto entries = getColumnFieldInUUIDLayout(column_map.getNestedColumn(), row, *map_type->getNestedType(), convert_leaves_to_type);
        Map result;
        for (const auto & entry : entries.safeGet<Array>())
            result.push_back(entry);
        return result;
    }

    if (const auto * object_type = typeid_cast<const DataTypeObject *>(&type))
    {
        /// Only the typed paths can have a `UUID2` value in its own layout: the `Field`s of the dynamic paths and of
        /// the shared data are the `Field`s of `Dynamic` values, which are already in the `UUID` layout.
        const auto & column_object = assert_cast<const ColumnObject &>(column);
        Field result = column[row];
        auto & object = result.safeGet<Object>();
        /// `convertFieldToType` keeps an `Object` value as is, so the typed paths are never converted to their types
        /// (e.g. a `Bool` path stays `UInt64`), the same as in the `Field` of the column: otherwise a value taken through
        /// `Dynamic` would not be equal to the same value taken directly.
        for (const auto & [path, path_type] : object_type->getTypedPaths())
            object[path] = getColumnFieldInUUIDLayout(
                *column_object.getTypedPaths().at(path), row, *path_type, /* convert_leaves_to_type = */ false);
        return result;
    }

    Field res = column[row];
    if (convert_leaves_to_type && !res.isNull())
        res = convertFieldToType(res, type);
    convertUUID2LeavesToUUIDLayoutInPlace(res, type);
    return res;
}


DataTypePtr getTypeOfDynamicValueField(const DataTypePtr & type)
{
    if (!type || !typeContainsUUID2(*type))
        return type;
    return rewriteTypeTree(
        type,
        [](const DataTypePtr & t) -> DataTypePtr { return WhichDataType(*t).isUUID2() ? make_intrusive<DataTypeUUID>() : t; },
        CustomizationPolicy::Keep);
}

bool typesHaveDifferentUUIDLayouts(const IDataType & lhs, const IDataType & rhs)
{
    const auto is_uuid = [](const IDataType & t) { return WhichDataType(t).isUUID(); };
    const auto is_uuid2 = [](const IDataType & t) { return WhichDataType(t).isUUID2(); };
    return (anyInTypeTree(lhs, is_uuid) && anyInTypeTree(rhs, is_uuid2)) || (anyInTypeTree(lhs, is_uuid2) && anyInTypeTree(rhs, is_uuid));
}

Field convertUntypedFieldToType(const Field & value, const IDataType & to_type)
{
    if (!fieldContainsUUID(value))
        return convertFieldToType(value, to_type);

    /// The type inferred from the `Field` has `UUID` for its `UUID` values, which is the layout they have.
    const auto inferred_type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Null>(), value);
    return convertFieldToType(value, to_type, inferred_type.get());
}

}
