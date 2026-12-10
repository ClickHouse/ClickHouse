#include <Processors/Transforms/FillingTransform.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ProcessList.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/IDataType.h>
#include <Core/Defines.h>
#include <Core/Types.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionDateOrDateTimeAddInterval.h>
#include <Functions/IFunction.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/FieldVisitorScale.h>
#include <Common/FieldVisitorSum.h>
#include <Common/FieldVisitorToString.h>
#include <Common/logger_useful.h>
#include <IO/Operators.h>
#include <base/arithmeticOverflow.h>
#include <algorithm>
#include <limits>
#include <optional>
#include <tuple>


namespace DB
{

constexpr static bool debug_logging_enabled = false;

template <typename T>
inline static void logDebug(const char * key, const T & value, const char * separator = " : ")
{
    if constexpr (debug_logging_enabled)
    {
        WriteBufferFromOwnString ss;
        if constexpr (std::is_pointer_v<T>)
            ss << *value;
        else
            ss << value;

        LOG_DEBUG(getLogger("FillingTransform"), "{}{}{}", key, separator, ss.str());
    }
}

namespace ErrorCodes
{
    extern const int INVALID_WITH_FILL_EXPRESSION;
    extern const int LOGICAL_ERROR;
}

Block FillingTransform::transformHeader(Block header, const SortDescription & sort_description/*, const InterpolateDescription & interpolate_description*/)
{
    NameSet sort_keys;
    for (const auto & key : sort_description)
        sort_keys.insert(key.column_name);

    /// Columns which are not from sorting key may not be constant anymore.
    for (auto & column : header)
        if (column.column && isColumnConst(*column.column) && !sort_keys.contains(column.name))
            column.column = column.column->convertToFullColumnIfConst();

    return header;
}

/** Returns `value + step * jumps_count * unit_length`, computed exactly in Int128, so that an intermediate product
  * that does not fit Int64 is not mistaken for a result that does not fit it: an opposite-signed `value` can bring the
  * sum back into range. Past 2^65 units the number of units is clamped, which keeps the result out of the range of
  * Int64 in the direction of the step whatever `value` is, and keeps the product with `unit_length` within Int128.
  * `unit_length` is positive and below 2^42 (an hour in nanoseconds is 3.6 * 10^12).
  */
static Int128 addStepExact(Int64 value, Int64 step, Int64 jumps_count, Int64 unit_length)
{
    static constexpr Int128 max_units = static_cast<Int128>(1) << 65;
    const Int128 units = std::clamp(static_cast<Int128>(step) * jumps_count, -max_units, max_units);
    return value + units * unit_length;
}

/// `addStepExact` saturated to the range of Int64. A saturated result lies past the range of the column in the
/// direction of the step, which holds for every column type using it (`Date`, `Date32`, `DateTime`): none of them
/// can hold the boundaries of Int64.
static Int64 addStepSaturating(Int64 value, Int64 step, Int64 jumps_count, Int64 unit_length)
{
    const Int128 res = addStepExact(value, step, jumps_count, unit_length);
    if (res > std::numeric_limits<Int64>::max())
        return std::numeric_limits<Int64>::max();
    if (res < std::numeric_limits<Int64>::min())
        return std::numeric_limits<Int64>::min();
    return static_cast<Int64>(res);
}

/** Wraps the ticks a step over DateTime64 lands on into a field. A result past the Int64 storage of the column is
  * kept exactly in a wider `Decimal128` of the same scale instead of being saturated to the boundary of Int64: at
  * scale 9 that boundary (`2262-04-11 23:47:16.854775807`) is itself a valid value of the column, so a saturated
  * exclusive bound (e.g. of `STALENESS`) would exclude it, and a saturated step would land on it. Such a field only
  * takes part in comparisons: `FillingRow` stops the filling at it or rejects it as a value the column cannot hold.
  */
static Field dateTime64StepResult(Int128 ticks, UInt32 scale)
{
    if (ticks >= std::numeric_limits<Int64>::min() && ticks <= std::numeric_limits<Int64>::max())
        return DecimalField<DateTime64>(DateTime64(static_cast<Int64>(ticks)), scale);
    return DecimalField<Decimal128>(Decimal128(ticks), scale);
}

/** The calendar arithmetic of `Date` and `DateTime` returns the column's own storage type (`UInt16` / `UInt32`), so a
  * step whose result does not fit it wraps around: `toDateTime('2100-01-01', 'UTC') + INTERVAL 10 YEAR` lands in
  * 1973, and a step longer than the span of the type (`INTERVAL 150 YEAR` over `DateTime`) even wraps forward, to a
  * value that is still ahead of the current one. Redo such a step in the wider calendar of `Date32` (day numbers)
  * or `DateTime64(0)` (whole seconds), which agrees with the narrow one wherever the result fits, and return the
  * result when it does not fit the storage type, so that the sequence stays monotonic: a border within the range of
  * the type stops the filling there, and `FillingRow` rejects a value the column cannot hold instead of writing a
  * wrapped-around one. Kinds whose result is not of the storage type (e.g. an hour step over `Date`) are left as is.
  */
template <typename Impl, typename T>
static std::optional<Int64> calendarStepOutOfStorageType(T value, Int64 delta, const DateLUTImpl & date_lut, const DateLUTImpl & utc_time_zone)
{
    using NativeResult = decltype(Impl::execute(value, delta, date_lut, utc_time_zone, UInt16{}));

    Int64 result = 0;
    if constexpr (std::is_same_v<T, UInt16> && std::is_same_v<NativeResult, UInt16>)
        result = Impl::execute(static_cast<Int32>(value), delta, date_lut, utc_time_zone, 0);
    else if constexpr (std::is_same_v<T, UInt32> && std::is_same_v<NativeResult, UInt32>)
        result = Impl::execute(DateTime64(static_cast<Int64>(value)), delta, date_lut, utc_time_zone, 0).value;
    else
        return {};

    if (result < 0 || result > static_cast<Int64>(std::numeric_limits<T>::max()))
        return result;
    return {};
}

/** A step of a fixed-length kind over DateTime64 is a fixed number of ticks of the column. Returns the step as a
  * number of units and the number of ticks per unit, or nothing for the kinds that are not of fixed length.
  *
  * A unit finer than the scale of the column (e.g. `MILLISECOND` over `DateTime64(2)`) is not a whole number of
  * ticks. The generic functions adding such a unit return the result in the finer scale of the unit
  * (`toDateTime64(..., 2) + INTERVAL 1 MILLISECOND` is a `DateTime64(3)`), which the filling would store back with
  * the scale of the column, so such a step is converted to whole ticks of the column instead, and a step that is
  * not a whole number of ticks is rejected: the column cannot hold the values it would generate.
  *
  * The step of `STALENESS` (`exclusive_bound`) is never materialized: it only marks an exclusive bound after a data
  * value, and the values before it are whole ticks of the column. Such a step is rounded away from zero to whole
  * ticks instead, which keeps exactly the same values before the bound (`STALENESS INTERVAL 1 MILLISECOND` over
  * `DateTime64(0)` keeps only the data value itself, like a one-second staleness).
  */
static std::optional<std::pair<Int64, Int64>> fixedLengthStep(IntervalKind::Kind kind, Int64 step, UInt32 scale, bool exclusive_bound)
{
    auto ticks = [kind, step, scale, exclusive_bound](Int64 seconds_per_unit, UInt32 unit_scale) -> std::pair<Int64, Int64>
    {
        if (unit_scale <= scale)
            return {step, seconds_per_unit * DecimalUtils::scaleMultiplier<Int64>(scale - unit_scale)};

        const Int64 units_per_tick = DecimalUtils::scaleMultiplier<Int64>(unit_scale - scale);
        if (exclusive_bound)
        {
            const auto whole = std::div(step, units_per_tick);
            return {whole.quot + (whole.rem > 0) - (whole.rem < 0), 1};
        }
        if (step % units_per_tick != 0)
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                "WITH FILL STEP INTERVAL {} {} is not a whole number of ticks of the ORDER BY column type DateTime64({})",
                step, IntervalKind(kind).toKeyword(), scale);
        return {step / units_per_tick, 1};
    };

    switch (kind)
    {
        case IntervalKind::Kind::Nanosecond: return ticks(1, 9);
        case IntervalKind::Kind::Microsecond: return ticks(1, 6);
        case IntervalKind::Kind::Millisecond: return ticks(1, 3);
        case IntervalKind::Kind::Second: return ticks(1, 0);
        case IntervalKind::Kind::Minute: return ticks(60, 0);
        case IntervalKind::Kind::Hour: return ticks(3600, 0);
        default: return {};
    }
}

/** Computes the number of units a calendar step of `jumps_count` steps adds, and returns true when it (or, for a
  * week or quarter step, the number of days or months in it, which `DateLUTImpl::addWeeks` and
  * `DateLUTImpl::addQuarters` compute with wraparound) does not fit Int64: the functions adding interval kinds would
  * wrap it around, possibly to a step that is still ahead of the current value but shorter than the real one.
  */
static bool stepDeltaOverflows(IntervalKind::Kind kind, Int64 step, Int64 jumps_count, Int64 & delta)
{
    if (common::mulOverflow(step, jumps_count, delta))
        return true;
    Int64 finer_units = 0;
    if (kind == IntervalKind::Kind::Week)
        return common::mulOverflow(delta, Int64{7}, finer_units);
    if (kind == IntervalKind::Kind::Quarter)
        return common::mulOverflow(delta, Int64{3}, finer_units);
    return false;
}

template <typename T>
static FillColumnDescription::StepFunction getStepFunction(
    IntervalKind::Kind kind, Int64 step, const DateLUTImpl & date_lut, UInt16 scale = DataTypeDateTime64::default_scale)
{
    const DateLUTImpl & utc_time_zone = DateLUT::instance("UTC");

    /// A day or week step over Date and Date32 is a plain addition of days, which the generic functions do in the
    /// storage type with wraparound (`INTERVAL 4294967297 DAY` over Date32 adds one day). Add the days exactly
    /// with saturation instead: a result out of the range of the storage type is returned as is, so that
    /// `FillingRow` stops the filling at its border or rejects a value the column cannot hold.
    if constexpr (std::is_same_v<T, UInt16> || std::is_same_v<T, Int32>)
    {
        if (kind == IntervalKind::Kind::Day || kind == IntervalKind::Kind::Week)
        {
            return [step, days_per_unit = Int64{kind == IntervalKind::Kind::Week ? 7 : 1}](Field & field, Int64 jumps_count)
            {
                const Int64 res = addStepSaturating(static_cast<T>(field.safeGet<T>()), step, jumps_count, days_per_unit);
                if (res < std::numeric_limits<T>::min() || res > std::numeric_limits<T>::max())
                    field = res;
                else
                    field = static_cast<T>(res);
            };
        }
    }

    switch (kind) // NOLINT(bugprone-switch-missing-default-case)
    {
#define DECLARE_CASE(NAME) \
        case IntervalKind::Kind::NAME: \
            return [step, scale, &date_lut, &utc_time_zone](Field & field, Int64 jumps_count) { \
                const auto value = static_cast<T>(field.safeGet<T>()); \
                Int64 delta = 0; \
                if (stepDeltaOverflows(IntervalKind::Kind::NAME, step, jumps_count, delta)) \
                { \
                    field = addStepSaturating(value, step, jumps_count, 1); \
                    return; \
                } \
                if (const auto out_of_storage_type = calendarStepOutOfStorageType<Add##NAME##sImpl>(value, delta, date_lut, utc_time_zone)) \
                    field = *out_of_storage_type; \
                else \
                    field = Add##NAME##sImpl::execute(value, delta, date_lut, utc_time_zone, scale); };

        FOR_EACH_INTERVAL_KIND(DECLARE_CASE)
#undef DECLARE_CASE
    }
}

static FillColumnDescription::StepFunction getStepFunction(
    const Field & step, const std::optional<IntervalKind> & step_kind, const DataTypePtr & type, bool exclusive_bound)
{
    WhichDataType which(type);

    if (step_kind)
    {
        if (which.isDate() || which.isDate32())
        {
            Int64 step_value = step.safeGet<Int64>();
            Int64 avg_seconds = 0;
            if (common::mulOverflow(step_value, static_cast<Int64>(step_kind->toAvgSeconds()), avg_seconds))
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                                "Overflow in WITH FILL step value");
            if (avg_seconds > -86400 && avg_seconds < 86400)
                throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                                "Value of step is too low ({} seconds). Must be >= 1 day", avg_seconds);
        }

        if (which.isDate())
            return getStepFunction<UInt16>(step_kind.value(), step.safeGet<Int64>(), DateLUT::instance());
        else if (which.isDate32())
            return getStepFunction<Int32>(step_kind.value(), step.safeGet<Int64>(), DateLUT::instance());
        else if (const auto * date_time = checkAndGetDataType<DataTypeDateTime>(type.get()))
        {
            /// The functions adding seconds, minutes and hours multiply the step by the length of the unit with
            /// wraparound even in the wider `DateTime64(0)` calendar, so a long enough step (e.g. `INTERVAL
            /// 5124095576030432 HOUR`, whose length in seconds wraps to 3584) lands on a value that is still in
            /// the range of the column and ahead of the current one. Add the seconds of these kinds with saturation
            /// instead, as for DateTime64: a result out of the range of the column is returned as is, so that
            /// `FillingRow` stops the filling at its border or rejects a value the column cannot hold.
            const Int64 step_value = step.safeGet<Int64>();
            Int64 seconds_per_unit = 0;
            switch (step_kind->getKind())
            {
                case IntervalKind::Kind::Second: seconds_per_unit = 1; break;
                case IntervalKind::Kind::Minute: seconds_per_unit = 60; break;
                case IntervalKind::Kind::Hour: seconds_per_unit = 3600; break;
                default: break;
            }

            if (seconds_per_unit)
            {
                return [step_value, seconds_per_unit](Field & field, Int64 jumps_count)
                {
                    const Int64 res = addStepSaturating(static_cast<UInt32>(field.safeGet<UInt32>()), step_value, jumps_count, seconds_per_unit);

                    if (res < 0 || res > static_cast<Int64>(std::numeric_limits<UInt32>::max()))
                        field = res;
                    else
                        field = static_cast<UInt32>(res);
                };
            }

            return getStepFunction<UInt32>(step_kind.value(), step_value, date_time->getTimeZone());
        }
        else if (const auto * date_time64 = checkAndGetDataType<DataTypeDateTime64>(type.get()))
        {
            const auto & step_dec = step.safeGet<DecimalField<Decimal64>>();
            Int64 converted_step = DecimalUtils::convertTo<Int64>(step_dec.getValue(), step_dec.getScale());
            const DateLUTImpl & utc_time_zone = DateLUT::instance("UTC");

            /// `FillingRow::doLongJump` multiplies the step by exponentially growing jump counts. The functions adding
            /// seconds and finer kinds to DateTime64 throw `DECIMAL_OVERFLOW` when the ticks do not fit Int64, and the
            /// ones adding minutes and hours wrap around, which may land ahead of the current value. Add the ticks
            /// of a fixed-length step exactly instead (see `dateTime64StepResult`): a value past the range of the
            /// column shortens the jump, and a single such step is rejected as a value the column cannot hold or
            /// stops the filling at its border.
            if (const auto fixed_length_step = fixedLengthStep(step_kind->getKind(), converted_step, date_time64->getScale(), exclusive_bound))
            {
                return [step_units = fixed_length_step->first, step_ticks = fixed_length_step->second](Field & field, Int64 jumps_count)
                {
                    auto field_decimal = field.safeGet<DecimalField<DateTime64>>();
                    field = dateTime64StepResult(
                        addStepExact(field_decimal.getValue().value, step_units, jumps_count, step_ticks), field_decimal.getScale());
                };
            }

            /// The remaining kinds are calendar ones (days and longer). The functions adding them to DateTime64 compute
            /// the result in whole seconds and multiply it back by the scale with wraparound, so a result that is in
            /// the calendar but out of the range of the column (year 2350 at scale 9) wraps to an unrelated value,
            /// possibly still ahead of the current one. Compute the whole seconds in the `DateTime64(0)` calendar
            /// and convert them to ticks exactly instead, as for the fixed-length kinds above. A number of units that
            /// does not fit Int64 lies far past the calendar, so it is replaced by a value far past the range of the
            /// column in the direction of the step.
            static constexpr Int128 calendar_step_overflow = static_cast<Int128>(1) << 100;
            switch (step_kind.value()) // NOLINT(bugprone-switch-missing-default-case)
            {
#define DECLARE_CASE(NAME) \
                case IntervalKind::Kind::NAME: \
                    return [converted_step, &time_zone = date_time64->getTimeZone(), &utc_time_zone](Field & field, Int64 jumps_count) \
                    { \
                        auto field_decimal = field.safeGet<DecimalField<DateTime64>>(); \
                        const Int64 value = field_decimal.getValue().value; \
                        Int128 res = 0; \
                        Int64 delta = 0; \
                        if (stepDeltaOverflows(IntervalKind::Kind::NAME, converted_step, jumps_count, delta)) \
                            res = (static_cast<Int128>(converted_step) * jumps_count > 0) ? calendar_step_overflow : -calendar_step_overflow; \
                        else \
                        { \
                            const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(field_decimal.getScale()); \
                            const auto whole = std::div(value, multiplier); \
                            const Int64 whole_res = Add##NAME##sImpl::execute(DateTime64(whole.quot), delta, time_zone, utc_time_zone, 0).value; \
                            res = static_cast<Int128>(whole_res) * multiplier + whole.rem; \
                        } \
                        field = dateTime64StepResult(res, field_decimal.getScale()); \
                    }; \
                    break;

                FOR_EACH_INTERVAL_KIND(DECLARE_CASE)
#undef DECLARE_CASE
            }
        }
        else
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                            "STEP of Interval type can be used only with Date/DateTime types, but got {}", type->getName());
    }
    else if (which.isUInt64() && step.getType() == Field::Types::Int64)
    {
        /// The bounds of a UInt64 column are converted to the Int64 carrier, which cannot hold the upper half of the
        /// range of the column, while a cursor anchored at a data value is a UInt64. A step from an Int64 cursor to
        /// a value past `INT64_MAX` that the column can hold continues as a UInt64, so that the filling from an
        /// explicit FROM goes on like it does from a data value. Any other step wraps around in the carrier like
        /// for the other integer types, which `FillingRow` takes for passing the border of the filling.
        /// Both the shift of a negative step and the step from a UInt64 cursor wrap around on purpose.
        return [step_value = step.safeGet<Int64>()](Field & field, Int64 jumps_count) NO_SANITIZE_UNSIGNED_OVERFLOW
        {
            const UInt64 shift = static_cast<UInt64>(step_value) * static_cast<UInt64>(jumps_count);

            if (field.getType() == Field::Types::UInt64)
            {
                field = field.safeGet<UInt64>() + shift;
                return;
            }

            const Int64 value = field.safeGet<Int64>();
            const Int128 res = static_cast<Int128>(value) + static_cast<Int128>(step_value) * jumps_count;
            if (res > static_cast<Int128>(std::numeric_limits<Int64>::max()) && res <= static_cast<Int128>(std::numeric_limits<UInt64>::max()))
                field = static_cast<UInt64>(res);
            else
                field = static_cast<Int64>(static_cast<UInt64>(value) + shift);
        };
    }
    else
    {
        return [step](Field & field, Int64 jumps_count)
        {
            auto shifted_step = step;
            if (jumps_count != 1)
                applyVisitor(FieldVisitorScale(jumps_count), shifted_step);

            applyVisitor(FieldVisitorSum(shifted_step), field);
        };
    }
}

static bool tryConvertFields(FillColumnDescription & descr, const DataTypePtr & type)
{
    descr.fill_column_type = type;
    std::tie(descr.fill_representable_min, descr.fill_representable_max) = fillRepresentableRangeOfColumnType(*type);

    auto max_type = Field::Types::Null;
    WhichDataType which(type);
    DataTypePtr to_type;

    /// For Date/DateTime types TO/FROM type should match column type
    if (descr.fill_from_type)
    {
        WhichDataType which_from(descr.fill_from_type);
        if ((which_from.isDateOrDate32() || which_from.isDateTime() || which_from.isDateTime64()) &&
            !descr.fill_from_type->equals(*removeNullable(type)))
                return false;
    }

    if (descr.fill_to_type)
    {
        WhichDataType which_to(descr.fill_to_type);
        if ((which_to.isDateOrDate32() || which_to.isDateTime() || which_to.isDateTime64()) &&
            !descr.fill_to_type->equals(*type))
                return false;
    }

    if (which.isInt128() || which.isUInt128())
    {
        max_type = Field::Types::Int128;
        to_type = type;
    }
    else if (which.isInt256() || which.isUInt256())
    {
        max_type = Field::Types::Int256;
        to_type = type;
    }
    else if (which.isInt512() || which.isUInt512())
    {
        max_type = Field::Types::Int512;
        to_type = type;
    }
    else if (isInteger(type) || which.isDate() || which.isDate32() || which.isDateTime())
    {
        max_type = Field::Types::Int64;
        to_type = std::make_shared<DataTypeInt64>();
    }
    else if (which.isDateTime64())
    {
        max_type = Field::Types::Decimal64;
        const auto & date_type = static_cast<const DataTypeDateTime64 &>(*type);
        size_t precision = date_type.getPrecision();
        size_t scale = date_type.getScale();
        to_type = std::make_shared<DataTypeDecimal<Decimal64>>(precision, scale);
    }
    else if (which.isFloat())
    {
        max_type = Field::Types::Float64;
        to_type = std::make_shared<DataTypeFloat64>();
    }
    else
        return false;

    auto is_incompatible = [&](const Field & field)
    {
        auto field_type = field.getType();
        /// The 512-bit types are at the end of `Field::Types`, after the types which are not numbers.
        if (max_type == Field::Types::Int512)
            return field_type > Field::Types::Int256 && field_type < Field::Types::Decimal512;
        return field_type > max_type;
    };

    if (is_incompatible(descr.fill_from)
        || is_incompatible(descr.fill_to)
        || is_incompatible(descr.fill_step)
        || is_incompatible(descr.fill_staleness))
        return false;

    if (!descr.fill_from.isNull())
        descr.fill_from = convertFieldToTypeOrThrow(descr.fill_from, *to_type, nullptr, {}, /*convert_inexact_floats=*/true);
    if (!descr.fill_to.isNull())
        descr.fill_to = convertFieldToTypeOrThrow(descr.fill_to, *to_type, nullptr, {}, /*convert_inexact_floats=*/true);
    if (!descr.fill_step.isNull())
        descr.fill_step = convertFieldToTypeOrThrow(descr.fill_step, *to_type, nullptr, {}, /*convert_inexact_floats=*/true);
    if (!descr.fill_staleness.isNull())
        descr.fill_staleness = convertFieldToTypeOrThrow(descr.fill_staleness, *to_type, nullptr, {}, /*convert_inexact_floats=*/true);

    descr.step_func = getStepFunction(descr.fill_step, descr.step_kind, type, /*exclusive_bound=*/false);
    descr.staleness_step_func = getStepFunction(descr.fill_staleness, descr.staleness_kind, type, /*exclusive_bound=*/true);

    return true;
}

/** A value that must be representable in the column type for filling under the given TO bound to behave - either
  * a value the filling generates, or a bound it must be able to reach - or nullopt when no such value can be
  * derived up front and the bound has to be accepted.
  *
  * Only a fill with FROM is judged here: it generates the same sequence regardless of the data (even for an empty
  * input), so a wraparound is certain and rejecting it up front is exact. It also matters in practice: the per-value
  * check in `FillingRow::next` would reject the query too, but only after generating every value up to the boundary
  * of the column type - `WITH FILL FROM 0 TO 4294967297` over a DateTime column would first generate 2^32 rows.
  *
  * Filling starts at FROM and advances by STEP while it stays strictly before TO, so with a plain numeric step the
  * last generated value is known up front and can be far below TO: `WITH FILL FROM 0 TO 257 STEP 3` stops at 255.
  *
  * Without FROM the sequence is anchored at a data value, so which values are generated is known only at execution
  * time: `WITH FILL TO 257 STEP 3` over a UInt8 column stops at 254 when the data ends at 11 but reaches 256 when
  * it ends at 13, and an empty input generates nothing at all. Such a fill is left to the per-value check in
  * `FillingRow::next`, which rejects it exactly when it generates a value the column cannot hold.
  *
  * Over Date and DateTime an INTERVAL step does not wrap around the storage type but continues in the wider
  * calendar of Date32 / DateTime64 (see `calendarStepOutOfStorageType`), so the first step past the boundary of the
  * storage type may land at or beyond an out-of-range TO, which ends the filling without generating anything the
  * column cannot hold: `WITH FILL FROM toDate('2149-06-01') TO 65540 STEP INTERVAL 1 MONTH` generates only
  * 2149-06-01, since the next value 2149-07-01 (day 65560) is not before TO. So the filling is walked from FROM up
  * to the boundary of the storage type (see `walkIntervalFillToStorageTypeBoundary`), and the value required to fit
  * is the first one past the boundary when it is still before TO, or the last value within the boundary otherwise:
  * `WITH FILL FROM toDate(0) TO 80000 STEP INTERVAL 100 YEAR` generates 1970-01-01, 2070-01-01 and then 2170-01-01
  * (day 73049), which a Date column cannot hold. (A TO on the other side - out of range against the fill direction - cannot reach
  * this check: the FROM would lie even further out of range and is rejected first.)
  *
  * For Date32 and DateTime64 the calendar arithmetic clamps at the boundaries of the representable calendar instead
  * - the window [0000-01-01, 9999-12-31] of DateLUTImpl, which lies strictly inside the range of their storage type:
  * adding an interval whose result would leave the calendar returns the value unchanged (see e.g.
  * DateLUTImpl::addYearsOutOfRange). A step that no longer advances the value ends the filling (see
  * `FillingRow::next`), so a TO beyond the calendar boundary simply lets the filling run up to the last value it can
  * reach, and nothing is required to fit there.
  */
/** Walks a fill with an INTERVAL step over Date or DateTime from FROM towards the boundary of the storage type in
  * the fill direction, and returns the last value the filling generates within the boundary. The fill is anchored
  * at FROM, so the walk does not depend on the data. A step of a fixed length (a day or week over Date, a second,
  * minute or hour over DateTime) advances by many steps at once, as `FillingRow::doLongJump` does, which is exact
  * for such a step; any other step is a calendar step of at least a day, so the boundary is at most tens of
  * thousands of steps away and the walk takes them one at a time. Returns nothing for the kinds finer than a
  * second over DateTime, whose results are not of the storage type.
  */
static std::optional<Field> walkIntervalFillToStorageTypeBoundary(const FillColumnDescription & descr, int direction)
{
    const WhichDataType which(descr.fill_column_type);
    const auto kind = descr.step_kind->getKind();
    if (which.isDateTime() && kind < IntervalKind::Kind::Second)
        return {};

    const bool fixed_length = which.isDate()
        ? kind == IntervalKind::Kind::Day || kind == IntervalKind::Kind::Week
        : kind <= IntervalKind::Kind::Hour;

    const Field & boundary = direction > 0 ? descr.fill_representable_max : descr.fill_representable_min;

    /// Whether `next` is a step of the filling from `value` that stays within the boundary. A step that does not
    /// advance the value ends the filling.
    const auto advances_within_boundary = [&](const Field & value, const Field & next)
    {
        return less(value, next, direction) && !less(boundary, next, direction);
    };

    Field value = descr.fill_from;
    if (fixed_length)
    {
        Int64 jumps_count = 1;
        for (size_t i = 0; i < 500 && jumps_count > 0; ++i)
        {
            Field next = value;
            descr.step_func(next, jumps_count);
            if (advances_within_boundary(value, next))
            {
                value = std::move(next);
                jumps_count = jumps_count <= INT64_MAX / 2 ? jumps_count * 2 : jumps_count;
            }
            else
                jumps_count /= 2;
        }
    }
    else
    {
        while (true)
        {
            Field next = value;
            descr.step_func(next, 1);
            if (!advances_within_boundary(value, next))
                break;
            value = std::move(next);
        }
    }
    return value;
}

static std::optional<Field> fillValueRequiredToFitColumnType(const FillColumnDescription & descr, int direction)
{
    /// Every column type reaching this point is filled either through Int64 or, for DateTime64, through a Decimal64
    /// of the column's scale, whose raw value is the Int64 tick count that the filling arithmetic advances. The
    /// wider Int128/Int256 columns are filled through their own type, so their bounds have already been accepted
    /// by the representability check. All the bounds share one carrier: `tryConvertFields` converts them to the
    /// same type up front.
    const auto raw_value = [](const Field & field) -> std::optional<Int64>
    {
        if (field.getType() == Field::Types::Int64)
            return field.safeGet<Int64>();
        if (field.getType() == Field::Types::Decimal64)
            return field.safeGet<DecimalField<Decimal64>>().getValue().value;
        return {};
    };

    /// The result is wrapped back into the carrier of the bounds, so that the representability check sees a field
    /// of the same kind as the bounds themselves (for DateTime64 a Decimal64 of the same scale, checked against
    /// the calendar window in raw ticks).
    const auto as_bound_field = [&](Int64 value) -> Field
    {
        if (descr.fill_to.getType() == Field::Types::Decimal64)
            return DecimalField<Decimal64>(Decimal64(value), descr.fill_to.safeGet<DecimalField<Decimal64>>().getScale());
        return value;
    };

    const auto to_raw = raw_value(descr.fill_to);
    const auto from_raw = raw_value(descr.fill_from);
    if (!to_raw || !from_raw)
        return {};

    const Int64 to = *to_raw;
    const Int64 from = *from_raw;

    if (descr.step_kind)
    {
        const WhichDataType which(descr.fill_column_type);
        if (which.isDate32() || which.isDateTime64())
            return {};

        auto last_value = walkIntervalFillToStorageTypeBoundary(descr, direction);
        if (!last_value)
            return descr.fill_to;

        Field next_value = *last_value;
        descr.step_func(next_value, 1);
        if (less(*last_value, next_value, direction) && less(next_value, descr.fill_to, direction))
            return next_value;
        return last_value;
    }

    const auto step_raw = raw_value(descr.fill_step);
    if (!step_raw)
        return {};

    const Int64 step = *step_raw;

    /// A numeric step can be truncated to zero when converted to the ticks of the column (`STEP 0.001` over
    /// `DateTime64(2)`). Such a step does not advance, so filling generates nothing after FROM.
    if (step == 0)
        return as_bound_field(from);

    /// The step is directed towards TO, and TO is not on the wrong side of FROM: both are already checked when
    /// the fill description is built.
    const Int128 span = direction > 0 ? static_cast<Int128>(to) - from : static_cast<Int128>(from) - to;
    if (span <= 0)
        return as_bound_field(from); /// TO admits no filled value at all

    const Int128 jumps = (span - 1) / (step > 0 ? static_cast<Int128>(step) : -static_cast<Int128>(step));
    /// The result lies between FROM and TO, so it fits into Int64.
    return as_bound_field(static_cast<Int64>(from + jumps * step));
}

/** The WITH FILL bound values are kept in a type wide enough for the arithmetic - Int64 for every integer column
  * type - while the generated values are written into a column of the column's own type, which truncates whatever
  * does not fit its range. A truncated value wraps around, so the generated sequence stops being monotonic, while
  * the query plan keeps assuming that the stream is still sorted by the fill columns after WITH FILL. Downstream
  * steps relying on that property then return wrong results: DISTINCT in order, for example, reads the stream as a
  * sequence of sorted runs, so it deduplicates within wrong ranges (and hits the
  * `Equal values are not contiguous within the range assumed to be sorted` assertion in a debug build).
  * For the calendar-backed Date32 and DateTime64 the values between the calendar boundary and the boundary of
  * the storage type do not wrap, but they are equally invalid: no conversion produces them (they all clamp at
  * the calendar boundary), yet a FROM bound in that gap is materialized into the column as is and serialized
  * as the clamped boundary date, indistinguishable from the genuine boundary value next to it.
  * Reject such bounds instead of filling with wrapped-around or out-of-calendar values.
  */
static void checkFillBoundsFitColumnType(const FillColumnDescription & descr, const DataTypePtr & type, int direction)
{
    /// `fillValueFitsColumnType` tests the range of the storage type and, for Date32 and DateTime64, the calendar
    /// window; types that saturate instead of wrapping around (Float, Decimal) are not checked by it at all.
    auto is_representable = [&](const Field & value) { return fillValueFitsColumnType(value, *type); };

    if (!descr.fill_from.isNull() && !is_representable(descr.fill_from))
        throw Exception(
            ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
            "WITH FILL FROM value {} is out of range of the ORDER BY column type {}",
            applyVisitor(FieldVisitorToString(), descr.fill_from),
            type->getName());

    /// TO is an exclusive bound, so it is enough that the last value filling can generate under it is
    /// representable: `WITH FILL FROM 0 TO 256` over a UInt8 column generates 0..255, and so does
    /// `WITH FILL FROM 0 TO 257 STEP 3`, which stops at 255 - all of which fit. When the generated values depend
    /// on the data (no FROM), the bound is accepted and the generated values are checked in `FillingRow::next`.
    /// An INTERVAL step over Date or DateTime with FROM is walked up to the boundary of the column type, and the
    /// bound is rejected only when the first step past it is still before TO; over Date32 and DateTime64 it stops
    /// at the calendar boundary, so any TO is accepted.
    if (!descr.fill_to.isNull() && !is_representable(descr.fill_to))
    {
        const auto required_value = fillValueRequiredToFitColumnType(descr, direction);

        if (required_value && !is_representable(*required_value))
            throw Exception(
                ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                "WITH FILL TO value {} is out of range of the ORDER BY column type {}",
                applyVisitor(FieldVisitorToString(), descr.fill_to),
                type->getName());
    }
}

static SortDescription deduplicateSortDescription(const SortDescription & sort_description, const Block & header)
{
    SortDescription result;
    UnorderedSetWithMemoryTracking<std::string> unique_columns;
    for (const auto & desc : sort_description)
    {
        if (header.findByName(desc.column_name) == nullptr)
            continue;
        const auto & [_, inserted] = unique_columns.insert(desc.column_name);
        if (!inserted)
            continue;
        result.push_back(desc);
    }
    return result;
}

/// A `NULL` is unordered for the `Field` comparison `FillingRow` uses but has a definite position under
/// `nulls_direction`. Placing a generated row relative to it is decidable for one fill key (with more, a row
/// holding a `NULL` in some keys and a value in others sorts in between) when the fill key, not a preceding
/// `ORDER BY` key that the row would default, decides the row's position.
static bool fillKeyDecidesNullPlacement(
    const SortDescription & sort_description,
    const SortDescription & fill_description,
    bool use_with_fill_by_sorting_prefix)
{
    if (fill_description.size() != 1)
        return false;

    /// Without the sorting prefix an `ORDER BY` key before the fill key is an ordinary column, so a
    /// generated row carries its default value and that key, not the fill key, decides the row's place.
    return use_with_fill_by_sorting_prefix || sort_description.empty()
        || sort_description[0].column_name == fill_description[0].column_name;
}

/// Under `NULLS LAST` a generated row belongs in front of a trailing `NULL`.
static bool isNullPlacementDecidable(
    const SortDescription & sort_description,
    const SortDescription & fill_description,
    bool use_with_fill_by_sorting_prefix)
{
    return fillKeyDecidesNullPlacement(sort_description, fill_description, use_with_fill_by_sorting_prefix)
        && fill_description[0].nulls_direction == fill_description[0].direction;
}

/// Under `NULLS FIRST` a range's `NULL` rows are a prefix that no generated row precedes and that does not
/// anchor the range. Not with `STALENESS`, whose border comes from a row a `NULL` cannot supply.
static bool isNullPrefixSkippable(
    const SortDescription & sort_description,
    const SortDescription & fill_description,
    bool use_with_fill_by_sorting_prefix,
    bool running_with_staleness)
{
    return fillKeyDecidesNullPlacement(sort_description, fill_description, use_with_fill_by_sorting_prefix)
        && fill_description[0].nulls_direction != fill_description[0].direction && !running_with_staleness;
}

/// Under `NULLS FIRST` a `NaN` sorts next to the `NULL`s, before every other value, so it belongs to the
/// same prefix; `Field` comparison instead places it above every value. `Field::isNaN` is type-guarded on
/// `Float64`, so for any other fill key type this is exactly `isNull`.
static bool isNullPrefixField(const Field & field)
{
    return field.isNull() || field.isNaN();
}

static bool isNullPrefixRow(const FillingRow & row)
{
    for (size_t i = 0, size = row.size(); i < size; ++i)
        if (!isNullPrefixField(row[i]))
            return false;

    return true;
}

FillingTransform::FillingTransform(
    SharedHeader header_,
    const SortDescription & sort_description_,
    const SortDescription & fill_description_,
    InterpolateDescriptionPtr interpolate_description_,
    const bool use_with_fill_by_sorting_prefix_,
    QueryStatusPtr process_list_element_)
    : ISimpleTransform(header_, std::make_shared<const Block>(transformHeader(*header_, fill_description_)), true)
    , sort_description(deduplicateSortDescription(sort_description_, *header_))
    , fill_description(fill_description_)
    , interpolate_description(interpolate_description_)
    , filling_row(fill_description_)
    , next_row(fill_description_)
    , use_with_fill_by_sorting_prefix(use_with_fill_by_sorting_prefix_)
    , null_placement_decidable(isNullPlacementDecidable(sort_description_, fill_description_, use_with_fill_by_sorting_prefix_))
    , process_list_element(std::move(process_list_element_))
{
    if (interpolate_description)
    {
        interpolate_actions = std::make_shared<ExpressionActions>(interpolate_description->actions.clone());

        for (const auto & description : sort_description_)
        {
            /// A column participating in ORDER BY ... WITH FILL must not also be an INTERPOLATE output.
            /// For a constant ORDER BY expression the sort description carries no alias, so the column name
            /// (which holds the resolved name of the constant) has to be checked as well. Otherwise the
            /// conflict slips through here and later trips the chunk row-count check in `transform` once
            /// WITH FILL generates extra rows for the fill column while the interpolated column does not.
            for (const auto & name : {description.alias, description.column_name})
                if (!name.empty() && interpolate_description->result_columns_set.contains(name))
                    throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                        "Column '{}' is participating in ORDER BY expression and can't be INTERPOLATE output",
                        name);
        }
    }

    VectorWithMemoryTracking<bool> is_fill_column(header_->columns());
    for (size_t i = 0, size = fill_description.size(); i < size; ++i)
    {
        size_t block_position = header_->getPositionByName(fill_description[i].column_name);
        is_fill_column[block_position] = true;
        fill_column_positions.push_back(block_position);

        auto & descr = filling_row.getFillDescription(i);
        running_with_staleness |= !descr.fill_staleness.isNull();

        const Block & output_header = getOutputPort().getHeader();
        const DataTypePtr & type = removeNullable(output_header.getByPosition(block_position).type);

        if (!tryConvertFields(descr, type))
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                "Incompatible types of WITH FILL expression values with column type {}", type->getName());

        if (isUInt(type) &&
            ((!descr.fill_from.isNull() && less(descr.fill_from, Field{0}, 1)) ||
             (!descr.fill_to.isNull() && less(descr.fill_to, Field{0}, 1))))
        {
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                "WITH FILL bound values cannot be negative for unsigned type {}", type->getName());
        }

        checkFillBoundsFitColumnType(descr, type, fill_description[i].direction);
    }

    null_prefix_skippable
        = isNullPrefixSkippable(sort_description_, fill_description, use_with_fill_by_sorting_prefix, running_with_staleness);

    logDebug("fill description", dumpSortDescription(fill_description));

    UnorderedSetWithMemoryTracking<size_t> ordinary_sort_positions;
    for (const auto & desc : sort_description)
    {
        if (!desc.with_fill)
            ordinary_sort_positions.insert(header_->getPositionByName(desc.column_name));
    }

    UnorderedSetWithMemoryTracking<size_t> unique_positions;
    for (auto pos : fill_column_positions)
    {
        if (!unique_positions.insert(pos).second)
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION, "Multiple WITH FILL for identical expressions is not supported in ORDER BY");
        if (ordinary_sort_positions.contains(pos))
            throw Exception(ErrorCodes::INVALID_WITH_FILL_EXPRESSION, "ORDER BY containing the same expression with and without WITH FILL modifier is not supported");
    }

    if (use_with_fill_by_sorting_prefix)
    {
        /// build sorting prefix for first fill column
        for (const auto & desc : sort_description)
        {
            if (desc.column_name == fill_description[0].column_name)
                break;

            size_t pos = header_->getPositionByName(desc.column_name);
            sort_prefix_positions.push_back(pos);

            sort_prefix.push_back(desc);
        }
        logDebug("sort prefix", dumpSortDescription(sort_prefix));
        last_range_sort_prefix.reserve(sort_prefix.size());
    }

    size_t idx = 0;
    for (const ColumnWithTypeAndName & column : header_->getColumnsWithTypeAndName())
    {
        if (interpolate_description)
            if (const auto & p = interpolate_description->required_columns_map.find(column.name);
                p != interpolate_description->required_columns_map.end())
                input_positions.emplace_back(idx, p->second);

        if (!is_fill_column[idx] && !(interpolate_description && interpolate_description->result_columns_set.contains(column.name))
            && sort_prefix_positions.end() == std::find(sort_prefix_positions.begin(), sort_prefix_positions.end(), idx))
            other_column_positions.push_back(idx);

        ++idx;
    }

    if (interpolate_description)
    {
        for (const auto & name : interpolate_description->result_columns_order)
            interpolate_column_positions.push_back(header_->getPositionByName(name));

        /// `insertFromFillingRow` pairs the executed expression's output columns with these positions by
        /// index, so one position per output is what keeps that pairing in range.
        if (interpolate_column_positions.size() != interpolate_description->actions.getResultColumns().size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Interpolate description has {} result columns, but its expression produces {}",
                interpolate_column_positions.size(), interpolate_description->actions.getResultColumns().size());
    }

    /// check conflict in positions between interpolate and sorting prefix columns
    if (!sort_prefix_positions.empty() && !interpolate_column_positions.empty())
    {
        UnorderedSetWithMemoryTracking<size_t> interpolate_positions(interpolate_column_positions.begin(), interpolate_column_positions.end());
        for (auto sort_prefix_pos : sort_prefix_positions)
        {
            if (interpolate_positions.contains(sort_prefix_pos))
                throw Exception(
                    ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "The same column in ORDER BY before WITH FILL (sorting prefix) and INTERPOLATE is not allowed. Column: {}",
                    (header_->begin() + sort_prefix_pos)->name);
        }
    }

    /// A column that is both a fill column and an interpolate target gets two inserts per gap-fill
    /// row (one from filling, one from interpolate), yielding a chunk with inconsistent row counts.
    if (!interpolate_column_positions.empty())
    {
        UnorderedSetWithMemoryTracking<size_t> fill_positions(fill_column_positions.begin(), fill_column_positions.end());
        for (auto interpolate_pos : interpolate_column_positions)
        {
            if (fill_positions.contains(interpolate_pos))
                throw Exception(
                    ErrorCodes::INVALID_WITH_FILL_EXPRESSION,
                    "The same column in WITH FILL and INTERPOLATE is not allowed. Column: {}",
                    (header_->begin() + interpolate_pos)->name);
        }
    }
}

/// prepare() is overrididen to call transform() after all chunks are processed
/// it can be necessary for suffix generation in case of WITH FILL .. TO is provided
IProcessor::Status FillingTransform::prepare()
{
    if (input.isFinished() && !output.isFinished() && !has_input && !all_chunks_processed)
    {
        logDebug("prepare()", "all chunks processed");
        all_chunks_processed = true;

        /// push output data to output port if we can
        if (has_output && output.canPush())
        {
            output.pushData(std::move(output_data));
            has_output = false;
        }

        /// return Ready to call transform() for generating filling rows after latest chunk was processed
        return Status::Ready;
    }

    return ISimpleTransform::prepare();
}

bool FillingTransform::isCancelledOrTimeLimitExceeded()
{
    if (isCancelled())
        return true;

    /// In `timeout_overflow_mode = 'break'` the soft timeout is sticky: once it fires,
    /// `checkTimeLimit` keeps returning false. Latch it so all loops (including the outer ones)
    /// stop immediately without reading the clock again.
    if (time_limit_exceeded)
        return true;

    /// A single WITH FILL range can expand into billions of rows inside one transform() call, so the
    /// executor never gets a chance to enforce limits (max_execution_time) between work() calls.
    /// Enforce it here too: in `throw` mode this throws TIMEOUT_EXCEEDED / QUERY_WAS_CANCELLED, and in
    /// `break` mode it returns false, which we latch to stop generating rows and return a partial result.
    if (process_list_element && !process_list_element->checkTimeLimit())
    {
        time_limit_exceeded = true;
        return true;
    }

    return false;
}

void FillingTransform::onCancel() noexcept
{
    ISimpleTransform::onCancel();
    if (interpolate_actions)
    {
        for (const auto & node : interpolate_actions->getNodes())
        {
            if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
                node.function->cancelExecution();
        }
    }
}

void FillingTransform::interpolate(const MutableColumns & result_columns, Block & interpolate_block)
{
    if (interpolate_description)
    {
        interpolate_block.clear();

        /// The query is being cancelled and the result is discarded anyway, so do not start evaluating
        /// the `INTERPOLATE` expressions: the cancellation flag passed to `execute` is checked only after
        /// each action completes. An empty `interpolate_block` makes `insertFromFillingRow` insert defaults.
        if (isCancelled())
            return;

        if (!input_positions.empty())
        {
            /// populate calculation block with required columns with values from previous row
            for (const auto & [col_pos, name_type] : input_positions)
            {
                MutableColumnPtr column = name_type.type->createColumn();
                const auto * res_column = result_columns[col_pos].get();
                size_t size = res_column->size();
                if (size == 0) /// this is the first row in current chunk
                {
                    /// take value from last row of previous chunk if exists, else use default
                    if (last_row.size() > col_pos && !last_row[col_pos]->empty())
                        column->insertFrom(*last_row[col_pos], 0);
                    else
                        name_type.type->insertDefaultInto(*column);
                }
                else /// take value from previous row of current chunk
                    column->insertFrom(*res_column, size - 1);

                interpolate_block.insert({std::move(column), name_type.type, name_type.name});
            }
            interpolate_actions->execute(interpolate_block, false, false, &getCancellationFlag());
        }
        else /// all INTERPOLATE expressions are constants
        {
            size_t n = 1;
            interpolate_actions->execute(interpolate_block, n, false, false, &getCancellationFlag());
        }

        /// If `execute` stopped early because of cancellation, the block does not have the structure
        /// of the `INTERPOLATE` result, so it must not be inserted into the result columns.
        if (isCancelled())
            interpolate_block.clear();
    }
}

using MutableColumnRawPtrs = VectorWithMemoryTracking<IColumn*>;

static void insertTypeDefaults(const MutableColumnRawPtrs & dest, const VectorWithMemoryTracking<size_t> & positions, const Block & header)
{
    chassert(dest.size() == positions.size());
    for (size_t i = 0, size = dest.size(); i < size; ++i)
        header.getByPosition(positions[i]).type->insertDefaultInto(*dest[i]);
}

void FillingTransform::insertFromFillingRow(
    const MutableColumnRawPtrs & filling_columns,
    const MutableColumnRawPtrs & interpolate_columns,
    const MutableColumnRawPtrs & other_columns,
    const Block & interpolate_block)
{
    logDebug("insertFromFillingRow", filling_row);

    for (size_t i = 0, size = filling_columns.size(); i < size; ++i)
    {
        if (filling_row[i].isNull())
            filling_columns[i]->insertDefault();
        else
            filling_columns[i]->insert(filling_row[i]);
    }

    if (size_t size = interpolate_block.columns())
    {
        Columns columns = interpolate_block.getColumns();
        for (size_t i = 0; i < size; ++i)
            interpolate_columns[i]->insertFrom(*columns[i]->convertToFullColumnIfConst(), 0);
    }
    else
    {
        for (auto * interpolate_column : interpolate_columns)
            interpolate_column->insertDefault();
    }

    insertTypeDefaults(other_columns, other_column_positions, input.getHeader());

    filling_row_inserted = true;
}

static void copyRowFromColumns(const MutableColumnRawPtrs & dest, const Columns & source, size_t row_num)
{
    chassert(dest.size() == source.size());

    for (size_t i = 0, size = source.size(); i < size; ++i)
        dest[i]->insertFrom(*source[i], row_num);
}

static void initColumnsByPositions(
    const Columns & input_columns,
    Columns & input_columns_by_positions,
    const MutableColumns & output_columns,
    MutableColumnRawPtrs & output_columns_by_position,
    const VectorWithMemoryTracking<size_t> & positions)
{
    for (const size_t pos : positions)
    {
        input_columns_by_positions.push_back(input_columns[pos]);
        output_columns_by_position.push_back(output_columns[pos].get());
    }
}

void FillingTransform::initColumns(
    const Columns & input_columns,
    Columns & input_fill_columns,
    Columns & input_interpolate_columns,
    Columns & input_sort_prefix_columns,
    Columns & input_other_columns,
    MutableColumns & output_columns,
    MutableColumnRawPtrs & output_fill_columns,
    MutableColumnRawPtrs & output_interpolate_columns,
    MutableColumnRawPtrs & output_sort_prefix_columns,
    MutableColumnRawPtrs & output_other_columns)
{
    Columns non_const_columns;
    non_const_columns.reserve(input_columns.size());

    for (const auto & column : input_columns)
        non_const_columns.push_back(column->convertToFullIfWrapped());

    for (const auto & column : non_const_columns)
        output_columns.push_back(column->cloneEmpty());

    initColumnsByPositions(non_const_columns, input_fill_columns, output_columns, output_fill_columns, fill_column_positions);
    initColumnsByPositions(
        non_const_columns, input_interpolate_columns, output_columns, output_interpolate_columns, interpolate_column_positions);
    initColumnsByPositions(non_const_columns, input_sort_prefix_columns, output_columns, output_sort_prefix_columns, sort_prefix_positions);
    initColumnsByPositions(non_const_columns, input_other_columns, output_columns, output_other_columns, other_column_positions);
}

bool FillingTransform::generateSuffixIfNeeded(const Columns & input_columns, MutableColumns & result_columns)
{
    Columns input_fill_columns;
    Columns input_interpolate_columns;
    Columns input_sort_prefix_columns;
    Columns input_other_columns;
    MutableColumnRawPtrs res_fill_columns;
    MutableColumnRawPtrs res_interpolate_columns;
    MutableColumnRawPtrs res_sort_prefix_columns;
    MutableColumnRawPtrs res_other_columns;

    initColumns(
        input_columns,
        input_fill_columns,
        input_interpolate_columns,
        input_sort_prefix_columns,
        input_other_columns,
        result_columns,
        res_fill_columns,
        res_interpolate_columns,
        res_sort_prefix_columns,
        res_other_columns);

    return generateSuffixIfNeeded(
        result_columns, res_fill_columns, res_interpolate_columns, res_sort_prefix_columns, res_other_columns, last_row.empty());
}

bool FillingTransform::generateSuffixIfNeeded(
    const MutableColumns & result_columns,
    MutableColumnRawPtrs res_fill_columns,
    MutableColumnRawPtrs res_interpolate_columns,
    MutableColumnRawPtrs res_sort_prefix_columns,
    MutableColumnRawPtrs res_other_columns,
    bool no_original_rows_seen)
{
    logDebug("generateSuffixIfNeeded filling_row", filling_row);
    logDebug("generateSuffixIfNeeded next_row", next_row);

    /// Determines if we should insert filling row before start generating next rows
    bool should_insert_first = (next_row < filling_row && !filling_row_inserted)
        || (next_row.isNull() && !filling_row.isNull() && (no_original_rows_seen || !null_placement_decidable))
        /// The prefix rows the range ended on sort before the filling row, which the comparisons above
        /// cannot express, so the pending row is still unplaced.
        || (null_prefix_skippable && isNullPrefixRow(next_row) && !isNullPrefixRow(filling_row) && !filling_row_inserted);
    logDebug("should_insert_first", should_insert_first);

    for (size_t i = 0, size = filling_row.size(); i < size; ++i)
        next_row[i] = Field{};

    logDebug("generateSuffixIfNeeded next_row updated", next_row);

    if (!filling_row.hasSomeConstraints() || !filling_row.isConstraintsSatisfied())
    {
        logDebug("generateSuffixIfNeeded", "will not generate suffix");
        return false;
    }

    filling_row.checkFillingTowardsConstraintsFitsColumnTypes();

    Block interpolate_block;
    if (should_insert_first)
    {
        interpolate(result_columns, interpolate_block);
        insertFromFillingRow(res_fill_columns, res_interpolate_columns, res_other_columns, interpolate_block);
        /// fulfill sort prefix columns with last row values or defaults
        if (!last_range_sort_prefix.empty())
            copyRowFromColumns(res_sort_prefix_columns, last_range_sort_prefix, 0);
        else
            insertTypeDefaults(res_sort_prefix_columns, sort_prefix_positions, input.getHeader());
    }

    bool filling_row_changed = false;
    size_t rows_since_last_cancel_check = 0;
    while (true)
    {
        if (!filling_row.next(next_row, filling_row_changed))
            break;

        if (++rows_since_last_cancel_check == DEFAULT_BLOCK_SIZE)
        {
            rows_since_last_cancel_check = 0;
            if (isCancelledOrTimeLimitExceeded())
                break;
        }

        interpolate(result_columns, interpolate_block);
        insertFromFillingRow(res_fill_columns, res_interpolate_columns, res_other_columns, interpolate_block);
        /// fulfill sort prefix columns with last row values or defaults
        if (!last_range_sort_prefix.empty())
            copyRowFromColumns(res_sort_prefix_columns, last_range_sort_prefix, 0);
        else
            insertTypeDefaults(res_sort_prefix_columns, sort_prefix_positions, input.getHeader());
    }
    /// new valid filling row was generated but not inserted
    if (filling_row_changed)
        filling_row_inserted = false;

    return true;
}

/// Whether the sorting-prefix columns are equal at two positions, using the ORDER BY
/// collation (the stream is sorted by it). Mirrors LimitTransform::sortColumnsEqualAt.
template <typename LhsColumns, typename RhsColumns>
static bool sortPrefixEqualAt(
    const LhsColumns & lhs_columns,
    size_t lhs_row,
    const RhsColumns & rhs_columns,
    size_t rhs_row,
    const SortDescription & sort_prefix)
{
    for (size_t i = 0, size = sort_prefix.size(); i < size; ++i)
    {
        const IColumn & lhs = *lhs_columns[i];
        const IColumn & rhs = *rhs_columns[i];

        int res = 0;
        if (sort_prefix[i].collator && lhs.isCollationSupported())
            res = lhs.compareAtWithCollation(lhs_row, rhs_row, rhs, sort_prefix[i].nulls_direction, *sort_prefix[i].collator);
        else
            res = lhs.compareAt(lhs_row, rhs_row, rhs, sort_prefix[i].nulls_direction);

        if (res != 0)
            return false;
    }
    return true;
}

template <typename Predicate>
size_t getRangeEnd(size_t begin, size_t end, Predicate pred)
{
    chassert(begin < end);

    const size_t linear_probe_threadhold = 16;
    size_t linear_probe_end = begin + linear_probe_threadhold;
    linear_probe_end = std::min(linear_probe_end, end);

    for (size_t pos = begin; pos < linear_probe_end; ++pos)
    {
        if (!pred(begin, pos))
            return pos;
    }

    size_t low = linear_probe_end;
    size_t high = end - 1;
    while (low <= high)
    {
        size_t mid = low + (high - low) / 2;
        if (pred(begin, mid))
            low = mid + 1;
        else
        {
            high = mid - 1;
            end = mid;
        }
    }
    return end;
}

void FillingTransform::transformRange(
    const Columns & input_fill_columns,
    const Columns & input_interpolate_columns,
    const Columns & input_sort_prefix_columns,
    const Columns & input_other_columns,
    const MutableColumns & result_columns,
    const MutableColumnRawPtrs & res_fill_columns,
    const MutableColumnRawPtrs & res_interpolate_columns,
    const MutableColumnRawPtrs & res_sort_prefix_columns,
    const MutableColumnRawPtrs & res_other_columns,
    std::pair<size_t, size_t> range,
    const bool new_sorting_prefix)
{
    const size_t range_begin = range.first;
    const size_t range_end = range.second;

    /// Hard stop before touching any state once the query is cancelled or the time limit is exceeded.
    /// The per-row loop below already checks this, but only after the `new_sorting_prefix` preamble.
    /// In `timeout_overflow_mode = 'break'` the outer loop in `transform` runs its own guard before
    /// calling `generateSuffixIfNeeded` for the previous range, and the soft timeout can flip inside
    /// that suffix generation. Without this early return, the preamble below could still emit the
    /// initial `fill_from` row for this range, and the code at the end of the function would rewrite
    /// `last_range_sort_prefix` to a range whose original rows were never consumed - leaking rows from
    /// a group that should not appear in the partial result after the deadline.
    if (isCancelledOrTimeLimitExceeded())
        return;

    Block interpolate_block;
    if (new_sorting_prefix)
    {
        logDebug("--- new range ---", range_end);
        for (size_t i = 0, size = filling_row.size(); i < size; ++i)
        {
            const auto current_value = (*input_fill_columns[i])[range_begin];
            const auto & fill_from = filling_row.getFillDescription(i).fill_from;

            if (!fill_from.isNull() && !equals(current_value, fill_from))
            {
                filling_row.initUsingFrom(i);
                filling_row_inserted = false;
                /// A range with no `TO` and no staleness border ends at the last original value, and a
                /// `NULL` is not one, so it has no generated rows in front of it. `isConstraintsSatisfied`
                /// alone is vacuously true there, hence the explicit `hasSomeConstraints`.
                /// `Field` ordering places a `NaN` above every value; `NULLS FIRST` places it below them.
                if (current_value.isNull() ? (null_placement_decidable && filling_row.hasSomeConstraints()
                                              && filling_row.isConstraintsSatisfied())
                                           : (less(fill_from, current_value, filling_row.getDirection(i))
                                              && !(null_prefix_skippable && isNullPrefixField(current_value))))
                {
                    interpolate(result_columns, interpolate_block);
                    insertFromFillingRow(res_fill_columns, res_interpolate_columns, res_other_columns, interpolate_block);
                    copyRowFromColumns(res_sort_prefix_columns, input_sort_prefix_columns, range_begin);
                }
                break;
            }
            filling_row[i] = current_value;
        }
    }

    /// Init staleness first interval only for new sorting prefix.
    /// When continuing from a previous chunk, the constraint from the last original row must be preserved
    /// to correctly limit filling between the last row of the previous chunk and the first row of the new one.
    if (new_sorting_prefix)
        filling_row.updateConstraintsWithStalenessRow(input_fill_columns, range_begin);

    for (size_t row_ind = range_begin; row_ind < range_end; ++row_ind)
    {
        /// Stop promptly once the query is cancelled or the time limit is exceeded. The inner
        /// generation loops below already check this, but a break there only ends the current gap;
        /// without this check the outer loop would keep regenerating up to DEFAULT_BLOCK_SIZE rows for
        /// every remaining input row (a slow drain, effectively a hang for expensive per-row work like
        /// INTERPOLATE). It also matters in `timeout_overflow_mode = 'break'`, where the soft timeout
        /// never sets `isCancelled`, so only the inner loops would stop otherwise.
        if (isCancelledOrTimeLimitExceeded())
            break;

        logDebug("row", row_ind);
        logDebug("filling_row", filling_row);
        logDebug("next_row", next_row);

        bool should_insert_first = next_row < filling_row
            /// A prefix previous row sorts before the filling row, which the comparison above cannot
            /// express, so the pending row is still unplaced.
            || (null_prefix_skippable && isNullPrefixRow(next_row) && !isNullPrefixRow(filling_row) && !filling_row_inserted);
        logDebug("should_insert_first", should_insert_first);

        for (size_t i = 0, size = filling_row.size(); i < size; ++i)
            next_row[i] = (*input_fill_columns[i])[row_ind];

        logDebug("next_row updated", next_row);

        /// The prefix does not anchor the range, so the first row with an ordinary value does, exactly as
        /// the preamble anchors a range that starts with one.
        if (null_prefix_skippable && isNullPrefixRow(filling_row) && !isNullPrefixRow(next_row))
            for (size_t i = 0, size = filling_row.size(); i < size; ++i)
                filling_row[i] = next_row[i];

        /// No generated row may precede a row that sorts before all of them.
        const bool null_prefix_row = null_prefix_skippable && isNullPrefixRow(next_row);

        /// The condition is true when filling row is initialized by value(s) in FILL FROM,
        /// and there are row(s) in current range with value(s) < then in the filling row.
        /// It can happen only once for a range.
        if (should_insert_first && !null_prefix_row
            && (filling_row < next_row
                || (next_row.isNull() && !filling_row.isNull() && null_placement_decidable
                    && filling_row.hasSomeConstraints()))
            && filling_row.isConstraintsSatisfied())
        {
            interpolate(result_columns, interpolate_block);
            insertFromFillingRow(res_fill_columns, res_interpolate_columns, res_other_columns, interpolate_block);
            copyRowFromColumns(res_sort_prefix_columns, input_sort_prefix_columns, row_ind);
        }

        bool filling_row_changed = false;
        size_t rows_since_last_cancel_check = 0;
        while (true)
        {
            if (null_prefix_row || !filling_row.next(next_row, filling_row_changed))
                break;

            if (++rows_since_last_cancel_check == DEFAULT_BLOCK_SIZE)
            {
                rows_since_last_cancel_check = 0;
                if (isCancelledOrTimeLimitExceeded())
                    break;
            }

            interpolate(result_columns, interpolate_block);
            insertFromFillingRow(res_fill_columns, res_interpolate_columns, res_other_columns, interpolate_block);
            copyRowFromColumns(res_sort_prefix_columns, input_sort_prefix_columns, row_ind);
            filling_row_changed = false;
        }

        if (running_with_staleness)
        {
            /// Initialize staleness border for current row to generate it's prefix
            filling_row.updateConstraintsWithStalenessRow(input_fill_columns, row_ind);

            rows_since_last_cancel_check = 0;
            while (filling_row.shift(next_row, filling_row_changed))
            {
                logDebug("filling_row after shift", filling_row);

                do
                {
                    logDebug("inserting prefix filling_row", filling_row);

                    if (++rows_since_last_cancel_check == DEFAULT_BLOCK_SIZE)
                    {
                        rows_since_last_cancel_check = 0;
                        if (isCancelledOrTimeLimitExceeded())
                            break;
                    }

                    interpolate(result_columns, interpolate_block);
                    insertFromFillingRow(res_fill_columns, res_interpolate_columns, res_other_columns, interpolate_block);
                    copyRowFromColumns(res_sort_prefix_columns, input_sort_prefix_columns, row_ind);
                    filling_row_changed = false;

                } while (filling_row.next(next_row, filling_row_changed));

                if (isCancelledOrTimeLimitExceeded())
                    break;
            }
        }

        /// new valid filling row was generated but not inserted, will use it during suffix generation
        if (filling_row_changed)
            filling_row_inserted = false;

        logDebug("filling_row after", filling_row);

        copyRowFromColumns(res_fill_columns, input_fill_columns, row_ind);
        copyRowFromColumns(res_interpolate_columns, input_interpolate_columns, row_ind);
        copyRowFromColumns(res_sort_prefix_columns, input_sort_prefix_columns, row_ind);
        copyRowFromColumns(res_other_columns, input_other_columns, row_ind);
    }

    /// save sort prefix of last row in the range, it's used to generate suffix
    last_range_sort_prefix.clear();
    for (const auto & sort_prefix_column : input_sort_prefix_columns)
    {
        auto column = sort_prefix_column->cloneEmpty();
        column->insertFrom(*sort_prefix_column, range_end - 1);
        last_range_sort_prefix.push_back(std::move(column));
    }
}

void FillingTransform::transform(Chunk & chunk)
{
    transformImpl(chunk);

    /// On a hard cancellation (`KILL QUERY`, Ctrl+C) the loops above only stop generating rows, and an
    /// interrupted `INTERPOLATE` makes `insertFromFillingRow` insert defaults, so the chunk may hold partial
    /// or default-filled rows of the cancelled range. Drop it instead of publishing it.
    /// A soft `timeout_overflow_mode = 'break'` timeout keeps the partial result.
    if (isCancelled())
        chunk.clear();
}

void FillingTransform::transformImpl(Chunk & chunk)
{
    logDebug("new chunk rows", chunk.getNumRows());
    logDebug("all chunks processed", all_chunks_processed);

    /// if got chunk with no rows and it's not for suffix generation, then just skip it
    /// Note: ExpressionTransform can return chunk with no rows, see 02579_fill_empty_chunk.sql for example
    if (!chunk.hasRows() && !all_chunks_processed)
        return;

    Columns input_fill_columns;
    Columns input_interpolate_columns;
    Columns input_sort_prefix_columns;
    Columns input_other_columns;
    MutableColumnRawPtrs res_fill_columns;
    MutableColumnRawPtrs res_interpolate_columns;
    MutableColumnRawPtrs res_sort_prefix_columns;
    MutableColumnRawPtrs res_other_columns;
    MutableColumns result_columns;

    Block interpolate_block;

    if (all_chunks_processed)
    {
        chassert(!chunk.hasRows());

        /// if all chunks are processed, then we may need to generate suffix for the following cases:
        /// (1) when all data are processed and WITH FILL .. TO is provided
        /// (2) for empty result set when WITH FILL FROM .. TO is provided (see PR #30888)

        /// if no data was processed, then need to initialize filling_row
        if (last_row.empty())
        {
            filling_row.initUsingFrom();
            filling_row_inserted = false;
        }

        if (generateSuffixIfNeeded(input.getHeader().getColumns(), result_columns))
        {
            /// A true return only means the fill constraints were satisfied, not that rows were produced:
            /// STALENESS with an exhausted window leaves result_columns freshly cloneEmpty()'d and empty.
            size_t num_output_rows = result_columns[0]->size();
            if (num_output_rows)
                chunk.setColumns(std::move(result_columns), num_output_rows);
        }

        return;
    }

    chassert(chunk.hasRows());

    const size_t num_rows = chunk.getNumRows();
    auto input_columns = chunk.detachColumns();
    initColumns(
        input_columns,
        input_fill_columns,
        input_interpolate_columns,
        input_sort_prefix_columns,
        input_other_columns,
        result_columns,
        res_fill_columns,
        res_interpolate_columns,
        res_sort_prefix_columns,
        res_other_columns);

    if (sort_prefix.empty() || !use_with_fill_by_sorting_prefix)
    {
        transformRange(
            input_fill_columns,
            input_interpolate_columns,
            input_sort_prefix_columns,
            input_other_columns,
            result_columns,
            res_fill_columns,
            res_interpolate_columns,
            res_sort_prefix_columns,
            res_other_columns,
            {0, num_rows},
            last_row.empty());

        saveLastRow(result_columns);
        size_t num_output_rows = result_columns[0]->size();
        chunk.setColumns(std::move(result_columns), num_output_rows);
        return;
    }

    /// check if last row in prev chunk had the same sorting prefix as the first in new one
    /// if not, we need to reinitialize filling row
    bool new_sort_prefix = last_row.empty();
    if (!last_row.empty())
    {
        ColumnRawPtrs last_sort_prefix_columns;
        last_sort_prefix_columns.reserve(sort_prefix.size());
        for (size_t pos : sort_prefix_positions)
            last_sort_prefix_columns.push_back(last_row[pos].get());

        new_sort_prefix = !sortPrefixEqualAt(input_sort_prefix_columns, 0, last_sort_prefix_columns, 0, sort_prefix);
    }

    for (size_t row_ind = 0; row_ind < num_rows;)
    {
        /// Stop promptly on cancellation or timeout instead of processing every remaining range.
        if (isCancelledOrTimeLimitExceeded())
            break;

        /// find next range
        auto current_sort_prefix_end_pos = getRangeEnd(
            row_ind,
            num_rows,
            [&](size_t pos_with_current_sort_prefix, size_t row_pos)
            {
                return sortPrefixEqualAt(
                    input_sort_prefix_columns, pos_with_current_sort_prefix, input_sort_prefix_columns, row_pos, sort_prefix);
            });

        /// generate suffix for the previous range
        if (!last_range_sort_prefix.empty() && new_sort_prefix)
            generateSuffixIfNeeded(
                result_columns,
                res_fill_columns,
                res_interpolate_columns,
                res_sort_prefix_columns,
                res_other_columns,
                /*no_original_rows_seen=*/false);

        transformRange(
            input_fill_columns,
            input_interpolate_columns,
            input_sort_prefix_columns,
            input_other_columns,
            result_columns,
            res_fill_columns,
            res_interpolate_columns,
            res_sort_prefix_columns,
            res_other_columns,
            {row_ind, current_sort_prefix_end_pos},
            new_sort_prefix);

        logDebug("range end", current_sort_prefix_end_pos);
        row_ind = current_sort_prefix_end_pos;
        new_sort_prefix = true;
    }

    saveLastRow(result_columns);
    size_t num_output_rows = result_columns[0]->size();
    chunk.setColumns(std::move(result_columns), num_output_rows);
}

void FillingTransform::saveLastRow(const MutableColumns & result_columns)
{
    last_row.clear();

    const size_t num_rows = result_columns[0]->size();
    if (num_rows == 0)
        return;

    for (const auto & result_column : result_columns)
    {
        auto column = result_column->cloneEmpty();
        column->insertFrom(*result_column, num_rows - 1);
        last_row.push_back(std::move(column));
    }
}
}
