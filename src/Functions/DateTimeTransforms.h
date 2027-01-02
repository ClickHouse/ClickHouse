#pragma once

#include <cmath>
#include <limits>
#include <base/arithmeticOverflow.h>
#include <base/types.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalFunctions.h>
#include <Common/Exception.h>
#include <Common/DateLUTImpl.h>
#include <Common/DateLUT.h>
#include <Common/IntervalKind.h>
#include <base/Decimal.h>
#include <base/sanitizer_defs.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnVector.h>
#include <Formats/FormatSettingsEnums.h>
#include <Functions/FieldInterval.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>


namespace DB
{

static constexpr auto millisecond_multiplier = 1'000;
static constexpr auto microsecond_multiplier = 1'000'000;
static constexpr auto nanosecond_multiplier = 1'000'000'000;

static constexpr FormatSettingsEnums::DateTimeOverflowBehavior default_date_time_overflow_behavior = FormatSettingsEnums::DateTimeOverflowBehavior::Ignore;

namespace ErrorCodes
{
    extern const int CANNOT_CONVERT_TYPE;
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

/** Transformations.
  * Represents two functions - from datetime (UInt32) and from date (UInt16).
  *
  * Also, the "factor transformation" F is defined for the T transformation.
  * This is a transformation of F such that its value identifies the region of monotonicity for T
  *  (for a fixed value of F, the transformation T is monotonic).
  *
  * Or, figuratively, if T is similar to taking the remainder of division, then F is similar to division.
  *
  * Example: for transformation T "get the day number in the month" (2015-02-03 -> 3),
  *  factor-transformation F is "round to the nearest month" (2015-02-03 -> 2015-02-01).
  */

constexpr time_t MAX_DATETIME64_TIMESTAMP = 253402300799LL;   //  9999-12-31 23:59:59 UTC
constexpr time_t MIN_DATETIME64_TIMESTAMP = -62167219200LL;   //  0000-01-01 00:00:00 UTC
constexpr time_t MAX_DATE32_TIMESTAMP = 253402300799LL;       //  9999-12-31 23:59:59 UTC (last day of Date32)
constexpr time_t MAX_DATETIME_TIMESTAMP = 0xFFFFFFFF;
constexpr time_t MAX_DATE_TIMESTAMP = 5662310399;       // 2149-06-06 23:59:59 UTC
constexpr time_t MAX_TIME_TIMESTAMP = 3599999;              // 999:59:59
constexpr time_t MAX_DATETIME_DAY_NUM =  49709;         // 2106-02-06 America/Hermosillo

/// `DateTime64` ticks are stored in an `Int64`, so the representable range of whole seconds shrinks as the scale
/// grows: at scale 8 it tops out around the year 4892 and at scale 9 around `2262-04-11`, both well inside
/// `[MIN_DATETIME64_TIMESTAMP, MAX_DATETIME64_TIMESTAMP]`. A numeric conversion must clamp to these scale-dependent
/// bounds before multiplying by the scale multiplier, otherwise the multiplication overflows the `Int64` and
/// `decimalFromComponentsWithMultiplier` throws `DECIMAL_OVERFLOW` — even under the non-throwing (saturating /
/// ignore) overflow modes, which are supposed to clamp rather than fail.
inline time_t maxWholeSecondsForDateTime64(Int64 scale_multiplier)
{
    return std::min<Int64>(MAX_DATETIME64_TIMESTAMP, std::numeric_limits<Int64>::max() / scale_multiplier);
}

inline time_t minWholeSecondsForDateTime64(Int64 scale_multiplier)
{
    return std::max<Int64>(MIN_DATETIME64_TIMESTAMP, std::numeric_limits<Int64>::min() / scale_multiplier);
}

/// The same window expressed in ticks rather than in whole seconds. A conversion from a floating-point source can
/// land inside the last representable second - at scale 9 the last whole second is `9223372036`, yet
/// `9223372036.5` still fits the `Int64` ticks - so a whole-seconds bound would reject a representable value.
/// Largest representable value in ticks: the last whole second plus as much fraction as the `Int64` holds.
inline Int64 maxTicksForDateTime64(Int64 scale_multiplier)
{
    const Int64 whole = maxWholeSecondsForDateTime64(scale_multiplier) * scale_multiplier;
    return whole + std::min(scale_multiplier - 1, std::numeric_limits<Int64>::max() - whole);
}

/// Smallest representable value in ticks; the calendar bound starts exactly at a second, the `Int64` one does not.
inline Int64 minTicksForDateTime64(Int64 scale_multiplier)
{
    if (minWholeSecondsForDateTime64(scale_multiplier) == MIN_DATETIME64_TIMESTAMP)
        return MIN_DATETIME64_TIMESTAMP * scale_multiplier;
    return std::numeric_limits<Int64>::min();
}

/// The largest value of the floating-point type `T` that does not exceed `bound`, and the smallest one that is not
/// below it. A conversion of an `Int64` bound to a floating-point type rounds to either side, and a bound that
/// crossed the real one would let `convertToDecimal` overflow the `Int64` ticks (or make the cast of the product
/// undefined) instead of saturating.
template <typename T>
T floatBoundNotAbove(Int64 bound)
{
    const T result = static_cast<T>(bound);
    if (accurate::greaterOp(result, bound))
        return std::nextafter(result, static_cast<T>(0));
    return result;
}

template <typename T>
T floatBoundNotBelow(Int64 bound)
{
    const T result = static_cast<T>(bound);
    if (accurate::lessOp(result, bound))
        return std::nextafter(result, static_cast<T>(0));
    return result;
}

/// The window of day numbers whose midnight in `time_zone` is representable as a `DateTime64` with the given scale
/// multiplier, intersected with the `Date32` range. Because of the scale-dependent bounds above, a perfectly valid
/// `Date32` value such as `9999-12-31` has no scale-9 representation at all, so a `Date32` -> `DateTime64` conversion
/// has to reject (or saturate) day numbers outside this window instead of silently returning the clamped bound.
inline std::pair<Int32, Int32> getDateTime64DayNumRange(Int64 scale_multiplier, const DateLUTImpl & time_zone)
{
    /// The cast to `DateLUTImpl::Time` is required: `toDayNum` only takes the out-of-LUT-range escape path for
    /// exactly that type, and `time_t` is a distinct type from `Int64` on Darwin (see the note in `DateLUTImpl.h`).
    const auto min_whole = static_cast<DateLUTImpl::Time>(minWholeSecondsForDateTime64(scale_multiplier));
    const auto max_whole = static_cast<DateLUTImpl::Time>(maxWholeSecondsForDateTime64(scale_multiplier));

    /// `toDayNum` returns the day containing the timestamp, whose midnight is not greater than it. That makes the
    /// upper bound representable as is, while the lower one may need rounding up to the next day.
    Int32 min_day = static_cast<Int32>(time_zone.toDayNum(min_whole));
    if (time_zone.fromDayNum(ExtendedDayNum(min_day)) < min_whole)
        ++min_day;
    const Int32 max_day = static_cast<Int32>(time_zone.toDayNum(max_whole));

    return {
        std::max<Int32>(min_day, DATE_LUT_MIN_EXTEND_DAY_NUM),
        std::min<Int32>(max_day, DATE_LUT_MAX_EXTEND_DAY_NUM)};
}

[[noreturn]] void throwDateIsNotSupported(const char * name);
[[noreturn]] void throwDate32IsNotSupported(const char * name);
[[noreturn]] void throwDateTimeIsNotSupported(const char * name);
[[noreturn]] void throwTimeIsNotSupported(const char * name);

/// A transform with no value for a `Date`/`Date32` (or `DateTime`) argument sets `supports_date` (or `supports_datetime`) to false.
template <typename Transform>
constexpr bool transformSupportsDate()
{
    if constexpr (requires { Transform::supports_date; })
        return Transform::supports_date;
    else
        return true;
}

template <typename Transform>
constexpr bool transformSupportsDateTime()
{
    if constexpr (requires { Transform::supports_datetime; })
        return Transform::supports_datetime;
    else
        return true;
}

template <typename Transform>
constexpr std::string_view firstArgumentTypeClass()
{
    if constexpr (transformSupportsDate<Transform>())
        return "DateOrDateTime";
    else if constexpr (transformSupportsDateTime<Transform>())
        return "DateTime | DateTime64";
    else
        return "DateTime64";
}

/// This factor transformation will say that the function is monotone everywhere.
struct ZeroTransform
{
    static constexpr auto name = "Zero";
    static UInt16 execute(Int64, const DateLUTImpl &) { return 0; }
    static UInt16 execute(UInt32, const DateLUTImpl &) { return 0; }
    static UInt16 execute(Int32, const DateLUTImpl &) { return 0; }
    static UInt16 execute(UInt16, const DateLUTImpl &) { return 0; }
};

/// Returns the factor transform value used by monotonicity analysis (see getMonotonicityForRange).
///
/// `Transform::execute` clamps an out-of-range result to a representable Date. For example,
/// rounding a pre-epoch Date32/DateTime64 down with toMonday/toStartOfMonth/toStartOfYear gives a
/// day number before 1970-01-01, which is clamped to 1970-01-01 (day 0); a day number after
/// 2149-06-06 is clamped to 2149-06-06 (day 0xFFFF). That clamp is correct for the value the
/// function returns, but it is wrong for monotonicity: it collapses every out-of-range
/// week/month/year to the same factor, so a function that actually wraps within those periods
/// (toDayOfWeek, toMonth, toDayOfMonth, ...) would be reported as monotonic and corrupt
/// index/partition pruning.
///
/// `executeExtendedResult` keeps the unclamped, order-preserving extended day number, so prefer it
/// when the factor transform provides it; otherwise fall back to the plain `execute`.
template <typename FactorTransform, typename ArgType>
auto extendedFactorForMonotonicity(ArgType arg, const DateLUTImpl & date_lut)
{
    if constexpr (requires { FactorTransform::executeExtendedResult(arg, date_lut); })
        return FactorTransform::executeExtendedResult(arg, date_lut);
    else
        return FactorTransform::execute(arg, date_lut);
}

enum class DateRoundingInterval : UInt8
{
    Day,
    Week,
    Month,
    LastDayOfMonth,
    Quarter,
    Year,
    ISOYear,
};

/// A `DateTime` without an explicit time zone keeps the one captured when the type was created, but
/// literals compared against such a column are parsed in the session one.
inline const DateLUTImpl & preimageParseTimeZone(const DataTypeDateTime & type)
{
    return type.hasExplicitTimeZone() ? type.getTimeZone() : DateLUT::instance();
}

/// The UTC time whose civil components equal those of `source_time` in `parse_time_zone`. The optimizer
/// renders preimage bounds as UTC civil strings that the comparison parses back in the column's parse
/// time zone, so this is the value the bound has to carry. Boundaries need not be midnight
/// (`America/Lima` started 1994 at 01:00:00), and an ambiguous or skipped local time does not
/// round-trip, in which case there is no surrogate and the caller declines.
inline std::optional<DateLUTImpl::Time> makeUTCCivilTimeSurrogate(
    const DateLUTImpl & parse_time_zone, DateLUTImpl::Time source_time)
{
    const auto components = parse_time_zone.toDateTimeComponents(source_time);
    const auto reparsed_source_time = parse_time_zone.makeDateTime(
        components.date.year,
        components.date.month,
        components.date.day,
        static_cast<UInt8>(components.time.hour),
        components.time.minute,
        components.time.second);

    if (reparsed_source_time != source_time)
        return std::nullopt;

    return DateLUT::instance("UTC").makeDateTime(
        components.date.year,
        components.date.month,
        components.date.day,
        static_cast<UInt8>(components.time.hour),
        components.time.minute,
        components.time.second);
}

/// `transform_time_zone` is the one the rounding function itself runs in; it differs from the parse
/// time zone for implicit-time-zone columns, where `DateTimeTransformImpl` takes `Date` results from
/// the argument type but `DateTime` results from the session-resolved result type.
inline FieldIntervalPtr makeDateOrDateTimePreimageForDayRange(
    const IDataType & type, ExtendedDayNum start_day, ExtendedDayNum end_day,
    const DateLUTImpl * transform_time_zone = nullptr)
{
    /// Limited to `Date` and `DateTime`: `Date32` and `DateTime64` bounds clamp, wrap or depend on
    /// the scale, so they need result-type-aware bounds and sometimes several intervals.
    const auto & utc_time_zone = DateLUT::instance("UTC");
    if (isDate(type))
    {
        /// `Date` is already a civil day number, so its preimage does not require time-zone conversion.
        if (start_day.toUnderType() < 0 || end_day.toUnderType() > DATE_LUT_MAX_DAY_NUM)
            return nullptr;

        return std::make_shared<FieldInterval>(
            Field(utc_time_zone.fromDayNum(start_day)), Field(utc_time_zone.fromDayNum(end_day)));
    }

    const auto * date_time_type = checkAndGetDataType<DataTypeDateTime>(&type);
    if (!date_time_type || start_day.toUnderType() <= 0 || end_day.toUnderType() > DATE_LUT_MAX_DAY_NUM)
        return nullptr;

    /// Do not optimize partial civil days at the edges of the `DateTime` domain.
    const auto & source_time_zone = transform_time_zone ? *transform_time_zone : date_time_type->getTimeZone();
    const auto source_start = source_time_zone.fromDayNum(start_day);
    const auto source_end = source_time_zone.fromDayNum(end_day);
    if (source_start < 0 || source_end > std::numeric_limits<UInt32>::max())
        return nullptr;

    /// The optimizer renders the bounds as UTC civil strings that are parsed back in the column's
    /// parse time zone, so carry the local components of that time zone over.
    const auto & parse_time_zone = preimageParseTimeZone(*date_time_type);
    const auto start_surrogate = makeUTCCivilTimeSurrogate(parse_time_zone, source_start);
    const auto end_surrogate = makeUTCCivilTimeSurrogate(parse_time_zone, source_end);
    if (!start_surrogate || !end_surrogate)
        return nullptr;

    return std::make_shared<FieldInterval>(
        Field(*start_surrogate), Field(*end_surrogate));
}

/// The `DateTime64` counterpart of `makeDateOrDateTimePreimageForDayRange`. The bounds go through the
/// same civil-string round trip, but the representable range depends on the scale: the optimizer
/// renders the endpoints as untyped literals that the comparison re-parses against the column type,
/// and a whole-second endpoint the scaled `Int64` tick count cannot hold throws `DECIMAL_OVERFLOW`
/// on that re-parse (`toYear(x) = 2262` on a `DateTime64(9)` column), so decline it. The extended
/// calendar reaches back to year `0000`, which the text parser does not round-trip either, see below.
inline FieldIntervalPtr makeDateTime64PreimageForDayRange(
    const DataTypeDateTime64 & type, ExtendedDayNum start_day, ExtendedDayNum end_day)
{
    if (start_day.toUnderType() < DATE_LUT_MIN_EXTEND_DAY_NUM || end_day.toUnderType() > DATE_LUT_MAX_EXTEND_DAY_NUM)
        return nullptr;

    const auto & source_time_zone = type.getTimeZone();
    const Int64 source_start = source_time_zone.fromDayNum(start_day);
    const Int64 source_end = source_time_zone.fromDayNum(end_day);

    const Int64 max_whole_seconds
        = std::numeric_limits<Int64>::max() / DecimalUtils::scaleMultiplier<Int64>(type.getScale());
    if (source_start < -max_whole_seconds || source_end > max_whole_seconds)
        return nullptr;

    const auto & parse_time_zone = type.hasExplicitTimeZone() ? type.getTimeZone() : DateLUT::instance();
    const auto start_surrogate = makeUTCCivilTimeSurrogate(parse_time_zone, source_start);
    const auto end_surrogate = makeUTCCivilTimeSurrogate(parse_time_zone, source_end);
    if (!start_surrogate || !end_surrogate)
        return nullptr;

    /// A surrogate is rendered as a civil string, and `readDateTime64Text` maps every literal whose
    /// year component is `0000` to the Unix epoch instead of year zero, so a year-zero boundary comes
    /// back as 1970 and the rewrite would compare against the wrong instant. `Date` and `DateTime`
    /// cannot reach year zero, `Date32` is parsed by a day-number parser that has no such case, so
    /// only `DateTime64` needs the guard: `toYear(x) = 0` and `toYYYYMM(x) = 1`.
    const auto & utc_time_zone = DateLUT::instance("UTC");
    if (utc_time_zone.toDateTimeComponents(*start_surrogate).date.year == 0
        || utc_time_zone.toDateTimeComponents(*end_surrogate).date.year == 0)
        return nullptr;

    return std::make_shared<FieldInterval>(
        Field(*start_surrogate), Field(*end_surrogate));
}

/** The preimage of a civil calendar period - a whole year for `toYear`, a whole month for `toYYYYMM` -
  * for every argument type those functions accept. Unlike the rounding functions, their result does
  * not saturate to the `Date` range, so `Date32` and `DateTime64` arguments have a single interval
  * too. The `Date`/`DateTime` and `DateTime64` helpers decline endpoints outside the column type: an
  * endpoint the type cannot represent saturates on re-parse (`Date` clamps to `2149-06-06`,
  * `DateTime` to `2106-02-07 06:28:15`), and since the rewrite compares strictly against the
  * *exclusive* upper endpoint, a saturated endpoint lands on a real, storable value and the boundary
  * rows flip: `toYear(d) = 2149` loses `2149-06-06`, `toYear(d) != 2149` returns it as a phantom,
  * and `toYear(d) >= 2150` returns rows no row can satisfy.
  */
inline FieldIntervalPtr makeCivilPeriodPreimage(const IDataType & type, ExtendedDayNum start_day, ExtendedDayNum end_day)
{
    if (isDate(type) || isDateTime(type))
        return makeDateOrDateTimePreimageForDayRange(type, start_day, end_day);

    if (isDate32(type))
    {
        /// `Date32` is a civil day number like `Date`, so no time-zone conversion is involved, and it
        /// spans the whole extended calendar, which is wider than every period this can produce.
        if (start_day.toUnderType() < DATE_LUT_MIN_EXTEND_DAY_NUM || end_day.toUnderType() > DATE_LUT_MAX_EXTEND_DAY_NUM)
            return nullptr;

        const auto & utc_time_zone = DateLUT::instance("UTC");
        return std::make_shared<FieldInterval>(
            Field(utc_time_zone.fromDayNum(start_day)), Field(utc_time_zone.fromDayNum(end_day)));
    }

    if (const auto * date_time64_type = checkAndGetDataType<DataTypeDateTime64>(&type))
        return makeDateTime64PreimageForDayRange(*date_time64_type, start_day, end_day);

    return nullptr;
}

inline FieldIntervalPtr getPreimageForDateRounding(
    const IDataType & type, const Field & point, DateRoundingInterval interval)
{
    if (point.getType() != Field::Types::UInt64)
        return nullptr;

    const UInt64 day_num = point.safeGet<UInt64>();
    if (day_num > DATE_LUT_MAX_DAY_NUM)
        return nullptr;

    const auto & calendar = DateLUT::instance("UTC");
    const ExtendedDayNum point_day(static_cast<Int32>(day_num));
    ExtendedDayNum start_day = point_day;
    ExtendedDayNum end_day = point_day;

    switch (interval)
    {
        case DateRoundingInterval::Day:
            end_day = ExtendedDayNum(point_day.toUnderType() + 1);
            break;
        case DateRoundingInterval::Week:
            start_day = calendar.toFirstDayNumOfWeek(point_day);
            end_day = ExtendedDayNum(start_day.toUnderType() + 7);
            break;
        case DateRoundingInterval::Month:
            start_day = calendar.toFirstDayNumOfMonth(point_day);
            end_day = calendar.addMonths(start_day, 1);
            break;
        case DateRoundingInterval::LastDayOfMonth:
            start_day = calendar.toFirstDayNumOfMonth(point_day);
            end_day = calendar.addMonths(start_day, 1);
            break;
        case DateRoundingInterval::Quarter:
            start_day = calendar.toFirstDayNumOfQuarter(point_day);
            end_day = calendar.addQuarters(start_day, 1);
            break;
        case DateRoundingInterval::Year:
            start_day = calendar.toFirstDayNumOfYear(point_day);
            end_day = calendar.addYears(start_day, 1);
            break;
        case DateRoundingInterval::ISOYear:
            start_day = calendar.toFirstDayNumOfISOYear(point_day);
            end_day = calendar.toFirstDayNumOfISOYear(ExtendedDayNum(start_day.toUnderType() + 371));
            break;
    }

    const auto result_day = interval == DateRoundingInterval::LastDayOfMonth
        ? calendar.toLastDayNumOfMonth(point_day)
        : start_day;

    /// Values which cannot be produced by this rounding function have an empty preimage.
    if (result_day != point_day)
        return nullptr;

    return makeDateOrDateTimePreimageForDayRange(type, start_day, end_day);
}

inline FieldIntervalPtr getPreimageForISOYear(const IDataType & type, const Field & point)
{
    if (point.getType() != Field::Types::UInt64)
        return nullptr;

    const UInt64 iso_year = point.safeGet<UInt64>();
    if (iso_year < DATE_LUT_MIN_YEAR || iso_year >= DATE_LUT_MAX_YEAR)
        return nullptr;

    const auto & calendar = DateLUT::instance("UTC");
    const auto january_fourth = calendar.makeDayNum(static_cast<Int16>(iso_year), 1, 4);
    const auto next_january_fourth = calendar.makeDayNum(static_cast<Int16>(iso_year + 1), 1, 4);
    const auto start_day = calendar.toFirstDayNumOfISOYear(january_fourth);
    const auto end_day = calendar.toFirstDayNumOfISOYear(next_january_fourth);
    return makeDateOrDateTimePreimageForDayRange(type, start_day, end_day);
}

inline FieldIntervalPtr getPreimageForYYYYMMDD(const IDataType & type, const Field & point)
{
    if (point.getType() != Field::Types::UInt64)
        return nullptr;

    const UInt64 yyyymmdd = point.safeGet<UInt64>();
    const UInt64 year = yyyymmdd / 10000;
    const UInt64 month = yyyymmdd / 100 % 100;
    const UInt64 day = yyyymmdd % 100;
    if (year < DATE_LUT_MIN_YEAR || year > DATE_LUT_MAX_YEAR || month < 1 || month > 12 || day < 1 || day > 31)
        return nullptr;

    const auto & calendar = DateLUT::instance("UTC");
    const auto point_day = calendar.tryToMakeDayNum(
        static_cast<Int16>(year), static_cast<UInt8>(month), static_cast<UInt8>(day));
    if (!point_day || calendar.toNumYYYYMMDD(*point_day) != yyyymmdd)
        return nullptr;

    return makeDateOrDateTimePreimageForDayRange(
        type, *point_day, ExtendedDayNum(point_day->toUnderType() + 1));
}

inline FieldIntervalPtr getPreimageForStartOfDay(const IDataType & type, const Field & point)
{
    if (point.getType() != Field::Types::UInt64)
        return nullptr;

    /// The default `DateTime` result for extended source types can have a non-contiguous preimage.
    const DateLUTImpl * source_time_zone = nullptr;
    if (const auto * date_time_type = checkAndGetDataType<DataTypeDateTime>(&type))
        source_time_zone = &preimageParseTimeZone(*date_time_type);
    else if (isDate(type))
        source_time_zone = &DateLUT::instance();
    else
        return nullptr;

    const UInt64 timestamp = point.safeGet<UInt64>();
    if (timestamp > std::numeric_limits<UInt32>::max())
        return nullptr;

    /// Round through the transform itself rather than through day starts: a day skipped by a
    /// time-zone shift shares its start with a neighbour (`Pacific/Apia` skipped 2011-12-30), and
    /// days starting before the epoch saturate into the first representable one.
    const auto rounds_to_point = [&](Int32 day)
    {
        return day >= 0 && day <= DATE_LUT_MAX_DAY_NUM
            && source_time_zone->toDate(DayNum(static_cast<UInt16>(day))) == static_cast<DateLUTImpl::Time>(timestamp);
    };

    ExtendedDayNum start_day(static_cast<Int32>(source_time_zone->toDayNum(static_cast<UInt32>(timestamp)).toUnderType()));
    if (!rounds_to_point(start_day.toUnderType()))
        return nullptr;

    ExtendedDayNum end_day(start_day.toUnderType() + 1);
    while (rounds_to_point(start_day.toUnderType() - 1))
        start_day = ExtendedDayNum(start_day.toUnderType() - 1);
    while (rounds_to_point(end_day.toUnderType()))
        end_day = ExtendedDayNum(end_day.toUnderType() + 1);

    return makeDateOrDateTimePreimageForDayRange(type, start_day, end_day, source_time_zone);
}

template <FormatSettingsEnums::DateTimeOverflowBehavior date_time_overflow_behavior = default_date_time_overflow_behavior>
struct ToDateImpl
{
    static constexpr auto name = "toDate";

    static UInt16 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return execute(t.whole, time_zone);
    }

    static UInt16 execute(const DecimalUtils::DecimalComponents<Time64> &, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        auto day_num = time_zone.toDayNum(t);
        if constexpr (date_time_overflow_behavior == FormatSettingsEnums::DateTimeOverflowBehavior::Saturate)
        {
            if (day_num < 0)
                day_num = 0;
            else if (day_num > DATE_LUT_MAX_DAY_NUM)
                day_num = DATE_LUT_MAX_DAY_NUM;
        }
        else if constexpr (date_time_overflow_behavior == FormatSettingsEnums::DateTimeOverflowBehavior::Throw)
        {
            if (day_num < 0 || day_num > DATE_LUT_MAX_DAY_NUM) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", t);
        }
        return static_cast<UInt16>(day_num);
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return UInt16(time_zone.toDayNum(t));  /// never causes overflow by design
    }
    static UInt16 execute(Int32 t, const DateLUTImpl &)
    {
        if constexpr (date_time_overflow_behavior == FormatSettingsEnums::DateTimeOverflowBehavior::Saturate)
        {
            if (t < 0)
                return UInt16(0);
            if (t > DATE_LUT_MAX_DAY_NUM)
                return UInt16(DATE_LUT_MAX_DAY_NUM);
        }
        else if constexpr (date_time_overflow_behavior == FormatSettingsEnums::DateTimeOverflowBehavior::Throw)
        {
            if (t < 0 || t > DATE_LUT_MAX_DAY_NUM) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", t);
        }
        return static_cast<UInt16>(t);
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl &)
    {
        return d;
    }
    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toDayNum(t.whole), 0};
    }

    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> &, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

struct ToDate32Impl
{
    static constexpr auto name = "toDate32";

    static Int32 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return Int32(time_zone.toDayNum(t));
    }
    static Int32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        /// Don't saturate.
        return Int32(time_zone.toDayNum<Int64>(t));
    }
    static Int32 execute(Int32 d, const DateLUTImpl &)
    {
        return d;
    }
    static Int32 execute(UInt16 d, const DateLUTImpl &)
    {
        return d;
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfDayImpl
{
    static constexpr auto name = "toStartOfDay";

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        /// Clamped, not wrapped: the seconds value must stay monotonic because the primary index treats
        /// this transform as always monotonic.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toDate(static_cast<time_t>(t.whole)), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> &, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toDate(t));
    }
    static UInt32 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toDate(ExtendedDayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        /// Clamped: a Date past 2106-02-07 has a start-of-day beyond UInt32 seconds.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toDate(DayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toDate(t.whole), 0};
    }
    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> &, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static Int64 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return common::mulIgnoreOverflow(time_zone.fromDayNum(ExtendedDayNum(d)), DecimalUtils::scaleMultiplier<DateTime64>(DataTypeDateTime64::default_scale));
    }

    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForStartOfDay(type, point);
    }

    using FactorTransform = ZeroTransform;
};

struct ToMondayImpl
{
    static constexpr auto name = "toMonday";

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfWeek(t);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(t);
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfWeek(ExtendedDayNum(d));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(DayNum(d));
    }
    static Int64 executeExtendedResult(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(time_zone.toDayNum(t));
    }
    static Int32 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(ExtendedDayNum(d));
    }
    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForDateRounding(type, point, DateRoundingInterval::Week);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfMonthImpl
{
    static constexpr auto name = "toStartOfMonth";

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfMonth(time_zone.toDayNum(t));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfMonth(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfMonth(ExtendedDayNum(d));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfMonth(DayNum(d));
    }
    static Int64 executeExtendedResult(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfMonth(time_zone.toDayNum(t));
    }
    static Int32 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfMonth(ExtendedDayNum(d));
    }

    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForDateRounding(type, point, DateRoundingInterval::Month);
    }

    using FactorTransform = ZeroTransform;
};

struct ToLastDayOfMonthImpl
{
    static constexpr auto name = "toLastDayOfMonth";

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toLastDayNumOfMonth(time_zone.toDayNum(t));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toLastDayNumOfMonth(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toLastDayNumOfMonth(ExtendedDayNum(d));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        /// Computed in the extended range and clamped: the last day of the month can be past the
        /// `Date` maximum (2149-06-06), and a `DayNum` result wraps around it instead of saturating.
        const int res = time_zone.toLastDayNumOfMonth(ExtendedDayNum(d));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static Int64 executeExtendedResult(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toLastDayNumOfMonth(time_zone.toDayNum(t));
    }
    static Int32 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toLastDayNumOfMonth(ExtendedDayNum(d));
    }

    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForDateRounding(type, point, DateRoundingInterval::LastDayOfMonth);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfQuarterImpl
{
    static constexpr auto name = "toStartOfQuarter";

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfQuarter(time_zone.toDayNum(t));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfQuarter(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfQuarter(ExtendedDayNum(d));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfQuarter(DayNum(d));
    }
    static Int64 executeExtendedResult(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfQuarter(time_zone.toDayNum(t));
    }
    static Int32 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfQuarter(ExtendedDayNum(d));
    }
    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForDateRounding(type, point, DateRoundingInterval::Quarter);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfYearImpl
{
    static constexpr auto name = "toStartOfYear";

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfYear(time_zone.toDayNum(t));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfYear(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfYear(ExtendedDayNum(d));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfYear(DayNum(d));
    }
    static Int64 executeExtendedResult(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfYear(time_zone.toDayNum(t));
    }
    static Int32 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfYear(ExtendedDayNum(d));
    }

    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForDateRounding(type, point, DateRoundingInterval::Year);
    }

    using FactorTransform = ZeroTransform;
};

struct ToYearWeekImpl
{
    static constexpr auto name = "toYearWeek";
    static constexpr bool value_may_be_string = true;

    static UInt32 execute(Int64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        // TODO: ditch toDayNum()
        return time_zone.toYearWeekPacked(time_zone.toDayNum(t), week_mode | static_cast<UInt32>(WeekModeFlag::YEAR));
    }

    static UInt32 execute(UInt32 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeekPacked(time_zone.toDayNum(t), week_mode | static_cast<UInt32>(WeekModeFlag::YEAR));
    }
    static UInt32 execute(Int32 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeekPacked(ExtendedDayNum(d), week_mode | static_cast<UInt32>(WeekModeFlag::YEAR));
    }
    static UInt32 execute(UInt16 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeekPacked(DayNum(d), week_mode | static_cast<UInt32>(WeekModeFlag::YEAR));
    }

    static constexpr bool hasMonotonicity() { return true; }
    using FactorTransform = ZeroTransform;
};

struct ToStartOfWeekImpl
{
    static constexpr auto name = "toStartOfWeek";
    static constexpr bool value_may_be_string = false;

    static UInt16 execute(Int64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfWeek(time_zone.toDayNum(t), week_mode);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfWeek(time_zone.toDayNum(t), week_mode);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(Int32 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toFirstDayNumOfWeek(ExtendedDayNum(d), week_mode);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(DayNum(d), week_mode);
    }
    static Int64 executeExtendedResult(Int64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(time_zone.toDayNum(t), week_mode);
    }
    static Int32 executeExtendedResult(Int32 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfWeek(ExtendedDayNum(d), week_mode);
    }

    static constexpr bool hasMonotonicity() { return true; }
    using FactorTransform = ZeroTransform;
};

struct ToLastDayOfWeekImpl
{
    static constexpr auto name = "toLastDayOfWeek";
    static constexpr bool value_may_be_string = false;

    static UInt16 execute(Int64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toLastDayNumOfWeek(time_zone.toDayNum(t), week_mode);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toLastDayNumOfWeek(time_zone.toDayNum(t), week_mode);
    }
    static UInt16 execute(Int32 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        const int res = time_zone.toLastDayNumOfWeek(ExtendedDayNum(d), week_mode);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        /// Computed in the extended range and clamped: the last day of the week can be past the
        /// `Date` maximum (2149-06-06), and a `DayNum` result wraps around it instead of saturating.
        const int res = time_zone.toLastDayNumOfWeek(ExtendedDayNum(d), week_mode);
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static Int64 executeExtendedResult(Int64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toLastDayNumOfWeek(time_zone.toDayNum(t), week_mode);
    }
    static Int32 executeExtendedResult(Int32 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toLastDayNumOfWeek(ExtendedDayNum(d), week_mode);
    }

    static constexpr bool hasMonotonicity() { return true; }
    using FactorTransform = ZeroTransform;
};

struct ToWeekImpl
{
    static constexpr auto name = "toWeek";
    static constexpr bool value_may_be_string = true;

    static UInt8 execute(UInt64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        /// Retain the extended date range: UInt64 timestamps can exceed the 16-bit DayNum limit.
        YearWeek yw = time_zone.toYearWeek(static_cast<Int64>(t), week_mode);
        return yw.second;
    }
    static UInt8 execute(Int64 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        // TODO: ditch conversion to DayNum, since it doesn't support extended range.
        YearWeek yw = time_zone.toYearWeek(time_zone.toDayNum(t), week_mode);
        return yw.second;
    }
    static UInt8 execute(UInt32 t, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        /// Time zone conversion may put timestamp zero in 1969, which DayNum cannot represent.
        YearWeek yw = time_zone.toYearWeek(static_cast<Int64>(t), week_mode);
        return yw.second;
    }
    static UInt8 execute(Int32 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        YearWeek yw = time_zone.toYearWeek(ExtendedDayNum(d), week_mode);
        return yw.second;
    }
    static UInt8 execute(UInt16 d, UInt8 week_mode, const DateLUTImpl & time_zone)
    {
        YearWeek yw = time_zone.toYearWeek(DayNum(d), week_mode);
        return yw.second;
    }

    /// toWeek() is not monotonic because week numbers can wrap at year boundaries
    /// (e.g. ISO week 52 -> week 1 in late December), depending on the week_mode.
    /// See https://github.com/ClickHouse/ClickHouse/issues/90240
    static constexpr bool hasMonotonicity() { return false; }

    using FactorTransform = ToStartOfYearImpl;
};

template <IntervalKind::Kind unit>
struct ToStartOfInterval;

static constexpr auto TO_START_OF_INTERVAL_NAME = "toStartOfInterval";

/// The whole seconds of a `DateTime64` value `t` in the scale given by `scale_multiplier`, rounded towards negative
/// infinity. The division rounds towards zero, which would move a value before the epoch with a fractional part to
/// the next second, and the start of its interval could then be later than the value itself.
inline Int64 wholeSecondsRoundedDown(Int64 t, Int64 scale_multiplier)
{
    Int64 whole = t / scale_multiplier;
    if (t % scale_multiplier < 0)
        --whole;
    return whole;
}

/// Implementation shared by the subsecond ToStartOfInterval specializations (millisecond, microsecond, nanosecond).
/// t is the time in the scale given by scale_multiplier, num_units is the interval length in the interval unit,
/// unit_scale is the scale of the interval unit (1000 for millisecond and so on). The result is in the unit scale.
NO_SANITIZE_UNSIGNED_OVERFLOW
inline Int64 toStartOfSubsecondInterval(Int64 t, Int64 num_units, Int64 unit_scale, Int64 scale_multiplier, std::optional<Int64> origin)
{
    if (scale_multiplier < unit_scale)
    {
        const Int64 scale_diff = unit_scale / scale_multiplier;
        Int64 t_units = 0;
        if (common::mulOverflow(t, scale_diff, t_units))
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
        if (origin.has_value())
        {
            Int64 origin_units = 0;
            if (common::mulOverflow(*origin, scale_diff, origin_units))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            const Int64 remainder = static_cast<Int64>(
                (static_cast<UInt64>(t_units) - static_cast<UInt64>(origin_units)) % static_cast<UInt64>(num_units));
            Int64 result = 0;
            if (common::subOverflow(t_units, remainder, result))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            return result;
        }
        if (t >= 0) [[likely]]
            return t_units / num_units * num_units;
        else
        {
            Int64 result = 0;
            if (common::mulOverflow((t_units + 1) / num_units - 1, num_units, result))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            return result;
        }
    }
    else if (scale_multiplier > unit_scale)
    {
        const Int64 scale_diff = scale_multiplier / unit_scale;
        Int64 num_units_scaled = 0;
        if (common::mulOverflow(num_units, scale_diff, num_units_scaled))
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
        if (origin.has_value())
        {
            /// The exact interval start in the scale of t. It is not always a whole number of units (the origin
            /// can have a sub-unit part), so the conversion to the unit scale must floor it, never round it
            /// towards zero, otherwise the result would be greater than t for negative interval starts.
            const Int64 remainder = static_cast<Int64>(
                (static_cast<UInt64>(t) - static_cast<UInt64>(*origin)) % static_cast<UInt64>(num_units_scaled));
            Int64 interval_start = 0;
            if (common::subOverflow(t, remainder, interval_start))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            if (interval_start >= 0) [[likely]]
                return interval_start / scale_diff;
            else
                return (interval_start + 1) / scale_diff - 1;
        }
        if (t >= 0) [[likely]]
            return t / num_units_scaled * num_units;
        else
        {
            Int64 result = 0;
            if (common::mulOverflow((t + 1) / num_units / scale_diff - 1, num_units, result))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            return result;
        }
    }
    else
    {
        if (origin.has_value())
        {
            const Int64 remainder
                = static_cast<Int64>((static_cast<UInt64>(t) - static_cast<UInt64>(*origin)) % static_cast<UInt64>(num_units));
            Int64 result = 0;
            if (common::subOverflow(t, remainder, result))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            return result;
        }
        if (t >= 0) [[likely]]
            return t / num_units * num_units;
        else
        {
            Int64 result = 0;
            if (common::mulOverflow((t + 1) / num_units - 1, num_units, result))
                throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
            return result;
        }
    }
}

template <>
struct ToStartOfInterval<IntervalKind::Kind::Nanosecond>
{
    static UInt32 execute(UInt16, Int64, const DateLUTImpl &, Int64)
    {
        throwDateIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(Int32, Int64, const DateLUTImpl &, Int64)
    {
        throwDate32IsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(UInt32, Int64, const DateLUTImpl &, Int64)
    {
        throwDateTimeIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static Int64 execute(Int64 t, Int64 nanoseconds, const DateLUTImpl &, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        return toStartOfSubsecondInterval(t, nanoseconds, 1'000'000'000, scale_multiplier, origin);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Microsecond>
{
    static UInt32 execute(UInt16, Int64, const DateLUTImpl &, Int64)
    {
        throwDateIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(Int32, Int64, const DateLUTImpl &, Int64)
    {
        throwDate32IsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(UInt32, Int64, const DateLUTImpl &, Int64)
    {
        throwDateTimeIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static Int64 execute(Int64 t, Int64 microseconds, const DateLUTImpl &, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        return toStartOfSubsecondInterval(t, microseconds, 1'000'000, scale_multiplier, origin);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Millisecond>
{
    static UInt32 execute(UInt16, Int64, const DateLUTImpl &, Int64)
    {
        throwDateIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(Int32, Int64, const DateLUTImpl &, Int64)
    {
        throwDate32IsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(UInt32, Int64, const DateLUTImpl &, Int64)
    {
        throwDateTimeIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static Int64 execute(Int64 t, Int64 milliseconds, const DateLUTImpl &, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        return toStartOfSubsecondInterval(t, milliseconds, 1'000, scale_multiplier, origin);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Second>
{
    static UInt32 execute(UInt16, Int64, const DateLUTImpl &, Int64)
    {
        throwDateIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(Int32, Int64, const DateLUTImpl &, Int64)
    {
        throwDate32IsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(UInt32 t, Int64 seconds, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfSecondInterval(t, seconds);
    }
    static Int64 execute(Int64 t, Int64 seconds, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> /*origin*/ = std::nullopt)
    {
        return time_zone.toStartOfSecondInterval(wholeSecondsRoundedDown(t, scale_multiplier), seconds);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Minute>
{
    static UInt32 execute(UInt16, Int64, const DateLUTImpl &, Int64)
    {
        throwDateIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(Int32, Int64, const DateLUTImpl &, Int64)
    {
        throwDate32IsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(UInt32 t, Int64 minutes, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfMinuteInterval(t, minutes);
    }
    static Int64 execute(Int64 t, Int64 minutes, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> /*origin*/ = std::nullopt)
    {
        return time_zone.toStartOfMinuteInterval(wholeSecondsRoundedDown(t, scale_multiplier), minutes);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Hour>
{
    static UInt32 execute(UInt16, Int64, const DateLUTImpl &, Int64)
    {
        throwDateIsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(Int32, Int64, const DateLUTImpl &, Int64)
    {
        throwDate32IsNotSupported(TO_START_OF_INTERVAL_NAME);
    }
    static UInt32 execute(UInt32 t, Int64 hours, const DateLUTImpl & time_zone, Int64)
    {
        /// Inlined into the per-row loop of the caller, so that the checks of `hours` and of the properties of
        /// the time zone are done once before the loop. Without it, the compiler makes a call for every row,
        /// which is a quarter slower for a one hour interval in zones such as `Asia/Kolkata`.
        [[clang::always_inline]] return time_zone.toStartOfHourInterval(t, hours);
    }
    static Int64 execute(Int64 t, Int64 hours, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        const Int64 whole_seconds = wholeSecondsRoundedDown(t, scale_multiplier);
        if (!origin.has_value())
            return time_zone.toStartOfHourInterval(whole_seconds, hours);

        /// With an origin, `t` is the non-negative offset from it: a duration and not a point in time. It keeps
        /// the grid counted from the local midnight, as the other units of this overload do, and does not follow
        /// the clock on a day when the offset changes by a fraction of an hour: that would move the result off
        /// the grid of whole hours whenever the duration, read as a time, happens to be on such a day.
        return time_zone.toStartOfHourWindow(whole_seconds, hours);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Day>
{
    static Int64 execute(UInt16 d, Int64 days, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfDayInterval(ExtendedDayNum(d), days);
    }
    static Int64 execute(Int32 d, Int64 days, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfDayInterval(ExtendedDayNum(d), days);
    }
    static UInt32 execute(UInt32 t, Int64 days, const DateLUTImpl & time_zone, Int64)
    {
        return static_cast<UInt32>(time_zone.toStartOfDayInterval(time_zone.toDayNum(t), days));
    }
    static Int64 execute(Int64 t, Int64 days, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> /*origin*/ = std::nullopt)
    {
        return time_zone.toStartOfDayInterval(time_zone.toDayNum(wholeSecondsRoundedDown(t, scale_multiplier)), days);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Week>
{
    static UInt16 execute(UInt16 d, Int64 weeks, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfWeekInterval(DayNum(d), weeks);
    }
    static Int32 execute(Int32 d, Int64 weeks, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfWeekInterval(ExtendedDayNum(d), weeks);
    }
    static UInt16 execute(UInt32 t, Int64 weeks, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfWeekInterval(time_zone.toDayNum(t), weeks);
    }
    static Int64 execute(Int64 t, Int64 weeks, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        if (!origin.has_value())
            return time_zone.toStartOfWeekInterval(time_zone.toDayNum(wholeSecondsRoundedDown(t, scale_multiplier)), weeks);
        Int64 days = 0;
        if (common::mulOverflow(weeks, static_cast<Int64>(7), days))
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
        return ToStartOfInterval<IntervalKind::Kind::Day>::execute(t, days, time_zone, scale_multiplier, origin);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Month>
{
    static UInt16 execute(UInt16 d, Int64 months, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfMonthInterval(DayNum(d), months);
    }
    static Int32 execute(Int32 d, Int64 months, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfMonthInterval(ExtendedDayNum(d), months);
    }
    static UInt16 execute(UInt32 t, Int64 months, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfMonthInterval(time_zone.toDayNum(t), months);
    }
    static Int64 execute(Int64 t, Int64 months, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        /// With an origin, `t` is the non-negative offset from it.
        const Int64 scaled_time = wholeSecondsRoundedDown(t, scale_multiplier);
        if (!origin.has_value())
            return time_zone.toStartOfMonthInterval(time_zone.toDayNum(scaled_time), months);

        /// Round the origin down as well: otherwise a fractional origin before the epoch is moved to the next second,
        /// possibly to the next day, and the bucket starts computed below would not match the ones of the origin.
        const Int64 scaled_origin = wholeSecondsRoundedDown(origin.value(), scale_multiplier);
        /// The number of calendar months between the origin and the argument. The bucket starting that many months
        /// after the origin is in the same month as the argument, and every later bucket is in a later month, so the
        /// bucket of the argument is either the last one not exceeding this number of months, or the one before it,
        /// when the bucket start is later in the month than the argument (by the day of month, which `addMonths`
        /// can clip to the end of a shorter month, or by the time of day).
        const Int64 months_to_add = (time_zone.toYear(scaled_time + scaled_origin) - time_zone.toYear(scaled_origin)) * 12
            + time_zone.toMonth(scaled_time + scaled_origin) - time_zone.toMonth(scaled_origin);
        Int64 month_multiplier = (months_to_add / months) * months;

        /// The bucket start is checked exactly, so a bucket boundary is rounded to itself.
        /// `offset` is in whole seconds and `t` is non-negative, so `offset > scaled_time` is the same as
        /// `offset * scale_multiplier > t`, but cannot overflow near the top of the `DateTime64` range.
        /// `addMonths` keeps the time of day of the origin, also when the UTC offset changes on the day of the bucket
        /// start between midnight and that time, which the difference between the midnights would not account for.
        /// `addMonths` maps the second occurrence of a repeated hour to the first one, so zero months is not passed to it.
        auto bucket_start = [&](Int64 num_months)
        {
            return num_months == 0 ? 0 : time_zone.addMonths(scaled_origin, num_months) - scaled_origin;
        };
        Int64 offset = bucket_start(month_multiplier);
        while (month_multiplier >= months && offset > scaled_time)
        {
            month_multiplier -= months;
            offset = bucket_start(month_multiplier);
        }
        return offset;
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Quarter>
{
    static UInt16 execute(UInt16 d, Int64 quarters, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfQuarterInterval(DayNum(d), quarters);
    }
    static Int32 execute(Int32 d, Int64 quarters, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfQuarterInterval(ExtendedDayNum(d), quarters);
    }
    static UInt16 execute(UInt32 t, Int64 quarters, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfQuarterInterval(time_zone.toDayNum(t), quarters);
    }
    static Int64 execute(Int64 t, Int64 quarters, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        if (!origin.has_value())
            return time_zone.toStartOfQuarterInterval(time_zone.toDayNum(wholeSecondsRoundedDown(t, scale_multiplier)), quarters);
        Int64 months = 0;
        if (common::mulOverflow(quarters, static_cast<Int64>(3), months))
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
        return ToStartOfInterval<IntervalKind::Kind::Month>::execute(t, months, time_zone, scale_multiplier, origin);
    }
};

template <>
struct ToStartOfInterval<IntervalKind::Kind::Year>
{
    static UInt16 execute(UInt16 d, Int64 years, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfYearInterval(DayNum(d), years);
    }
    static Int32 execute(Int32 d, Int64 years, const DateLUTImpl & time_zone, Int64)
    {
        return static_cast<Int32>(time_zone.toStartOfYearInterval(ExtendedDayNum(d), years));
    }
    static UInt16 execute(UInt32 t, Int64 years, const DateLUTImpl & time_zone, Int64)
    {
        return time_zone.toStartOfYearInterval(time_zone.toDayNum(t), years);
    }
    static Int64 execute(Int64 t, Int64 years, const DateLUTImpl & time_zone, Int64 scale_multiplier, std::optional<Int64> origin = std::nullopt)
    {
        if (!origin.has_value())
            return time_zone.toStartOfYearInterval(time_zone.toDayNum(wholeSecondsRoundedDown(t, scale_multiplier)), years);
        Int64 months = 0;
        if (common::mulOverflow(years, static_cast<Int64>(12), months))
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
        return ToStartOfInterval<IntervalKind::Kind::Month>::execute(t, months, time_zone, scale_multiplier, origin);
    }
};


/// The lookup table holds at most one UTC offset change per local day, so equal factors mean no change lies between them.
struct ToDayAndUTCOffsetFactorImpl
{
    static constexpr auto name = "toDayAndUTCOffsetFactor";

    static std::pair<Int64, Int64> execute(Int64 t, const DateLUTImpl & time_zone)
    {
        /// Outside the lookup table no two points share a factor.
        if (!DateLUTImpl::isTimeInLUTRange(t))
            return {std::numeric_limits<Int64>::min(), t};
        return {time_zone.toDayNum(t).toUnderType(), time_zone.timezoneOffset(t)};
    }
    static std::pair<Int64, Int64> execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return execute(static_cast<Int64>(t), time_zone);
    }
    /// `Date` and `Date32` are rejected by the functions themselves.
    static std::pair<Int64, Int64> execute(Int32 d, const DateLUTImpl &) { return {d, 0}; }
    static std::pair<Int64, Int64> execute(UInt16 d, const DateLUTImpl &) { return {d, 0}; }

    using FactorTransform = ZeroTransform;
};

/// Reads a `DateTime64` through its whole part, as `toTimeWithFixedDate` does.
struct ToTimeWithFixedDateFactorImpl : ToDayAndUTCOffsetFactorImpl
{
    using ToDayAndUTCOffsetFactorImpl::execute;

    static std::pair<Int64, Int64> execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return execute(static_cast<Int64>(t.whole), time_zone);
    }
};

struct ToTimeWithFixedDateImpl
{
    /// When transforming to time, the date will be equated to 1970-01-02.
    static constexpr auto name = "toTimeWithFixedDate";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toTime(t.whole) + 86400);
    }
    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> &, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toTime(t) + 86400);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToTimeWithFixedDateFactorImpl;
};

struct ToStartOfMinuteImpl
{
    static constexpr auto name = "toStartOfMinute";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        /// Clamped: see ToStartOfDayImpl.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toStartOfMinute(t.whole), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toStartOfMinute(t.whole));
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toStartOfMinute(t);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfMinute(t.whole), 0};
    }
    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfMinute(t.whole), 0};
    }
    static Int64 executeExtendedResult(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

// Rounding towards negative infinity.
// 1.01 => 1.00
// -1.01 => -2
struct ToStartOfSecondImpl
{
    static constexpr auto name = "toStartOfSecond";
    static constexpr bool supports_date = false;
    static constexpr bool supports_datetime = false;

    static DateTime64 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        auto fractional_with_sign = DecimalUtils::getFractionalPartWithScaleMultiplier<DateTime64, true>(datetime64, scale_multiplier);

        // given that scale is 3, scale_multiplier is 1000
        // for DateTime64 value of 123.456:
        // 123456 - 456 = 123000
        // for DateTime64 value of -123.456:
        // -123456 - (1000 + (-456)) = -124000

        if (fractional_with_sign < 0)
            fractional_with_sign += scale_multiplier;

        /// Use unsigned arithmetic to avoid signed overflow UB for inputs near `INT64_MIN`.
        return static_cast<DateTime64>(static_cast<UInt64>(datetime64) - static_cast<UInt64>(fractional_with_sign));
    }

    static Time64 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // See the implementation for DateTime64 above.
        auto fractional_with_sign = DecimalUtils::getFractionalPartWithScaleMultiplier<Time64, true>(time64, scale_multiplier);

        if (fractional_with_sign < 0)
            fractional_with_sign += scale_multiplier;

        /// Use unsigned arithmetic to avoid signed overflow UB for inputs near `INT64_MIN`.
        return static_cast<Time64>(static_cast<UInt64>(time64) - static_cast<UInt64>(fractional_with_sign));
    }

    static UInt32 execute(UInt32, const DateLUTImpl &)
    {
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type DateTime of argument for function {}", name);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfMillisecondImpl
{
    static constexpr auto name = "toStartOfMillisecond";
    static constexpr bool supports_date = false;
    static constexpr bool supports_datetime = false;

    static DateTime64 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // given that scale is 6, scale_multiplier is 1000000
        // for DateTime64 value of 123.456789:
        // 123456789 - 789 = 123456000
        // for DateTime64 value of -123.456789:
        // -123456789 - (1000 + (-789)) = -123457000

        if (scale_multiplier == 1000)
        {
            return datetime64;
        }
        if (scale_multiplier <= 1000)
        {
            /// Use unsigned arithmetic to avoid signed overflow UB.
            return static_cast<DateTime64>(common::mulIgnoreOverflow(static_cast<UInt64>(datetime64), static_cast<UInt64>(1000 / scale_multiplier)));
        }

        auto droppable_part_with_sign
            = DecimalUtils::getFractionalPartWithScaleMultiplier<DateTime64, true>(datetime64, scale_multiplier / 1000);

        if (droppable_part_with_sign < 0)
            droppable_part_with_sign += scale_multiplier / 1000;

        /// Use unsigned arithmetic to avoid signed overflow UB for inputs near `INT64_MIN`.
        return static_cast<DateTime64>(static_cast<UInt64>(datetime64) - static_cast<UInt64>(droppable_part_with_sign));
    }

    static Time64 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // See the implementation for DateTime64 above
        if (scale_multiplier == 1000)
        {
            return time64;
        }
        if (scale_multiplier <= 1000)
        {
            /// Use unsigned arithmetic to avoid signed overflow UB.
            return static_cast<Time64>(static_cast<UInt64>(time64) * static_cast<UInt64>(1000 / scale_multiplier));
        }

        auto droppable_part_with_sign
            = DecimalUtils::getFractionalPartWithScaleMultiplier<Time64, true>(time64, scale_multiplier / 1000);

        if (droppable_part_with_sign < 0)
            droppable_part_with_sign += scale_multiplier / 1000;

        /// Use unsigned arithmetic to avoid signed overflow UB for inputs near `INT64_MIN`.
        return static_cast<Time64>(static_cast<UInt64>(time64) - static_cast<UInt64>(droppable_part_with_sign));
    }

    static UInt32 execute(UInt32, const DateLUTImpl &)
    {
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type DateTime of argument for function {}", name);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfMicrosecondImpl
{
    static constexpr auto name = "toStartOfMicrosecond";
    static constexpr bool supports_date = false;
    static constexpr bool supports_datetime = false;

    static DateTime64 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // @see ToStartOfMillisecondImpl

        if (scale_multiplier == 1000000)
        {
            return datetime64;
        }
        if (scale_multiplier <= 1000000)
        {
            /// Use unsigned arithmetic to avoid signed overflow UB.
            return static_cast<DateTime64>(common::mulIgnoreOverflow(static_cast<UInt64>(datetime64), static_cast<UInt64>(1000000 / scale_multiplier)));
        }

        auto droppable_part_with_sign
            = DecimalUtils::getFractionalPartWithScaleMultiplier<DateTime64, true>(datetime64, scale_multiplier / 1000000);

        if (droppable_part_with_sign < 0)
            droppable_part_with_sign += scale_multiplier / 1000000;

        /// Use unsigned arithmetic to avoid signed overflow UB for inputs near `INT64_MIN`.
        return static_cast<DateTime64>(static_cast<UInt64>(datetime64) - static_cast<UInt64>(droppable_part_with_sign));
    }

    static Time64 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // @see ToStartOfMillisecondImpl

        if (scale_multiplier == 1000000)
        {
            return time64;
        }
        if (scale_multiplier <= 1000000)
        {
            /// Use unsigned arithmetic to avoid signed overflow UB.
            return static_cast<Time64>(static_cast<UInt64>(time64) * static_cast<UInt64>(1000000 / scale_multiplier));
        }

        auto droppable_part_with_sign
            = DecimalUtils::getFractionalPartWithScaleMultiplier<Time64, true>(time64, scale_multiplier / 1000000);

        if (droppable_part_with_sign < 0)
            droppable_part_with_sign += scale_multiplier / 1000000;

        /// Use unsigned arithmetic to avoid signed overflow UB for inputs near `INT64_MIN`.
        return static_cast<Time64>(static_cast<UInt64>(time64) - static_cast<UInt64>(droppable_part_with_sign));
    }

    static UInt32 execute(UInt32, const DateLUTImpl &)
    {
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type DateTime of argument for function {}", name);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfNanosecondImpl
{
    static constexpr auto name = "toStartOfNanosecond";
    static constexpr bool supports_date = false;
    static constexpr bool supports_datetime = false;

    static DateTime64 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // @see ToStartOfMillisecondImpl
        if (scale_multiplier == 1000000000)
        {
            return datetime64;
        }
        if (scale_multiplier <= 1000000000)
        {
            return common::mulIgnoreOverflow(datetime64, 1000000000 / scale_multiplier);
        }

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type of argument for function {}, DateTime64 expected", name);
    }

    static Time64 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl &)
    {
        // @see ToStartOfMillisecondImpl
        if (scale_multiplier == 1000000000)
        {
            return time64;
        }
        if (scale_multiplier <= 1000000000)
        {
            return time64 * (1000000000 / scale_multiplier);
        }

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type of argument for function {}, Time64 expected", name);
    }

    static UInt32 execute(UInt32, const DateLUTImpl &)
    {
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type DateTime of argument for function {}", name);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfFiveMinutesImpl
{
    static constexpr auto name = "toStartOfFiveMinutes";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        /// Clamped: see ToStartOfDayImpl.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toStartOfFiveMinutes(t.whole), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toStartOfFiveMinutes(t.whole));
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toStartOfFiveMinutes(t);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfFiveMinutes(t.whole), 0};
    }
    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfFiveMinutes(t.whole), 0};
    }
    static Int64 executeExtendedResult(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfTenMinutesImpl
{
    static constexpr auto name = "toStartOfTenMinutes";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        /// Clamped: see ToStartOfDayImpl.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toStartOfTenMinutes(t.whole), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toStartOfTenMinutes(t.whole));
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toStartOfTenMinutes(t);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfTenMinutes(t.whole), 0};
    }
    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfTenMinutes(t.whole), 0};
    }
    static Int64 executeExtendedResult(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfFifteenMinutesImpl
{
    static constexpr auto name = "toStartOfFifteenMinutes";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        /// Clamped: see ToStartOfDayImpl.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toStartOfFifteenMinutes(t.whole), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toStartOfFifteenMinutes(t.whole));
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toStartOfFifteenMinutes(t);
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfFifteenMinutes(t.whole), 0};
    }
    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfFifteenMinutes(t.whole), 0};
    }
    static Int64 executeExtendedResult(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

/// Round to start of half-an-hour length interval with unspecified offset. This transform is specific for Metrica web analytics system.
struct TimeSlotImpl
{
    static constexpr auto name = "timeSlot";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DateTime64 & t, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        /// Clamped: see ToStartOfDayImpl.
        const Int64 seconds = executeExtendedResult(t, scale_multiplier, time_zone).value / scale_multiplier;
        return static_cast<UInt32>(std::clamp<Int64>(seconds, 0, std::numeric_limits<UInt32>::max()));
    }

    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl &)
    {
        return static_cast<UInt32>(t.whole / 1800 * 1800);
    }

    static UInt32 execute(UInt32 t, const DateLUTImpl &)
    {
        return t / 1800 * 1800;
    }

    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }

    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }

    /// Rounds in ticks: whole seconds rounded down and scaled back can go below the `Int64` minimum.
    static DateTime64 executeExtendedResult(const DateTime64 & t, Int64 scale_multiplier, const DateLUTImpl &)
    {
        return DateTime64(DateLUTImpl::roundDownToMultiple(t.value, 1800 * scale_multiplier));
    }

    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl &)
    {
        return {DateLUTImpl::roundDownToMultiple(t.whole, 1800), 0};
    }

    static Int64 executeExtendedResult(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfHourImpl
{
    static constexpr auto name = "toStartOfHour";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        /// Clamped: see ToStartOfDayImpl.
        return static_cast<UInt32>(std::clamp<Int64>(time_zone.toStartOfHour(t.whole), 0, std::numeric_limits<UInt32>::max()));
    }

    static UInt32 execute(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toStartOfHour(t.whole));
    }

    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toStartOfHour(t);
    }

    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }

    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }

    static DecimalUtils::DecimalComponents<DateTime64> executeExtendedResult(const DecimalUtils::DecimalComponents<DateTime64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfHour(t.whole), 0};
    }

    static DecimalUtils::DecimalComponents<Time64> executeExtendedResult(const DecimalUtils::DecimalComponents<Time64> & t, const DateLUTImpl & time_zone)
    {
        return {time_zone.toStartOfHour(t.whole), 0};
    }

    static Int64 executeExtendedResult(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    using FactorTransform = ZeroTransform;
};

struct ToYearImpl
{
    static constexpr auto name = "toYear";
    static UInt16 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(t);
    }
    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(t);
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(t);
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(ExtendedDayNum(d));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(DayNum(d));
    }

    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        if (point.getType() != Field::Types::UInt64) return nullptr;

        auto year = point.safeGet<UInt64>();
        /// The year DATE_LUT_MAX_REPRESENTABLE_YEAR is excluded because the exclusive upper endpoint of its
        /// preimage would be the first moment of the next year, which is not representable.
        if (year >= DATE_LUT_MAX_REPRESENTABLE_YEAR) return nullptr;

        if (!isDateOrDate32(type) && !isDateTime(type) && !isDateTime64(type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}. Should be Date, Date32, DateTime or DateTime64",
                type.getName(),
                name);

        const DateLUTImpl & calendar = DateLUT::instance("UTC");
        const auto start_day = calendar.makeDayNum(static_cast<Int16>(year), 1, 1);
        const auto end_day = calendar.addYears(start_day, 1);
        return makeCivilPeriodPreimage(type, start_day, end_day);
    }

    using FactorTransform = ZeroTransform;
};

struct ToWeekYearImpl
{
    static constexpr auto name = "toWeekYear";

    static constexpr Int8 week_mode = 3;
    static UInt16 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeek(t, week_mode).first;
    }
    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeek(t, week_mode).first;
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeek(t, week_mode).first;
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeek(ExtendedDayNum(d), week_mode).first;
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearWeek(DayNum(d), week_mode).first;
    }

    using FactorTransform = ZeroTransform;
};

struct ToWeekOfWeekYearImpl
{
    static constexpr auto name = "toWeekOfWeekYear";
    static UInt16 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(t);
    }
    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(t);
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(t);
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(ExtendedDayNum(d));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(DayNum(d));
    }

    using FactorTransform = ZeroTransform;
};

struct ToQuarterImpl
{
    static constexpr auto name = "toQuarter";
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toQuarter(t);
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toQuarter(t);
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toQuarter(t);
    }
    static UInt8 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toQuarter(ExtendedDayNum(d));
    }
    static UInt8 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toQuarter(DayNum(d));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfYearImpl;
};

struct ToMonthImpl
{
    static constexpr auto name = "toMonth";
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toMonth(t);
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toMonth(t);
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toMonth(t);
    }
    static UInt8 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toMonth(ExtendedDayNum(d));
    }
    static UInt8 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toMonth(DayNum(d));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfYearImpl;
};

struct ToDayOfMonthImpl
{
    static constexpr auto name = "toDayOfMonth";
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfMonth(t);
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfMonth(t);
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfMonth(t);
    }
    static UInt8 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfMonth(ExtendedDayNum(d));
    }
    static UInt8 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfMonth(DayNum(d));
    }

    static constexpr bool hasPreimage() { return false; }
    using FactorTransform = ToStartOfMonthImpl;
};

struct ToDaysInMonthImpl
{
    static constexpr auto name = "toDaysInMonth";
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.daysInMonth(t);
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.daysInMonth(t);
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.daysInMonth(t);
    }
    static UInt8 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.daysInMonth(ExtendedDayNum(d));
    }
    static UInt8 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.daysInMonth(DayNum(d));
    }

    static constexpr bool hasPreimage() { return false; }
    using FactorTransform = ToStartOfMonthImpl;
};

/// The factor transform that decides the monotonicity of `toDayOfWeek` (see
/// `IFunctionCustomWeek::getMonotonicityForRange`): the function is monotonic on a range iff both ends of
/// the range share the factor.
///
/// `toDayOfWeek` is monotonic on a range iff the range stays inside one week in the ordering of its
/// `week_mode`: a Monday-week for modes 0 and 1, a Sunday-week for modes 2 and 3. The mode is a constant
/// argument that `getMonotonicityForRange` does not see, so the factor pairs both weeks: two days share
/// it iff they lie in the same Monday-week and in the same Sunday-week, that is, in the same
/// Monday-to-Saturday run or on the same Sunday. A range inside such a run is monotonic for every mode,
/// which keeps the key usable for granules that span several days; a range with a Sunday boundary inside
/// it, where the Sunday-first modes run from 7 down to 1, is not.
///
/// The factor is the unclamped day number: of the Monday for Monday to Saturday, of the day itself for a
/// Sunday. It must not be narrowed to `UInt16` the way `toMonday` and `toDate` do, since that aliases
/// the day number modulo 65536 on the extended carriers (`1970-01-01` and `2149-06-07` would share a
/// factor). There is deliberately no `DecimalComponents` overload: `TransformDateTime64` then rounds a
/// `DateTime64` down to whole seconds before calling the `Int64` overload, whereas reading the whole
/// part of the components truncates towards zero and gives a pre-epoch value at 23:59:59.5 the factor
/// of the next day.
struct ToDayOfWeekFactorImpl
{
    static constexpr auto name = "toDayOfWeekFactor";

    static Int64 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return fromDayNum(time_zone.toDayNum(t), time_zone);
    }
    static Int64 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        /// Don't saturate.
        return fromDayNum(time_zone.toDayNum<Int64>(t), time_zone);
    }
    static Int64 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return fromDayNum(ExtendedDayNum(d), time_zone);
    }
    static Int64 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return fromDayNum(ExtendedDayNum(d), time_zone);
    }

    using FactorTransform = ZeroTransform;

private:
    static Int64 fromDayNum(ExtendedDayNum day, const DateLUTImpl & time_zone)
    {
        if (time_zone.toDayOfWeek(day) == 7)
            return day.toUnderType();
        return time_zone.toFirstDayNumOfWeek(day).toUnderType();
    }
};

struct ToDayOfWeekImpl
{
    static constexpr auto name = "toDayOfWeek";
    static constexpr bool value_may_be_string = true;
    static UInt8 execute(UInt64 t, UInt8 mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfWeek(t, mode);
    }
    static UInt8 execute(Int64 t, UInt8 mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfWeek(t, mode);
    }
    static UInt8 execute(UInt32 t, UInt8 mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfWeek(t, mode);
    }
    static UInt8 execute(Int32 d, UInt8 mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfWeek(ExtendedDayNum(d), mode);
    }
    static UInt8 execute(UInt16 d, UInt8 mode, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfWeek(DayNum(d), mode);
    }

    static constexpr bool hasMonotonicity() { return true; }
    using FactorTransform = ToDayOfWeekFactorImpl;
};

struct ToDayOfYearImpl
{
    static constexpr auto name = "toDayOfYear";
    static UInt16 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfYear(t);
    }
    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfYear(t);
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfYear(t);
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfYear(ExtendedDayNum(d));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toDayOfYear(DayNum(d));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfYearImpl;
};

struct ToDaysSinceYearZeroImpl
{
private:
    static constexpr auto SECONDS_PER_DAY = 60 * 60 * 24;

public:
    static constexpr auto DAYS_BETWEEN_YEARS_0_AND_1970 = 719'528; /// 01 January, each. Constant taken from Java LocalDate. Consistent with MySQL's TO_DAYS().

    static constexpr auto name = "toDaysSinceYearZero";

    static UInt32 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        /// Compute in `Int64` and saturate to `[0, UInt32 max]`, as for `Date32` below.
        return static_cast<UInt32>(std::clamp<Int64>(
            Int64(DAYS_BETWEEN_YEARS_0_AND_1970) + time_zone.toDayNum(t).toUnderType(), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(UInt32 d, const DateLUTImpl &)
    {
        return DAYS_BETWEEN_YEARS_0_AND_1970 + d / SECONDS_PER_DAY;
    }
    static UInt32 execute(Int32 d, const DateLUTImpl &)
    {
        /// Compute in `Int64` and saturate to `[0, UInt32 max]`. This keeps the result monotonic
        /// over the whole raw `Date32` domain (it would otherwise wrap for `d` before year 0) and
        /// avoids signed integer overflow for out-of-range `d` near `INT32_MAX`.
        return static_cast<UInt32>(std::clamp<Int64>(Int64(DAYS_BETWEEN_YEARS_0_AND_1970) + d, 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(UInt16 d, const DateLUTImpl &)
    {
        return DAYS_BETWEEN_YEARS_0_AND_1970 + d;
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

/// Within one UTC offset of one local day the clock only moves forward, and the hour 23 that DateLUT repeats moves
/// `t - since_start`, so equal factors mean the clock did not go back between two points.
template <Int64 period>
struct ToClockPeriodStartFactorImpl
{
    static constexpr auto name = "toClockPeriodStartFactor";

    static std::tuple<Int64, Int64, Int64> execute(Int64 t, const DateLUTImpl & time_zone)
    {
        /// Outside the lookup table no two points share a factor.
        if (!DateLUTImpl::isTimeInLUTRange(t))
            return {std::numeric_limits<Int64>::min(), t, 0};
        const auto time = time_zone.toDateTimeComponents(t).time;
        const Int64 since_start = static_cast<Int64>(time.hour * 3600 + time.minute * 60 + time.second) % period;
        return {time_zone.toDayNum(t).toUnderType(), time_zone.timezoneOffset(t), t - since_start};
    }
    static std::tuple<Int64, Int64, Int64> execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return execute(static_cast<Int64>(t), time_zone);
    }
    /// `toHour` and `toMinute` reject `Date` and `Date32`.
    static std::tuple<Int64, Int64, Int64> execute(Int32 d, const DateLUTImpl &) { return {d, 0, 0}; }
    static std::tuple<Int64, Int64, Int64> execute(UInt16 d, const DateLUTImpl &) { return {d, 0, 0}; }

    using FactorTransform = ZeroTransform;
};

/// `toYYYYMMDDhhmmss` does not restart at midnight, so only a jump of the clock breaks its order.
struct ToYYYYMMDDhhmmssFactorImpl
{
    static constexpr auto name = "toYYYYMMDDhhmmssFactor";

    static std::tuple<Int64, Int64, Int64> execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if (time_zone.hasFixedOffset() && DateLUTImpl::isTimeInLUTRange(t))
            return {};
        return ToClockPeriodStartFactorImpl<86400>::execute(t, time_zone);
    }
    static std::tuple<Int64, Int64, Int64> execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return execute(static_cast<Int64>(t), time_zone);
    }
    static std::tuple<Int64, Int64, Int64> execute(Int32, const DateLUTImpl &) { return {}; }
    static std::tuple<Int64, Int64, Int64> execute(UInt16, const DateLUTImpl &) { return {}; }

    using FactorTransform = ZeroTransform;
};

struct ToHourImpl
{
    static constexpr auto name = "toHour";
    static constexpr bool supports_date = false;
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toHour(t));
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toHour(t));
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toHour(t));
    }
    static UInt8 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt8 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToClockPeriodStartFactorImpl<86400>;
};

struct TimezoneOffsetImpl
{
    static constexpr auto name = "timezoneOffset";
    static constexpr bool supports_date = false;
    static time_t execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.timezoneOffset(t);
    }
    static time_t execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.timezoneOffset(t);
    }

    static time_t execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.timezoneOffset(t);
    }

    static time_t execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }

    static time_t execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }

    static constexpr bool hasPreimage() { return false; }
    using FactorTransform = ToDayAndUTCOffsetFactorImpl;
};

struct ToMinuteImpl
{
    static constexpr auto name = "toMinute";
    static constexpr bool supports_date = false;
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toMinute(t));
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toMinute(t));
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toMinute(t));
    }
    static UInt8 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt8 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToClockPeriodStartFactorImpl<3600>;
};

struct ToSecondImpl
{
    static constexpr auto name = "toSecond";
    static constexpr bool supports_date = false;
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toSecond(t));
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toSecond(t));
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt8>(time_zone.toSecond(t));
    }
    static UInt8 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt8 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfMinuteImpl;
};

/// The factor transform of the subsecond extractors. They restart at zero every second, so their
/// monotonicity claim holds only where both ends of the key range fall into the same second.
/// For the argument types where the extractor is the constant 0 - a `DateTime` has no subsecond part,
/// and neither does a `DateTime64(0)` - or is not supported at all, every pair of endpoints has to
/// share a factor, because a constant function is monotonic; the extractors' own `execute` overloads
/// reject the unsupported types before index analysis can be reached.
struct ToStartOfSecondFactorImpl
{
    static constexpr auto name = "toStartOfSecond";

    static DateTime64 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        /// A zero-precision value has no subsecond part at all, so the extractor is the constant 0 on it.
        if (scale_multiplier == 1)
            return DateTime64(0);
        return ToStartOfSecondImpl::execute(datetime64, scale_multiplier, time_zone);
    }

    static Time64 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        if (scale_multiplier == 1)
            return Time64(0);
        return ToStartOfSecondImpl::execute(time64, scale_multiplier, time_zone);
    }

    static UInt32 execute(UInt32, const DateLUTImpl &) { return 0; }
    static UInt32 execute(Int32, const DateLUTImpl &) { return 0; }
    static UInt32 execute(Int64, const DateLUTImpl &) { return 0; }
    static UInt32 execute(UInt16, const DateLUTImpl &) { return 0; }

    using FactorTransform = ZeroTransform;
};

struct ToMillisecondImpl
{
    static constexpr auto name = "toMillisecond";
    static constexpr bool supports_date = false;

    static UInt16 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toMillisecond(datetime64, scale_multiplier));
    }

    static UInt16 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toMillisecond(time64, scale_multiplier));
    }

    static UInt16 execute(UInt32, const DateLUTImpl &)
    {
        return 0;
    }
    static UInt16 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt16 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt16 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfSecondFactorImpl;
};

struct ToMicrosecondImpl
{
    static constexpr auto name = "toMicrosecond";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toMicrosecond(datetime64, scale_multiplier));
    }

    static UInt32 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toMicrosecond(time64, scale_multiplier));
    }

    static UInt32 execute(UInt32, const DateLUTImpl &)
    {
        return 0;
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfSecondFactorImpl;
};

struct ToNanosecondImpl
{
    static constexpr auto name = "toNanosecond";
    static constexpr bool supports_date = false;

    static UInt32 execute(const DateTime64 & datetime64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toNanosecond(datetime64, scale_multiplier));
    }

    static UInt32 execute(const Time64 & time64, Int64 scale_multiplier, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toNanosecond(time64, scale_multiplier));
    }

    static UInt32 execute(UInt32, const DateLUTImpl &)
    {
        return 0;
    }
    static UInt32 execute(Int32, const DateLUTImpl &)
    {
        throwDate32IsNotSupported(name);
    }
    static UInt32 execute(Int64, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static UInt32 execute(UInt16, const DateLUTImpl &)
    {
        throwDateIsNotSupported(name);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToStartOfSecondFactorImpl;
};

struct ToISOYearImpl
{
    static constexpr auto name = "toISOYear";
    static UInt16 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOYear(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOYear(time_zone.toDayNum(t));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOYear(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOYear(ExtendedDayNum(d));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOYear(DayNum(d));
    }
    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForISOYear(type, point);
    }

    using FactorTransform = ZeroTransform;
};

struct ToStartOfISOYearImpl
{
    static constexpr auto name = "toStartOfISOYear";

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if (t < 0)
            return 0;
        Int32 day_num = time_zone.toDayNum(t);
        day_num = std::min(day_num, Int32(DATE_LUT_MAX_DAY_NUM));
        const int res = time_zone.toFirstDayNumOfISOYear(ExtendedDayNum(day_num));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfISOYear(time_zone.toDayNum(t));
    }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if (d < 0)
            return 0;
        Int32 safe_day = std::min(d, static_cast<Int32>(DATE_LUT_MAX_DAY_NUM));
        const int res = time_zone.toFirstDayNumOfISOYear(ExtendedDayNum(safe_day));
        return static_cast<UInt16>(std::clamp(res, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfISOYear(DayNum(d));
    }
    static Int64 executeExtendedResult(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfISOYear(time_zone.toDayNum(t));
    }
    static Int32 executeExtendedResult(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toFirstDayNumOfISOYear(ExtendedDayNum(d));
    }

    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForDateRounding(type, point, DateRoundingInterval::ISOYear);
    }

    using FactorTransform = ZeroTransform;
};

struct ToISOWeekImpl
{
    static constexpr auto name = "toISOWeek";
    static UInt8 execute(UInt64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(time_zone.toDayNum(t));
    }
    static UInt8 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(time_zone.toDayNum(t));
    }
    static UInt8 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(time_zone.toDayNum(t));
    }
    static UInt8 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(ExtendedDayNum(d));
    }
    static UInt8 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toISOWeek(DayNum(d));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToISOYearImpl;
};

enum class ResultPrecision : uint8_t
{
    Standard,
    Extended
};

/// Standard precision results (precision_ == ResultPrecision::Standard) potentially lead to overflows when returning values.
/// This mode is used by SQL functions "toRelative*Num()" which cannot easily be changed due to backward compatibility.
/// According to documentation, these functions merely need to compute the time difference to a deterministic, fixed point in the past.
/// As a future TODO, we should fix their behavior in a backwards-compatible way.
/// See https://github.com/ClickHouse/ClickHouse/issues/41977#issuecomment-1267536814.
template <ResultPrecision precision_>
struct ToRelativeYearNumImpl
{
    static constexpr auto name = "toRelativeYearNum";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toYear(t);
        else
            return static_cast<UInt16>(time_zone.toYear(t));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(static_cast<time_t>(t));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toYear(ExtendedDayNum(d));
        else
            return static_cast<UInt16>(time_zone.toYear(ExtendedDayNum(d)));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toYear(DayNum(d));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToYearNumSinceEpochImpl
{
    static constexpr auto name = "toYearNumSinceEpoch";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toYearSinceEpoch(t);
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toYearSinceEpoch(t), 0, std::numeric_limits<UInt16>::max()));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearSinceEpoch(static_cast<time_t>(t));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toYearSinceEpoch(ExtendedDayNum(d));
        else
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toYearSinceEpoch(ExtendedDayNum(d)), 0, std::numeric_limits<UInt16>::max()));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toYearSinceEpoch(DayNum(d));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToRelativeQuarterNumImpl
{
    static constexpr auto name = "toRelativeQuarterNum";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toRelativeQuarterNum(t);
        else
            return static_cast<UInt16>(time_zone.toRelativeQuarterNum(t));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toRelativeQuarterNum(static_cast<time_t>(t)));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toRelativeQuarterNum(ExtendedDayNum(d));
        else
            return static_cast<UInt16>(time_zone.toRelativeQuarterNum(ExtendedDayNum(d)));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toRelativeQuarterNum(DayNum(d)));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToRelativeMonthNumImpl
{
    static constexpr auto name = "toRelativeMonthNum";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toRelativeMonthNum(t);
        else
            return static_cast<UInt16>(time_zone.toRelativeMonthNum(t));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toRelativeMonthNum(static_cast<time_t>(t)));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toRelativeMonthNum(ExtendedDayNum(d));
        else
            return static_cast<UInt16>(time_zone.toRelativeMonthNum(ExtendedDayNum(d)));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toRelativeMonthNum(DayNum(d)));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToMonthNumSinceEpochImpl
{
    static constexpr auto name = "toMonthNumSinceEpoch";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toMonthNumSinceEpoch(t);
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toMonthNumSinceEpoch(t), 0, std::numeric_limits<UInt16>::max()));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toMonthNumSinceEpoch(static_cast<time_t>(t)));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toMonthNumSinceEpoch(ExtendedDayNum(d));
        else
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toMonthNumSinceEpoch(ExtendedDayNum(d)), 0, std::numeric_limits<UInt16>::max()));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toMonthNumSinceEpoch(DayNum(d)));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToRelativeWeekNumImpl
{
    static constexpr auto name = "toRelativeWeekNum";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toRelativeWeekNum(t);
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toRelativeWeekNum(t), 0, std::numeric_limits<UInt16>::max()));
    }
    static UInt16 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toRelativeWeekNum(static_cast<time_t>(t)));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return time_zone.toRelativeWeekNum(ExtendedDayNum(d));
        else
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toRelativeWeekNum(ExtendedDayNum(d)), 0, std::numeric_limits<UInt16>::max()));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt16>(time_zone.toRelativeWeekNum(DayNum(d)));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToRelativeDayNumImpl
{
    static constexpr auto name = "toRelativeDayNum";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toDayNum(t));
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt16>(std::clamp<Int64>(time_zone.toDayNum(t), 0, std::numeric_limits<UInt16>::max()));
    }
    static auto execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toDayNum(static_cast<time_t>(t)));
        else
            return static_cast<UInt16>(time_zone.toDayNum(static_cast<time_t>(t)));
    }
    static auto execute(Int32 d, const DateLUTImpl &)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int32>(static_cast<ExtendedDayNum>(d));
        else
            return static_cast<UInt16>(std::clamp<Int64>(d, 0, DATE_LUT_MAX_DAY_NUM));
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl &)
    {
        return static_cast<DayNum>(d);
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

/// Factor transform for `toRelativeHourNum`. `DateLUTImpl::toRelativeHourNum` uses different formulas
/// for times before and after the Unix epoch in whole-hour time zones (the pre-epoch values are shifted
/// by +24 hours, so `1969-12-31 23:00:00 UTC` gives 23 and `1970-01-01 00:00:00 UTC` gives 0).
/// The values are kept for compatibility, because they are stored in existing partition and sorting keys,
/// but the function is monotonic only on each side of the epoch, not on a range that crosses it.
/// In time zones with a fractional-hour offset the same formula is used on both sides, and the function
/// is monotonic everywhere, so the factor is constant there.
struct ToRelativeHourNumEpochSideTransform
{
    static constexpr auto name = "ToRelativeHourNumEpochSide";
    /// The factor never decreases with time, so an unbounded side of a range can be replaced
    /// by the end of the domain of the argument type.
    static constexpr bool is_non_decreasing = true;

    static bool hasEpochDiscontinuity(const DateLUTImpl & time_zone)
    {
        return time_zone.toRelativeHourNum(static_cast<DateLUTImpl::Time>(-1)) > time_zone.toRelativeHourNum(static_cast<DateLUTImpl::Time>(0));
    }

    /// For a date the function takes its value at the start of the day, so it sees only the starts of days
    /// and decreases across the epoch only if the last day starting before the epoch gives a greater value
    /// than the first day starting at or after it. This is the case in time zones west of UTC,
    /// but not in UTC or east of it, where the jump is at most as large as the gap between the starts of the days.
    /// `min_day` is the first day of the domain of the argument type.
    static bool hasDateEpochDiscontinuity(const DateLUTImpl & time_zone, Int64 min_day)
    {
        if (!hasEpochDiscontinuity(time_zone))
            return false;

        Int64 first_day_after_epoch = static_cast<Int64>(time_zone.toDayNum(static_cast<DateLUTImpl::Time>(0)));
        if (time_zone.toDate(ExtendedDayNum(static_cast<Int32>(first_day_after_epoch))) < 0)
            ++first_day_after_epoch;
        const Int64 last_day_before_epoch = first_day_after_epoch - 1;
        if (last_day_before_epoch < min_day)
            return false;

        /// The same clamping as in `ToRelativeHourNumImpl`.
        auto value = [&](Int64 day)
        {
            return std::max<Int64>(0, time_zone.toRelativeHourNum(ExtendedDayNum(static_cast<Int32>(day))));
        };
        return value(last_day_before_epoch) > value(first_day_after_epoch);
    }

    static UInt16 execute(Int64 t, const DateLUTImpl & time_zone) { return t >= 0 || !hasEpochDiscontinuity(time_zone); }
    static UInt16 execute(UInt32, const DateLUTImpl &) { return 1; }
    static UInt16 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toDate(ExtendedDayNum(d)) >= 0 || !hasDateEpochDiscontinuity(time_zone, -DAYNUM_OFFSET_EPOCH);
    }
    static UInt16 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toDate(ExtendedDayNum(d)) >= 0 || !hasDateEpochDiscontinuity(time_zone, 0);
    }
};

template <ResultPrecision precision_>
struct ToRelativeHourNumImpl
{
    static constexpr auto name = "toRelativeHourNum";

    ALWAYS_INLINE static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toStableRelativeHourNum(t));
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.toRelativeHourNum(t), 0, std::numeric_limits<UInt32>::max()));
    }
    ALWAYS_INLINE static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<UInt32>(time_zone.toStableRelativeHourNum(static_cast<DateLUTImpl::Time>(t)));
        else
            return static_cast<UInt32>(time_zone.toRelativeHourNum(static_cast<DateLUTImpl::Time>(t)));
    }
    ALWAYS_INLINE static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toStableRelativeHourNum(ExtendedDayNum(d)));
        else
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.toRelativeHourNum(ExtendedDayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    ALWAYS_INLINE static auto execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toStableRelativeHourNum(DayNum(d)));
        else
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.toRelativeHourNum(DayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToRelativeHourNumEpochSideTransform;
};

template <ResultPrecision precision_>
struct ToRelativeMinuteNumImpl
{
    static constexpr auto name = "toRelativeMinuteNum";

    static auto execute(Int64 t, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toRelativeMinuteNum(t));
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.toRelativeMinuteNum(t), 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.toRelativeMinuteNum(static_cast<DateLUTImpl::Time>(t)));
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toRelativeMinuteNum(ExtendedDayNum(d)));
        else
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.toRelativeMinuteNum(ExtendedDayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static auto execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.toRelativeMinuteNum(DayNum(d)));
        else
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.toRelativeMinuteNum(DayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <ResultPrecision precision_>
struct ToRelativeSecondNumImpl
{
    static constexpr auto name = "toRelativeSecondNum";

    static auto execute(Int64 t, const DateLUTImpl &)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return t;
        else
            /// Clamped: see ToStartOfDayImpl.
            return static_cast<UInt32>(std::clamp<Int64>(t, 0, std::numeric_limits<UInt32>::max()));
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl &)
    {
        return t;
    }
    static auto execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.fromDayNum(ExtendedDayNum(d)));
        else
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.fromDayNum(ExtendedDayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static auto execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        if constexpr (precision_ == ResultPrecision::Extended)
            return static_cast<Int64>(time_zone.fromDayNum(ExtendedDayNum(d)));
        else
            /// Clamped: a Date past 2106-02-07 exceeds UInt32 seconds.
            return static_cast<UInt32>(std::clamp<Int64>(time_zone.fromDayNum(DayNum(d)), 0, std::numeric_limits<UInt32>::max()));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ZeroTransform;
};

template <Int64 scale_multiplier>
struct ToRelativeSubsecondNumImpl
{
    static constexpr auto name = "toRelativeSubsecondNumImpl";

    static Int64 execute(const DateTime64 & t, const DateTime64::NativeType scale, const DateLUTImpl &)
    {
        static_assert(
            scale_multiplier == millisecond_multiplier || scale_multiplier == microsecond_multiplier || scale_multiplier == nanosecond_multiplier);
        if (scale == scale_multiplier)
            return t.value;
        if (scale > scale_multiplier)
            return wholeSecondsRoundedDown(t.value, scale / scale_multiplier);
        return common::mulIgnoreOverflow(t.value, scale_multiplier / scale);
    }
    static Int64 execute(const Time64 &, const Time64::NativeType, const DateLUTImpl &)
    {
        throwTimeIsNotSupported(name);
    }
    static Int64 execute(UInt32 t, const DateLUTImpl &)
    {
        return common::mulIgnoreOverflow(static_cast<Int64>(t), scale_multiplier);
    }
    static Int64 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return common::mulIgnoreOverflow(static_cast<Int64>(time_zone.fromDayNum(ExtendedDayNum(d))), scale_multiplier);
    }
    static Int64 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return common::mulIgnoreOverflow(static_cast<Int64>(time_zone.fromDayNum(ExtendedDayNum(d))), scale_multiplier);
    }

    using FactorTransform = ZeroTransform;
};

struct ToYYYYMMImpl
{
    static constexpr auto name = "toYYYYMM";

    static UInt32 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMM(t);
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMM(t);
    }
    static UInt32 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMM(ExtendedDayNum(d));
    }
    static UInt32 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMM(DayNum(d));
    }
    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        if (point.getType() != Field::Types::UInt64) return nullptr;

        auto year_month = point.safeGet<UInt64>();
        auto year = year_month / 100;
        auto month = year_month % 100;

        /// The month DATE_LUT_MAX_REPRESENTABLE_YEAR-12 is excluded because the exclusive upper endpoint of its
        /// preimage would be the first moment of the next month, which is not representable.
        if (year > DATE_LUT_MAX_REPRESENTABLE_YEAR || month < 1 || month > 12 || (year == DATE_LUT_MAX_REPRESENTABLE_YEAR && month == 12))
            return nullptr;

        if (!isDateOrDate32(type) && !isDateTime(type) && !isDateTime64(type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of function {}. Should be Date, Date32, DateTime or DateTime64",
                type.getName(),
                name);

        const DateLUTImpl & calendar = DateLUT::instance("UTC");
        const auto start_day = calendar.makeDayNum(static_cast<Int16>(year), static_cast<UInt8>(month), 1);
        const auto end_day = calendar.addMonths(start_day, 1);
        return makeCivilPeriodPreimage(type, start_day, end_day);
    }

    using FactorTransform = ZeroTransform;
};

struct ToYYYYMMDDImpl
{
    static constexpr auto name = "toYYYYMMDD";

    static UInt32 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMMDD(t);
    }
    static UInt32 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMMDD(t);
    }
    static UInt32 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMMDD(ExtendedDayNum(d));
    }
    static UInt32 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMMDD(DayNum(d));
    }
    static constexpr bool hasPreimage() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        return getPreimageForYYYYMMDD(type, point);
    }

    using FactorTransform = ZeroTransform;
};

struct ToYYYYMMDDhhmmssImpl
{
    static constexpr auto name = "toYYYYMMDDhhmmss";

    static UInt64 execute(Int64 t, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMMDDhhmmss(t);
    }
    static UInt64 execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        /// A `DateTime` is a `UInt32`, so it is never outside the lookup table.
        return time_zone.toNumYYYYMMDDhhmmss<false>(t);
    }
    static UInt64 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return time_zone.toNumYYYYMMDDhhmmss(time_zone.toDate(ExtendedDayNum(d)));
    }
    static UInt64 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        /// `toDate` of a `DayNum` is a start-of-day timestamp read out of the lookup table.
        return time_zone.toNumYYYYMMDDhhmmss<false>(time_zone.toDate(DayNum(d)));
    }
    static constexpr bool hasPreimage() { return false; }

    using FactorTransform = ToYYYYMMDDhhmmssFactorImpl;
};

struct DateTimeComponentsWithFractionalPart : public DateLUTImpl::DateTimeComponents
{
    UInt16  millisecond{};
    UInt16  microsecond{};
    UInt16  nanosecond{};
};

struct ToDateTimeComponentsImpl
{
    static constexpr auto name = "toDateTimeComponents";

    static DateTimeComponentsWithFractionalPart execute(const DateTime64 & t, const DateTime64::NativeType scale_multiplier, const DateLUTImpl & time_zone)
    {
        auto components = DecimalUtils::splitWithScaleMultiplier(t, scale_multiplier);

        if (t.value < 0 && components.fractional)
        {
            components.fractional = scale_multiplier + (components.whole ? Int64(-1) : Int64(1)) * components.fractional;
            --components.whole;
        }

        /// In nanoseconds, so that the components of values with different scales can be compared.
        const Int64 fractional = components.fractional * (nanosecond_multiplier / scale_multiplier);
        UInt16 millisecond = static_cast<UInt16>(fractional / 1'000'000);
        UInt16 microsecond = static_cast<UInt16>(fractional / 1000 % 1000);
        UInt16 nanosecond = static_cast<UInt16>(fractional % 1000);

        return DateTimeComponentsWithFractionalPart{time_zone.toDateTimeComponents(components.whole), millisecond, microsecond, nanosecond};
    }
    static DateTimeComponentsWithFractionalPart execute(UInt32 t, const DateLUTImpl & time_zone)
    {
        return DateTimeComponentsWithFractionalPart{time_zone.toDateTimeComponents(static_cast<DateLUTImpl::Time>(t)), 0, 0, 0};
    }
    static DateTimeComponentsWithFractionalPart execute(Int32 d, const DateLUTImpl & time_zone)
    {
        return DateTimeComponentsWithFractionalPart{time_zone.toDateTimeComponents(ExtendedDayNum(d)), 0, 0, 0};
    }
    static DateTimeComponentsWithFractionalPart execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        return DateTimeComponentsWithFractionalPart{time_zone.toDateTimeComponents(DayNum(d)), 0, 0, 0};
    }

    using FactorTransform = ZeroTransform;
};

struct DateTimeAccurateConvertStrategyAdditions {};
struct DateTimeAccurateOrNullConvertStrategyAdditions {};

/// The same for `Decimal`, `DateTime64` and `Time64` results, which also need the scale of the result.
struct AccurateConvertStrategyAdditions
{
    UInt32 scale { 0 };
};

struct AccurateOrNullConvertStrategyAdditions
{
    UInt32 scale { 0 };
};

/// Which values under the NULLs of the source of a conversion its transform must not see.
enum class SourceNullsCheck : uint8_t
{
    None,
    /// Every value: the transform of any value may throw, even of zero in a time zone west of UTC.
    All,
    /// A non-finite float: outside the `throw` overflow mode, it is the only value a transform rejects.
    NonFinite,
};

template <typename FromType, typename ToType, typename Transform, bool is_extended_result = false, typename Additions = void *>
struct Transformer
{
    /// `source_nulls_check`: which values under the NULLs of `source_null_map` the transform does not see.
    template <SourceNullsCheck source_nulls_check = SourceNullsCheck::None, typename FromTypeVector, typename ToTypeVector>
    static void vector(const FromTypeVector & vec_from, ToTypeVector & vec_to, const DateLUTImpl & time_zone, const Transform & transform,
        ColumnUInt8::Container * vec_null_map_to, size_t input_rows_count, const UInt8 * source_null_map = nullptr)
    {
        using ValueType = typename ToTypeVector::value_type;
        vec_to.resize(input_rows_count);

        if constexpr (
            std::is_same_v<FromType, DataTypeDateTime> &&
            std::is_same_v<ToType, DataTypeNumber<UInt32>> &&
            std::is_same_v<Transform, ToRelativeHourNumImpl<ResultPrecision::Standard>> &&
            !is_extended_result
        )
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                vec_to[i] = transform.execute(vec_from[i], time_zone);
            }

            return;
        }

        using FromValueType = typename FromTypeVector::value_type;

        /// The representable window of a `DateTime64` / `Time64` result, for the accurate casts from a numeric
        /// source: the transform below silently clamps an out-of-range source to that window, which is exactly
        /// what an accurate cast must reject instead. An integer source is a count of whole seconds, while a
        /// floating-point one also carries a sub-second fraction and is therefore checked in the tick domain -
        /// `999:59:59.5` is a good `Time64(1)` value even though `999:59:60` is not a good number of seconds.
        [[maybe_unused]] Int64 whole_seconds_lower_bound = 0;
        [[maybe_unused]] Int64 whole_seconds_upper_bound = 0;
        /// A `BFloat16` source is checked in `Float32`, the carrier the transform computes in: every `BFloat16`
        /// value is exact there, while the 8-bit mantissa of the source could not even hold the scale multiplier.
        using FloatCheckType = std::conditional_t<std::is_same_v<FromValueType, BFloat16>, Float32, FromValueType>;
        [[maybe_unused]] FloatCheckType ticks_lower_bound {};
        [[maybe_unused]] FloatCheckType ticks_upper_bound {};
        /// A `Date32` day is not always representable as a high-precision `DateTime64` - a scale-9 one ends at
        /// `2262-04-11` - and the transform below would clamp it, so an accurate cast needs this window too.
        [[maybe_unused]] Int32 day_num_lower_bound = 0;
        [[maybe_unused]] Int32 day_num_upper_bound = 0;
        if constexpr (std::is_same_v<FromType, DataTypeDate32> && std::is_same_v<ToType, DataTypeDateTime64>
            && is_any_of<Additions, AccurateConvertStrategyAdditions, AccurateOrNullConvertStrategyAdditions>)
        {
            std::tie(day_num_lower_bound, day_num_upper_bound) = getDateTime64DayNumRange(transform.scale_multiplier, time_zone);
        }
        if constexpr (is_any_of<ToType, DataTypeDateTime64, DataTypeTime64>
            && is_any_of<Additions, AccurateConvertStrategyAdditions, AccurateOrNullConvertStrategyAdditions>)
        {
            if constexpr (std::is_same_v<ToType, DataTypeTime64>)
            {
                whole_seconds_lower_bound = -static_cast<Int64>(MAX_TIME_TIMESTAMP);
                whole_seconds_upper_bound = MAX_TIME_TIMESTAMP;
            }
            else
            {
                /// The bounds depend on the scale, because the ticks are stored in an `Int64`.
                whole_seconds_lower_bound = minWholeSecondsForDateTime64(transform.scale_multiplier);
                whole_seconds_upper_bound = maxWholeSecondsForDateTime64(transform.scale_multiplier);
            }

            if constexpr (is_floating_point<FromValueType>)
            {
                /// The bounds of the transform itself, so that the accurate cast accepts exactly the values the
                /// transform represents without clamping - including a fraction of the last representable second.
                ticks_lower_bound = transform.min_ticks_in_source_domain;
                ticks_upper_bound = transform.max_ticks_in_source_domain;
            }
        }

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if constexpr (source_nulls_check == SourceNullsCheck::All)
            {
                if (source_null_map[i])
                {
                    vec_to[i] = ValueType{};
                    continue;
                }
            }
            else if constexpr (source_nulls_check == SourceNullsCheck::NonFinite && is_floating_point<FromValueType>)
            {
                /// Not reading the null map for the other values saves memory bandwidth.
                if (!isFinite(vec_from[i])) [[unlikely]]
                {
                    if (source_null_map[i])
                    {
                        vec_to[i] = ValueType{};
                        continue;
                    }
                }
            }

            if constexpr (is_any_of<ToType, DataTypeDateTime64, DataTypeTime64>)
            {
                if constexpr (is_any_of<Additions, AccurateConvertStrategyAdditions, AccurateOrNullConvertStrategyAdditions>)
                {
                    bool is_valid_input = false;
                    if constexpr (std::is_same_v<FromType, DataTypeDate32>)
                        is_valid_input = vec_from[i] >= day_num_lower_bound && vec_from[i] <= day_num_upper_bound;
                    else if constexpr (is_floating_point<FromValueType>)
                    {
                        /// Every comparison with a NaN is false, so a NaN is rejected as well.
                        const FloatCheckType ticks = static_cast<FloatCheckType>(vec_from[i]) * static_cast<FloatCheckType>(transform.scale_multiplier);
                        is_valid_input = ticks >= ticks_lower_bound && ticks <= ticks_upper_bound;
                    }
                    else if constexpr (is_signed_v<FromValueType>)
                        is_valid_input = vec_from[i] >= whole_seconds_lower_bound && vec_from[i] <= whole_seconds_upper_bound;
                    else
                        is_valid_input = vec_from[i] <= static_cast<UInt64>(whole_seconds_upper_bound);

                    if (!is_valid_input)
                    {
                        if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                        {
                            vec_to[i] = 0;
                            (*vec_null_map_to)[i] = true;
                            continue;
                        }
                        else
                        {
                            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}",
                                static_cast<double>(vec_from[i]), ToType::family_name);
                        }
                    }
                }
            }
            else if constexpr (is_any_of<ToType, DataTypeDate, DataTypeDate32, DataTypeDateTime, DataTypeTime>)
            {
                if constexpr (is_any_of<Additions, DateTimeAccurateConvertStrategyAdditions, DateTimeAccurateOrNullConvertStrategyAdditions>)
                {
                    bool is_valid_input = false;
                    if constexpr (std::is_same_v<FromType, DataTypeTime64> || std::is_same_v<FromType, DataTypeTime>)
                    {
                        /// `Time` and `Time64` are timezone-unaware counts of seconds of a clock reading
                        /// (scaled, for `Time64`). Widening an exact `Time` value to `Time64(0)` must not
                        /// change the outcome of an accurate cast, so both share the same checks.
                        Int64 seconds = 0;
                        bool has_whole_seconds = true;

                        if constexpr (std::is_same_v<FromType, DataTypeTime64>)
                        {
                            const Int64 scale_multiplier = transform.getScaleMultiplier();
                            const Int64 value = vec_from[i].value;

                            /// `Time64` is a scaled integer. An accurate conversion to a whole-second type
                            /// must not discard a fractional part before applying the target range check.
                            has_whole_seconds = value % scale_multiplier == 0;
                            seconds = value / scale_multiplier;
                        }
                        else
                        {
                            seconds = static_cast<Int64>(vec_from[i]);
                        }

                        if (has_whole_seconds)
                        {
                            if constexpr (std::is_same_v<ToType, DataTypeTime>)
                                is_valid_input = seconds >= -MAX_TIME_TIMESTAMP && seconds <= MAX_TIME_TIMESTAMP;
                            else if constexpr (std::is_same_v<ToType, DataTypeDate>)
                                is_valid_input = seconds >= 0 && seconds <= static_cast<Int64>(0xFFFFFFFFL)
                                    && seconds % DATE_SECONDS_PER_DAY == 0;
                            else if constexpr (std::is_same_v<ToType, DataTypeDate32>)
                                is_valid_input = seconds >= static_cast<Int64>(DATE_LUT_MIN_EXTEND_DAY_NUM) * DATE_SECONDS_PER_DAY
                                    && seconds <= MAX_DATE32_TIMESTAMP && seconds % DATE_SECONDS_PER_DAY == 0;
                            else
                                is_valid_input = seconds >= 0 && seconds <= static_cast<Int64>(0xFFFFFFFFL);
                        }
                    }
                    else if constexpr ((std::is_same_v<ToType, DataTypeDateTime> && is_any_of<FromType, DataTypeDate, DataTypeDate32, DataTypeDateTime64>)
                        || (std::is_same_v<ToType, DataTypeDate> && is_any_of<FromType, DataTypeDate32, DataTypeDateTime, DataTypeDateTime64>))
                    {
                        /// The start of the day, or the day of the whole seconds, in `time_zone` must lie in the target's range.
                        if constexpr (std::is_same_v<ToType, DataTypeDateTime>)
                        {
                            Int64 seconds = 0;
                            if constexpr (std::is_same_v<FromType, DataTypeDateTime64>)
                                seconds = wholeSecondsRoundedDown(vec_from[i].value, transform.getScaleMultiplier());
                            else
                                seconds = time_zone.fromDayNum(ExtendedDayNum(static_cast<Int32>(vec_from[i])));
                            is_valid_input = seconds >= 0 && seconds <= static_cast<Int64>(MAX_DATETIME_TIMESTAMP);
                        }
                        else
                        {
                            Int64 day = 0;
                            if constexpr (std::is_same_v<FromType, DataTypeDate32>)
                                day = vec_from[i];
                            else if constexpr (std::is_same_v<FromType, DataTypeDateTime>)
                                day = time_zone.toDayNum(static_cast<Int64>(vec_from[i]));
                            else
                                day = time_zone.toDayNum(wholeSecondsRoundedDown(vec_from[i].value, transform.getScaleMultiplier()));
                            is_valid_input = day >= 0 && day <= DATE_LUT_MAX_DAY_NUM;
                        }
                    }
                    else if constexpr (std::is_same_v<ToType, DataTypeTime>)
                    {
                        /// `Time` is a signed count of seconds of a clock reading within
                        /// `[-MAX_TIME_TIMESTAMP, MAX_TIME_TIMESTAMP]`, so it cannot share the unsigned `DateTime`
                        /// window: negative numeric inputs are meaningful and preserved for `Time`, while values
                        /// above its own maximum are not representable and would be silently saturated by the
                        /// transform below, which is exactly what the accurate cast must reject.
                        if constexpr (is_floating_point<FromValueType>)
                        {
                            /// `Float64` represents every `BFloat16` and `Float32` value and `MAX_TIME_TIMESTAMP`
                            /// exactly. Every comparison with a NaN is false, so a NaN is rejected as well.
                            /// A non-integral value cannot be represented and would be truncated by the
                            /// transform below, so the accurate cast must reject it too.
                            const Float64 value = static_cast<Float64>(vec_from[i]);
                            is_valid_input = value >= -static_cast<Float64>(MAX_TIME_TIMESTAMP)
                                && value <= static_cast<Float64>(MAX_TIME_TIMESTAMP)
                                && value == std::trunc(value);
                        }
                        else if constexpr (is_signed_v<FromValueType>)
                            is_valid_input = vec_from[i] >= -MAX_TIME_TIMESTAMP && vec_from[i] <= MAX_TIME_TIMESTAMP;
                        else
                            is_valid_input = vec_from[i] <= static_cast<UInt64>(MAX_TIME_TIMESTAMP);
                    }
                    else if constexpr (std::is_same_v<ToType, DataTypeDate32>)
                    {
                        /// `Date32` spans `[0000-01-01, 9999-12-31]`, and a numeric source is read either as an
                        /// extended day number or as a unix timestamp, so its representable window is
                        /// `[DATE_LUT_MIN_EXTEND_DAY_NUM, MAX_DATE32_TIMESTAMP]`. Anything outside is silently
                        /// clamped by the transform below, which is exactly what the accurate cast must reject.
                        static constexpr Int64 lower_bound = DATE_LUT_MIN_EXTEND_DAY_NUM;
                        if constexpr (is_floating_point<FromValueType>)
                        {
                            /// `Float64` represents every `BFloat16` and `Float32` value and both bounds exactly.
                            /// Every comparison with a NaN is false, so a NaN is rejected as well.
                            /// A non-integral value cannot be represented and would be truncated by the
                            /// transform below, so the accurate cast must reject it too.
                            const Float64 value = static_cast<Float64>(vec_from[i]);
                            is_valid_input = value >= static_cast<Float64>(lower_bound)
                                && value <= static_cast<Float64>(MAX_DATE32_TIMESTAMP)
                                && value == std::trunc(value);
                        }
                        else if constexpr (is_signed_v<FromValueType>)
                            is_valid_input = vec_from[i] >= lower_bound && vec_from[i] <= MAX_DATE32_TIMESTAMP;
                        else
                            is_valid_input = vec_from[i] <= static_cast<UInt64>(MAX_DATE32_TIMESTAMP);
                    }
                    else
                    {
                        if constexpr (is_floating_point<FromValueType>)
                        {
                            /// `Float64` represents every `BFloat16` and `Float32` value and the upper bound
                            /// exactly. Every comparison with a NaN is false, so a NaN is rejected as well.
                            /// A non-integral value cannot be represented and would be truncated by the
                            /// transform below, so the accurate cast must reject it too.
                            const Float64 value = static_cast<Float64>(vec_from[i]);
                            is_valid_input = value >= 0 && value <= static_cast<Float64>(0xFFFFFFFFL)
                                && value == std::trunc(value);
                        }
                        else
                            is_valid_input = vec_from[i] >= 0 && vec_from[i] <= static_cast<Int64>(0xFFFFFFFFL);
                    }
                    if (!is_valid_input)
                    {
                        if constexpr (std::is_same_v<Additions, DateTimeAccurateOrNullConvertStrategyAdditions>)
                        {
                            vec_to[i] = 0;
                            (*vec_null_map_to)[i] = true;
                            continue;
                        }
                        else
                        {
                            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}",
                                static_cast<double>(vec_from[i]), ToType::family_name);
                        }
                    }
                }
            }

            if constexpr (is_extended_result)
                vec_to[i] = static_cast<ValueType>(transform.executeExtendedResult(vec_from[i], time_zone));
            else
                vec_to[i] = static_cast<ValueType>(transform.execute(vec_from[i], time_zone));
        }
    }
};

template <typename FromDataType, typename ToDataType, typename Transform, bool is_extended_result = false>
struct DateTimeTransformImpl
{
    template <typename Additions = void *, SourceNullsCheck source_nulls_check = SourceNullsCheck::None>
    static ColumnPtr execute(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, const Transform & transform = {},
        const UInt8 * source_null_map = nullptr)
    {
        /// With `source_nulls_check`, a conversion can pass the null map of its source, and the transform does not see those values under the NULLs.
        using Op = Transformer<FromDataType, ToDataType, Transform, is_extended_result, Additions>;


        const ColumnPtr source_col = arguments[0].column;
        if (const auto * sources = checkAndGetColumn<typename FromDataType::ColumnType>(source_col.get()))
        {
            ColumnUInt8::MutablePtr col_null_map_to;
            ColumnUInt8::Container * vec_null_map_to [[maybe_unused]] = nullptr;
            if constexpr (is_any_of<Additions, DateTimeAccurateOrNullConvertStrategyAdditions, AccurateOrNullConvertStrategyAdditions>)
            {
                col_null_map_to = ColumnUInt8::create(sources->getData().size(), false);
                vec_null_map_to = &col_null_map_to->getData();
            }

            auto mutable_result_col = result_type->createColumn();
            auto * col_to = assert_cast<typename ToDataType::ColumnType *>(mutable_result_col.get());

            WhichDataType result_data_type(result_type);
            if (result_data_type.isDateTime() || result_data_type.isDateTime64())
            {
                const auto & time_zone = dynamic_cast<const TimezoneMixin &>(*result_type).getTimeZone();
                if (source_nulls_check != SourceNullsCheck::None && source_null_map)
                    Op::template vector<source_nulls_check>(sources->getData(), col_to->getData(), time_zone, transform, vec_null_map_to, input_rows_count, source_null_map);
                else
                    Op::vector(sources->getData(), col_to->getData(), time_zone, transform, vec_null_map_to, input_rows_count);
            }
            else if (result_data_type.isTime() || result_data_type.isTime64())
            {
                const IDataType * from_type = arguments[0].type.get();
                WhichDataType from_data_type(from_type);
                const DateLUTImpl * tz_ptr = &DateLUT::instance();
                if (from_data_type.isDateTime() || from_data_type.isDateTime64())
                {
                    const auto & tz_mixin = dynamic_cast<const TimezoneMixin &>(*from_type);
                    if (tz_mixin.hasExplicitTimeZone())
                        tz_ptr = &tz_mixin.getTimeZone();
                }
                const DateLUTImpl & tz = *tz_ptr;
                if (source_nulls_check != SourceNullsCheck::None && source_null_map)
                    Op::template vector<source_nulls_check>(sources->getData(), col_to->getData(), tz, transform, vec_null_map_to, input_rows_count, source_null_map);
                else
                    Op::vector(sources->getData(), col_to->getData(), tz, transform, vec_null_map_to, input_rows_count);
            }
            else
            {
                size_t time_zone_argument_position = 1;
                if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>)
                    time_zone_argument_position = 2;

                const DateLUTImpl & time_zone = extractTimeZoneFromFunctionArguments(arguments, time_zone_argument_position, 0);
                if (source_nulls_check != SourceNullsCheck::None && source_null_map)
                    Op::template vector<source_nulls_check>(sources->getData(), col_to->getData(), time_zone, transform, vec_null_map_to, input_rows_count, source_null_map);
                else
                    Op::vector(sources->getData(), col_to->getData(), time_zone, transform, vec_null_map_to, input_rows_count);
            }

            if constexpr (is_any_of<Additions, DateTimeAccurateOrNullConvertStrategyAdditions, AccurateOrNullConvertStrategyAdditions>)
            {
                if (vec_null_map_to)
                    return ColumnNullable::create(std::move(mutable_result_col), std::move(col_null_map_to));
            }

            return mutable_result_col;
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of first argument of function {}",
            arguments[0].column->getName(),
            Transform::name);
    }
};

}
