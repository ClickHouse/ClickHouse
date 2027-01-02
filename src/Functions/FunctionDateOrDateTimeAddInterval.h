#pragma once
#include <base/arithmeticOverflow.h>
#include <type_traits>
#include <Core/DecimalFunctions.h>
#include <Common/DateLUTImpl.h>

#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>

#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>

#include <IO/ReadBufferFromString.h>
#include <IO/parseDateTimeBestEffort.h>
#include <base/sanitizer_defs.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Rescale a whole-seconds calendar result back into DateTime64/Time64 ticks: whole * multiplier + rem.
/// The calendar helpers (addDays/addWeeks/addMonths/addQuarters/addYears) can legitimately clamp `whole`
/// to the DateLUT boundary (e.g. 9999-12-31), but for scale >= 8 that clamped value times the scale
/// multiplier no longer fits in Int64 (253402214400 * 10^8 already exceeds Int64::max). WITH FILL passes
/// deltas from the whole Int64 range, so this must be well-defined: compute in the UInt64 domain, which
/// wraps by construction, and cast back. Bit-identical to the signed form for any in-range result.
inline Int64 NO_SANITIZE_UNSIGNED_OVERFLOW rescaleWholeToTicks(Int64 whole, Int64 multiplier, Int64 rem)
{
    return static_cast<Int64>(static_cast<UInt64>(whole) * static_cast<UInt64>(multiplier) + static_cast<UInt64>(rem));
}

/// Split DateTime64/Time64 ticks into whole seconds and the remainder, truncating like `std::div`.
/// `std::div` is an out-of-line libc call (`ldiv`/`lldiv`) on every element, while `/` and `%` on the
/// same operands compile to a single inline division.
struct TicksDivResult
{
    Int64 quot;
    Int64 rem;
};

ALWAYS_INLINE inline TicksDivResult divTicks(Int64 ticks, Int64 multiplier)
{
    return {ticks / multiplier, ticks % multiplier};
}

/// Like `divTicks`, but rounds the whole seconds towards negative infinity, so the remainder is never negative,
/// as for `DateTime64` everywhere else: a value before the epoch with a fractional part stays in its own second.
ALWAYS_INLINE inline TicksDivResult divTicksRoundingDown(Int64 ticks, Int64 multiplier)
{
    auto res = divTicks(ticks, multiplier);
    if (res.rem < 0)
    {
        --res.quot;
        res.rem += multiplier;
    }
    return res;
}

/// Type of first argument of 'execute' function overload defines what INPUT DataType it is used for.
/// Return type defines what is the OUTPUT (return) type of the CH function.
/// Corresponding types:
///  - UInt16     => DataTypeDate
///  - UInt32     => DataTypeDateTime
///  - Int32      => DataTypeDate32
///  - DateTime64 => DataTypeDateTime64
///  - Int8       => error
/// Please note that INPUT and OUTPUT types may differ, e.g.:
///  - 'AddSecondsImpl::execute(UInt32, ...) -> UInt32' is available to the ClickHouse users as 'addSeconds(DateTime, ...) -> DateTime'
///  - 'AddSecondsImpl::execute(UInt16, ...) -> UInt32' is available to the ClickHouse users as 'addSeconds(Date, ...) -> DateTime'

struct AddNanosecondsImpl
{
    static constexpr auto name = "addNanoseconds";

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<DateTime64>(9 - scale);
        return DateTime64(DecimalUtils::multiplyAdd(t.value, multiplier, delta));
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<Time64>(9 - scale);
        return Time64(DecimalUtils::multiplyAdd(t.value, multiplier, delta));
    }
    static NO_SANITIZE_UNDEFINED DateTime64 execute(UInt32 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<DateTime64>(9);
        return DateTime64(DecimalUtils::multiplyAdd(static_cast<Int64>(t), multiplier, delta));
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(UInt16, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addNanoseconds() cannot be used with Date");
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addNanoseconds() cannot be used with Date32");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addNanoseconds() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addNanoseconds() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddMicrosecondsImpl
{
    static constexpr auto name = "addMicroseconds";

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<DateTime64>(std::abs(6 - scale));
        return DateTime64(scale <= 6
            ? DecimalUtils::multiplyAdd(t.value, multiplier, delta)
            : DecimalUtils::multiplyAdd(delta, multiplier, t.value));
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<Time64>(std::abs(6 - scale));
        return Time64(scale <= 6
            ? DecimalUtils::multiplyAdd(t.value, multiplier, delta)
            : DecimalUtils::multiplyAdd(delta, multiplier, t.value));
    }
    static NO_SANITIZE_UNDEFINED DateTime64 execute(UInt32 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<DateTime64>(6);
        return DateTime64(DecimalUtils::multiplyAdd(static_cast<Int64>(t), multiplier, delta));
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(UInt16, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMicroseconds() cannot be used with Date");
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMicroseconds() cannot be used with Date32");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMicroseconds() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMicroseconds() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddMillisecondsImpl
{
    static constexpr auto name = "addMilliseconds";

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<DateTime64>(std::abs(3 - scale));
        return DateTime64(scale <= 3
            ? DecimalUtils::multiplyAdd(t.value, multiplier, delta)
            : DecimalUtils::multiplyAdd(delta, multiplier, t.value));
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<Time64>(std::abs(3 - scale));
        return Time64(scale <= 3
            ? DecimalUtils::multiplyAdd(t.value, multiplier, delta)
            : DecimalUtils::multiplyAdd(delta, multiplier, t.value));
    }
    static NO_SANITIZE_UNDEFINED DateTime64 execute(UInt32 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        Int64 multiplier = DecimalUtils::scaleMultiplier<DateTime64>(3);
        return DateTime64(DecimalUtils::multiplyAdd(static_cast<Int64>(t), multiplier, delta));
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(UInt16, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMilliseconds() cannot be used with Date");
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMilliseconds() cannot be used with Date32");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMilliseconds() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMilliseconds() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddSecondsImpl
{
    static constexpr auto name = "addSeconds";

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        return DateTime64(DecimalUtils::multiplyAdd(delta, DecimalUtils::scaleMultiplier<DateTime64>(scale), t.value));
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        return DateTime64(DecimalUtils::multiplyAdd(delta, DecimalUtils::scaleMultiplier<Time64>(scale), t.value));
    }
    /// Compute in the UInt64 domain so an out-of-range delta wraps by construction instead of hitting
    /// signed overflow, which is UB even under NO_SANITIZE_UNDEFINED. FillingRow::doLongJump passes
    /// deltas from the whole Int64 range and relies on the wraparound. Bit-identical to the previous
    /// two's complement behavior for all inputs.
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt32 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(static_cast<UInt64>(t) + static_cast<UInt64>(delta));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW DateTime64 execute(Int32 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        // use default datetime64 scale
        static_assert(DataTypeDateTime64::default_scale == 3);
        // UInt64 domain: wraps by construction (see execute(UInt32) above).
        return static_cast<Int64>((static_cast<UInt64>(time_zone.fromDayNum(ExtendedDayNum(d))) + static_cast<UInt64>(delta)) * 1000ULL);
    }
    /// UInt64 domain: wraps by construction (see execute(UInt32) above). Time / Time64 carriers.
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int64 execute(Int64 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int64>(static_cast<UInt64>(d) + static_cast<UInt64>(delta));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int64 executeForTime(Int32 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int64>(static_cast<UInt64>(d) + static_cast<UInt64>(delta));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt16 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(static_cast<UInt64>(time_zone.fromDayNum(DayNum(d))) + static_cast<UInt64>(delta));
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddMinutesImpl
{
    static constexpr auto name = "addMinutes";

    /// UInt64 domain: wraps by construction; FillingRow::doLongJump relies on the wraparound and a
    /// signed multiply would be UB (see AddSecondsImpl).
    static NO_SANITIZE_UNSIGNED_OVERFLOW DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        return DateTime64(static_cast<Int64>(
            static_cast<UInt64>(t.value) + 60 * static_cast<UInt64>(delta) * static_cast<UInt64>(DecimalUtils::scaleMultiplier<DateTime64>(scale))));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Time64 execute(Time64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        return Time64(static_cast<Int64>(
            static_cast<UInt64>(t.value) + 60 * static_cast<UInt64>(delta) * static_cast<UInt64>(DecimalUtils::scaleMultiplier<Time64>(scale))));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt32 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(static_cast<UInt64>(t) + static_cast<UInt64>(delta) * 60);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW DateTime64 execute(Int32 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        // use default datetime64 scale
        static_assert(DataTypeDateTime64::default_scale == 3);
        // UInt64 domain: wraps by construction (see AddSecondsImpl).
        return static_cast<Int64>((static_cast<UInt64>(time_zone.fromDayNum(ExtendedDayNum(d))) + static_cast<UInt64>(delta) * 60) * 1000ULL);
    }
    /// UInt64 domain: wraps by construction (see AddSecondsImpl). Time / Time64 carriers.
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int64 execute(Int64 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int64>(static_cast<UInt64>(d) + static_cast<UInt64>(delta) * 60);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int64 executeForTime(Int32 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int64>(static_cast<UInt64>(d) + static_cast<UInt64>(delta) * 60);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt16 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(static_cast<UInt64>(time_zone.fromDayNum(DayNum(d))) + static_cast<UInt64>(delta) * 60);
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddHoursImpl
{
    static constexpr auto name = "addHours";

    /// UInt64 domain: wraps by construction; FillingRow::doLongJump relies on the wraparound and a
    /// signed multiply would be UB (see AddSecondsImpl).
    static NO_SANITIZE_UNSIGNED_OVERFLOW DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        return DateTime64(static_cast<Int64>(
            static_cast<UInt64>(t.value) + 3600 * static_cast<UInt64>(delta) * static_cast<UInt64>(DecimalUtils::scaleMultiplier<DateTime64>(scale))));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Time64 execute(Time64 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16 scale)
    {
        return Time64(static_cast<Int64>(
            static_cast<UInt64>(t.value) + 3600 * static_cast<UInt64>(delta) * static_cast<UInt64>(DecimalUtils::scaleMultiplier<Time64>(scale))));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt32 t, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(static_cast<UInt64>(t) + static_cast<UInt64>(delta) * 3600);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW DateTime64 execute(Int32 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        // use default datetime64 scale
        static_assert(DataTypeDateTime64::default_scale == 3);
        // UInt64 domain: wraps by construction (see AddSecondsImpl).
        return static_cast<Int64>((static_cast<UInt64>(time_zone.fromDayNum(ExtendedDayNum(d))) + static_cast<UInt64>(delta) * 3600) * 1000ULL);
    }
    /// UInt64 domain: wraps by construction (see AddSecondsImpl). Time / Time64 carriers.
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int64 execute(Int64 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int64>(static_cast<UInt64>(d) + static_cast<UInt64>(delta) * 3600);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int64 executeForTime(Int32 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int64>(static_cast<UInt64>(d) + static_cast<UInt64>(delta) * 3600);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt16 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(static_cast<UInt64>(time_zone.fromDayNum(DayNum(d))) + static_cast<UInt64>(delta) * 3600);
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddDaysImpl
{
    static constexpr auto name = "addDays";

    /// The unit is added to the calendar date. See `FunctionDateOrDateTimeAddInterval::getStability`.
    static constexpr bool is_calendar_unit = true;

    /// Kept out of line: in a fixed-offset time zone every row takes the arithmetic shortcut, so the
    /// table walk must not be inlined into that loop.
    static NO_INLINE NO_SANITIZE_UNDEFINED UInt32 addDaysThroughLUT(
        UInt32 t, Int64 delta, const DateLUTImpl & time_zone)
    {
        return static_cast<UInt32>(time_zone.addDays(t, delta));
    }

    template <bool fixed_offset>
    static NO_SANITIZE_UNDEFINED DateTime64 executeWithOffsetMode(
        DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<DateTime64>(scale);
        if constexpr (fixed_offset)
        {
            if (time_zone.dayShiftStaysWithinLUT(t, delta, multiplier))
                return t + delta * DATE_SECONDS_PER_DAY * multiplier;
        }
        auto d = divTicksRoundingDown(t, multiplier);
        return rescaleWholeToTicks(time_zone.addDays(d.quot, delta), multiplier, d.rem);
    }
    template <bool fixed_offset>
    static NO_SANITIZE_UNDEFINED Time64 executeWithOffsetMode(
        Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<Time64>(scale);
        if constexpr (fixed_offset)
        {
            if (time_zone.dayShiftStaysWithinLUT(t, delta, multiplier))
                return t + delta * DATE_SECONDS_PER_DAY * multiplier;
        }
        auto d = divTicks(t, multiplier);
        return rescaleWholeToTicks(time_zone.addDays(d.quot, delta), multiplier, d.rem);
    }
    template <bool fixed_offset>
    static NO_SANITIZE_UNDEFINED UInt32 executeWithOffsetMode(
        UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        if constexpr (fixed_offset)
        {
            if (time_zone.dayShiftStaysWithinLUT(t, delta))
                return static_cast<UInt32>(t + delta * DATE_SECONDS_PER_DAY);
            return addDaysThroughLUT(t, delta, time_zone);
        }
        return static_cast<UInt32>(time_zone.addDays(t, delta));
    }
    static NO_SANITIZE_UNDEFINED DateTime64 execute(
        DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        if (time_zone.hasFixedOffset())
            return executeWithOffsetMode<true>(t, delta, time_zone, utc_time_zone, scale);
        return executeWithOffsetMode<false>(t, delta, time_zone, utc_time_zone, scale);
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(
        Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        if (time_zone.hasFixedOffset())
            return executeWithOffsetMode<true>(t, delta, time_zone, utc_time_zone, scale);
        return executeWithOffsetMode<false>(t, delta, time_zone, utc_time_zone, scale);
    }
    static NO_SANITIZE_UNDEFINED UInt32 execute(
        UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        if (time_zone.hasFixedOffset())
            return executeWithOffsetMode<true>(t, delta, time_zone, utc_time_zone, scale);
        return executeWithOffsetMode<false>(t, delta, time_zone, utc_time_zone, scale);
    }
    /// UInt64 domain: wraps by construction; FillingRow::doLongJump relies on the wraparound and
    /// signed overflow would be UB (see AddSecondsImpl).
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt16 execute(UInt16 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt16>(static_cast<UInt64>(d) + static_cast<UInt64>(delta));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int32 execute(Int32 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int32>(static_cast<UInt64>(d) + static_cast<UInt64>(delta));
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addDays() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addDays() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddWeeksImpl
{
    static constexpr auto name = "addWeeks";

    /// The unit is added to the calendar date. See `FunctionDateOrDateTimeAddInterval::getStability`.
    static constexpr bool is_calendar_unit = true;

    /// Wraps like the plain multiplication the calendar path used to do, but reports the overflow so
    /// that the fast path can decline it instead of deciding on a wrapped shift.
    static bool weeksToDays(Int64 delta, Int64 & days)
    {
        return !__builtin_mul_overflow(delta, 7, &days);
    }

    template <bool fixed_offset>
    static NO_SANITIZE_UNDEFINED DateTime64 executeWithOffsetMode(
        DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<DateTime64>(scale);
        Int64 days = 0;
        if constexpr (fixed_offset)
        {
            if (weeksToDays(delta, days) && time_zone.dayShiftStaysWithinLUT(t, days, multiplier))
                return t + days * DATE_SECONDS_PER_DAY * multiplier;
        }
        else
            weeksToDays(delta, days);
        auto d = divTicksRoundingDown(t, multiplier);
        /// `days` (= delta * 7) is computed via weeksToDays in the wrapping (UInt64-equivalent) domain
        /// above; rescaleWholeToTicks keeps the final whole * multiplier well-defined for large scales.
        /// WITH FILL passes deltas from the whole Int64 range, so both steps must avoid signed overflow.
        return rescaleWholeToTicks(time_zone.addDays(d.quot, days), multiplier, d.rem);
    }
    template <bool fixed_offset>
    static NO_SANITIZE_UNDEFINED Time64 executeWithOffsetMode(
        Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<Time64>(scale);
        Int64 days = 0;
        if constexpr (fixed_offset)
        {
            if (weeksToDays(delta, days) && time_zone.dayShiftStaysWithinLUT(t, days, multiplier))
                return t + days * DATE_SECONDS_PER_DAY * multiplier;
        }
        else
            weeksToDays(delta, days);
        auto d = divTicks(t, multiplier);
        return rescaleWholeToTicks(time_zone.addDays(d.quot, days), multiplier, d.rem);
    }
    template <bool fixed_offset>
    static NO_SANITIZE_UNDEFINED UInt32 executeWithOffsetMode(
        UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        Int64 days = 0;
        if constexpr (fixed_offset)
        {
            if (weeksToDays(delta, days) && time_zone.dayShiftStaysWithinLUT(t, days))
                return static_cast<UInt32>(t + days * DATE_SECONDS_PER_DAY);
            return AddDaysImpl::addDaysThroughLUT(t, days, time_zone);
        }
        else
            weeksToDays(delta, days);
        return static_cast<UInt32>(time_zone.addDays(t, days));
    }
    static NO_SANITIZE_UNDEFINED DateTime64 execute(
        DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        if (time_zone.hasFixedOffset())
            return executeWithOffsetMode<true>(t, delta, time_zone, utc_time_zone, scale);
        return executeWithOffsetMode<false>(t, delta, time_zone, utc_time_zone, scale);
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(
        Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        if (time_zone.hasFixedOffset())
            return executeWithOffsetMode<true>(t, delta, time_zone, utc_time_zone, scale);
        return executeWithOffsetMode<false>(t, delta, time_zone, utc_time_zone, scale);
    }
    static NO_SANITIZE_UNDEFINED UInt32 execute(
        UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        if (time_zone.hasFixedOffset())
            return executeWithOffsetMode<true>(t, delta, time_zone, utc_time_zone, scale);
        return executeWithOffsetMode<false>(t, delta, time_zone, utc_time_zone, scale);
    }
    /// UInt64 domain: wraps by construction; FillingRow::doLongJump relies on the wraparound and
    /// signed overflow would be UB (see AddSecondsImpl).
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt16 execute(UInt16 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt16>(static_cast<UInt64>(d) + static_cast<UInt64>(delta) * 7);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int32 execute(Int32 d, Int64 delta, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        return static_cast<Int32>(static_cast<UInt64>(d) + static_cast<UInt64>(delta) * 7);
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addWeeks() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addWeeks() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddMonthsImpl
{
    static constexpr auto name = "addMonths";

    /// The unit is added to the calendar date. See `FunctionDateOrDateTimeAddInterval::getStability`.
    static constexpr bool is_calendar_unit = true;

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<DateTime64>(scale);
        auto d = divTicksRoundingDown(t, multiplier);
        return rescaleWholeToTicks(time_zone.addMonths(d.quot, delta), multiplier, d.rem);
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<Time64>(scale);
        auto d = divTicks(t, multiplier);
        return rescaleWholeToTicks(time_zone.addMonths(d.quot, delta), multiplier, d.rem);
    }
    static NO_SANITIZE_UNDEFINED UInt32 execute(UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(time_zone.addMonths(t, delta));
    }
    static NO_SANITIZE_UNDEFINED UInt16 execute(UInt16 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return time_zone.addMonths(DayNum(d), delta);
    }
    static NO_SANITIZE_UNDEFINED Int32 execute(Int32 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return time_zone.addMonths(ExtendedDayNum(d), delta);
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMonths() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addMonths() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddQuartersImpl
{
    static constexpr auto name = "addQuarters";

    /// The unit is added to the calendar date. See `FunctionDateOrDateTimeAddInterval::getStability`.
    static constexpr bool is_calendar_unit = true;

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<DateTime64>(scale);
        auto d = divTicksRoundingDown(t, multiplier);
        return rescaleWholeToTicks(time_zone.addQuarters(d.quot, delta), multiplier, d.rem);
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<Time64>(scale);
        auto d = divTicks(t, multiplier);
        return rescaleWholeToTicks(time_zone.addQuarters(d.quot, delta), multiplier, d.rem);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 execute(UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(time_zone.addQuarters(t, delta));
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW UInt16 execute(UInt16 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return time_zone.addQuarters(DayNum(d), delta);
    }
    static NO_SANITIZE_UNSIGNED_OVERFLOW Int32 execute(Int32 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return time_zone.addQuarters(ExtendedDayNum(d), delta);
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addQuarters() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addQuarters() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

struct AddYearsImpl
{
    static constexpr auto name = "addYears";

    /// The unit is added to the calendar date. See `FunctionDateOrDateTimeAddInterval::getStability`.
    static constexpr bool is_calendar_unit = true;

    static NO_SANITIZE_UNDEFINED DateTime64 execute(DateTime64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<DateTime64>(scale);
        auto d = divTicksRoundingDown(t, multiplier);
        return rescaleWholeToTicks(time_zone.addYears(d.quot, delta), multiplier, d.rem);
    }
    static NO_SANITIZE_UNDEFINED Time64 execute(Time64 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16 scale)
    {
        auto multiplier = DecimalUtils::scaleMultiplier<Time64>(scale);
        auto d = divTicks(t, multiplier);
        return rescaleWholeToTicks(time_zone.addYears(d.quot, delta), multiplier, d.rem);
    }
    static NO_SANITIZE_UNDEFINED UInt32 execute(UInt32 t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return static_cast<UInt32>(time_zone.addYears(t, delta));
    }
    static NO_SANITIZE_UNDEFINED UInt16 execute(UInt16 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return time_zone.addYears(DayNum(d), delta);
    }
    static NO_SANITIZE_UNDEFINED Int32 execute(Int32 d, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl &, UInt16)
    {
        return time_zone.addYears(ExtendedDayNum(d), delta);
    }
    static NO_SANITIZE_UNDEFINED Int8 execute(Int64, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addYears() cannot be used with Time");
    }
    static NO_SANITIZE_UNDEFINED Int8 executeForTime(Int32, Int64, const DateLUTImpl &, const DateLUTImpl &, UInt16)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addYears() cannot be used with Time");
    }
    static DateTime64 execute(std::string_view s, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        ReadBufferFromString buf(s);
        DateTime64 t;
        parseDateTime64BestEffort(t, scale, buf, time_zone, utc_time_zone);
        return execute(t, delta, time_zone, utc_time_zone, scale);
    }
};

template <typename Transform>
struct SubtractIntervalImpl : public Transform
{
    using Transform::Transform;

    /// Wraps like the raw negation used to (delta == INT64_MIN stays INT64_MIN), but reports the
    /// overflow so the checked fast-path guards run on a defined value instead of UB.
    static bool negate(Int64 delta, Int64 & negated)
    {
        return !__builtin_sub_overflow(Int64{0}, delta, &negated);
    }

    template <typename T>
    [[nodiscard]] auto execute(T t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale) const
    {
        Int64 negated = 0;
        negate(delta, negated);
        return Transform::execute(t, negated, time_zone, utc_time_zone, scale);
    }

    /// Reached only for `delta == INT64_MIN`, where the negation wraps. Kept out of line: the table
    /// walk must not be inlined into a fixed-offset loop whose other rows take the shortcut.
    template <typename T>
    static NO_INLINE auto executeNegationOverflow(
        T t, Int64 negated, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale)
    {
        return Transform::template executeWithOffsetMode<false>(t, negated, time_zone, utc_time_zone, scale);
    }

    template <bool fixed_offset, typename T>
    [[nodiscard]] auto executeWithOffsetMode(
        T t,
        Int64 delta,
        const DateLUTImpl & time_zone,
        const DateLUTImpl & utc_time_zone,
        UInt16 scale) const
    {
        Int64 negated = 0;
        if constexpr (fixed_offset)
        {
            if (!negate(delta, negated))
                return executeNegationOverflow(t, negated, time_zone, utc_time_zone, scale);
        }
        else
            negate(delta, negated);
        return Transform::template executeWithOffsetMode<fixed_offset>(t, negated, time_zone, utc_time_zone, scale);
    }

    template <typename T>
    [[nodiscard]] NO_SANITIZE_UNDEFINED auto executeForTime(
        T t,
        Int64 delta,
        const DateLUTImpl & time_zone,
        const DateLUTImpl & utc_time_zone,
        UInt16 scale) const
    {
        /// Negate in the UInt64 domain: plain -delta is signed-overflow UB for delta == INT64_MIN.
        /// The two's-complement result is identical for every other value.
        return Transform::executeForTime(t, static_cast<Int64>(common::negateIgnoreOverflow(static_cast<UInt64>(delta))), time_zone, utc_time_zone, scale);
    }
};

struct SubtractNanosecondsImpl : SubtractIntervalImpl<AddNanosecondsImpl> { static constexpr auto name = "subtractNanoseconds"; };
struct SubtractMicrosecondsImpl : SubtractIntervalImpl<AddMicrosecondsImpl> { static constexpr auto name = "subtractMicroseconds"; };
struct SubtractMillisecondsImpl : SubtractIntervalImpl<AddMillisecondsImpl> { static constexpr auto name = "subtractMilliseconds"; };
struct SubtractSecondsImpl : SubtractIntervalImpl<AddSecondsImpl> { static constexpr auto name = "subtractSeconds"; };
struct SubtractMinutesImpl : SubtractIntervalImpl<AddMinutesImpl> { static constexpr auto name = "subtractMinutes"; };
struct SubtractHoursImpl : SubtractIntervalImpl<AddHoursImpl> { static constexpr auto name = "subtractHours"; };
struct SubtractDaysImpl : SubtractIntervalImpl<AddDaysImpl> { static constexpr auto name = "subtractDays"; };
struct SubtractWeeksImpl : SubtractIntervalImpl<AddWeeksImpl> { static constexpr auto name = "subtractWeeks"; };
struct SubtractMonthsImpl : SubtractIntervalImpl<AddMonthsImpl> { static constexpr auto name = "subtractMonths"; };
struct SubtractQuartersImpl : SubtractIntervalImpl<AddQuartersImpl> { static constexpr auto name = "subtractQuarters"; };
struct SubtractYearsImpl : SubtractIntervalImpl<AddYearsImpl> { static constexpr auto name = "subtractYears"; };


/// The interval argument of `addDays` and the like has any of the ten native numeric types, and the transforms take `Int64`.
/// The loops over the rows are not compiled for every type of the interval: every loop with an interval
/// that is not constant would have ten copies, for every function and every type of the first argument.
/// Instead, the interval is brought to one of a few types by code that is compiled once for all of these functions.
/// Which types these are, depends on whether the type of the interval matters for the loop:
///
/// - It matters for the short loops. These are the transforms that are plain arithmetic on the value: the addition
///   of days to `Date`, of seconds to `DateTime` (this is also what `date + number` does), of days to `DateTime64`
///   in a time zone with a fixed offset from UTC. They are often vectorized, so a separate pass over the interval,
///   or an interval that is wider than needed, takes a large part of their time. And this is the addition of days
///   and weeks to `DateTime` in any time zone: with an unsigned interval of 8 or 16 bits, the compiler removes
///   the checks of the range from the lookup in the calendar, which is a fifth of the loop.
///   For them, the columns of `UInt8`, `UInt16`, `UInt32`, `Int32` and `Int64` are read as they are,
///   and `Int8` and `Int16` are converted to `Int32`.
/// - It does not matter for the rest: the addition of months, quarters and years, the addition of days and weeks
///   to `DateTime64` in a time zone with transitions, and everything with a string to parse in the first argument.
///   For them, the interval is always `Int64`.
///
/// In both cases the floating point types are converted to `Int64`, and `UInt64`, the type of `number`, is checked
/// and read as `Int64`: the values that fit have the same representation. The check is a pass over a chunk before
/// the loop, which lets the loops on `Date` and `DateTime` be vectorized. The short loops on `DateTime64` and `Time64`
/// multiply with a check for an overflow and are not vectorized anyway, so for them the pass is only an additional
/// read of the chunk, and they have a loop that reads `UInt64` and checks every value instead.
/// A value that is NaN or does not fit into `Int64` is an exception.

/// For a constant interval: the value of the data column of the constant.
Int64 getConstantIntervalDelta(const IColumn & column);

[[noreturn]] void throwIntervalDoesNotFitIntoInt64();

/// The interval of a row as `Int64`, in the loop of a transform. Only `UInt64` has values that have to be checked.
template <typename Delta>
[[nodiscard]] ALWAYS_INLINE Int64 intervalDeltaOfRow(Delta delta)
{
    if constexpr (std::is_same_v<Delta, UInt64>)
    {
        if (delta > static_cast<UInt64>(std::numeric_limits<Int64>::max())) [[unlikely]]
            throwIntervalDoesNotFitIntoInt64();
    }
    return static_cast<Int64>(delta);
}

/// The values of an interval column that is not constant, as `Delta`: one chunk of consecutive rows after another.
/// The chunks are small: the converted values are in the L1 cache when the loop of the transform reads them,
/// and no memory is allocated.
template <typename Delta>
class IntervalDeltas
{
public:
    explicit IntervalDeltas(const IColumn & column_);

    /// Calls `function(offset, deltas, count)` for the chunks: `deltas[i]` is the interval of the row `offset + i`.
    /// The function is the loop over the rows of a chunk, and it has to be compiled into the caller to be as fast
    /// as a loop over the whole column: pass a lambda with `ALWAYS_INLINE` that captures local variables.
    /// (A lambda that is not inlined reads everything it captured by reference again for every row,
    /// because the values it writes may alias them: this was 40% more instructions for `DateTime64`.)
    template <typename Function>
    ALWAYS_INLINE void forEachChunk(size_t rows, Function && function)
    {
        for (size_t offset = 0; offset < rows;)
        {
            const Chunk chunk = get(offset, rows - offset);
            function(offset, chunk.data, chunk.count);
            offset += chunk.count;
        }
    }

private:
    static constexpr size_t chunk_size = 1024;

    /// It is returned in registers, so the loops do not keep the number of rows in memory.
    struct Chunk
    {
        const Delta * data;
        size_t count;
    };

    /// Gives the values of `count` rows starting from `offset`: in `buffer`, or in the column itself if nothing has to be converted.
    using GetChunk = const Delta * (*)(const IColumn & column, size_t offset, size_t count, Delta * buffer);

    /// The values of the rows starting from `offset`: of `max_count` rows or fewer, but at least of one.
    Chunk get(size_t offset, size_t max_count);

    const IColumn & column;
    /// If the column has the type `Delta`: all its rows are returned at once.
    const Delta * column_data = nullptr;
    GetChunk get_chunk = nullptr;
    Delta buffer[chunk_size];
};

extern template class IntervalDeltas<UInt8>;
extern template class IntervalDeltas<UInt16>;
extern template class IntervalDeltas<UInt32>;
extern template class IntervalDeltas<UInt64>;
extern template class IntervalDeltas<Int32>;
extern template class IntervalDeltas<Int64>;

/// Whether the type of the interval matters for the loop of the transform on a value of this type, see above.
/// `fixed_offset`: whether this is the variant of the addition of days and weeks for the time zones with a fixed offset from UTC.
template <typename Transform, typename FromDataType, bool fixed_offset>
inline constexpr bool interval_type_matters
    = !std::is_same_v<FromDataType, DataTypeString>
    && (fixed_offset
        || std::is_base_of_v<AddNanosecondsImpl, Transform>
        || std::is_base_of_v<AddMicrosecondsImpl, Transform>
        || std::is_base_of_v<AddMillisecondsImpl, Transform>
        || std::is_base_of_v<AddSecondsImpl, Transform>
        || std::is_base_of_v<AddMinutesImpl, Transform>
        || std::is_base_of_v<AddHoursImpl, Transform>
        || ((std::is_base_of_v<AddDaysImpl, Transform> || std::is_base_of_v<AddWeeksImpl, Transform>)
            && (std::is_same_v<FromDataType, DataTypeDate>
                || std::is_same_v<FromDataType, DataTypeDate32>
                || std::is_same_v<FromDataType, DataTypeDateTime>)));

/// Whether the loop reads an interval of `UInt64` and checks every value, instead of a pass over a chunk before the loop, see above.
template <typename Transform, typename FromDataType, bool fixed_offset>
inline constexpr bool interval_of_uint64_is_checked_in_loop
    = interval_type_matters<Transform, FromDataType, fixed_offset>
    && (std::is_same_v<FromDataType, DataTypeDateTime64> || std::is_same_v<FromDataType, DataTypeTime64>);

/// Calls `function` with the `IntervalDeltas` for the type of the interval column.
/// `with_narrow_types`: whether the loop is also compiled for the types that are narrower than `Int64`.
/// `with_uint64`: whether the loop is also compiled for `UInt64`.
template <bool with_narrow_types, bool with_uint64, typename Function>
ALWAYS_INLINE void withIntervalDeltas(const IColumn & column, Function && function)
{
    if constexpr (with_uint64)
    {
        if (column.getDataType() == TypeIndex::UInt64)
        {
            IntervalDeltas<UInt64> deltas(column);
            function(deltas);
            return;
        }
    }

    if constexpr (with_narrow_types)
    {
        switch (column.getDataType())
        {
            case TypeIndex::UInt8:
            {
                IntervalDeltas<UInt8> deltas(column);
                function(deltas);
                return;
            }
            case TypeIndex::UInt16:
            {
                IntervalDeltas<UInt16> deltas(column);
                function(deltas);
                return;
            }
            case TypeIndex::UInt32:
            {
                IntervalDeltas<UInt32> deltas(column);
                function(deltas);
                return;
            }
            case TypeIndex::Int8:
            case TypeIndex::Int16:
            case TypeIndex::Int32:
            {
                IntervalDeltas<Int32> deltas(column);
                function(deltas);
                return;
            }
            default:
                break;
        }
    }

    IntervalDeltas<Int64> deltas(column);
    function(deltas);
}


template <typename Transform, typename FromDataType>
inline constexpr bool supports_fixed_offset_dispatch
    = (std::is_base_of_v<AddDaysImpl, Transform> || std::is_base_of_v<AddWeeksImpl, Transform>)
    && (std::is_same_v<FromDataType, DataTypeDateTime>
        || std::is_same_v<FromDataType, DataTypeDateTime64>
        || std::is_same_v<FromDataType, DataTypeTime64>);

template <typename Transform, bool fixed_offset>
struct Processor
{
    const Transform transform;

    explicit Processor(Transform transform_)
        : transform(std::move(transform_))
    {}

    /// The loops below do not depend on the type of the interval argument: it is converted outside of them, see `IntervalDeltas`.

    template <typename FromDataType,
        typename FromColumnType = typename FromDataType::ColumnType,
        typename ToColumnType>
    void NO_INLINE vectorConstant(const FromColumnType & col_from, ToColumnType & col_to, Int64 delta, const DateLUTImpl & time_zone, UInt16 scale, size_t input_rows_count) const
    {
        const DateLUTImpl & utc_time_zone = DateLUT::instance("UTC");

        if constexpr (std::is_same_v<FromColumnType, ColumnString>)
        {
            auto & vec_to = col_to.getData();

            vec_to.resize(input_rows_count);

            for (size_t i = 0 ; i < input_rows_count; ++i)
            {
                std::string_view from = col_from.getDataAt(i);
                vec_to[i] = executeTransform<FromDataType>(from, delta, time_zone, utc_time_zone, scale);
            }
        }
        else
        {
            const auto & vec_from = col_from.getData();
            auto & vec_to = col_to.getData();

            vec_to.resize(input_rows_count);

            if constexpr (std::is_same_v<FromDataType, DataTypeTime>)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_to[i] = static_cast<typename ToColumnType::Container::value_type>(transform.executeForTime(vec_from[i], delta, time_zone, utc_time_zone, scale));
            }
            else
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_to[i] = static_cast<typename ToColumnType::Container::value_type>(
                        executeTransform<FromDataType>(vec_from[i], delta, time_zone, utc_time_zone, scale));
            }
        }
    }

    template <typename FromDataType,
        typename FromColumnType = typename FromDataType::ColumnType,
        typename ToColumnType,
        typename Delta>
    NO_INLINE NO_SANITIZE_UNDEFINED void vectorVector(
        const FromColumnType & col_from, ToColumnType & col_to, IntervalDeltas<Delta> & deltas, const DateLUTImpl & time_zone, UInt16 scale, size_t input_rows_count) const
    {
        const DateLUTImpl & utc_time_zone = DateLUT::instance("UTC");

        if constexpr (std::is_same_v<FromColumnType, ColumnString>)
        {
            auto & vec_to = col_to.getData();

            vec_to.resize(input_rows_count);

            auto * to = vec_to.data();

            deltas.forEachChunk(input_rows_count, [&](size_t offset, const Delta * chunk, size_t count) ALWAYS_INLINE
            {
                for (size_t i = 0; i < count; ++i)
                {
                    std::string_view from = col_from.getDataAt(offset + i);
                    to[offset + i] = executeTransform<FromDataType>(from, intervalDeltaOfRow(chunk[i]), time_zone, utc_time_zone, scale);
                }
            });
        }
        else
        {
            using ToType = typename ToColumnType::Container::value_type;

            const auto & vec_from = col_from.getData();
            auto & vec_to = col_to.getData();

            vec_to.resize(input_rows_count);

            const auto * from = vec_from.data();
            auto * to = vec_to.data();

            if constexpr (std::is_same_v<FromDataType, DataTypeTime>)
            {
                deltas.forEachChunk(input_rows_count, [&](size_t offset, const Delta * chunk, size_t count) ALWAYS_INLINE
                {
                    for (size_t i = 0; i < count; ++i)
                        to[offset + i] = static_cast<ToType>(
                            transform.executeForTime(from[offset + i], intervalDeltaOfRow(chunk[i]), time_zone, utc_time_zone, scale));
                });
            }
            else
            {
                deltas.forEachChunk(input_rows_count, [&](size_t offset, const Delta * chunk, size_t count) ALWAYS_INLINE
                {
                    for (size_t i = 0; i < count; ++i)
                        to[offset + i] = static_cast<ToType>(
                            executeTransform<FromDataType>(from[offset + i], intervalDeltaOfRow(chunk[i]), time_zone, utc_time_zone, scale));
                });
            }
        }
    }

    template <typename FromDataType,
        typename FromType = typename FromDataType::FieldType,
        typename ToColumnType,
        typename Delta>
    NO_INLINE NO_SANITIZE_UNDEFINED void constantVector(
        const FromType & from, ToColumnType & col_to, IntervalDeltas<Delta> & deltas, const DateLUTImpl & time_zone, UInt16 scale, size_t input_rows_count) const
    {
        const DateLUTImpl & utc_time_zone = DateLUT::instance("UTC");

        using ToType = typename ToColumnType::Container::value_type;

        auto & vec_to = col_to.getData();

        vec_to.resize(input_rows_count);

        auto * to = vec_to.data();

        if constexpr (std::is_same_v<FromDataType, DataTypeTime>)
        {
            deltas.forEachChunk(input_rows_count, [&](size_t offset, const Delta * chunk, size_t count) ALWAYS_INLINE
            {
                for (size_t i = 0; i < count; ++i)
                    to[offset + i] = static_cast<ToType>(
                        transform.executeForTime(from, intervalDeltaOfRow(chunk[i]), time_zone, utc_time_zone, scale));
            });
        }
        else
        {
            deltas.forEachChunk(input_rows_count, [&](size_t offset, const Delta * chunk, size_t count) ALWAYS_INLINE
            {
                for (size_t i = 0; i < count; ++i)
                    to[offset + i] = static_cast<ToType>(
                        executeTransform<FromDataType>(from, intervalDeltaOfRow(chunk[i]), time_zone, utc_time_zone, scale));
            });
        }
    }

private:
    /// Called once per row from the loops above. The transforms are small, but whether the inliner takes them
    /// varied between otherwise identical builds (one left `DecimalUtils::multiplyAdd` as a call in the loop of
    /// `addSeconds` on `DateTime64`, 40% more instructions), so force it.
    template <typename FromDataType, typename T>
    [[nodiscard]] ALWAYS_INLINE auto executeTransform(
        T t, Int64 delta, const DateLUTImpl & time_zone, const DateLUTImpl & utc_time_zone, UInt16 scale) const
    {
        if constexpr (supports_fixed_offset_dispatch<Transform, FromDataType>)
        {
            [[clang::always_inline]] return transform.template executeWithOffsetMode<fixed_offset>(t, delta, time_zone, utc_time_zone, scale);
        }
        else
        {
            [[clang::always_inline]] return transform.execute(t, delta, time_zone, utc_time_zone, scale);
        }
    }
};


template <typename FromDataType, typename ToDataType, typename Transform>
struct DateTimeAddIntervalImpl
{
    static NO_SANITIZE_UNSIGNED_OVERFLOW ColumnPtr execute(Transform transform, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, UInt16 scale, size_t input_rows_count)
    {
        const DateLUTImpl & time_zone = extractTimeZoneFromFunctionArguments(arguments, 2, 0);

        if constexpr (supports_fixed_offset_dispatch<Transform, FromDataType>)
        {
            if (time_zone.hasFixedOffset())
                return executeWithOffsetMode<true>(std::move(transform), arguments, result_type, scale, input_rows_count, time_zone);
        }

        return executeWithOffsetMode<false>(std::move(transform), arguments, result_type, scale, input_rows_count, time_zone);
    }

private:
    template <bool fixed_offset>
    static ColumnPtr executeWithOffsetMode(
        Transform transform,
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        UInt16 scale,
        size_t input_rows_count,
        const DateLUTImpl & time_zone)
    {
        using FromValueType = typename FromDataType::FieldType;
        using FromColumnType = typename FromDataType::ColumnType;
        using ToColumnType = typename ToDataType::ColumnType;

        const IColumn & source_column = *arguments[0].column;
        const IColumn & delta_column = *arguments[1].column;

        auto result_col = result_type->createColumn();
        auto col_to = assert_cast<ToColumnType *>(result_col.get());

        auto processor = Processor<Transform, fixed_offset>{std::move(transform)};

        static constexpr bool with_narrow_types = interval_type_matters<Transform, FromDataType, fixed_offset>;
        static constexpr bool with_uint64 = interval_of_uint64_is_checked_in_loop<Transform, FromDataType, fixed_offset>;

        if (const auto * sources = checkAndGetColumn<FromColumnType>(&source_column))
        {
            if (const auto * delta_const_column = typeid_cast<const ColumnConst *>(&delta_column))
            {
                processor.template vectorConstant<FromDataType>(
                    *sources, *col_to, getConstantIntervalDelta(delta_const_column->getDataColumn()), time_zone, scale, input_rows_count);
            }
            else
            {
                withIntervalDeltas<with_narrow_types, with_uint64>(delta_column, [&](auto & deltas)
                {
                    processor.template vectorVector<FromDataType>(*sources, *col_to, deltas, time_zone, scale, input_rows_count);
                });
            }
        }
        else if (const auto * sources_const = checkAndGetColumnConst<FromColumnType>(&source_column))
        {
            withIntervalDeltas<with_narrow_types, with_uint64>(delta_column, [&](auto & deltas)
            {
                processor.template constantVector<FromDataType>(
                    sources_const->template getValue<FromValueType>(), *col_to, deltas, time_zone, scale, input_rows_count);
            });
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                            arguments[0].column->getName(), Transform::name);
        }

        return result_col;
    }
};

namespace date_and_time_type_details
{
// Compile-time mapping of value (DataType::FieldType) types to corresponding DataType
template <typename FieldType> struct ResultDataTypeMap {};
template <> struct ResultDataTypeMap<UInt16>           { using ResultDataType = DataTypeDate; };
template <> struct ResultDataTypeMap<UInt32>           { using ResultDataType = DataTypeDateTime; };
template <> struct ResultDataTypeMap<Int32>            { using ResultDataType = DataTypeDate32; };
template <> struct ResultDataTypeMap<DateTime64>       { using ResultDataType = DataTypeDateTime64; };
template <> struct ResultDataTypeMap<Int64>            { using ResultDataType = DataTypeTime; }; // Time has generic type Int32, which interferres with Date32, so I needed to map Time with the vacant generic type
template <> struct ResultDataTypeMap<Time64>           { using ResultDataType = DataTypeTime64; };
template <> struct ResultDataTypeMap<Int8>             { using ResultDataType = DataTypeInt8; }; // error
}

template <typename Transform>
class FunctionDateOrDateTimeAddInterval final : public IFunction
{
public:
    static constexpr auto name = Transform::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionDateOrDateTimeAddInterval>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    /// True if the function throws for some row values: parsing a String date, a delta that does not fit `Int64`, or scaling the delta to ticks.
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        /// A NULL argument returns NULL before `getReturnTypeImpl` checks the arity.
        if (arguments.size() < 2)
            return false;

        const auto from_type = removeLowCardinalityAndNullable(arguments[0].type);
        const auto delta_type = removeLowCardinalityAndNullable(arguments[1].type);
        if (isString(from_type) || isUInt64(delta_type) || isFloat(delta_type))
            return true;

        constexpr bool sub_second = std::is_base_of_v<AddNanosecondsImpl, Transform> || std::is_base_of_v<AddMicrosecondsImpl, Transform>
            || std::is_base_of_v<AddMillisecondsImpl, Transform>;
        constexpr bool seconds = std::is_base_of_v<AddSecondsImpl, Transform>;
        const bool from_ticks = isDateTime64(from_type) || isTime64(from_type);
        return (sub_second && (from_ticks || isInt64(delta_type))) || (seconds && from_ticks);
    }

    /// An input that can throw for some rows can throw for the default values too.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypesWithConstInfo types;
        for (const auto & argument : arguments)
            types.push_back({argument.type, argument.column && isColumnConst(*argument.column)});
        return !isSuitableForShortCircuitArgumentsExecution(types);
    }

    /// A unit of days or larger is added to the calendar date, which a point in time has only in a time zone,
    /// and which a date is by itself. A smaller unit is added to a point in time or a time of day as a number of seconds,
    /// and it turns a date into a point in time: the midnight of the date in the time zone. A string is parsed in the time zone.
    [[nodiscard]] FunctionStability getStability(const ColumnsWithTypeAndName & arguments) const override
    {
        static constexpr bool is_calendar_unit = requires { Transform::is_calendar_unit; };

        if (!arguments.empty())
        {
            const auto type = removeLowCardinalityAndNullable(arguments[0].type);
            if (is_calendar_unit ? isDateOrDate32(type) : (isDateTimeOrDateTime64(type) || isTime(type) || isTime64(type)))
                return FunctionStability::Stable;
        }

        return getStabilityOfTimeZoneFromFunctionArguments(arguments, 2, 0);
    }

    /// Documentation-only — adds/subtracts the integer/float `delta` of the
    /// given interval unit (encoded in `Transform`) to/from a date or
    /// date-time value. The optional 3rd argument is a constant time-zone
    /// string. The concrete result type depends on the input date type and
    /// the precision of the interval unit (e.g. `addSeconds(Date, ...)`
    /// promotes to `DateTime`).
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Date | Date32 | Time | Time64 | DateTime | DateTime64 | String, NativeNumber, [const String]) -> Any";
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
        if (arguments.size() != 2 && arguments.size() != 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 2 or 3",
                getName(), arguments.size());

        if (arguments.size() == 2)
        {
            if (!isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(arguments[0].type) && !isString(arguments[0].type))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of first argument of function {}. "
                    "Must be a date, a date with time or a String", arguments[0].type->getName(), getName());
        }
        else
        {
            if (!WhichDataType(arguments[0].type).isDateTimeOrDateTime64())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of first argument of function {}. "
                    "Must be a DateTime/DateTime64", arguments[0].type->getName(), getName());

            if (!WhichDataType(arguments[2].type).isString())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of third argument of function {}. "
                                "The 3rd argument must be a constant string with a timezone name. "
                                "The timezone argument is allowed only when the 1st argument has the type DateTime",
                                arguments[2].type->getName(), getName());
        }

        if (!isNativeNumber(arguments[1].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument for function {} must be a number", getName());

        switch (arguments[0].type->getTypeId())
        {
            case TypeIndex::Date:
                return resolveReturnType<DataTypeDate>(arguments);
            case TypeIndex::Time:
                return resolveReturnType<DataTypeTime>(arguments);
            case TypeIndex::Date32:
                return resolveReturnType<DataTypeDate32>(arguments);
            case TypeIndex::Time64:
                return resolveReturnType<DataTypeTime64>(arguments);
            case TypeIndex::DateTime:
                return resolveReturnType<DataTypeDateTime>(arguments);
            case TypeIndex::DateTime64:
                return resolveReturnType<DataTypeDateTime64>(arguments);
            case TypeIndex::String:
                return resolveReturnType<DataTypeString>(arguments);
            default:
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Invalid type of 1st argument of function {}: "
                    "{}, expected: Date, DateTime or DateTime64.", getName(), arguments[0].type->getName());
        }
    }

    /// Helper templates to deduce return type based on argument type, since some overloads may promote or denote types,
    /// e.g. addSeconds(Date, 1) => DateTime
    template <typename FromDataType>
    struct TransformExecuteReturnTypeImpl
    {
        using FieldType = typename FromDataType::FieldType;

        using type = decltype(
            std::declval<Transform>().execute(
                std::declval<FieldType>(),    // e.g. Int32, UInt16, Int64...
                0,                            // delta
                std::declval<DateLUTImpl>(),  // timezone
                std::declval<DateLUTImpl>(),  // utc
                0                             // scale
            )
        );
    };

    template <>
    struct TransformExecuteReturnTypeImpl<DataTypeTime>
    {
        using FieldType = DataTypeTime::FieldType;

        using type = decltype(
            std::declval<Transform>().executeForTime(
                std::declval<FieldType>(),    // Int32
                0,                            // delta
                std::declval<DateLUTImpl>(),  // timezone
                std::declval<DateLUTImpl>(),  // utc
                0                             // scale
            )
        );
    };

    template <typename FromDataType>
    using TransformExecuteReturnType = typename TransformExecuteReturnTypeImpl<FromDataType>::type;

    // Deduces RETURN DataType from INPUT DataType, based on return type of Transform{}.execute(INPUT_TYPE, UInt64, DateLUTImpl).
    // e.g. for Transform-type that has execute()-overload with 'UInt16' input and 'UInt32' return,
    // argument type is expected to be 'Date', and result type is deduced to be 'DateTime'.
    template <typename FromDataType>
    using TransformResultDataType = typename date_and_time_type_details::ResultDataTypeMap<TransformExecuteReturnType<FromDataType>>::ResultDataType;

    template <typename FromDataType>
    [[nodiscard]] DataTypePtr resolveReturnType(const ColumnsWithTypeAndName & arguments) const
    {
        using ResultDataType = TransformResultDataType<FromDataType>;

        if constexpr (std::is_same_v<ResultDataType, DataTypeDate>)
            return make_intrusive<DataTypeDate>();
        else if constexpr (std::is_same_v<ResultDataType, DataTypeDate32>)
            return make_intrusive<DataTypeDate32>();
        else if constexpr (std::is_same_v<ResultDataType, DataTypeTime>)
            return make_intrusive<DataTypeTime>();
        else if constexpr (std::is_same_v<ResultDataType, DataTypeDateTime>)
            return make_intrusive<DataTypeDateTime>(extractTimeZoneNameFromFunctionArguments(arguments, 2, 0, false));
        else if constexpr (std::is_same_v<ResultDataType, DataTypeTime64>)
        {
            static constexpr auto target_scale = std::invoke(
                []() -> std::optional<UInt32>
                {
                    if constexpr (std::is_base_of_v<AddNanosecondsImpl, Transform>)
                        return 9;
                    else if constexpr (std::is_base_of_v<AddMicrosecondsImpl, Transform>)
                        return 6;
                    else if constexpr (std::is_base_of_v<AddMillisecondsImpl, Transform>)
                        return 3;

                    return {};
                });

            if (const auto* time64_type = typeid_cast<const DataTypeTime64 *>(arguments[0].type.get()))
            {
                const auto from_scale = time64_type->getScale();
                return make_intrusive<DataTypeTime64>(std::max(from_scale, target_scale.value_or(from_scale)));
            }

            return make_intrusive<DataTypeTime64>(target_scale.value_or(DataTypeTime64::default_scale));
        }
        else if constexpr (std::is_same_v<ResultDataType, DataTypeDateTime64>)
        {
            static constexpr auto target_scale = std::invoke(
                []() -> std::optional<UInt32>
                {
                    if constexpr (std::is_base_of_v<AddNanosecondsImpl, Transform>)
                        return 9;
                    else if constexpr (std::is_base_of_v<AddMicrosecondsImpl, Transform>)
                        return 6;
                    else if constexpr (std::is_base_of_v<AddMillisecondsImpl, Transform>)
                        return 3;

                    return {};
                });

            auto timezone = extractTimeZoneNameFromFunctionArguments(arguments, 2, 0, false);
            if (const auto* datetime64_type = typeid_cast<const DataTypeDateTime64 *>(arguments[0].type.get()))
            {
                const auto from_scale = datetime64_type->getScale();
                return make_intrusive<DataTypeDateTime64>(std::max(from_scale, target_scale.value_or(from_scale)), std::move(timezone));
            }

            return make_intrusive<DataTypeDateTime64>(target_scale.value_or(DataTypeDateTime64::default_scale), std::move(timezone));
        }
        else if constexpr (std::is_same_v<ResultDataType, DataTypeInt8>)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} cannot be used with {}", getName(), arguments[0].type->getName());

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result type in datetime add interval function");
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {2}; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IDataType * from_type = arguments[0].type.get();
        WhichDataType which(from_type);

        if (which.isDate())
            return DateTimeAddIntervalImpl<DataTypeDate, TransformResultDataType<DataTypeDate>, Transform>::execute(Transform{}, arguments, result_type, 0, input_rows_count);
        if (which.isDate32())
            return DateTimeAddIntervalImpl<DataTypeDate32, TransformResultDataType<DataTypeDate32>, Transform>::execute(
                Transform{}, arguments, result_type, 0, input_rows_count);
        if (which.isTime())
            return DateTimeAddIntervalImpl<DataTypeTime, TransformResultDataType<DataTypeTime>, Transform>::execute(
                Transform{}, arguments, result_type, 0, input_rows_count);
        if (which.isTime64())
        {
            const auto * datetime64_type = assert_cast<const DataTypeTime64 *>(from_type);
            auto from_scale = datetime64_type->getScale();
            return DateTimeAddIntervalImpl<DataTypeTime64, TransformResultDataType<DataTypeTime64>, Transform>::execute(
                Transform{}, arguments, result_type, static_cast<UInt16>(from_scale), input_rows_count);
        }
        if (which.isDateTime())
            return DateTimeAddIntervalImpl<DataTypeDateTime, TransformResultDataType<DataTypeDateTime>, Transform>::execute(
                Transform{}, arguments, result_type, 0, input_rows_count);
        if (which.isDateTime64())
        {
            const auto * datetime64_type = assert_cast<const DataTypeDateTime64 *>(from_type);
            auto from_scale = datetime64_type->getScale();
            return DateTimeAddIntervalImpl<DataTypeDateTime64, TransformResultDataType<DataTypeDateTime64>, Transform>::execute(
                Transform{}, arguments, result_type, static_cast<UInt16>(from_scale), input_rows_count);
        }
        if (which.isString())
            return DateTimeAddIntervalImpl<DataTypeString, DataTypeDateTime64, Transform>::execute(
                Transform{}, arguments, result_type, 3, input_rows_count);
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of first argument of function {}",
            arguments[0].type->getName(),
            getName());
    }
};

}
