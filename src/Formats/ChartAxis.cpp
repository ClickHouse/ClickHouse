#include <Formats/ChartAxis.h>

#include <Common/DateLUTImpl.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>


namespace DB
{

namespace
{

/// The quotients of the values by the steps are compared with whole numbers, and are not exact.
constexpr Float64 EPSILON = 1e-9;
constexpr Float64 MIN_STEP = 1e-300;

constexpr Int64 SECONDS_PER_DAY = 86400;

/// The range of the times that have a date in `DateLUTImpl`: the years from 0000 to 9999.
/// Every value of `Date32` is inside of it. A value of `DateTime64` outside of it is shown as the nearest end of the range,
/// the same as it is written as text.
constexpr Float64 MIN_TIME = -62167219200.0; /// 0000-01-01 00:00:00 UTC
constexpr Float64 MAX_TIME = 253402300799.0; /// 9999-12-31 23:59:59 UTC
constexpr Int64 MIN_YEAR = 0;
constexpr Int64 MAX_YEAR = 9999;

DateLUTImpl::Time toTime(Float64 seconds)
{
    return static_cast<DateLUTImpl::Time>(std::floor(std::clamp(seconds, MIN_TIME, MAX_TIME)));
}

/// "2.50" -> "2.5", "3.00" -> "3", "-0.0" -> "0"
String trimTrailingZeros(String text)
{
    if (text.contains('.'))
    {
        while (text.back() == '0')
            text.pop_back();
        if (text.back() == '.')
            text.pop_back();
    }
    if (text == "-0")
        text = "0";
    return text;
}

/// The step is 1, 2 or 5 times a power of ten: the number of digits after the decimal point that its multiples need.
int decimalDigits(Float64 step)
{
    return std::max(0, -static_cast<int>(std::floor(std::log10(step) + EPSILON)));
}

/// The label of a value on an axis with the given step, where the largest absolute value is `magnitude`.
/// All labels of an axis are in one style: in full on an axis under 10 000, with a unit on an axis that reaches it.
String formatAxisValue(Float64 value, Float64 step, Float64 magnitude)
{
    if (value == 0)
        return "0";

    Float64 factor = 1;
    const char * suffix = "";
    if (magnitude >= 1e18)
        return fmt::format("{:g}", value);
    if (magnitude >= 1e15)
    {
        factor = 1e15;
        suffix = "P";
    }
    else if (magnitude >= 1e12)
    {
        factor = 1e12;
        suffix = "T";
    }
    else if (magnitude >= 1e9)
    {
        factor = 1e9;
        suffix = "G";
    }
    else if (magnitude >= 1e6)
    {
        factor = 1e6;
        suffix = "M";
    }
    else if (magnitude >= 1e4)
    {
        factor = 1e3;
        suffix = "K";
    }

    int digits = decimalDigits(step / factor);
    if (digits > 9)
        return fmt::format("{:g}", value);

    return trimTrailingZeros(fmt::format("{:.{}f}", value / factor, digits)) + suffix;
}

/// Calls `f(step)` for the round steps in ascending order, starting from the one not greater than `raw_step`,
/// until it returns true.
template <typename F>
void forEachRoundStep(Float64 raw_step, F && f)
{
    if (!(raw_step > 0) || !std::isfinite(raw_step))
        raw_step = 1;

    /// A smaller step would turn into zero. The values are limited from above as well, see `buildChartData`.
    raw_step = std::max(raw_step, MIN_STEP);

    Float64 power = std::pow(10.0, std::floor(std::log10(raw_step)));
    while (true)
    {
        for (Float64 multiplier : {1.0, 2.0, 5.0})
            if (f(multiplier * power))
                return;
        power *= 10;
    }
}

/// Round values inside [min, max]: the first one is `first * step`.
struct InnerTicks
{
    Float64 first = 0;
    Float64 step = 1;
    Int64 count = 0;
};

InnerTicks chooseInnerTicks(Float64 min, Float64 max, size_t max_ticks)
{
    InnerTicks res;
    max_ticks = std::max<size_t>(max_ticks, 1);
    forEachRoundStep((max - min) / static_cast<Float64>(max_ticks), [&](Float64 step)
    {
        Float64 first = std::ceil(min / step - EPSILON);
        Float64 last = std::floor(max / step + EPSILON);
        Float64 count = last - first + 1;
        if (count > static_cast<Float64>(max_ticks))
            return false;

        res.first = first;
        res.step = step;
        res.count = static_cast<Int64>(std::max(count, 0.0));
        return true;
    });
    return res;
}

enum class TimeUnit : uint8_t
{
    Second,
    Minute,
    Hour,
    Day,
    Month,
    Year,
};

struct TimeStep
{
    TimeUnit unit;
    Int64 count;
    Float64 seconds; /// The approximate length.
};

constexpr Float64 MONTH = 30.44 * SECONDS_PER_DAY;
constexpr Float64 YEAR = 365.25 * SECONDS_PER_DAY;

constexpr TimeStep TIME_STEPS[] =
{
    {TimeUnit::Second, 1, 1},
    {TimeUnit::Second, 2, 2},
    {TimeUnit::Second, 5, 5},
    {TimeUnit::Second, 10, 10},
    {TimeUnit::Second, 15, 15},
    {TimeUnit::Second, 30, 30},
    {TimeUnit::Minute, 1, 60},
    {TimeUnit::Minute, 2, 120},
    {TimeUnit::Minute, 5, 300},
    {TimeUnit::Minute, 10, 600},
    {TimeUnit::Minute, 15, 900},
    {TimeUnit::Minute, 30, 1800},
    {TimeUnit::Hour, 1, 3600},
    {TimeUnit::Hour, 2, 7200},
    {TimeUnit::Hour, 3, 10800},
    {TimeUnit::Hour, 6, 21600},
    {TimeUnit::Hour, 12, 43200},
    {TimeUnit::Day, 1, SECONDS_PER_DAY},
    {TimeUnit::Day, 2, 2 * SECONDS_PER_DAY},
    {TimeUnit::Day, 7, 7 * SECONDS_PER_DAY},
    {TimeUnit::Day, 14, 14 * SECONDS_PER_DAY},
    {TimeUnit::Month, 1, MONTH},
    {TimeUnit::Month, 3, 3 * MONTH},
    {TimeUnit::Month, 6, 6 * MONTH},
    {TimeUnit::Year, 1, YEAR},
    {TimeUnit::Year, 2, 2 * YEAR},
    {TimeUnit::Year, 5, 5 * YEAR},
    {TimeUnit::Year, 10, 10 * YEAR},
    {TimeUnit::Year, 20, 20 * YEAR},
    {TimeUnit::Year, 50, 50 * YEAR},
    {TimeUnit::Year, 100, 100 * YEAR},
    {TimeUnit::Year, 200, 200 * YEAR},
    {TimeUnit::Year, 500, 500 * YEAR},
    {TimeUnit::Year, 1000, 1000 * YEAR},
    {TimeUnit::Year, 2000, 2000 * YEAR},
    {TimeUnit::Year, 5000, 5000 * YEAR},
};

Int64 floorToMultiple(Int64 value, Int64 divisor)
{
    Int64 remainder = value % divisor;
    if (remainder < 0)
        remainder += divisor;
    return value - remainder;
}

String formatDate(const DateLUTImpl & time_zone, DateLUTImpl::Time time)
{
    return time_zone.dateToString(time);
}

/// Sets the date as the second line of the labels of the ticks with a time of day:
/// at the first tick and at every tick where the date differs from the one of the previous tick.
void addDatesUnderTimes(VectorWithMemoryTracking<ChartTick> & ticks, const DateLUTImpl & time_zone)
{
    String previous_date;
    for (auto & tick : ticks)
    {
        String date = formatDate(time_zone, toTime(tick.value));
        if (date != previous_date)
            tick.sublabel = date;
        previous_date = std::move(date);
    }
}

/// The first time after `from` when the offset of the time zone is not the one at `from`.
/// The offset at `to` is already another one.
DateLUTImpl::Time firstTimeWithAnotherOffset(const DateLUTImpl & time_zone, DateLUTImpl::Time from, DateLUTImpl::Time to)
{
    auto offset = time_zone.timezoneOffset(from);
    while (to - from > 1)
    {
        auto middle = from + (to - from) / 2;
        if (time_zone.timezoneOffset(middle) == offset)
            from = middle;
        else
            to = middle;
    }
    return to;
}

VectorWithMemoryTracking<ChartTick> makeSubsecondTicks(Float64 min, Float64 max, size_t max_ticks, const DateLUTImpl & time_zone)
{
    VectorWithMemoryTracking<ChartTick> ticks;
    auto inner = chooseInnerTicks(min, max, max_ticks);
    int digits = std::clamp(decimalDigits(inner.step), 1, 9);

    for (Int64 i = 0; i < inner.count; ++i)
    {
        Float64 value = (inner.first + static_cast<Float64>(i)) * inner.step;
        Float64 whole = std::floor(value + EPSILON);
        auto time = toTime(whole);
        auto fraction = static_cast<UInt64>(std::llround(std::max(value - whole, 0.0) * std::pow(10.0, digits)));

        ticks.push_back({
            .value = value,
            .label = fmt::format("{:02}:{:02}:{:02}.{:0{}}",
                time_zone.toHour(time), time_zone.toMinute(time), time_zone.toSecond(time), fraction, digits),
            .sublabel = {}});
    }
    return ticks;
}

/// The ticks of a step: at the round times of the calendar and of the clock of the time zone that are inside the range.
/// There can be none.
VectorWithMemoryTracking<ChartTick> makeTicksOfTimeStep(const TimeStep & step, Float64 min, Float64 max, const DateLUTImpl & time_zone)
{
    VectorWithMemoryTracking<ChartTick> ticks;
    auto add = [&](DateLUTImpl::Time time, String label)
    {
        auto value = static_cast<Float64>(time);
        if (value < min || value > max || (!ticks.empty() && value <= ticks.back().value))
            return;
        ticks.push_back({.value = value, .label = std::move(label), .sublabel = {}});
    };

    auto min_time = toTime(min);
    auto max_time = toTime(max);

    switch (step.unit)
    {
        case TimeUnit::Year:
        {
            for (Int64 year = floorToMultiple(time_zone.toYear(min_time), step.count); year <= MAX_YEAR; year += step.count)
            {
                if (year < MIN_YEAR)
                    continue;
                auto time = time_zone.makeDateTime(static_cast<Int16>(year), 1, 1, 0, 0, 0);
                if (time > max_time)
                    break;
                add(time, fmt::format("{:04}", year));
            }
            break;
        }
        case TimeUnit::Month:
        {
            Int64 year = time_zone.toYear(min_time);
            Int64 month = floorToMultiple(time_zone.toMonth(min_time) - 1, step.count) + 1;
            while (year <= MAX_YEAR)
            {
                auto time = time_zone.makeDateTime(static_cast<Int16>(year), static_cast<UInt8>(month), 1, 0, 0, 0);
                if (time > max_time)
                    break;
                add(time, fmt::format("{:04}-{:02}", year, month));

                month += step.count;
                if (month > 12)
                {
                    month -= 12;
                    ++year;
                }
            }
            break;
        }
        case TimeUnit::Day:
        {
            Int64 first_day = time_zone.toDayNum(min_time).toUnderType();
            Int64 day = first_day;
            if (step.count == 7)
                day -= time_zone.toDayOfWeek(ExtendedDayNum(static_cast<Int32>(day))) - 1; /// Weeks start on Monday.
            else
                day = floorToMultiple(day, step.count);

            /// A day before the range has no tick. And it can be before the first day that has a date:
            /// then its time would be the time of that first day, as if it were inside the range.
            if (day < first_day)
                day += step.count;

            Int64 last_day = time_zone.toDayNum(max_time).toUnderType();
            for (; day <= last_day; day += step.count)
            {
                auto time = time_zone.fromDayNum(ExtendedDayNum(static_cast<Int32>(day)));
                add(time, formatDate(time_zone, time));
            }
            break;
        }
        case TimeUnit::Second:
        case TimeUnit::Minute:
        case TimeUnit::Hour:
        {
            /// The ticks are at the times when the clock of the time zone shows a round time of day, in the order
            /// of the time itself. So they stay round after the time zone changes its offset, the hour that is repeated
            /// when the clocks are set back has its ticks twice, and the hour that is skipped has none.
            /// Every step is a divisor of a day, so the time of day is round when the local time is.
            auto step_seconds = static_cast<Int64>(step.seconds);
            DateLUTImpl::Time time = min_time;
            while (time <= max_time)
            {
                auto offset = time_zone.timezoneOffset(time);
                Int64 local = time + offset;
                Int64 remainder = local - floorToMultiple(local, step_seconds);

                DateLUTImpl::Time next = time + step_seconds - remainder;
                if (remainder == 0)
                {
                    Int64 second_of_day = local - floorToMultiple(local, SECONDS_PER_DAY);
                    Int64 hour = second_of_day / 3600;
                    Int64 minute = second_of_day / 60 % 60;
                    Int64 second = second_of_day % 60;

                    add(time, step.unit == TimeUnit::Second
                        ? fmt::format("{:02}:{:02}:{:02}", hour, minute, second)
                        : fmt::format("{:02}:{:02}", hour, minute));
                }

                /// If the offset changes on the way, continue from the time of the change:
                /// the clock can show a round time right after it.
                if (time_zone.timezoneOffset(next) != offset)
                    next = firstTimeWithAnotherOffset(time_zone, time, next);
                time = next;
            }
            break;
        }
    }

    return ticks;
}

/// The label of a tick at an end of the range, which is not a round time.
String formatEndOfTimeRange(Float64 seconds, const DateLUTImpl & time_zone, bool has_time_of_day)
{
    Float64 whole = std::floor(seconds);
    auto time = toTime(whole);
    if (!has_time_of_day)
        return formatDate(time_zone, time);

    String res = fmt::format("{:02}:{:02}:{:02}", time_zone.toHour(time), time_zone.toMinute(time), time_zone.toSecond(time));
    auto microseconds = static_cast<UInt64>(std::clamp(std::floor((seconds - whole) * 1e6 + 0.5), 0.0, 999999.0));
    if (microseconds)
        res += trimTrailingZeros(fmt::format(".{:06}", microseconds));
    return res;
}

}


ChartLinearScale chooseLinearScale(Float64 min, Float64 max, size_t max_ticks)
{
    max_ticks = std::max<size_t>(max_ticks, 2);
    if (!(max > min))
        max = min + 1;

    /// The ticks are multiples of the step, so a scale that has values of both signs has a tick at zero
    /// between its ends: it cannot have fewer than three ticks. With two, no step would fit,
    /// until the step is so large that the smaller end of the range is lost in the precision.
    if (min < 0 && max > 0)
        max_ticks = std::max<size_t>(max_ticks, 3);

    ChartLinearScale res;
    /// Divide before subtracting: the difference of two finite numbers can be infinite.
    Float64 divisor = static_cast<Float64>(max_ticks - 1);
    forEachRoundStep(max / divisor - min / divisor, [&](Float64 step)
    {
        Float64 first = std::floor(min / step + EPSILON);
        Float64 last = std::max(std::ceil(max / step - EPSILON), first + 1);
        Float64 count = last - first + 1;
        if (count > static_cast<Float64>(max_ticks))
            return false;

        res.min = first * step;
        res.step = step;
        /// At least two ticks even if the step is lost in the precision of the values.
        res.count = static_cast<size_t>(std::max(count, 2.0));
        return true;
    });
    return res;
}

VectorWithMemoryTracking<ChartTick> makeLinearTicks(const ChartLinearScale & scale)
{
    Float64 magnitude = std::max(std::abs(scale.min), std::abs(scale.max()));

    VectorWithMemoryTracking<ChartTick> ticks;
    ticks.reserve(scale.count);
    for (size_t i = 0; i < scale.count; ++i)
    {
        Float64 value = scale.min + scale.step * static_cast<Float64>(i);
        ticks.push_back({.value = value, .label = formatAxisValue(value, scale.step, magnitude), .sublabel = {}});
    }
    return ticks;
}

VectorWithMemoryTracking<ChartTick> makeNumericTicks(Float64 min, Float64 max, size_t max_ticks)
{
    if (!(max > min))
        return {{.value = min, .label = formatChartNumber(min), .sublabel = {}}};

    auto inner = chooseInnerTicks(min, max, max_ticks);
    if (inner.count == 0)
        return {
            {.value = min, .label = formatChartNumber(min), .sublabel = {}},
            {.value = max, .label = formatChartNumber(max), .sublabel = {}}};

    Float64 last = inner.first + static_cast<Float64>(inner.count - 1);
    Float64 magnitude = std::max(std::abs(inner.first), std::abs(last)) * inner.step;

    VectorWithMemoryTracking<ChartTick> ticks;
    ticks.reserve(inner.count);
    for (Int64 i = 0; i < inner.count; ++i)
    {
        Float64 value = (inner.first + static_cast<Float64>(i)) * inner.step;
        ticks.push_back({.value = value, .label = formatAxisValue(value, inner.step, magnitude), .sublabel = {}});
    }
    return ticks;
}

VectorWithMemoryTracking<ChartTick> makeTimeTicks(Float64 min, Float64 max, size_t max_ticks, const DateLUTImpl & time_zone, bool has_time_of_day)
{
    max_ticks = std::max<size_t>(max_ticks, 2);
    min = std::clamp(min, MIN_TIME, MAX_TIME);
    max = std::clamp(max, MIN_TIME, MAX_TIME);

    VectorWithMemoryTracking<ChartTick> ticks;
    bool with_time_of_day = has_time_of_day;

    if (has_time_of_day && max - min < 2)
    {
        /// Less than two whole seconds: the ticks are at the fractions of a second.
        ticks = makeSubsecondTicks(min, max, max_ticks, time_zone);
    }
    else
    {
        /// The shortest step with no more ticks than there is a place for, by its approximate length.
        size_t first_index = 0;
        while (!has_time_of_day && TIME_STEPS[first_index].unit < TimeUnit::Day)
            ++first_index;

        size_t index = std::size(TIME_STEPS) - 1;
        for (size_t i = first_index; i < std::size(TIME_STEPS); ++i)
        {
            if (std::floor((max - min) / TIME_STEPS[i].seconds) + 1 <= static_cast<Float64>(max_ticks))
            {
                index = i;
                break;
            }
        }

        /// The ticks are at the round times, and a range can have none of them inside: there is no start of a quarter
        /// between January 2 and March 31. Then the ticks are of the next shorter step that has them.
        /// There are few of them: the range is shorter than the step that has none.
        while (true)
        {
            ticks = makeTicksOfTimeStep(TIME_STEPS[index], min, max, time_zone);
            if (!ticks.empty() || index == first_index)
                break;
            --index;
        }
        with_time_of_day = TIME_STEPS[index].unit < TimeUnit::Day;

        /// A shorter step can have more ticks than there is a place for: every second or every third of them is left.
        if (ticks.size() > max_ticks)
        {
            size_t period = (ticks.size() + max_ticks - 1) / max_ticks;
            VectorWithMemoryTracking<ChartTick> thinned;
            thinned.reserve(max_ticks);
            for (size_t i = 0; i < ticks.size(); i += period)
                thinned.push_back(std::move(ticks[i]));
            ticks = std::move(thinned);
        }
    }

    /// No round time inside the range at all: the ticks are at its ends, as on an axis of numbers.
    if (ticks.empty())
    {
        ticks.push_back({.value = min, .label = formatEndOfTimeRange(min, time_zone, has_time_of_day), .sublabel = {}});
        if (max > min)
            ticks.push_back({.value = max, .label = formatEndOfTimeRange(max, time_zone, has_time_of_day), .sublabel = {}});
    }

    if (with_time_of_day)
        addDatesUnderTimes(ticks, time_zone);
    return ticks;
}

String formatChartNumber(Float64 value)
{
    if (!std::isfinite(value))
        return fmt::format("{}", value);
    if (value == 0)
        return "0";

    Float64 magnitude = std::abs(value);
    if (magnitude >= 1e15)
        return fmt::format("{:g}", value);
    if (value == std::floor(value))
        return fmt::format("{:.0f}", value);
    if (magnitude >= 1e6)
        return trimTrailingZeros(fmt::format("{:.2f}", value));
    return fmt::format("{:.6g}", value);
}

String formatChartTime(Float64 seconds, const DateLUTImpl & time_zone, bool has_time_of_day, UInt32 scale)
{
    Float64 whole = std::floor(seconds);
    auto time = toTime(whole);
    if (!has_time_of_day)
        return formatDate(time_zone, time);

    String res = time_zone.timeToString(time);
    if (scale > 0)
    {
        int digits = static_cast<int>(std::min<UInt32>(scale, 6));
        Float64 multiplier = std::pow(10.0, digits);
        Float64 fraction = std::min(std::floor((seconds - whole) * multiplier + 0.5), multiplier - 1);
        res += fmt::format(".{:0{}}", static_cast<UInt64>(std::max(fraction, 0.0)), digits);
    }
    return res;
}

}
