#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>


class DateLUTImpl;

namespace DB
{

struct ChartTick
{
    Float64 value = 0;
    String label;
    /// A second line under the label: the date under a time of day, at the first tick and where the date changes.
    String sublabel;
};

/// Evenly spaced round values: `count` of them, from `min`, with the step `step`.
struct ChartLinearScale
{
    Float64 min = 0;
    Float64 step = 1;
    size_t count = 2;

    [[nodiscard]] Float64 max() const { return min + step * static_cast<Float64>(count - 1); }
};

/// The scale with the smallest round step (1, 2 or 5 times a power of ten) that covers [min, max]
/// with at most `max_ticks` values, the first and the last of which are the ends of the scale.
ChartLinearScale chooseLinearScale(Float64 min, Float64 max, size_t max_ticks);

/// The ticks of a scale, labelled in one style.
VectorWithMemoryTracking<ChartTick> makeLinearTicks(const ChartLinearScale & scale);

/// Round values inside [min, max], at most `max_ticks` of them. Unlike a scale, they do not have to include the ends.
VectorWithMemoryTracking<ChartTick> makeNumericTicks(Float64 min, Float64 max, size_t max_ticks);

/// The ticks of a time axis inside [min, max] (in seconds since the epoch), at the boundaries of
/// calendar units in the time zone: at most `max_ticks` of them.
VectorWithMemoryTracking<ChartTick> makeTimeTicks(Float64 min, Float64 max, size_t max_ticks, const DateLUTImpl & time_zone, bool has_time_of_day);

/// A number as it is shown next to a mark or in a tooltip.
String formatChartNumber(Float64 value);

/// A point in time as it is shown in a tooltip: a date, or a date with time and `scale` digits of the fraction of a second.
String formatChartTime(Float64 seconds, const DateLUTImpl & time_zone, bool has_time_of_day, UInt32 scale);

}
