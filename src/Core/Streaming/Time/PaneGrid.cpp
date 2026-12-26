#include <Core/Streaming/Time/PaneGrid.h>
#include <Core/Streaming/Settings.h>

#include <DataTypes/IDataType.h>

#include <Common/Exception.h>

#include <base/arithmeticOverflow.h>
#include <base/extended_types.h>

#include <chrono>
#include <limits>
#include <numeric>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STREAM;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{

Int128 toNanoseconds(UInt64 count, IntervalKind kind)
{
    return static_cast<Int128>(count) * kind.toAvgNanoseconds();
}

Int64 toUnits(UInt64 count, IntervalKind kind, const IDataType & time_attribute_type)
{
    return static_cast<Int64>(toNanoseconds(count, kind) / getTimeUnit(time_attribute_type).count());
}

void validateWindow(const WindowSettings & window, const IDataType & time_attribute_type)
{
    auto validate_interval = [&](UInt64 count, IntervalKind kind)
    {
        const auto interval = toNanoseconds(count, kind);
        const auto unit = getTimeUnit(time_attribute_type).count();

        const bool is_zero = count == 0;
        const bool is_variable_length = !kind.isFixedLength();
        const bool is_fractional = interval % unit != 0;
        const bool is_too_large = interval / unit > std::numeric_limits<Int64>::max();
        if (is_zero || is_variable_length || is_fractional || is_too_large)
            throw Exception(ErrorCodes::ILLEGAL_STREAM,
                "A window interval must be above zero and a whole number of units of the time attribute type: {} {} does not fit {}",
                count,
                kind.toKeyword(),
                time_attribute_type.getName());
    };
    validate_interval(window.size, window.size_kind);
    validate_interval(window.slide, window.slide_kind);

    const auto size = toUnits(window.size, window.size_kind, time_attribute_type);
    const auto slide = toUnits(window.slide, window.slide_kind, time_attribute_type);
    if (slide > size)
        throw Exception(ErrorCodes::ILLEGAL_STREAM,
            "The slide of a window, {} {}, cannot be above its size, {} {}: some rows would be in no window",
            window.slide,
            window.slide_kind.toKeyword(),
            window.size,
            window.size_kind.toKeyword());
}

Int64 addTimeUnits(Int64 value, Int64 delta)
{
    Int64 sum = 0;
    if (unlikely(common::addOverflow(value, delta, sum)))
        throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "A time of a stream is out of range: {} + {} does not fit Int64",
            value,
            delta);

    return sum;
}

PaneGrid makePaneGrid(const WindowSettings & window, const IDataType & time_attribute_type)
{
    const auto size = toUnits(window.size, window.size_kind, time_attribute_type);
    const auto slide = toUnits(window.slide, window.slide_kind, time_attribute_type);
    const auto pane = std::gcd(size, slide);
    return {size, slide, pane};
}

}

PaneGrid PaneGrid::create(const WindowSettings & window, const IDataType & time_attribute_type)
{
    validateWindow(window, time_attribute_type);
    return makePaneGrid(window, time_attribute_type);
}

Int64 paneStart(const PaneGrid & grid, Int64 value)
{
    const Int64 rounded_to_zero = value / grid.pane * grid.pane;
    if (rounded_to_zero > value)
        return addTimeUnits(rounded_to_zero, -grid.pane);
    else
        return rounded_to_zero;
}

Int64 paneEnd(const PaneGrid & grid, Int64 pane_start)
{
    return addTimeUnits(pane_start, grid.pane);
}

Int64 firstWindowStart(const PaneGrid & grid, Int64 value)
{
    const Int64 rounded_to_zero = value / grid.slide * grid.slide;
    if (rounded_to_zero > value)
        return addTimeUnits(rounded_to_zero, -grid.size);
    else
        return addTimeUnits(rounded_to_zero, grid.slide - grid.size);
}

Int64 nextWindowStart(const PaneGrid & grid, Int64 window_start)
{
    return addTimeUnits(window_start, grid.slide);
}

Int64 windowEnd(const PaneGrid & grid, Int64 window_start)
{
    return addTimeUnits(window_start, grid.size);
}

Int64 windowTimeAttribute(const PaneGrid & grid, Int64 window_start)
{
    return addTimeUnits(window_start, grid.size - 1);
}

}
