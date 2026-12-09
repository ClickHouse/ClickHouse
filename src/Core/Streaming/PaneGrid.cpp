#include <Core/Streaming/PaneGrid.h>
#include <Core/Streaming/Settings.h>

#include <DataTypes/DataTypeDateTime64.h>

#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/intExp10.h>

#include <chrono>
#include <limits>
#include <numeric>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_STREAM;
    extern const int LOGICAL_ERROR;
}

namespace
{

std::chrono::nanoseconds getUnit(const IDataType & time_attribute_type)
{
    switch (time_attribute_type.getTypeId())
    {
        case TypeIndex::Date:
        case TypeIndex::Date32:
            return std::chrono::days(1);
        case TypeIndex::DateTime:
            return std::chrono::seconds(1);
        case TypeIndex::DateTime64:
            return std::chrono::nanoseconds(std::chrono::seconds(1)) / intExp10(assert_cast<const DataTypeDateTime64 &>(time_attribute_type).getScale());
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected time attribute type {}", time_attribute_type.getName());
    }
}

Int64 toUnits(UInt64 count, IntervalKind kind, const IDataType & time_attribute_type)
{
    const auto units_per_interval = std::chrono::nanoseconds(kind.toAvgNanoseconds()) / getUnit(time_attribute_type);
    return static_cast<Int64>(count * static_cast<UInt64>(units_per_interval));
}

void validateWindow(const WindowSettings & window, const IDataType & time_attribute_type)
{
    const auto unit = getUnit(time_attribute_type);

    auto validate_interval = [&](UInt64 count, IntervalKind kind)
    {
        const auto interval = std::chrono::nanoseconds(kind.toAvgNanoseconds());

        const bool is_zero = count == 0;
        const bool is_variable_length = !kind.isFixedLength();
        const bool is_fractional = interval % unit != std::chrono::nanoseconds::zero();
        const bool is_too_large = !is_fractional && count > static_cast<UInt64>(std::numeric_limits<Int64>::max() / (interval / unit));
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

}
