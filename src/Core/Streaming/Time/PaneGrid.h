#pragma once

#include <Core/Streaming/Time/TimeUnits.h>

#include <base/defines.h>
#include <base/types.h>

namespace DB
{

class IDataType;
struct WindowSettings;

/// A window in the unit of the time attribute type: days for Date and Date32, seconds for DateTime, ticks for DateTime64.
///
///     time      0     2     4     6     8     10    12
///     panes     |-----|-----|-----|-----|-----|-----|   pane = gcd(size, slide) = 2
///     windows         [-----------------)               size = 6
///                                 [-----------------)
///                                       |<--------->|   slide = 4
struct PaneGrid
{
    Int64 size = 0;
    Int64 slide = 0;
    Int64 pane = 0;

public:
    static PaneGrid create(const WindowSettings & window, const IDataType & time_attribute_type);
};

/// The start of the pane that holds value.
ALWAYS_INLINE Int64 paneStart(const PaneGrid & grid, Int64 value);

}
