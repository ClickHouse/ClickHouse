#pragma once

#include <base/defines.h>
#include <base/types.h>

namespace DB
{

class Field;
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

/// The end of the pane that starts at pane_start.
ALWAYS_INLINE Int64 paneEnd(const PaneGrid & grid, Int64 pane_start);

/// The start of the first window that ends after value. For the start of a pane it is the first window that covers the pane.
ALWAYS_INLINE Int64 firstWindowStart(const PaneGrid & grid, Int64 value);

/// The start of the window that follows the window that starts at window_start.
ALWAYS_INLINE Int64 nextWindowStart(const PaneGrid & grid, Int64 window_start);

/// The end of the window that starts at window_start.
ALWAYS_INLINE Int64 windowEnd(const PaneGrid & grid, Int64 window_start);

/// The time attribute of the rows of the window that starts at window_start: the last unit of the window.
ALWAYS_INLINE Int64 windowTimeAttribute(const PaneGrid & grid, Int64 window_start);

/// Convert time attribute into the time unit.
ALWAYS_INLINE Int64 toTimeUnits(const Field & value, const IDataType & time_attribute_type);

/// The reverse of toTimeUnits.
ALWAYS_INLINE Field fromTimeUnits(Int64 units, const IDataType & time_attribute_type);

}
