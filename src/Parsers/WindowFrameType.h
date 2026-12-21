#pragma once

#include <cstdint>

namespace DB
{

/// The unit of a window frame and the kind of its boundaries, as written in a query.
enum class WindowFrameType : uint8_t { ROWS, GROUPS, RANGE };
enum class WindowFrameBoundaryType : uint8_t { Unbounded, Current, Offset };

}
