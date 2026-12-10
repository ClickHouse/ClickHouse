#pragma once

#include <Common/Geometry/Types.h>

namespace DB
{
struct CancellationBudget;
}

namespace DB::Geo
{

/// The part of `box` covered by an odd number of `rings` (the even-odd rule), as valid polygons: without
/// self-intersections, with the holes inside their exterior rings. The rings can have any orientation, be open or closed
/// and intersect themselves; rings with fewer than three distinct non-collinear points are ignored.
/// The result replaces the content of `result`; every ring of it is closed.
/// The same results as wagyu 0.5.0 (`clip_type_intersection`, `fill_type_even_odd` for both, `reverse_output = false`).
/// Precondition: every coordinate of the rings and of the box is an integer with absolute value at most 2^31, and on each
/// axis the coordinates (of the rings and of the box together) span at most 2^31. Beyond 2^31 the rounding of the
/// intersections in `Float64` can merge distinct points.
/// `cancellation`, if not null, is charged with the work, so that a long call can be cancelled.
/// The rings are taken by value: each one is freed as soon as it is converted.
void clipRingsByBox(Vector<Ring> rings, const Box & box, MultiPolygon & result, CancellationBudget * cancellation = nullptr);

}
