#pragma once

#include <Common/Geometry/Types.h>

namespace DB
{
struct CancellationBudget;
}

namespace DB::Geo
{

/// The region covered by an odd number of `rings` (the even-odd rule), as polygons with integer coordinates that are
/// valid in the sense of the OGC Simple Features and of the Mapbox Vector Tile specification: the rings are simple
/// (no self-intersection or self-tangency) and closed, without repeated or collinear points; every polygon is an exterior
/// ring followed by its holes, which are inside it and outside each other. Rings can touch other rings at single points.
///
/// The segments are snap rounded: each one is replaced by the path through the centers of the pixels it crosses that
/// contain a vertex or an intersection of the segments (pixels are the unit squares `[x - 1/2, x + 1/2) x [y - 1/2, y + 1/2)`
/// around the integer points), so every point of the result is less than a pixel away from the exact region.
///
/// The rings can have any orientation and be open or closed. The result replaces the content of `result`.
/// Precondition: every coordinate is an integer with absolute value at most 2^31.
/// `cancellation`, if not null, is charged with the work, so that a long call can be cancelled.
void snapRoundRings(const Vector<Ring> & rings, MultiPolygon & result, CancellationBudget * cancellation = nullptr);

}
