#pragma once

#include <Common/Geometry/Types.h>

namespace DB::Geo
{

/// The convex hull of the points of a geometry in Cartesian coordinates, as a closed clockwise ring:
/// the same ring as `boost::geometry::convex_hull` writes to the exterior ring of its output polygon.
/// Of an areal geometry only the exterior rings are taken, as Boost.Geometry does.
///
/// The ring starts from the leftmost point (the lowest of them), goes over the upper side to the rightmost point
/// (the highest of them), returns over the lower side and ends with the first point again. It has no repeated points
/// and no points inside its edges. If all points are on one line (or there is one point), the ring has four points:
/// the leftmost one, the rightmost one, and the leftmost one two more times. Without points the ring is empty.
///
/// The points are compared exactly, there is no tolerance, and the side of a point relative to a line is found exactly
/// (see `sideExact`) unless the coordinates are so large or so small that their products overflow or underflow:
/// then the ring is still the same as of Boost.Geometry, also for infinite coordinates.
/// A NaN coordinate has no place in the order of points, so if there is one, the ring is left empty.
///
/// `hull` is also the working memory, so it must not be the storage of the points of `geometry`;
/// its capacity grows to the number of the points of the geometry plus four.
void convexHull(const GeometryView & geometry, Ring & hull);

}
