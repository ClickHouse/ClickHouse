#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** The convex hull and the oriented envelope as geometries of the type that fits them:
  * `ST_ConvexHull` and `ST_OrientedEnvelope` of PostGIS.
  */

namespace DB::Geo
{

/// `ST_ConvexHull(geometry)`. The type of the result depends on the points:
/// - no points: the geometry as it is (a ring as a `Polygon`);
/// - one distinct point: a `Point`;
/// - points on one line: a `LineString` of two points: of exactly two distinct points in the order of their
///   first occurrence, otherwise from the lowest point (the leftmost of the lowest) to the other end;
/// - otherwise a `Polygon` of one closed clockwise ring that starts from the lowest point (the leftmost of the lowest)
///   and has no points inside its edges.
/// The vertices are the ones of `convexHull` of `ConvexHull.h`, so the hull is exact, and only the exterior rings
/// of polygons are looked at.
void convexHullGeometry(const GeometryView & geometry, Geometry & result);

/// Replaces a convex ring (as `convexHull` returns it: closed, clockwise) by the rectangle of the smallest area
/// that contains it, found with rotating calipers: a closed clockwise ring of five points that starts from the leftmost
/// corner (the lowest of them). Points on one line give a rectangle of zero width, one point gives five equal points,
/// and an empty ring stays empty. This is the calculation of the function `polygonMinimumRotatedRectangleCartesian`.
void minimumRotatedRectangle(Ring & ring);

/// `ST_OrientedEnvelope(geometry)`: the rectangle of the smallest area that contains the geometry, which can be rotated.
/// - no points: an empty `Polygon`;
/// - one distinct point: a `Point`;
/// - points on one line: a `LineString` from the leftmost point (the lowest of the leftmost) to the other end;
/// - otherwise a `Polygon` of one closed clockwise ring of five points. One side of the rectangle is on an edge of
///   the convex hull, and the ring starts from the corner behind the start of this edge, as in PostGIS; if several
///   edges give rectangles of the same area, the first edge of the clockwise hull from its lowest point is taken.
/// The corners are calculated as in `minimumRotatedRectangle`, so they can differ from the ones of PostGIS in the last
/// digits, and when two edges give rectangles whose areas differ only by rounding, another of them can be chosen.
void orientedEnvelope(const GeometryView & geometry, Geometry & result);

}
