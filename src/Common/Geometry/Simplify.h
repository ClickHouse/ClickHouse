#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** Simplification and smoothing of lines and rings: `ST_Simplify`, `ST_SimplifyVW` and `ST_ChaikinSmoothing` of PostGIS.
  *
  * The functions reproduce the reference implementation point for point: the same points are removed, in the same
  * order of decisions, with the same rules for equal distances and equal areas (they were found by experiments,
  * see the comments in `Simplify.cpp`). Every line and every ring is processed on its own, so the result of
  * a polygon can be invalid (rings can cross after simplification), as in PostGIS.
  *
  * A geometry of points is returned as it is. A `Ring` is processed as a polygon of one ring, and the result is a `Polygon`.
  * The functions return false where PostGIS returns `NULL`.
  */

namespace DB::Geo
{

/// `ST_Simplify(geometry, tolerance)`: the Douglas-Peucker algorithm. A point is kept if it is farther than
/// the tolerance from the segment between the kept points around it. With the tolerance 0 only the points
/// that are exactly inside the segment between their neighbours are removed.
/// A line that collapses to two equal points, and a polygon whose exterior ring collapses to less than four points
/// are removed (the result is `NULL` if nothing is left); a hole that collapses is removed from its polygon.
/// A geometry from which the simplification removes no point is returned as it is: with its empty elements
/// and with its lines of two equal points, which are removed like the collapsed ones otherwise.
bool simplify(const GeometryView & geometry, Float64 tolerance, Geometry & result);

/// `ST_Simplify(geometry, tolerance, preserve_collapsed)`: with `preserve_collapsed` a line that collapses is kept
/// as its two end points, and the exterior ring of a polygon keeps at least four points.
bool simplifyPreserveCollapsed(const GeometryView & geometry, Float64 tolerance, bool preserve_collapsed, Geometry & result);

/// `ST_SimplifyVW(geometry, area_tolerance)`: the Visvalingam-Whyatt algorithm. The point with the smallest
/// triangle of it and its two neighbours is removed again and again, and a point stays in the result if the area
/// of its triangle at the moment of its removal (not less than of the points removed before it) is not less than
/// the tolerance. The exterior ring of a polygon keeps at least four points and a line two, unless the tolerance
/// is greater than everything (`NaN`, infinity): then lines become empty and polygons are removed.
/// The empty elements of a multi-geometry stay, unless all of them are empty: then the result has no elements.
bool simplifyVW(const GeometryView & geometry, Float64 area_tolerance, Geometry & result);

/// `ST_ChaikinSmoothing(geometry)`, one iteration: every vertex is replaced by two points at 1/4 of the edges
/// from it. The end points of lines stay; the first vertex of a ring is replaced as any other.
/// The empty elements of a multi-geometry stay, unless all of them are empty: then the result has no elements.
void chaikinSmoothing(const GeometryView & geometry, Geometry & result);

/// `ST_ChaikinSmoothing(geometry, iterations)`: from 1 to 5 iterations, otherwise the exception `BAD_ARGUMENTS`
/// (not for geometries of points: they are returned before the check, as in PostGIS).
void chaikinSmoothingIterations(const GeometryView & geometry, Int64 iterations, Geometry & result);

/// `ST_ChaikinSmoothing(geometry, iterations, preserve_end_points)`: with `preserve_end_points` the first vertex
/// of every ring stays, as the end points of a line.
void chaikinSmoothingPreserveEndPoints(const GeometryView & geometry, Int64 iterations, bool preserve_end_points, Geometry & result);

}
