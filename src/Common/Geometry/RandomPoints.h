#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** `ST_GeneratePoints` of PostGIS: random points that are uniformly distributed inside a polygon or a multi-polygon.
  *
  * Rejection sampling (points of the bounding box are kept if they are inside the polygon) takes the more time
  * the thinner the polygon is relative to its bounding box, without a bound. So it is not used:
  * the polygons are triangulated (`triangulatePolygonAny`: any triangles that cover the polygons will do, so it is
  * the cheaper triangulation, not the one of `ST_TriangulatePolygon`), a triangle is chosen with the probability
  * proportional to its area (by a table of aliases: Walker's method as constructed by Vose, constant time per choice),
  * and a point is chosen uniformly inside the triangle. So the time is the time of the triangulation plus a constant
  * per point, whatever the shape is, and no point is thrown away. The triangles of all polygons of a multi-polygon
  * are in one table, so the points are distributed over the polygons by area, and there are exactly as many points
  * as asked for (PostGIS rounds the number of points of every polygon of a multi-polygon on its own, so their sum
  * can differ, and it returns no points for a triangle that is a few units of the last place wide).
  *
  * Every point is inside the polygon or on its boundary: the coordinates of a point are rounded, so it is checked
  * against its triangle with the exact predicate and chosen again if it is outside. In a triangle that is so thin
  * that there is no room for a point between its sides (several attempts fail), a vertex of the triangle is taken.
  * This holds while the coordinates are in the range where the predicates are exact (`isInExactRange`).
  *
  * The sequence of points is determined by the seed and it is the same on all platforms: the generator is
  * xoshiro256** (Blackman, Vigna), seeded by SplitMix64, and no functions of the standard library whose results
  * can differ are used. It is not the sequence of PostGIS.
  *
  * The polygons are expected to be valid, and it is not checked. For a polygon that is not valid:
  * - If the triangulation cannot cut it into triangles, it throws the exception `BAD_ARGUMENTS` (a ring that crosses
  *   itself like a bowtie, a hole that is not inside of its exterior ring). PostGIS returns points for most of such
  *   polygons.
  * - If it finds triangles, they are used as they are, although they can overlap: every triangle gets points by its
  *   area, so a place gets as many times more points as there are triangles over it. For a ring that goes around
  *   a place twice it is twice the points, where PostGIS returns none; for polygons of a multi-polygon that overlap
  *   it is twice the points in the common part, as in PostGIS. Every point is in a triangle of three vertices
  *   of one polygon. There is no exception here, because the result is as meaningful as the polygon is.
  * - If the triangulation finds no triangle with an area (a ring that goes there and back along the same lines),
  *   the polygon has no area, as the polygons whose exterior ring is on one line: such polygons get no points.
  */

namespace DB::Geo
{

/// `ST_GeneratePoints(polygon, point_count)`: `point_count` points as a `MultiPoint`. PostGIS takes a random seed
/// for every call; here the caller gives it (any number).
///
/// Returns false (PostGIS returns `NULL`) if `point_count` is not positive, if the geometry is empty, or if it is
/// a multi-polygon none of whose polygons has an area. As in PostGIS, the exception `BAD_ARGUMENTS` is thrown
/// for a geometry that is not areal (unless `point_count` is negative) and for a polygon without area.
/// More points than `max_random_points` is the exception `TOO_LARGE_ARRAY_SIZE`.
bool generatePoints(const GeometryView & polygon, Int64 point_count, UInt64 seed, Geometry & result);

/// The maximum of `point_count`: a `MultiPoint` of 160 MB.
inline constexpr Int64 max_random_points = 10'000'000;

/// `ST_GeneratePoints(polygon, point_count, seed)`: the same with the seed of the user, which must be positive
/// as in PostGIS (the exception `BAD_ARGUMENTS` otherwise, unless `point_count` is negative).
bool generatePointsSeeded(const GeometryView & polygon, Int64 point_count, Int64 seed, Geometry & result);

}
