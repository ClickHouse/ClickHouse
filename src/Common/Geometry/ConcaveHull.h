#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** The concave hull of a geometry (`ST_ConcaveHull` of PostGIS).
  *
  * For points and lines it is the algorithm of `ConcaveHull` of JTS, which GEOS (and so PostGIS) follows:
  * the Delaunay triangulation of the distinct vertices is eroded from its border, the triangle with the longest
  * border edge first, while that edge is not shorter than the target length and the removal neither disconnects the
  * triangulation nor leaves a vertex out. The target length is
  * `shortest + ratio * (longest - shortest)` of the edges of the triangulation: with the ratio 1 nothing is removed
  * (the result is the convex hull), with 0 everything that can be removed is. If holes are allowed, the triangles
  * inside with an edge that is not shorter than the target length, which touch neither the border nor another hole,
  * are eroded in the same way, every hole from its first triangle.
  *
  * For polygons (`Polygon`, `MultiPolygon`, `Ring`) it is the hull that contains the polygons, `ConcaveHullOfPolygons`
  * of JTS: see `ConcaveHullOfPolygons.h`.
  *
  * The result for points and lines is the one of PostGIS, with the same vertices in the same order:
  * - a `Polygon`: its exterior ring is clockwise and its holes are counterclockwise;
  * - a `Point` if there is one distinct point; a `LineString` of two points if all points are on one line
  *   (from the lower end; two distinct points: in the order of the input);
  * - an empty `Polygon` for an empty geometry.
  *
  * Differences from PostGIS:
  * - The triangulation is built with exact predicates (see `Triangulation.h`), so for points that are on one circle
  *   or on one line only within the rounding errors the triangles, and then the hull, can differ. For points that are
  *   nearly on one line PostGIS can return a ring that crosses itself, or fail if holes are allowed
  *   (`TopologyException`); here the result is a polygon without self-intersections.
  * - Whether all points are on one line is decided exactly. PostGIS decides it in double-double arithmetic, which is
  *   not exact, so for such points with long mantissas it can return a polygon without area instead of the line.
  * - If holes are allowed and several triangles that can start a hole have the same longest edge and the same area
  *   (a regular grid, integer coordinates), PostGIS takes them in the order that its sort leaves them in, which is not
  *   stable; here they are taken in the order of the triangulation. Then the holes can be other ones.
  *   (The order of the removal of the triangles with equal border edges and areas along the border and inside a hole
  *   is the order of a binary heap, the same as in PostGIS.)
  * - JTS starts the holes from the largest triangles; PostGIS starts them from the smallest ones, and so does this code.
  *
  * An exception (`BAD_ARGUMENTS`) is thrown if the ratio is not in the range [0, 1] (a NaN works as 0, as in PostGIS).
  */

namespace DB::Geo
{

/// `ST_ConcaveHull(g, ratio, allow_holes)`.
void concaveHull(const GeometryView & geometry, Float64 ratio, bool allow_holes, Geometry & result);

/// `ST_ConcaveHull(g, ratio)`: without holes.
void concaveHull(const GeometryView & geometry, Float64 ratio, Geometry & result);

}
