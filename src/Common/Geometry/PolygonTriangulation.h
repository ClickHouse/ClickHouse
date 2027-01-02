#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

#include <limits>

/** Triangulation of polygons: `ST_TriangulatePolygon` of PostGIS.
  *
  * Every polygon of the geometry is split into triangles whose vertices are the vertices of the polygon, and the
  * triangulation is the constrained Delaunay triangulation of the polygon, as far as the flips of the edges reach it:
  * the holes are joined to the exterior ring by bridges, the ears of the resulting ring are cut one by one, and
  * the edges inside the polygon are flipped while a neighbour triangle has its opposite vertex strictly inside
  * the circle of a triangle (at most 200 passes).
  *
  * The method and all of its choices (the order of the holes, where a bridge goes, the order of the ears, the order of
  * the flips) follow the JTS Topology Suite (`ConstrainedDelaunayTriangulator`, `PolygonHoleJoiner`,
  * `PolygonEarClipper`, `TriDelaunayImprover`), which GEOS, and so PostGIS, implements too: the triangles are the
  * same, in the same order, with the same first vertex, except where the four vertices of two neighbour triangles
  * are on one circle or nearly so. There the choice between the two diagonals depends on rounding. The orientation
  * is exact, and an edge is flipped only if the vertex is inside the circle by more than the rounding error of
  * the calculation can be: vertices that are exactly on one circle (grids) never cause a flip, the flips cannot go
  * in a cycle, and the result does not depend on the platform. PostGIS sometimes chooses the other diagonal there.
  *
  * The ears are searched as in JTS, by going around the ring again and again, so the time is quadratic for polygons
  * that are long corridors (a spiral or a comb of 100 000 vertices takes seconds, less than in PostGIS);
  * for other shapes it is close to linear.
  *
  * The polygons are expected to be valid. For a polygon that is not, the result is unspecified triangles or the
  * exception `BAD_ARGUMENTS` (PostGIS reports an error for the same polygons): for example if a hole is outside of
  * the exterior ring or crosses it, or the exterior ring crosses itself.
  */

namespace DB::Geo
{

namespace PolygonTriangulation
{
/// In `triangle_neighbors`: there is no triangle on the other side of the edge.
inline constexpr UInt32 no_triangle = std::numeric_limits<UInt32>::max();
}

/// The triangles of the polygons of the geometry as a `MultiPolygon`, one polygon of four points per triangle,
/// clockwise, in the order of the polygons of the geometry. PostGIS returns them as a `GEOMETRYCOLLECTION` of
/// polygons in the same order. A geometry that is not areal, or is empty, gives an empty `MultiPolygon`
/// (PostGIS: `GEOMETRYCOLLECTION EMPTY`).
void triangulatePolygon(const GeometryView & geometry, Geometry & result);

/// The same triangles without building geometries: `triangle_vertex_indexes` has three indexes into `vertices`
/// per triangle (clockwise, the same first vertex as above). `vertices` are the distinct vertices of every polygon,
/// polygon after polygon, sorted by `x`, then `y` inside a polygon (with the points where a ring touches an edge
/// of another ring of the polygon: such an edge is split there); the equal points of different polygons are different vertices.
void triangulatePolygon(const GeometryView & geometry, Vector<Point> & vertices, Vector<UInt32> & triangle_vertex_indexes);

/// The same, with the neighbours of the triangles: `triangle_neighbors[3 * t + i]` is the triangle on the other side
/// of the edge of the triangle `t` from its vertex `i` to its vertex `(i + 1) % 3`, or
/// `PolygonTriangulation::no_triangle`.
/// The triangles on the two sides of a bridge to a hole are neighbours; the triangles of different polygons are not.
void triangulatePolygon(
    const GeometryView & geometry, Vector<Point> & vertices, Vector<UInt32> & triangle_vertex_indexes, Vector<UInt32> & triangle_neighbors);

/// Some triangulation of the same polygons, for a caller that needs triangles which cover the polygons and does not
/// need the ones of PostGIS: the output is as of `triangulatePolygon(geometry, vertices, triangle_vertex_indexes)`,
/// with other triangles (the same `vertices`, the same number of triangles for a valid polygon, clockwise).
/// A corner is tested for being an ear only when it has changed, and the triangulation is not improved towards
/// the Delaunay one. It takes less time, and the time is not quadratic for long corridors.
void triangulatePolygonAny(const GeometryView & geometry, Vector<Point> & vertices, Vector<UInt32> & triangle_vertex_indexes);

}
