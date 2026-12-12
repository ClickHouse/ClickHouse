#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

namespace DB::Geo
{

/** `ST_SimplifyPolygonHull`: a simplification of a polygon or a multi-polygon that keeps a subset of its vertices
  * and either contains the polygon (the outer hull, `is_outer = true`) or is contained in it (the inner hull).
  *
  * The outer hull removes the concave corners of the exterior rings, the ones with the least area of the corner
  * triangle first, as long as the triangle contains no other vertex (of this ring, and of the other rings that it
  * could run into); the convex corners stay, so the result is between the polygon and its convex hull.
  * The holes get the opposite treatment (they shrink). The inner hull does the reverse: exterior rings shrink
  * by their convex corners and holes grow. The polygons of the result do not overlap if the ones of the input do not.
  *
  * `vertex_fraction` is the target number of the vertices of every ring as a fraction of what it has: 1 returns
  * the geometry as it is, 0 the most simplified one. Its sign is ignored, and it is limited to 1.
  *
  * The algorithm and its results are the ones of PostGIS (GEOS, `PolygonHullSimplifier` of JTS), vertex for vertex:
  * - A ring is reduced until it has less than `ceil(vertex_fraction * n)` vertices, where `n` is the number of its
  *   vertices (without the closing point), or until no corner can be removed, but not below three vertices:
  *   so it ends with one vertex less than that number when it can.
  * - The rings of the result are oriented, whatever the input: for the outer hull the exterior rings are clockwise
  *   and the holes counterclockwise (the convention of the kernel); for the inner hull it is the opposite,
  *   as in PostGIS. A ring starts from the first of the vertices it keeps, in the order of the input ring read
  *   in that direction. With `vertex_fraction = 1` the geometry is returned untouched, in the orientation it has.
  * - Equal points that are next to each other in a ring of the result are written once.
  * - The orientation of a ring is found from its highest corner, as GEOS does; for a ring that crosses itself
  *   it can be the opposite of the sign of its area, and the hull is then made on the wrong side.
  * - The result has the type of the input: a `MultiPolygon` stays one even with one polygon, and its empty
  *   polygons stay empty polygons.
  * - If `vertex_fraction` is NaN, the rings are only oriented.
  *
  * Exceptions (`BAD_ARGUMENTS`): the geometry is not areal (PostGIS: "Input geometry must be polygonal");
  * a ring whose points are all equal (PostGIS fails on it too).
  *
  * The input may be invalid: the result is then defined by the algorithm, and the function always terminates.
  * A ring that is not closed is taken as if it were closed, and a polygon whose exterior ring is empty is empty.
  * The orientation tests are exact (`sideExact`) while the coordinates are in its range (magnitudes up to 2^505,
  * about 1e152); beyond it they are not, in PostGIS they are not either, and the two results can differ.
  *
  * The vertices inside a corner are found with a spatial index, so the time is about `n log n` unless the corner
  * triangles are large compared to the distances between the vertices.
  *
  * `result` must not be the storage of the points of `geometry`.
  */
void simplifyPolygonHull(const GeometryView & geometry, Float64 vertex_fraction, bool is_outer, Geometry & result);

/// The outer hull.
void simplifyPolygonHull(const GeometryView & geometry, Float64 vertex_fraction, Geometry & result);

}
