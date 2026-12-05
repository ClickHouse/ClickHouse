#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** The concave hull of polygons: `ST_ConcaveHull` of PostGIS for a polygonal geometry.
  *
  * The hull is the polygons together with the "fill" between them: the space around and between the polygons is
  * triangulated (the constrained Delaunay triangulation of a large rectangle with the polygons as its holes, see
  * `PolygonTriangulation.h`), and the triangles are removed from the outside inwards while the edge that a triangle
  * shows to the outside is longer than the target length. What is left of the triangles is united with the polygons.
  * So the polygons are never cut, and the vertices of the hull are vertices of the polygons.
  *
  * The method follows `ConcaveHullOfPolygons` of the JTS Topology Suite, which GEOS, and so PostGIS, implements too.
  */

namespace DB::Geo
{

/// `length_ratio` is from 0 to 1 (otherwise the exception `BAD_ARGUMENTS`): the target length is that fraction of the way
/// from the shortest to the longest edge of the triangles between the polygons. 0 gives the polygons themselves,
/// 1 gives their convex hull (with the holes of the polygons, and with the vertices of the polygons that are on it).
/// With `allow_holes` the triangles with an edge longer than the target length are removed inside the hull as well.
///
/// The result is a `Polygon` if it is one polygon and a `MultiPolygon` otherwise (the polygons that the fill does
/// not connect stay separate, and they can touch each other in a vertex); the exterior rings are clockwise, the holes
/// are counterclockwise. The polygons that the fill reaches come first, the other ones follow in their order, each
/// from its first point. An empty geometry and polygons without area give an empty `Polygon`. If nothing is filled,
/// the result is the geometry as it is.
///
/// The polygons must be a valid `MultiPolygon`. If a vertex of a polygon is on an edge of another polygon and the fill
/// reaches that edge, the result is the exception `BAD_ARGUMENTS` (PostGIS reports an error too): add the vertex
/// to the edge. Polygons that overlap give an unspecified result or the exception.
void concaveHullOfPolygons(const GeometryView & geometry, Float64 length_ratio, bool allow_holes, Geometry & result);

}
