#pragma once

#include <Common/Geometry/Geometry.h>

/** The division of a geometry into pieces that have few points, in the plane: `ST_Subdivide` of PostGIS 3.7.
  *
  * A geometry that has more than `max_vertices` points is cut in two by a vertical or a horizontal line
  * (across the longer side of its bounding box), and the same is done with the halves, up to 50 times in depth.
  * A line and a set of points are cut in the middle of the bounding box; a polygon is cut through the vertex that
  * is the nearest to the middle (so the cut adds less points), or in the middle if this vertex is on a side
  * of the bounding box. The vertex is taken from the exterior ring, or from the biggest hole if the holes together
  * have not less points than the exterior ring.
  *
  * The pieces are single geometries: every polygon of a multi-polygon and every line of a multi-line is divided
  * by itself, and a half that falls apart gives several pieces. Only a set of points stays a set of points:
  * if it is divided, a piece has every point once, in the order of the coordinates (a piece of one point is a point).
  * The pieces go in the order of the division: of every cut, first everything of the half with the lesser coordinates.
  *
  * The pieces together are the geometry, and they have no common parts but the borders of the cuts:
  * a point of a set of points and a segment of a line that are on a line of a cut go to the half with the lesser
  * coordinates only (PostGIS gives them to both halves).
  *
  * As in PostGIS, the points of a line or of a ring of a half that are on the segment between their neighbours
  * are removed (a geometry that is not divided keeps such points), but not the first point of a ring of the polygon
  * as it is given (the second point, if the exterior ring is given counterclockwise or a hole clockwise): PostGIS keeps
  * the first point of a ring of a half, and this is where it begins it. Whether a point is on a segment is decided exactly;
  * PostGIS calculates it in floating point and can keep such a point if the coordinates have many digits.
  * PostGIS also keeps the point where it begins a ring of a half, which can be a vertex on the line of a cut.
  * The two pieces of a closed line at its first point are one piece.
  *
  * Rings are closed, in any orientation; coordinates are finite.
  */

namespace DB::Geo
{

/// `ST_Subdivide(geometry, max_vertices)`: the pieces are written to `result`.
///
/// A geometry that has at most `max_vertices` points gives itself, unchanged (but every polygon of a multi-polygon
/// and every line of a multi-line is a piece). A geometry without points gives no pieces.
/// The pieces of a polygon that is cut are polygons with the exterior rings clockwise and the holes counterclockwise.
///
/// A piece can have more than `max_vertices` points only if the geometry cannot be divided further: it is a line
/// or a polygon whose points are all on one point, or the depth of the division has reached 50.
///
/// Throws an exception with the code `BAD_ARGUMENTS` if `max_vertices` is less than 5 (a rectangle has five points),
/// or if a geometry that has to be divided has a coordinate that is NaN (PostGIS gives an error as well).
void subdivide(const GeometryView & geometry, Int64 max_vertices, Vector<Geometry> & result);

}
