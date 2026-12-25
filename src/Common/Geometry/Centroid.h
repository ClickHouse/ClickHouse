#pragma once

#include <Common/Geometry/Geometry.h>

/** The centroid and a point on the surface as PostGIS 3.7 returns them (`ST_Centroid`, `ST_PointOnSurface`), in the plane.
  *
  * Rings are closed (the last point repeats the first one) in any orientation; coordinates are finite.
  *
  * The centroid and the point on the surface are the ones of GEOS, which PostGIS calls: the algorithms are
  * `Centroid`, `InteriorPointArea`, `InteriorPointLine` and `InteriorPointPoint` of JTS, with the same operations
  * in the same order, so the coordinates are the same bit for bit.
  */

namespace DB::Geo
{

/// `ST_Centroid`. Returns false if the geometry is empty (PostGIS returns an empty point).
///
/// - Polygons: the centre of mass of the area. The orientation of the rings does not matter: the exterior rings count
///   as positive, the holes as negative. If the total area is zero (all points of every ring are on one line),
///   the rings are measured as lines.
/// - Lines: the average of the middles of the segments weighted by their lengths. If the total length is zero,
///   the lines are measured as points (the first point of each).
/// - Points: the average of the coordinates; a point that is repeated counts as many times.
bool centroidOf(const GeometryView & geometry, Point & result);

/// `ST_PointOnSurface`: a point that is certainly in the geometry. Returns false if the geometry is empty
/// (PostGIS returns an empty point).
///
/// - Polygons: the middle of the widest piece of a horizontal line inside a polygon. The line of a polygon is halfway
///   between the two vertices that are the nearest to the middle of its bounding box from above and from below (so that
///   it passes through no vertex); of several polygons the one with the widest piece gives the point.
///   A polygon of zero area gives its first point.
/// - Lines: the vertex that is the nearest to the centroid, among the vertices that are not the ends of the lines;
///   if there are none, among the ends.
/// - Points: the point that is the nearest to the centroid.
/// Of several points at the same distance the first one is taken.
bool pointOnSurfaceOf(const GeometryView & geometry, Point & result);

}
