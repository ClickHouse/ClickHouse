#pragma once

#include <Common/Geometry/Types.h>

#include <optional>
#include <span>

/** The maximum inscribed circle of polygons and the largest empty circle of a set of obstacles
  * (`ST_MaximumInscribedCircle` and `ST_LargestEmptyCircle` of PostGIS), in Cartesian coordinates.
  *
  * Both are found by a search over square cells (as in JTS `MaximumInscribedCircle` and `LargestEmptyCircle`, which
  * GEOS and so PostGIS follow): the cell that can contain the best center is taken from a priority queue and split in four
  * until no cell can improve the radius by more than the tolerance. So the center is a center of a cell (or the first
  * candidate: a point inside the polygons, the centroid of the obstacles), and the radius is less than the largest
  * possible one by at most the tolerance.
  *
  * The cells are visited in the order in which PostGIS visits them, and the distances are calculated by the same
  * formulas, so the center is the same point as in PostGIS, not only a point that is as good. The nearest point may be
  * another one if several points of the boundary are at the same distance from the center: of them, the one on the
  * first segment (or the first point) in the order of the geometry is returned.
  *
  * The default tolerance is the one of PostGIS: the larger side of the bounding box divided by 1000, where the box is
  * the one PostGIS keeps with a geometry: of the exterior rings only (if the geometry is areal), in single precision
  * and rounded outwards. So it is a little larger than a thousandth of the exact box if the coordinates are not numbers
  * of single precision, it is not zero for one point with such coordinates, and it is zero if all the coordinates
  * are beyond the range of single precision.
  *
  * The search stops after 2000 + 2000 * max(1, min(50, floor(ln(diagonal / tolerance)))) cells, where the diagonal
  * is of the bounding box: at most 102000 cells taken and four times as many in the queue, whatever the input is.
  * (It is the limit of JTS, except for the bound of 50 on the logarithm, which JTS has not.)
  *
  * The results are the same on all platforms: only the basic operations and the square root are used.
  * They are not meaningful if the squares of the coordinates overflow or underflow (as in PostGIS, which returns
  * errors, NaN or circles that are far from the best ones then).
  */

namespace DB::Geo
{

/// The largest circle inside an areal geometry (`Ring`, `Polygon`, `MultiPolygon`): its center, the point of the boundary
/// that is nearest to the center, and the radius (the distance between the two).
///
/// - A geometry without points: returns false (PostGIS returns `POINT EMPTY`, `POINT EMPTY`, 0).
/// - A geometry that is not areal (points, lines): the result of `largestEmptyCircle(geometry, 0, nullptr, ...)`,
///   the largest empty circle with the center in its convex hull, as in PostGIS.
/// - A geometry of zero area (the areas of the exterior rings minus the areas of the holes): the center and
///   the nearest point are its first point, the radius is 0.
/// - A `Polygon` (or a `Ring`), but not a `MultiPolygon`, that is a triangle or a convex quadrilateral without holes
///   is solved exactly: the center of a triangle is its incenter, and `nearest` is its projection on the first side.
/// - Otherwise the search with the default tolerance. If the tolerance is zero (all the coordinates are beyond the range
///   of single precision), it is an exception (`BAD_ARGUMENTS`), as it is an error in PostGIS.
///
/// The geometry is not required to be valid: the inside is defined by the even-odd rule over all rings.
bool maximumInscribedCircle(const GeometryView & geometry, Point & center, Point & nearest, Float64 & radius);

/// The parts of the result of `maximumInscribedCircle` as separate functions.
/// For a geometry without points the center and the nearest point are "no result" (false) and the radius is 0.
bool maximumInscribedCircleCenter(const GeometryView & geometry, Point & result);
bool maximumInscribedCircleNearest(const GeometryView & geometry, Point & result);
std::optional<Float64> maximumInscribedCircleRadius(const GeometryView & geometry);

/// The largest circle that has no point of `geometry` (the obstacles) inside and whose center is in `boundary`
/// or on its border: its center, the point of the obstacles that is nearest to the center, and the radius.
///
/// - A geometry without points: returns false (PostGIS returns `POINT EMPTY`, `POINT EMPTY`, 0), whatever the boundary is.
/// - The obstacles are the points of a point-like geometry, the lines of a linear one, and the polygons of an areal one
///   with their insides (by the even-odd rule over all rings): the center is never strictly inside a polygon,
///   unless nothing else is in the boundary; then the radius is the distance to the rings.
/// - `boundary` is an areal geometry. If it is `nullptr` or has no points, it is the convex hull of the obstacles
///   (of the exterior rings, if they are polygons). If that hull has no area (one point, or all points on one line),
///   the center and the nearest point are the first point of the geometry and the radius is 0.
/// - A boundary with points that is not areal or has zero area is an exception (`BAD_ARGUMENTS`), as in PostGIS.
///   Its validity is not checked (PostGIS has an error for an invalid boundary): its inside is defined by the even-odd
///   rule over all rings.
/// - A `tolerance` that is not positive stands for the default one (of the obstacles, not of the boundary).
///   If it is still zero (the obstacles are in one point, or all their coordinates are beyond the range of single
///   precision), the search has no steps: the center is the centroid of the obstacles, even if it is outside
///   the boundary, as in PostGIS. So the result for one point is that point and the radius 0.
/// - A `tolerance` that is NaN or infinite is not an error (as in PostGIS): no cell is split, and the center is the better
///   one of the centroid of the obstacles and the center of the bounding box of the boundary.
bool largestEmptyCircle(
    const GeometryView & geometry, Float64 tolerance, const GeometryView * boundary, Point & center, Point & nearest, Float64 & radius);

/// `largestEmptyCircle` for the obstacles that are the members of a collection: points, lines and polygons together.
/// PostGIS takes a collection so, and its `ST_MaximumInscribedCircle` of a collection, also of polygons only,
/// is this circle with the default tolerance and without a boundary.
///
/// - The polygons are obstacles with their insides, and the polygons of a collection can overlap: a point is inside
///   if it is inside their union.
/// - The first candidate for the center is the centroid of the members of the highest dimension that the collection
///   has, the default tolerance is the one of the bounding box of all members, and the boundary, if it is not given,
///   is the convex hull of all of them.
/// - If that hull has no area, the center and the nearest point are the first point of the first member that has one.
/// - Of several points of the members that are equally near to the center, the nearest point is one of the members
///   of the dimension (points, lines or polygons) that is the first in the collection.
bool largestEmptyCircleOfCollection(
    std::span<const GeometryView> members, Float64 tolerance, const GeometryView * boundary, Point & center, Point & nearest,
    Float64 & radius);

/// The parts of the result of `largestEmptyCircle` as separate functions, one for every list of arguments of
/// `ST_LargestEmptyCircle(geometry [, tolerance [, boundary]])`.
/// For a geometry without points the center and the nearest point are "no result" (false) and the radius is 0.
bool largestEmptyCircleCenter(const GeometryView & geometry, Point & result);
bool largestEmptyCircleCenterWithTolerance(const GeometryView & geometry, Float64 tolerance, Point & result);
bool largestEmptyCircleCenterWithBoundary(const GeometryView & geometry, Float64 tolerance, const GeometryView & boundary, Point & result);

bool largestEmptyCircleNearest(const GeometryView & geometry, Point & result);
bool largestEmptyCircleNearestWithTolerance(const GeometryView & geometry, Float64 tolerance, Point & result);
bool largestEmptyCircleNearestWithBoundary(const GeometryView & geometry, Float64 tolerance, const GeometryView & boundary, Point & result);

std::optional<Float64> largestEmptyCircleRadius(const GeometryView & geometry);
std::optional<Float64> largestEmptyCircleRadiusWithTolerance(const GeometryView & geometry, Float64 tolerance);
std::optional<Float64> largestEmptyCircleRadiusWithBoundary(
    const GeometryView & geometry, Float64 tolerance, const GeometryView & boundary);

}
