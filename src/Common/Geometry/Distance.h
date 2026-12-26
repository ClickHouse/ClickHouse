#pragma once

#include <Common/Geometry/Types.h>

/** The distance between two geometries, with the same results as `boost::geometry::distance` (Boost.Geometry 1.90,
  * default strategies) for every pair of a multi-point, a line string, a multi-line string, a ring, a polygon and
  * a multi-polygon, in the plane and on the unit sphere.
  *
  * Boost.Geometry does not calculate the minimum over all pairs of points of the two geometries. It takes the points or
  * the segments of one geometry (the one with less of them; the points if it is a multi-point), and for every point or
  * segment of the other geometry it searches the nearest of them with an R-tree; the smallest of the found distances
  * is the result, and a distance that is zero within the tolerance is the result at once.
  *
  * On the sphere the bound that the search of the R-tree prunes with (the distance from a segment or a point to a box
  * of longitudes and latitudes) is not always a lower bound, so the search can miss the nearest segment, and the result
  * can be greater than the true distance, if the geometry in the tree has more than eight points or segments (up to
  * eight are compared one by one). To give the same results, the same tree is built here and searched in the same
  * order. The order depends on `std::nth_element` and on the heap algorithms of the standard library,
  * which are called here in the same way, so the results are the same with the same standard library.
  *
  * In the plane no case is known where the search misses the nearest segment, but it is not assumed: the minimum over
  * all pairs is found in a faster way, and it is taken for the result only after the search for the segment that gives it
  * has found it; otherwise the tree is searched for every segment as well.
  *
  * The result depends on the types of the geometries (`GeometryView::type`), not only on their points:
  * two geometries of different types are taken in the order of the types, two geometries of the same type
  * in the order of the arguments, so only the former case is symmetric bit for bit.
  */

namespace DB::Geo
{

/// Boost.Geometry starts with the test whether the geometries intersect, and returns zero if they do, in two cases:
/// both geometries are areal; one is areal and the other one is linear. This test is not done here:
/// the caller does it (and returns zero) before `distanceOfDisjoint`. For the other pairs of types (with a multi-point,
/// or both linear) there is no such test: `distanceOfDisjoint` alone gives the result.
///
/// Boost.Geometry tests the linear geometry against the areal one, and two areal geometries in the order
/// polygon, multi-polygon, ring (two geometries of the same type in the order of the arguments).
inline bool distanceStartsWithIntersectionTest(GeometryType a, GeometryType b)
{
    auto is_areal = [](GeometryType type)
    {
        return type == GeometryType::Ring || type == GeometryType::Polygon || type == GeometryType::MultiPolygon;
    };
    auto is_linear = [](GeometryType type)
    {
        return type == GeometryType::LineString || type == GeometryType::MultiLineString;
    };
    return (is_areal(a) && (is_areal(b) || is_linear(b))) || (is_areal(b) && is_linear(a));
}

/// The distance between two geometries: zero if they intersect (see `distanceStartsWithIntersectionTest`).
/// The types of the geometries are `MultiPoint`, `LineString`, `MultiLineString`, `Ring`, `Polygon` or `MultiPolygon`;
/// rings are expected to be closed and oriented (by `correct`).
/// Throws an exception with the code `BAD_ARGUMENTS` if one of the geometries has no points.
template <typename CS>
Float64 distance(const GeometryView & a, const GeometryView & b);

/// The distance between two geometries, given that they do not intersect if `distanceStartsWithIntersectionTest`
/// (otherwise nothing is assumed). The types of the geometries are `MultiPoint`, `LineString`, `MultiLineString`,
/// `Ring`, `Polygon` or `MultiPolygon`; rings are expected to be closed and oriented (by `correct`), as for Boost.Geometry.
///
/// Throws an exception with the code `BAD_ARGUMENTS` if one of the geometries has no points,
/// as Boost.Geometry does (it does it before the test for intersection).
template <typename CS>
Float64 distanceOfDisjoint(const GeometryView & a, const GeometryView & b);

/// The distance between the boundaries of two areal geometries that do not intersect: the same value as
/// `boost::geometry::distance` returns for them. (For geometries that intersect it returns 0; the caller checks that.)
template <typename CS>
Float64 distanceBetweenBoundaries(const GeometryView & a, const GeometryView & b);

}
