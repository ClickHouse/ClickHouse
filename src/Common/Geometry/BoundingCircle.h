#pragma once

#include <Common/Geometry/Geometry.h>

/** The smallest circle that contains a geometry and the geometric median of points, in the plane,
  * with the behaviour of PostGIS 3.7: `ST_MinimumBoundingRadius`, `ST_MinimumBoundingCircle`, `ST_GeometricMedian`.
  */

namespace DB::Geo
{

/// `ST_MinimumBoundingRadius`: the centre and the radius of the smallest circle that contains all points of the geometry.
/// Returns false if the geometry is empty (PostGIS returns an empty point and the radius 0).
///
/// The circle is found exactly, up to the rounding of the calculations: by the algorithm of Welzl over the vertices
/// of the convex hull. The radius is then taken as the largest distance from the centre to the points,
/// so no point is outside of the circle. If a coordinate is NaN, the centre and the radius are NaN.
bool minimumBoundingCircleOf(const GeometryView & geometry, Point & center, Float64 & radius);

/// `ST_MinimumBoundingCircle`: the circle as a polygon of `4 * segments_per_quarter` segments: a `Polygon` of one ring
/// that starts from the top of the circle and goes clockwise. As in PostGIS, the sides of the polygon touch the circle
/// from the outside (its vertices are at the distance of radius / cos(pi / (4 * segments_per_quarter)) from the centre),
/// so the polygon contains the geometry.
/// If the radius is zero, the result is a `Point`; if the geometry is empty, it is a `Point` without points.
/// Otherwise throws an exception if `segments_per_quarter` is less than 1, as PostGIS reports an error,
/// or is more than a million.
void minimumBoundingCircle(const GeometryView & geometry, Int64 segments_per_quarter, Geometry & result);

/// The same with 48 segments per quarter of the circle, the default of PostGIS.
void minimumBoundingCircle(const GeometryView & geometry, Geometry & result);

/// `ST_GeometricMedian`: the point with the least sum of the distances to the points of a `Point` or a `MultiPoint`,
/// found as PostGIS does it: by the iterations of Weiszfeld from the average of the points, with the correction of
/// Vardi and Zhang when the estimate is one of the points. The iterations stop when the sum of the distances
/// decreases by less than `tolerance`, and the result is the estimate before that step. So the result is as approximate
/// as the one of PostGIS, and it is the same up to the rounding of the calculations, including where PostGIS
/// is peculiar: equal points pull as one point; an estimate that all points are nearer than 2.2e-16 to
/// (or farther than 4.5e15 from) is final; a `Point` is returned as it is, with no iterations.
///
/// Returns false if the geometry is empty (PostGIS returns an empty point).
/// After `max_iterations` iterations the last estimate is returned, or, if `fail_if_not_converged`,
/// an exception is thrown. Throws an exception if the geometry is of another type, or if `tolerance` or
/// `max_iterations` are negative, as PostGIS reports an error. With a tolerance of zero the iterations stop only when
/// the sum increases because of the rounding, and with NaN they never stop before `max_iterations`.
///
/// One iteration takes time proportional to the number of points, so the time is limited by
/// `max_iterations` * the number of points. The iterations stop when the estimate does not move at all.
bool geometricMedian(
    const GeometryView & geometry, Float64 tolerance, Int64 max_iterations, bool fail_if_not_converged, Point & result);

/// The same with the defaults of PostGIS: the tolerance is 1e-6 of the smaller side of the bounding box of the points
/// (of the box in single precision, as PostGIS keeps it) but not less than 1e-8, up to 10000 iterations,
/// no exception if they did not converge.
bool geometricMedian(const GeometryView & geometry, Point & result);

}
