#pragma once

#include <Common/Geometry/Geometry.h>

#include <optional>

/** Directions and angles between points in the plane, with the behaviour of PostGIS 3.7:
  * `ST_Azimuth`, `ST_Angle`, `ST_Project` (of the `geometry` type, not of `geography`).
  *
  * An azimuth is the angle in radians from the direction of the Y axis ("north") clockwise: 0 is up,
  * pi / 2 is to the right, pi is down, 3 * pi / 2 is to the left. It is in [0, 2 * pi).
  *
  * The arguments that are points must be of the type `Point`: the functions throw an exception with the code
  * `BAD_ARGUMENTS` for other types, as PostGIS reports an error.
  */

namespace DB::Geo
{

/// `ST_Azimuth`: the azimuth of the direction from the point `from` to the point `to`.
/// NULL if the points are equal. Throws an exception if a point is empty, as PostGIS reports an error.
std::optional<Float64> azimuth(const GeometryView & from, const GeometryView & to);

/// `ST_Angle(p1, p2, p3)`: the angle at `p2` from the direction to `p1` clockwise to the direction to `p3`:
/// the azimuth of `p2 -> p3` minus the azimuth of `p2 -> p1`, in [0, 2 * pi).
/// NULL if `p2` is equal to `p1` or to `p3`. Throws an exception if a point is empty.
std::optional<Float64> angle(const GeometryView & p1, const GeometryView & p2, const GeometryView & p3);

/// `ST_Angle(p1, p2, p3, p4)`: the angle from the direction `p1 -> p2` clockwise to the direction `p3 -> p4`,
/// in [0, 2 * pi). NULL if `p1` = `p2` or `p3` = `p4`.
/// If `p4` is an empty point, it is the same as the function of three points, as in PostGIS (where it is the default
/// value of the argument). Throws an exception if another point is empty.
std::optional<Float64> angle(const GeometryView & p1, const GeometryView & p2, const GeometryView & p3, const GeometryView & p4);

/// `ST_Angle(line1, line2)`: the angle from the direction of the first line clockwise to the direction of the second one,
/// where the direction of a line is from its first point to its last point.
/// NULL if an argument is not a `LineString`, is empty, or its first and last points are equal.
std::optional<Float64> angle(const GeometryView & line1, const GeometryView & line2);

/// `ST_Project(point, distance, azimuth)`: the point at the distance from the point in the direction of the azimuth
/// (any number of radians; a negative distance goes the opposite way).
/// Returns false (NULL) if the point is empty. If the azimuth is not finite, the coordinates of the result are NaN.
/// The azimuth is reduced to one turn exactly. PostGIS gives the same up to about 2^31 turns (1.3e10 radians);
/// its results for larger azimuths are less accurate, and they are not reproduced.
bool project(const GeometryView & point, Float64 distance, Float64 azimuth, Point & result);

/// `ST_Project(from, to, distance)`: the point at the distance from `to` further along the direction from `from` to `to`.
/// If the points are equal, there is no direction, and the result is `to`.
/// Returns false (NULL) if a point is empty.
bool project(const GeometryView & from, const GeometryView & to, Float64 distance, Point & result);

}
