#pragma once

#include <Common/Geometry/Types.h>

#include <span>

/** Lengths of geodesics (the shortest paths) on the WGS 84 spheroid, the model of the Earth used by GPS.
  *
  * The algorithm is from C. F. F. Karney, "Algorithms for geodesics", J. Geodesy 87, 43-55 (2013).
  * The results reproduce, bit for bit, the results of Boost.Geometry with `strategy::karney`,
  * including the cases where they are not the best possible:
  *
  * - the distance between points of one meridian (or of two opposite meridians, when the line goes through a pole)
  *   is calculated by a shorter series for the meridian arc, with an error of up to 2.5 micrometers.
  *   The longitudes are compared with a tolerance: a difference of up to 1.27e-14 degrees is ignored;
  *
  * - the result is NaN for some pairs of nearly antipodal points: the latitudes are 45 and -45 degrees,
  *   or they are opposite up to the last bits but not exactly, and the longitude difference is in the narrow range
  *   where the algorithm starts with the azimuth of exactly 90 degrees (the width of the range is about 1.5e-5
  *   of its distance from 180 degrees). For the latitudes of 45 and -45 degrees it is the range from 179.57271343
  *   to 179.57271980 degrees: for example, the points (0, 45) and (179.572715, -45).
  *   For these latitudes, just above this range the search for the azimuth does not converge and stops at the limit
  *   of iterations; the result is still accurate to a fraction of a millimeter.
  */

namespace DB::Geo
{

/// The length in meters of the geodesic between two points of the WGS 84 spheroid; longitudes and latitudes are in degrees.
/// Karney's algorithm, with the same results as Boost.Geometry's `strategy::karney`.
///
/// A longitude can have any finite value: it is taken modulo 360 degrees, but a large value loses precision in conversions,
/// so wrap it to [-180, 180] with `std::remainder` first. For a NaN or infinite coordinate, or for a latitude
/// outside [-90, 90], the result is unspecified (a number or NaN, in bounded time), so check the coordinates before the call.
Float64 geodesicDistance(Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2);

/// The sum of the geodesic distances between the consecutive points of a line:
/// the same as `boost::geometry::length` of a linestring with the geographic length strategy.
/// It is zero for a line of less than two points.
Float64 geodesicLength(PointsView line);

/// The sum of the lengths of several lines: the same as `boost::geometry::length` of a multi-linestring.
/// It can differ in the last bit from the sum of the results of `geodesicLength` for the lines:
/// the total is accumulated with a higher precision and is rounded once.
Float64 geodesicLength(std::span<const Part> lines);

}
