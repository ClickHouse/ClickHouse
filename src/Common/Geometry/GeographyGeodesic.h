#pragma once

#include <base/types.h>

/** Geodesics (the shortest paths) on the WGS 84 spheroid: the inverse problem (the distance and the azimuths between
  * two points), the direct problem (the point at a distance along an azimuth) and the area under a geodesic,
  * which gives the area of a polygon.
  *
  * The algorithms are from C. F. F. Karney, "Algorithms for geodesics", J. Geodesy 87, 43-55 (2013),
  * https://doi.org/10.1007/s00190-012-0578-z, and the code follows the implementation by the author of the paper,
  * GeographicLib (`geodesic.c`, https://github.com/geographiclib/geographiclib-c, the MIT license), with its series
  * of the 6-th order. PostGIS calculates on the spheroid with the same library, so the results are the ones of PostGIS
  * up to the last bits.
  *
  * This is not `Geodesic.h`: that one reproduces Boost.Geometry bit for bit, with its deviations from GeographicLib
  * (a shorter series along the meridians, no result for some nearly antipodal points), and has only the distance.
  * Here the solution is complete and accurate (about 15 nanometers) for all pairs of points.
  *
  * Angles are in degrees, distances in meters, areas in square meters. A longitude can be any finite number;
  * a latitude must be in [-90, 90], otherwise the results are NaN. No function loops without a bound.
  */

namespace DB::Geo
{

/// The WGS 84 spheroid.
inline constexpr Float64 wgs84_equatorial_radius = 6378137.0;
inline constexpr Float64 wgs84_flattening = 1 / 298.257223563;
inline constexpr Float64 wgs84_polar_radius = wgs84_equatorial_radius * (1 - wgs84_flattening);
/// The radius of the sphere that PostGIS takes for the calculations "on the sphere": (2 * a + b) / 3.
inline constexpr Float64 wgs84_mean_radius = (2 * wgs84_equatorial_radius + wgs84_polar_radius) / 3;
/// The area of the spheroid.
extern const Float64 wgs84_area;

struct GeodesicInverse
{
    /// The length of the geodesic.
    Float64 distance = 0;
    /// The sines and the cosines of the azimuths of the geodesic at the first and at the second point
    /// (the direction at the second point continues the geodesic beyond it). An azimuth is counted clockwise from the north.
    Float64 sin_azimuth1 = 0;
    Float64 cos_azimuth1 = 1;
    Float64 sin_azimuth2 = 0;
    Float64 cos_azimuth2 = 1;
    /// The area between the geodesic and the equator: of the quadrilateral with the corners (lon1, 0), (lon1, lat1),
    /// (lon2, lat2), (lon2, 0); positive if the corners are in the clockwise order. Only if it was asked for.
    Float64 area = 0;
};

/// The inverse problem: the geodesic between two points.
void geodesicInverse(
    Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2, bool with_area, GeodesicInverse & result);

/// Only the distance.
Float64 geodesicInverseDistance(Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2);

/// The angle in degrees in [-180, 180] by its sine and cosine (they need not be normalized).
Float64 geodesicAngleDegrees(Float64 sine, Float64 cosine);

/// A geodesic that starts in a point with an azimuth: gives the points at distances from the start.
/// It is faster to ask one line for many points than to solve the direct problem for every point.
class GeodesicLine
{
public:
    /// The azimuth is in degrees.
    GeodesicLine(Float64 longitude1, Float64 latitude1, Float64 azimuth1);
    /// The azimuth is given by its sine and cosine, as the inverse problem returns it.
    GeodesicLine(Float64 longitude1, Float64 latitude1, Float64 sin_azimuth1, Float64 cos_azimuth1);

    /// The point at the distance from the start (a negative distance goes backwards).
    /// The longitude is in [-180, 180].
    void position(Float64 distance, Float64 & longitude2, Float64 & latitude2) const;

private:
    static constexpr size_t order = 6;

    Float64 lon1 = 0;
    Float64 salp0 = 0;
    Float64 calp0 = 0;
    Float64 ssig1 = 0;
    Float64 csig1 = 0;
    Float64 somg1 = 0;
    Float64 comg1 = 0;
    Float64 a1m1 = 0;
    Float64 b11 = 0;
    Float64 stau1 = 0;
    Float64 ctau1 = 0;
    Float64 a3c = 0;
    Float64 b31 = 0;
    Float64 c1pa[order + 1]{};
    Float64 c3a[order]{};

    void init(Float64 longitude1, Float64 latitude1, Float64 salp1, Float64 calp1);
};

/// The direct problem: the point at the distance from a point along the azimuth (in degrees).
void geodesicDirect(
    Float64 longitude1, Float64 latitude1, Float64 azimuth1, Float64 distance, Float64 & longitude2, Float64 & latitude2);

/** The area and the perimeter of a polygon whose edges are geodesics, by the points of its boundary.
  * Add the points of a ring one by one (the closing point may repeat the first one or be omitted), then ask for the results.
  */
class GeodesicPolygonArea
{
public:
    void add(Float64 longitude, Float64 latitude);

    /// The signed area of the ring: positive if the ring is counterclockwise; it is in (-area0 / 2, area0 / 2],
    /// where area0 is the area of the spheroid, so its absolute value is the area of the smaller
    /// of the two parts into which the ring divides the spheroid.
    [[nodiscard]] Float64 signedArea() const;

    /// The sum of the lengths of the edges, including the one that closes the ring.
    [[nodiscard]] Float64 perimeter() const;

private:
    /// A sum of numbers with its rounding error.
    struct Accumulator
    {
        Float64 sum = 0;
        Float64 error = 0;

        void add(Float64 value);
    };

    size_t count = 0;
    Float64 lon0 = 0;
    Float64 lat0 = 0;
    Float64 lon = 0;
    Float64 lat = 0;
    Accumulator area_sum;
    Accumulator perimeter_sum;
    /// How many times the boundary crossed the prime meridian (eastwards minus westwards).
    Int64 crossings = 0;
};

}
