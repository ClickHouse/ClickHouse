#pragma once

#include <Common/Geometry/Geometry.h>

#include <memory>
#include <optional>

/** Measures and constructions on the surface of the Earth, with the behaviour of the functions of PostGIS 3.7
  * for the `geography` type (`ST_Distance`, `ST_DWithin`, `ST_Area`, `ST_Length`, `ST_Perimeter`, `ST_Azimuth`,
  * `ST_Project`, `ST_Segmentize`, `ST_LineInterpolatePoint`, `ST_LineInterpolatePoints`, `ST_LineLocatePoint`,
  * `ST_LineSubstring`, `ST_ClosestPoint`, `ST_ShortestLine`, `ST_Intersects`) and of `ST_DistanceSphere`,
  * `ST_DistanceSpheroid`.
  *
  * The coordinates of the points are the longitude and the latitude in degrees. The results are in meters,
  * square meters and radians. Where PostGIS has the argument `use_spheroid`, there are two functions:
  * `...Spheroid` calculates on the WGS 84 spheroid and `...Sphere` on the sphere with the radius 6371008.771415 m
  * (the mean radius of the spheroid, (2 * a + b) / 3).
  *
  * An edge of a line or of a polygon is the shortest path between its ends (an arc of a great circle on the sphere);
  * it must be shorter than a half of a great circle. The interior of a ring is the smaller of the two parts into which
  * it divides the surface, whatever its orientation is, so a polygon can contain a pole or cross the antimeridian,
  * but it cannot be larger than a hemisphere.
  *
  * Coordinates out of the ranges are brought to them as PostGIS does it when it makes a `geography`: a longitude
  * is taken modulo 360 degrees to (-180, 180] (the values -180 and 180 themselves are kept), and a latitude
  * is taken modulo 360 degrees and then reflected from the poles (91 becomes 89, and the longitude does not change).
  * The coordinates must be finite.
  *
  * As PostGIS does, the functions that find the nearest points of two geometries (the distance, `ST_ClosestPoint`,
  * `ST_ShortestLine`, `ST_LineLocatePoint`) find them on the sphere, where the edges are arcs of great circles,
  * and the functions for the spheroid then measure the geodesic between these two points. So for the geometries
  * that are not points the result for the spheroid is not exactly the shortest geodesic between them
  * (the difference is up to about 0.2 % of the distance from a point to an edge). And if several pairs of points
  * are the nearest on the sphere (a point at the same distance from two edges, a point at the pole of the great circle
  * of an edge), any of them can be found, here and in PostGIS, and the distances on the spheroid between them
  * differ by up to 0.5 %.
  *
  * Two points are one point, as in PostGIS, if their longitudes in radians differ by no more than 5e-14 and their
  * latitudes do (about 0.3 micrometers; the longitudes -180 and 180 are one longitude). The distance between them
  * is zero, they intersect, and there is no azimuth from one to the other. Near the poles, the points with different
  * longitudes are also one point if they are within 5e-14 m from each other.
  *
  * An empty geometry gives no result (NULL in PostGIS): `std::nullopt` or `false`. What is an error in PostGIS
  * is the exception `BAD_ARGUMENTS` here, and so is a number that is not finite where PostGIS returns something
  * of no meaning for it (a NaN fraction, an infinite azimuth, a negative radius). A result that would not fit
  * in the memory is the exception `TOO_LARGE_ARRAY_SIZE`.
  */

namespace DB::Geo
{

/// `ST_Distance(geography, geography, use_spheroid = true)` and `ST_DistanceSpheroid(geometry, geometry)`:
/// the distance between the nearest points of two geometries of any types; zero if they intersect
/// (also if one is inside a polygon of the other). The result is rounded to 1e-8 m, as `ST_Distance` does it.
/// (`ST_DistanceSpheroid` of PostGIS does not round it, and returns -1 instead of NULL for an empty geometry.)
std::optional<Float64> distanceSpheroid(const GeometryView & a, const GeometryView & b);

/// `ST_Distance(geography, geography, false)` and `ST_DistanceSphere(geometry, geometry)`.
std::optional<Float64> distanceSphere(const GeometryView & a, const GeometryView & b);

/// `ST_DistanceSphere(geometry, geometry, radius)`: on the sphere of the given radius. The result is not rounded.
/// NULL for an empty geometry (PostGIS returns -1). Throws an exception if the radius is negative or not finite.
std::optional<Float64> distanceSphereWithRadius(const GeometryView & a, const GeometryView & b, Float64 radius);

/// `ST_DWithin(geography, geography, distance, use_spheroid)`: the distance between the geometries is not more than
/// `distance`. False if a geometry is empty.
bool isWithinDistanceSpheroid(const GeometryView & a, const GeometryView & b, Float64 distance);
bool isWithinDistanceSphere(const GeometryView & a, const GeometryView & b, Float64 distance);

/// `ST_ClosestPoint(geography, geography, use_spheroid)`: the point of `a` that is the nearest to `b`.
/// If the geometries intersect, it is a point of their intersection: a point of one of them that is inside
/// a polygon of the other one, or a point where their edges cross.
/// The two functions give the same point: the nearest points are found on the sphere.
bool closestPointSpheroid(const GeometryView & a, const GeometryView & b, Point & result);
bool closestPointSphere(const GeometryView & a, const GeometryView & b, Point & result);

/// `ST_ShortestLine(geography, geography, use_spheroid)`: the line of two points, the nearest points of `a` and of `b`.
bool shortestLineSpheroid(const GeometryView & a, const GeometryView & b, Geometry & result);
bool shortestLineSphere(const GeometryView & a, const GeometryView & b, Geometry & result);

/// `ST_Area(geography, use_spheroid)`: the area of the polygons, the holes subtracted; 0 for the other types.
/// It does not depend on the orientation of the rings. The edges are geodesics of the spheroid.
/// Throws an exception if the holes of the polygons are larger than the polygons.
///
/// `areaSphere` is what PostGIS 3.7 returns for `use_spheroid = false`. It is not the area on the sphere:
/// it is the area on the spheroid multiplied by (6371008.771415 / 6378137)^2, the area on a spheroid with the flattening
/// of WGS 84 and the mean radius as the equatorial one. The area on the sphere differs from it by up to 0.5 %.
Float64 areaSpheroid(const GeometryView & geometry);
Float64 areaSphere(const GeometryView & geometry);

/// `ST_Perimeter(geography, use_spheroid)`: the length of the boundary of the polygons; 0 for the other types.
Float64 perimeterSpheroid(const GeometryView & geometry);
Float64 perimeterSphere(const GeometryView & geometry);

/// `ST_Length(geography, use_spheroid)`: the length of the lines; 0 for the other types.
Float64 lengthSpheroid(const GeometryView & geometry);
Float64 lengthSphere(const GeometryView & geometry);

/// `ST_Azimuth(geography, geography)`: the azimuth of the geodesic from the first point to the second one at the first
/// point, in radians in [0, 2 * pi), clockwise from the north. NULL if the points are the same (their coordinates differ
/// by no more than 5e-14 degrees). Throws an exception if an argument is not a point or is an empty point.
std::optional<Float64> azimuthSpheroid(const GeometryView & from, const GeometryView & to);

/// `ST_Project(geography, distance, azimuth)`: the point at the distance in meters from the point along the geodesic
/// with the azimuth in radians. A negative distance goes the opposite way. Throws an exception if the argument
/// is not a point or is an empty point, if the distance is more than a half of the circumference of the sphere
/// (20015114.35 m), and if the distance or the azimuth is not finite.
void projectSpheroid(const GeometryView & point, Float64 distance, Float64 azimuth, Point & result);

/// `ST_Project(geography, geography, distance)`: the point at the distance from the point `to` along the azimuth
/// of the geodesic from `from` to `to`. With no distance (not more than 5e-14 m) it is the point `to`, whatever `from`
/// is; NULL if `to` is an empty point then. NULL if the points are the same and the distance is not zero
/// (PostGIS returns a point of NaN). Throws an exception if an argument is not a point, if the distance is not zero
/// and a point is empty, and for the distances for which the function above does.
bool projectSpheroid(const GeometryView & from, const GeometryView & to, Float64 distance, Point & result);

/// The most points of a result of `segmentizeSphere` and of `lineInterpolatePoints...`: a larger result
/// is the exception `TOO_LARGE_ARRAY_SIZE`.
inline constexpr UInt64 max_geography_result_points = 10'000'000;

/// `ST_Segmentize(geography, max_segment_length)`: every edge that is longer than `max_segment_length` meters
/// on the sphere is divided into 2^k equal parts that are not longer, with the least k. The new points are
/// on the great circle. Points that are equal to the previous one are removed (a line of two equal points is kept).
/// Points, multi-points and empty geometries are returned as they are, whatever `max_segment_length` is.
/// Throws an exception if `max_segment_length` is not positive, if an edge that has to be divided connects
/// two antipodal points, and if the result would have more than `max_geography_result_points` points.
void segmentizeSphere(const GeometryView & geometry, Float64 max_segment_length, Geometry & result);

/// `ST_LineInterpolatePoint(geography, fraction, use_spheroid)`: the point at the fraction of the length of the line.
/// NULL if the geometry is empty, of whatever type. Otherwise throws an exception if the geometry is not a `LineString`
/// or the fraction is not in [0, 1]. It is the same for the functions of lines below.
bool lineInterpolatePointSpheroid(const GeometryView & line, Float64 fraction, Point & result);
bool lineInterpolatePointSphere(const GeometryView & line, Float64 fraction, Point & result);

/// `ST_LineInterpolatePoints(geography, fraction, use_spheroid, repeat)`: the points at `fraction`, `2 * fraction`
/// and so on up to the end of the line, or only the first of them if `repeat` is false. The result is a `Point`
/// if there is one point, otherwise a `MultiPoint`. NULL if the line is empty. Throws an exception if there would be
/// more than `max_geography_result_points` points.
bool lineInterpolatePointsSpheroid(const GeometryView & line, Float64 fraction, bool repeat, Geometry & result);
bool lineInterpolatePointsSphere(const GeometryView & line, Float64 fraction, bool repeat, Geometry & result);

/// `ST_LineLocatePoint(geography, geography, use_spheroid)`: the fraction of the length of the line at which
/// the point of the line that is the nearest to `point` is. NULL if an argument is empty.
/// Throws an exception if `line` is not a `LineString` or `point` is not a `Point`.
///
/// PostGIS 3.7 returns 0 for every input if `use_spheroid` is false; `lineLocatePointSphere` returns the fraction.
std::optional<Float64> lineLocatePointSpheroid(const GeometryView & line, const GeometryView & point);
std::optional<Float64> lineLocatePointSphere(const GeometryView & line, const GeometryView & point);

/// `ST_LineSubstring(geography, from, to)`: the part of the line between two fractions of its length on the spheroid:
/// a `LineString`, or a `Point` if `from` = `to`. NULL if the line is empty.
/// Throws an exception if the geometry is not a `LineString`, if a fraction is not in [0, 1] and if `from` > `to`.
bool lineSubstringSpheroid(const GeometryView & line, Float64 from, Float64 to, Geometry & result);

/// `ST_Intersects(geography, geography)`: the geometries have a common point, which is the same as that the distance
/// between them is zero. False if a geometry is empty.
bool intersectsSphere(const GeometryView & a, const GeometryView & b);


/** The functions of two geometries above for many pairs of geometries, as a function of a query calls them
  * for one row after another. The results are the same bit for bit, with the same choice among equal pairs of points.
  *
  * The object keeps the memory of a call for the next one. And it can keep a geometry that is the same argument
  * in all the calls that follow (a constant of a query): then that geometry is prepared once, its tree and what
  * is found about its rings stay, and a call takes the time of the other argument and of a few lookups.
  *
  * An object is used by one thread at a time.
  */
class PreparedGeographyDistance
{
public:
    PreparedGeographyDistance();
    ~PreparedGeographyDistance();

    PreparedGeographyDistance(const PreparedGeographyDistance &) = delete;
    PreparedGeographyDistance & operator=(const PreparedGeographyDistance &) = delete;

    /// The geometry is the first (`position` = 0) or the second (`position` = 1) argument of the calls that follow.
    /// It is copied; if it is equal to the one that is kept already, what has been built stays.
    void keep(const GeometryView & geometry, size_t position);

    /// No argument is the same in the calls that follow.
    void keepNothing();

    /// The functions of the same names. The argument at the kept position must be the kept geometry.
    std::optional<Float64> distanceSpheroid(const GeometryView & a, const GeometryView & b);
    std::optional<Float64> distanceSphere(const GeometryView & a, const GeometryView & b);
    std::optional<Float64> distanceSphereWithRadius(const GeometryView & a, const GeometryView & b, Float64 radius);
    bool isWithinDistanceSpheroid(const GeometryView & a, const GeometryView & b, Float64 distance);
    bool isWithinDistanceSphere(const GeometryView & a, const GeometryView & b, Float64 distance);
    /// For the sphere and for the spheroid: the nearest points are found on the sphere.
    bool closestPoint(const GeometryView & a, const GeometryView & b, Point & result);
    bool shortestLine(const GeometryView & a, const GeometryView & b, Geometry & result);
    bool intersects(const GeometryView & a, const GeometryView & b);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
