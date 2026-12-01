#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometry.h>

#include <Common/Geometry/Geodesic.h>
#include <Common/Geometry/Measures.h>

#include <cmath>
#include <limits>

namespace DB
{

namespace
{

/// The length of one line.
template <typename CoordinateSystem>
Float64 lengthOfLine(Geo::PointsView line)
{
    return Geo::lineLength<CoordinateSystem>(line);
}

/// Longitude and latitude in degrees on the WGS84 spheroid (the model of the Earth used by GPS).
/// Karney's algorithm for geodesics, as in GeographicLib: accurate for any pair of points, including nearly antipodal ones,
/// for which Vincenty's formulae may not converge.
template <>
Float64 lengthOfLine<Geo::Geographic>(Geo::PointsView line)
{
    /// A NaN or infinite coordinate, or a latitude outside [-90, 90], has no position on the spheroid, so the length is NaN,
    /// as in GeographicLib.
    bool all_valid = true;
    bool needs_wrap = false;
    for (const Geo::Point & point : line)
    {
        all_valid = all_valid && std::isfinite(point.x) && std::abs(point.y) <= 90;
        needs_wrap = needs_wrap || std::abs(point.x) > 180;
    }
    if (!all_valid)
        return std::numeric_limits<Float64>::quiet_NaN();

    if (!needs_wrap)
        return Geo::geodesicLength(line);

    /// The conversion of longitudes to radians and back loses precision for large values,
    /// so bring them to [-180, 180] first: `std::remainder` is exact.
    Geo::Vector<Geo::Point> wrapped(line.begin(), line.end());
    for (Geo::Point & point : wrapped)
        point.x = std::remainder(point.x, 360.0);
    return Geo::geodesicLength(wrapped);
}

/// The length of the lines in a geometry, like `ST_Length`: points and areas have no length.
template <typename CoordinateSystem>
struct LengthCalculator
{
    Float64 operator()(const Geo::GeometryView & geometry, GeometryKind kind)
    {
        /// An array of points without a type name is a `Ring`, so measure a ring as the line through its points,
        /// as `LinearRing` in OGC.
        if (geometry.dimension != Geo::Dimension::Linear && kind != GeometryKind::Ring)
            return 0;

        if constexpr (std::is_same_v<CoordinateSystem, Geo::Geographic>)
        {
            /// If any line of the geometry has an invalid point, the length is NaN: a sum with a NaN gives that.
            Float64 sum = 0;
            for (const Geo::Part & part : geometry.parts)
                sum += lengthOfLine<CoordinateSystem>(part.points());
            return sum;
        }
        else
        {
            if (kind == GeometryKind::Ring)
                return geometry.parts.empty() ? 0 : lengthOfLine<CoordinateSystem>(geometry.parts.front().points());
            return Geo::length<CoordinateSystem>(geometry);
        }
    }
};

template <typename CoordinateSystem>
using FunctionGeometryLength = FunctionGeometry<CoordinateSystem, LengthCalculator<CoordinateSystem>>;

}

template <>
const char * FunctionGeometryLength<Geo::Cartesian>::name = "lengthCartesian";

template <>
const char * FunctionGeometryLength<Geo::Spherical>::name = "lengthSpherical";

template <>
const char * FunctionGeometryLength<Geo::Geographic>::name = "lengthSpheroid";

REGISTER_FUNCTION(GeometryLength)
{
    const String what_is_measured = R"(
For a `MultiLineString`, returns the total length of its lines.
A `Ring` is measured as the line through its points, and so is an array of points without a type name, which has the type `Ring`.
Points, `Polygon` and `MultiPolygon` have no length, so the function returns `0` for them, like `ST_Length`: use the `perimeter*` functions for polygons.
Cast an array of arrays of points to `MultiLineString`: without a type name, it has the type `Polygon`.
)";
    FunctionDocumentation::Arguments arguments = {
        {"geometry", "A line or any other geometry.", {"Geometry", "LineString", "MultiLineString", "Ring", "Point", "MultiPoint", "Polygon", "MultiPolygon"}}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 11};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;

    {
        FunctionDocumentation::Description description = R"(
Returns the length of a line on a plane: the sum of the Euclidean distances between consecutive points, in the units of the coordinates.
)" + what_is_measured;
        FunctionDocumentation::Syntax syntax = "lengthCartesian(geometry)";
        FunctionDocumentation::ReturnedValue returned_value = {"The length of the lines, in the units of the coordinates.", {"Float64"}};
        FunctionDocumentation::Examples examples = {
            {
                "Length of a line",
                "SELECT lengthCartesian([(0., 0.), (3., 4.), (3., 10.)]::LineString) AS length",
                R"(
┌─length─┐
│     11 │
└────────┘
                )"
            },
            {
                "Length of several lines",
                "SELECT lengthCartesian(readWKT('MULTILINESTRING ((0 0, 0 2), (5 5, 5 6))')) AS length",
                R"(
┌─length─┐
│      3 │
└────────┘
                )"
            }
        };
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionGeometryLength<Geo::Cartesian>>(documentation);
    }
    {
        FunctionDocumentation::Description description = R"(
Returns the length of a line on a sphere, with points given as (longitude, latitude) in degrees.
The length is an angle in radians, which is the length on a sphere of radius 1, like the result of `perimeterSpherical`.
Multiply it by the mean radius of the Earth, 6371008.8 meters, for an approximate length in meters, or use `lengthSpheroid` for an accurate one.
)" + what_is_measured;
        FunctionDocumentation::Syntax syntax = "lengthSpherical(geometry)";
        FunctionDocumentation::ReturnedValue returned_value = {"The length of the lines, in radians.", {"Float64"}};
        FunctionDocumentation::Examples examples = {
            {
                "One degree along the equator",
                "SELECT lengthSpherical([(0., 0.), (1., 0.)]::LineString) AS length",
                R"(
┌───────────────length─┐
│ 0.017453292519943292 │
└──────────────────────┘
                )"
            }
        };
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionGeometryLength<Geo::Spherical>>(documentation);
    }
    {
        FunctionDocumentation::Description description = R"(
Returns the length of a line in meters on the WGS84 spheroid, the model of the Earth used by GPS, with points given as (longitude, latitude) in degrees.
Each segment is the shortest path between its points on the spheroid (a geodesic), calculated with Karney's algorithm, as in GeographicLib.
For coordinates stored as (latitude, longitude), such as the input of `ST_Length_Spheroid` in DuckDB, swap them first with `flipCoordinates`:
without it, the result is the length of a different line.
If a coordinate is NaN or infinite, or a latitude is outside [-90, 90], the result is NaN.
)" + what_is_measured;
        FunctionDocumentation::Syntax syntax = "lengthSpheroid(geometry)";
        FunctionDocumentation::ReturnedValue returned_value = {"The length of the lines, in meters.", {"Float64"}};
        FunctionDocumentation::Examples examples = {
            {
                "One degree along the equator",
                "SELECT lengthSpheroid([(0., 0.), (1., 0.)]::LineString) AS length",
                R"(
┌─────────────length─┐
│ 111319.49079327357 │
└────────────────────┘
                )"
            }
        };
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<FunctionGeometryLength<Geo::Geographic>>(documentation);
    }

    factory.registerAlias("ST_Length", FunctionGeometryLength<Geo::Cartesian>::name);
}

}
