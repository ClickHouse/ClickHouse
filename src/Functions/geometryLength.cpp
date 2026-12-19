#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometry.h>

#include <Common/Geometry/GeographyGeodesic.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/TopologyScaling.h>

#include <cmath>
#include <limits>
#include <type_traits>

namespace DB
{

namespace
{

/// The sum of the lengths of the geodesics between the consecutive points of the lines. The longitudes are in [-180, 180]
/// and the latitudes in [-90, 90]. It is the solver of the functions on the spheroid (`distanceSpheroid` and the others),
/// so the length of a line of two points is the distance between them, which `distanceSpheroid` rounds to 1e-8 m.
Float64 geodesicLengthOf(std::span<const Geo::Part> lines)
{
    Float64 length = 0;
    for (const Geo::Part & line : lines)
    {
        Geo::checkInterrupt();
        for (size_t i = 1; i < line.size; ++i)
        {
            /// A segment is a geodesic problem: hundreds of nanoseconds.
            Geo::checkInterrupt();
            length += Geo::geodesicInverseDistance(line.data[i - 1].x, line.data[i - 1].y, line.data[i].x, line.data[i].y);
        }
    }
    return length;
}

/// The length in meters of lines on the WGS84 spheroid (the model of the Earth used by GPS); the points are longitude and
/// latitude in degrees. Karney's algorithm for geodesics, as in GeographicLib: accurate for any pair of points,
/// including nearly antipodal ones, for which Vincenty's formulae may not converge.
Float64 lengthOnSpheroid(std::span<const Geo::Part> lines)
{
    /// A NaN or infinite coordinate, or a latitude outside [-90, 90], has no position on the spheroid, so the length is NaN,
    /// as in GeographicLib.
    bool all_valid = true;
    bool needs_wrap = false;
    size_t point_count = 0;
    for (const Geo::Part & line : lines)
    {
        Geo::checkInterrupt();
        Geo::forEachWithInterrupt(line.points(), [&](const Geo::Point & point)
        {
            all_valid = all_valid && std::isfinite(point.x) && std::abs(point.y) <= 90;
            needs_wrap = needs_wrap || std::abs(point.x) > 180;
        });
        point_count += line.size;
    }
    if (!all_valid)
        return std::numeric_limits<Float64>::quiet_NaN();

    if (!needs_wrap)
        return geodesicLengthOf(lines);

    /// The conversion of longitudes to radians and back loses precision for large values,
    /// so bring them to [-180, 180] first: `std::remainder` is exact.
    Geo::Vector<Geo::Point> wrapped_points;
    wrapped_points.reserve(point_count);
    Geo::Vector<Geo::Part> wrapped_lines;
    wrapped_lines.reserve(lines.size());
    for (const Geo::Part & line : lines)
    {
        Geo::checkInterrupt();
        wrapped_lines.push_back(Geo::Part{wrapped_points.data() + wrapped_points.size(), line.size, false});
        Geo::forEachWithInterrupt(line.points(), [&](const Geo::Point & point)
        {
            wrapped_points.emplace_back(std::remainder(point.x, 360.0), point.y);
        });
    }
    return geodesicLengthOf(std::span<const Geo::Part>(wrapped_lines.data(), wrapped_lines.size()));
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
            return lengthOnSpheroid(geometry.parts);
        }
        else
        {
            const bool is_ring = kind == GeometryKind::Ring;
            Float64 res = lengthOf(geometry, is_ring);

            /// The squares of the differences of coordinates above about 1e154 are not numbers, and below 1e-154
            /// they are zeros: a length that is not a usual number is calculated in another unit if that is the reason.
            if constexpr (std::is_same_v<CoordinateSystem, Geo::Cartesian>)
            {
                if (!Geo::TopologyDetail::isUsualLength(res)) [[unlikely]]
                    res = Geo::TopologyDetail::measureAtUsualMagnitude(
                        geometry, 1, res, [&](const Geo::GeometryView & shifted) { return lengthOf(shifted, is_ring); });
            }
            return res;
        }
    }

    static Float64 lengthOf(const Geo::GeometryView & geometry, bool is_ring)
    {
        if (is_ring)
            return geometry.parts.empty() ? 0 : Geo::lineLength<CoordinateSystem>(geometry.parts.front().points());
        return Geo::length<CoordinateSystem>(geometry);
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

    registerPostGISAliases(factory, FunctionGeometryLength<Geo::Cartesian>::name, {"ST_Length", "ST_Length2D"});
}

}
