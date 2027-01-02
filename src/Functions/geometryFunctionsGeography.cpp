#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Geography.h>

namespace DB
{

namespace
{

using GeometryView = Geo::GeometryView;

/** What the functions of the nearest points of two geometries on the surface of the Earth keep between the rows:
  * the memory of the searches, and the argument that is the same in every row (a constant of the query) with what is
  * built for it, so that `WHERE dWithinSpheroid(point, polygon, 1000)` with a constant polygon does not go through
  * the whole polygon for every row. The results do not depend on it.
  */
class GeographyDistanceState final : public GeometryFunctionState
{
public:
    void beginBlock(const GeometryFunctionBlock & block) override
    {
        /// The first of the two geometries that is a constant is the one that is kept. It is copied only if it is
        /// another geometry than the one of the previous block.
        for (size_t position = 0; position < 2 && position < block.constant_geometries.size(); ++position)
        {
            if (block.constant_geometries[position])
            {
                search.keep(*block.constant_geometries[position], position);
                return;
            }
        }
        search.keepNothing();
    }

    [[nodiscard]] Geo::PreparedGeographyDistance & getSearch() { return search; }

    /// The points and the lines of large collections as one geometry each, see `findNearestMembers`.
    std::array<Geo::MembersWithMergedPointsAndLines, 2> merged_members;

private:
    Geo::PreparedGeographyDistance search;
};

/// The distance of two members of collections on the sphere, as an angle, by which the nearest members are found.
/// It is not rounded, as the distance in meters is: two pairs of members that are not equally near must not look so.
/// The points and the lines of a collection are one member each (see `findNearestMembers`), so the nearest of them
/// is found by the search itself, as in a multi-geometry, and this number only compares the points, the lines
/// and every polygon of a collection.
std::optional<Float64> angleBetween(const GeometryView & a, const GeometryView & b, GeographyDistanceState & state)
{
    return state.getSearch().distanceSphereWithRadius(a, b, 1.0);
}

/// The distance on the spheroid is the one between the nearest points, which are found on the sphere. So for collections
/// it is the distance of the members that are the nearest on the sphere, as for the lines of a `MultiLineString`,
/// and not the least of the distances of the members on the spheroid, which can be another pair.
std::optional<Float64> distanceOnSpheroid(const Geo::CollectionView & a, const Geo::CollectionView & b, GeographyDistanceState & state)
{
    GeometryView nearest_a;
    GeometryView nearest_b;
    auto distance_of_members = [&](const GeometryView & x, const GeometryView & y) { return angleBetween(x, y, state); };
    if (!GeometryFunctionDetail::findNearestMembers(a, b, distance_of_members, 2, state.merged_members, nearest_a, nearest_b))
        return std::nullopt;
    return state.getSearch().distanceSpheroid(nearest_a, nearest_b);
}

std::optional<Float64> distanceOnSphere(const GeometryView & a, const GeometryView & b, GeographyDistanceState & state)
{
    return state.getSearch().distanceSphere(a, b);
}

std::optional<Float64>
distanceOnSphereOfRadius(const GeometryView & a, const GeometryView & b, Float64 radius, GeographyDistanceState & state)
{
    return state.getSearch().distanceSphereWithRadius(a, b, radius);
}

bool isWithinDistanceOnSpheroid(
    const Geo::CollectionView & a, const Geo::CollectionView & b, Float64 distance, GeographyDistanceState & state)
{
    /// The same members as for the distance. If there are none, the distance is checked with empty geometries.
    GeometryView nearest_a{Geo::Dimension::Pointlike, {}, Geo::GeometryType::Point};
    GeometryView nearest_b = nearest_a;
    auto distance_of_members = [&](const GeometryView & x, const GeometryView & y) { return angleBetween(x, y, state); };
    GeometryFunctionDetail::findNearestMembers(a, b, distance_of_members, 2, state.merged_members, nearest_a, nearest_b);
    return state.getSearch().isWithinDistanceSpheroid(nearest_a, nearest_b, distance);
}

bool isWithinDistanceOnSphere(const GeometryView & a, const GeometryView & b, Float64 distance, GeographyDistanceState & state)
{
    return state.getSearch().isWithinDistanceSphere(a, b, distance);
}

/// The nearest points are found on the sphere, so the functions for the spheroid and for the sphere are the same ones.
/// The nearest points of two collections are the ones of their members that are the nearest to each other.
bool closestPointOnSphere(
    const Geo::CollectionView & a, const Geo::CollectionView & b, GeographyDistanceState & state, Geo::Point & result)
{
    GeometryView nearest_a;
    GeometryView nearest_b;
    auto distance_of_members = [&](const GeometryView & x, const GeometryView & y) { return angleBetween(x, y, state); };
    if (!GeometryFunctionDetail::findNearestMembers(a, b, distance_of_members, 2, state.merged_members, nearest_a, nearest_b))
        return false;
    return state.getSearch().closestPoint(nearest_a, nearest_b, result);
}

bool shortestLineOnSphere(
    const Geo::CollectionView & a, const Geo::CollectionView & b, GeographyDistanceState & state, Geo::Geometry & result)
{
    GeometryView nearest_a;
    GeometryView nearest_b;
    auto distance_of_members = [&](const GeometryView & x, const GeometryView & y) { return angleBetween(x, y, state); };
    if (!GeometryFunctionDetail::findNearestMembers(a, b, distance_of_members, 2, state.merged_members, nearest_a, nearest_b))
        return false;
    return state.getSearch().shortestLine(nearest_a, nearest_b, result);
}

bool intersectsOnSphere(const GeometryView & a, const GeometryView & b, GeographyDistanceState & state)
{
    return state.getSearch().intersects(a, b);
}

/// The default of PostGIS for the argument that is not given.
bool lineInterpolatePointsSpheroidRepeated(const GeometryView & line, Float64 fraction, Geo::Geometry & result)
{
    return Geo::lineInterpolatePointsSpheroid(line, fraction, true, result);
}

bool lineInterpolatePointsSphereRepeated(const GeometryView & line, Float64 fraction, Geo::Geometry & result)
{
    return Geo::lineInterpolatePointsSphere(line, fraction, true, result);
}

using ProjectByAzimuth = void (*)(const GeometryView &, Float64, Float64, Geo::Point &);
using ProjectByPoints = bool (*)(const GeometryView &, const GeometryView &, Float64, Geo::Point &);

}

/** The functions of geometries on the surface of the Earth: what PostGIS has for the `geography` type.
  * The points are the longitude and the latitude in degrees, and the results are in meters, square meters and radians.
  * A name ends with `Spheroid` if the function calculates on the WGS 84 spheroid and with `Spherical` if it does
  * on the sphere of the mean radius of this spheroid, where PostGIS has the argument `use_spheroid`.
  *
  * All of them take the rings as they are stored (closed): the interior of a ring does not depend on its orientation.
  * A geometry of a type that a function does not take is an exception from the function, as it is an error in PostGIS.
  */
REGISTER_FUNCTION(GeometryFunctionsGeography)
{
    const decltype(FunctionDocumentation::Argument::types) any_types{"Geometry", "String"};
    const decltype(FunctionDocumentation::Argument::types) point_types{"Point", "Geometry", "String"};
    const FunctionDocumentation::Argument geometry_argument{"geometry", "A geometry.", any_types};
    const FunctionDocumentation::Argument first_argument{"geometry1", "The first geometry.", any_types};
    const FunctionDocumentation::Argument second_argument{"geometry2", "The second geometry.", any_types};
    const FunctionDocumentation::Argument line_argument{"line", "A line.", {"LineString", "Geometry", "String"}};
    const FunctionDocumentation::Argument fraction_argument{
        "fraction", "The fraction of the length of the line, from 0 to 1.", {"Float64"}};
    const FunctionDocumentation::Argument interval_argument{
        "fraction", "The distance between the points as a fraction of the length of the line, from 0 to 1.", {"Float64"}};
    const FunctionDocumentation::Argument repeat_argument{
        "repeat", "Optional. If `false`, only the first point is returned. The default is `true`.", {"Bool"}};

    const FunctionDocumentation::ReturnedValue returns_distance{
        "The distance in meters, or `NULL` (`NaN` if the result type is not `Nullable`) if a geometry is empty.",
        {"Float64", "Nullable(Float64)"}};
    const FunctionDocumentation::ReturnedValue returns_nearest_point{
        "The nearest point of `geometry1`, or `NULL` (an empty point if the result type is `Point`) if a geometry is empty.",
        {"Point", "Geometry"}};
    const FunctionDocumentation::ReturnedValue returns_shortest_line{
        "The line of two points, or `NULL` (an empty line if the result type is `LineString`) if a geometry is empty.",
        {"LineString", "Geometry"}};
    const FunctionDocumentation::ReturnedValue returns_point_of_line{
        "The point, or `NULL` (an empty point if the result type is `Point`) if the line is empty.", {"Point", "Geometry"}};
    const FunctionDocumentation::ReturnedValue returns_points_of_line{
        "The points, or `NULL` (an empty `MultiPoint` if the result type is `MultiPoint`) if the line is empty.",
        {"MultiPoint", "Geometry"}};
    const FunctionDocumentation::ReturnedValue returns_fraction{
        "The fraction of the length of the line, from 0 to 1, or `NULL` (`NaN` if the result type is not `Nullable`) "
        "if a geometry is empty.",
        {"Float64", "Nullable(Float64)"}};

    /// The paragraphs that are the same in the descriptions of many functions.
    const String about_coordinates = R"(
The coordinates of the points are the longitude and the latitude in degrees. Coordinates outside of the ranges are brought into them: a longitude is taken modulo 360 degrees, and a latitude beyond a pole is reflected from it (91 becomes 89).
)";
    const String about_edges = R"(
An edge of a line or of a polygon is the shortest path between its two points, and it must be shorter than a half of the circumference of the Earth. The interior of a polygon is the smaller of the two parts into which its ring divides the surface, whatever the orientation of the ring is: a polygon can contain a pole or cross the antimeridian, but it cannot be larger than a hemisphere.
)";
    const String about_lines = R"(
An edge of a line is the shortest path between its two points, and it must be shorter than a half of the circumference of the Earth.
)";
    const String about_constant = R"(
The function is fast when one of the geometries is a constant and the other one is a column: what is needed to search the constant geometry is built once.
)";

    GeometryFunctionOptions returns_line;
    returns_line.result_kind = GeometryKind::LineString;

    GeometryFunctionOptions returns_points;
    returns_points.result_kind = GeometryKind::MultiPoint;

    GeometryFunctionOptions returns_type_of_argument;
    returns_type_of_argument.result_kind_of_argument = 0;

    /// The nearest points.

    registerGeometryFunction<&distanceOnSpheroid>(
        factory,
        "distanceSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the smallest distance in meters between two geometries on the surface of the Earth (the WGS 84 spheroid), the same as `ST_Distance` of PostGIS for the `geography` type.

The geometries can be of any types. The distance is zero if they intersect: a point or a line inside a polygon is at the distance zero from it. The result is rounded to 1e-8 m. It is `NULL` if one of the geometries is empty.

The nearest points of the two geometries are found on the sphere, and the distance between them is then measured along the geodesic of the spheroid, which gives the same results as PostGIS. So the distance between two points is exact, and the distance between other geometries can differ from the shortest one by up to about 0.2 %. If several pairs of points are equally near on the sphere, any of them can be the one that is measured.

The alias `ST_DistanceSpheroid` is this function of two geometries: the spheroid is always WGS 84, and there is no argument for another one. Unlike `ST_DistanceSpheroid` of PostGIS, the result is rounded, and it is `NULL`, not -1, for an empty geometry.
)" + about_coordinates + about_edges + about_constant,
            "distanceSpheroid(geometry1, geometry2)",
            {first_argument, second_argument},
            returns_distance,
            {{"Paris and London",
              "SELECT round(distanceSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)'), 3)",
              "343896.891"},
             {"A polygon and points outside and inside of it",
              "SELECT round(distanceSpheroid('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(15 5)'), 3) AS outside, "
              "round(distanceSpheroid('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)'), 3) AS inside",
              "554488.169\t0"}}));
    registerPostGISAliases(factory, "distanceSpheroid", {"ST_DistanceSpheroid"});

    registerGeometryFunction<&distanceOnSphere, &distanceOnSphereOfRadius>(
        factory,
        "distanceSpherical",
        geometryFunctionDocumentation(
            R"(
Returns the smallest distance between two geometries on a sphere, the same as `ST_Distance(geography, geography, false)` and as `ST_DistanceSphere` of PostGIS.

Without `radius` the sphere has the radius 6371008.771415 m, the mean radius of the WGS 84 spheroid: the distance is in meters and is rounded to 1e-8 m. With `radius` the distance is in the units of the radius and is not rounded; with the radius 1 it is the angle between the geometries in radians. A radius that is negative, infinite or NaN is an error.

The geometries can be of any types. The distance is zero if they intersect: a point or a line inside a polygon is at the distance zero from it. The result is `NULL` if one of the geometries is empty (`ST_DistanceSphere` of PostGIS with a radius returns -1 then).
)" + about_coordinates + about_edges + about_constant,
            "distanceSpherical(geometry1, geometry2[, radius])",
            {first_argument,
             second_argument,
             {"radius", "Optional. The radius of the sphere. The default is 6371008.771415 (meters).", {"Float64"}}},
            {"The distance in meters, or in the units of `radius`. `NULL` (`NaN` if the result type is not `Nullable`) "
             "if a geometry is empty.",
             {"Float64", "Nullable(Float64)"}},
            {{"Paris and London",
              "SELECT round(distanceSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)'), 3)",
              "343530.338"},
             {"On the unit sphere: the angle in radians",
              "SELECT round(distanceSpherical('POINT(0 0)', 'POINT(90 0)', 1), 6)",
              "1.570796"}}),
        withCollections({}, GeometryCollectionPolicy::Min));
    registerPostGISAliases(factory, "distanceSpherical", {"ST_DistanceSphere"});

    registerGeometryFunction<&isWithinDistanceOnSpheroid>(
        factory,
        "dWithinSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns whether two geometries are within a distance in meters of each other on the surface of the Earth (the WGS 84 spheroid): whether the distance between them, as `distanceSpheroid` measures it, is not greater than `distance`. It is the same as `ST_DWithin` of PostGIS for the `geography` type.

The function does not look at the parts of the geometries that are certainly too far from each other, so it is faster than the comparison of `distanceSpheroid` with a number.

The result is false if one of the geometries is empty, and if `distance` is negative or NaN.
)" + about_coordinates + about_edges + about_constant,
            "dWithinSpheroid(geometry1, geometry2, distance)",
            {first_argument, second_argument, {"distance", "The distance in meters.", {"Float64"}}},
            {"1 if the geometries are within the distance, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"Paris and London are 343.9 km apart",
              "SELECT dWithinSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 350000) AS within_350_km, "
              "dWithinSpheroid('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 340000) AS within_340_km",
              "1\t0"}}));

    registerGeometryFunction<&isWithinDistanceOnSphere>(
        factory,
        "dWithinSpherical",
        geometryFunctionDocumentation(
            R"(
Returns whether two geometries are within a distance in meters of each other on the sphere of the radius 6371008.771415 m (the mean radius of the WGS 84 spheroid): whether the distance between them, as `distanceSpherical` measures it, is not greater than `distance`. It is the same as `ST_DWithin(geography, geography, distance, false)` of PostGIS.

The function does not look at the parts of the geometries that are certainly too far from each other, so it is faster than the comparison of `distanceSpherical` with a number.

The result is false if one of the geometries is empty, and if `distance` is negative or NaN.
)" + about_coordinates + about_edges + about_constant,
            "dWithinSpherical(geometry1, geometry2, distance)",
            {first_argument, second_argument, {"distance", "The distance in meters.", {"Float64"}}},
            {"1 if the geometries are within the distance, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"Paris and London are 343.6 km apart on the sphere",
              "SELECT dWithinSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 350000) AS within_350_km, "
              "dWithinSpherical('POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 340000) AS within_340_km",
              "1\t0"}}),
        withCollections({}, GeometryCollectionPolicy::Any));

    registerGeometryFunction<&closestPointOnSphere>(
        factory,
        "closestPointSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the point of the first geometry that is the nearest to the second geometry on the surface of the Earth, the same as `ST_ClosestPoint` of PostGIS for the `geography` type.

It is the first point of the line that `shortestLineSpheroid` returns. If the geometries intersect, it is one of their common points: a point of one of them that is inside a polygon of the other one, or a point where their edges cross. If several points are equally near, any of them can be returned.

The nearest points are found on the sphere, where the edges are arcs of great circles, so `closestPointSpherical` returns the same point.

The result is `NULL` if one of the geometries is empty.
)" + about_coordinates + about_edges + about_constant,
            "closestPointSpheroid(geometry1, geometry2)",
            {first_argument, second_argument},
            returns_nearest_point,
            {{"A line and a point",
              "SELECT asText(closestPointSpheroid('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 6) AS on_line, "
              "asText(closestPointSpheroid('POINT(5 0)', 'LINESTRING(0 0,10 10)'), 6) AS on_point",
              "POINT(2.466474 2.502158)\tPOINT(5 0)"}}));

    registerGeometryFunction<&closestPointOnSphere>(
        factory,
        "closestPointSpherical",
        geometryFunctionDocumentation(
            R"(
Returns the point of the first geometry that is the nearest to the second geometry on the sphere, the same as `ST_ClosestPoint(geography, geography, false)` of PostGIS.

It is the first point of the line that `shortestLineSpherical` returns. If the geometries intersect, it is one of their common points: a point of one of them that is inside a polygon of the other one, or a point where their edges cross. If several points are equally near, any of them can be returned.

`closestPointSpheroid` returns the same point.

The result is `NULL` if one of the geometries is empty.
)" + about_coordinates + about_edges + about_constant,
            "closestPointSpherical(geometry1, geometry2)",
            {first_argument, second_argument},
            returns_nearest_point,
            {{"A line and a point",
              "SELECT asText(closestPointSpherical('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 6)",
              "POINT(2.466474 2.502158)"}}));

    registerGeometryFunction<&shortestLineOnSphere>(
        factory,
        "shortestLineSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the shortest line between two geometries on the surface of the Earth, the same as `ST_ShortestLine` of PostGIS for the `geography` type: a line of two points, from the point of the first geometry that is the nearest to the second geometry to the point of the second geometry that is the nearest to the first one.

`distanceSpheroid` of the geometries is the length of the geodesic between these two points. If the geometries intersect, the line is one of their common points twice. If several pairs of points are equally near, any of them can be returned.

The nearest points are found on the sphere, where the edges are arcs of great circles, so `shortestLineSpherical` returns the same line.

The result is `NULL` if one of the geometries is empty.
)" + about_coordinates + about_edges + about_constant,
            "shortestLineSpheroid(geometry1, geometry2)",
            {first_argument, second_argument},
            returns_shortest_line,
            {{"A line and a point",
              "SELECT asText(shortestLineSpheroid('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 6)",
              "LINESTRING(2.466474 2.502158,5 0)"}}),
        returns_line);

    registerGeometryFunction<&shortestLineOnSphere>(
        factory,
        "shortestLineSpherical",
        geometryFunctionDocumentation(
            R"(
Returns the shortest line between two geometries on the sphere, the same as `ST_ShortestLine(geography, geography, false)` of PostGIS: a line of two points, from the point of the first geometry that is the nearest to the second geometry to the point of the second geometry that is the nearest to the first one.

`distanceSpherical` of the geometries is the length of the arc of the great circle between these two points. If the geometries intersect, the line is one of their common points twice. If several pairs of points are equally near, any of them can be returned.

`shortestLineSpheroid` returns the same line.

The result is `NULL` if one of the geometries is empty.
)" + about_coordinates + about_edges + about_constant,
            "shortestLineSpherical(geometry1, geometry2)",
            {first_argument, second_argument},
            returns_shortest_line,
            {{"A polygon and a point",
              "SELECT asText(shortestLineSpherical('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(15 5)'), 6)",
              "LINESTRING(10 5.019002,15 5)"}}),
        returns_line);

    registerGeometryFunction<&intersectsOnSphere>(
        factory,
        "intersectsSpherical",
        geometryFunctionDocumentation(
            R"(
Returns whether two geometries have a common point on the surface of the Earth, the same as `ST_Intersects` of PostGIS for the `geography` type.

The geometries can be of any types. A point or a line inside a polygon intersects it. The edges are arcs of great circles of the sphere. Two points whose longitudes and latitudes differ by no more than 5e-14 radians (about 0.3 micrometers) are one point.

The geometries intersect when the distance between them is zero, but the function does not calculate the distance: it does not look at the parts of the geometries that are apart, so it is faster than the comparison of `distanceSpherical` with zero.

The result is false if one of the geometries is empty.
)" + about_coordinates + about_edges + about_constant,
            "intersectsSpherical(geometry1, geometry2)",
            {first_argument, second_argument},
            {"1 if the geometries intersect, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"Two lines that cross, and two that do not",
              "SELECT intersectsSpherical('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 0)') AS crossing, "
              "intersectsSpherical('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,4 6)') AS apart",
              "1\t0"},
             {"A polygon around the North Pole contains the pole",
              "SELECT intersectsSpherical('POLYGON((0 80,90 80,180 80,-90 80,0 80))', 'POINT(0 90)')",
              "1"}}),
        withCollections({}, GeometryCollectionPolicy::Any));

    /// Measures.

    registerGeometryFunction<&Geo::areaSpheroid>(
        factory,
        "areaSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the area of a geometry on the surface of the Earth (the WGS 84 spheroid) in square meters, the same as `ST_Area` of PostGIS for the `geography` type.

It is the area of the polygons, with the area of their holes subtracted. The edges of the polygons are geodesics of the spheroid. The result is 0 for points, for lines and for empty geometries.

It is an error if the area of the holes is greater than the area of the polygons.
)" + about_coordinates + about_edges,
            "areaSpheroid(geometry)",
            {geometry_argument},
            {"The area in square meters.", {"Float64", "Nullable(Float64)"}},
            {{"A square of one degree at the equator",
              "SELECT round(areaSpheroid('POLYGON((0 0,1 0,1 1,0 1,0 0))'), 1)",
              "12308778361.5"},
             {"A polygon with a hole",
              "SELECT round(areaSpheroid('POLYGON((35 10,45 45,15 40,10 20,35 10),(20 30,35 35,30 20,20 30))'), 1)",
              "7158307051117.9"}}),
        withCollections({}, GeometryCollectionPolicy::Sum));

    registerGeometryFunction<&Geo::perimeterSpheroid>(
        factory,
        "perimeterSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the perimeter of a geometry on the surface of the Earth (the WGS 84 spheroid) in meters, the same as `ST_Perimeter` of PostGIS for the `geography` type.

It is the length of the boundaries of the polygons: of their exterior rings and of their holes. The edges of the polygons are geodesics of the spheroid. The result is 0 for points, for lines and for empty geometries: the length of lines is what `lengthSpheroid` returns.
)" + about_coordinates + about_edges,
            "perimeterSpheroid(geometry)",
            {geometry_argument},
            {"The perimeter in meters.", {"Float64", "Nullable(Float64)"}},
            {{"A square of one degree at the equator",
              "SELECT round(perimeterSpheroid('POLYGON((0 0,1 0,1 1,0 1,0 0))'), 3)",
              "443770.917"}}),
        withCollections({}, GeometryCollectionPolicy::Sum));

    /// Directions.

    registerGeometryFunction<&Geo::azimuthSpheroid>(
        factory,
        "azimuthSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the azimuth of the shortest path (the geodesic) from one point to another on the surface of the Earth (the WGS 84 spheroid), the same as `ST_Azimuth` of PostGIS for the `geography` type: the angle in radians at the first point from the direction to the north clockwise. It is 0 to the north, π/2 to the east, π to the south and 3π/2 to the west.

The result is in [0, 2π). It is `NULL` if the points are the same. Both geometries must be points that are not empty: otherwise it is an error.
)" + about_coordinates,
            "azimuthSpheroid(origin, target)",
            {{"origin", "The point from which the direction is taken.", point_types},
             {"target", "The point to which the direction is taken.", point_types}},
            {"The azimuth in radians, or `NULL` (`NaN` if the result type is not `Nullable`) if the points are the same.",
             {"Float64", "Nullable(Float64)"}},
            {{"To the east and to the north-east",
              "SELECT round(azimuthSpheroid('POINT(0 0)', 'POINT(1 0)'), 6) AS east, "
              "round(azimuthSpheroid('POINT(0 0)', 'POINT(1 1)'), 6) AS north_east",
              "1.570796\t0.78868"}}));

    registerGeometryFunction<
        static_cast<ProjectByAzimuth>(&Geo::projectSpheroid), static_cast<ProjectByPoints>(&Geo::projectSpheroid)>(
        factory,
        "projectSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the point at a distance from a point in a direction on the surface of the Earth (the WGS 84 spheroid), the same as `ST_Project` of PostGIS for the `geography` type.

The direction is given in one of two ways:
- by an azimuth: the angle in radians from the direction to the north clockwise, as `azimuthSpheroid` returns it. The result is at `distance` meters from `origin` along the geodesic that leaves it in this direction;
- by another point: the result is at `distance` meters from `target` in the direction of the azimuth from `origin` to `target`, the same as `projectSpheroid(target, distance, azimuthSpheroid(origin, target))`. If the distance is zero, the result is `target`. If the two points are the same and the distance is not zero, there is no direction, and the result is `NULL` (in PostGIS it is a point of NaN coordinates).

A negative distance goes the opposite way. The geometries must be points that are not empty: otherwise it is an error. It is also an error if the distance is greater than a half of the circumference of the Earth (20015114.35 m), and if the distance or the azimuth is infinite or NaN.
)" + about_coordinates,
            "projectSpheroid(origin, distance, azimuth), projectSpheroid(origin, target, distance)",
            {{"origin", "The point from which the direction is taken.", point_types},
             {"target", "The point to which the direction is taken, and from which the distance is measured.", point_types},
             {"distance", "The distance in meters.", {"Float64"}},
             {"azimuth", "The direction: the angle in radians from the north clockwise.", {"Float64"}}},
            {"The point, or `NULL` (an empty point if the result type is `Point`) if there is no direction.", {"Point", "Geometry"}},
            {{"100 km to the north-east",
              "SELECT asText(projectSpheroid('POINT(0 0)', 100000, radians(45)), 6)",
              "POINT(0.635231 0.639472)"},
             {"100 km further along a direction",
              "SELECT asText(projectSpheroid('POINT(0 0)', 'POINT(1 1)', 100000), 6)",
              "POINT(1.637532 1.637305)"}}));

    /// More points on the edges.

    registerGeometryFunction<&Geo::segmentizeSphere>(
        factory,
        "segmentizeSpherical",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with points added to its edges so that no edge is longer than `max_segment_length` meters on the surface of the Earth, the same as `ST_Segmentize` of PostGIS for the `geography` type.

An edge that is longer is divided into equal parts: into 2, 4, 8 and so on of them, the smallest number with which the parts are not longer than `max_segment_length`. The lengths are measured on the sphere of the radius 6371008.771415 m (the mean radius of the WGS 84 spheroid), and the new points are on the arc of the great circle between the two points of the edge. So the straight segments between the points of the result on a map are near to the shortest path on the surface of the Earth.

The result has the type of the argument. Points, multi-points and empty geometries are returned as they are. A point of a line or of a ring that is equal to the previous one is removed.

It is an error if `max_segment_length` is zero or negative, and if an edge that has to be divided connects two opposite points of the Earth, between which there is no single shortest path. A result of more than 10,000,000 points is an error as well. If `max_segment_length` is NaN, no edge is divided, as in PostGIS.
)" + about_coordinates + about_edges,
            "segmentizeSpherical(geometry, max_segment_length)",
            {geometry_argument, {"max_segment_length", "The maximum length of an edge in meters. Positive.", {"Float64"}}},
            {"The geometry with the points added, of the type of the argument.", {"Geometry"}},
            {{"A line along a meridian, 1112 km long",
              "SELECT asText(segmentizeSpherical('LINESTRING(0 0,0 10)', 300000), 6)",
              "LINESTRING(0 0,0 2.5,0 5,0 7.5,0 10)"},
             {"The new points are on the great circle",
              "SELECT asText(segmentizeSpherical('LINESTRING(0 50,40 50)', 1500000), 6)",
              "LINESTRING(0 50,20 51.744372,40 50)"}}),
        withCollections(returns_type_of_argument, GeometryCollectionPolicy::Each));

    /// Positions along a line.

    registerGeometryFunction<&Geo::lineInterpolatePointSpheroid>(
        factory,
        "lineInterpolatePointSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the point of a line at a fraction of its length on the surface of the Earth (the WGS 84 spheroid), the same as `ST_LineInterpolatePoint` of PostGIS for the `geography` type.

The fraction is from 0 (the first point of the line) to 1 (the last point). The edges of the line are geodesics of the spheroid, and the point is on one of them.

The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result is `NULL` for an empty geometry.
)" + about_coordinates + about_lines,
            "lineInterpolatePointSpheroid(line, fraction)",
            {line_argument, fraction_argument},
            returns_point_of_line,
            {{"The middle of a line",
              "SELECT asText(lineInterpolatePointSpheroid('LINESTRING(0 0,10 10)', 0.5), 6)",
              "POINT(4.961883 5.019509)"}}));

    registerGeometryFunction<&Geo::lineInterpolatePointSphere>(
        factory,
        "lineInterpolatePointSpherical",
        geometryFunctionDocumentation(
            R"(
Returns the point of a line at a fraction of its length on the sphere, the same as `ST_LineInterpolatePoint(geography, fraction, false)` of PostGIS.

The fraction is from 0 (the first point of the line) to 1 (the last point). The edges of the line are arcs of great circles, and the point is on one of them.

The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result is `NULL` for an empty geometry.
)" + about_coordinates + about_lines,
            "lineInterpolatePointSpherical(line, fraction)",
            {line_argument, fraction_argument},
            returns_point_of_line,
            {{"The middle of a line",
              "SELECT asText(lineInterpolatePointSpherical('LINESTRING(0 0,10 10)', 0.5), 6)",
              "POINT(4.961631 5.019001)"}}));

    registerGeometryFunction<&Geo::lineInterpolatePointsSpheroid, &lineInterpolatePointsSpheroidRepeated>(
        factory,
        "lineInterpolatePointsSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the points of a line at regular intervals of its length on the surface of the Earth (the WGS 84 spheroid), the same as `ST_LineInterpolatePoints` of PostGIS for the `geography` type: at `fraction` of the length of the line, at two times `fraction`, and so on up to the end of the line.

If `repeat` is false, only the first of these points is returned. The fraction is from 0 to 1; with the fraction 0 the result is the first point of the line. The function has no argument `use_spheroid`, which is between `fraction` and `repeat` in PostGIS: for the sphere there is the function `lineInterpolatePointsSpherical`.

The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result is a `MultiPoint`; when the type of the result depends on the data (the argument is a `Geometry` or a `String`), a single point is returned as a `Point`, as in PostGIS. The result is `NULL` for an empty geometry. A result of more than 10,000,000 points is an error.
)" + about_coordinates + about_lines,
            "lineInterpolatePointsSpheroid(line, fraction[, repeat])",
            {line_argument, interval_argument, repeat_argument},
            returns_points_of_line,
            {{"Every quarter of a line",
              "SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10)', 0.25), 6)",
              "MULTIPOINT((2.476204 2.51217),(4.961883 5.019509),(7.466585 7.517124),(10 10))"},
             {"Only the first point",
              "SELECT asText(lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10)', 0.25, false), 6)",
              "POINT(2.476204 2.51217)"}}),
        returns_points);

    registerGeometryFunction<&Geo::lineInterpolatePointsSphere, &lineInterpolatePointsSphereRepeated>(
        factory,
        "lineInterpolatePointsSpherical",
        geometryFunctionDocumentation(
            R"(
Returns the points of a line at regular intervals of its length on the sphere, the same as `ST_LineInterpolatePoints(geography, fraction, false, repeat)` of PostGIS: at `fraction` of the length of the line, at two times `fraction`, and so on up to the end of the line.

If `repeat` is false, only the first of these points is returned. The fraction is from 0 to 1; with the fraction 0 the result is the first point of the line.

The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result is a `MultiPoint`; when the type of the result depends on the data (the argument is a `Geometry` or a `String`), a single point is returned as a `Point`, as in PostGIS. The result is `NULL` for an empty geometry. A result of more than 10,000,000 points is an error.
)" + about_coordinates + about_lines,
            "lineInterpolatePointsSpherical(line, fraction[, repeat])",
            {line_argument, interval_argument, repeat_argument},
            returns_points_of_line,
            {{"Every quarter of a line",
              "SELECT asText(lineInterpolatePointsSpherical('LINESTRING(0 0,10 10)', 0.25), 5)",
              "MULTIPOINT((2.47605 2.51185),(4.96163 5.019),(7.46636 7.51668),(10 10))"}}),
        returns_points);

    registerGeometryFunction<&Geo::lineLocatePointSpheroid>(
        factory,
        "lineLocatePointSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the place of the point of a line that is the nearest to a given point, as a fraction of the length of the line from 0 to 1, on the surface of the Earth (the WGS 84 spheroid). It is the same as `ST_LineLocatePoint` of PostGIS for the `geography` type.

It is the opposite of `lineInterpolatePointSpheroid`. The nearest point of the line is found on the sphere, where the edges are arcs of great circles, and the lengths are measured on the spheroid. If several points of the line are equally near, the first of them along the line is taken.

The first geometry must be a `LineString` and the second one a `Point`: other types are an error. The result is `NULL` if one of the geometries is empty.
)" + about_coordinates + about_lines,
            "lineLocatePointSpheroid(line, point)",
            {line_argument, {"point", "A point.", point_types}},
            returns_fraction,
            {{"A point beside a line",
              "SELECT round(lineLocatePointSpheroid('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 6)",
              "0.249011"}}));

    registerGeometryFunction<&Geo::lineLocatePointSphere>(
        factory,
        "lineLocatePointSpherical",
        geometryFunctionDocumentation(
            R"(
Returns the place of the point of a line that is the nearest to a given point, as a fraction of the length of the line from 0 to 1, on the sphere.

It is the opposite of `lineInterpolatePointSpherical`. If several points of the line are equally near, the first of them along the line is taken.

The function corresponds to `ST_LineLocatePoint(geography, geography, false)` of PostGIS, but the results are different: PostGIS 3.7 returns 0 for any line and point then, and this function returns the fraction.

The first geometry must be a `LineString` and the second one a `Point`: other types are an error. The result is `NULL` if one of the geometries is empty.
)" + about_coordinates + about_lines,
            "lineLocatePointSpherical(line, point)",
            {line_argument, {"point", "A point.", point_types}},
            returns_fraction,
            {{"A point beside a line",
              "SELECT round(lineLocatePointSpherical('LINESTRING(0 0,10 10)', 'POINT(5 0)'), 6)",
              "0.249035"}}));

    registerGeometryFunction<&Geo::lineSubstringSpheroid>(
        factory,
        "lineSubstringSpheroid",
        geometryFunctionDocumentation(
            R"(
Returns the part of a line between two fractions of its length on the surface of the Earth (the WGS 84 spheroid), the same as `ST_LineSubstring` of PostGIS for the `geography` type.

The fractions are from 0 (the first point of the line) to 1 (the last point), and `start_fraction` must not be greater than `end_fraction`. The result is a `LineString`, or a `Point` if the fractions are equal.

The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result is `NULL` for an empty geometry.
)" + about_coordinates + about_lines,
            "lineSubstringSpheroid(line, start_fraction, end_fraction)",
            {line_argument,
             {"start_fraction", "The fraction of the length at which the part starts, from 0 to 1.", {"Float64"}},
             {"end_fraction", "The fraction of the length at which the part ends, from 0 to 1.", {"Float64"}}},
            {"The part of the line: a `LineString` or a `Point`. `NULL` if the line is empty.", {"Geometry"}},
            {{"The middle half of a line",
              "SELECT asText(lineSubstringSpheroid('LINESTRING(0 0,10 10)', 0.25, 0.75), 6)",
              "LINESTRING(2.476204 2.51217,7.466585 7.517124)"}}));
}

}
