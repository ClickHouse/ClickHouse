#include <Functions/geometryFunctions.h>

#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Geometry/Angles.h>
#include <Common/Geometry/BoundingCircle.h>
#include <Common/Geometry/Centroid.h>
#include <Common/Geometry/DistanceOps.h>
#include <Common/Geometry/LinearReferencing.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeFactory.h>

#include <limits>

namespace DB
{

namespace
{

using GeometryView = Geo::GeometryView;

/// Where a function that returns a point has no point to return for an empty geometry, PostGIS returns an empty point,
/// not NULL. Here it is the point with NaN coordinates, which is an empty point for every function.
Geo::Point emptyPoint()
{
    return Geo::Point(std::numeric_limits<Float64>::quiet_NaN(), std::numeric_limits<Float64>::quiet_NaN());
}

/** What the functions of the nearest and the farthest points keep between the rows: the memory of the searches,
  * and the argument that is the same in every row (a constant of the query) with what is built for it, so that
  * `WHERE ST_DWithin(point, polygon, 100)` with a constant polygon does not go through the whole polygon for every row.
  * The results do not depend on it.
  */
class DistanceState final : public GeometryFunctionState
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

    [[nodiscard]] Geo::PreparedDistance & getSearch() { return search; }

    /// The points and the lines of large collections as one geometry each, see `findNearestMembers`.
    std::array<Geo::MembersWithMergedPointsAndLines, 2> merged_members;

private:
    Geo::PreparedDistance search;
};

std::optional<Float64> distance(const GeometryView & a, const GeometryView & b, DistanceState & state)
{
    return state.getSearch().distanceBetween(a, b);
}

/// The nearest points of two collections are the ones of their members that are the nearest to each other.
/// A collection of a few members is gone through member by member: PostGIS returns the points of the first
/// of several pairs of members that are equally near.
constexpr size_t min_members_to_merge = 8;

bool closestPoint(const Geo::CollectionView & a, const Geo::CollectionView & b, DistanceState & state, Geo::Point & result)
{
    GeometryView nearest_a;
    GeometryView nearest_b;
    auto distance_of_members = [&](const GeometryView & x, const GeometryView & y) { return state.getSearch().distanceBetween(x, y); };
    if (!GeometryFunctionDetail::findNearestMembers(
            a, b, distance_of_members, min_members_to_merge, state.merged_members, nearest_a, nearest_b))
        return false;
    return state.getSearch().closestPoint(nearest_a, nearest_b, result);
}

bool shortestLine(const Geo::CollectionView & a, const Geo::CollectionView & b, DistanceState & state, Geo::Geometry & result)
{
    GeometryView nearest_a;
    GeometryView nearest_b;
    auto distance_of_members = [&](const GeometryView & x, const GeometryView & y) { return state.getSearch().distanceBetween(x, y); };
    if (!GeometryFunctionDetail::findNearestMembers(
            a, b, distance_of_members, min_members_to_merge, state.merged_members, nearest_a, nearest_b))
        return false;
    return state.getSearch().shortestLine(nearest_a, nearest_b, result);
}

bool isWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance, DistanceState & state)
{
    return state.getSearch().isWithinDistance(a, b, distance);
}

bool isFullyWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance, DistanceState & state)
{
    return state.getSearch().isFullyWithinDistance(a, b, distance);
}

std::optional<Float64> maxDistance(const GeometryView & a, const GeometryView & b, DistanceState & state)
{
    return state.getSearch().maxDistance(a, b);
}

std::optional<Float64> maxDistanceOfOne(const GeometryView & geometry)
{
    return Geo::maxDistance(geometry);
}

bool longestLine(const GeometryView & a, const GeometryView & b, DistanceState & state, Geo::Geometry & result)
{
    return state.getSearch().longestLine(a, b, result);
}

bool longestLineOfOne(const GeometryView & geometry, Geo::Geometry & result)
{
    return Geo::longestLine(geometry, result);
}

void centroid(const GeometryView & geometry, Geo::Point & result)
{
    if (!Geo::centroidOf(geometry, result))
        result = emptyPoint();
}

void pointOnSurface(const GeometryView & geometry, Geo::Point & result)
{
    if (!Geo::pointOnSurfaceOf(geometry, result))
        result = emptyPoint();
}

void lineInterpolatePoint(const GeometryView & line, Float64 fraction, Geo::Point & result)
{
    if (!Geo::lineInterpolatePoint(line, fraction, result))
        result = emptyPoint();
}

void geometricMedian(const GeometryView & geometry, Geo::Point & result)
{
    if (!Geo::geometricMedian(geometry, result))
        result = emptyPoint();
}

void geometricMedianWithAll(
    const GeometryView & geometry, Float64 tolerance, Int64 max_iterations, bool fail_if_not_converged, Geo::Point & result)
{
    if (!Geo::geometricMedian(geometry, tolerance, max_iterations, fail_if_not_converged, result))
        result = emptyPoint();
}

/// The defaults of PostGIS for the arguments that are not given.
void geometricMedianWithIterations(const GeometryView & geometry, Float64 tolerance, Int64 max_iterations, Geo::Point & result)
{
    geometricMedianWithAll(geometry, tolerance, max_iterations, false, result);
}

void geometricMedianWithTolerance(const GeometryView & geometry, Float64 tolerance, Geo::Point & result)
{
    geometricMedianWithAll(geometry, tolerance, 10000, false, result);
}

DataTypePtr minimumBoundingRadiusType()
{
    return DataTypeFactory::instance().get("Tuple(center Point, radius Float64)");
}

/// For an empty geometry it is an empty point and the radius 0, as in PostGIS.
void minimumBoundingRadius(const GeometryView & geometry, IColumn & result)
{
    Geo::Point center;
    Float64 radius = 0;
    if (!Geo::minimumBoundingCircleOf(geometry, center, radius))
    {
        center = emptyPoint();
        radius = 0;
    }

    auto & tuple = assert_cast<ColumnTuple &>(result);
    auto & point = assert_cast<ColumnTuple &>(tuple.getColumn(0));
    assert_cast<ColumnFloat64 &>(point.getColumn(0)).insertValue(center.x);
    assert_cast<ColumnFloat64 &>(point.getColumn(1)).insertValue(center.y);
    assert_cast<ColumnFloat64 &>(tuple.getColumn(1)).insertValue(radius);
}

using NumberOfTwo = std::optional<Float64> (*)(const GeometryView &, const GeometryView &);
using NumberOfTwoAndNumber = std::optional<Float64> (*)(const GeometryView &, const GeometryView &, Float64);
using NumberOfThree = std::optional<Float64> (*)(const GeometryView &, const GeometryView &, const GeometryView &);
using NumberOfFour
    = std::optional<Float64> (*)(const GeometryView &, const GeometryView &, const GeometryView &, const GeometryView &);

}

REGISTER_FUNCTION(GeometryFunctionsMeasures)
{
    const FunctionDocumentation::Argument geometry_argument{"geometry", "A geometry.", {"Geometry", "String"}};
    const FunctionDocumentation::Argument first_argument{"geometry1", "The first geometry.", {"Geometry", "String"}};
    const FunctionDocumentation::Argument second_argument{"geometry2", "The second geometry.", {"Geometry", "String"}};
    const FunctionDocumentation::Argument line_argument{"line", "A line.", {"LineString", "Geometry", "String"}};
    const decltype(FunctionDocumentation::Argument::types) point_types{"Point", "Geometry", "String"};

    /// Points of a geometry.

    registerGeometryFunction<&centroid>(
        factory,
        "centroidCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the centroid of a geometry, its centre of mass, the same as `ST_Centroid` of PostGIS. The coordinates are Cartesian (planar).

What is weighed depends on the geometry:
- polygons: the area. The holes are subtracted, and the orientation of the rings does not matter. If the area is zero (all points of every ring are on one line), the rings are weighed as lines.
- lines: the length. If the total length is zero, the first points of the lines are averaged.
- points: every point has the same weight; a point that is repeated counts as many times.

The centroid of a geometry that is not convex can be outside of it: see `pointOnSurface`. The result for an empty geometry is an empty point.
)",
            "centroidCartesian(geometry)",
            {geometry_argument},
            {"The centroid. An empty point for an empty geometry.", {"Point", "Geometry"}},
            {{"A square",
              "SELECT asText(centroidCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))'))",
              "POINT(2 2)"},
             {"A line of two segments",
              "SELECT asText(centroidCartesian('LINESTRING(0 0,10 0,10 10)'))",
              "POINT(7.5 2.5)"},
             {"Points",
              "SELECT asText(centroidCartesian('MULTIPOINT((0 0),(10 0),(5 6))'))",
              "POINT(5 2)"}}),
        withCollections(withScaling({}), GeometryCollectionPolicy::Highest));
    registerPostGISAliases(factory, "centroidCartesian", {"ST_Centroid"});

    registerGeometryFunction<&pointOnSurface>(
        factory,
        "pointOnSurface",
        geometryFunctionDocumentation(
            R"(
Returns a point that is certainly in the geometry, the same as `ST_PointOnSurface` of PostGIS: a place for a label, for example.

The point depends on the geometry:
- polygons: the middle of the widest piece of a horizontal line inside a polygon, where the line is at the middle of the height of the polygon (between the two vertices that are the nearest to that height, so that it passes through no vertex). Of several polygons the one with the widest piece gives the point. A polygon without area gives its first point.
- lines: the vertex that is the nearest to the centroid of the lines, among the vertices that are not the ends of the lines; if there are no such vertices, among the ends.
- points: the point that is the nearest to the centroid of the points.

The result for an empty geometry is an empty point.
)",
            "pointOnSurface(geometry)",
            {geometry_argument},
            {"A point of the geometry. An empty point for an empty geometry.", {"Point", "Geometry"}},
            {{"A polygon with a hole, whose centroid is in the hole",
              "SELECT asText(pointOnSurface('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))'))",
              "POINT(1 5)"},
             {"A line",
              "SELECT asText(pointOnSurface('LINESTRING(0 0,5 1,10 0)'))",
              "POINT(5 1)"}}),
        withCollections(withScaling({}), GeometryCollectionPolicy::Highest));
    registerPostGISAliases(factory, "pointOnSurface", {"ST_PointOnSurface"});

    /// The nearest points.

    registerGeometryFunction<&distance>(
        factory,
        "distanceCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the smallest distance between a point of one geometry and a point of another one, the same as `ST_Distance` of PostGIS. The coordinates are Cartesian (planar), and the distance is in their units.

The geometries can be of any types. The distance is zero if they intersect: a point or a line inside a polygon is at the distance zero from it. The result is `NULL` if one of the geometries is empty.

The function is fast when one of the arguments is a constant and the other one is a column: what is needed to search the constant geometry is built once.
)",
            "distanceCartesian(geometry1, geometry2)",
            {first_argument, second_argument},
            {"The distance, or `NULL` (`NaN` if the result type is not `Nullable`) if a geometry is empty.",
             {"Float64", "Nullable(Float64)"}},
            {{"A point and a line",
              "SELECT distanceCartesian('POINT(0 0)', 'LINESTRING(2 0,0 2)')",
              "1.4142135623730951"},
             {"A point inside a polygon and a point outside of it",
              "SELECT distanceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)') AS inside, "
              "distanceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(7 8)') AS outside",
              "0\t5"}}),
        withCollections(withScaling({}, {}, GeometryQuantity::Length), GeometryCollectionPolicy::Min));
    registerPostGISAliases(factory, "distanceCartesian", {"ST_Distance"});

    registerGeometryFunction<&closestPoint>(
        factory,
        "closestPointCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the point of the first geometry that is the nearest to the second geometry, the same as `ST_ClosestPoint` of PostGIS. The coordinates are Cartesian (planar).

It is the first point of the line that `shortestLineCartesian` returns. If the geometries intersect, it is one of their common points. If several points are at the same smallest distance, the one that is found first is returned: the parts of the first geometry are searched in their order, and each of them against the parts of the second geometry in their order.

The result is `NULL` if one of the geometries is empty.
)",
            "closestPointCartesian(geometry1, geometry2)",
            {first_argument, second_argument},
            {"The nearest point of `geometry1`, or `NULL` (an empty point if the result type is `Point`) if a geometry is empty.",
             {"Point", "Geometry"}},
            {{"A line and a point",
              "SELECT asText(closestPointCartesian('LINESTRING(0 0,10 0)', 'POINT(3 4)')) AS on_line, "
              "asText(closestPointCartesian('POINT(3 4)', 'LINESTRING(0 0,10 0)')) AS on_point",
              "POINT(3 0)\tPOINT(3 4)"}}),
        withScaling({}));
    registerPostGISAliases(factory, "closestPointCartesian", {"ST_ClosestPoint"});

    GeometryFunctionOptions returns_line;
    returns_line.result_kind = GeometryKind::LineString;

    registerGeometryFunction<&shortestLine>(
        factory,
        "shortestLineCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the shortest line between two geometries, the same as `ST_ShortestLine` of PostGIS: a line of two points, from the point of the first geometry that is the nearest to the second geometry to the point of the second geometry that is the nearest to the first one. The coordinates are Cartesian (planar).

The length of the line is `distanceCartesian` of the geometries. If the geometries intersect, the line is one of their common points twice. If several pairs of points are at the same smallest distance, the pair that is found first is returned: the parts of the first geometry are searched in their order, and each of them against the parts of the second geometry in their order.

The result is `NULL` if one of the geometries is empty.
)",
            "shortestLineCartesian(geometry1, geometry2)",
            {first_argument, second_argument},
            {"The line of two points, or `NULL` (an empty line if the result type is `LineString`) if a geometry is empty.",
             {"LineString", "Geometry"}},
            {{"A line and a point",
              "SELECT asText(shortestLineCartesian('LINESTRING(0 0,10 0)', 'POINT(3 4)'))",
              "LINESTRING(3 0,3 4)"},
             {"Two polygons",
              "SELECT asText(shortestLineCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))'))",
              "LINESTRING(4 2,6 2)"}}),
        withScaling(returns_line));
    registerPostGISAliases(factory, "shortestLineCartesian", {"ST_ShortestLine"});

    registerGeometryFunction<&isWithinDistance>(
        factory,
        "dWithinCartesian",
        geometryFunctionDocumentation(
            R"(
Returns whether two geometries are within a distance of each other: whether `distanceCartesian` of them is not greater than `distance`. It is the same as `ST_DWithin` of PostGIS. The coordinates are Cartesian (planar).

The function does not calculate the distance to the end: it stops when it finds two points that are near enough, and it does not look at the parts that are certainly too far. So it is faster than the comparison of `distanceCartesian` with a number. It is also fast when one of the geometries is a constant and the other one is a column: what is needed to search the constant geometry is built once.

The result is false if one of the geometries is empty. A negative `distance` is an error.
)",
            "dWithinCartesian(geometry1, geometry2, distance)",
            {first_argument, second_argument, {"distance", "The distance, in the units of the coordinates. Not negative.", {"Float64"}}},
            {"1 if the geometries are within the distance, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A point and a line at the distance 4",
              "SELECT dWithinCartesian('POINT(1 1)', 'LINESTRING(1 5,2 7,1 9,14 12)', 4) AS within_4, "
              "dWithinCartesian('POINT(1 1)', 'LINESTRING(1 5,2 7,1 9,14 12)', 3.9) AS within_3_9",
              "1\t0"}}),
        withCollections(withScaling({}, {2}), GeometryCollectionPolicy::Any));
    registerPostGISAliases(factory, "dWithinCartesian", {"ST_DWithin"});

    registerGeometryFunction<&isFullyWithinDistance>(
        factory,
        "dFullyWithinCartesian",
        geometryFunctionDocumentation(
            R"(
Returns whether the second geometry is entirely within a distance of the first one: whether every point of `geometry2` is not farther than `distance` from `geometry1`. It is the same as `ST_DFullyWithin` of PostGIS. The coordinates are Cartesian (planar).

The test is exact for points, lines and the boundaries of polygons: a point at exactly `distance` is within. PostGIS tests against an approximation of the area around `geometry1` that is slightly smaller, so it returns false for some geometries that reach closer than 0.12 % of `distance` to the limit.

The inside of a polygon of `geometry2` is tested too: the result is false if `geometry1` goes around a place that is farther from it than `distance` (a hole of a polygon, the middle of a closed line, the place between several points), and the place is inside the polygon. Only a place that is narrower than about 1 % of `distance` can be missed.

The result is false if one of the geometries is empty. A negative `distance` is an error; with an infinite `distance` the result is true.
)",
            "dFullyWithinCartesian(geometry1, geometry2, distance)",
            {first_argument, second_argument, {"distance", "The distance, in the units of the coordinates. Not negative.", {"Float64"}}},
            {"1 if all of `geometry2` is within the distance of `geometry1`, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A point and a line whose farthest point is at the distance 17.03",
              "SELECT dFullyWithinCartesian('POINT(1 1)', 'LINESTRING(1 5,2 7,1 9,14 12)', 20) AS within_20, "
              "dFullyWithinCartesian('POINT(1 1)', 'LINESTRING(1 5,2 7,1 9,14 12)', 10) AS within_10",
              "1\t0"}}),
        withCollectionsOf(withCollections(withScaling({}, {2}), GeometryCollectionPolicy::Merged), 1, GeometryCollectionPolicy::AllOfSome));
    registerPostGISAliases(factory, "dFullyWithinCartesian", {"ST_DFullyWithin"});

    GeometryFunctionOptions point_only;
    point_only.kinds[0] = GeometryKinds::Point;

    registerGeometryFunction<&Geo::pointInsideCircle>(
        factory,
        "pointInsideCircle",
        geometryFunctionDocumentation(
            R"(
Returns whether a point is inside a circle: whether its distance to the centre is less than the radius. It is the same as `ST_PointInsideCircle` of PostGIS. The coordinates are Cartesian (planar).

A point at exactly the radius from the centre is not inside. The result is `NULL` if the geometry is not a point or is an empty point.
)",
            "pointInsideCircle(point, center_x, center_y, radius)",
            {{"point", "A point.", {"Point", "Geometry", "String"}},
             {"center_x", "The X coordinate of the centre of the circle.", {"Float64"}},
             {"center_y", "The Y coordinate of the centre of the circle.", {"Float64"}},
             {"radius", "The radius of the circle.", {"Float64"}}},
            {"1 if the point is inside the circle, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A point at the distance 0.5 from the centre",
              "SELECT pointInsideCircle('POINT(1 2)', 0.5, 2, 3) AS radius_3, pointInsideCircle('POINT(1 2)', 0.5, 2, 0.5) AS radius_0_5",
              "1\t0"}}),
        withCollections(point_only, GeometryCollectionPolicy::Null));
    registerPostGISAliases(factory, "pointInsideCircle", {"ST_PointInsideCircle"});

    /// The farthest points.

    registerGeometryFunction<&maxDistance, &maxDistanceOfOne>(
        factory,
        "maxDistanceCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the largest distance between a point of one geometry and a point of another one, the same as `ST_MaxDistance` of PostGIS. It is the distance between two vertices of the geometries. The coordinates are Cartesian (planar).

With one argument the function returns the largest distance between two vertices of the geometry, its diameter.

Of a polygon only the exterior ring is taken. The result is `NULL` if one of the geometries is empty.
)",
            "maxDistanceCartesian(geometry1[, geometry2])",
            {first_argument, {"geometry2", "Optional. The second geometry. The default is the first one.", {"Geometry", "String"}}},
            {"The largest distance, or `NULL` (`NaN` if the result type is not `Nullable`) if a geometry is empty.",
             {"Float64", "Nullable(Float64)"}},
            {{"A point and a line",
              "SELECT maxDistanceCartesian('POINT(0 0)', 'LINESTRING(2 0,0 2)')",
              "2"},
             {"The diagonal of a rectangle",
              "SELECT maxDistanceCartesian('POLYGON((0 0,4 0,4 3,0 3,0 0))')",
              "5"}}),
        withCollections(withScaling({}, {}, GeometryQuantity::Length), GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "maxDistanceCartesian", {"ST_MaxDistance"});

    registerGeometryFunction<&longestLine, &longestLineOfOne>(
        factory,
        "longestLineCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the longest line between two geometries, the same as `ST_LongestLine` of PostGIS: a line of two points, from the vertex of the first geometry to the vertex of the second geometry that are the farthest apart. The coordinates are Cartesian (planar).

With one argument the function returns the line between the two vertices of the geometry that are the farthest apart.

The length of the line is `maxDistanceCartesian` of the geometries. Of a polygon only the exterior ring is taken. If several pairs of vertices are at the same largest distance, one of them is returned, the same one as in PostGIS. The result is `NULL` if one of the geometries is empty.
)",
            "longestLineCartesian(geometry1[, geometry2])",
            {first_argument, {"geometry2", "Optional. The second geometry. The default is the first one.", {"Geometry", "String"}}},
            {"The line of two points, or `NULL` (an empty line if the result type is `LineString`) if a geometry is empty.",
             {"LineString", "Geometry"}},
            {{"A point and a line",
              "SELECT asText(longestLineCartesian('POINT(0 0)', 'LINESTRING(2 0,0 3)'))",
              "LINESTRING(0 0,0 3)"},
             {"The two vertices of a polygon that are the farthest apart",
              "SELECT asText(longestLineCartesian('POLYGON((0 0,5 0,4 3,0 3,0 0))'))",
              "LINESTRING(0 3,5 0)"}}),
        withCollections(withScaling(returns_line), GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "longestLineCartesian", {"ST_LongestLine"});

    /// Measures of similarity.

    registerGeometryFunction<static_cast<NumberOfTwo>(&Geo::hausdorffDistance), static_cast<NumberOfTwoAndNumber>(&Geo::hausdorffDistance)>(
        factory,
        "hausdorffDistanceCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the Hausdorff distance between two geometries, a measure of how different they are, the same as `ST_HausdorffDistance` of PostGIS. The coordinates are Cartesian (planar).

It is the discrete Hausdorff distance: the largest of the distances from a vertex of one geometry to the other geometry (to its points, lines and boundaries of polygons). So it is only an approximation of the Hausdorff distance, which takes all the points of the geometries, not only the vertices.

With `densify_fraction` every segment is also measured at the points that divide it into equal parts not longer than this fraction of the segment (into `round(1 / densify_fraction)` parts), which makes the approximation better. The fraction must be greater than 0 and not greater than 1.

The result is `NULL` if one of the geometries is empty.
)",
            "hausdorffDistanceCartesian(geometry1, geometry2[, densify_fraction])",
            {first_argument,
             second_argument,
             {"densify_fraction", "Optional. The fraction of a segment at which additional points are measured, in (0, 1].", {"Float64"}}},
            {"The distance, or `NULL` (`NaN` if the result type is not `Nullable`) if a geometry is empty.",
             {"Float64", "Nullable(Float64)"}},
            {{"Two lines, without and with additional points",
              "SELECT hausdorffDistanceCartesian('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)') AS vertices, "
              "hausdorffDistanceCartesian('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)', 0.5) AS densified",
              "14.142135623730951\t70"}}),
        withCollections(withScaling({}, {}, GeometryQuantity::Length), GeometryCollectionPolicy::LinesAndPoints));
    registerPostGISAliases(factory, "hausdorffDistanceCartesian", {"ST_HausdorffDistance"});

    registerGeometryFunction<static_cast<NumberOfTwo>(&Geo::frechetDistance), static_cast<NumberOfTwoAndNumber>(&Geo::frechetDistance)>(
        factory,
        "frechetDistanceCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the Fréchet distance between two geometries, a measure of how different two lines are that takes the order of their points into account, the same as `ST_FrechetDistance` of PostGIS. The coordinates are Cartesian (planar).

It is the discrete Fréchet distance between the sequences of the vertices of the geometries: the length of the shortest leash with which a person and a dog can walk along the two sequences from the start to the end, each of them going from vertex to vertex without going back. The function finds it the way PostGIS does, by looking at the pairs of vertices near the diagonal of the table of all pairs, so for some inputs the result is greater than the smallest possible leash.

With `densify_fraction` greater than 0 every segment is divided into equal parts not longer than this fraction of the segment first, which brings the result closer to the Fréchet distance of the lines themselves. The fraction must not be greater than 1; zero or a negative number means no division.

The result is `NULL` if one of the geometries is empty.
)",
            "frechetDistanceCartesian(geometry1, geometry2[, densify_fraction])",
            {first_argument,
             second_argument,
             {"densify_fraction",
              "Optional. The fraction of a segment into which the segments are divided, not greater than 1.",
              {"Float64"}}},
            {"The distance, or `NULL` (`NaN` if the result type is not `Nullable`) if a geometry is empty.",
             {"Float64", "Nullable(Float64)"}},
            {{"Two lines, without and with additional points",
              "SELECT frechetDistanceCartesian('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)') AS vertices, "
              "frechetDistanceCartesian('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)', 0.5) AS densified",
              "70.71067811865476\t50"}}),
        withCollections(withScaling({}, {}, GeometryQuantity::Length), GeometryCollectionPolicy::LinesAndPoints));
    registerPostGISAliases(factory, "frechetDistanceCartesian", {"ST_FrechetDistance"});

    registerGeometryFunction<&Geo::minimumClearance>(
        factory,
        "minimumClearance",
        geometryFunctionDocumentation(
            R"(
Returns the minimum clearance of a geometry, the same as `ST_MinimumClearance` of PostGIS: the smallest distance by which a vertex can be moved to make the geometry invalid. It tells how robust a geometry is to the rounding of its coordinates. The coordinates are Cartesian (planar).

It is the smallest of the distances between two different vertices of the geometry and between a vertex and a segment that the vertex is not an end of. If there is no such pair (the geometry is a point or is empty), the result is infinity.
)",
            "minimumClearance(geometry)",
            {geometry_argument},
            {"The minimum clearance, or `inf` if the geometry has none.", {"Float64", "Nullable(Float64)"}},
            {{"A polygon with a vertex near its opposite side",
              "SELECT minimumClearance('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))')",
              "0.00032"}}),
        withCollections(withScaling({}, {}, GeometryQuantity::Length), GeometryCollectionPolicy::LinesAndPoints));
    registerPostGISAliases(factory, "minimumClearance", {"ST_MinimumClearance"});

    registerGeometryFunction<&Geo::minimumClearanceLine>(
        factory,
        "minimumClearanceLine",
        geometryFunctionDocumentation(
            R"(
Returns the line of two points whose length is the minimum clearance of a geometry (see `minimumClearance`), the same as `ST_MinimumClearanceLine` of PostGIS: from a vertex of the geometry to another vertex, or to the nearest point of a segment. The coordinates are Cartesian (planar).

If the geometry has no minimum clearance (it is a point or is empty), the result is an empty line. If several pairs are at the same distance, one of them is returned, and it can be another one than in PostGIS; two vertices are returned in their order in the geometry.
)",
            "minimumClearanceLine(geometry)",
            {geometry_argument},
            {"The line of two points, or an empty line.", {"LineString", "Geometry"}},
            {{"A polygon with a vertex near its opposite side",
              "SELECT asText(minimumClearanceLine('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))'))",
              "LINESTRING(0.5 0.00032,0.5 0)"}}),
        withCollections(withScaling(returns_line), GeometryCollectionPolicy::LinesAndPoints));
    registerPostGISAliases(factory, "minimumClearanceLine", {"ST_MinimumClearanceLine"});

    /// Positions along a line.

    registerGeometryFunction<&lineInterpolatePoint>(
        factory,
        "lineInterpolatePointCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the point of a line at a fraction of its length, the same as `ST_LineInterpolatePoint` of PostGIS. The coordinates are Cartesian (planar).

The fraction is from 0 (the first point of the line) to 1 (the last point). The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result for an empty line is an empty point.
)",
            "lineInterpolatePointCartesian(line, fraction)",
            {line_argument, {"fraction", "The fraction of the length of the line, from 0 to 1.", {"Float64"}}},
            {"The point. An empty point for an empty line.", {"Point", "Geometry"}},
            {{"A quarter and three quarters of a line",
              "SELECT asText(lineInterpolatePointCartesian('LINESTRING(0 0,10 0,10 10)', 0.25)) AS quarter, "
              "asText(lineInterpolatePointCartesian('LINESTRING(0 0,10 0,10 10)', 0.75)) AS three_quarters",
              "POINT(5 0)\tPOINT(10 5)"}}),
        withScaling({}));
    registerPostGISAliases(factory, "lineInterpolatePointCartesian", {"ST_LineInterpolatePoint"});

    GeometryFunctionOptions returns_points;
    returns_points.result_kind = GeometryKind::MultiPoint;

    registerGeometryFunction<
        static_cast<void (*)(const GeometryView &, Float64, bool, Geo::Geometry &)>(&Geo::lineInterpolatePoints),
        static_cast<void (*)(const GeometryView &, Float64, Geo::Geometry &)>(&Geo::lineInterpolatePoints)>(
        factory,
        "lineInterpolatePointsCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the points of a line at regular intervals, the same as `ST_LineInterpolatePoints` of PostGIS: at `fraction` of the length of the line, at two times `fraction`, and so on up to the end of the line. The coordinates are Cartesian (planar).

If `repeat` is false, only the first of these points is returned. The fraction is from 0 to 1; with the fraction 0 the result is the first point of the line.

The geometry must be a `LineString`: another type is an error, and so is a fraction outside of [0, 1]. The result is a `MultiPoint`; when the type of the result depends on the data (the argument is a `Geometry` or a `String`), a single point is returned as a `Point`, as in PostGIS. The result for an empty line is an empty point.
)",
            "lineInterpolatePointsCartesian(line, fraction[, repeat])",
            {line_argument,
             {"fraction", "The distance between the points as a fraction of the length of the line, from 0 to 1.", {"Float64"}},
             {"repeat", "Optional. If `false`, only the first point is returned. The default is `true`.", {"Bool"}}},
            {"The points.", {"MultiPoint", "Geometry"}},
            {{"Every quarter of a line",
              "SELECT asText(lineInterpolatePointsCartesian('LINESTRING(0 0,10 0)', 0.25))",
              "MULTIPOINT((2.5 0),(5 0),(7.5 0),(10 0))"},
             {"Only the first point",
              "SELECT asText(lineInterpolatePointsCartesian('LINESTRING(0 0,10 0)', 0.25, false))",
              "POINT(2.5 0)"}}),
        withScaling(returns_points));
    registerPostGISAliases(factory, "lineInterpolatePointsCartesian", {"ST_LineInterpolatePoints"});

    registerGeometryFunction<&Geo::lineLocatePoint>(
        factory,
        "lineLocatePointCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the place of the point of a line that is the nearest to a given point, as a fraction of the length of the line from 0 to 1, the same as `ST_LineLocatePoint` of PostGIS. The coordinates are Cartesian (planar).

It is the opposite of `lineInterpolatePointCartesian`. If several points of the line are at the same smallest distance, the first of them along the line is taken.

The first geometry must be a `LineString` and the second one a `Point`: other types are an error. The result is 0 for an empty line and `NULL` for an empty point.
)",
            "lineLocatePointCartesian(line, point)",
            {line_argument, {"point", "A point.", {"Point", "Geometry", "String"}}},
            {"The fraction of the length of the line, from 0 to 1.", {"Float64", "Nullable(Float64)"}},
            {{"A point of the line and a point beside it",
              "SELECT lineLocatePointCartesian('LINESTRING(0 0,10 0,10 10)', 'POINT(10 4)') AS on_line, "
              "lineLocatePointCartesian('LINESTRING(0 0,10 0,10 10)', 'POINT(5 3)') AS beside",
              "0.7\t0.25"}}),
        withScaling({}));
    registerPostGISAliases(factory, "lineLocatePointCartesian", {"ST_LineLocatePoint"});

    registerGeometryFunction<&Geo::lineSubstring>(
        factory,
        "lineSubstringCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the part of a line between two fractions of its length, the same as `ST_LineSubstring` of PostGIS. The coordinates are Cartesian (planar).

The fractions are from 0 (the first point of the line) to 1 (the last point), and `start_fraction` must not be greater than `end_fraction`. The result is a `LineString`, or a `Point` if the fractions are equal.

For a `MultiLineString` the fractions are of the total length of its lines, and the result is a `MultiLineString` of the parts of the lines that are in the range. Where PostGIS also returns the single points at which the range only touches the end of a line, they are left out here.

Other types of geometries are an error. The result is `NULL` for an empty line.
)",
            "lineSubstringCartesian(line, start_fraction, end_fraction)",
            {{"line", "A line or lines.", {"LineString", "MultiLineString", "Geometry", "String"}},
             {"start_fraction", "The fraction of the length at which the part starts, from 0 to 1.", {"Float64"}},
             {"end_fraction", "The fraction of the length at which the part ends, from 0 to 1.", {"Float64"}}},
            {"The part of the line: a `LineString`, a `MultiLineString` or a `Point`.", {"Geometry"}},
            {{"The middle half of a line",
              "SELECT asText(lineSubstringCartesian('LINESTRING(0 0,10 0,10 10)', 0.25, 0.75))",
              "LINESTRING(5 0,10 0,10 5)"},
             {"The middle half of two lines",
              "SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,10 0),(20 0,30 0))', 0.25, 0.75))",
              "MULTILINESTRING((5 0,10 0),(20 0,25 0))"}}),
        withScaling({}));
    registerPostGISAliases(factory, "lineSubstringCartesian", {"ST_LineSubstring"});

    /// Directions.

    registerGeometryFunction<&Geo::azimuth>(
        factory,
        "azimuthCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the azimuth of the direction from one point to another, the same as `ST_Azimuth` of PostGIS: the angle in radians from the direction of the Y axis ("north") clockwise. It is 0 for a point straight above, π/2 for a point to the right, π for a point below and 3π/2 for a point to the left. The coordinates are Cartesian (planar).

The result is in [0, 2π). It is `NULL` if the points are equal. Both geometries must be points that are not empty: otherwise it is an error.
)",
            "azimuthCartesian(origin, target)",
            {{"origin", "The point from which the direction is taken.", point_types},
             {"target", "The point to which the direction is taken.", point_types}},
            {"The azimuth in radians, or `NULL` (`NaN` if the result type is not `Nullable`) if the points are equal.",
             {"Float64", "Nullable(Float64)"}},
            {{"North-east, east and south",
              "SELECT azimuthCartesian('POINT(0 0)', 'POINT(1 1)') AS north_east, azimuthCartesian('POINT(0 0)', 'POINT(1 0)') AS east, "
              "azimuthCartesian('POINT(0 0)', 'POINT(0 -1)') AS south",
              "0.7853981633974483\t1.5707963267948966\t3.141592653589793"}}),
        withScaling({}));
    registerPostGISAliases(factory, "azimuthCartesian", {"ST_Azimuth"});

    registerGeometryFunction<
        static_cast<NumberOfThree>(&Geo::angle), static_cast<NumberOfFour>(&Geo::angle), static_cast<NumberOfTwo>(&Geo::angle)>(
        factory,
        "angleCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the angle between two directions, in radians, measured clockwise from the first direction to the second one, the same as `ST_Angle` of PostGIS. The coordinates are Cartesian (planar). The result is in [0, 2π).

The directions are given in one of three ways:
- three points: the angle at `point2` from the direction to `point1` to the direction to `point3`;
- four points: the angle from the direction `point1` → `point2` to the direction `point3` → `point4`;
- two lines: the angle from the direction of the first line to the direction of the second one, where the direction of a line is from its first point to its last point.

The result is `NULL` if a direction is not defined (its two points are equal). With points, the geometries must be points that are not empty: otherwise it is an error. With two geometries, the result is `NULL` if one of them is not a `LineString` or is empty.
)",
            "angleCartesian(point1, point2, point3[, point4]), angleCartesian(line1, line2)",
            {{"point1, point2, point3, point4", "Points.", point_types},
             {"line1, line2", "Lines.", {"LineString", "Geometry", "String"}}},
            {"The angle in radians, or `NULL` (`NaN` if the result type is not `Nullable`) if a direction is not defined.",
             {"Float64", "Nullable(Float64)"}},
            {{"A right angle given by three points, by two lines and by four points",
              "SELECT angleCartesian('POINT(0 1)', 'POINT(0 0)', 'POINT(1 0)') AS three_points, "
              "angleCartesian('LINESTRING(0 0,0 1)', 'LINESTRING(0 0,1 0)') AS two_lines, "
              "angleCartesian('POINT(0 0)', 'POINT(0 1)', 'POINT(5 5)', 'POINT(6 5)') AS four_points",
              "1.5707963267948966\t1.5707963267948966\t1.5707963267948966"}}),
        withCollections(withScaling({}), GeometryCollectionPolicy::Null));
    registerPostGISAliases(factory, "angleCartesian", {"ST_Angle"});

    registerGeometryFunction<
        static_cast<bool (*)(const GeometryView &, Float64, Float64, Geo::Point &)>(&Geo::project),
        static_cast<bool (*)(const GeometryView &, const GeometryView &, Float64, Geo::Point &)>(&Geo::project)>(
        factory,
        "projectCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the point at a distance from a point in a direction, the same as `ST_Project` of PostGIS for geometries. The coordinates are Cartesian (planar).

The direction is given in one of two ways:
- by an azimuth: the angle in radians from the direction of the Y axis clockwise, as `azimuthCartesian` returns it;
- by another point: the result is at `distance` from `target`, further along the direction from `origin` to `target`. If the two points are equal, the result is `target`.

A negative distance goes the opposite way. The geometries must be points: other types are an error. The result is `NULL` if a point is empty.
)",
            "projectCartesian(origin, distance, azimuth), projectCartesian(origin, target, distance)",
            {{"origin", "The point from which the direction is taken.", point_types},
             {"target", "The point to which the direction is taken, and from which the distance is measured.", point_types},
             {"distance", "The distance, in the units of the coordinates.", {"Float64"}},
             {"azimuth", "The direction: the angle in radians from the Y axis clockwise.", {"Float64"}}},
            {"The point, or `NULL` (an empty point if the result type is `Point`) if a point is empty.", {"Point", "Geometry"}},
            {{"Five units up",
              "SELECT asText(projectCartesian('POINT(1 1)', 5, 0), 6)",
              "POINT(1 6)"},
             {"Five units further along a direction",
              "SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3 4)', 5), 6)",
              "POINT(6 8)"}}));
    registerPostGISAliases(factory, "projectCartesian", {"ST_Project"});

    /// The centre of a geometry by other measures.

    GeometryFunctionOptions returns_center_and_radius;
    returns_center_and_radius.custom_result_type = &minimumBoundingRadiusType;

    registerGeometryFunction<&minimumBoundingRadius>(
        factory,
        "minimumBoundingRadius",
        geometryFunctionDocumentation(
            R"(
Returns the centre and the radius of the smallest circle that contains a geometry, the same as `ST_MinimumBoundingRadius` of PostGIS. The coordinates are Cartesian (planar).

The result is a tuple of two named elements, `center` and `radius`. The circle is found exactly, up to the rounding of the calculations. For a geometry of one point the radius is 0, and for an empty geometry the centre is an empty point and the radius is 0.

The function `minimumBoundingCircle` returns the circle as a polygon.
)",
            "minimumBoundingRadius(geometry)",
            {geometry_argument},
            {"The centre and the radius of the circle. `NULL` if the argument is `NULL`.",
             {"Tuple(center Point, radius Float64)", "Nullable(Tuple(center Point, radius Float64))"}},
            {{"A line",
              "SELECT minimumBoundingRadius('LINESTRING(0 0,2 0)')",
              "((1,0),1)"},
             {"Three points",
              "SELECT asText(tupleElement(minimumBoundingRadius('MULTIPOINT((0 0),(4 0),(2 1))') AS circle, 'center')) AS center, "
              "tupleElement(circle, 'radius') AS radius",
              "POINT(2 0)\t2"}}),
        withCollections(withScaling(returns_center_and_radius), GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "minimumBoundingRadius", {"ST_MinimumBoundingRadius"});

    registerGeometryFunction<
        static_cast<void (*)(const GeometryView &, Int64, Geo::Geometry &)>(&Geo::minimumBoundingCircle),
        static_cast<void (*)(const GeometryView &, Geo::Geometry &)>(&Geo::minimumBoundingCircle)>(
        factory,
        "minimumBoundingCircle",
        geometryFunctionDocumentation(
            R"(
Returns the smallest circle that contains a geometry as a polygon, the same as `ST_MinimumBoundingCircle` of PostGIS. The coordinates are Cartesian (planar).

The circle is approximated by a polygon of `segments_per_quarter` segments in every quarter of the circle, 48 by default. The ring starts from the top of the circle and goes clockwise. The sides of the polygon touch the circle from the outside, so the polygon contains the geometry.

If the geometry is one point (the radius is zero), the result is that point. The result for an empty geometry is an empty point. The function `minimumBoundingRadius` returns the centre and the radius of the circle.
)",
            "minimumBoundingCircle(geometry[, segments_per_quarter])",
            {geometry_argument,
             {"segments_per_quarter",
              "Optional. The number of segments in a quarter of the circle, at least 1. The default is 48.",
              {"Int64"}}},
            {"The circle as a `Polygon`, or a `Point`.", {"Geometry"}},
            {{"Three points, a circle of 8 segments",
              "SELECT asText(minimumBoundingCircle('MULTIPOINT((0 0),(4 0),(2 3))', 2), 6)",
              "POLYGON((2 3.178516,3.658295 2.491628,4.345183 0.833333,3.658295 -0.824962,2 -1.51185,0.341705 -0.824962,-0.345183 "
              "0.833333,0.341705 2.491628,2 3.178516))"},
             {"A point",
              "SELECT asText(minimumBoundingCircle('POINT(1 2)'))",
              "POINT(1 2)"}}),
        withCollections(withScaling({}), GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "minimumBoundingCircle", {"ST_MinimumBoundingCircle"});

    registerGeometryFunction<&geometricMedian, &geometricMedianWithTolerance, &geometricMedianWithIterations, &geometricMedianWithAll>(
        factory,
        "geometricMedian",
        geometryFunctionDocumentation(
            R"(
Returns the geometric median of points, the same as `ST_GeometricMedian` of PostGIS: the point with the smallest sum of the distances to the points. Unlike the centroid, it is not pulled far by a few distant points. The coordinates are Cartesian (planar).

The median is found approximately, by iterations that start from the centroid and stop when an iteration decreases the sum of the distances by less than `tolerance`, or after `max_iterations` iterations. By default the tolerance is a millionth of the smaller side of the bounding box of the points (but not less than 1e-8), and there are at most 10000 iterations. With `fail_if_not_converged` it is an error if the iterations did not reach the tolerance.

The geometry must be a `Point` or a `MultiPoint`: other types are an error, and so are a negative tolerance and a negative number of iterations. The result for an empty geometry is an empty point.
)",
            "geometricMedian(points[, tolerance[, max_iterations[, fail_if_not_converged]]])",
            {{"points", "The points.", {"MultiPoint", "Point", "Geometry", "String"}},
             {"tolerance", "Optional. The decrease of the sum of the distances at which the iterations stop. Not negative.", {"Float64"}},
             {"max_iterations", "Optional. The largest number of iterations. The default is 10000.", {"Int64"}},
             {"fail_if_not_converged",
              "Optional. If `true`, it is an error when the tolerance is not reached within `max_iterations`. The default is `false`.",
              {"Bool"}}},
            {"The median. An empty point for an empty geometry.", {"Point", "Geometry"}},
            {{"Three points near each other and one far away",
              "SELECT asText(geometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))'), 6) AS median, "
              "asText(centroidCartesian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))'), 6) AS centroid",
              "POINT(1.976155 1.976155)\tPOINT(50.75 50.75)"},
             {"Three iterations",
              "SELECT asText(geometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', 0.1, 3), 6)",
              "POINT(3.49629 3.49629)"}}),
        withScaling({}, {1}));
    registerPostGISAliases(factory, "geometricMedian", {"ST_GeometricMedian"});
}

}
