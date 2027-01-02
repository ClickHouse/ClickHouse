#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Hulls.h>
#include <Common/Geometry/LineMerge.h>
#include <Common/Geometry/RandomPoints.h>
#include <Common/Geometry/Simplify.h>
#include <Common/Geometry/Snap.h>
#include <Common/thread_local_rng.h>

namespace DB
{

namespace
{

/// `ST_GeneratePoints(polygon, point_count)`: PostGIS takes a random seed for every call, so every row gets its own one.
bool generatePointsRandom(const Geo::GeometryView & polygon, Int64 point_count, Geo::Geometry & result)
{
    return Geo::generatePoints(polygon, point_count, thread_local_rng(), result);
}

}

REGISTER_FUNCTION(GeometryFunctionsProcessing)
{
    /// The result has the type of the first argument, or it is empty: the lines and the rings get other points,
    /// a `Ring` is returned as a polygon of one ring, and snapping can only return the only element of a multi-geometry.
    GeometryFunctionOptions same_type;
    same_type.result_kind_of_argument = 0;

    registerGeometryFunction<&Geo::simplify, &Geo::simplifyPreserveCollapsed>(
        factory,
        "simplify",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with fewer points: its lines and rings are simplified with the Douglas-Peucker algorithm, the same as `ST_Simplify` of PostGIS.

A point is kept only if it is farther than `tolerance` from the segment between the kept points around it. The end points of a line and the first point of a ring are always kept. With the tolerance `0` only the points that are exactly on the segment between their neighbours are removed.

Every line and every ring is simplified on its own, so the result of a valid polygon can be invalid: its rings can cross each other.

A line that collapses to two equal points and a polygon whose exterior ring collapses to fewer than four points are removed from the result, and a hole that collapses is removed from its polygon. If nothing is left, the result is `NULL`. With `preserve_collapsed` they stay: a line that collapses is kept as its two end points, and the exterior ring of a polygon keeps at least four points.

A geometry of points, an empty geometry, and a geometry from which no point is removed are returned as they are. A `Ring` is simplified as a polygon of one ring.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type, and it is an empty geometry instead of `NULL` if the geometry collapses. Otherwise the result is of the type `Geometry`.
)",
            "simplify(geometry, tolerance[, preserve_collapsed])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"tolerance", "The distance tolerance, in the units of the coordinates.", {"Float64"}},
             {"preserve_collapsed",
              "Optional. If `true`, the lines and the polygons that collapse are kept. The default is `false`.",
              {"Bool"}}},
            {"The simplified geometry, or `NULL` (an empty geometry if the result is of a geometry data type) if the geometry collapses.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line",
              "SELECT asText(simplify('LINESTRING(0 0,1 0.1,2 0,3 5,4 0,5 0.2,6 0)', 0.5))",
              "LINESTRING(0 0,2 0,3 5,4 0,6 0)"},
             {"A polygon that is smaller than the tolerance",
              "SELECT asText(simplify('POLYGON((0 0,1 0,1 1,0 1,0 0))', 10)) AS removed, "
              "asText(simplify('POLYGON((0 0,1 0,1 1,0 1,0 0))', 10, true)) AS preserved",
              "\\N\tPOLYGON((0 0,1 0,1 1,0 0))"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "simplify", {"ST_Simplify"});

    GeometryFunctionOptions of_area_tolerance = withScalingOfLinesAndAreas(same_type);
    of_area_tolerance.scaling->arguments[1] = GeometryQuantity::Area;

    registerGeometryFunction<&Geo::simplifyVW>(
        factory,
        "simplifyVW",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with fewer points: its lines and rings are simplified with the Visvalingam-Whyatt algorithm, the same as `ST_SimplifyVW` of PostGIS.

The weight of a point is the area of the triangle of the point and its two neighbours. The point with the smallest area is removed, the areas of its two neighbours are calculated anew, and so on. The result keeps the points whose area at the moment of the removal is not less than `area_tolerance`, so the tolerance is an area: it is in the squared units of the coordinates. The end points of a line are always kept, and the exterior ring of a polygon keeps at least four points. A hole that is left with fewer than four points is removed from its polygon.

With a tolerance that is infinite or `NaN` no point is kept: the lines become empty and the polygons are removed, so the result for a polygon is `NULL`.

Every line and every ring is simplified on its own, so the result of a valid polygon can be invalid: its rings can cross each other.

A geometry of points and an empty geometry are returned as they are. A `Ring` is simplified as a polygon of one ring.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type, and it is an empty geometry instead of `NULL` if a polygon is removed. Otherwise the result is of the type `Geometry`.
)",
            "simplifyVW(geometry, area_tolerance)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"area_tolerance", "The area tolerance, in the squared units of the coordinates.", {"Float64"}}},
            {"The simplified geometry, or `NULL` (an empty geometry if the result is of a geometry data type) if a polygon is removed.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line",
              "SELECT asText(simplifyVW('LINESTRING(5 2,3 8,6 20,7 25,10 10)', 30))",
              "LINESTRING(5 2,7 25,10 10)"}}),
        withCollections(of_area_tolerance, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "simplifyVW", {"ST_SimplifyVW"});

    registerGeometryFunction<&Geo::chaikinSmoothing, &Geo::chaikinSmoothingIterations, &Geo::chaikinSmoothingPreserveEndPoints>(
        factory,
        "chaikinSmoothing",
        geometryFunctionDocumentation(
            R"(
Returns a smoothed geometry: the corners of its lines and rings are cut with the algorithm of Chaikin, the same as `ST_ChaikinSmoothing` of PostGIS.

In one iteration every vertex is replaced by two points: at 1/4 of the length of the two edges that meet at the vertex. So the number of points is about twice as large after every iteration. The end points of a line stay where they are. The first vertex of a ring is replaced as any other one, unless `preserve_end_points` is `true`.

The number of iterations is from 1 to 5; an exception is thrown for another number.

A geometry of points and an empty geometry are returned as they are. A `Ring` is smoothed as a polygon of one ring.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "chaikinSmoothing(geometry[, iterations[, preserve_end_points]])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"iterations", "Optional. The number of iterations, from 1 to 5. The default is 1.", {"Int64"}},
             {"preserve_end_points", "Optional. If `true`, the first vertex of every ring stays. The default is `false`.", {"Bool"}}},
            {"The smoothed geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line",
              "SELECT asText(chaikinSmoothing('LINESTRING(0 0,4 4,8 0)')) AS once, "
              "asText(chaikinSmoothing('LINESTRING(0 0,4 4,8 0)', 2)) AS twice",
              "LINESTRING(0 0,3 3,5 3,8 0)\tLINESTRING(0 0,2.25 2.25,3.5 3,4.5 3,5.75 2.25,8 0)"},
             {"A polygon",
              "SELECT asText(chaikinSmoothing('POLYGON((0 0,8 0,8 8,0 8,0 0))')) AS smoothed, "
              "asText(chaikinSmoothing('POLYGON((0 0,8 0,8 8,0 8,0 0))', 1, true)) AS with_the_first_vertex",
              "POLYGON((2 0,6 0,8 2,8 6,6 8,2 8,0 6,0 2,2 0))\tPOLYGON((0 0,6 0,8 2,8 6,6 8,2 8,0 6,0 0))"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "chaikinSmoothing", {"ST_ChaikinSmoothing"});

    registerGeometryFunction<&Geo::convexHullGeometry>(
        factory,
        "convexHullCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the convex hull of a geometry: the smallest convex geometry that contains it, the same as `ST_ConvexHull` of PostGIS. The coordinates are Cartesian (planar).

The type of the result depends on the points of the geometry:
- no points: the empty geometry as it is;
- one distinct point: a `Point`;
- several points on one line: a `LineString` of two points, the ends of the line;
- otherwise: a `Polygon` of one ring. The ring is clockwise, it starts from the lowest point (the leftmost one of the lowest points), and it has no points inside its edges.

The vertices of the hull are points of the geometry, so the hull is exact.

The function `polygonConvexHullCartesian` calculates the same hull and returns it as a `Polygon` in all cases.
)",
            "convexHullCartesian(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The convex hull: a `Polygon`, a `LineString`, a `Point`, or an empty geometry.", {"Geometry"}},
            {{"The hull of points",
              "SELECT asText(convexHullCartesian('MULTIPOINT((0 0),(4 0),(4 3),(2 1),(0 3),(2 5))'))",
              "POLYGON((0 0,0 3,2 5,4 3,4 0,0 0))"},
             {"Points on one line",
              "SELECT asText(convexHullCartesian('LINESTRING(0 0,2 2,4 4)'))",
              "LINESTRING(0 0,4 4)"}}),
        withCollectionAsPoints(withScaling({})));
    registerPostGISAliases(factory, "convexHullCartesian", {"ST_ConvexHull"});

    registerGeometryFunction<&Geo::orientedEnvelope>(
        factory,
        "orientedEnvelope",
        geometryFunctionDocumentation(
            R"(
Returns the rectangle of the smallest area that contains a geometry, where the rectangle can be rotated, the same as `ST_OrientedEnvelope` of PostGIS. The coordinates are Cartesian (planar).

The type of the result depends on the points of the geometry:
- no points: an empty `Polygon`;
- one distinct point: a `Point`;
- several points on one line: a `LineString` of two points, the ends of the line;
- otherwise: a `Polygon` of one ring of five points, which are the four corners of the rectangle clockwise and the first one of them again.

One side of the rectangle is on an edge of the convex hull of the geometry. If several edges give rectangles of the same area (every edge of a rectangle and of an acute triangle does), one of them is returned, and it can start from another corner than the result of PostGIS. The corners are calculated in floating-point numbers, so they can differ from the ones of PostGIS in the last digits.

The function `polygonMinimumRotatedRectangleCartesian` calculates the same rectangle and returns it as a `Polygon` in all cases.
)",
            "orientedEnvelope(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The rectangle: a `Polygon`, or a `LineString`, a `Point` or an empty `Polygon` if there is no rectangle.", {"Geometry"}},
            {{"A rectangle that is not rotated",
              "SELECT asText(orientedEnvelope('MULTIPOINT((0 0),(10 0),(3 2),(7 3))'))",
              "POLYGON((10 0,0 0,0 3,10 3,10 0))"},
             {"A rotated rectangle",
              "SELECT asText(orientedEnvelope('LINESTRING(0 0,5 5,2 3)'))",
              "POLYGON((5 5,0 0,-0.5 0.5,4.5 5.5,5 5))"}}),
        withCollections(withScaling({}), GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "orientedEnvelope", {"ST_OrientedEnvelope"});

    registerGeometryFunction<&Geo::lineMerge, &Geo::lineMergeDirected>(
        factory,
        "lineMerge",
        geometryFunctionDocumentation(
            R"(
Returns the lines of a geometry sewn together: the lines that touch at their end points are joined into longer lines, the same as `ST_LineMerge` of PostGIS.

The lines are the lines of a `LineString` or a `MultiLineString` and the rings of polygons. Two lines are joined at a point only if it is an end point of both of them and of no other line: where three or more lines meet, all of them end. The lines that cross each other are not split.

A line can be reversed to be joined, and the joined line has the direction of the majority of its lines. With `directed` the lines are not reversed: they are joined only from the end of one line to the start of another one.

The result is a `LineString` if there is one line after the joining, and a `MultiLineString` otherwise. For a geometry without lines (a geometry of points) it is an empty `MultiLineString`, where PostGIS returns an empty geometry collection. An empty geometry is returned as it is.
)",
            "lineMerge(geometry[, directed])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"directed", "Optional. If `true`, the lines are not reversed. The default is `false`.", {"Bool"}}},
            {"The joined lines: a `LineString` or a `MultiLineString`.", {"Geometry"}},
            {{"Three lines",
              "SELECT asText(lineMerge('MULTILINESTRING((0 0,1 1),(1 1,2 2),(5 5,6 6))'))",
              "MULTILINESTRING((0 0,1 1,2 2),(5 5,6 6))"},
             {"Lines of opposite directions",
              "SELECT asText(lineMerge('MULTILINESTRING((0 0,1 1),(2 2,1 1))')) AS merged, "
              "asText(lineMerge('MULTILINESTRING((0 0,1 1),(2 2,1 1))', true)) AS directed",
              "LINESTRING(0 0,1 1,2 2)\tMULTILINESTRING((0 0,1 1),(2 2,1 1))"}}),
        withEmptyCollectionAsItIs(withCollections({}, GeometryCollectionPolicy::Lines)));
    registerPostGISAliases(factory, "lineMerge", {"ST_LineMerge"});

    registerGeometryFunction<&Geo::snap>(
        factory,
        "geometrySnap",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with its vertices and segments snapped to the vertices of another geometry, the same as `ST_Snap` of PostGIS. It makes the points of two geometries that almost coincide equal, for example before an intersection of the geometries is calculated.

First the vertices are snapped: for every vertex of `reference` in turn, the closest vertex of `geometry` that is closer to it than `tolerance` is moved to it. Then the segments are snapped: every vertex of `reference` that is not a vertex of the result yet is inserted as a new vertex into the closest segment that is closer to it than `tolerance`. Every point, line and ring of `geometry` is snapped on its own, so the result of a valid geometry can be invalid.

The comparisons with the tolerance are strict, so nothing is snapped with a tolerance that is zero or negative.

An empty geometry is returned as it is.

If both geometries are of geometry data types, such as `LineString`, and no argument is `Nullable`, the result is of the data type of `geometry`. Otherwise the result is of the type `Geometry`, and it holds a geometry of the type of `geometry`, but a multi-geometry of one element is returned as this element (a `MultiPoint` of one point as a `Point`), as in PostGIS.
)",
            "geometrySnap(geometry, reference, tolerance)",
            {{"geometry", "The geometry to snap.", {"Geometry", "String"}},
             {"reference", "The geometry whose vertices the first one is snapped to.", {"Geometry", "String"}},
             {"tolerance", "The largest distance of snapping (not included), in the units of the coordinates.", {"Float64"}}},
            {"The snapped geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A segment is snapped to a point",
              "SELECT asText(geometrySnap('LINESTRING(0 0,10 0)', 'POINT(5 0.4)', 1))",
              "LINESTRING(0 0,5 0.4,10 0)"},
             {"A vertex and a segment of a polygon are snapped to a line",
              "SELECT asText(geometrySnap('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'LINESTRING(10.3 10.2,5 -0.5)', 1))",
              "POLYGON((0 0,5 -0.5,10 0,10.3 10.2,0 10,0 0))"}}),
        withCollectionsOf(withCollections(withScaling(same_type, {2}), GeometryCollectionPolicy::Each), 1, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "geometrySnap", {"ST_Snap"});

    /// Without a seed every row gets its own points, so the function is not a constant even for constant arguments.
    GeometryFunctionOptions random_points;
    random_points.result_kind = GeometryKind::MultiPoint;
    random_points.is_deterministic = false;

    registerGeometryFunction<&generatePointsRandom, &Geo::generatePointsSeeded>(
        factory,
        "generatePoints",
        geometryFunctionDocumentation(
            R"(
Returns random points that are uniformly distributed inside a polygon or a multi-polygon, as `ST_GeneratePoints` of PostGIS does.

The result is a `MultiPoint` of exactly `point_count` points. Every point is inside the polygon or on its boundary. The points of a multi-polygon are distributed over its polygons in proportion to their areas.

Without `seed` the points are different in every call and in every row. With `seed`, which must be greater than zero, the points are determined by the polygon, the number of points and the seed, and they are the same on all platforms. They are not the points that PostGIS generates with the same seed, and they can change in a new version of ClickHouse.

The polygon is cut into triangles first, and then every point takes the same time, however thin the polygon is. The time of the first step grows faster than linearly with the number of vertices of one ring: it is about 0.03 seconds for a ring of 10 thousand vertices and from 1 to 5 seconds for a ring of 100 thousand vertices, depending on its shape.

The result is `NULL` if `point_count` is zero or negative and if the geometry is empty. If `polygon` is of a geometry data type, such as `Polygon`, and no argument is `Nullable`, the result is of the type `MultiPoint`, and it is an empty `MultiPoint` instead of `NULL`. Otherwise the result is of the type `Geometry`. An exception is thrown for a geometry that is not a `Polygon`, a `Ring` or a `MultiPolygon`, and for a polygon without area.

The polygons must be valid, and this is not checked. For a polygon that is not valid, either an exception is thrown (for example, for a ring that crosses itself like a bowtie), or points are returned, and the places that the polygon covers more than once, such as the common part of two polygons of a multi-polygon that overlap, get more points than the others. PostGIS can return another result for such a polygon.
)",
            "generatePoints(polygon, point_count[, seed])",
            {{"polygon", "A polygon or a multi-polygon.", {"Polygon", "Ring", "MultiPolygon", "Geometry", "String"}},
             {"point_count", "The number of points, at most 10,000,000.", {"Int64"}},
             {"seed", "Optional. The seed of the random number generator, greater than zero.", {"Int64"}}},
            {"The points, or `NULL` if there are none.", {"MultiPoint", "Geometry"}},
            {{"Three points in a square",
              "SELECT asText(generatePoints('POLYGON((0 0,10 0,10 10,0 10,0 0))', 3, 42), 3)",
              "MULTIPOINT((6.047 0.753),(4.307 8.5),(9.731 7.093))"}}),
        withScaling(random_points));
    registerPostGISAliases(factory, "generatePoints", {"ST_GeneratePoints"});
}

}
