#include <Functions/geometryFunctions.h>

#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Geometry/ConcaveHull.h>
#include <Common/Geometry/InscribedCircle.h>
#include <Common/Geometry/PolygonHull.h>
#include <Common/Geometry/PolygonTriangulation.h>
#include <Common/Geometry/SimplifyTopology.h>
#include <Common/Geometry/Triangulation.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeFactory.h>

namespace DB
{

namespace
{

using Geo::GeometryView;

/// The result of `maximumInscribedCircle` and `largestEmptyCircle`, with the names that PostGIS gives to its columns.
DataTypePtr circleType()
{
    return DataTypeFactory::instance().get("Tuple(center Point, nearest Point, radius Float64)");
}

void insertPoint(IColumn & column, const Geo::Point & point)
{
    auto & coordinates = assert_cast<ColumnTuple &>(column);
    assert_cast<ColumnFloat64 &>(coordinates.getColumn(0)).insertValue(point.x);
    assert_cast<ColumnFloat64 &>(coordinates.getColumn(1)).insertValue(point.y);
}

/// For a geometry without points the circle is two empty points and the radius 0, as in PostGIS: it is a value, not NULL.
void insertCircle(bool has_circle, Geo::Point center, Geo::Point nearest, Float64 radius, IColumn & result)
{
    if (!has_circle)
    {
        center = Geo::Point(std::numeric_limits<Float64>::quiet_NaN(), std::numeric_limits<Float64>::quiet_NaN());
        nearest = center;
        radius = 0;
    }

    auto & tuple = assert_cast<ColumnTuple &>(result);
    insertPoint(tuple.getColumn(0), center);
    insertPoint(tuple.getColumn(1), nearest);
    assert_cast<ColumnFloat64 &>(tuple.getColumn(2)).insertValue(radius);
}

/// The obstacles of the largest empty circle are a geometry, or the members of a collection: its points, its lines
/// and its polygons with their insides, together.
bool largestEmptyCircleOf(
    const Geo::CollectionView & geometry, Float64 tolerance, const GeometryView * boundary, Geo::Point & center, Geo::Point & nearest,
    Float64 & radius)
{
    if (!geometry.is_collection)
        return Geo::largestEmptyCircle(geometry.members[0], tolerance, boundary, center, nearest, radius);
    return Geo::largestEmptyCircleOfCollection(geometry.members, tolerance, boundary, center, nearest, radius);
}

/// PostGIS takes a collection as a geometry that is not a polygon, also a collection of polygons: the result
/// is the largest empty circle of its members.
void maximumInscribedCircleTuple(const Geo::CollectionView & geometry, IColumn & result)
{
    Geo::Point center;
    Geo::Point nearest;
    Float64 radius = 0;
    const bool has_circle = geometry.is_collection
        ? Geo::largestEmptyCircleOfCollection(geometry.members, 0, nullptr, center, nearest, radius)
        : Geo::maximumInscribedCircle(geometry.members[0], center, nearest, radius);
    insertCircle(has_circle, center, nearest, radius, result);
}

void largestEmptyCircleTuple(const Geo::CollectionView & geometry, IColumn & result)
{
    Geo::Point center;
    Geo::Point nearest;
    Float64 radius = 0;
    const bool has_circle = largestEmptyCircleOf(geometry, 0, nullptr, center, nearest, radius);
    insertCircle(has_circle, center, nearest, radius, result);
}

void largestEmptyCircleTupleWithTolerance(const Geo::CollectionView & geometry, Float64 tolerance, IColumn & result)
{
    Geo::Point center;
    Geo::Point nearest;
    Float64 radius = 0;
    const bool has_circle = largestEmptyCircleOf(geometry, tolerance, nullptr, center, nearest, radius);
    insertCircle(has_circle, center, nearest, radius, result);
}

void largestEmptyCircleTupleWithBoundary(
    const Geo::CollectionView & geometry, Float64 tolerance, const GeometryView & boundary, IColumn & result)
{
    Geo::Point center;
    Geo::Point nearest;
    Float64 radius = 0;
    const bool has_circle = largestEmptyCircleOf(geometry, tolerance, &boundary, center, nearest, radius);
    insertCircle(has_circle, center, nearest, radius, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsTriangulation)
{
    /// The triangulation and the diagram are of the points of the geometry, whatever it is, so the rings are taken as
    /// they are stored: a closing point changes nothing.
    GeometryFunctionOptions delaunay_options;
    delaunay_options.correction = RingCorrection::None;
    delaunay_options.result_kind_of_overloads = {GeometryKind::MultiPolygon, GeometryKind::MultiPolygon, std::nullopt};

    registerGeometryFunction<&Geo::delaunayTriangles, &Geo::delaunayTrianglesWithTolerance, &Geo::delaunayTrianglesWithFlags>(
        factory,
        "delaunayTriangles",
        geometryFunctionDocumentation(
            R"(
Returns the Delaunay triangulation of the points of a geometry, the same as `ST_DelaunayTriangles` of PostGIS. The coordinates are Cartesian (planar).

All the points of the geometry, whatever its type is, are the vertices of the triangulation, and equal points are one vertex. The triangles cover the convex hull of the points, and no point is inside the circle that goes through the three vertices of a triangle.

With `flags = 0`, which is the default, the result is a `MultiPolygon` of the triangles: every triangle is a polygon of four points that goes counterclockwise. PostGIS returns the same triangles as a collection of polygons. With `flags = 1` the result is a `MultiLineString` of the edges of the triangulation, every edge once. The value `flags = 2`, which is the TIN of PostGIS, is not supported: it is an exception, as any other value is.

If `tolerance` is greater than zero, a point that is closer than `tolerance` to a point that is already a vertex is left out.

If the geometry is empty, has fewer than three different points, or all its points are on one line, there are no triangles and the result is an empty `MultiPolygon`. With `flags = 1` the result for points on one line is the segments between the neighbouring points.

If four or more points are on one circle, they have several triangulations: one of them is returned, and it can be another one than in PostGIS.

If `geometry` is of a geometry data type, such as `MultiPoint`, no argument is `Nullable`, and `flags` is not given, the result is of the type `MultiPolygon`. Otherwise the result is of the type `Geometry`.
)",
            "delaunayTriangles(geometry[, tolerance[, flags]])",
            {{"geometry", "A geometry of any type: its points are triangulated.", {"Geometry", "String"}},
             {"tolerance",
              "Optional. The distance below which a point is merged with a vertex of the triangulation. The default is `0`: "
              "all the different points are vertices.",
              {"Float64"}},
             {"flags", "Optional. `0` for the triangles, which is the default, or `1` for the edges.", {"Int64"}}},
            {"The triangles as a `MultiPolygon`, or the edges as a `MultiLineString`.", {"MultiPolygon", "Geometry"}},
            {{"The triangles",
              "SELECT asText(delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))",
              "MULTIPOLYGON(((1 3,0 0,4 0,1 3)),((1 3,4 0,6 5,1 3)))"},
             {"The edges",
              "SELECT asText(delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 1))",
              "MULTILINESTRING((1 3,6 5),(0 0,1 3),(0 0,4 0),(4 0,6 5),(1 3,4 0))"}}),
        withCollections(delaunay_options, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "delaunayTriangles", {"ST_DelaunayTriangles"});

    GeometryFunctionOptions voronoi_polygons_options;
    voronoi_polygons_options.correction = RingCorrection::None;
    voronoi_polygons_options.result_kind = GeometryKind::MultiPolygon;

    registerGeometryFunction<&Geo::voronoiPolygons, &Geo::voronoiPolygonsWithTolerance, &Geo::voronoiPolygonsWithExtent>(
        factory,
        "voronoiPolygons",
        geometryFunctionDocumentation(
            R"(
Returns the Voronoi diagram of the points of a geometry as a `MultiPolygon` of its cells, the same as `ST_VoronoiPolygons` of PostGIS, which returns the cells as a collection of polygons. The coordinates are Cartesian (planar).

All the points of the geometry, whatever its type is, are the sites of the diagram, and equal points are one site. The cell of a site is the part of the plane that is closer to this site than to any other one. There is one cell for every site, and every cell is a polygon of one ring that goes clockwise. The cells are not in the order of the points of the geometry.

The diagram is cut by a rectangle: the bounding box of the sites, extended on every side by the larger one of its width and its height. If `extend_to` is given, the rectangle is extended further, so that it contains the bounding box of `extend_to`. An empty `extend_to` is an exception.

If `tolerance` is greater than zero, a point that is closer than `tolerance` to a point that is already a site is left out. A negative `tolerance` is an exception.

If the geometry is empty or all its points are equal, the result is an empty `MultiPolygon`.

The cells share their borders, so the result is not a valid multi-polygon in the sense of the `geometryIsValid` function: it is a list of polygons.

If the geometry arguments are of geometry data types, such as `MultiPoint`, and no argument is `Nullable`, the result is of the type `MultiPolygon`. Otherwise it is of the type `Geometry`.
)",
            "voronoiPolygons(geometry[, tolerance[, extend_to]])",
            {{"geometry", "A geometry of any type: its points are the sites of the diagram.", {"Geometry", "String"}},
             {"tolerance",
              "Optional. The distance below which a point is merged with a site. The default is `0`: all the different points are sites.",
              {"Float64"}},
             {"extend_to", "Optional. A geometry whose bounding box the diagram must cover.", {"Geometry", "String"}}},
            {"The cells of the diagram.", {"MultiPolygon", "Geometry"}},
            {{"Three points",
              "SELECT asText(voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))'))",
              "MULTIPOLYGON(((-4 3,-4 7,8 7,2 1,-4 3)),((2 -4,-4 -4,-4 3,2 1,2 -4)),((8 7,8 -4,2 -4,2 1,8 7)))"},
             {"A larger rectangle",
              "SELECT asText(voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'))",
              "MULTIPOLYGON(((2 -10,-10 -10,-10 5,2 1,2 -10)),((-10 5,-10 10,10 10,10 9,2 1,-10 5)),((10 9,10 -10,2 -10,2 1,10 9)))"}}),
        withCollections(voronoi_polygons_options, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "voronoiPolygons", {"ST_VoronoiPolygons"});

    GeometryFunctionOptions voronoi_lines_options;
    voronoi_lines_options.correction = RingCorrection::None;
    voronoi_lines_options.result_kind = GeometryKind::MultiLineString;

    registerGeometryFunction<&Geo::voronoiLines, &Geo::voronoiLinesWithTolerance, &Geo::voronoiLinesWithExtent>(
        factory,
        "voronoiLines",
        geometryFunctionDocumentation(
            R"(
Returns the borders between the cells of the Voronoi diagram of the points of a geometry as a `MultiLineString`, the same as `ST_VoronoiLines` of PostGIS. The coordinates are Cartesian (planar).

The diagram is the one of the `voronoiPolygons` function, with the same meaning of `tolerance` and `extend_to`. Every border between two cells is one line of two points, and the sides of the rectangle that cuts the diagram are not in the result. Two borders that meet on a side of the rectangle are one line of three points.

If the geometry is empty or all its points are equal, the result is an empty `MultiLineString`. A negative `tolerance` and an empty `extend_to` are exceptions.

If the geometry arguments are of geometry data types, such as `MultiPoint`, and no argument is `Nullable`, the result is of the type `MultiLineString`. Otherwise it is of the type `Geometry`.
)",
            "voronoiLines(geometry[, tolerance[, extend_to]])",
            {{"geometry", "A geometry of any type: its points are the sites of the diagram.", {"Geometry", "String"}},
             {"tolerance",
              "Optional. The distance below which a point is merged with a site. The default is `0`: all the different points are sites.",
              {"Float64"}},
             {"extend_to", "Optional. A geometry whose bounding box the diagram must cover.", {"Geometry", "String"}}},
            {"The borders between the cells of the diagram.", {"MultiLineString", "Geometry"}},
            {{"Three points",
              "SELECT asText(voronoiLines('MULTIPOINT((0 0),(4 0),(1 3))'))",
              "MULTILINESTRING((8 7,2 1),(2 1,-4 3),(2 1,2 -4))"},
             {"Two points", "SELECT asText(voronoiLines('MULTIPOINT((0 0),(2 0))'))", "MULTILINESTRING((1 2,1 -2))"}}),
        withCollections(voronoi_lines_options, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "voronoiLines", {"ST_VoronoiLines"});

    GeometryFunctionOptions triangles_options;
    triangles_options.result_kind = GeometryKind::MultiPolygon;

    registerGeometryFunction<static_cast<void (*)(const GeometryView &, Geo::Geometry &)>(&Geo::triangulatePolygon)>(
        factory,
        "triangulatePolygon",
        geometryFunctionDocumentation(
            R"(
Splits the polygons of a geometry into triangles and returns them as a `MultiPolygon`, the same as `ST_TriangulatePolygon` of PostGIS, which returns the triangles as a collection of polygons. The coordinates are Cartesian (planar).

The vertices of the triangles are the vertices of the polygon, the triangles cover the polygon without its holes, and they do not overlap. The triangulation is the constrained Delaunay triangulation of the polygon: of all the ways to split the polygon, the one whose triangles are as close to equilateral ones as possible. Every triangle is a polygon of four points that goes clockwise. The triangles of a `MultiPolygon` are in the order of its polygons.

A geometry that is not a polygon (points, lines) and an empty geometry give an empty `MultiPolygon`.

The polygons must be valid. For a polygon that is not valid, for example if its exterior ring crosses itself or a hole is outside of the exterior ring, the function throws an exception or returns triangles that do not make the polygon.

If four vertices of two neighbouring triangles are on one circle, the quadrilateral can be split by either of its diagonals, and the choice can be another one than in PostGIS.

If `geometry` is of a geometry data type, such as `Polygon`, the result is of the type `MultiPolygon`. Otherwise it is of the type `Geometry`.
)",
            "triangulatePolygon(geometry)",
            {{"geometry", "A polygon or a multi-polygon.", {"Geometry", "String"}}},
            {"The triangles.", {"MultiPolygon", "Geometry"}},
            {{"A quadrilateral",
              "SELECT asText(triangulatePolygon('POLYGON((0 0,0 3,4 3,5 0,0 0))'))",
              "MULTIPOLYGON(((0 0,0 3,4 3,0 0)),((4 3,5 0,0 0,4 3)))"},
             {"A polygon with a hole",
              "SELECT asText(triangulatePolygon('POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))'))",
              "MULTIPOLYGON(((0 0,0 10,2 2,0 0)),((3 6,2 2,0 10,3 6)),((5 2,10 10,11 0,5 2)),((5 2,0 0,2 2,5 2)),"
              "((10 10,3 6,0 10,10 10)),((0 0,5 2,11 0,0 0)),((10 10,5 2,3 6,10 10)))"}}),
        withCollections(triangles_options, GeometryCollectionPolicy::Highest));
    registerPostGISAliases(factory, "triangulatePolygon", {"ST_TriangulatePolygon"});

    registerGeometryFunction<
        static_cast<void (*)(const GeometryView &, Float64, Geo::Geometry &)>(&Geo::concaveHull),
        static_cast<void (*)(const GeometryView &, Float64, bool, Geo::Geometry &)>(&Geo::concaveHull)>(
        factory,
        "concaveHull",
        geometryFunctionDocumentation(
            R"(
Returns a concave hull of a geometry: a polygon that contains all its points and follows its shape closer than the convex hull does. It is the same as `ST_ConcaveHull` of PostGIS. The coordinates are Cartesian (planar).

`ratio` is a number from 0 to 1 that says how concave the hull is: with `1` the result is the convex hull, and with `0` it is the hull with the least area. Another value is an exception.

For points and lines the hull is made of the Delaunay triangulation of the points: the triangles of its border that have the longest outer edges are removed one by one, while the edge is not shorter than the target length and all the points stay in the hull. The target length is at the fraction `ratio` of the way from the shortest edge of the triangulation to the longest one. The vertices of the hull are points of the geometry. With `allow_holes` the triangles inside the hull are removed in the same way, so the polygon can have holes.

For polygons the hull is the polygons themselves and the space between them, which is filled as far as `ratio` lets it: with `0` the result is the polygons as they are, and with `1` it is close to their convex hull. The polygons are never cut. They must be valid and must not overlap.

The result is a `Polygon`; for polygons that the hull does not connect it is a `MultiPolygon`. If all the points are on one line, it is a `LineString` of two points, and if they all are equal, it is a `Point`. For an empty geometry it is an empty `Polygon`. So the result is always of the type `Geometry`.

Where several triangles have equal edges, as the points of a regular grid do, the triangles can be removed in another order than in PostGIS, and the hull can differ. The ring of a hull of polygons can start from another vertex than in PostGIS.
)",
            "concaveHull(geometry, ratio[, allow_holes])",
            {{"geometry", "A geometry of any type.", {"Geometry", "String"}},
             {"ratio", "The concaveness of the hull, from `0` (the most concave) to `1` (the convex hull).", {"Float64"}},
             {"allow_holes", "Optional. If `true`, the hull can have holes. The default is `false`.", {"Bool"}}},
            {"The hull.", {"Geometry"}},
            {{"Points",
              "SELECT asText(concaveHull('MULTIPOINT((0 0),(8 1),(9 7),(1 8),(4 3))', 0)) AS concave, "
              "asText(concaveHull('MULTIPOINT((0 0),(8 1),(9 7),(1 8),(4 3))', 1)) AS convex",
              "POLYGON((0 0,1 8,4 3,9 7,8 1,0 0))\tPOLYGON((0 0,1 8,9 7,8 1,0 0))"},
             {"Polygons",
              "SELECT asText(concaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)))', 0.5))",
              "POLYGON((5 0,2 0,0 0,0 2,2 2,5 2,7 2,7 0,5 0))"}}),
        withCollections(withScaling({}), GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "concaveHull", {"ST_ConcaveHull"});

    GeometryFunctionOptions circle_options;
    circle_options.custom_result_type = &circleType;

    registerGeometryFunction<&maximumInscribedCircleTuple>(
        factory,
        "maximumInscribedCircle",
        geometryFunctionDocumentation(
            R"(
Returns the largest circle that is inside a polygon or a multi-polygon, the same as `ST_MaximumInscribedCircle` of PostGIS. The coordinates are Cartesian (planar).

The result is a tuple of three named elements: `center`, the centre of the circle, which is the point of the polygon that is the farthest from its boundary; `nearest`, a point of the boundary that is the nearest to the centre; and `radius`, the distance between them.

The circle of a triangle and of a convex quadrilateral is found exactly. For other polygons the centre is searched for with the tolerance of a thousandth of the larger side of the bounding box of the geometry: the radius is less than the largest possible one by not more than the tolerance.

For a geometry that is not a polygon (points, lines) the result is the one of the `largestEmptyCircle` function: the largest circle with the centre inside the convex hull of the geometry that has no point of the geometry inside. It is so for a collection of geometries as well, also for a collection of polygons, as in PostGIS: the points, the lines and the polygons of the collection are the obstacles.

For an empty geometry the centre and the nearest point are empty points and the radius is 0. For a polygon without area they are its first point and 0.

If `geometry` is of a geometry data type, such as `Polygon`, the result is of the type `Tuple(center Point, nearest Point, radius Float64)`. Otherwise it is `Nullable`, and it is `NULL` for `NULL`.
)",
            "maximumInscribedCircle(geometry)",
            {{"geometry", "A polygon or a multi-polygon.", {"Geometry", "String"}}},
            {"The centre of the circle, the nearest point of the boundary, and the radius.",
             {"Tuple(center Point, nearest Point, radius Float64)"}},
            {{"A triangle", "SELECT maximumInscribedCircle('POLYGON((0 0,0 3,4 0,0 0))')", "((1,1),(0,1),1)"},
             {"The elements of the result",
              "SELECT asText(circle.center) AS center, asText(circle.nearest) AS nearest, circle.radius AS radius "
              "FROM (SELECT maximumInscribedCircle(readWKTMultiPolygon("
              "'MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))')) AS circle)",
              "POINT(14 4)\tPOINT(10 4)\t4"}}),
        withScaling(circle_options));
    registerPostGISAliases(factory, "maximumInscribedCircle", {"ST_MaximumInscribedCircle"});

    registerGeometryFunction<&largestEmptyCircleTuple, &largestEmptyCircleTupleWithTolerance, &largestEmptyCircleTupleWithBoundary>(
        factory,
        "largestEmptyCircle",
        geometryFunctionDocumentation(
            R"(
Returns the largest circle that has no part of a geometry inside it and whose centre is within a boundary, the same as `ST_LargestEmptyCircle` of PostGIS. The coordinates are Cartesian (planar).

The geometry is a set of obstacles: points, lines, or polygons with their insides. The centre of the circle is searched for inside `boundary`, which is a polygon or a multi-polygon; if it is not given or is empty, it is the convex hull of the geometry. A `boundary` that is not empty and has no area, such as a point or a line, is an exception.

The members of a collection of geometries are obstacles together: its points, its lines, and its polygons with their insides. A collection as the `boundary` must have only polygons, which are united.

The result is a tuple of three named elements: `center`, the centre of the circle; `nearest`, a point of the geometry that is the nearest to the centre; and `radius`, the distance between them.

The centre is searched for with the precision `tolerance`: the radius is less than the largest possible one by not more than the tolerance. If `tolerance` is not given or is not positive, it is a thousandth of the larger side of the bounding box of the geometry.

For an empty geometry the centre and the nearest point are empty points and the radius is 0. If the boundary is not given and the geometry is one point, or all its points are on one line, the centre and the nearest point are its first point and the radius is 0.

If the geometry arguments are of geometry data types, such as `MultiPoint`, and no argument is `Nullable`, the result is of the type `Tuple(center Point, nearest Point, radius Float64)`. Otherwise it is `Nullable`, and it is `NULL` if an argument is `NULL`.
)",
            "largestEmptyCircle(geometry[, tolerance[, boundary]])",
            {{"geometry", "A geometry of any type: the obstacles.", {"Geometry", "String"}},
             {"tolerance",
              "Optional. The precision of the search, in the units of the coordinates. The default is `0`: "
              "a thousandth of the larger side of the bounding box of the geometry.",
              {"Float64"}},
             {"boundary",
              "Optional. A polygon or a multi-polygon that the centre must be in. The default is the convex hull of the geometry.",
              {"Geometry", "String"}}},
            {"The centre of the circle, the nearest point of the geometry, and the radius.",
             {"Tuple(center Point, nearest Point, radius Float64)"}},
            {{"Four points", "SELECT largestEmptyCircle('MULTIPOINT((0 0),(6 0),(6 8),(0 8))')", "((3,4),(0,0),5)"},
             {"A boundary that is larger than the convex hull, and a tolerance of 1 (the largest radius is 24.33)",
              "SELECT asText(circle.center) AS center, asText(circle.nearest) AS nearest, circle.radius AS radius "
              "FROM (SELECT largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, "
              "readWKTPolygon('POLYGON((0 0,30 0,30 8,0 8,0 0))')) AS circle)",
              "POINT(29.53125 4.46875)\tPOINT(6 8)\t23.794735828014566"}}),
        withCollections(withScaling(circle_options, {1}), GeometryCollectionPolicy::Merged));
    registerPostGISAliases(factory, "largestEmptyCircle", {"ST_LargestEmptyCircle"});

    /// The result has the type of the argument, or it is empty: a `Ring` gives a `Ring`, a `MultiPolygon` stays one,
    /// and the simplification that keeps the topology can return the only element of a multi-geometry.
    GeometryFunctionOptions same_type;
    same_type.result_kind_of_argument = 0;

    registerGeometryFunction<
        static_cast<void (*)(const GeometryView &, Float64, Geo::Geometry &)>(&Geo::simplifyPolygonHull),
        static_cast<void (*)(const GeometryView &, Float64, bool, Geo::Geometry &)>(&Geo::simplifyPolygonHull)>(
        factory,
        "simplifyPolygonHull",
        geometryFunctionDocumentation(
            R"(
Returns a simpler polygon that contains a polygon (an outer hull) or is contained in it (an inner hull), the same as `ST_SimplifyPolygonHull` of PostGIS. The coordinates are Cartesian (planar).

The vertices of the result are vertices of the polygon. The outer hull removes the concave corners of the exterior rings, the ones that add the least area first, so the result is between the polygon and its convex hull; the holes become smaller in the same way. The inner hull, with `is_outer = false`, does the opposite: it removes the convex corners of the exterior rings, and the holes become larger. The polygons of the result do not overlap if the polygons of the geometry do not.

`vertex_fraction` is the part of the vertices of every ring that is kept: with `1` the geometry is returned as it is, and with `0` the result is the simplest one, but a ring keeps at least three vertices. The sign of the number is ignored, and a number greater than 1 is taken as 1.

The exterior rings of an outer hull go clockwise and its holes go counterclockwise; for an inner hull it is the opposite.

The geometry must be a polygon or a multi-polygon: another geometry (points, lines) is an exception. An empty polygon is returned as it is.

If `geometry` is of a geometry data type, such as `Polygon`, and no argument is `Nullable`, the result is of the same data type. Otherwise it is of the type `Geometry`.
)",
            "simplifyPolygonHull(geometry, vertex_fraction[, is_outer])",
            {{"geometry", "A polygon or a multi-polygon.", {"Geometry", "String", "Ring", "Polygon", "MultiPolygon"}},
             {"vertex_fraction", "The part of the vertices to keep, from `0` to `1`.", {"Float64"}},
             {"is_outer", "Optional. `true` for the outer hull, which is the default, or `false` for the inner hull.", {"Bool"}}},
            {"The hull.", {"Geometry", "Ring", "Polygon", "MultiPolygon"}},
            {{"The outer hull and the inner hull",
              "SELECT asText(simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5)) AS outer_hull, "
              "asText(simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5, false)) AS inner_hull",
              "POLYGON((0 0,0 10,10 10,10 0,0 0))\tPOLYGON((10 0,10 10,5 7,10 0))"}}),
        withScaling(same_type));
    registerPostGISAliases(factory, "simplifyPolygonHull", {"ST_SimplifyPolygonHull"});

    registerGeometryFunction<&Geo::simplifyPreserveTopologyOfCollection>(
        factory,
        "simplifyPreserveTopology",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with fewer points: its lines and rings are simplified with the Douglas-Peucker algorithm so that the topology stays the same, the same as `ST_SimplifyPreserveTopology` of PostGIS. The coordinates are Cartesian (planar).

A point is kept if it is farther than `tolerance` from the segment between the kept points around it, as in the `simplify` function. But a part of a line is replaced by a segment only if the segment does not cross the other lines and rings of the geometry, and no line or ring gets to the other side of it. So a valid geometry stays valid: the rings of a polygon do not cross, and a hole stays inside its polygon.

A line keeps its end points, and a ring keeps at least four points, so no line and no polygon collapses, whatever the tolerance is. The first point of a ring of a polygon can be removed: the ring then starts from another point.

Points and multi-points are returned as they are, and an empty geometry is returned as it is. The empty elements of a multi-geometry are removed. A negative `tolerance` is an exception.

The lines and the rings of all the members of a collection of geometries are simplified together, so a line of one member does not cross a line or a ring of another member after it, as in PostGIS. The result is the collection of the simplified members, without the empty ones.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise it is of the type `Geometry`, and a multi-geometry of one element is returned as the element, as in PostGIS.
)",
            "simplifyPreserveTopology(geometry, tolerance)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"tolerance", "The distance tolerance, in the units of the coordinates.", {"Float64"}}},
            {"The simplified geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line",
              "SELECT asText(simplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 1))",
              "LINESTRING(0 0,2 0,3 4,4 0)"},
             {"A polygon does not collapse",
              "SELECT asText(simplifyPreserveTopology('POLYGON((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0))', 100)) AS preserved, "
              "asText(simplify('POLYGON((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0))', 100)) AS simplified",
              "POLYGON((10 0,0 10,10 10,10 0))\t\\N"}}),
        withCollectionOnlyForCollections(withScalingOfLinesAndAreas(same_type, {1})));
    registerPostGISAliases(factory, "simplifyPreserveTopology", {"ST_SimplifyPreserveTopology"});
}

}
