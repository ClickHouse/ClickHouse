#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Collections.h>
#include <Common/Geometry/Constructors.h>

/// The functions that make a geometry of other geometries or of numbers, with the names and the behaviour of PostGIS:
/// `ST_MakePoint`, `ST_MakeLine`, `ST_MakePolygon`, `ST_MakeEnvelope`, `ST_Collect`, `ST_TileEnvelope`, `ST_HexagonGrid`
/// and so on.

namespace DB
{

namespace
{

void makePoint(Float64 x, Float64 y, Geo::Point & result)
{
    result = Geo::Point(x, y);
}

/// Geometries do not keep a spatial reference identifier, so the one that is given is not used.
void makeEnvelopeWithSRID(Float64 xmin, Float64 ymin, Float64 xmax, Float64 ymax, Int64 /*srid*/, Geo::Geometry & result)
{
    Geo::makeEnvelope(xmin, ymin, xmax, ymax, result);
}

/// The cells of a grid are returned as one array, so their number has a limit.
constexpr UInt64 max_grid_cells = 10'000'000;

void hexagonGrid(Float64 size, const Geo::GeometryView & bounds, Geo::Vector<Geo::Geometry> & result)
{
    Geo::hexagonGridPolygons(size, bounds, max_grid_cells, result);
}

void squareGrid(Float64 size, const Geo::GeometryView & bounds, Geo::Vector<Geo::Geometry> & result)
{
    Geo::squareGridPolygons(size, bounds, max_grid_cells, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsConstructors)
{
    /// The functions that only copy the points of their arguments take them as they are stored.
    GeometryFunctionOptions copies;
    copies.correction = RingCorrection::None;
    copies.check_finite = false;

    /// The functions that compare or calculate with the coordinates, but for which it does not matter
    /// if a ring is closed.
    GeometryFunctionOptions values;
    values.correction = RingCorrection::None;

    registerGeometryFunction<&makePoint>(
        factory,
        "makePoint",
        geometryFunctionDocumentation(
            R"(
Returns the point with the given coordinates, the same as `ST_Point` and `ST_MakePoint` of PostGIS with two arguments.

A point with a coordinate that is `NaN` is an empty point.
)",
            "makePoint(x, y)",
            {{"x", "The X coordinate (the longitude).", {"Float64"}}, {"y", "The Y coordinate (the latitude).", {"Float64"}}},
            {"The point.", {"Point"}},
            {{"A point", "SELECT makePoint(1, 2)", "(1,2)"},
             {"As text", "SELECT asText(makePoint(-71.1, 42.3))", "POINT(-71.1 42.3)"}}));
    registerPostGISAliases(factory, "makePoint", {"ST_Point", "ST_MakePoint"});

    GeometryFunctionOptions make_line = values;
    make_line.result_kind = GeometryKind::LineString;
    registerGeometryFunction<&Geo::makeLine, &Geo::makeLineOfList>(
        factory,
        "makeLine",
        geometryFunctionDocumentation(
            R"(
Returns the line that goes through the points of the given geometries in their order, the same as `ST_MakeLine` of PostGIS.

With two arguments, each of them is a `Point` or a `LineString`; any other type is an error. With an array, its elements are `Point`, `MultiPoint`, `LineString` or `MultiLineString`: the points of a `MultiPoint` are added one by one and the lines of a `MultiLineString` one after another; polygons are skipped, and so are the `NULL` elements.

A `Point` is always added. The first point of a line is skipped if it is equal to the last point that the result already has, so that the lines that continue each other are joined without a repeated point. An empty geometry adds nothing.

The result can have one point (the line of a point and an empty point) or none. For an array without points and lines, such as an empty array, the result is an empty line (PostGIS returns `NULL`).
)",
            "makeLine(geometry1, geometry2)\nmakeLine(geometries)",
            {{"geometry1", "A point or a line.", {"Point", "LineString", "Geometry", "String"}},
             {"geometry2", "A point or a line.", {"Point", "LineString", "Geometry", "String"}},
             {"geometries", "An array of points and lines.", {"Array(Geometry)", "Array(String)", "Array(Point)", "Array(LineString)"}}},
            {"The line.", {"LineString", "Geometry"}},
            {{"Two points", "SELECT asText(makeLine('POINT(1 2)', 'POINT(3 4)'))", "LINESTRING(1 2,3 4)"},
             {"Two lines that continue each other", "SELECT asText(makeLine('LINESTRING(0 0,1 1)', 'LINESTRING(1 1,2 0)'))", "LINESTRING(0 0,1 1,2 0)"},
             {"An array", "SELECT asText(makeLine(['POINT(1 2)', 'MULTIPOINT(3 4,5 6)', 'LINESTRING(5 6,7 8)']))", "LINESTRING(1 2,3 4,5 6,7 8)"}}),
        make_line);
    registerPostGISAliases(factory, "makeLine", {"ST_MakeLine"});

    GeometryFunctionOptions line_from_multi_point = copies;
    line_from_multi_point.result_kind = GeometryKind::LineString;
    registerGeometryFunction<&Geo::lineFromMultiPoint>(
        factory,
        "lineFromMultiPoint",
        geometryFunctionDocumentation(
            R"(
Returns the line that goes through the points of a `MultiPoint` in their order, the same as `ST_LineFromMultiPoint` of PostGIS.

A geometry of another type is an error. The line of an empty `MultiPoint` is empty.
)",
            "lineFromMultiPoint(multipoint)",
            {{"multipoint", "The points.", {"MultiPoint", "Geometry", "String"}}},
            {"The line.", {"LineString", "Geometry"}},
            {{"Three points", "SELECT asText(lineFromMultiPoint('MULTIPOINT(1 2,3 4,5 6)'))", "LINESTRING(1 2,3 4,5 6)"}}),
        line_from_multi_point);
    registerPostGISAliases(factory, "lineFromMultiPoint", {"ST_LineFromMultiPoint"});

    GeometryFunctionOptions make_polygon = values;
    make_polygon.result_kind = GeometryKind::Polygon;
    registerGeometryFunction<&Geo::makePolygon, &Geo::makePolygonWithHoles, &Geo::polygonFromLine>(
        factory,
        "makePolygon",
        geometryFunctionDocumentation(
            R"(
Returns the polygon whose exterior ring is the given closed line, the same as `ST_MakePolygon` and `ST_Polygon` of PostGIS.

The shell must be a `LineString` of at least four points whose first point is equal to the last one; otherwise it is an error. The same holds for every hole. The `NULL` elements of the array of holes are skipped.

The rings are taken as they are: their orientation is not changed, and it is not checked that the holes are inside the shell.

The form with a spatial reference identifier is `ST_Polygon` of PostGIS. Geometries do not keep a spatial reference identifier, so it is not used.
)",
            "makePolygon(shell)\nmakePolygon(shell, holes)\nmakePolygon(shell, srid)",
            {{"shell", "The exterior ring: a closed line.", {"LineString", "Geometry", "String"}},
             {"holes", "The interior rings: closed lines.", {"Array(LineString)", "Array(Geometry)", "Array(String)"}},
             {"srid", "A spatial reference identifier, which is not used.", {"(U)Int*"}}},
            {"The polygon.", {"Polygon", "Geometry"}},
            {{"A polygon", "SELECT asText(makePolygon('LINESTRING(0 0,10 0,10 10,0 10,0 0)'))", "POLYGON((0 0,10 0,10 10,0 10,0 0))"},
             {"A polygon with a hole",
              "SELECT asText(makePolygon('LINESTRING(0 0,10 0,10 10,0 10,0 0)', ['LINESTRING(1 1,2 1,2 2,1 1)']))",
              "POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1))"},
             {"With a spatial reference identifier", "SELECT asText(makePolygon('LINESTRING(0 0,10 0,10 10,0 0)', 4326))", "POLYGON((0 0,10 0,10 10,0 0))"}}),
        make_polygon);
    registerPostGISAliases(factory, "makePolygon", {"ST_MakePolygon", "ST_Polygon"});

    GeometryFunctionOptions polygon_result;
    polygon_result.result_kind = GeometryKind::Polygon;
    registerGeometryFunction<&Geo::makeEnvelope, &makeEnvelopeWithSRID>(
        factory,
        "makeEnvelope",
        geometryFunctionDocumentation(
            R"(
Returns the rectangle with the given minimum and maximum coordinates as a polygon, the same as `ST_MakeEnvelope` of PostGIS.

The polygon is `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`: it goes clockwise. The arguments are used as they are: they are not put in order, and the polygon is made even if it has no width or no height.

Geometries do not keep a spatial reference identifier, so the one that is given is not used.
)",
            "makeEnvelope(xmin, ymin, xmax, ymax[, srid])",
            {{"xmin", "The minimum X coordinate.", {"Float64"}},
             {"ymin", "The minimum Y coordinate.", {"Float64"}},
             {"xmax", "The maximum X coordinate.", {"Float64"}},
             {"ymax", "The maximum Y coordinate.", {"Float64"}},
             {"srid", "Optional. A spatial reference identifier, which is not used.", {"(U)Int*"}}},
            {"The rectangle.", {"Polygon"}},
            {{"A rectangle", "SELECT asText(makeEnvelope(1, 2, 3, 4))", "POLYGON((1 2,1 4,3 4,3 2,1 2))"},
             {"With a spatial reference identifier", "SELECT asText(makeEnvelope(1, 2, 3, 4, 4326))", "POLYGON((1 2,1 4,3 4,3 2,1 2))"}}),
        polygon_result);
    registerPostGISAliases(factory, "makeEnvelope", {"ST_MakeEnvelope"});

    registerGeometryFunction<&Geo::makeBox2D>(
        factory,
        "makeBox2D",
        geometryFunctionDocumentation(
            R"(
Returns the bounding box of two points as a geometry. `ST_MakeBox2D` of PostGIS returns a value of the type `box2d`; there is no such type here, so the result is the geometry that PostGIS makes of the box when it is used as a geometry.

It is the polygon `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`, which goes clockwise. If the box has no width or no height, it is a `LineString` of two points, and if the two points are equal, it is a `Point`. The points can be given in any order.

It is an error if an argument is not a `Point` or is an empty point.
)",
            "makeBox2D(point1, point2)",
            {{"point1", "A corner of the box.", {"Point", "Geometry", "String"}},
             {"point2", "The opposite corner of the box.", {"Point", "Geometry", "String"}}},
            {"The box as a geometry: a `Polygon`, a `LineString` or a `Point`.", {"Geometry"}},
            {{"A box", "SELECT asText(makeBox2D('POINT(3 4)', 'POINT(1 2)'))", "POLYGON((1 2,1 4,3 4,3 2,1 2))"},
             {"A box without a height", "SELECT asText(makeBox2D('POINT(1 2)', 'POINT(3 2)'))", "LINESTRING(1 2,3 2)"}}),
        values);
    registerPostGISAliases(factory, "makeBox2D", {"ST_MakeBox2D"});

    registerGeometryFunction<&Geo::collectOfCollections, &Geo::collectListOfCollections>(
        factory,
        "geometryCollect",
        geometryFunctionDocumentation(
            R"(
Returns the multi-geometry of the given geometries: a `MultiPoint` of points, a `MultiLineString` of lines, a `MultiPolygon` of polygons, or a collection of geometries of different types, the same as `ST_Collect` of PostGIS. The geometries are put together as they are: nothing is merged or dissolved.

Points, lines or polygons (a `Ring` is a polygon), all of one kind, give the multi-geometry of them. Geometries of different types, a multi-geometry or a collection among them give a collection of the geometries, as in PostGIS; the members of a collection take its place there, while PostGIS puts the collection itself into the result.

An empty line or polygon becomes an empty element of the result, for example `MULTILINESTRING(EMPTY,(2 2,3 3))`. Empty points are not kept in a `MultiPoint`: an empty point and the point `(1 1)` give `MULTIPOINT((1 1))`; PostGIS keeps them as `EMPTY` elements. If every given geometry is empty, the result is the empty multi-geometry, such as `MULTIPOLYGON EMPTY`, and its empty elements are not kept; PostGIS returns `MULTIPOLYGON(EMPTY,EMPTY)` then.

The `NULL` elements of an array are skipped. The result for an empty array is `NULL`. The result is also `NULL` if one of the two arguments is `NULL`; PostGIS returns the other argument then.
)",
            "geometryCollect(geometry1, geometry2)\ngeometryCollect(geometries)",
            {{"geometry1", "A geometry.", {"Geometry", "String"}},
             {"geometry2", "A geometry.", {"Geometry", "String"}},
             {"geometries", "An array of geometries.", {"Array(Geometry)", "Array(String)"}}},
            {"The multi-geometry or the collection.", {"Geometry"}},
            {{"Two points", "SELECT asText(geometryCollect('POINT(1 2)', 'POINT(3 4)'))", "MULTIPOINT((1 2),(3 4))"},
             {"An array of lines",
              "SELECT asText(geometryCollect(['LINESTRING(0 0,1 1)', 'LINESTRING(2 2,3 3)']))",
              "MULTILINESTRING((0 0,1 1),(2 2,3 3))"},
             {"A point and a line: a collection",
              "SELECT asText(geometryCollect('POINT(1 2)', 'LINESTRING(0 0,3 4)'))",
              "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,3 4))"}}),
        withCollectionsInArraysAsMembers(copies));
    registerPostGISAliases(factory, "geometryCollect", {"ST_Collect"});

    GeometryFunctionOptions tile = values;
    tile.result_kind = GeometryKind::Polygon;
    registerGeometryFunction<
        &Geo::tileEnvelope, &Geo::tileEnvelopeInBounds, &Geo::tileEnvelopeWithMargin, &Geo::tileEnvelopeInBoundsWithMargin>(
        factory,
        "tileEnvelope",
        geometryFunctionDocumentation(
            R"(
Returns the rectangle of a tile of the XYZ tile scheme as a polygon, the same as `ST_TileEnvelope` of PostGIS.

Without `bounds` the tiles divide the square of the Web Mercator projection (EPSG:3857), from -20037508.342789244 to 20037508.342789244 in both coordinates: the zoom level `zoom` has `2^zoom` by `2^zoom` tiles, `x` is counted from the left and `y` from the top. With `bounds` the bounding box of that geometry is divided instead.

With `margin` the tile is enlarged by this fraction of its size on every side, and then cut by the bounds; for example, `0.125` adds 12.5% of the width to the left and to the right. A negative margin makes the tile smaller; it must not be less than -0.5.

The polygon is `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`.

It is an error if `zoom` is not from 0 to 31, if `x` or `y` is not from 0 to `2^zoom - 1`, or if the bounds are empty or their bounding box has no width or no height. The form `tileEnvelope(zoom, x, y, margin)` stands for `ST_TileEnvelope(zoom, x, y, margin => margin)` of PostGIS. Geometries do not keep a spatial reference identifier, so the one of the bounds is not used.
)",
            "tileEnvelope(zoom, x, y[, bounds[, margin]])\ntileEnvelope(zoom, x, y, margin)",
            {{"zoom", "The zoom level, from 0 to 31.", {"(U)Int*"}},
             {"x", "The number of the column of the tile, from 0.", {"(U)Int*"}},
             {"y", "The number of the row of the tile, from 0 at the top.", {"(U)Int*"}},
             {"bounds", "Optional. The geometry whose bounding box is divided into tiles.", {"Geometry", "String"}},
             {"margin", "Optional. The fraction of the size of the tile that is added on every side.", {"Float64"}}},
            {"The rectangle of the tile.", {"Polygon", "Geometry"}},
            {{"A tile of Web Mercator",
              "SELECT asText(tileEnvelope(2, 1, 1), 3)",
              "POLYGON((-10018754.171 0,-10018754.171 10018754.171,0 10018754.171,0 0,-10018754.171 0))"},
             {"A tile of other bounds",
              "SELECT asText(tileEnvelope(1, 0, 0, 'POLYGON((0 0,8 0,8 8,0 8,0 0))'))",
              "POLYGON((0 4,0 8,4 8,4 4,0 4))"},
             {"With a margin",
              "SELECT asText(tileEnvelope(1, 0, 0, 'POLYGON((0 0,8 0,8 8,0 8,0 0))', 0.25))",
              "POLYGON((0 3,0 8,5 8,5 3,0 3))"}}),
        withCollections(tile, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "tileEnvelope", {"ST_TileEnvelope"});

    registerGeometryFunction<&Geo::hexagon, &Geo::hexagonWithOrigin>(
        factory,
        "hexagonGridCell",
        geometryFunctionDocumentation(
            R"(
Returns a cell of the hexagonal grid as a polygon, the same as `ST_Hexagon` of PostGIS.

The hexagons of the grid have the edge `size`, and two of their edges are horizontal. The centre of the cell `(cell_i, cell_j)` is at `x = 1.5 * size * cell_i` and `y = sqrt(3) * size * (cell_j + (cell_i mod 2) / 2)`, relative to the origin of the grid: the cells of a column are one above another, and every odd column is shifted up by half a cell. The polygon has seven points; it starts from the leftmost vertex and goes counterclockwise.

The origin of the grid is the point `(0, 0)` unless `origin` is given. It is an error if `origin` is not a `Point` or is an empty point.
)",
            "hexagonGridCell(size, cell_i, cell_j[, origin])",
            {{"size", "The length of the edge of a hexagon.", {"Float64"}},
             {"cell_i", "The number of the column of the cell.", {"(U)Int*"}},
             {"cell_j", "The number of the cell in the column.", {"(U)Int*"}},
             {"origin", "Optional. The origin of the grid.", {"Point", "Geometry", "String"}}},
            {"The hexagon.", {"Polygon", "Geometry"}},
            {{"The cell at the origin",
              "SELECT asText(hexagonGridCell(1, 0, 0), 3)",
              "POLYGON((-1 0,-0.5 -0.866,0.5 -0.866,1 0,0.5 0.866,-0.5 0.866,-1 0))"},
             {"A grid with another origin",
              "SELECT asText(hexagonGridCell(1, 0, 0, 'POINT(10 20)'), 3)",
              "POLYGON((9 20,9.5 19.134,10.5 19.134,11 20,10.5 20.866,9.5 20.866,9 20))"}}),
        tile);
    registerPostGISAliases(factory, "hexagonGridCell", {"ST_Hexagon"});

    registerGeometryFunction<&Geo::square, &Geo::squareWithOrigin>(
        factory,
        "squareGridCell",
        geometryFunctionDocumentation(
            R"(
Returns a cell of the square grid as a polygon, the same as `ST_Square` of PostGIS.

The cell `(cell_i, cell_j)` of the grid with the side `size` takes `x` from `size * cell_i` to `size * (cell_i + 1)` and `y` from `size * cell_j` to `size * (cell_j + 1)`, relative to the origin of the grid. The polygon is `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`.

The origin of the grid is the point `(0, 0)` unless `origin` is given. It is an error if `origin` is not a `Point` or is an empty point.
)",
            "squareGridCell(size, cell_i, cell_j[, origin])",
            {{"size", "The length of the side of a square.", {"Float64"}},
             {"cell_i", "The number of the column of the cell.", {"(U)Int*"}},
             {"cell_j", "The number of the row of the cell.", {"(U)Int*"}},
             {"origin", "Optional. The origin of the grid.", {"Point", "Geometry", "String"}}},
            {"The square.", {"Polygon", "Geometry"}},
            {{"A cell", "SELECT asText(squareGridCell(1, 2, 3))", "POLYGON((2 3,2 4,3 4,3 3,2 3))"},
             {"A grid with another origin",
              "SELECT asText(squareGridCell(0.5, -1, 0, 'POINT(10 20)'))",
              "POLYGON((9.5 20,9.5 20.5,10 20.5,10 20,9.5 20))"}}),
        tile);
    registerPostGISAliases(factory, "squareGridCell", {"ST_Square"});

    registerGeometryFunction<&hexagonGrid>(
        factory,
        "hexagonGrid",
        geometryFunctionDocumentation(
            R"(
Returns the cells of the hexagonal grid that cover the bounding box of a geometry, as an array of polygons. It is `ST_HexagonGrid` of PostGIS, which returns a set of rows with the polygon and the numbers `i` and `j` of the cell; here the polygons are returned as one array, without the numbers of the cells.

The grid is the one of `hexagonGridCell` with the origin `(0, 0)`: the hexagons have the edge `size`, and the grids of different bounds fit together. The cells that have a common point with the bounding box are returned, ordered by the column and then by the place in the column. The bounding box is rounded outwards to single precision first, as in PostGIS, so if a side of the box lies on the border of a cell, the cell on the other side of the border can be returned too.

The array is empty if the bounds are empty or `size` is not positive. It is an error if the grid has more than 10 million cells in the bounds, or if the size or the bounds are not finite.
)",
            "hexagonGrid(size, bounds)",
            {{"size", "The length of the edge of a hexagon.", {"Float64"}},
             {"bounds", "The geometry whose bounding box is covered.", {"Geometry", "String"}}},
            {"The hexagons.", {"Array(Polygon)"}},
            {{"The number of cells", "SELECT length(hexagonGrid(1, 'POLYGON((0 0,3 0,3 3,0 3,0 0))'))", "8"},
             {"The cell of a point",
              "SELECT arrayMap(cell -> asText(cell, 3), hexagonGrid(1, 'POINT(0 0)'))",
              "['POLYGON((-1 0,-0.5 -0.866,0.5 -0.866,1 0,0.5 0.866,-0.5 0.866,-1 0))']"}}),
        withCollections(tile, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "hexagonGrid", {"ST_HexagonGrid"});

    registerGeometryFunction<&squareGrid>(
        factory,
        "squareGrid",
        geometryFunctionDocumentation(
            R"(
Returns the cells of the square grid that cover the bounding box of a geometry, as an array of polygons. It is `ST_SquareGrid` of PostGIS, which returns a set of rows with the polygon and the numbers `i` and `j` of the cell; here the polygons are returned as one array, without the numbers of the cells.

The grid is the one of `squareGridCell` with the origin `(0, 0)`: the squares have the side `size`, and the grids of different bounds fit together. The cells that have a common point with the bounding box are returned, ordered by the column and then by the row. The bounding box is rounded outwards to single precision first, as in PostGIS, so if a side of the box lies on the border of a cell, the cell on the other side of the border can be returned too.

The array is empty if the bounds are empty or `size` is not positive. It is an error if the grid has more than 10 million cells in the bounds, or if the size or the bounds are not finite.
)",
            "squareGrid(size, bounds)",
            {{"size", "The length of the side of a square.", {"Float64"}},
             {"bounds", "The geometry whose bounding box is covered.", {"Geometry", "String"}}},
            {"The squares.", {"Array(Polygon)"}},
            {{"The cells along a line",
              "SELECT arrayMap(cell -> asText(cell), squareGrid(1, 'LINESTRING(0.5 0.5,1.5 0.5)'))",
              "['POLYGON((0 0,0 1,1 1,1 0,0 0))','POLYGON((1 0,1 1,2 1,2 0,1 0))']"}}),
        withCollections(tile, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "squareGrid", {"ST_SquareGrid"});
}

}
