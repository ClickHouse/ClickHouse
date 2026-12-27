#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Accessors.h>
#include <Common/Geometry/Collections.h>

/// The functions that read the structure and the coordinates of a geometry, with the names and the behaviour
/// of PostGIS: `ST_GeometryType`, `ST_NPoints`, `ST_GeometryN`, `ST_Envelope`, `ST_Boundary`, `ST_Dump` and so on.

namespace DB
{

namespace
{

bool geometryIsEmpty(const Geo::GeometryView & geometry)
{
    return Geo::isEmpty(geometry);
}

/// There are no Z and M coordinates, so the sizes for them are not used.
void expandEnvelopeXYZ(const Geo::GeometryView & geometry, Float64 dx, Float64 dy, Float64 /*dz*/, Geo::Geometry & result)
{
    Geo::expandedEnvelopeXY(geometry, dx, dy, result);
}

void expandEnvelopeXYZM(
    const Geo::GeometryView & geometry, Float64 dx, Float64 dy, Float64 /*dz*/, Float64 /*dm*/, Geo::Geometry & result)
{
    Geo::expandedEnvelopeXY(geometry, dx, dy, result);
}

/// There are no Z and M coordinates to drop.
void force2D(const Geo::GeometryView & geometry, Geo::Geometry & result)
{
    result.assign(geometry);
}

}

REGISTER_FUNCTION(GeometryFunctionsAccessors)
{
    /// The functions that only read the structure of a geometry or copy its points take it as it is stored:
    /// the rings are not closed, and the coordinates are not checked.
    GeometryFunctionOptions structure;
    structure.correction = RingCorrection::None;
    structure.check_finite = false;

    /// The functions that compare or calculate with the coordinates, but for which it does not matter
    /// if a ring is closed.
    GeometryFunctionOptions values;
    values.correction = RingCorrection::None;

    registerGeometryFunction<&Geo::geometryTypeSTOfCollection>(
        factory,
        "geometryType",
        geometryFunctionDocumentation(
            R"(
Returns the name of the type of a geometry, the same as `ST_GeometryType` of PostGIS: `ST_Point`, `ST_MultiPoint`, `ST_LineString`, `ST_MultiLineString`, `ST_Polygon` or `ST_MultiPolygon`.

An empty geometry has a type too. A `Ring` is a polygon of one ring: its type is `ST_Polygon`.
)",
            "geometryType(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The name of the type.", {"String", "Nullable(String)"}},
            {{"A point", "SELECT geometryType('POINT(1 2)')", "ST_Point"},
             {"A multi-polygon", "SELECT geometryType('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))')", "ST_MultiPolygon"},
             {"A value of a geometry data type", "SELECT geometryType(CAST([(0, 0), (1, 1)] AS LineString))", "ST_LineString"}}),
        structure);
    registerPostGISAliases(factory, "geometryType", {"ST_GeometryType"});

    registerGeometryFunction<&Geo::topologicalDimensionOfCollection>(
        factory,
        "geometryDimension",
        geometryFunctionDocumentation(
            R"(
Returns the topological dimension of a geometry, the same as `ST_Dimension` of PostGIS: 0 for a `Point` and a `MultiPoint`, 1 for a `LineString` and a `MultiLineString`, 2 for a `Ring`, a `Polygon` and a `MultiPolygon`.

The dimension depends only on the type, so an empty geometry has the dimension of its type.
)",
            "geometryDimension(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The dimension: 0, 1 or 2.", {"Int64", "Nullable(Int64)"}},
            {{"A point, a line and a polygon",
              "SELECT geometryDimension('POINT(1 2)'), geometryDimension('LINESTRING(0 0,1 1)'), geometryDimension('POLYGON EMPTY')",
              "0\t1\t2"}}),
        withCollections(structure, GeometryCollectionPolicy::Max));
    registerPostGISAliases(factory, "geometryDimension", {"ST_Dimension"});

    registerGeometryFunction<&Geo::coordDim>(
        factory,
        "coordDim",
        geometryFunctionDocumentation(
            R"(
Returns the number of coordinates of the points of a geometry, the same as `ST_CoordDim` and `ST_NDims` of PostGIS. Geometries have only X and Y coordinates, so it is always 2.
)",
            "coordDim(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The number of coordinates: 2.", {"Int64", "Nullable(Int64)"}},
            {{"A point", "SELECT coordDim('POINT(1 2)')", "2"}}),
        withCollections(structure, GeometryCollectionPolicy::Max));
    registerPostGISAliases(factory, "coordDim", {"ST_CoordDim", "ST_NDims"});

    registerGeometryFunction<&Geo::nPoints>(
        factory,
        "nPoints",
        geometryFunctionDocumentation(
            R"(
Returns the number of points of a geometry of any type, the same as `ST_NPoints` of PostGIS. It is 0 for an empty geometry.

The points are counted as they are stored: the last point of a ring, which is equal to the first one, is counted, and a ring that is stored without it has one point less.
)",
            "nPoints(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The number of points.", {"UInt64", "Nullable(UInt64)"}},
            {{"A polygon with a hole", "SELECT nPoints('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1))')", "9"},
             {"An empty geometry", "SELECT nPoints('POINT EMPTY')", "0"}}),
        withCollections(structure, GeometryCollectionPolicy::Sum));
    registerPostGISAliases(factory, "nPoints", {"ST_NPoints"});

    GeometryFunctionOptions of_line = structure;
    of_line.kinds[0] = GeometryKinds::LineString;
    registerGeometryFunction<&Geo::numPoints>(
        factory,
        "numPoints",
        geometryFunctionDocumentation(
            R"(
Returns the number of points of a `LineString`, the same as `ST_NumPoints` of PostGIS. It is 0 for an empty line.

The result is `NULL` for a geometry of another type; use `nPoints` to count the points of any geometry. An argument of another geometry data type, such as `Polygon`, is not accepted.
)",
            "numPoints(linestring)",
            {{"linestring", "A line.", {"LineString", "Geometry", "String"}}},
            {"The number of points, or `NULL` if the geometry is not a `LineString`.", {"UInt64", "Nullable(UInt64)"}},
            {{"A line", "SELECT numPoints('LINESTRING(0 0,1 1,2 0)')", "3"},
             {"A geometry of another type", "SELECT numPoints('POLYGON((0 0,1 0,1 1,0 0))')", "\\N"}}),
        withCollections(of_line, GeometryCollectionPolicy::Null));
    registerPostGISAliases(factory, "numPoints", {"ST_NumPoints"});

    registerGeometryFunction<&Geo::numGeometriesOfCollection>(
        factory,
        "numGeometries",
        geometryFunctionDocumentation(
            R"(
Returns the number of elements of a multi-geometry, the same as `ST_NumGeometries` of PostGIS: the points of a `MultiPoint`, the lines of a `MultiLineString`, the polygons of a `MultiPolygon`. The empty elements are counted.

A geometry of another type is one element, so the result is 1. For a geometry without points the result is 0.
)",
            "numGeometries(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The number of elements.", {"UInt64", "Nullable(UInt64)"}},
            {{"A multi-point, a point and an empty polygon",
              "SELECT numGeometries('MULTIPOINT(1 2,3 4,5 6)'), numGeometries('POINT(1 2)'), numGeometries('POLYGON EMPTY')",
              "3\t1\t0"}}),
        structure);
    registerPostGISAliases(factory, "numGeometries", {"ST_NumGeometries"});

    registerGeometryFunction<&Geo::geometryNOfCollection>(
        factory,
        "geometryN",
        geometryFunctionDocumentation(
            R"(
Returns the element of a multi-geometry by its number, counted from 1, the same as `ST_GeometryN` of PostGIS: a `Point` of a `MultiPoint`, a `LineString` of a `MultiLineString`, a `Polygon` of a `MultiPolygon`.

A geometry of another type is its own only element: `geometryN(geometry, 1)` returns it.

The result is `NULL` if there is no element with this number, and for a geometry without points.
)",
            "geometryN(geometry, n)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}, {"n", "The number of the element, from 1.", {"(U)Int*"}}},
            {"The element, or `NULL` if there is no such element.", {"Geometry"}},
            {{"The second point", "SELECT asText(geometryN('MULTIPOINT(1 2,3 4,5 6)', 2))", "POINT(3 4)"},
             {"There is no fourth point", "SELECT asText(geometryN('MULTIPOINT(1 2,3 4,5 6)', 4))", "\\N"},
             {"A geometry that is not a multi-geometry", "SELECT asText(geometryN('LINESTRING(0 0,1 1)', 1))", "LINESTRING(0 0,1 1)"}}),
        structure);
    registerPostGISAliases(factory, "geometryN", {"ST_GeometryN"});

    GeometryFunctionOptions of_polygon = structure;
    of_polygon.kinds[0] = GeometryKinds::Polygon | GeometryKinds::Ring;
    registerGeometryFunction<&Geo::numInteriorRings>(
        factory,
        "numInteriorRings",
        geometryFunctionDocumentation(
            R"(
Returns the number of interior rings (holes) of a polygon, the same as `ST_NumInteriorRings` and `ST_NumInteriorRing` of PostGIS. It is 0 for a polygon without holes, for an empty polygon and for a `Ring`.

The result is `NULL` for a geometry of another type, a `MultiPolygon` included; use `nRings` to count all rings. An argument of another geometry data type, such as `LineString`, is not accepted.
)",
            "numInteriorRings(polygon)",
            {{"polygon", "A polygon.", {"Polygon", "Ring", "Geometry", "String"}}},
            {"The number of holes, or `NULL` if the geometry is not a polygon.", {"UInt64", "Nullable(UInt64)"}},
            {{"A polygon with a hole", "SELECT numInteriorRings('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1))')", "1"},
             {"A geometry of another type", "SELECT numInteriorRings('LINESTRING(0 0,1 1)')", "\\N"}}),
        withCollections(of_polygon, GeometryCollectionPolicy::Null));
    registerPostGISAliases(factory, "numInteriorRings", {"ST_NumInteriorRings", "ST_NumInteriorRing"});

    registerGeometryFunction<&Geo::nRings>(
        factory,
        "nRings",
        geometryFunctionDocumentation(
            R"(
Returns the number of rings of a polygon or of all polygons of a `MultiPolygon`, the exterior ones and the holes, the same as `ST_NRings` of PostGIS. It is 0 for a geometry of points or of lines.
)",
            "nRings(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The number of rings.", {"UInt64", "Nullable(UInt64)"}},
            {{"Two polygons, one with a hole",
              "SELECT nRings('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(1 1,2 1,2 2,1 1)),((20 20,30 20,30 30,20 20)))')",
              "3"},
             {"A line", "SELECT nRings('LINESTRING(0 0,1 1)')", "0"}}),
        withCollections(structure, GeometryCollectionPolicy::Sum));
    registerPostGISAliases(factory, "nRings", {"ST_NRings"});

    registerGeometryFunction<&Geo::startPointOfCollection>(
        factory,
        "startPoint",
        geometryFunctionDocumentation(
            R"(
Returns the first point of a geometry, the same as `ST_StartPoint` of PostGIS. It is the first point of a `LineString`, and for a geometry of another type it is the first point of its first element: of the first line of a `MultiLineString`, of the exterior ring of a polygon.

The result is `NULL` if the geometry or its first element is empty. If the argument is of a geometry data type, such as `LineString`, the result is of the type `Point`, and it is an empty point, the one with `NaN` coordinates, instead of `NULL`.
)",
            "startPoint(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The first point, or `NULL` if there is none.", {"Point", "Geometry"}},
            {{"A line", "SELECT asText(startPoint('LINESTRING(1 2,3 4,5 6)'))", "POINT(1 2)"},
             {"A polygon", "SELECT asText(startPoint('POLYGON((0 0,10 0,10 10,0 0))'))", "POINT(0 0)"},
             {"An empty line", "SELECT asText(startPoint('LINESTRING EMPTY'))", "\\N"}}),
        structure);
    registerPostGISAliases(factory, "startPoint", {"ST_StartPoint"});

    registerGeometryFunction<&Geo::endPoint>(
        factory,
        "endPoint",
        geometryFunctionDocumentation(
            R"(
Returns the last point of a `LineString`, the same as `ST_EndPoint` of PostGIS.

The result is `NULL` for an empty line and for a geometry of another type. An argument of another geometry data type, such as `Polygon`, is not accepted. If the argument is of the type `LineString`, the result is of the type `Point`, and it is an empty point, the one with `NaN` coordinates, for an empty line.
)",
            "endPoint(linestring)",
            {{"linestring", "A line.", {"LineString", "Geometry", "String"}}},
            {"The last point, or `NULL` if there is none.", {"Point", "Geometry"}},
            {{"A line", "SELECT asText(endPoint('LINESTRING(1 2,3 4,5 6)'))", "POINT(5 6)"},
             {"A geometry of another type", "SELECT asText(endPoint('POLYGON((0 0,10 0,10 10,0 0))'))", "\\N"}}),
        withCollections(of_line, GeometryCollectionPolicy::Null));
    registerPostGISAliases(factory, "endPoint", {"ST_EndPoint"});

    registerGeometryFunction<&geometryIsEmpty>(
        factory,
        "geometryIsEmpty",
        geometryFunctionDocumentation(
            R"(
Returns whether a geometry is empty, that is, has no points, the same as `ST_IsEmpty` of PostGIS. A multi-geometry whose elements are all empty is empty too.

A `Point` with a coordinate that is `NaN` is an empty point.
)",
            "geometryIsEmpty(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"1 if the geometry has no points, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"An empty polygon and a point", "SELECT geometryIsEmpty('POLYGON EMPTY'), geometryIsEmpty('POINT(1 2)')", "1\t0"}}),
        withCollections(structure, GeometryCollectionPolicy::All));
    registerPostGISAliases(factory, "geometryIsEmpty", {"ST_IsEmpty"});

    registerGeometryFunction<&Geo::isClosedOfCollection>(
        factory,
        "geometryIsClosed",
        geometryFunctionDocumentation(
            R"(
Returns whether a line is closed, that is, its first point is equal to the last one, the same as `ST_IsClosed` of PostGIS. A `MultiLineString` is closed if all its lines are closed.

Points and polygons are always closed. An empty geometry and a multi-geometry with an empty element are not closed.
)",
            "geometryIsClosed(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"1 if the geometry is closed, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A closed line and a line that is not closed",
              "SELECT geometryIsClosed('LINESTRING(0 0,1 1,1 0,0 0)'), geometryIsClosed('LINESTRING(0 0,1 1)')",
              "1\t0"},
             {"A multi-line with a line that is not closed",
              "SELECT geometryIsClosed('MULTILINESTRING((0 0,1 1,1 0,0 0),(0 0,1 1))')",
              "0"}}),
        withCollections(values, GeometryCollectionPolicy::All));
    registerPostGISAliases(factory, "geometryIsClosed", {"ST_IsClosed"});

    registerGeometryFunction<&Geo::isCollectionOfCollection>(
        factory,
        "geometryIsCollection",
        geometryFunctionDocumentation(
            R"(
Returns whether a geometry is a multi-geometry or a collection of geometries of different types: a `MultiPoint`, a `MultiLineString`, a `MultiPolygon` or a `GeometryCollection`, the same as `ST_IsCollection` of PostGIS. It depends only on the type: a multi-geometry of one element, or without elements, is a collection.
)",
            "geometryIsCollection(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"1 if the geometry is a multi-geometry, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A multi-point and a point", "SELECT geometryIsCollection('MULTIPOINT(1 2)'), geometryIsCollection('POINT(1 2)')", "1\t0"}}),
        structure);
    registerPostGISAliases(factory, "geometryIsCollection", {"ST_IsCollection"});

    registerGeometryFunction<&Geo::pointX>(
        factory,
        "pointX",
        geometryFunctionDocumentation(
            R"(
Returns the X coordinate of a point, the same as `ST_X` of PostGIS.

The result is `NULL` for an empty point (`NaN` if the argument is of the type `Point`). A geometry of another type is an error.
)",
            "pointX(point)",
            {{"point", "A point.", {"Point", "Geometry", "String"}}},
            {"The X coordinate, or `NULL` for an empty point.", {"Float64", "Nullable(Float64)"}},
            {{"A point", "SELECT pointX('POINT(1.5 2.5)')", "1.5"},
             {"A value of the type Point", "SELECT pointX(CAST((1.5, 2.5) AS Point))", "1.5"}}),
        structure);
    registerPostGISAliases(factory, "pointX", {"ST_X"});

    registerGeometryFunction<&Geo::pointY>(
        factory,
        "pointY",
        geometryFunctionDocumentation(
            R"(
Returns the Y coordinate of a point, the same as `ST_Y` of PostGIS.

The result is `NULL` for an empty point (`NaN` if the argument is of the type `Point`). A geometry of another type is an error.
)",
            "pointY(point)",
            {{"point", "A point.", {"Point", "Geometry", "String"}}},
            {"The Y coordinate, or `NULL` for an empty point.", {"Float64", "Nullable(Float64)"}},
            {{"A point", "SELECT pointY('POINT(1.5 2.5)')", "2.5"},
             {"A value of the type Point", "SELECT pointY(CAST((1.5, 2.5) AS Point))", "2.5"}}),
        structure);
    registerPostGISAliases(factory, "pointY", {"ST_Y"});

    registerGeometryFunction<&Geo::xMin>(
        factory,
        "xMin",
        geometryFunctionDocumentation(
            R"(
Returns the minimum X coordinate of the bounding box of a geometry, the same as `ST_XMin` of PostGIS.

The result is `NULL` for a geometry without points (`NaN` if the argument is of a geometry data type, such as `Polygon`).
)",
            "xMin(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The minimum X coordinate, or `NULL` for an empty geometry.", {"Float64", "Nullable(Float64)"}},
            {{"A line", "SELECT xMin('LINESTRING(1 2,5 0,3 7)')", "1"}}),
        withCollections(values, GeometryCollectionPolicy::Min));
    registerPostGISAliases(factory, "xMin", {"ST_XMin"});

    registerGeometryFunction<&Geo::xMax>(
        factory,
        "xMax",
        geometryFunctionDocumentation(
            R"(
Returns the maximum X coordinate of the bounding box of a geometry, the same as `ST_XMax` of PostGIS.

The result is `NULL` for a geometry without points (`NaN` if the argument is of a geometry data type, such as `Polygon`).
)",
            "xMax(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The maximum X coordinate, or `NULL` for an empty geometry.", {"Float64", "Nullable(Float64)"}},
            {{"A line", "SELECT xMax('LINESTRING(1 2,5 0,3 7)')", "5"}}),
        withCollections(values, GeometryCollectionPolicy::Max));
    registerPostGISAliases(factory, "xMax", {"ST_XMax"});

    registerGeometryFunction<&Geo::yMin>(
        factory,
        "yMin",
        geometryFunctionDocumentation(
            R"(
Returns the minimum Y coordinate of the bounding box of a geometry, the same as `ST_YMin` of PostGIS.

The result is `NULL` for a geometry without points (`NaN` if the argument is of a geometry data type, such as `Polygon`).
)",
            "yMin(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The minimum Y coordinate, or `NULL` for an empty geometry.", {"Float64", "Nullable(Float64)"}},
            {{"A line", "SELECT yMin('LINESTRING(1 2,5 0,3 7)')", "0"}}),
        withCollections(values, GeometryCollectionPolicy::Min));
    registerPostGISAliases(factory, "yMin", {"ST_YMin"});

    registerGeometryFunction<&Geo::yMax>(
        factory,
        "yMax",
        geometryFunctionDocumentation(
            R"(
Returns the maximum Y coordinate of the bounding box of a geometry, the same as `ST_YMax` of PostGIS.

The result is `NULL` for a geometry without points (`NaN` if the argument is of a geometry data type, such as `Polygon`).
)",
            "yMax(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The maximum Y coordinate, or `NULL` for an empty geometry.", {"Float64", "Nullable(Float64)"}},
            {{"A line", "SELECT yMax('LINESTRING(1 2,5 0,3 7)')", "7"}}),
        withCollections(values, GeometryCollectionPolicy::Max));
    registerPostGISAliases(factory, "yMax", {"ST_YMax"});

    registerGeometryFunction<&Geo::envelopeAsGeometry>(
        factory,
        "envelope",
        geometryFunctionDocumentation(
            R"(
Returns the bounding box of a geometry as a geometry, the same as `ST_Envelope` of PostGIS.

It is the polygon `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`, which goes clockwise. If the box has no width or no height, as the box of a vertical or a horizontal line, it is a `LineString` of two points, and if it is a single point, it is a `Point`. An empty geometry is returned as it is.

Use `expandEnvelope` with the size 0 to get the box as a polygon in every case.
)",
            "envelope(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The bounding box: a `Polygon`, a `LineString` or a `Point`.", {"Geometry"}},
            {{"A line", "SELECT asText(envelope('LINESTRING(1 2,5 0,3 7)'))", "POLYGON((1 0,1 7,5 7,5 0,1 0))"},
             {"A horizontal line", "SELECT asText(envelope('LINESTRING(1 2,5 2)'))", "LINESTRING(1 2,5 2)"},
             {"A point", "SELECT asText(envelope('POINT(1 2)'))", "POINT(1 2)"}}),
        withCollectionAsPoints(values));
    registerPostGISAliases(factory, "envelope", {"ST_Envelope"});

    registerGeometryFunction<&Geo::extentAsGeometry>(
        factory,
        "geometryExtent",
        geometryFunctionDocumentation(
            R"(
Returns the bounding box of all the geometries of an array as a geometry. `ST_Extent` of PostGIS is an aggregate function that returns a value of the type `box2d`; here the function takes an array, so it is called as `geometryExtent(groupArray(geometry))`, and the result is the geometry that PostGIS makes of the box when it is used as a geometry.

It is the polygon `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`, which goes clockwise. If the box has no width or no height, it is a `LineString` of two points, and if it is a single point, it is a `Point`.

The `NULL` elements of the array and the geometries without points are skipped. The result is `NULL` if no geometry has a point.
)",
            "geometryExtent(geometries)",
            {{"geometries", "An array of geometries.", {"Array(Geometry)", "Array(String)"}}},
            {"The bounding box: a `Polygon`, a `LineString` or a `Point`.", {"Geometry"}},
            {{"A point and a line",
              "SELECT asText(geometryExtent(['POINT(1 2)', 'LINESTRING(3 0,5 7)']))",
              "POLYGON((1 0,1 7,5 7,5 0,1 0))"},
             {"The box of the points of a table",
              "SELECT asText(geometryExtent(groupArray(p))) FROM (SELECT makePoint(number, number * 2) AS p FROM numbers(4))",
              "POLYGON((0 0,0 6,3 6,3 0,0 0))"}}),
        withCollectionsInArraysAsMembers(values));
    registerPostGISAliases(factory, "geometryExtent", {"ST_Extent"});

    GeometryFunctionOptions diagonal = values;
    diagonal.result_kind = GeometryKind::LineString;
    registerGeometryFunction<&Geo::boundingDiagonal, &Geo::boundingDiagonalFits>(
        factory,
        "boundingDiagonal",
        geometryFunctionDocumentation(
            R"(
Returns the diagonal of the bounding box of a geometry: the line from the corner with the minimum coordinates to the corner with the maximum coordinates, the same as `ST_BoundingDiagonal` of PostGIS. The line of an empty geometry is empty.

The box is always the exact one, so `fits` changes nothing. In PostGIS the diagonal is by default the one of the bounding box that is kept with the geometry in single precision, which can be slightly larger than the exact box, and `fits` asks for the exact box.
)",
            "boundingDiagonal(geometry[, fits])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"fits", "Optional. Not used: the diagonal is always the one of the exact bounding box.", {"Bool"}}},
            {"The diagonal.", {"LineString", "Geometry"}},
            {{"A polygon", "SELECT asText(boundingDiagonal('POLYGON((0 0,10 0,10 5,0 0))'))", "LINESTRING(0 0,10 5)"},
             {"An empty geometry", "SELECT asText(boundingDiagonal('POINT EMPTY'))", "LINESTRING EMPTY"}}),
        withCollections(diagonal, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "boundingDiagonal", {"ST_BoundingDiagonal"});

    GeometryFunctionOptions expand = values;
    expand.result_kind = GeometryKind::Polygon;
    registerGeometryFunction<&Geo::expandedEnvelope, &Geo::expandedEnvelopeXY, &expandEnvelopeXYZ, &expandEnvelopeXYZM>(
        factory,
        "expandEnvelope",
        geometryFunctionDocumentation(
            R"(
Returns the bounding box of a geometry enlarged in every direction as a polygon, the same as `ST_Expand` of PostGIS for a geometry: by `units` in both coordinates, or by `dx` along X and by `dy` along Y.

The polygon is `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`, also if it has no width or no height. The sizes can be negative: the box becomes smaller, and its corners are not put in order if it turns inside out. An empty geometry is returned as it is.

There are no Z and M coordinates, so `dz` and `dm` are not used.
)",
            "expandEnvelope(geometry, units)\nexpandEnvelope(geometry, dx, dy[, dz[, dm]])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"units", "The size to add on every side.", {"Float64"}},
             {"dx", "The size to add on the left and on the right.", {"Float64"}},
             {"dy", "The size to add below and above.", {"Float64"}},
             {"dz", "Optional. Not used.", {"Float64"}},
             {"dm", "Optional. Not used.", {"Float64"}}},
            {"The enlarged bounding box.", {"Polygon", "Geometry"}},
            {{"The box of a line", "SELECT asText(expandEnvelope('LINESTRING(1 2,5 0,3 7)', 1))", "POLYGON((0 -1,0 8,6 8,6 -1,0 -1))"},
             {"The box around a point", "SELECT asText(expandEnvelope('POINT(1 2)', 0.5, 2))", "POLYGON((0.5 0,0.5 4,1.5 4,1.5 0,0.5 0))"}}),
        withCollectionAsPoints(expand));
    registerPostGISAliases(factory, "expandEnvelope", {"ST_Expand"});

    GeometryFunctionOptions points = structure;
    points.result_kind = GeometryKind::MultiPoint;
    registerGeometryFunction<&Geo::points>(
        factory,
        "geometryPoints",
        geometryFunctionDocumentation(
            R"(
Returns all points of a geometry as a `MultiPoint`, the same as `ST_Points` of PostGIS: the points are in the order they have in the geometry, and the repeated ones are kept, such as the first and the last points of a ring.

The result for an empty geometry is an empty `MultiPoint`.
)",
            "geometryPoints(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The points of the geometry.", {"MultiPoint", "Geometry"}},
            {{"A polygon with a hole",
              "SELECT asText(geometryPoints('POLYGON((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))'))",
              "MULTIPOINT((0 0),(10 0),(10 10),(0 0),(1 1),(2 1),(2 2),(1 1))"}}),
        withCollections(points, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "geometryPoints", {"ST_Points"});

    registerGeometryFunction<&Geo::boundaryOfCollection>(
        factory,
        "boundary",
        geometryFunctionDocumentation(
            R"(
Returns the boundary of a geometry, the same as `ST_Boundary` of PostGIS.

- The boundary of a `LineString` is the `MultiPoint` of its two end points; it is empty if the line is closed.
- The boundary of a `MultiLineString` is the `MultiPoint` of the points that are an end of an odd number of its lines (a closed line has both ends in one point), in the order of their first occurrence.
- The boundary of a polygon or of a `MultiPolygon` is its rings: a `LineString` if there is one ring, and a `MultiLineString` otherwise. The rings are returned as they are.
- Points have no boundary: the result is an empty `Point` for a `Point` and an empty `MultiPoint` for a `MultiPoint`.

The boundary of an empty geometry is empty. PostGIS returns the points of the boundary of a `MultiLineString` in another order.
)",
            "boundary(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The boundary.", {"Geometry"}},
            {{"A line", "SELECT asText(boundary('LINESTRING(1 2,3 4,5 6)'))", "MULTIPOINT((1 2),(5 6))"},
             {"A polygon with a hole",
              "SELECT asText(boundary('POLYGON((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))'))",
              "MULTILINESTRING((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))"},
             {"A closed line", "SELECT asText(boundary('LINESTRING(0 0,1 1,1 0,0 0)'))", "MULTIPOINT EMPTY"}}),
        withCollectionOnlyForCollections({}));
    registerPostGISAliases(factory, "boundary", {"ST_Boundary"});

    registerGeometryFunction<&Geo::isPolygonCW>(
        factory,
        "isPolygonCW",
        geometryFunctionDocumentation(
            R"(
Returns whether all polygons of a geometry have their exterior rings clockwise and their holes counterclockwise, the same as `ST_IsPolygonCW` of PostGIS.

The orientation of a ring is the sign of its area; a ring without area is not clockwise. A geometry without polygons, such as a point or a line, gives 1.
)",
            "isPolygonCW(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"1 if the exterior rings are clockwise and the holes are not, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A clockwise polygon and a counterclockwise one",
              "SELECT isPolygonCW('POLYGON((0 0,0 10,10 10,0 0))'), isPolygonCW('POLYGON((0 0,10 10,0 10,0 0))')",
              "1\t0"}}),
        withCollections(withScaling(values), GeometryCollectionPolicy::All));
    registerPostGISAliases(factory, "isPolygonCW", {"ST_IsPolygonCW"});

    registerGeometryFunction<&Geo::isPolygonCCW>(
        factory,
        "isPolygonCCW",
        geometryFunctionDocumentation(
            R"(
Returns whether all polygons of a geometry have their exterior rings counterclockwise and their holes clockwise, the same as `ST_IsPolygonCCW` of PostGIS.

The orientation of a ring is the sign of its area; a ring without area is not clockwise. A geometry without polygons, such as a point or a line, gives 1.
)",
            "isPolygonCCW(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"1 if the exterior rings are counterclockwise and the holes are clockwise, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A counterclockwise polygon and a clockwise one",
              "SELECT isPolygonCCW('POLYGON((0 0,10 10,0 10,0 0))'), isPolygonCCW('POLYGON((0 0,0 10,10 10,0 0))')",
              "1\t0"}}),
        withCollections(withScaling(values), GeometryCollectionPolicy::All));
    registerPostGISAliases(factory, "isPolygonCCW", {"ST_IsPolygonCCW"});

    registerGeometryFunction<&Geo::summaryOfCollection>(
        factory,
        "geometrySummary",
        geometryFunctionDocumentation(
            R"(
Returns a text that describes the structure of a geometry, the same as `ST_Summary` of PostGIS: the type, the number of elements, of rings and of points. The elements of a multi-geometry and the rings of a polygon are described on lines of their own.

PostGIS writes flags in the square brackets after the name of the type, such as `B` for a geometry that is stored with a bounding box and `S` for one with a spatial reference identifier. Geometries have neither here, so the brackets are always empty.
)",
            "geometrySummary(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The description of the geometry.", {"String", "Nullable(String)"}},
            {{"A line", "SELECT geometrySummary('LINESTRING(1 2,3 4,5 6)')", "LineString[] with 3 points"},
             {"A polygon with a hole",
              "SELECT geometrySummary('POLYGON((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))') FORMAT TSVRaw",
              "Polygon[] with 2 rings:\n   ring 0 has 4 points\n   ring 1 has 4 points"}}),
        structure);
    registerPostGISAliases(factory, "geometrySummary", {"ST_Summary"});

    registerGeometryFunction<&Geo::dumpAsArray>(
        factory,
        "geometryDump",
        geometryFunctionDocumentation(
            R"(
Returns the elements of a multi-geometry as an array of geometries: the points of a `MultiPoint`, the lines of a `MultiLineString`, the polygons of a `MultiPolygon`, the empty elements too. A geometry of another type is returned as an array of one element. The array for a geometry without points is empty.

It is `ST_Dump` of PostGIS, which returns a set of rows with the path of the element and the element; here the elements are returned as one array, in the same order, and the path of an element is its number in the array.
)",
            "geometryDump(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The elements of the geometry.", {"Array(Geometry)"}},
            {{"The lines of a multi-line",
              "SELECT arrayMap(element -> asText(element), geometryDump('MULTILINESTRING((0 0,1 1),(2 2,3 3))'))",
              "['LINESTRING(0 0,1 1)','LINESTRING(2 2,3 3)']"},
             {"A geometry that is not a multi-geometry",
              "SELECT arrayMap(element -> asText(element), geometryDump('POINT(1 2)'))",
              "['POINT(1 2)']"}}),
        withCollections(structure, GeometryCollectionPolicy::Concat));
    registerPostGISAliases(factory, "geometryDump", {"ST_Dump"});

    GeometryFunctionOptions dump_points = structure;
    dump_points.result_kind = GeometryKind::Point;
    registerGeometryFunction<&Geo::dumpPointsAsArray>(
        factory,
        "dumpPoints",
        geometryFunctionDocumentation(
            R"(
Returns all points of a geometry as an array of points, in the order they have in the geometry, with the repeated ones, such as the first and the last points of a ring. The array for an empty geometry is empty.

It is `ST_DumpPoints` of PostGIS, which returns a set of rows with the path of the point and the point; here the points are returned as one array, in the same order, without the paths.
)",
            "dumpPoints(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The points of the geometry.", {"Array(Point)"}},
            {{"A line", "SELECT dumpPoints('LINESTRING(1 2,3 4,5 6)')", "[(1,2),(3,4),(5,6)]"},
             {"As text",
              "SELECT arrayMap(point -> asText(point), dumpPoints('POLYGON((0 0,10 0,10 10,0 0))'))",
              "['POINT(0 0)','POINT(10 0)','POINT(10 10)','POINT(0 0)']"}}),
        withCollections(dump_points, GeometryCollectionPolicy::Concat));
    registerPostGISAliases(factory, "dumpPoints", {"ST_DumpPoints"});

    GeometryFunctionOptions dump_rings = structure;
    dump_rings.result_kind = GeometryKind::Polygon;
    registerGeometryFunction<&Geo::dumpRingsAsArray>(
        factory,
        "dumpRings",
        geometryFunctionDocumentation(
            R"(
Returns the rings of a polygon as an array of polygons without holes: the exterior ring is the first, and the holes follow it. The array for an empty polygon is empty.

It is `ST_DumpRings` of PostGIS, which returns a set of rows with the number of the ring and the polygon; here the polygons are returned as one array, in the same order.

A geometry that is not a polygon is an error, a `MultiPolygon` too: take its polygons with `geometryDump` first.
)",
            "dumpRings(polygon)",
            {{"polygon", "A polygon.", {"Polygon", "Ring", "Geometry", "String"}}},
            {"The rings of the polygon as polygons.", {"Array(Polygon)"}},
            {{"A polygon with a hole",
              "SELECT arrayMap(ring -> asText(ring), dumpRings('POLYGON((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))'))",
              "['POLYGON((0 0,10 0,10 10,0 0))','POLYGON((1 1,2 1,2 2,1 1))']"}}),
        dump_rings);
    registerPostGISAliases(factory, "dumpRings", {"ST_DumpRings"});

    GeometryFunctionOptions dump_segments;
    dump_segments.result_kind = GeometryKind::LineString;
    registerGeometryFunction<&Geo::dumpSegmentsAsArray>(
        factory,
        "dumpSegments",
        geometryFunctionDocumentation(
            R"(
Returns the segments of the lines and of the rings of a geometry as an array of lines of two points, in the order they have in the geometry. The array for a geometry of points and for an empty geometry is empty.

It is `ST_DumpSegments` of PostGIS, which returns a set of rows with the path of the segment and the segment; here the segments are returned as one array, in the same order, without the paths.
)",
            "dumpSegments(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The segments of the geometry.", {"Array(LineString)"}},
            {{"A line",
              "SELECT arrayMap(segment -> asText(segment), dumpSegments('LINESTRING(1 2,3 4,5 6)'))",
              "['LINESTRING(1 2,3 4)','LINESTRING(3 4,5 6)']"},
             {"A polygon",
              "SELECT arrayMap(segment -> asText(segment), dumpSegments('POLYGON((0 0,10 0,10 10,0 0))'))",
              "['LINESTRING(0 0,10 0)','LINESTRING(10 0,10 10)','LINESTRING(10 10,0 0)']"}}),
        withCollections(dump_segments, GeometryCollectionPolicy::Concat));
    registerPostGISAliases(factory, "dumpSegments", {"ST_DumpSegments"});

    registerGeometryFunction<&Geo::orderingEqualsOfCollections>(
        factory,
        "orderingEquals",
        geometryFunctionDocumentation(
            R"(
Returns whether two geometries are the same geometry written in the same way, the same as `ST_OrderingEquals` of PostGIS: they are of the same type and have the same elements, the same rings and the same points in the same order.

It is stricter than the equality of the sets of points: a line and the same line in the opposite direction are not equal, and neither are a polygon and the same polygon whose ring starts from another point. Two empty geometries of the same type are equal. A `Ring` is a polygon of one ring.

The geometries are compared as they are stored. So `0` and `-0` are different, and a ring that is stored without its closing point is not the same as the ring with it: they have different numbers of points, as `nPoints` shows. `equalsCartesian` takes both for the same polygon.
)",
            "orderingEquals(geometry1, geometry2)",
            {{"geometry1", "A geometry.", {"Geometry", "String"}}, {"geometry2", "A geometry.", {"Geometry", "String"}}},
            {"1 if the geometries have the same structure and the same points in the same order, 0 otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"The same line and the reversed line",
              "SELECT orderingEquals('LINESTRING(0 0,1 1)', 'LINESTRING(0 0,1 1)'), orderingEquals('LINESTRING(0 0,1 1)', 'LINESTRING(1 1,0 0)')",
              "1\t0"},
             {"A ring without its closing point and with it",
              "SELECT orderingEquals([(0., 0.), (1., 0.), (1., 1.)]::Ring, [(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Ring)",
              "0"}}),
        /// The rings are not closed before the comparison: it is of what is stored, and a closing point is a point.
        values);
    registerPostGISAliases(factory, "orderingEquals", {"ST_OrderingEquals"});

    GeometryFunctionOptions same_type = structure;
    same_type.result_kind_of_argument = 0;
    registerGeometryFunction<&force2D>(
        factory,
        "force2D",
        geometryFunctionDocumentation(
            R"(
Returns the geometry with only the X and Y coordinates, the same as `ST_Force2D` of PostGIS. Geometries have no other coordinates here, so the geometry is returned as it is. The Z and M coordinates of a geometry that is given as a `String` are dropped when the string is read.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "force2D(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The same geometry.", {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A point with a Z coordinate", "SELECT asText(force2D('POINT Z (1 2 3)'))", "POINT(1 2)"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "force2D", {"ST_Force2D"});
}

}
