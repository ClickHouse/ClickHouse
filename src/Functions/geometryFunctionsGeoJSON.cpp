#include <Functions/geometryFunctions.h>

#include <Common/Geometry/FormatsJSON.h>
#include <Common/Geometry/FormatsXML.h>

/// The functions that write a geometry in GeoJSON and read it, and the functions that read a geometry from GML
/// and from KML, with the names and the behaviour of PostGIS: `ST_AsGeoJSON`, `ST_GeomFromGeoJSON`, `ST_GeomFromGML`
/// and `ST_GeomFromKML`. The writers of GML and KML are in `geometryFunctionsFormats.cpp`.

namespace DB
{

namespace
{

/// The values of the geometry data types do not keep a spatial reference identifier: only a string with EWKT
/// or EWKB has one. The writer gets it with `GeometrySRID` for the member `crs`.

void asGeoJSON(const Geo::CollectionView & geometry, GeometrySRID srid, String & result)
{
    Geo::asGeoJSON(geometry, srid.value, result);
}

void asGeoJSONWithDigits(const Geo::CollectionView & geometry, GeometrySRID srid, Int64 max_decimal_digits, String & result)
{
    Geo::asGeoJSONWithDigits(geometry, srid.value, max_decimal_digits, result);
}

void asGeoJSONWithOptions(
    const Geo::CollectionView & geometry, GeometrySRID srid, Int64 max_decimal_digits, Int64 options, String & result)
{
    Geo::asGeoJSONWithOptions(geometry, srid.value, max_decimal_digits, options, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsGeoJSON)
{
    /// The writer only reads the coordinates: the rings are written as they are stored, and a coordinate that is
    /// not finite is written as PostGIS writes it.
    GeometryFunctionOptions writer;
    writer.correction = RingCorrection::None;
    writer.check_finite = false;

    registerGeometryFunction<&asGeoJSON, &asGeoJSONWithDigits, &asGeoJSONWithOptions>(
        factory,
        "asGeoJSON",
        geometryFunctionDocumentation(
            R"(
Returns a geometry as a geometry object of GeoJSON (RFC 7946), the same as `ST_AsGeoJSON` of PostGIS: `{"type":"Point","coordinates":[1,2]}`, `{"type":"LineString","coordinates":[[1,2],[3,4]]}`, `{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}`, and `MultiPoint`, `MultiLineString` and `MultiPolygon` likewise. The text has no whitespace. An empty geometry has an empty array of coordinates: `{"type":"Point","coordinates":[]}`. The function writes a geometry object only, not a `Feature`.

A geometry collection is written as `{"type":"GeometryCollection","geometries":[...]}` with the objects of its members; a collection whose members are all empty has an empty array of geometries. The members `bbox` and `crs` are written for the collection only, not for its members.

A coordinate is written with at most `max_decimal_digits` digits after the decimal point (9 by default), as `asText` writes it.

`options` is a sum of the following numbers, 8 by default:

- 1: write the bounding box of the geometry, the member `bbox` with `[xmin,ymin,xmax,ymax]`. Its numbers have exactly `max_decimal_digits` digits after the decimal point, whatever their number is: they are the digits of the binary value of a `Float64`, of which there are at most 1074 after the point. More digits than that are not written (PostGIS writes the zeros after them).
- 2: write the spatial reference identifier (SRID) of the geometry, the member `crs` with the name `EPSG:<srid>`.
- 4: write the SRID in the member `crs` with the name `urn:ogc:def:crs:EPSG::<srid>`.
- 8: write the SRID as 2 does, unless it is 4326, which is the coordinate reference system of GeoJSON.

The values of the geometry data types do not keep an SRID, so only a geometry that is given as a `String` with EWKT or EWKB, such as the result of `setSRID`, has one, and the member `crs` is written only for it. PostGIS writes the authority of the SRID from its table of spatial reference systems there, and raises an error for an SRID that the table does not have; this function always writes EPSG.

A `Ring` is written as a polygon of one ring. The rings are written as they are stored: they are neither closed nor reversed. A coordinate that is not finite is written as `NaN`, `Infinity` or `-Infinity`, as PostGIS writes it, which is not valid JSON.
)",
            "asGeoJSON(geometry[, max_decimal_digits[, options]])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"max_decimal_digits", "The largest number of digits after the decimal point. Optional, 9 by default.", {"(U)Int*"}},
             {"options",
              "A sum of 1 (write the bounding box), 2 (write the SRID with a short name), 4 (write the SRID with a long name) and 8 "
              "(write the SRID with a short name unless it is 4326). Optional, 8 by default.",
              {"(U)Int*"}}},
            {"The geometry as a geometry object of GeoJSON.", {"String"}},
            {{"A polygon",
              "SELECT asGeoJSON('POLYGON((0 0,10 0,10 10,0 10,0 0))')",
              R"({"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]})"},
             {"A value of a geometry data type, three digits after the decimal point",
              "SELECT asGeoJSON(CAST((1.23456789, 2.5) AS Point), 3)",
              R"({"type":"Point","coordinates":[1.235,2.5]})"},
             {"The bounding box and the SRID",
              "SELECT asGeoJSON('SRID=3857;LINESTRING(1 2,3 4)', 1, 3)",
              R"({"type":"LineString","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"bbox":[1.0,2.0,3.0,4.0],)"
              R"("coordinates":[[1,2],[3,4]]})"},
             {"The SRID 4326 is not written by default",
              "SELECT asGeoJSON(setSRID('POINT(1 2)', 4326))",
              R"({"type":"Point","coordinates":[1,2]})"},
             {"A geometry collection",
              "SELECT asGeoJSON('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))')",
              R"({"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},)"
              R"({"type":"LineString","coordinates":[[0,0],[1,1]]}]})"}}),
        writer);
    registerPostGISAliases(factory, "asGeoJSON", {"ST_AsGeoJSON"});

    registerGeometryFunction<&Geo::geomFromGeoJSON>(
        factory,
        "geometryFromGeoJSON",
        geometryFunctionDocumentation(
            R"(
Reads a geometry from a geometry object of GeoJSON (RFC 7946), the same as `ST_GeomFromGeoJSON` of PostGIS: an object with the members `type` (`Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString` or `MultiPolygon`) and `coordinates`. The members can be in any order, their names and the name of the type are matched case-insensitively, and the other members, such as `bbox`, are skipped. It reads what `asGeoJSON` writes.

An object of the type `GeometryCollection` with the member `geometries`, an array of geometry objects, is read as the `GeometryCollection` alternative of `Geometry`; the members of a collection inside a collection are added in its place, in their order. As in PostGIS, a member with an empty array of coordinates is an empty geometry, but a collection whose members are all empty is read as a collection without members.

The result is a value of the `Geometry` data type. Such a value does not keep a spatial reference identifier (SRID), so the member `crs` is not used: use `setSRID` for a geometry with an SRID. A position is an array of two or more numbers; the numbers after the first two, such as the altitude, are skipped. An empty array of coordinates is an empty geometry.

The function reads what PostGIS reads from a JSON text, including what the specification of GeoJSON does not allow: a line of one point, a ring that is not closed, a number written as a string (`"1.5"`), and `true`, `false` and `null` in the place of a number, which are 1, 0 and 0.

An exception is thrown if the text is not JSON or is not a geometry object: it has no `type` or no `coordinates` (for a `GeometryCollection`: no `geometries`, or `geometries` that is not an array, which PostGIS reads as a collection without members), the type is unknown, a position has one number, a line or a ring is not an array, or a member of a `GeometryCollection` is not a geometry object. An exception is also thrown for a `Feature` and a `FeatureCollection`: pass the member `geometry` of a feature instead, for example with `JSONExtractRaw`.

Unlike PostGIS, the text must be JSON by its grammar: comments, single quotes, trailing commas, numbers such as `01`, `1.` or `NaN`, and characters after the object are not allowed. As in PostGIS, the arrays and objects can be nested up to 32 levels.
)",
            "geometryFromGeoJSON(json)",
            {{"json", "A geometry object of GeoJSON.", {"String"}}},
            {"The geometry.", {"Geometry"}},
            {{"A polygon",
              R"(SELECT asText(geometryFromGeoJSON('{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,0]]]}')))",
              "POLYGON((0 0,10 0,10 10,0 0))"},
             {"The altitude and the coordinate reference system are skipped",
              R"(SELECT asText(geometryFromGeoJSON('{"coordinates":[[1,2,100],[3,4,200]],"type":"LineString","crs":{"type":"name","properties":{"name":"EPSG:3857"}}}')))",
              "LINESTRING(1 2,3 4)"},
             {"The geometry of a feature",
              R"(SELECT asText(geometryFromGeoJSON(JSONExtractRaw('{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},"properties":{}}', 'geometry'))))",
              "POINT(1 2)"},
             {"A geometry collection",
              R"(SELECT asText(geometryFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},{"type":"LineString","coordinates":[[0,0],[1,1]]}]}')))",
              "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))"}}));
    registerPostGISAliases(factory, "geometryFromGeoJSON", {"ST_GeomFromGeoJSON"});

    registerGeometryFunction<&Geo::geomFromGML, &Geo::geomFromGMLWithSRID>(
        factory,
        "geometryFromGML",
        geometryFunctionDocumentation(
            R"(
Reads a geometry from an element of GML (Geography Markup Language, versions 2.1.2 and 3.1.1), the same as `ST_GeomFromGML` of PostGIS. It reads what `asGML` writes, and the other forms of the same geometries:

- `Point`, `LineString`, and `Polygon` with the rings in `outerBoundaryIs` and `innerBoundaryIs` (GML 2) or in `exterior` and `interior` (GML 3), each with a `LinearRing`.
- `MultiPoint`, `MultiLineString` and `MultiPolygon` with the members in `pointMember`, `lineStringMember` and `polygonMember`.
- `Curve` with `segments` of `LineStringSegment`, which is a line; `Surface` with `patches` of one `PolygonPatch`, and `LinearRing`, which are polygons; `MultiCurve` with `curveMember` and `MultiSurface` with `surfaceMember`.
- `MultiGeometry` with the members in `geometryMember`, each of which is any of the geometries above: a geometry collection, which is read as the `GeometryCollection` alternative of `Geometry`. The members of a `MultiGeometry` inside of it are added in its place, in their order. As in PostGIS, the members are read up to a `geometryMember` without content.

The positions are in `coordinates` (`1,2 3,4`; the attributes `cs`, `ts` and `decimal` set other separators), in `pos` and `posList` (`1 2 3 4`; the attribute `srsDimension` is the number of the coordinates of a position, 2 or 3), or in `coord` with `X` and `Y`. The prefix `gml:` of the names is optional, and the elements that the function does not know are skipped. An element of a geometry without content, such as `<gml:Point/>`, is an empty geometry.

The result is a value of the `Geometry` data type. Such a value has two coordinates and does not keep a spatial reference identifier (SRID): the third coordinate of a position is skipped, and neither the attribute `srsName` nor the argument `srid` is used. Use `setSRID` for a geometry with an SRID.

An exception is thrown if the text is not well-formed XML or is not a geometry of GML: for example, a point has two positions, a line has one position, or a ring has fewer than four positions or is not closed. An exception is also thrown for a `Triangle`, a `Tin` and a `PolyhedralSurface`.

Unlike PostGIS:

- The attribute `srsName` is not read. PostGIS raises an error for a name that it does not know, swaps the coordinates if the name is a URN of a geographic coordinate system, such as `urn:ogc:def:crs:EPSG::4326`, and transforms the parts of a geometry that have their own `srsName`.
- The namespaces of the elements are not checked.
- A document type declaration (`<!DOCTYPE ...>`) is not allowed.
- A geometry that refers to another element of the document with the attribute `xlink:href` is not read: an exception is thrown.
- An empty point in a `MultiPoint` is skipped.
- The character data and the comments between the points of `pointMembers` are skipped. PostGIS reads the point after each of them one more time.
- The encoding in the XML declaration, if there is one, must be UTF-8, ASCII, or an encoding that keeps the characters of ASCII: ISO 8859, Windows 1250 to 1258, KOI8 or EUC.
)",
            "geometryFromGML(gml[, srid])",
            {{"gml", "An element of GML with a geometry.", {"String"}},
             {"srid", "A spatial reference identifier. Optional; it is not used.", {"(U)Int*"}}},
            {"The geometry.", {"Geometry"}},
            {{"A polygon of GML 2",
              "SELECT asText(geometryFromGML('<gml:Polygon><gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>0,0 10,0 10,10 0,0"
              "</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs></gml:Polygon>'))",
              "POLYGON((0 0,10 0,10 10,0 0))"},
             {"A line of GML 3",
              R"(SELECT asText(geometryFromGML('<gml:LineString srsName="EPSG:4326"><gml:posList srsDimension="2">1 2 3 4</gml:posList></gml:LineString>')))",
              "LINESTRING(1 2,3 4)"},
             {"What `asGML` writes",
              "SELECT asText(geometryFromGML(asGML(3, 'MULTIPOINT((1 2),(3 4))')))",
              "MULTIPOINT((1 2),(3 4))"},
             {"A geometry collection",
              "SELECT asText(geometryFromGML('<gml:MultiGeometry><gml:geometryMember><gml:Point><gml:coordinates>1,2"
              "</gml:coordinates></gml:Point></gml:geometryMember><gml:geometryMember><gml:LineString><gml:coordinates>0,0 1,1"
              "</gml:coordinates></gml:LineString></gml:geometryMember></gml:MultiGeometry>'))",
              "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))"}}));
    registerPostGISAliases(factory, "geometryFromGML", {"ST_GeomFromGML", "ST_GMLToSQL"});

    registerGeometryFunction<&Geo::geomFromKML>(
        factory,
        "geometryFromKML",
        geometryFunctionDocumentation(
            R"(
Reads a geometry from an element of KML (Keyhole Markup Language), the same as `ST_GeomFromKML` of PostGIS: `Point`, `LineString`, `Polygon` with the rings in `outerBoundaryIs` and `innerBoundaryIs`, each with a `LinearRing`, and `MultiGeometry` of them. It reads what `asKML` writes. The positions are in `coordinates`: `1,2 3,4`, or `1,2,100 3,4,200` with the altitude, which is skipped. A prefix of the names, such as `kml:`, is optional, and the elements that the function does not know are skipped.

A `MultiGeometry` of one geometry is that geometry, and a `MultiGeometry` of several geometries of one type is a `MultiPoint`, a `MultiLineString` or a `MultiPolygon`. A `MultiGeometry` of geometries of different types is a geometry collection, which is read as the `GeometryCollection` alternative of `Geometry`: as in PostGIS, its members are the points, the lines and the polygons of the `MultiGeometry`, in this order, each of them as a geometry or a multi-geometry by the same rule. A `MultiGeometry` without geometries is an empty geometry collection. A ring whose last position is not its first one is closed.

The result is a value of the `Geometry` data type. Such a value has two coordinates and does not keep a spatial reference identifier (SRID). The coordinates of KML are the longitude and the latitude in WGS 84: use `setSRID` with 4326 for a geometry with the SRID.

An exception is thrown if the text is not well-formed XML or is not a geometry of KML: for example, a point has two positions, a line has one position, or a ring has fewer than four positions.

Unlike PostGIS, the namespaces of the elements are not checked, a document type declaration (`<!DOCTYPE ...>`) is not allowed, and the encoding in the XML declaration, if there is one, must be UTF-8, ASCII, or an encoding that keeps the characters of ASCII: ISO 8859, Windows 1250 to 1258, KOI8 or EUC.
)",
            "geometryFromKML(kml)",
            {{"kml", "An element of KML with a geometry.", {"String"}}},
            {"The geometry.", {"Geometry"}},
            {{"A polygon",
              "SELECT asText(geometryFromKML('<Polygon><outerBoundaryIs><LinearRing><coordinates>0,0 10,0 10,10 0,0</coordinates>"
              "</LinearRing></outerBoundaryIs></Polygon>'))",
              "POLYGON((0 0,10 0,10 10,0 0))"},
             {"Points with and without the altitude",
              "SELECT asText(geometryFromKML('<MultiGeometry><Point><coordinates>1,2</coordinates></Point>"
              "<Point><coordinates>3,4,100</coordinates></Point></MultiGeometry>'))",
              "MULTIPOINT((1 2),(3 4))"},
             {"What `asKML` writes",
              "SELECT asText(geometryFromKML(asKML('LINESTRING(1 2,3 4)')))",
              "LINESTRING(1 2,3 4)"},
             {"Geometries of different types",
              "SELECT asText(geometryFromKML('<MultiGeometry><LineString><coordinates>0,0 1,1</coordinates></LineString>"
              "<Point><coordinates>1,2</coordinates></Point><Point><coordinates>3,4</coordinates></Point></MultiGeometry>'))",
              "GEOMETRYCOLLECTION(MULTIPOINT((1 2),(3 4)),LINESTRING(0 0,1 1))"}}));
    registerPostGISAliases(factory, "geometryFromKML", {"ST_GeomFromKML"});
}

}
