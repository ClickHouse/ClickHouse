#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Collections.h>
#include <Common/Geometry/Editors.h>

/// The functions that change the points or the structure of a geometry, with the names and the behaviour
/// of PostGIS: `ST_AddPoint`, `ST_Reverse`, `ST_ForcePolygonCW`, `ST_Multi`, `ST_Normalize`, `ST_Segmentize`,
/// `ST_SnapToGrid` and so on.

namespace DB
{

namespace
{

/// There are no Z and M coordinates, so the precisions for them are not used.
void quantizeCoordinatesXYZ(
    const Geo::GeometryView & geometry, Int64 precision_x, Int64 precision_y, Int64 /*precision_z*/, Geo::Geometry & result)
{
    Geo::quantizeCoordinatesXY(geometry, precision_x, precision_y, result);
}

void quantizeCoordinatesXYZM(
    const Geo::GeometryView & geometry,
    Int64 precision_x,
    Int64 precision_y,
    Int64 /*precision_z*/,
    Int64 /*precision_m*/,
    Geo::Geometry & result)
{
    Geo::quantizeCoordinatesXY(geometry, precision_x, precision_y, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsEditors)
{
    /// The functions that only move the points of a geometry to other places of it take the geometry as it is stored:
    /// the rings are not closed, and the coordinates are not checked.
    GeometryFunctionOptions structure;
    structure.correction = RingCorrection::None;
    structure.check_finite = false;

    /// The functions that compare or calculate with the coordinates, but for which it does not matter
    /// if a ring is closed.
    GeometryFunctionOptions values;
    values.correction = RingCorrection::None;

    /// The result has the type of the argument, or it is empty.
    GeometryFunctionOptions structure_same_type = structure;
    structure_same_type.result_kind_of_argument = 0;

    GeometryFunctionOptions values_same_type = values;
    values_same_type.result_kind_of_argument = 0;

    /// The functions for which the last segment of a ring matters get the rings closed (the default).
    GeometryFunctionOptions closed_same_type;
    closed_same_type.result_kind_of_argument = 0;

    GeometryFunctionOptions structure_line = structure;
    structure_line.result_kind = GeometryKind::LineString;

    GeometryFunctionOptions values_line = values;
    values_line.result_kind = GeometryKind::LineString;

    registerGeometryFunction<&Geo::addPoint, &Geo::addPointAt>(
        factory,
        "addPoint",
        geometryFunctionDocumentation(
            R"(
Returns a line with a point added to it, the same as `ST_AddPoint` of PostGIS.

Without `position` the point is added to the end of the line. With `position` the point is inserted before the point with this number, counted from 0; the number of the points of the line and -1 both mean the end.

An empty point adds nothing: the line is returned as it is. An exception is thrown if `linestring` is not a `LineString`, if `point` is not a `Point`, and if there is no such position.
)",
            "addPoint(linestring, point[, position])",
            {{"linestring", "A line.", {"LineString", "Geometry", "String"}},
             {"point", "The point to add.", {"Point", "Geometry", "String"}},
             {"position", "Optional. The number of the point before which the point is inserted, from 0, or -1 for the end.", {"(U)Int*"}}},
            {"The line with the point.", {"LineString", "Geometry"}},
            {{"To the end", "SELECT asText(addPoint('LINESTRING(0 0,1 1)', 'POINT(2 0)'))", "LINESTRING(0 0,1 1,2 0)"},
             {"To the start", "SELECT asText(addPoint('LINESTRING(0 0,1 1)', 'POINT(2 0)', 0))", "LINESTRING(2 0,0 0,1 1)"}}),
        structure_line);
    registerPostGISAliases(factory, "addPoint", {"ST_AddPoint"});

    registerGeometryFunction<&Geo::removePoint>(
        factory,
        "removePoint",
        geometryFunctionDocumentation(
            R"(
Returns a line without the point with the number `index`, counted from 0, the same as `ST_RemovePoint` of PostGIS.

An exception is thrown if `linestring` is not a `LineString`, if it has less than 3 points, and if there is no point with this number.
)",
            "removePoint(linestring, index)",
            {{"linestring", "A line.", {"LineString", "Geometry", "String"}},
             {"index", "The number of the point to remove, from 0.", {"(U)Int*"}}},
            {"The line without the point.", {"LineString", "Geometry"}},
            {{"The second point", "SELECT asText(removePoint('LINESTRING(0 0,1 1,2 0)', 1))", "LINESTRING(0 0,2 0)"}}),
        structure_line);
    registerPostGISAliases(factory, "removePoint", {"ST_RemovePoint"});

    registerGeometryFunction<&Geo::setPoint>(
        factory,
        "setPoint",
        geometryFunctionDocumentation(
            R"(
Returns a line with the point with the number `index` replaced by another point, the same as `ST_SetPoint` of PostGIS.

The points are counted from 0. A negative index counts from the end: -1 is the last point.

An exception is thrown if `linestring` is not a `LineString`, if `point` is not a `Point` or is empty, and if there is no point with this number.
)",
            "setPoint(linestring, index, point)",
            {{"linestring", "A line.", {"LineString", "Geometry", "String"}},
             {"index", "The number of the point to replace, from 0, or from -1 backwards from the end.", {"(U)Int*"}},
             {"point", "The new point.", {"Point", "Geometry", "String"}}},
            {"The line with the point replaced.", {"LineString", "Geometry"}},
            {{"The second point", "SELECT asText(setPoint('LINESTRING(0 0,1 1,2 0)', 1, 'POINT(1 5)'))", "LINESTRING(0 0,1 5,2 0)"},
             {"The last point", "SELECT asText(setPoint('LINESTRING(0 0,1 1,2 0)', -1, 'POINT(1 5)'))", "LINESTRING(0 0,1 1,1 5)"}}),
        structure_line);
    registerPostGISAliases(factory, "setPoint", {"ST_SetPoint"});

    registerGeometryFunction<&Geo::reverse>(
        factory,
        "geometryReverse",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with the points of every line and of every ring in the opposite order, the same as `ST_Reverse` of PostGIS.

The order of the lines, of the rings and of the polygons is not changed, and neither is the order of the points of a `MultiPoint`. An empty geometry is returned as it is.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "geometryReverse(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The geometry with the points in the opposite order.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line", "SELECT asText(geometryReverse('LINESTRING(0 0,1 1,2 0)'))", "LINESTRING(2 0,1 1,0 0)"},
             {"A polygon with a hole",
              "SELECT asText(geometryReverse('POLYGON((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))'))",
              "POLYGON((0 0,10 10,10 0,0 0),(1 1,2 2,2 1,1 1))"}}),
        withCollections(structure_same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "geometryReverse", {"ST_Reverse"});

    registerGeometryFunction<&Geo::forcePolygonCW>(
        factory,
        "forcePolygonCW",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in which the exterior rings of the polygons go clockwise and the holes go counterclockwise, the same as `ST_ForcePolygonCW` of PostGIS: the rings that go the other way are reversed.

The orientation of a ring is the sign of its area; a ring without area is not clockwise. A geometry without polygons, such as a point or a line, is returned as it is.

If `geometry` is of a geometry data type, such as `Polygon`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "forcePolygonCW(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The geometry with the exterior rings clockwise and the holes counterclockwise.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A polygon whose rings are both counterclockwise",
              "SELECT asText(forcePolygonCW('POLYGON((0 0,10 0,10 10,0 0),(2 1,8 1,8 7,2 1))'))",
              "POLYGON((0 0,10 10,10 0,0 0),(2 1,8 1,8 7,2 1))"}}),
        withCollections(withScalingOfAreas(values_same_type), GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "forcePolygonCW", {"ST_ForcePolygonCW"});

    registerGeometryFunction<&Geo::forcePolygonCCW>(
        factory,
        "forcePolygonCCW",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in which the exterior rings of the polygons go counterclockwise and the holes go clockwise, the same as `ST_ForcePolygonCCW` of PostGIS: the rings that go the other way are reversed.

The orientation of a ring is the sign of its area; a ring without area is not clockwise. A geometry without polygons, such as a point or a line, is returned as it is.

If `geometry` is of a geometry data type, such as `Polygon`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "forcePolygonCCW(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The geometry with the exterior rings counterclockwise and the holes clockwise.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A polygon whose rings are both counterclockwise",
              "SELECT asText(forcePolygonCCW('POLYGON((0 0,10 0,10 10,0 0),(2 1,8 1,8 7,2 1))'))",
              "POLYGON((0 0,10 0,10 10,0 0),(2 1,8 7,8 1,2 1))"}}),
        withCollections(withScalingOfAreas(values_same_type), GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "forcePolygonCCW", {"ST_ForcePolygonCCW"});

    registerGeometryFunction<&Geo::forceRHR>(
        factory,
        "forceRHR",
        geometryFunctionDocumentation(
            R"(
Returns a geometry whose polygons follow the right-hand rule, the same as `ST_ForceRHR` of PostGIS: the area of a polygon is on the right of its boundary, so the exterior rings go clockwise and the holes go counterclockwise. It is the same as `forcePolygonCW`.

A geometry without polygons, such as a point or a line, is returned as it is.

If `geometry` is of a geometry data type, such as `Polygon`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "forceRHR(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The geometry with the exterior rings clockwise and the holes counterclockwise.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A polygon whose rings are both counterclockwise",
              "SELECT asText(forceRHR('POLYGON((0 0,10 0,10 10,0 0),(2 1,8 1,8 7,2 1))'))",
              "POLYGON((0 0,10 10,10 0,0 0),(2 1,8 1,8 7,2 1))"}}),
        withCollections(withScalingOfAreas(values_same_type), GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "forceRHR", {"ST_ForceRHR"});

    registerGeometryFunction<&Geo::multi>(
        factory,
        "geometryMulti",
        geometryFunctionDocumentation(
            R"(
Returns a geometry as a multi-geometry, the same as `ST_Multi` of PostGIS: a `Point` as a `MultiPoint`, a `LineString` as a `MultiLineString`, a `Polygon` or a `Ring` as a `MultiPolygon` of one element.

A multi-geometry is returned as it is. An empty geometry becomes an empty multi-geometry without elements.
)",
            "geometryMulti(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The multi-geometry.", {"Geometry"}},
            {{"A point", "SELECT asText(geometryMulti('POINT(1 2)'))", "MULTIPOINT((1 2))"},
             {"A polygon", "SELECT asText(geometryMulti('POLYGON((0 0,10 0,10 10,0 0))'))", "MULTIPOLYGON(((0 0,10 0,10 10,0 0)))"}}),
        withCollections(structure, GeometryCollectionPolicy::Same));
    registerPostGISAliases(factory, "geometryMulti", {"ST_Multi"});

    registerGeometryFunction<&Geo::collectionExtractOfCollection, &Geo::collectionExtractTypeOfCollection>(
        factory,
        "collectionExtract",
        geometryFunctionDocumentation(
            R"(
Returns the elements of a geometry that are of one type, the same as `ST_CollectionExtract` of PostGIS.

Of a collection of geometries of different types, the members of one kind are returned as one multi-geometry: with `type`, the points, the lines or the polygons; without it, the members of the highest dimension that the collection has. A collection without members is returned as it is.

Without `type`, a multi-geometry is returned without its empty elements, and a geometry of another type is returned as it is.

With `type`, which is 1 for points, 2 for lines and 3 for polygons, the same is returned if the geometry is of this type. If it is not, the result is an empty geometry of this type: an empty `Point`, `LineString` or `Polygon` for a geometry that is not a multi-geometry, and an empty `MultiPoint`, `MultiLineString` or `MultiPolygon` for a multi-geometry. The type 0 is the same as no type; an exception is thrown for another number.

For a multi-geometry without points PostGIS returns an empty geometry collection; here the result is the empty multi-geometry of the same type.

If `geometry` is of a geometry data type, such as `MultiLineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "collectionExtract(geometry[, type])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"type", "Optional. The type of the elements: 1 for points, 2 for lines, 3 for polygons.", {"(U)Int*"}}},
            {"The elements of the type, or an empty geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"The elements that are not empty",
              "SELECT asText(collectionExtract('MULTILINESTRING((0 0,1 1),EMPTY,(2 2,3 3))'))",
              "MULTILINESTRING((0 0,1 1),(2 2,3 3))"},
             {"The points and the lines of a multi-point",
              "SELECT asText(collectionExtract('MULTIPOINT(1 2,3 4)', 1)), asText(collectionExtract('MULTIPOINT(1 2,3 4)', 2))",
              "MULTIPOINT((1 2),(3 4))\tMULTILINESTRING EMPTY"}}),
        withCollectionOnlyForCollections(structure_same_type));
    registerPostGISAliases(factory, "collectionExtract", {"ST_CollectionExtract"});

    registerGeometryFunction<&Geo::collectionHomogenizeOfCollection>(
        factory,
        "collectionHomogenize",
        geometryFunctionDocumentation(
            R"(
Returns the simplest form of a geometry, the same as `ST_CollectionHomogenize` of PostGIS: a multi-geometry of one element is returned as this element, for example, a `MultiPoint` of one point as a `Point`. A collection of geometries of different types becomes the geometry of its points, the one of its lines and the one of its polygons: a collection of them, or the only one of them.

A multi-geometry of several elements and a geometry that is not a multi-geometry are returned as they are. A geometry without points is returned as the empty geometry of its type.
)",
            "collectionHomogenize(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The geometry in its simplest form.", {"Geometry"}},
            {{"A multi-point of one point and of two points",
              "SELECT asText(collectionHomogenize('MULTIPOINT((1 2))')), asText(collectionHomogenize('MULTIPOINT(1 2,3 4)'))",
              "POINT(1 2)\tMULTIPOINT((1 2),(3 4))"}}),
        structure);
    registerPostGISAliases(factory, "collectionHomogenize", {"ST_CollectionHomogenize"});

    registerGeometryFunction<&Geo::normalizeOfCollection>(
        factory,
        "geometryNormalize",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in its canonical form, the same as `ST_Normalize` of PostGIS. The geometries that differ only by the order of their elements, by the direction of their lines or by the points their rings start from have the same canonical form, so they can be compared with `orderingEquals` after that.

- A `LineString` that is not closed is reversed if that makes the sequence of its points less; the points are compared by X, then by Y.
- A ring of a polygon starts from its least point. The exterior ring goes clockwise and the holes go counterclockwise. The holes are put in the descending order.
- A closed `LineString` is normalized as a ring that goes clockwise.
- The elements of a multi-geometry are normalized and put in the descending order, the empty ones are the last. The points of a `MultiPoint` are put in the descending order.

Of two lines or two rings the one with more points is greater, and with the same number of points they are compared point by point. Of two polygons the one with the greater exterior ring is greater.

An empty geometry is returned as it is.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "geometryNormalize(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The geometry in the canonical form.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line", "SELECT asText(geometryNormalize('LINESTRING(2 0,1 1,0 0)'))", "LINESTRING(0 0,1 1,2 0)"},
             {"A polygon with a hole",
              "SELECT asText(geometryNormalize('POLYGON((10 10,0 0,10 0,10 10),(2 1,8 7,8 1,2 1))'))",
              "POLYGON((0 0,10 10,10 0,0 0),(2 1,8 1,8 7,2 1))"},
             {"A multi-point", "SELECT asText(geometryNormalize('MULTIPOINT(1 2,3 4,0 5)'))", "MULTIPOINT((3 4),(1 2),(0 5))"}}),
        withCollectionOnlyForCollections(withCollectionsAsTheyAre(withScalingOfLinesAndAreas(closed_same_type))));
    registerPostGISAliases(factory, "geometryNormalize", {"ST_Normalize"});

    /// Without a positive tolerance the points are only compared with each other.
    GeometryFunctionOptions without_repeated_points = withScaling(closed_same_type, {1});
    without_repeated_points.scaling->only_with_positive_length = true;

    registerGeometryFunction<&Geo::removeRepeatedPoints, &Geo::removeRepeatedPointsWithTolerance>(
        factory,
        "removeRepeatedPoints",
        geometryFunctionDocumentation(
            R"(
Returns a geometry without repeated points, the same as `ST_RemoveRepeatedPoints` of PostGIS.

In the lines and the rings, the points that are equal to the previous point are removed. With a positive `tolerance`, the points that are within this distance of the last point that is kept are removed too. The first and the last points of a line or of a ring are always kept. A line keeps at least 2 points and a ring at least 4: the points are not removed if that would leave less.

In a `MultiPoint`, the points that are equal to another point of it, or are within the tolerance of a point that is kept, are removed. If a point is removed, the rest are returned sorted by X, then by Y; otherwise the order is kept.

Without a positive tolerance the points are only compared with each other, so the points that are kept have their coordinates as they are, whatever numbers they are. PostGIS compares the square of the distance with zero for a `MultiPoint`, so it also removes a point that is closer than 1e-162 to another one.

The empty lines of a `MultiLineString` are removed. A `Point` and an empty geometry are returned as they are.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "removeRepeatedPoints(geometry[, tolerance])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"tolerance", "Optional. The distance within which a point is a repeated one, in the units of the coordinates. The default is 0.", {"Float64"}}},
            {"The geometry without the repeated points.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"Equal points", "SELECT asText(removeRepeatedPoints('LINESTRING(0 0,0 0,1 1,1 1,2 0)'))", "LINESTRING(0 0,1 1,2 0)"},
             {"With a tolerance",
              "SELECT asText(removeRepeatedPoints('LINESTRING(0 0,0.5 0,1 0,5 0,5.5 0,10 0)', 1))",
              "LINESTRING(0 0,5 0,10 0)"},
             {"A multi-point", "SELECT asText(removeRepeatedPoints('MULTIPOINT(3 3,1 1,3 3,2 2)'))", "MULTIPOINT((1 1),(2 2),(3 3))"}}),
        withCollections(without_repeated_points, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "removeRepeatedPoints", {"ST_RemoveRepeatedPoints"});

    registerGeometryFunction<&Geo::segmentize>(
        factory,
        "segmentizeCartesian",
        geometryFunctionDocumentation(
            R"(
Returns a geometry in which no segment is longer than `max_segment_length`, the same as `ST_Segmentize` of PostGIS for a geometry: every segment of the lines and of the rings that is longer is split into the least number of equal parts that are not longer. The lengths are measured on the plane, in the units of the coordinates.

The points that are equal to the previous point are removed on the way. A `Point` and a `MultiPoint` are returned as they are, whatever the length is.

For the other geometries an exception is thrown if `max_segment_length` is zero or negative, and if the result would have more than 67108864 points. The result is `NULL` if a segment would have to be split into 2147483647 parts or more.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type, and it is an empty geometry instead of `NULL`. Otherwise the result is of the type `Geometry`.
)",
            "segmentizeCartesian(geometry, max_segment_length)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"max_segment_length", "The maximum length of a segment, in the units of the coordinates.", {"Float64"}}},
            {"The geometry with the long segments split.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line", "SELECT asText(segmentizeCartesian('LINESTRING(0 0,12 0)', 5))", "LINESTRING(0 0,4 0,8 0,12 0)"},
             {"A polygon",
              "SELECT asText(segmentizeCartesian('POLYGON((0 0,8 0,8 6,0 0))', 5))",
              "POLYGON((0 0,4 0,8 0,8 3,8 6,4 3,0 0))"}}),
        withCollections(withScalingOfLinesAndAreas(closed_same_type, {1}), GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "segmentizeCartesian", {"ST_Segmentize"});

    registerGeometryFunction<&Geo::snapToGrid, &Geo::snapToGridXY, &Geo::snapToGridWithOrigin, &Geo::snapToGridWithOriginPoint>(
        factory,
        "snapToGrid",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with every point moved to the nearest node of a regular grid, the same as `ST_SnapToGrid` of PostGIS.

The nodes of the grid are at `origin + k * size` for whole `k`, separately for X and for Y. The size of the cells is `size` for both coordinates, or `size_x` and `size_y`. The origin is `(0, 0)`, or `(origin_x, origin_y)`, or a point. A coordinate in the middle between two nodes is moved to the node with the even `k`. A coordinate whose size is zero or negative is not changed.

After that the points of the lines and of the rings that are equal to the previous point are removed, and what collapsed is removed: a line with less than 2 points, a ring with less than 4 points, a polygon whose exterior ring collapsed, and the empty elements of a multi-geometry. A `LineString` or a polygon that collapsed is returned as an empty one. The points of a `MultiPoint` are all kept.

An empty geometry is returned as it is. In the form with the origin as a point, an exception is thrown if `origin` is not a `Point` or is empty; there are no Z and M coordinates, so `size_z` and `size_m` are not used.

If `geometry` is of a geometry data type, such as `LineString`, `origin` is not a `Geometry` or a `String`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "snapToGrid(geometry, size)\nsnapToGrid(geometry, size_x, size_y)\nsnapToGrid(geometry, origin_x, origin_y, size_x, size_y)\n"
            "snapToGrid(geometry, origin, size_x, size_y, size_z, size_m)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"size", "The size of the cells of the grid in both coordinates.", {"Float64"}},
             {"size_x", "The size of the cells along X.", {"Float64"}},
             {"size_y", "The size of the cells along Y.", {"Float64"}},
             {"origin_x", "The X coordinate of a node of the grid.", {"Float64"}},
             {"origin_y", "The Y coordinate of a node of the grid.", {"Float64"}},
             {"origin", "A node of the grid as a point.", {"Point", "Geometry", "String"}},
             {"size_z", "Not used.", {"Float64"}},
             {"size_m", "Not used.", {"Float64"}}},
            {"The geometry on the grid.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A grid of whole numbers", "SELECT asText(snapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 1))", "LINESTRING(1 3,3 4,6 6)"},
             {"Three decimal digits", "SELECT asText(snapToGrid('POINT(1.2345678 2.3456789)', 0.001))", "POINT(1.235 2.346)"},
             {"Different sizes", "SELECT asText(snapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 2, 0.5))", "LINESTRING(2 2.5,4 4.5,6 6.5)"},
             {"A grid with an origin",
              "SELECT asText(snapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 0.5, 0.5, 2, 2))",
              "LINESTRING(0.5 2.5,2.5 4.5,4.5 6.5)"},
             {"A line that collapses", "SELECT asText(snapToGrid('LINESTRING(1.1 2.2,1.3 2.4)', 1))", "LINESTRING EMPTY"}}),
        withCollectionsOf(withCollections(closed_same_type, GeometryCollectionPolicy::Each), 1, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "snapToGrid", {"ST_SnapToGrid"});

    registerGeometryFunction<&Geo::swapOrdinates>(
        factory,
        "swapOrdinates",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with two coordinates of every point swapped, the same as `ST_SwapOrdinates` of PostGIS.

`ordinates` is two letters, the names of the coordinates to swap, in any case. Geometries have only the X and Y coordinates: `xy` and `yx` swap them (as `flipCoordinates` does), and `xx` and `yy` change nothing. An exception is thrown for anything else.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "swapOrdinates(geometry, ordinates)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"ordinates", "The names of the two coordinates to swap: `xy`, `yx`, `xx` or `yy`.", {"String"}}},
            {"The geometry with the coordinates swapped.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line", "SELECT asText(swapOrdinates('LINESTRING(1 2,3 4)', 'xy'))", "LINESTRING(2 1,4 3)"}}),
        withCollections(structure_same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "swapOrdinates", {"ST_SwapOrdinates"});

    registerGeometryFunction<&Geo::scroll>(
        factory,
        "geometryScroll",
        geometryFunctionDocumentation(
            R"(
Returns a closed line that starts from another of its points, the same as `ST_Scroll` of PostGIS: the line goes through the same points in the same order, but it starts and ends in the first of its points that is equal to `point`.

An exception is thrown if `linestring` is not a `LineString`, is empty or is not closed, if `point` is not a `Point` or is empty, and if it is not a point of the line.
)",
            "geometryScroll(linestring, point)",
            {{"linestring", "A closed line.", {"LineString", "Geometry", "String"}},
             {"point", "The point of the line to start from.", {"Point", "Geometry", "String"}}},
            {"The line that starts from the point.", {"LineString", "Geometry"}},
            {{"A closed line",
              "SELECT asText(geometryScroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT(10 10)'))",
              "LINESTRING(10 10,0 0,10 0,10 10)"}}),
        values_line);
    registerPostGISAliases(factory, "geometryScroll", {"ST_Scroll"});

    registerGeometryFunction<&Geo::quantizeCoordinates, &Geo::quantizeCoordinatesXY, &quantizeCoordinatesXYZ, &quantizeCoordinatesXYZM>(
        factory,
        "quantizeCoordinates",
        geometryFunctionDocumentation(
            R"(
Returns a geometry whose coordinates keep only the bits that are needed for the given number of decimal digits after the point, the same as `ST_QuantizeCoordinates` of PostGIS: the lower bits of every coordinate are set to zero.

A coordinate is changed by less than a unit of the last digit that is kept. The trailing zero bits make the geometries compress better. The precision can be negative: then digits before the point are dropped too.

`precision_x` is used for Y too if `precision_y` is not given. There are no Z and M coordinates, so `precision_z` and `precision_m` are not used.

Only the coordinates are changed: the points that become equal are all kept. An empty geometry is returned as it is.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "quantizeCoordinates(geometry, precision_x[, precision_y[, precision_z[, precision_m]]])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"precision_x", "The number of decimal digits after the point to keep in X.", {"(U)Int*"}},
             {"precision_y", "Optional. The number of decimal digits after the point to keep in Y. The default is `precision_x`.", {"(U)Int*"}},
             {"precision_z", "Optional. Not used.", {"(U)Int*"}},
             {"precision_m", "Optional. Not used.", {"(U)Int*"}}},
            {"The geometry with the quantized coordinates.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"Two digits", "SELECT asText(quantizeCoordinates('POINT(100.123456 0.123456)', 2))", "POINT(100.12109375 0.12109375)"},
             {"Different precisions",
              "SELECT asText(quantizeCoordinates('POINT(100.123456 0.123456)', 0, 4))",
              "POINT(100 0.123443603515625)"}}),
        withCollections(values_same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "quantizeCoordinates", {"ST_QuantizeCoordinates"});

    registerGeometryFunction<&Geo::shiftLongitude>(
        factory,
        "shiftLongitude",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with the longitudes moved between the range from -180 to 180 and the range from 0 to 360, the same as `ST_ShiftLongitude` of PostGIS: 360 is added to an X coordinate that is negative, and 360 is subtracted from an X coordinate that is greater than 180. The Y coordinates are not changed.

It is useful for the geometries that cross the 180th meridian. An empty geometry is returned as it is.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "shiftLongitude(geometry)",
            {{"geometry", "A geometry with the longitude as X.", {"Geometry", "String"}}},
            {"The geometry with the longitudes shifted.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line across the 180th meridian", "SELECT asText(shiftLongitude('LINESTRING(-170 10,170 20)'))", "LINESTRING(190 10,170 20)"},
             {"Back to the range from -180 to 180", "SELECT asText(shiftLongitude('POINT(270 0)'))", "POINT(-90 0)"}}),
        withCollections(values_same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "shiftLongitude", {"ST_ShiftLongitude"});

    registerGeometryFunction<&Geo::lineExtend, &Geo::lineExtendBoth>(
        factory,
        "lineExtend",
        geometryFunctionDocumentation(
            R"(
Returns a line that is made longer at its ends, the same as `ST_LineExtend` of PostGIS: a point is added after the end of the line, at the distance `distance_forward` on the continuation of its last segment, and a point is added before the start of the line, at the distance `distance_backward` on the continuation of its first segment.

A distance of zero adds no point. The segments of zero length at the ends of the line are skipped, and a line of zero length is returned as it is.

The result is `NULL` for an empty line (an empty line if `linestring` is of the type `LineString`). An exception is thrown if `linestring` is not a `LineString` and if a distance is negative.
)",
            "lineExtend(linestring, distance_forward[, distance_backward])",
            {{"linestring", "A line.", {"LineString", "Geometry", "String"}},
             {"distance_forward", "The distance to add after the end of the line.", {"Float64"}},
             {"distance_backward", "Optional. The distance to add before the start of the line. The default is 0.", {"Float64"}}},
            {"The extended line, or `NULL` for an empty line.", {"LineString", "Geometry"}},
            {{"Forward", "SELECT asText(lineExtend('LINESTRING(0 0,3 4)', 5))", "LINESTRING(0 0,3 4,6 8)"},
             {"Forward and backward", "SELECT asText(lineExtend('LINESTRING(0 0,3 4)', 5, 10))", "LINESTRING(-6 -8,0 0,3 4,6 8)"}}),
        values_line);
    registerPostGISAliases(factory, "lineExtend", {"ST_LineExtend"});

    registerGeometryFunction<&Geo::removeSmallParts>(
        factory,
        "removeSmallParts",
        geometryFunctionDocumentation(
            R"(
Returns a geometry without its small parts, the same as `ST_RemoveSmallParts` of PostGIS: the lines and the rings whose bounding box is narrower than `min_size_x` or lower than `min_size_y` are removed. A size that is zero or negative is not checked.

A polygon whose exterior ring is removed is removed with its holes. The empty elements of a multi-geometry are removed too. A `LineString` or a polygon that is removed is returned as an empty one. Points are never removed. If both sizes are zero or negative, the geometry is returned as it is.

If `geometry` is of a geometry data type, such as `MultiLineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "removeSmallParts(geometry, min_size_x, min_size_y)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"min_size_x", "The minimum width of the bounding box of a part.", {"Float64"}},
             {"min_size_y", "The minimum height of the bounding box of a part.", {"Float64"}}},
            {"The geometry without the small parts.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A small line",
              "SELECT asText(removeSmallParts('MULTILINESTRING((0 0,1 1),(0 0,10 10))', 5, 5))",
              "MULTILINESTRING((0 0,10 10))"},
             {"A small hole",
              "SELECT asText(removeSmallParts('POLYGON((0 0,10 0,10 10,0 0),(1 1,2 1,2 2,1 1))', 5, 5))",
              "POLYGON((0 0,10 0,10 10,0 0))"}}),
        withCollections(values_same_type, GeometryCollectionPolicy::Same));
    registerPostGISAliases(factory, "removeSmallParts", {"ST_RemoveSmallParts"});
}

}
