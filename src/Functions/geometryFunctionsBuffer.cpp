#include <Functions/geometryFunctions.h>

#include <Common/Exception.h>
#include <Common/Geometry/Buffer.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

using Geo::GeometryView;

/// What the functions keep between the rows: the memory of the buffer, so that a column of small geometries is processed
/// without an allocation for every row, and the parameters of the previous row, which are the same in every row
/// as a rule, so that their text is parsed once. (Every function has its own state, so the parameters of the buffer
/// and of the offset curve, which have different sets of names, are not mixed.)
class BufferState final : public GeometryFunctionState
{
public:
    using Parse = void (*)(std::string_view, Geo::BufferParameters &);

    Geo::BufferEngine engine;

    const Geo::BufferParameters & parameters(std::string_view text, Parse parse)
    {
        if (!has_parameters || !Geo::equalsWithInterrupt(parameters_text, text))
        {
            /// The parameters are remembered only if they are correct: a wrong text throws for every row.
            has_parameters = false;
            Geo::BufferParameters parsed;
            parse(text, parsed);
            parsed_parameters = parsed;
            parameters_text = text;
            has_parameters = true;
        }
        return parsed_parameters;
    }

private:
    String parameters_text;
    Geo::BufferParameters parsed_parameters;
    bool has_parameters = false;
};

void bufferCartesian(const GeometryView & geometry, Float64 distance, BufferState & state, Geo::Geometry & result)
{
    state.engine.buffer(geometry, distance, Geo::BufferParameters{}, result);
}

void bufferCartesianWithSegments(
    const GeometryView & geometry, Float64 distance, Int64 quad_segs, BufferState & state, Geo::Geometry & result)
{
    Geo::BufferParameters parameters;
    /// PostGIS takes a 32-bit integer.
    parameters.quad_segs = std::clamp<Int64>(quad_segs, std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max());
    state.engine.buffer(geometry, distance, parameters, result);
}

void bufferCartesianWithParameters(
    const GeometryView & geometry, Float64 distance, std::string_view parameters, BufferState & state, Geo::Geometry & result)
{
    /// As in PostGIS, the parameters of the buffer of an empty geometry are not looked at.
    if (Geo::isEmpty(geometry))
    {
        result.clear(Geo::GeometryType::Polygon);
        return;
    }
    state.engine.buffer(geometry, distance, state.parameters(parameters, Geo::parseBufferParameters), result);
}

/// The offset curve of a geometry that can be a collection. As a geometry, a collection is returned as it is if it has
/// no points or if the distance is zero, whatever its members are. Otherwise its members are lines, and they are
/// the lines of one `MultiLineString`, as in PostGIS; a member of another kind, also an empty one, is an exception
/// there as well.
void offsetCurveOfCollection(
    const Geo::CollectionView & geometry, Float64 distance, const Geo::BufferParameters & parameters, BufferState & state,
    Geo::GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        state.engine.offsetCurve(geometry.members.front(), distance, parameters, result.startGeometry());
        return;
    }

    if (distance == 0.0 || geometry.empty())
    {
        result.startCollection();
        for (const GeometryView & member : geometry.members)
        {
            Geo::checkInterrupt();
            result.addMember(member.type).assign(member);
        }
        return;
    }

    for (const GeometryView & member : geometry.members)
    {
        Geo::checkInterrupt();
        if (member.dimension != Geo::Dimension::Linear)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The offset curve is defined for lines only");
    }

    Geo::Geometry lines;
    Geo::Vector<Geo::Part> parts;
    Geo::membersOfOneDimension(geometry.members, lines);
    state.engine.offsetCurve(lines.view(parts), distance, parameters, result.startGeometry());
}

void offsetCurveCartesian(const Geo::CollectionView & geometry, Float64 distance, BufferState & state, Geo::GeometryOrCollection & result)
{
    offsetCurveOfCollection(geometry, distance, Geo::BufferParameters{}, state, result);
}

void offsetCurveCartesianWithParameters(
    const Geo::CollectionView & geometry, Float64 distance, std::string_view parameters, BufferState & state,
    Geo::GeometryOrCollection & result)
{
    /// As in PostGIS, the parameters are not looked at if the geometry is returned as it is: an empty one, and any
    /// geometry for a zero distance.
    if (distance == 0.0 || geometry.empty())
    {
        offsetCurveOfCollection(geometry, distance, Geo::BufferParameters{}, state, result);
        return;
    }
    offsetCurveOfCollection(geometry, distance, state.parameters(parameters, Geo::parseOffsetCurveParameters), state, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsBuffer)
{
    registerGeometryFunction<&bufferCartesian, &bufferCartesianWithSegments, &bufferCartesianWithParameters>(
        factory,
        "bufferCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the area of all points that are not farther from the geometry than the distance, as a polygon, the same as `ST_Buffer` of PostGIS for the `geometry` type. The coordinates are on a plane, and the distance is in the units of the coordinates.

A positive distance grows the geometry: a point becomes a circle, a line becomes a band around it, a polygon gets wider. A negative distance shrinks a polygon, down to an empty polygon if nothing of it is farther from its boundary than the distance. A zero distance returns the area of a polygon as a valid geometry, which is a common way to repair a polygon that is not valid. A point and a line have no area, so a zero or a negative distance gives an empty polygon for them.

A circle is drawn as a polygon. The third argument, if it is an integer, is the number of segments in a quarter of a circle; the default is 8, and a number less than 1 is 1.

The third argument, if it is a string, is a list of parameters of the form `name=value`, separated by spaces:
- `quad_segs=N`: the number of segments in a quarter of a circle (the default is 8).
- `endcap=round|flat|square`: the shape of the buffer at the ends of a line. `round` (the default) is a half of a circle around the end, `flat` ends the buffer at the end of the line, `square` ends it at the distance behind the end of the line. `butt` is another name of `flat`.
- `join=round|mitre|bevel`: the shape of the buffer at the corners. `round` (the default) is an arc of a circle around the vertex, `mitre` continues the sides until they meet, `bevel` cuts the corner by a straight line. `miter` is another name of `mitre`.
- `mitre_limit=X` (or `miter_limit=X`): for `join=mitre`, a corner whose tip would be farther from the vertex than `X` distances is cut (the default is 5).
- `side=both|left|right`: `left` and `right` build the buffer of a line on one side of it only, looking along the line from its first point to its last point, and the ends are flat. `side=right` also changes the sign of the distance, and for a polygon this is the only thing the side does: `side=left` grows a polygon by a positive distance and `side=right` shrinks it.

The names and the values are in lower case. A number is read as far as it is a number, and it is zero if there is no number, like in PostGIS: `quad_segs=abc` is `quad_segs=0`.

The buffer on one side of a line is the area between the line and the line that is moved aside by the distance. If the line together with the boundary of this area bounds several pieces (the line crosses the area, or the area has holes), the largest of the pieces is returned: for a line that goes around a place it is the band along the line or the place that the band encloses, whichever is larger. The elements of a multi-geometry are processed one by one and the results are united (in rare cases the union of several elements is returned as a `MultiPolygon` of one polygon). This is what PostGIS does.

The result is a `Polygon`, or a `MultiPolygon` if the buffer is several polygons; it is an empty `Polygon` for an empty geometry and when nothing is left. The polygons are valid, the exterior rings are clockwise and the holes are counterclockwise. The points, their order and the first point of every ring are the ones of PostGIS, and the coordinates are equal to the ones of PostGIS as far as the mathematical functions of the two systems return the same values.

The differences from PostGIS:
- For the buffer on one side of a multi-geometry whose result is empty, PostGIS returns `GEOMETRYCOLLECTION EMPTY`, and this function returns `POLYGON EMPTY`.
- For the buffer on one side of some lines that cross themselves PostGIS fails with the error `TopologyException`. This function returns a result.
- In rare cases, for lines that pass along themselves or nearly so, the coordinates differ in the last digits, a ring begins with another point, or a point that is very close to another one is present in one of the results only.
- A coordinate or a distance that is NaN or infinite is an exception (an empty geometry gives an empty polygon with any distance, as in PostGIS), and so is a distance that is so large that the coordinates of the buffer are not finite.
- A number of segments in a quarter of a circle that is so large that the points of the circle cannot be told apart at these coordinates is an exception.
)",
            "bufferCartesian(geometry, distance[, quad_segs | parameters])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"distance", "The distance, in the units of the coordinates. Can be negative or zero.", {"Float64"}},
             {"quad_segs", "Optional. The number of segments in a quarter of a circle. The default is 8.", {"Int64"}},
             {"parameters",
              "Optional, in place of `quad_segs`. Parameters of the form `name=value` separated by spaces: `quad_segs`, `endcap`, "
              "`join`, `mitre_limit`, `side`.",
              {"String"}}},
            {"The buffer: a `Polygon` or a `MultiPolygon`.", {"Geometry"}},
            {{"A point: a circle of two segments in a quarter",
              "SELECT ST_AsText(bufferCartesian('POINT(1 2)', 1, 2), 3)",
              "POLYGON((2 2,1.707 1.293,1 1,0.293 1.293,0 2,0.293 2.707,1 3,1.707 2.707,2 2))"},
             {"A line with flat and with square ends",
              "SELECT ST_AsText(bufferCartesian('LINESTRING(0 0,10 0)', 1, 'endcap=flat')), "
              "ST_AsText(bufferCartesian('LINESTRING(0 0,10 0)', 1, 'endcap=square'))",
              "POLYGON((10 1,10 -1,0 -1,0 1,10 1))\tPOLYGON((10 1,11 1,11 -1,0 -1,-1 -1,-1 1,10 1))"},
             {"A polygon with sharp and with cut corners",
              "SELECT ST_AsText(bufferCartesian('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=mitre')), "
              "ST_AsText(bufferCartesian('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=bevel'))",
              "POLYGON((-1 -1,-1 11,11 11,11 -1,-1 -1))\tPOLYGON((-1 0,-1 10,0 11,10 11,11 10,11 0,10 -1,0 -1,-1 0))"},
             {"A negative distance",
              "SELECT ST_AsText(bufferCartesian('POLYGON((0 0,10 0,10 10,0 10,0 0))', -1)), "
              "ST_AsText(bufferCartesian('POLYGON((0 0,10 0,10 10,0 10,0 0))', -6))",
              "POLYGON((1 1,1 9,9 9,9 1,1 1))\tPOLYGON EMPTY"},
             {"A zero distance repairs a polygon whose ring crosses itself",
              "SELECT ST_AsText(bufferCartesian('POLYGON((0 0,10 10,10 0,0 10,0 0))', 0))",
              "POLYGON((5 5,10 10,10 0,5 5))"},
             {"One side of a line",
              "SELECT ST_AsText(bufferCartesian('LINESTRING(0 0,10 0)', 1, 'side=left')), "
              "ST_AsText(bufferCartesian('LINESTRING(0 0,10 0)', 1, 'side=right'))",
              "POLYGON((10 0,0 0,0 1,10 1,10 0))\tPOLYGON((0 0,10 0,10 -1,0 -1,0 0))"},
             {"Several polygons",
              "SELECT ST_AsText(bufferCartesian('MULTIPOINT((0 0),(10 0))', 1, 1), 3)",
              "MULTIPOLYGON(((11 0,10 -1,9 0,10 1,11 0)),((1 0,0 -1,-1 0,0 1,1 0)))"}}),
        withCollections({}, GeometryCollectionPolicy::UnionOfEach));
    registerPostGISAliases(factory, "bufferCartesian", {"ST_Buffer"});

    registerGeometryFunction<&offsetCurveCartesian, &offsetCurveCartesianWithParameters>(
        factory,
        "offsetCurveCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the line that goes along a line at the distance from it, the same as `ST_OffsetCurve` of PostGIS. The line is on the left of the argument, looking from its first point to its last point, for a positive distance, and on the right for a negative one; it has the direction of the argument. A zero distance returns the line itself.

The result is the part of the boundary of the buffer of the line that is on that side, so it never comes nearer to the line than the distance. Where the line turns sharply, comes near itself or crosses itself, the offset line is cut, and the result is the pieces: a `MultiLineString`, with the pieces in the order they follow each other along the line. If nothing is left (the distance is larger than the place that the line goes around), the result is an empty line. For a `MultiLineString` the result is the pieces of all its lines.

The optional string is a list of parameters of the form `name=value`, separated by spaces:
- `quad_segs=N`: the number of segments in a quarter of a circle at the round corners. The default is 8, and a number less than 8 is 8.
- `join=round|mitre|bevel`: the shape of the corners. `round` (the default) is an arc of a circle around the vertex, `mitre` continues the sides until they meet, `bevel` cuts the corner by a straight line. `miter` is another name of `mitre`.
- `mitre_limit=X` (or `miter_limit=X`): for `join=mitre`, a corner whose tip would be farther from the vertex than `X` distances is cut (the default is 5).

The names and the values are in lower case. The parameters `endcap` and `side` of `bufferCartesian` are not accepted.

The argument is a `LineString` or a `MultiLineString`. A collection of lines is taken as the `MultiLineString` of them; a collection of any geometries is returned as it is if it is empty or the distance is zero, as a geometry is. A geometry of another type is an exception, unless it is returned as it is: an empty geometry of any type, and any geometry if the distance is zero, like in PostGIS. A distance that is NaN or infinite, or so large that the coordinates of the result are not finite, is an exception.

In rare cases, for lines that pass along themselves or nearly so, the coordinates differ from the ones of PostGIS in the last digits, or the line is cut into pieces at other points.
)",
            "offsetCurveCartesian(line, distance[, parameters])",
            {{"line", "A `LineString` or a `MultiLineString`.", {"Geometry", "String"}},
             {"distance", "The distance, in the units of the coordinates: positive for the left side, negative for the right side.",
              {"Float64"}},
             {"parameters",
              "Optional. Parameters of the form `name=value` separated by spaces: `quad_segs`, `join`, `mitre_limit`.",
              {"String"}}},
            {"The offset line: a `LineString` or a `MultiLineString`.", {"Geometry"}},
            {{"The left and the right side",
              "SELECT ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre')), "
              "ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 10)', -1, 'join=mitre'))",
              "LINESTRING(0 1,9 1,9 10)\tLINESTRING(0 -1,11 -1,11 10)"},
             {"A cut corner",
              "SELECT ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 10)', -1, 'join=bevel'))",
              "LINESTRING(0 -1,10 -1,11 0,11 10)"},
             {"A line that crosses itself: the offset line is in pieces",
              "SELECT ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1, 'join=mitre'))",
              "MULTILINESTRING((0 1,4 1),(6 1,9 1,9 4,6 4,6 1),(6 -1,6 -5))"},
             {"A closed line, and a distance that is too large for it",
              "SELECT ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 1)), "
              "ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 6))",
              "LINESTRING(1 1,9 1,9 9,1 9,1 1)\tLINESTRING EMPTY"},
             {"The lines of a multi-line",
              "SELECT ST_AsText(offsetCurveCartesian('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 1))",
              "MULTILINESTRING((0 1,10 1),(0 6,9 6,9 9))"}}),
        withCollectionOnlyForCollections({}));
    registerPostGISAliases(factory, "offsetCurveCartesian", {"ST_OffsetCurve"});
}

}
