#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/MakeValid.h>

namespace DB
{

namespace
{

/// The work memory of the repair, so that a column of small geometries is processed without an allocation for every row,
/// and the parameters of the previous row, which are the same in every row as a rule, so that they are parsed once.
class MakeValidState final : public GeometryFunctionState
{
public:
    Geo::MakeValidWorkspace workspace;
    String parameters;
    Geo::MakeValidOptions options;
    bool has_options = false;
};

void makeValid(const Geo::GeometryView & geometry, MakeValidState & state, Geo::Geometry & result)
{
    state.workspace.makeValid(geometry, Geo::MakeValidOptions{}, result);
}

void makeValidWithParameters(
    const Geo::GeometryView & geometry, std::string_view parameters, MakeValidState & state, Geo::Geometry & result)
{
    if (!state.has_options || !Geo::equalsWithInterrupt(state.parameters, parameters))
    {
        /// The parameters are remembered only if they are correct: a wrong string throws for every row.
        state.has_options = false;
        state.options = Geo::parseMakeValidOptions(parameters);
        state.parameters = parameters;
        state.has_options = true;
    }
    state.workspace.makeValid(geometry, state.options, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsMakeValid)
{
    /// The function repairs the geometry as it is stored: it closes a ring that is not closed and removes
    /// the points with a NaN or an infinite coordinate itself.
    GeometryFunctionOptions as_stored;
    as_stored.correction = RingCorrection::None;
    as_stored.check_finite = false;

    registerGeometryFunction<&makeValid, &makeValidWithParameters>(
        factory,
        "makeValid",
        geometryFunctionDocumentation(
            R"(
Returns a valid geometry that is made of an invalid one without losing its vertices where possible, the same as `ST_MakeValid` of PostGIS.

A geometry is valid as `geometryIsValid` defines it. A polygon is not valid if a ring of it crosses itself, touches itself or has no area, if a hole is outside of the exterior ring, crosses it or overlaps another hole; a multi-polygon is not valid also if its polygons overlap; a line is not valid if it has no two different points.

The optional string of parameters has the form `name=value`, several of them are separated by spaces, like `method=structure keepcollapsed=true`. The names and the values are in any letter case.

`method=linework` (the default) takes all rings as lines, cuts them at the points where they meet, and builds the areas that these lines bound. The outline of all lines bounds the area; the lines that are left inside of it bound what is taken out of it; the lines that are left inside of that bound what is put back, and so on. For two rings that cross, a place that is inside one of them is in the result, and a place that is inside both is not: the common part of two overlapping polygons of a multi-polygon becomes a hole, and a hole that is partly outside of its polygon becomes an area there. The lines inside of the outline that bound nothing without it change nothing: of four squares that overlap as a grid of two by two, only the common part of all four becomes a hole. A ring that is repeated counts once. A geometry that is valid is returned as it is. A line that is not valid is a line of one point, which becomes a point; the other lines of such a multi-line are cut at the points where they cross themselves.

`method=structure` keeps the meaning of the rings. Every ring is made valid alone, and the result is everything that the ring goes around. Then the holes are subtracted from the exterior ring, a hole that is outside of the exterior ring becomes a polygon, and the polygons of a multi-polygon are united. This method processes valid geometries too: the points that repeat the previous one are removed, the exterior rings become clockwise and the holes counterclockwise.

`keepcollapsed=true` (for `method=structure`; the default is `false`) keeps what has collapsed: a polygon without an area is returned as the line of its exterior ring or as a point, a line of one point as a point. By default they are removed, so the result can be an empty geometry.

The result is the parts of the highest dimension. A ring that bounds no area, such as a spike, gives a line, and a ring of one point gives a point; they are returned only if nothing of a higher dimension is there: polygons if the result has an area, otherwise lines, otherwise points. PostGIS returns all of them in a `GEOMETRYCOLLECTION`, so the result is `ST_CollectionExtract(ST_MakeValid(geometry), 3)` of PostGIS for a geometry that keeps an area.

The type of the result: a multi-geometry stays a multi-geometry, a single one becomes a multi-geometry if it gives several parts. An empty geometry gives an empty geometry.

The geometry is taken as it is stored. A ring whose last point is not its first point is closed. The points with a NaN or an infinite coordinate are removed. Rings and lines without points are skipped.

The other differences from PostGIS:
- With `method=structure`, a ring that passes along the same segment twice in one direction gives two polygons with a common edge in PostGIS, which is not valid; this function returns their union.
- With `method=linework`, PostGIS returns `NULL` for a polygon or a multi-polygon whose first ring is one point that is not on the other rings; this function returns the area of the other rings.
- In rare cases the same result has another order of the polygons or another first point of a ring, or the coordinates of the points where the rings cross differ in the last digits.
)",
            "makeValid(geometry[, parameters])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"parameters",
              "Optional. `method=linework` (the default) or `method=structure`, and `keepcollapsed=true` or `keepcollapsed=false` "
              "(the default) for `method=structure`, separated by spaces.",
              {"String"}}},
            {"The valid geometry.", {"Geometry"}},
            {{"A ring that crosses itself",
              "SELECT ST_AsText(makeValid('POLYGON((0 0,2 2,2 0,0 2,0 0))'))",
              "MULTIPOLYGON(((1 1,0 0,0 2,1 1)),((1 1,2 2,2 0,1 1)))"},
             {"A hole that is partly outside of the polygon, by the lines of the rings",
              "SELECT ST_AsText(makeValid('POLYGON((0 0,4 0,4 4,0 4,0 0),(2 1,6 1,6 3,2 3,2 1))'))",
              "MULTIPOLYGON(((4 1,4 0,0 0,0 4,4 4,4 3,2 3,2 1,4 1)),((4 3,6 3,6 1,4 1,4 3)))"},
             {"The same hole, by the meaning of the rings",
              "SELECT ST_AsText(makeValid('POLYGON((0 0,4 0,4 4,0 4,0 0),(2 1,6 1,6 3,2 3,2 1))', 'method=structure'))",
              "POLYGON((0 0,0 4,4 4,4 3,2 3,2 1,4 1,4 0,0 0))"},
             {"Polygons that overlap, by the lines of the rings",
              "SELECT ST_AsText(makeValid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))'))",
              "MULTIPOLYGON(((4 2,4 0,0 0,0 4,2 4,2 2,4 2)),((2 4,2 6,6 6,6 2,4 2,4 4,2 4)))"},
             {"The same polygons, by the meaning of the rings",
              "SELECT ST_AsText(makeValid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))', 'method=structure'))",
              "MULTIPOLYGON(((0 0,0 4,2 4,2 6,6 6,6 2,4 2,4 0,0 0)))"},
             {"A polygon without an area",
              "SELECT ST_AsText(makeValid('POLYGON((0 0,1 1,2 2,0 0))', 'method=structure')), "
              "ST_AsText(makeValid('POLYGON((0 0,1 1,2 2,0 0))', 'method=structure keepcollapsed=true'))",
              "POLYGON EMPTY\tLINESTRING(0 0,1 1,2 2,0 0)"}}),
        withCollections(as_stored, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "makeValid", {"ST_MakeValid"});
}

}
