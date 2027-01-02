#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Noding.h>
#include <Common/Geometry/Polygonize.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/Geometry/TopologySplit.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace
{

using Geo::CollectionView;
using Geo::GeometryView;

/// What the set operations keep between the rows: the memory of the overlay, so that a column of small geometries
/// is processed without an allocation for every row.
class OverlayState : public GeometryFunctionState
{
public:
    Geo::OverlayEngine engine;
    /// The geometries of an array as the arguments of the union.
    Geo::Vector<CollectionView> array_elements;

    std::span<const CollectionView> elementsOf(std::span<const GeometryView> geometries)
    {
        array_elements.clear();
        for (const GeometryView & geometry : geometries)
        {
            Geo::checkInterrupt();
            Geo::pushBackWithInterrupt(array_elements, CollectionView{std::span<const GeometryView>(&geometry, 1), false});
        }
        return std::span<const CollectionView>(array_elements.data(), array_elements.size());
    }
};

/// The envelope of a geometry, for the intersection with a geometry that is the same in every row.
struct Envelope
{
    Float64 min_x = 0;
    Float64 min_y = 0;
    Float64 max_x = 0;
    Float64 max_y = 0;
    /// The geometry has points and all its coordinates are finite: the other fields are filled only then.
    bool is_usable = false;

    [[nodiscard]] Float64 magnitude() const { return std::max({std::abs(min_x), std::abs(max_x), std::abs(min_y), std::abs(max_y)}); }

    [[nodiscard]] bool isApartFrom(const Envelope & other) const
    {
        return other.min_x > max_x || other.max_x < min_x || other.min_y > max_y || other.max_y < min_y;
    }
};

Envelope envelopeOf(const GeometryView & geometry)
{
    Envelope res;
    bool has_points = false;
    bool all_finite = true;
    for (const Geo::Part & part : geometry.parts)
    {
        /// A geometry can have millions of parts, and a part millions of points.
        Geo::checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            Geo::checkInterruptAtStep(i);
            const Geo::Point & point = part.data[i];
            all_finite &= std::isfinite(point.x) && std::isfinite(point.y);
            if (!has_points)
            {
                res.min_x = res.max_x = point.x;
                res.min_y = res.max_y = point.y;
                has_points = true;
                continue;
            }
            res.min_x = std::min(res.min_x, point.x);
            res.min_y = std::min(res.min_y, point.y);
            res.max_x = std::max(res.max_x, point.x);
            res.max_y = std::max(res.max_y, point.y);
        }
    }
    res.is_usable = has_points && all_finite;
    return res;
}

/** The intersection with a geometry that is the same in every row, as in `ST_Intersection('POLYGON(...)', geometry)`,
  * which clips many geometries by one area. The envelope of the constant is found once for a block, and a row whose
  * envelope is apart from it gets its empty result without the overlay, which would look at every point of the constant
  * to find the same.
  *
  * The result is the one of the overlay in every bit, so the rows that it treats in another way go to it:
  * an empty geometry (the type of the result follows the empty argument), a coordinate that is not finite (an exception),
  * coordinates of extreme magnitudes (they are scaled, which can make two different numbers one).
  */
class IntersectionState final : public OverlayState
{
public:
    void beginBlock(const GeometryFunctionBlock & block) override
    {
        constant_position = no_constant;
        for (size_t position = 0; position < 2 && position < block.constant_geometries.size(); ++position)
        {
            if (block.constant_geometries[position])
            {
                constant_envelope = envelopeOf(*block.constant_geometries[position]);
                constant_position = position;
                break;
            }
        }
    }

    /// The geometries of a row are apart, and `result` is their intersection.
    [[nodiscard]] bool intersectIfApart(const GeometryView & a, const GeometryView & b, Geo::Geometry & result) const
    {
        if (constant_position == no_constant || !constant_envelope.is_usable)
            return false;

        const Envelope envelope = envelopeOf(constant_position == 0 ? b : a);
        if (!envelope.is_usable || !envelope.isApartFrom(constant_envelope)
            || Geo::TopologyDetail::extremeShift(std::max(envelope.magnitude(), constant_envelope.magnitude())) != 0)
            return false;

        /// An empty geometry of the lower dimension of the two.
        switch (std::min(a.dimension, b.dimension))
        {
            case Geo::Dimension::Pointlike:
                result.clear(GeometryKind::Point);
                break;
            case Geo::Dimension::Linear:
                result.clear(GeometryKind::LineString);
                break;
            case Geo::Dimension::Areal:
                result.clear(GeometryKind::Polygon);
                break;
        }
        return true;
    }

private:
    static constexpr size_t no_constant = 2;

    /// The position of the argument that is the same in every row of the block.
    size_t constant_position = no_constant;
    Envelope constant_envelope;
};

/// The set operations take collections and return one where the result has parts of different dimensions.

void intersection(const CollectionView & a, const CollectionView & b, IntersectionState & state, Geo::GeometryOrCollection & result)
{
    if (!a.is_collection && !b.is_collection && state.intersectIfApart(a.members[0], b.members[0], result.startGeometry()))
        return;
    state.engine.overlay(a, b, Geo::OverlayOperation::Intersection, 0, result);
}

void intersectionOnGrid(
    const CollectionView & a, const CollectionView & b, Float64 grid_size, IntersectionState & state, Geo::GeometryOrCollection & result)
{
    /// Without a grid (a NaN is not a size: the overlay throws).
    if (grid_size <= 0 && !a.is_collection && !b.is_collection
        && state.intersectIfApart(a.members[0], b.members[0], result.startGeometry()))
        return;
    state.engine.overlay(a, b, Geo::OverlayOperation::Intersection, grid_size, result);
}

template <Geo::OverlayOperation operation>
void overlay(const CollectionView & a, const CollectionView & b, OverlayState & state, Geo::GeometryOrCollection & result)
{
    state.engine.overlay(a, b, operation, 0, result);
}

template <Geo::OverlayOperation operation>
void overlayOnGrid(
    const CollectionView & a, const CollectionView & b, Float64 grid_size, OverlayState & state, Geo::GeometryOrCollection & result)
{
    state.engine.overlay(a, b, operation, grid_size, result);
}

/// PostGIS returns NULL for an array without geometries: an empty one, or one of NULLs only.
bool unionOfArray(std::span<const GeometryView> geometries, OverlayState & state, Geo::GeometryOrCollection & result)
{
    if (geometries.empty())
        return false;
    state.engine.unionAll(state.elementsOf(geometries), 0, result);
    return true;
}

bool unionOfArrayOnGrid(
    std::span<const GeometryView> geometries, Float64 grid_size, OverlayState & state, Geo::GeometryOrCollection & result)
{
    if (geometries.empty())
        return false;
    state.engine.unionAll(state.elementsOf(geometries), grid_size, result);
    return true;
}

void unaryUnion(const CollectionView & geometry, OverlayState & state, Geo::GeometryOrCollection & result)
{
    state.engine.unaryUnion(geometry, 0, result);
}

void unaryUnionOnGrid(const CollectionView & geometry, Float64 grid_size, OverlayState & state, Geo::GeometryOrCollection & result)
{
    state.engine.unaryUnion(geometry, grid_size, result);
}

void reducePrecision(const GeometryView & geometry, Float64 grid_size, OverlayState & state, Geo::Geometry & result)
{
    state.engine.reducePrecision(geometry, grid_size, result);
}

class NodingState final : public GeometryFunctionState
{
public:
    Geo::LineNodingWorkspace workspace;
};

void nodeLines(const GeometryView & geometry, NodingState & state, Geo::Geometry & result)
{
    state.workspace.node(geometry, result);
}

class PolygonizeState final : public GeometryFunctionState
{
public:
    Geo::PolygonizeWorkspace workspace;
    /// For the union of the faces of `buildArea`.
    Geo::OverlayEngine engine;
};

void polygonize(std::span<const GeometryView> geometries, PolygonizeState & state, Geo::Vector<Geo::Geometry> & result)
{
    state.workspace.polygonize(geometries, result);
}

/// PostGIS returns NULL if the lines of the geometry bound nothing, and an empty polygon for an empty geometry.
bool buildArea(const GeometryView & geometry, PolygonizeState & state, Geo::Geometry & result)
{
    state.workspace.buildArea(state.engine, geometry, result);
    return !result.empty() || Geo::isEmpty(geometry);
}

class SplitState final : public GeometryFunctionState
{
public:
    Geo::TopologySplitter splitter;
    Geo::OverlayEngine engine;
};

void split(const GeometryView & input, const GeometryView & blade, SplitState & state, Geo::Vector<Geo::Geometry> & result)
{
    state.splitter.split(state.engine, input, blade, result);
}

void sharedPaths(const GeometryView & a, const GeometryView & b, SplitState & state, Geo::Vector<Geo::Geometry> & result)
{
    state.splitter.sharedPaths(state.engine, a, b, result);
}

/// What the descriptions of the set operations have in common.

constexpr std::string_view grid_description = R"(
With the optional `grid_size`, if it is positive, the operation is computed on a precision grid: all coordinates of the result are multiples of `grid_size`, and the parts that are thinner than a cell of the grid disappear. Zero or a negative number is full precision.
)";

constexpr std::string_view overlay_description = R"(
The polygons are expected to be valid, as `geometryIsValid` defines it; for polygons that are not valid the result is either some geometry or an exception that says what is wrong (`BAD_ARGUMENTS`). Lines can cross themselves. The rings can have any direction, and a ring whose last point is not its first point is taken as closed. A coordinate that is NaN or infinite is an exception (`BAD_ARGUMENTS`). In the result the rings are closed, the exterior rings are clockwise and the holes are counterclockwise.

The functions `polygonsIntersectionCartesian`, `polygonsUnionCartesian`, `polygonsSymDifferenceCartesian` and the like take polygons only and return a `MultiPolygon` that is computed by another algorithm: they give no lines and points, have no precision grid, and their results differ from PostGIS in the order of the points and for polygons that touch. This function takes geometries of all types and returns the results of PostGIS.

The result is computed in floating point and then checked: the lines of the result must not cross, and its area must be possible for the operation. If the check fails, the operation is repeated with the lines snapped to each other with a tolerance that grows from 1e-12 of the largest coordinate, and at last on a grid of 14 significant digits, so edges that nearly coincide give neither a wrong result nor an endless calculation.

The time is O((n + k) log n) and the memory is O(n + k) for n points of the geometries and k points where their lines meet. The lines of the arguments, cut where they meet, can have up to 2^31 points (`TOO_LARGE_ARRAY_SIZE`). On a precision grid, many long lines that are nearer to each other than a cell of the grid get a node at every vertex nearby; if it makes more than 16 million nodes, it is `TOO_LARGE_ARRAY_SIZE`.
)";

String describeOverlay(std::string_view description, std::string_view differences)
{
    String res(description);
    res += grid_description;
    res += overlay_description;
    res += differences;
    return res;
}

}

REGISTER_FUNCTION(GeometryFunctionsTopology)
{
    /// The rings are closed, so that an argument that is returned as it is (a union with an empty geometry) has closed
    /// rings as every other result; their direction does not matter. The functions check the coordinates themselves.
    GeometryFunctionOptions options;
    options.correction = RingCorrection::Close;
    options.check_finite = false;

    registerGeometryFunction<&intersection, &intersectionOnGrid>(
        factory,
        "intersectionCartesian",
        geometryFunctionDocumentation(
            describeOverlay(
                R"(
Returns the common part of two geometries on the plane, the same as `ST_Intersection` of PostGIS.

The geometries are of any types, also of different ones: points, lines and polygons. The result is what they have in common: two polygons that overlap give a `Polygon` or a `MultiPolygon`, a line and a polygon give the part of the line that is in the polygon, two lines that cross give a `Point` or a `MultiPoint`, two lines with a common piece give a `LineString` or a `MultiLineString`, polygons that only touch give the line or the point where they touch. The elements of the result, their rings and their points are in the order of PostGIS, and the coordinates are the same numbers.

If the geometries have no common point, the result is an empty geometry: `POINT EMPTY`, `LINESTRING EMPTY` or `POLYGON EMPTY` by the lower of the dimensions of the arguments. If an argument is empty, the result is the empty geometry of the type of the second argument if that one is empty, and of the first one otherwise.

If one of the arguments is the same geometry in all rows, as in `intersectionCartesian('POLYGON(...)', geometry)`, the rows whose envelope is apart from its envelope are answered without looking at its points.
)",
                R"(
The differences from PostGIS:
- If the intersection has parts of different dimensions, it is a collection of them, as in PostGIS: two polygons that overlap and also touch each other along a line elsewhere give the overlap and the line. The members are the polygons, then the lines, then the points, one by one.
- An argument can be a collection of geometries of different types, which is the union of its members. A collection of points or of lines is the multi-geometry of them. For any other collection the result is put together from the intersections of the polygons, the lines and the points of both arguments: its members are the points, then the lines, then the polygons, and a part that is covered by a part of a higher dimension is left out.
- The points where lines or boundaries only touch each other are returned from the last one to the first one along the first geometry. It is the order of PostGIS in most cases, but not in all of them.
- On a precision grid, a negative coordinate that is rounded to zero is `0` and not `-0`.
)"),
            "intersectionCartesian(geometry1, geometry2[, grid_size])",
            {{"geometry1", "The first geometry.", {"Geometry", "String"}},
             {"geometry2", "The second geometry.", {"Geometry", "String"}},
             {"grid_size", "Optional. The size of a cell of the precision grid; zero or a negative number for full precision.",
              {"(U)Int*", "Float*"}}},
            {"The common part of the geometries.", {"Geometry"}},
            {{"Two polygons",
              "SELECT ST_AsText(intersectionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'))",
              "POLYGON((2 4,4 4,4 2,2 2,2 4))"},
             {"A line clipped by a polygon",
              "SELECT ST_AsText(intersectionCartesian('LINESTRING(-1 1,5 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'))",
              "LINESTRING(0 1,4 1)"},
             {"Polygons that touch along a line",
              "SELECT ST_AsText(intersectionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 1,8 1,8 3,4 3,4 1))'))",
              "LINESTRING(4 1,4 3)"},
             {"Two lines that cross",
              "SELECT ST_AsText(intersectionCartesian('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)'))",
              "POINT(2 2)"},
             {"Nothing in common",
              "SELECT ST_AsText(intersectionCartesian('LINESTRING(0 0,4 4)', 'POLYGON((10 10,11 10,11 11,10 10))'))",
              "LINESTRING EMPTY"},
             {"On a precision grid",
              "SELECT ST_AsText(intersectionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 1))",
              "POLYGON((2 4,4 4,4 2,2 2,2 4))"},
             {"An overlap and a common edge: a collection of both",
              "SELECT ST_AsText(intersectionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', "
              "'MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((4 0,8 0,8 1,4 1,4 0)))'))",
              "GEOMETRYCOLLECTION(POLYGON((2 4,4 4,4 2,2 2,2 4)),LINESTRING(4 0,4 1))"},
             {"A collection and a line",
              "SELECT ST_AsText(intersectionCartesian('GEOMETRYCOLLECTION(POINT(2 0),LINESTRING(0 0,10 0),"
              "POLYGON((0 1,4 1,4 4,0 4,0 1)))', 'LINESTRING(2 -1,2 3)'))",
              "GEOMETRYCOLLECTION(POINT(2 0),LINESTRING(2 1,2 3))"}}),
        options);
    registerPostGISAliases(factory, "intersectionCartesian", {"ST_Intersection"});

    registerGeometryFunction<
        &overlay<Geo::OverlayOperation::Union>, &overlayOnGrid<Geo::OverlayOperation::Union>, &unionOfArray, &unionOfArrayOnGrid>(
        factory,
        "unionCartesian",
        geometryFunctionDocumentation(
            describeOverlay(
                R"(
Returns the union of two geometries, or of all geometries of an array, on the plane, the same as `ST_Union` of PostGIS.

The geometries are of any types. Polygons that overlap or have a common edge become one polygon, lines are cut at the points where they cross and their common pieces are in the result once, and equal points are in the result once. The result is a `Polygon` or a `MultiPolygon`, a `LineString` or a `MultiLineString`, a `Point` or a `MultiPoint`. The elements of the result, their rings and their points are in the order of PostGIS, and the coordinates are the same numbers.

`unionCartesian(geometries)` takes an array: `unionCartesian(groupArray(geometry))` is what `ST_Union` and `ST_MemUnion` do as aggregate functions, and `unionCartesian(groupArray(geometry), grid_size)` is `ST_Union(geometry, grid_size)`. The NULL elements of the array are skipped, and the result is `NULL` if there is no geometry in it. The polygons of the array are united by pairs of neighbours and not one after another, so the union of many small polygons takes O(n log n) time for n points of all of them if they overlap little.

If one of two geometries is empty, the other one is returned as it is. Two geometries whose envelopes are apart are returned as they are, as the elements of one multi-geometry (without a precision grid). A single polygon in an array is returned as it is. An array of empty geometries gives an empty geometry.
)",
                R"(
The differences from PostGIS:
- If the union has parts of different dimensions (a polygon and a line that is not inside of it), it is a collection of them, as in PostGIS: the polygons, then the lines outside of them, then the points outside of both. Two geometries whose envelopes do not intersect are returned as they are, the first one and then the second one.
- An argument, and an element of the array, can be a collection of geometries of different types, which is the union of its members. The members of the union with a collection that has a polygon or members of different dimensions are the points, then the lines, then the polygons; the ones of the union of an array are the points, then the polygons, then the lines.
- On a precision grid, a part of a polygon that collapses into a line is not in the result if the result has an area.
- On a precision grid, a negative coordinate that is rounded to zero is `0` and not `-0`.
- If more than 16 polygons of an array have envelopes with the same center, the polygons of the result and the first points of their rings can be in another order.
)"),
            "unionCartesian(geometry1, geometry2[, grid_size]), unionCartesian(geometries[, grid_size])",
            {{"geometry1", "The first geometry.", {"Geometry", "String"}},
             {"geometry2", "The second geometry.", {"Geometry", "String"}},
             {"geometries", "An array of geometries.", {"Array(Geometry)", "Array(String)"}},
             {"grid_size", "Optional. The size of a cell of the precision grid; zero or a negative number for full precision.",
              {"(U)Int*", "Float*"}}},
            {"The union of the geometries, or `NULL` for an array without geometries.", {"Geometry"}},
            {{"Two polygons",
              "SELECT ST_AsText(unionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'))",
              "POLYGON((4 2,4 0,0 0,0 4,2 4,2 6,6 6,6 2,4 2))"},
             {"Two lines that cross",
              "SELECT ST_AsText(unionCartesian('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)'))",
              "MULTILINESTRING((0 0,2 2),(2 2,4 4),(0 4,2 2),(2 2,4 0))"},
             {"A line inside a polygon",
              "SELECT ST_AsText(unionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,3 3)'))",
              "POLYGON((0 0,0 4,4 4,4 0,0 0))"},
             {"The polygons of an array",
              "SELECT ST_AsText(unionCartesian(['POLYGON((0 0,2 0,2 2,0 2,0 0))', 'POLYGON((2 0,4 0,4 2,2 2,2 0))', "
              "'POLYGON((10 0,12 0,12 2,10 2,10 0))']))",
              "MULTIPOLYGON(((2 0,0 0,0 2,2 2,4 2,4 0,2 0)),((10 0,10 2,12 2,12 0,10 0)))"},
             {"As an aggregate function",
              "SELECT ST_AsText(unionCartesian(groupArray(g))) FROM (SELECT arrayJoin(['POLYGON((0 0,4 0,4 4,0 4,0 0))', "
              "'POLYGON((2 2,6 2,6 6,2 6,2 2))']) AS g)",
              "POLYGON((4 2,4 0,0 0,0 4,2 4,2 6,6 6,6 2,4 2))"},
             {"On a precision grid",
              "SELECT ST_AsText(unionCartesian('POLYGON((0.2 0.2,4 0,4 4,0 4,0.2 0.2))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 1))",
              "POLYGON((4 2,4 0,0 0,0 4,2 4,2 6,6 6,6 2,4 2))"},
             {"A polygon and a line that leaves it: a collection",
              "SELECT ST_AsText(unionCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(2 2,6 2)'))",
              "GEOMETRYCOLLECTION(POLYGON((4 2,4 0,0 0,0 4,4 4,4 2)),LINESTRING(4 2,6 2))"}}),
        withCollectionsInArraysAsMembers(options));
    registerPostGISAliases(factory, "unionCartesian", {"ST_Union", "ST_MemUnion"});

    registerGeometryFunction<&overlay<Geo::OverlayOperation::Difference>, &overlayOnGrid<Geo::OverlayOperation::Difference>>(
        factory,
        "differenceCartesian",
        geometryFunctionDocumentation(
            describeOverlay(
                R"(
Returns the part of the first geometry that is not in the second one, on the plane, the same as `ST_Difference` of PostGIS.

The geometries are of any types, also of different ones. The result has the dimension of the first geometry: a polygon without the part that another polygon covers, a line without its pieces that are in a polygon or on another line, points without the ones that are on the second geometry. A geometry of a lower dimension takes nothing away from the first one, but the points where a line crosses the boundary of a polygon become vertices of the polygon. The elements of the result, their rings and their points are in the order of PostGIS, and the coordinates are the same numbers.

If nothing is left, the result is an empty geometry: `POINT EMPTY`, `LINESTRING EMPTY` or `POLYGON EMPTY` by the dimension of the first geometry. If one of the geometries is empty, the first one is returned as it is.
)",
                R"(
The differences from PostGIS:
- On a precision grid, a part of a polygon that collapses into a line is returned as a line, in a collection with the area if the result has one, as in PostGIS.
- An argument can be a collection of geometries of different types, which is the union of its members: the result is what is left of the polygons, the lines and the points of the first argument, in a collection (the points, the lines, the polygons) if it has parts of different dimensions.
- On a precision grid, a negative coordinate that is rounded to zero is `0` and not `-0`.
)"),
            "differenceCartesian(geometry1, geometry2[, grid_size])",
            {{"geometry1", "The geometry to take a part away from.", {"Geometry", "String"}},
             {"geometry2", "The geometry whose points are taken away.", {"Geometry", "String"}},
             {"grid_size", "Optional. The size of a cell of the precision grid; zero or a negative number for full precision.",
              {"(U)Int*", "Float*"}}},
            {"The part of the first geometry that is not in the second one.", {"Geometry"}},
            {{"Two polygons",
              "SELECT ST_AsText(differenceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'))",
              "POLYGON((4 2,4 0,0 0,0 4,2 4,2 2,4 2))"},
             {"A line without its part in a polygon",
              "SELECT ST_AsText(differenceCartesian('LINESTRING(-1 1,5 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'))",
              "MULTILINESTRING((-1 1,0 1),(4 1,5 1))"},
             {"A line takes nothing away from a polygon",
              "SELECT ST_AsText(differenceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(-1 1,5 1)'))",
              "POLYGON((4 1,4 0,0 0,0 1,0 4,4 4,4 1))"},
             {"Nothing is left",
              "SELECT ST_AsText(differenceCartesian('POLYGON((1 1,2 1,2 2,1 2,1 1))', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'))",
              "POLYGON EMPTY"},
             {"Points",
              "SELECT ST_AsText(differenceCartesian('MULTIPOINT((0 0),(1 1),(2 2))', 'POINT(1 1)'))",
              "MULTIPOINT((0 0),(2 2))"}}),
        options);
    registerPostGISAliases(factory, "differenceCartesian", {"ST_Difference"});

    registerGeometryFunction<&overlay<Geo::OverlayOperation::SymDifference>, &overlayOnGrid<Geo::OverlayOperation::SymDifference>>(
        factory,
        "symDifferenceCartesian",
        geometryFunctionDocumentation(
            describeOverlay(
                R"(
Returns the parts of two geometries that are in one of them only, on the plane, the same as `ST_SymDifference` of PostGIS.

The geometries are of any types. The result is the union of the geometries without their common part: a `Polygon` or a `MultiPolygon`, a `LineString` or a `MultiLineString`, a `Point` or a `MultiPoint`. The elements of the result, their rings and their points are in the order of PostGIS, and the coordinates are the same numbers.

If nothing is left, the result is an empty geometry: `POINT EMPTY`, `LINESTRING EMPTY` or `POLYGON EMPTY` by the higher of the dimensions of the arguments. If one of the geometries is empty, the other one is returned as it is. Two geometries whose envelopes are apart are returned as they are, as the elements of one multi-geometry (without a precision grid).
)",
                R"(
The differences from PostGIS:
- If the result has parts of different dimensions (a polygon and the part of a line outside of it), it is a collection of them, as in PostGIS: the polygons, then the lines, then the points.
- An argument can be a collection of geometries of different types, which is the union of its members. The result is symmetric: PostGIS loses the points and the lines of the second argument if an argument is a collection with a polygon or with members of different dimensions.
- On a precision grid, a part of a polygon that collapses into a line is not in the result if the result has an area.
- On a precision grid, a negative coordinate that is rounded to zero is `0` and not `-0`.
)"),
            "symDifferenceCartesian(geometry1, geometry2[, grid_size])",
            {{"geometry1", "The first geometry.", {"Geometry", "String"}},
             {"geometry2", "The second geometry.", {"Geometry", "String"}},
             {"grid_size", "Optional. The size of a cell of the precision grid; zero or a negative number for full precision.",
              {"(U)Int*", "Float*"}}},
            {"The parts of the geometries that are in one of them only.", {"Geometry"}},
            {{"Two polygons",
              "SELECT ST_AsText(symDifferenceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'))",
              "MULTIPOLYGON(((4 2,4 0,0 0,0 4,2 4,2 2,4 2)),((4 2,4 4,2 4,2 6,6 6,6 2,4 2)))"},
             {"Two lines with a common piece",
              "SELECT ST_AsText(symDifferenceCartesian('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)'))",
              "MULTILINESTRING((0 0,2 0),(4 0,6 0))"}}),
        options);
    registerPostGISAliases(factory, "symDifferenceCartesian", {"ST_SymDifference", "ST_SymmetricDifference"});

    registerGeometryFunction<&unaryUnion, &unaryUnionOnGrid>(
        factory,
        "unaryUnionCartesian",
        geometryFunctionDocumentation(
            describeOverlay(
                R"(
Returns the union of the elements of one geometry, on the plane, the same as `ST_UnaryUnion` of PostGIS.

The polygons of a `MultiPolygon` that overlap or have a common edge become one polygon, so it makes a valid geometry of a `MultiPolygon` whose only fault is that its polygons overlap. The lines of a `MultiLineString`, and a `LineString` that crosses itself, are cut at all the points where they cross, and the pieces that are passed several times are in the result once. The points of a `MultiPoint` are returned without repetitions, in the order of their coordinates. The elements of the result, their rings and their points are in the order of PostGIS, and the coordinates are the same numbers.

A single polygon is returned as it is, and an empty geometry gives the empty geometry of its type. The polygons are united by pairs of neighbours and not one after another, so the union of many small polygons takes O(n log n) time for n points of all of them if they overlap little.
)",
                R"(
The differences from PostGIS:
- On a precision grid, a part of a polygon that collapses into a line is not in the result.
- On a precision grid, a negative coordinate that is rounded to zero is `0` and not `-0`.
- If more than 16 polygons have envelopes with the same center, the polygons of the result and the first points of their rings can be in another order.
)"),
            "unaryUnionCartesian(geometry[, grid_size])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"grid_size", "Optional. The size of a cell of the precision grid; zero or a negative number for full precision.",
              {"(U)Int*", "Float*"}}},
            {"The union of the elements of the geometry.", {"Geometry"}},
            {{"Polygons that overlap",
              "SELECT ST_AsText(unaryUnionCartesian('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))'))",
              "POLYGON((4 2,4 0,0 0,0 4,2 4,2 6,6 6,6 2,4 2))"},
             {"Lines that cross",
              "SELECT ST_AsText(unaryUnionCartesian('MULTILINESTRING((0 0,4 4),(0 4,4 0))'))",
              "MULTILINESTRING((0 0,2 2),(2 2,4 4),(0 4,2 2),(2 2,4 0))"},
             {"Repeated points",
              "SELECT ST_AsText(unaryUnionCartesian('MULTIPOINT((2 2),(1 1),(2 2))'))",
              "MULTIPOINT((1 1),(2 2))"},
             {"On a precision grid",
              "SELECT ST_AsText(unaryUnionCartesian('MULTIPOLYGON(((0.2 0.2,4 0,4 4,0 4,0.2 0.2)),((2 2,6 2,6 6,2 6,2 2)))', 1))",
              "POLYGON((4 2,4 0,0 0,0 4,2 4,2 6,6 6,6 2,4 2))"}}),
        options);
    registerPostGISAliases(factory, "unaryUnionCartesian", {"ST_UnaryUnion"});

    registerGeometryFunction<&nodeLines>(
        factory,
        "nodeLines",
        geometryFunctionDocumentation(
            R"(
Returns the lines of a geometry cut at all the points where they meet each other and themselves, the same as `ST_Node` of PostGIS.

The geometry is a `LineString` or a `MultiLineString`; another type is an exception (`BAD_ARGUMENTS`), as in PostGIS. In the result no two lines have a common point other than their ends, so it is the linework that `polygonize` needs. A piece that several lines pass along is in the result once. The pieces are joined back into one line through the points where exactly two of them meet, unless it is an end of a line of the argument: a line that crosses nothing is returned whole. Repeated points are removed.

The result is a `MultiLineString`, or a `LineString` if it is one line, and the empty geometry of the type of the argument for an empty one. The lines and their directions are in the order of PostGIS, and the coordinates are the same numbers.

The lines are cut in floating point, and the cutting is repeated while the result has lines that cross, as the calculated points of intersection are not exactly on both lines. If it does not come to an end in five passes, the lines are cut on a grid of 14 significant digits, where PostGIS reports an error. A coordinate that is NaN or infinite is an exception (`BAD_ARGUMENTS`).

The time is O((n + k) log n) and the memory is O(n + k) for n points of the lines and k points where they meet.
)",
            "nodeLines(geometry)",
            {{"geometry", "A line or several lines.", {"LineString", "MultiLineString", "Geometry", "String"}}},
            {"The lines cut where they meet.", {"Geometry"}},
            {{"Two lines that cross",
              "SELECT ST_AsText(nodeLines('MULTILINESTRING((0 0,4 4),(0 4,4 0))'))",
              "MULTILINESTRING((0 0,2 2),(0 4,2 2),(2 2,4 4),(2 2,4 0))"},
             {"A line that crosses itself",
              "SELECT ST_AsText(nodeLines('LINESTRING(0 0,4 4,4 0,0 4)'))",
              "MULTILINESTRING((0 0,2 2),(2 2,0 4),(2 2,4 4,4 0,2 2))"},
             {"Lines with a common piece",
              "SELECT ST_AsText(nodeLines('MULTILINESTRING((0 0,4 0),(2 0,6 0))'))",
              "MULTILINESTRING((0 0,2 0),(2 0,4 0),(4 0,6 0))"}}),
        options);
    registerPostGISAliases(factory, "nodeLines", {"ST_Node"});

    GeometryFunctionOptions polygons_options = options;
    polygons_options.result_kind = GeometryKind::Polygon;
    registerGeometryFunction<&polygonize>(
        factory,
        "polygonize",
        geometryFunctionDocumentation(
            R"(
Returns the polygons that the lines of the geometries of an array bound: the faces of their linework. It is the same as `ST_Polygonize` of PostGIS, which returns the polygons in a `GEOMETRYCOLLECTION`.

The geometries are of any types: the lines of the linear ones and the rings of the polygons are the linework, and points are skipped. `polygonize(groupArray(geometry))` is what `ST_Polygonize` does as an aggregate function. The NULL elements of the array are skipped.

The lines must meet only at their ends; `nodeLines` makes such lines of any lines. Nothing is checked or repaired: a line that crosses another one in its middle bounds nothing there, and a line that is in the array twice bounds nothing.

Every face is one polygon, so a polygon that is inside a hole of another one is a polygon of its own, and the polygons do not overlap. The lines that bound nothing (the ones with a free end, and the ones with the same face on both sides) are not in the result. The polygons are valid, their exterior rings are clockwise and their holes are counterclockwise, and they are in the order of PostGIS, with the same first points of the rings.

The result is an empty array if the lines bound nothing or there are no lines; PostGIS returns an empty `GEOMETRYCOLLECTION` then, and `NULL` for an array without geometries. A coordinate of a line that is NaN or infinite is an exception (`BAD_ARGUMENTS`).

The time is O(n log n) and the memory is O(n) for n points of the lines.
)",
            "polygonize(geometries)",
            {{"geometries", "An array of geometries whose lines are the linework.", {"Array(Geometry)", "Array(String)"}}},
            {"The polygons that the lines bound.", {"Array(Polygon)"}},
            {{"A square with its diagonal, noded",
              "SELECT arrayMap(g -> ST_AsText(g), polygonize(['LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 4,0 4,0 0)', "
              "'LINESTRING(0 0,4 4)']))",
              "['POLYGON((4 4,4 0,0 0,4 4))','POLYGON((0 0,0 4,4 4,0 0))']"},
             {"The same lines not noded: the diagonal is not cut at the ends of the square, which is one line",
              "SELECT arrayMap(g -> ST_AsText(g), polygonize(['LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING(0 0,4 4)']))",
              "['POLYGON((0 0,0 4,4 4,4 0,0 0))']"},
             {"A ring inside a ring",
              "SELECT arrayMap(g -> ST_AsText(g), polygonize(['LINESTRING(0 0,4 0,4 4,0 4,0 0)', "
              "'LINESTRING(1 1,3 1,3 3,1 3,1 1)']))",
              "['POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,3 1,3 3,1 3,1 1))','POLYGON((1 1,1 3,3 3,3 1,1 1))']"},
             {"The lines of a table, noded first",
              "SELECT arrayMap(g -> ST_AsText(g), polygonize([nodeLines('MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(0 0,4 4))')]))",
              "['POLYGON((4 4,4 0,0 0,4 4))','POLYGON((4 4,0 0,0 4,4 4))']"}}),
        withCollectionsInArraysAsMembers(polygons_options));
    registerPostGISAliases(factory, "polygonize", {"ST_Polygonize"});

    registerGeometryFunction<&buildArea>(
        factory,
        "buildArea",
        geometryFunctionDocumentation(
            R"(
Returns the area that the lines of a geometry bound, where a ring inside of another ring is a hole, the same as `ST_BuildArea` of PostGIS.

The geometry is of any type: the lines of a linear geometry and the rings of polygons are the linework, as for `polygonize`, and they must meet only at their ends (`nodeLines` makes such lines). The faces of the linework are found. A face that fills a hole of another face alone is inside of that one, and a face is a part of the area if the number of the faces it is inside of, one in another, is even: of three squares inside each other the result is the outer one with the middle one as a hole, and the inner one. The faces that fill a hole together, when lines divide the hole, are inside of nothing: they are all parts of the area, and the hole disappears. The faces with a common edge become one polygon.

The result is a `Polygon` or a `MultiPolygon` with the rings and the points in the order of PostGIS. It is `NULL` if the lines bound nothing, as for a line that is not closed or for a point, and `POLYGON EMPTY` for an empty geometry. A coordinate of a line that is NaN or infinite is an exception (`BAD_ARGUMENTS`).

The time is O(n log n) for n points of the lines, plus the time of `unionCartesian` of the faces.
)",
            "buildArea(geometry)",
            {{"geometry", "A geometry whose lines are the linework.", {"Geometry", "String"}}},
            {"The area that the lines bound, or `NULL` if they bound nothing.", {"Geometry"}},
            {{"A ring inside a ring",
              "SELECT ST_AsText(buildArea('MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))'))",
              "POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,3 1,3 3,1 3,1 1))"},
             {"Three rings inside each other",
              "SELECT ST_AsText(buildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),"
              "(4 4,6 4,6 6,4 6,4 4))'))",
              "MULTIPOLYGON(((0 0,0 10,10 10,10 0,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,4 6,6 6,6 4,4 4)))"},
             {"Polygons that are inside each other",
              "SELECT ST_AsText(buildArea('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,8 2,8 8,2 8,2 2)))'))",
              "POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,8 2,8 8,2 8,2 2))"},
             {"A hole that is divided by a line disappears",
              "SELECT ST_AsText(buildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,5 2),(5 2,8 2,8 8,5 8),(5 8,2 8,2 2),"
              "(5 2,5 8))'))",
              "POLYGON((0 0,0 10,10 10,10 0,0 0))"},
             {"A line that bounds nothing", "SELECT isNull(buildArea('LINESTRING(0 0,4 0,4 4)'))", "1"}}),
        withCollections(options, GeometryCollectionPolicy::Lines));
    registerPostGISAliases(factory, "buildArea", {"ST_BuildArea"});

    registerGeometryFunction<&reducePrecision>(
        factory,
        "reducePrecision",
        geometryFunctionDocumentation(
            R"(
Returns the geometry with all coordinates rounded to the multiples of `grid_size`, valid as it was, the same as `ST_ReducePrecision` of PostGIS.

Points are rounded, and points that become equal stay. Lines are rounded, their repeated points are removed, and a line that collapses into a point is removed. Polygons are rebuilt on the grid, so that the result is valid: the parts that are thinner than a cell of the grid disappear, a polygon can split into several ones, and rings that come to touch each other are merged. It is the difference from rounding every coordinate alone, which can make a polygon cross itself.

The type of the geometry is kept, except that a `Polygon` that splits becomes a `MultiPolygon`. What collapses completely is `LINESTRING EMPTY` or `POLYGON EMPTY`. An empty geometry is returned as it is, and so is every geometry with the `grid_size` of zero. A negative `grid_size` is taken without its sign.

The coordinates on the grid are the numbers of PostGIS, except that a negative coordinate that is rounded to zero is `0` and not `-0`. The polygons are expected to be valid; a coordinate that is NaN or infinite is an exception (`BAD_ARGUMENTS`).

The time is O(n) for n points of points and lines, and O((n + k) log n) for polygons, where k is the number of the points where their rings meet on the grid. Many long lines that are nearer to each other than a cell of the grid get a node at every vertex nearby; if it makes more than 16 million nodes, it is `TOO_LARGE_ARRAY_SIZE`.
)",
            "reducePrecision(geometry, grid_size)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"grid_size", "The size of a cell of the grid.", {"(U)Int*", "Float*"}}},
            {"The geometry on the grid.", {"Geometry"}},
            {{"A polygon",
              "SELECT ST_AsText(reducePrecision('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))', 1))",
              "POLYGON((0 0,0 4,4 4,4 0,0 0))"},
             {"A line",
              "SELECT ST_AsText(reducePrecision('LINESTRING(0.12 0.18,1.26 2.74)', 0.5))",
              "LINESTRING(0 0,1.5 2.5)"},
             {"A polygon whose narrow part disappears",
              "SELECT ST_AsText(reducePrecision('POLYGON((0 0,4 0,4 1.6,6 1.6,6 0,10 0,10 4,6 4,6 2.4,4 2.4,4 4,0 4,0 0))', 1))",
              "MULTIPOLYGON(((4 2,4 0,0 0,0 4,4 4,4 2)),((6 2,6 4,10 4,10 0,6 0,6 2)))"},
             {"A polygon that is smaller than a cell",
              "SELECT ST_AsText(reducePrecision('POLYGON((0 0,0.2 0,0.2 0.2,0 0))', 1))",
              "POLYGON EMPTY"}}),
        withCollections(options, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "reducePrecision", {"ST_ReducePrecision"});

    registerGeometryFunction<&split>(
        factory,
        "geometrySplit",
        geometryFunctionDocumentation(
            R"(
Returns the pieces that a geometry is cut into by another one, the same as `ST_Split` of PostGIS, which returns them in a `GEOMETRYCOLLECTION`.

A line is cut by a point, by several points, by lines or by the boundaries of polygons; a polygon is cut by lines. The pieces are `LineString` or `Polygon` geometries in the order of PostGIS. A geometry that is not cut is one piece. The elements of a `MultiLineString` or a `MultiPolygon` are cut one by one, and their pieces follow each other. So are the members of a collection of geometries; a collection as the geometry that cuts is an exception, as in PostGIS. Other combinations are exceptions (`BAD_ARGUMENTS`), as in PostGIS: points cannot be cut, and a polygon is cut only by lines.

A line by a point: the point cuts the line if it is exactly on the line, without any tolerance, and is not its first or last point. The line is cut once, where it passes the point first.

A line by a `MultiPoint`: the points cut the pieces one after another. When a point cuts a piece, the second half takes the place of the piece and the first half goes to the end of the array.

A line by lines or polygons: the line is cut at the points where it meets the lines or the boundaries of the polygons; the pieces go along the line. If they have a common piece of a line, it is an exception (`BAD_ARGUMENTS`), as in PostGIS. The line is not cut where it crosses itself.

A polygon by lines: the pieces are the faces that the boundary of the polygon and the lines bound together, those of them that are inside the polygon, as `polygonize` returns them. A line that ends inside the polygon cuts nothing, and a closed line inside the polygon cuts it into the polygon with a hole and the inside of the line. The polygon is expected to be valid: if the area of the pieces is not the area of the polygon, it is an exception (`BAD_ARGUMENTS`).

The differences from PostGIS:
- An empty `Point` cuts nothing; PostGIS reports an error.
- A line that ends with repetitions of its last point is not cut by this point; PostGIS returns the line and a piece of one point.
- A point is on a line if the distance to it, calculated in double precision as PostGIS does, is exactly zero. For points with coordinates that are not small integers PostGIS can decide differently on the platforms where it is compiled with fused multiplication and addition.
- A line that crosses, touches or overlaps itself and is cut by lines: the place where it is cut, if it passes the cutting point several times, and the last digit of the coordinates of a cut inside a segment can differ from PostGIS, which chooses them by distances calculated with rounding errors. If such a line does not meet the cutting lines at all, it is returned as one piece, where PostGIS fails.

A coordinate that is NaN or infinite is an exception (`BAD_ARGUMENTS`). The time is O((n + m) log (n + m)) for n and m points of the two geometries, plus O(n * k) for a `MultiPoint` of k points.
)",
            "geometrySplit(geometry, blade)",
            {{"geometry", "The geometry to cut: lines or polygons.", {"Geometry", "String"}},
             {"blade", "The geometry to cut by.", {"Geometry", "String"}}},
            {"The pieces.", {"Array(Geometry)"}},
            {{"A line by a line",
              "SELECT arrayMap(g -> ST_AsText(g), geometrySplit('LINESTRING(0 0,4 0)', 'LINESTRING(2 -1,2 1)'))",
              "['LINESTRING(0 0,2 0)','LINESTRING(2 0,4 0)']"},
             {"A line by points",
              "SELECT arrayMap(g -> ST_AsText(g), geometrySplit('LINESTRING(0 0,4 0)', 'MULTIPOINT((1 0),(3 0))'))",
              "['LINESTRING(3 0,4 0)','LINESTRING(0 0,1 0)','LINESTRING(1 0,3 0)']"},
             {"A line by the boundary of a polygon",
              "SELECT arrayMap(g -> ST_AsText(g), geometrySplit('LINESTRING(-1 1,5 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'))",
              "['LINESTRING(-1 1,0 1)','LINESTRING(0 1,4 1)','LINESTRING(4 1,5 1)']"},
             {"A polygon by a line",
              "SELECT arrayMap(g -> ST_AsText(g), geometrySplit('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(2 -1,2 5)'))",
              "['POLYGON((2 0,0 0,0 4,2 4,2 0))','POLYGON((2 4,4 4,4 0,2 0,2 4))']"}}),
        withCollectionsOf(withCollections(options, GeometryCollectionPolicy::Concat), 1, GeometryCollectionPolicy::Reject));
    registerPostGISAliases(factory, "geometrySplit", {"ST_Split"});

    GeometryFunctionOptions paths_options = options;
    paths_options.result_kind = GeometryKind::MultiLineString;
    registerGeometryFunction<&sharedPaths>(
        factory,
        "sharedPaths",
        geometryFunctionDocumentation(
            R"(
Returns the paths that two linear geometries have in common, the same as `ST_SharedPaths` of PostGIS, which returns them in a `GEOMETRYCOLLECTION`.

The result is an array of two `MultiLineString` geometries: the paths that both geometries pass in the same direction, and the paths that they pass in opposite directions. Either can be empty. The paths are the lines of `intersectionCartesian` of the geometries, with the direction that the first geometry passes them in; a path is listed once even if a geometry passes it several times.

Both geometries must be a `LineString` or a `MultiLineString`; another type is an exception (`BAD_ARGUMENTS`), as in PostGIS. A coordinate that is NaN or infinite is an exception too.

The difference from PostGIS: if a geometry passes a path several times, forth and back, the path is in the first array if the first segment of the geometry that covers the start of the path has its direction. PostGIS decides it by distances calculated with rounding errors, so that such a path can be in the other array there.

The time is O((n + k) log n) for n points of the geometries and k points where they meet.
)",
            "sharedPaths(geometry1, geometry2)",
            {{"geometry1", "The first line or lines.", {"LineString", "MultiLineString", "Geometry", "String"}},
             {"geometry2", "The second line or lines.", {"LineString", "MultiLineString", "Geometry", "String"}}},
            {"The common paths of the same direction, and the ones of opposite directions.", {"Array(MultiLineString)"}},
            {{"Paths of both kinds",
              "SELECT arrayMap(g -> ST_AsText(g), sharedPaths('LINESTRING(0 0,4 0,4 4)', 'MULTILINESTRING((1 0,3 0),(4 3,4 1))'))",
              "['MULTILINESTRING((1 0,3 0))','MULTILINESTRING((4 1,4 3))']"},
             {"Lines that only cross",
              "SELECT arrayMap(g -> ST_AsText(g), sharedPaths('LINESTRING(0 0,4 0)', 'LINESTRING(2 -1,2 1)'))",
              "['MULTILINESTRING EMPTY','MULTILINESTRING EMPTY']"}}),
        paths_options);
    registerPostGISAliases(factory, "sharedPaths", {"ST_SharedPaths"});
}

}
