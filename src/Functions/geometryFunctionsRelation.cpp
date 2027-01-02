#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Relation.h>
#include <Common/Geometry/Simplicity.h>

#include <base/defines.h>

#include <array>

namespace DB
{

namespace
{

/** What the functions of topological relations keep between the rows: the memory of the evaluations, and the argument
  * that is the same in every row in the prepared form, so that `WHERE ST_Contains('POLYGON(...)', point)` locates
  * the points of the rows in a grid over the polygon instead of scanning the polygon for every row.
  *
  * The prepared geometry is made when the first row of a block needs it, not in `beginBlock`: the boundary node rule
  * that it is made for is an argument of a row. It is cheap to make (a copy of the points): its index is built
  * only after it has been used for a few rows, and its grid after a few thousand points, so a constant that is used
  * for one row costs nothing but the copy.
  */
class RelationState final : public GeometryFunctionState
{
public:
    void beginBlock(const GeometryFunctionBlock & block) override
    {
        /// The first of the two geometries that is a constant is the one that is prepared.
        const Geo::GeometryView * constant = nullptr;
        constant_position = no_constant;
        for (size_t position = 0; position < 2 && position < block.constant_geometries.size(); ++position)
        {
            if (block.constant_geometries[position])
            {
                constant = block.constant_geometries[position];
                constant_position = position;
                break;
            }
        }

        /// What was prepared for the previous blocks is kept if the constant is the same geometry. All of them
        /// were made of one geometry, so one comparison is enough.
        bool same = constant != nullptr;
        bool compared = false;
        for (auto & prepared : prepared_by_rule)
        {
            if (!prepared)
                continue;
            if (same && !compared)
            {
                same = prepared->isSameGeometry(*constant);
                compared = true;
            }
            if (!same)
                prepared.reset();
        }
    }

    /// Inlined into the function of every predicate: it is called for every row.
    [[nodiscard]] ALWAYS_INLINE bool test(Geo::RelationPredicate predicate, const Geo::GeometryView & a, const Geo::GeometryView & b)
    {
        if (constant_position == 0)
            return prepared(a, Geo::BoundaryNodeRule::Mod2).test(predicate, b, workspace);
        if (constant_position == 1)
            return prepared(b, Geo::BoundaryNodeRule::Mod2).testReversed(predicate, a, workspace);
        return Geo::Relation::test(predicate, a, b, workspace);
    }

    [[nodiscard]] Geo::IntersectionMatrix relate(const Geo::GeometryView & a, const Geo::GeometryView & b, Geo::BoundaryNodeRule rule)
    {
        if (constant_position == 0)
            return prepared(a, rule).relate(b, workspace);
        if (constant_position == 1)
            return prepared(b, rule).relateReversed(a, workspace);
        return Geo::Relation::relate(a, b, rule, workspace);
    }

    [[nodiscard]] bool relatePattern(const Geo::GeometryView & a, const Geo::GeometryView & b, std::string_view pattern)
    {
        if (constant_position == 0)
            return prepared(a, Geo::BoundaryNodeRule::Mod2).relatePattern(b, pattern, workspace);
        if (constant_position == 1)
            return prepared(b, Geo::BoundaryNodeRule::Mod2).relatePatternReversed(a, pattern, workspace);
        return Geo::Relation::relatePattern(a, b, pattern, workspace);
    }

    [[nodiscard]] Geo::RelationWorkspace & getWorkspace() { return workspace; }

private:
    static constexpr size_t no_constant = 2;

    Geo::RelationWorkspace workspace;

    /// The position of the argument that is the same in every row of the block.
    size_t constant_position = no_constant;

    /// The constant argument, prepared for the boundary node rules that the rows have asked for: by the number
    /// of the rule minus one. Only `relateCartesian(a, b, boundary_node_rule)` uses another rule than the first one.
    std::array<std::unique_ptr<Geo::PreparedRelation>, 4> prepared_by_rule;

    /// `geometry` is the constant argument as a row has it.
    [[nodiscard]] const Geo::PreparedRelation & prepared(const Geo::GeometryView & geometry, Geo::BoundaryNodeRule rule)
    {
        auto & slot = prepared_by_rule[static_cast<size_t>(rule) - 1];
        if (!slot)
            slot = std::make_unique<Geo::PreparedRelation>(geometry, rule);
        return *slot;
    }
};

template <Geo::RelationPredicate predicate>
bool testRelation(const Geo::GeometryView & a, const Geo::GeometryView & b, RelationState & state)
{
    return state.test(predicate, a, b);
}

void relateMatrix(const Geo::GeometryView & a, const Geo::GeometryView & b, RelationState & state, String & result)
{
    state.relate(a, b, Geo::BoundaryNodeRule::Mod2).toString(result);
}

void relateMatrixWithRule(
    const Geo::GeometryView & a, const Geo::GeometryView & b, Int64 boundary_node_rule, RelationState & state, String & result)
{
    state.relate(a, b, Geo::boundaryNodeRuleFromNumber(boundary_node_rule)).toString(result);
}

bool relatePattern(const Geo::GeometryView & a, const Geo::GeometryView & b, std::string_view pattern, RelationState & state)
{
    return state.relatePattern(a, b, pattern);
}

bool isSimple(const Geo::GeometryView & geometry, RelationState & state)
{
    return Geo::isSimple(geometry, state.getWorkspace());
}

bool isRing(const Geo::GeometryView & geometry, RelationState & state)
{
    return Geo::isRing(geometry, state.getWorkspace());
}

/// What is the same in the descriptions of all predicates.
constexpr auto predicate_notes = R"(
The geometries can be of any types, and of different ones. A line whose points all coincide is a point for this function. The geometries need not be valid, but the result for a polygon that is not valid is not defined.

The relation is computed exactly, and the result always agrees with the matrix that `relateCartesian` returns for the same geometries; PostGIS can differ where the result depends on the rounding of intersection points.

If one of the arguments is a constant, it is prepared once for the query: after a few rows an index of its segments is built, and the geometries of the next rows are compared with it without scanning all its points. A constant polygon that is compared with the points of the rows, as in `WHERE containsCartesian('POLYGON(...)', point)`, also gets a grid, in which most points are located by a single lookup.
)";

template <Geo::RelationPredicate predicate>
void registerPredicate(
    FunctionFactory & factory,
    const String & name,
    const char * alias,
    const String & description,
    FunctionDocumentation::ReturnedValue returned_value,
    FunctionDocumentation::Examples examples)
{
    /// A collection of geometries of different types is the union of its members. Two geometries intersect if two
    /// of their members do, and a geometry covers a collection if it covers every member of it that has points
    /// (and there is one: nothing covers an empty geometry): these follow from the members. The other relations are the ones of the multi-geometry of the members, if they are of one dimension.
    GeometryFunctionOptions options = withCollections(withScalingOfLinesAndAreas({}), GeometryCollectionPolicy::Merged);
    if (predicate == Geo::RelationPredicate::Intersects)
        options.collections = GeometryCollectionPolicy::Any;
    else if (predicate == Geo::RelationPredicate::Disjoint)
        options.collections = GeometryCollectionPolicy::All;
    else if (predicate == Geo::RelationPredicate::Covers)
        options.collections_of_argument[1] = GeometryCollectionPolicy::AllOfSome;
    else if (predicate == Geo::RelationPredicate::CoveredBy)
        options.collections_of_argument[0] = GeometryCollectionPolicy::AllOfSome;

    registerGeometryFunction<&testRelation<predicate>>(
        factory,
        name,
        geometryFunctionDocumentation(
            description + predicate_notes,
            name + "(a, b)",
            {{"a", "The first geometry.", {"Geometry", "String"}}, {"b", "The second geometry.", {"Geometry", "String"}}},
            std::move(returned_value),
            std::move(examples)),
        options);
    registerPostGISAliases(factory, name, {alias});
}

}

REGISTER_FUNCTION(GeometryFunctionsRelation)
{
    registerGeometryFunction<&relateMatrix, &relatePattern, &relateMatrixWithRule>(
        factory,
        "relateCartesian",
        geometryFunctionDocumentation(
            R"(
Returns the topological relation of two geometries as a DE-9IM intersection matrix, or tells whether the matrix matches a pattern, the same as `ST_Relate` of PostGIS. The coordinates are Cartesian (planar).

The matrix is a string of nine characters: the dimensions of the intersections of the interior, the boundary and the exterior of the first geometry with the interior, the boundary and the exterior of the second one, in the order II, IB, IE, BI, BB, BE, EI, EB, EE. A character is `F` if the intersection is empty, `0` if it consists of points, `1` if it has lines, and `2` if it has areas. For example, `212101212` is the matrix of two polygons that overlap.

The boundary of a polygon is its rings, and points have no boundary. The boundary of lines is some of the ends of the lines, and `boundary_node_rule` tells which ones:
- `1` (the default, the rule of the OGC standard): the points where an odd number of lines end, so a closed line has no boundary;
- `2`: every end of every line, also of a closed line;
- `3`: the points where two or more lines end;
- `4`: the points where exactly one line ends.

An exception is thrown for another number.

With `pattern` the function returns whether the matrix matches the pattern, and it stops as soon as the answer is known. A pattern has nine characters: `F`, `0`, `1`, `2` for an entry with this value, `T` for an entry that is `0`, `1` or `2`, and `*` for any entry. An exception is thrown for a pattern that is shorter or has other characters; the characters after the ninth one are ignored.

The geometries can be of any types. For an empty geometry the entries of its interior and of its boundary are `F`. A line whose points all coincide is not empty: it takes part in the relation as that point, although the entry of its interior can be `1`. The geometries need not be valid, but the result for a polygon that is not valid is not defined.

The relation is computed exactly; PostGIS can differ where the result depends on the rounding of intersection points. PostGIS can also return `F` instead of `0` in the entries of the boundary of a `MultiLineString` and the exterior of the other geometry, if only a line that is far from the other geometry has an end in the boundary.

If one of the geometries is a constant, it is prepared once for the query: after a few rows an index of its segments is built, and the geometries of the next rows are compared with it without scanning all its points. A constant polygon that is compared with the points of the rows also gets a grid, in which most points are located by a single lookup.
)",
            "relateCartesian(a, b[, pattern | boundary_node_rule])",
            {{"a", "The first geometry.", {"Geometry", "String"}},
             {"b", "The second geometry.", {"Geometry", "String"}},
             {"pattern", "Optional. A pattern of nine characters `F`, `0`, `1`, `2`, `T`, `*` to match the matrix with.", {"String"}},
             {"boundary_node_rule",
              "Optional, in place of the pattern. The rule that tells which ends of lines are their boundary: a number from 1 to 4.",
              {"Int64"}}},
            {"The matrix as a string of nine characters; with a pattern, `1` if the matrix matches the pattern and `0` otherwise.",
             {"String", "UInt8", "Nullable(String)", "Nullable(UInt8)"}},
            {{"Two polygons that overlap",
              "SELECT relateCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')",
              "212101212"},
             {"A pattern: the point is in the interior of the polygon",
              "SELECT relateCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)', 'T*****FF*')",
              "1"},
             {"The boundary of a closed line",
              "SELECT relateCartesian('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)') AS by_default, "
              "relateCartesian('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)', 2) AS every_end",
              "0F1FFFFF2\tFF10FFFF2"}}),
        withCollections(withScalingOfLinesAndAreas({}), GeometryCollectionPolicy::Merged));
    registerPostGISAliases(factory, "relateCartesian", {"ST_Relate"});

    registerGeometryFunction<&Geo::Relation::relateMatch>(
        factory,
        "relateMatch",
        geometryFunctionDocumentation(
            R"(
Returns whether a DE-9IM intersection matrix matches a pattern, the same as `ST_RelateMatch` of PostGIS.

The matrix is a string of nine characters `F`, `0`, `1`, `2`, as `relateCartesian` returns it. The pattern has nine characters: `F`, `0`, `1`, `2` for an entry with this value, `T` for an entry that is `0`, `1` or `2`, and `*` for any entry.

An exception is thrown if the pattern does not have nine characters, or if the matrix has a character that is not one of `F`, `T`, `*`, `0`, `1`, `2` in any letter case. A pattern with another character, also with `t` or `f` in lower case, matches no matrix. A matrix that is shorter than nine characters is continued with `F`, and its characters after the ninth one are ignored.
)",
            "relateMatch(matrix, pattern)",
            {{"matrix", "A DE-9IM intersection matrix: nine characters.", {"String"}},
             {"pattern", "A pattern: nine characters `F`, `0`, `1`, `2`, `T`, `*`.", {"String"}}},
            {"`1` if the matrix matches the pattern, `0` otherwise.", {"UInt8"}},
            {{"The pattern of two polygons that overlap",
              "SELECT relateMatch('212101212', 'T*T***T**') AS overlap, relateMatch('212101212', 'T*F**FFF*') AS equal",
              "1\t0"}}));
    registerPostGISAliases(factory, "relateMatch", {"ST_RelateMatch"});

    registerPredicate<Geo::RelationPredicate::Intersects>(
        factory,
        "intersectsCartesian",
        "ST_Intersects",
        R"(
Returns whether two geometries have a common point, the same as `ST_Intersects` of PostGIS. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches one of the patterns `T********`, `*T*******`, `***T*****`, `****T****`. It is the opposite of `disjointCartesian`.

If one of the geometries is empty, the result is `0`. For a line whose points all coincide `ST_Intersects` of PostGIS can return another result than its matrix implies; this function follows the matrix.
)",
        {"`1` if the geometries have a common point, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"Two lines that cross and a point that is not on the line",
          "SELECT intersectsCartesian('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)') AS lines, "
          "intersectsCartesian('LINESTRING(0 0,4 4)', 'POINT(1 2)') AS point",
          "1\t0"},
         {"A constant polygon and the points of the rows",
          "SELECT count() FROM numbers(100) "
          "WHERE intersectsCartesian('POLYGON((0 0,5 0,5 5,0 5,0 0))', (number % 10, intDiv(number, 10))::Point)",
          "36"}});

    registerPredicate<Geo::RelationPredicate::Disjoint>(
        factory,
        "disjointCartesian",
        "ST_Disjoint",
        R"(
Returns whether two geometries have no common point, the same as `ST_Disjoint` of PostGIS. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `FF*FF****`. It is the opposite of `intersectsCartesian`.

If one of the geometries is empty, the result is `1`. For a line whose points all coincide `ST_Disjoint` of PostGIS can return another result than its matrix implies; this function follows the matrix.
)",
        {"`1` if the geometries have no common point, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"A point that is not on the line and two lines that cross",
          "SELECT disjointCartesian('LINESTRING(0 0,4 4)', 'POINT(1 2)') AS point, "
          "disjointCartesian('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)') AS lines",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::Contains>(
        factory,
        "containsCartesian",
        "ST_Contains",
        R"(
Returns whether the first geometry contains the second one, the same as `ST_Contains` of PostGIS: no point of the second geometry is outside the first one, and their interiors have a common point. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `T*****FF*`. So a polygon does not contain a point or a line that is on its boundary; `coversCartesian` tells whether no point of the second geometry is outside the first one. `containsCartesian(a, b)` is `withinCartesian(b, a)`.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the first geometry contains the second one, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"A point inside a polygon and a point on its boundary",
          "SELECT containsCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)') AS inside, "
          "containsCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)') AS on_the_boundary",
          "1\t0"},
         {"A constant polygon and the points of the rows",
          "SELECT count() FROM numbers(100) "
          "WHERE containsCartesian('POLYGON((0 0,5 0,5 5,0 5,0 0))', (number % 10, intDiv(number, 10))::Point)",
          "16"}});

    registerPredicate<Geo::RelationPredicate::Within>(
        factory,
        "withinCartesian",
        "ST_Within",
        R"(
Returns whether the first geometry is within the second one, the same as `ST_Within` of PostGIS: no point of the first geometry is outside the second one, and their interiors have a common point. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `T*F**F***`. So a point or a line that is on the boundary of a polygon is not within it; `coveredByCartesian` tells whether no point of the first geometry is outside the second one. `withinCartesian(a, b)` is `containsCartesian(b, a)`.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the first geometry is within the second one, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"A line inside a polygon and a line that leaves it",
          "SELECT withinCartesian('LINESTRING(1 1,3 3)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))') AS inside, "
          "withinCartesian('LINESTRING(1 1,5 5)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))') AS leaves",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::Covers>(
        factory,
        "coversCartesian",
        "ST_Covers",
        R"(
Returns whether the first geometry covers the second one, the same as `ST_Covers` of PostGIS: no point of the second geometry is outside the first one. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches one of the patterns `T*****FF*`, `*T****FF*`, `***T**FF*`, `****T*FF*`. Unlike `containsCartesian`, a polygon covers the points and the lines that are on its boundary. `coversCartesian(a, b)` is `coveredByCartesian(b, a)`.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the first geometry covers the second one, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"A point on the boundary of a polygon and a point outside",
          "SELECT coversCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)') AS on_the_boundary, "
          "coversCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(5 2)') AS outside",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::CoveredBy>(
        factory,
        "coveredByCartesian",
        "ST_CoveredBy",
        R"(
Returns whether the first geometry is covered by the second one, the same as `ST_CoveredBy` of PostGIS: no point of the first geometry is outside the second one. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches one of the patterns `T*F**F***`, `*TF**F***`, `**FT*F***`, `**F*TF***`. Unlike `withinCartesian`, the points and the lines that are on the boundary of a polygon are covered by it. `coveredByCartesian(a, b)` is `coversCartesian(b, a)`.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the first geometry is covered by the second one, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"A line on the boundary of a polygon",
          "SELECT coveredByCartesian('LINESTRING(0 0,4 0)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))') AS covered, "
          "withinCartesian('LINESTRING(0 0,4 0)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))') AS within",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::Touches>(
        factory,
        "touchesCartesian",
        "ST_Touches",
        R"(
Returns whether two geometries touch, the same as `ST_Touches` of PostGIS: they have a common point, but their interiors have none. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches one of the patterns `FT*******`, `F**T*****`, `F***T****`. Points have no boundary, so two geometries of points never touch.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the geometries touch, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"Two polygons with a common edge and two polygons that overlap",
          "SELECT touchesCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))') AS common_edge, "
          "touchesCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 0,8 0,8 4,2 4,2 0))') AS overlap",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::Crosses>(
        factory,
        "crossesCartesian",
        "ST_Crosses",
        R"(
Returns whether two geometries cross, the same as `ST_Crosses` of PostGIS: their interiors have a common part, it has a lower dimension than the geometry of the higher dimension, and it is not the whole of either geometry. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `T*T******` if the first geometry has a lower dimension than the second one (points and lines, points and polygons, lines and polygons), `T*****T**` if it has a higher one, and `0********` for two geometries of lines: the lines cross in points. Two geometries of points and two geometries of polygons never cross.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the geometries cross, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"Two lines that cross and two lines that only touch",
          "SELECT crossesCartesian('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)') AS crossing, "
          "crossesCartesian('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)') AS touching",
          "1\t0"},
         {"A line that goes through a polygon",
          "SELECT crossesCartesian('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')",
          "1"}});

    registerPredicate<Geo::RelationPredicate::Overlaps>(
        factory,
        "overlapsCartesian",
        "ST_Overlaps",
        R"(
Returns whether two geometries overlap, the same as `ST_Overlaps` of PostGIS: they have the same dimension, each of them has a point outside the other one, and the common part of their interiors has that dimension too. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `T*T***T**` for two geometries of points or two geometries of polygons, and `1*T***T**` for two geometries of lines. Geometries of different dimensions never overlap.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the geometries overlap, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"Two polygons that overlap and two polygons with a common edge",
          "SELECT overlapsCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 0,8 0,8 4,2 4,2 0))') AS overlap, "
          "overlapsCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))') AS common_edge",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::Equals>(
        factory,
        "equalsCartesian",
        "ST_Equals",
        R"(
Returns whether two geometries are the same set of points, the same as `ST_Equals` of PostGIS. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `T*F**FFF*`. The order of the points, the direction and the first point of a line or of a ring, repeated points, and the points inside straight segments do not matter, and neither do the types: a `MultiPoint` of one point equals this `Point`.

Two empty geometries are equal, of whatever types they are. An empty geometry and a geometry that is not empty are not equal.
)",
        {"`1` if the geometries are equal, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"The same line with other points and in the other direction",
          "SELECT equalsCartesian('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)') AS same, "
          "equalsCartesian('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,1 1)') AS shorter",
          "1\t0"}});

    registerPredicate<Geo::RelationPredicate::ContainsProperly>(
        factory,
        "containsProperlyCartesian",
        "ST_ContainsProperly",
        R"(
Returns whether every point of the second geometry is in the interior of the first one, the same as `ST_ContainsProperly` of PostGIS. The coordinates are Cartesian (planar).

The DE-9IM matrix of the geometries (see `relateCartesian`) matches the pattern `T**FF*FF*`. Unlike `containsCartesian`, the second geometry must not touch the boundary of the first one. So a geometry with a boundary does not contain itself properly.

If one of the geometries is empty, the result is `0`.
)",
        {"`1` if the first geometry contains the second one properly, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
        {{"A polygon inside a polygon and a polygon that touches its boundary from inside",
          "SELECT containsProperlyCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))') AS inside, "
          "containsProperlyCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))') AS touches",
          "1\t0"}});

    registerGeometryFunction<&isSimple>(
        factory,
        "geometryIsSimple",
        geometryFunctionDocumentation(
            R"(
Returns whether a geometry does not pass through a point twice, the same as `ST_IsSimple` of PostGIS:
- a geometry of points is simple if no point is repeated;
- a geometry of lines is simple if the lines meet themselves and each other only in the ends of lines. An end of a closed line is not such an end: nothing but the two ends of the closed line itself can be there;
- a geometry of polygons is simple if no ring crosses or touches itself. Every ring is checked on its own, so it does not tell whether the polygons are valid.

Points that are repeated one after another in a line or in a ring do not matter. An empty geometry is simple.

The intersections are found exactly; PostGIS can differ where the result depends on the rounding of intersection points.
)",
            "geometryIsSimple(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"`1` if the geometry is simple, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A line and a line that crosses itself",
              "SELECT geometryIsSimple('LINESTRING(0 0,4 4,4 0)') AS simple, "
              "geometryIsSimple('LINESTRING(0 0,4 4,4 0,0 4)') AS crosses_itself",
              "1\t0"},
             {"Points",
              "SELECT geometryIsSimple('MULTIPOINT((1 1),(2 2))') AS simple, geometryIsSimple('MULTIPOINT((1 1),(2 2),(1 1))') AS repeated",
              "1\t0"}}),
        withCollections(withScalingOfLinesAndAreas({}), GeometryCollectionPolicy::All));
    registerPostGISAliases(factory, "geometryIsSimple", {"ST_IsSimple"});

    registerGeometryFunction<&isRing>(
        factory,
        "geometryIsRing",
        geometryFunctionDocumentation(
            R"(
Returns whether a line is a ring, the same as `ST_IsRing` of PostGIS: it is closed (its first and last points coincide) and simple (it does not cross or touch itself, see `geometryIsSimple`).

The result for an empty geometry is `0`. An exception is thrown for a geometry that is not empty and is not a `LineString`.
)",
            "geometryIsRing(line)",
            {{"line", "A line.", {"LineString", "Geometry", "String"}}},
            {"`1` if the line is closed and simple, `0` otherwise.", {"UInt8", "Nullable(UInt8)"}},
            {{"A closed line, a line that is not closed, and a closed line that crosses itself",
              "SELECT geometryIsRing('LINESTRING(0 0,4 0,4 4,0 0)') AS ring, geometryIsRing('LINESTRING(0 0,4 0,4 4)') AS not_closed, "
              "geometryIsRing('LINESTRING(0 0,4 4,4 0,0 4,0 0)') AS crosses_itself",
              "1\t0\t0"}}),
        withScaling({}));
    registerPostGISAliases(factory, "geometryIsRing", {"ST_IsRing"});
}

}
