#pragma once

#include <Common/Geometry/Types.h>

#include <memory>
#include <string_view>

/** The topological relation of two geometries in the plane: the DE-9IM intersection matrix (`ST_Relate`)
  * and the spatial predicates that are defined on it (`ST_Intersects`, `ST_Contains`, `ST_Within`, `ST_Touches`, ...),
  * for every pair of types: `Point`, `MultiPoint`, `LineString`, `MultiLineString`, `Ring`, `Polygon`, `MultiPolygon`.
  *
  * Names. The types (`IntersectionMatrix`, `BoundaryNodeRule`, `RelationPredicate`, `PreparedRelation`,
  * `RelationWorkspace`) are in the namespace `DB::Geo`. The functions are in the nested namespace `DB::Geo::Relation`
  * (`Relation::intersects`, `Relation::within`, ...), because `Relate.h` has functions `intersects`, `within`, `coveredBy`
  * and `equals` in `DB::Geo` that reproduce Boost.Geometry for some pairs of types and have other semantics.
  *
  * The results are the ones of PostGIS (GEOS 3.13 and newer), whose algorithm is RelateNG of JTS. This is an independent
  * implementation of that algorithm:
  *
  * - The points of a point-like geometry, the ends of the lines and one vertex of every ring are located in the other
  *   geometry; the pairs of segments of the two geometries that intersect are found with an index of the segments
  *   (`RelationIndex.h`); the topology around every point where the boundaries or lines of the two geometries meet
  *   (a "node") is derived from the directions of the edges that leave it, sorted by angle.
  * - A predicate knows which entries of the matrix it needs and stops as soon as its value is determined;
  *   the bounding boxes are compared first.
  * - Every decision is exact (the sign of a determinant calculated exactly, or a comparison of coordinates):
  *   the coordinates of the points where segments cross are never calculated, so the result does not depend on rounding.
  *   (RelateNG calculates them and identifies nodes by the rounded coordinates.)
  *
  * Input. Rings are taken in any orientation; a ring that is not closed is closed by a segment from its last point
  * to its first one; repeated points are skipped. A line of one point, or whose points all coincide, is treated
  * as that point (so `LINESTRING(1 1, 1 1)` relates to other geometries as a point, as in PostGIS). Geometries need
  * not be valid: the algorithm looks only at the neighbourhoods of points, so it gives an answer for any input
  * (for invalid polygons it is the answer of the algorithm, as in PostGIS, though not always the same one).
  * Coordinates must be finite.
  *
  * Empty geometries: `intersects` is false, `disjoint` is true, `equalsTopologically` is true for two empty geometries
  * (of any types), every other predicate is false; the matrix of an empty geometry with anything has `F`
  * in the rows or columns of its interior and boundary.
  *
  * Known differences from PostGIS (found by comparing 230 thousand pairs of geometries):
  * - PostGIS can give another answer where it depends on rounding: when three segments pass through one point
  *   that is not a vertex (say, a line crosses itself exactly on a segment of the other geometry) and the coordinates
  *   of this point are not representable, or when a vertex is very near a segment but not on it. The answer here
  *   is the exact one.
  * - `ST_Intersects` and `ST_Disjoint` do not see a line whose points all coincide when it lies on a line or
  *   on a point, though `ST_Relate` shows the common point. Here every predicate agrees with the matrix.
  * - The entry "boundary / exterior" of the matrix of a `MultiLineString`: once PostGIS has found an end of a line
  *   outside the other geometry, it does not examine the following lines that are outside the bounding box
  *   of the other geometry, so the entry can be `F` though an end of such a line is in the boundary. Here it is `0`,
  *   as it should be. No named predicate depends on it (the interior of such a line is outside too).
  * - Polygons that are not valid: a segment that two rings of one geometry share, or three segments of one geometry
  *   through a point that is not a vertex, are not recognized as one node (PostGIS intersects every geometry
  *   with itself for that), and rings whose points all coincide give other answers.
  */

namespace DB::Geo
{

/// Which ends of lines are the boundary of a linear geometry. The number of line ends in a point decides.
/// The values are the ones that `ST_Relate(a, b, rule)` takes.
enum class BoundaryNodeRule : UInt8
{
    /// The rule of OGC SFS: an odd number of ends. A closed line has no boundary.
    Mod2 = 1,
    /// Every end, also of closed lines.
    Endpoint = 2,
    /// The points where two or more lines end.
    MultivalentEndpoint = 3,
    /// The points where exactly one line ends.
    MonovalentEndpoint = 4,
};

/// The rule by its number (1 to 4); an exception for other numbers, as in PostGIS.
BoundaryNodeRule boundaryNodeRuleFromNumber(Int64 number);

/// The DE-9IM matrix: the dimensions of the intersections of the interior (I), the boundary (B) and the exterior (E)
/// of the first geometry with the ones of the second geometry.
struct IntersectionMatrix
{
    /// The values of an entry that are not dimensions (0, 1, 2).
    static constexpr Int8 False = -1;
    /// "Any dimension" and "anything": they appear only in a matrix that is read from a text (`fromString`).
    static constexpr Int8 True = -2;
    static constexpr Int8 DontCare = -3;

    /// In the order II, IB, IE, BI, BB, BE, EI, EB, EE (the first letter is of the first geometry).
    Int8 entries[9] = {False, False, False, False, False, False, False, False, False};

    /// The interior is 0, the boundary is 1, the exterior is 2.
    [[nodiscard]] Int8 get(size_t location_of_first, size_t location_of_second) const
    {
        return entries[location_of_first * 3 + location_of_second];
    }

    /// The nine characters `F`, `0`, `1`, `2` as PostGIS prints them, for example `212101212`.
    void toString(String & result) const;
    [[nodiscard]] String toString() const;

    /// The matrix satisfies the pattern of nine characters, as `ST_RelateMatch` decides: `*` is anything, `T` is
    /// any dimension (0, 1 or 2), `F`, `0`, `1`, `2` are the exact values. A pattern whose length is not 9 is
    /// an exception; a character that is not one of these six matches nothing (so the result is false), as in PostGIS.
    [[nodiscard]] bool matches(std::string_view pattern) const;

    /// The matrix of the same geometries in the other order.
    [[nodiscard]] IntersectionMatrix transposed() const;

    /// Reads the matrix from a text as PostGIS does for the first argument of `ST_RelateMatch`: the characters
    /// `F`, `T`, `*`, `0`, `1`, `2` in any letter case; another character is an exception; if the text is shorter
    /// than nine characters, the remaining entries are `F`; the characters after the ninth are ignored.
    static IntersectionMatrix fromString(std::string_view text);

    bool operator==(const IntersectionMatrix & other) const = default;
};

/// The named spatial predicates.
enum class RelationPredicate : UInt8
{
    Intersects,
    Disjoint,
    Contains,
    Within,
    Covers,
    CoveredBy,
    Touches,
    Crosses,
    Overlaps,
    Equals,
    ContainsProperly,
};

/// Memory for the intermediate data of an evaluation. One object can be passed to many calls (not at the same time
/// from different threads): then the calls do not allocate memory once the buffers have grown.
class RelationWorkspace
{
public:
    RelationWorkspace();
    ~RelationWorkspace();
    RelationWorkspace(const RelationWorkspace &) = delete;
    RelationWorkspace & operator=(const RelationWorkspace &) = delete;

    struct Impl;
    [[nodiscard]] Impl & get() { return *impl; }

private:
    std::unique_ptr<Impl> impl;
};

/** One geometry prepared for the evaluation of relations with many other geometries.
  *
  * It copies the geometry (so the geometry it was made from can be destroyed) and builds its indexes once,
  * when they have been needed a few times: the construction is a copy of the points, and the first few
  * evaluations do the same work as the functions of `Relation`, until that work has taken as long as building
  * the index takes, so that preparing a geometry that turns out to be used once or twice costs nothing but the copy.
  * After that, the position of a point relative to a (multi)polygon is found in logarithmic time of the number
  * of its vertices, and the intersections with the segments of another geometry are found by a search in the index.
  *
  * A prepared (multi)polygon that has located a few thousand points also builds a grid over its bounding box, and then
  * a point that is not in a cell with a segment of a ring is located by reading its cell. The relation of a polygon
  * and a point (or a multi-point) is a function of the locations of the points, so every predicate of a point
  * and a prepared polygon, in any order, is answered by the cell of the point and a table: it is what
  * `WHERE ST_Contains(<polygon>, point)` does for every row. The result is the one of the general algorithm
  * for every polygon, also for one that is not valid.
  *
  * The methods are constant and can be called from several threads at once (each with its own workspace).
  * The results are the same as the results of the functions of `Relation` for the same pair of geometries.
  *
  * `test`, `relate`, `relatePattern` take the prepared geometry as the first argument of the relation and the given
  * geometry as the second one; `testReversed`, `relateReversed`, `relatePatternReversed` take them the other way round:
  * `prepared.test(RelationPredicate::Contains, x)` is `contains(prepared, x)`,
  * `prepared.testReversed(RelationPredicate::Within, x)` is `within(x, prepared)`.
  */
class PreparedRelation
{
public:
    explicit PreparedRelation(const GeometryView & geometry, BoundaryNodeRule rule = BoundaryNodeRule::Mod2);
    ~PreparedRelation();
    PreparedRelation(const PreparedRelation &) = delete;
    PreparedRelation & operator=(const PreparedRelation &) = delete;

    /// The geometry is the one that was prepared: the same type and the same points in the same parts.
    /// It compares the memory of the points, so it is cheap: for a caller that gets the same geometry
    /// again and again (a constant argument of a function, block after block) and must not prepare it every time.
    [[nodiscard]] bool isSameGeometry(const GeometryView & geometry) const;

    [[nodiscard]] bool test(RelationPredicate predicate, const GeometryView & other) const;
    [[nodiscard]] bool test(RelationPredicate predicate, const GeometryView & other, RelationWorkspace & workspace) const;
    [[nodiscard]] bool testReversed(RelationPredicate predicate, const GeometryView & other) const;
    [[nodiscard]] bool testReversed(RelationPredicate predicate, const GeometryView & other, RelationWorkspace & workspace) const;

    [[nodiscard]] IntersectionMatrix relate(const GeometryView & other) const;
    [[nodiscard]] IntersectionMatrix relate(const GeometryView & other, RelationWorkspace & workspace) const;
    [[nodiscard]] IntersectionMatrix relateReversed(const GeometryView & other) const;
    [[nodiscard]] IntersectionMatrix relateReversed(const GeometryView & other, RelationWorkspace & workspace) const;

    [[nodiscard]] bool relatePattern(const GeometryView & other, std::string_view pattern) const;
    [[nodiscard]] bool relatePattern(const GeometryView & other, std::string_view pattern, RelationWorkspace & workspace) const;
    [[nodiscard]] bool relatePatternReversed(const GeometryView & other, std::string_view pattern) const;
    [[nodiscard]] bool relatePatternReversed(const GeometryView & other, std::string_view pattern, RelationWorkspace & workspace) const;

    /// The predicates with the prepared geometry as the first argument.
    [[nodiscard]] bool intersects(const GeometryView & other) const { return test(RelationPredicate::Intersects, other); }
    [[nodiscard]] bool disjoint(const GeometryView & other) const { return test(RelationPredicate::Disjoint, other); }
    [[nodiscard]] bool contains(const GeometryView & other) const { return test(RelationPredicate::Contains, other); }
    [[nodiscard]] bool within(const GeometryView & other) const { return test(RelationPredicate::Within, other); }
    [[nodiscard]] bool covers(const GeometryView & other) const { return test(RelationPredicate::Covers, other); }
    [[nodiscard]] bool coveredBy(const GeometryView & other) const { return test(RelationPredicate::CoveredBy, other); }
    [[nodiscard]] bool touches(const GeometryView & other) const { return test(RelationPredicate::Touches, other); }
    [[nodiscard]] bool crosses(const GeometryView & other) const { return test(RelationPredicate::Crosses, other); }
    [[nodiscard]] bool overlaps(const GeometryView & other) const { return test(RelationPredicate::Overlaps, other); }
    [[nodiscard]] bool equalsTopologically(const GeometryView & other) const { return test(RelationPredicate::Equals, other); }
    [[nodiscard]] bool containsProperly(const GeometryView & other) const { return test(RelationPredicate::ContainsProperly, other); }

    /// The memory that the object holds, in bytes.
    [[nodiscard]] size_t allocatedBytes() const;

    struct Impl;

private:
    std::unique_ptr<Impl> impl;
};

namespace Relation
{

/// `ST_Relate(a, b)` and `ST_Relate(a, b, rule)`: the DE-9IM matrix.
IntersectionMatrix relate(const GeometryView & a, const GeometryView & b, BoundaryNodeRule rule = BoundaryNodeRule::Mod2);
IntersectionMatrix relate(const GeometryView & a, const GeometryView & b, BoundaryNodeRule rule, RelationWorkspace & workspace);

/// The same in the form of SQL functions: the matrix as text; the rule is given by its number (1 to 4).
void relateMatrix(const GeometryView & a, const GeometryView & b, String & result);
void relateMatrix(const GeometryView & a, const GeometryView & b, Int64 boundary_node_rule, String & result);

/// `ST_Relate(a, b, pattern)`: the matrix matches the pattern. The pattern is nine characters `T`, `F`, `*`, `0`, `1`, `2`
/// (`t` and `f` are accepted too); characters after the ninth are ignored; a shorter pattern or another character
/// is an exception. It stops as soon as an entry of the matrix exceeds what the pattern allows.
bool relatePattern(const GeometryView & a, const GeometryView & b, std::string_view pattern);
bool relatePattern(const GeometryView & a, const GeometryView & b, std::string_view pattern, RelationWorkspace & workspace);

/// `ST_RelateMatch(matrix, pattern)`: see `IntersectionMatrix::fromString` and `IntersectionMatrix::matches`.
bool relateMatch(std::string_view matrix, std::string_view pattern);

/// Any of the named predicates.
bool test(RelationPredicate predicate, const GeometryView & a, const GeometryView & b);
bool test(RelationPredicate predicate, const GeometryView & a, const GeometryView & b, RelationWorkspace & workspace);

/// `ST_Intersects`: the geometries have a common point. Pattern `T********`, `*T*******`, `***T*****` or `****T****`.
bool intersects(const GeometryView & a, const GeometryView & b);

/// `ST_Disjoint`: the geometries have no common point. Pattern `FF*FF****`.
bool disjoint(const GeometryView & a, const GeometryView & b);

/// `ST_Contains`: no point of `b` is outside `a`, and their interiors have a common point. Pattern `T*****FF*`.
bool contains(const GeometryView & a, const GeometryView & b);

/// `ST_Within`: `contains(b, a)`. Pattern `T*F**F***`.
bool within(const GeometryView & a, const GeometryView & b);

/// `ST_Covers`: no point of `b` is outside `a` (and they have a common point).
bool covers(const GeometryView & a, const GeometryView & b);

/// `ST_CoveredBy`: `covers(b, a)`.
bool coveredBy(const GeometryView & a, const GeometryView & b);

/// `ST_Touches`: the geometries have a common point, but their interiors have none. False for two point-like geometries.
bool touches(const GeometryView & a, const GeometryView & b);

/// `ST_Crosses`: the interiors have a common point, and it is a part but not the whole of the geometry of the lower
/// dimension; for two lines: the interiors meet in points only. False for two point-like or two areal geometries.
bool crosses(const GeometryView & a, const GeometryView & b);

/// `ST_Overlaps`: the geometries have the same dimension, each has a point outside the other, and the intersection
/// of the interiors has that dimension too.
bool overlaps(const GeometryView & a, const GeometryView & b);

/// `ST_Equals`: the geometries are the same set of points. Pattern `T*F**FFF*`; two empty geometries are equal.
bool equalsTopologically(const GeometryView & a, const GeometryView & b);

/// `ST_ContainsProperly`: every point of `b` is in the interior of `a`. Pattern `T**FF*FF*`.
bool containsProperly(const GeometryView & a, const GeometryView & b);

}

}
