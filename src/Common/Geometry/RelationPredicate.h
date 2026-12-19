#pragma once

#include <Common/Geometry/Relation.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <string_view>

/** The state of the evaluation of a spatial predicate (`Relation.h`): the entries of the intersection matrix that are
  * known so far, and the value of the predicate as soon as it is determined.
  *
  * It follows the predicates of RelateNG of JTS (`TopologyPredicate` and its implementations): the algorithm reports
  * every fact it finds as "this location of `a` meets that location of `b` in this dimension", an entry of the matrix
  * only grows, and each predicate tells what it requires from the bounding boxes and the dimensions of the geometries
  * and when the facts known so far are enough.
  */

namespace DB::Geo::Relation::Detail
{

/// The locations of a point relative to a geometry: the rows and the columns of the matrix.
inline constexpr int location_interior = 0;
inline constexpr int location_boundary = 1;
inline constexpr int location_exterior = 2;

/// The bounding box of a geometry; a geometry without points has none.
struct Extent
{
    bool empty = true;
    Box box;

    void add(const Point & point)
    {
        if (empty)
        {
            box = Box(point, point);
            empty = false;
            return;
        }
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    }

    [[nodiscard]] bool contains(const Point & point) const
    {
        return !empty && point.x >= box.min_corner.x && point.x <= box.max_corner.x && point.y >= box.min_corner.y
            && point.y <= box.max_corner.y;
    }

    [[nodiscard]] bool intersects(const Extent & other) const
    {
        return !empty && !other.empty && box.min_corner.x <= other.box.max_corner.x && other.box.min_corner.x <= box.max_corner.x
            && box.min_corner.y <= other.box.max_corner.y && other.box.min_corner.y <= box.max_corner.y;
    }

    [[nodiscard]] bool covers(const Extent & other) const
    {
        return !empty && !other.empty && other.box.min_corner.x >= box.min_corner.x && other.box.max_corner.x <= box.max_corner.x
            && other.box.min_corner.y >= box.min_corner.y && other.box.max_corner.y <= box.max_corner.y;
    }

    [[nodiscard]] bool equals(const Extent & other) const
    {
        if (empty || other.empty)
            return empty && other.empty;
        return box.min_corner == other.box.min_corner && box.max_corner == other.box.max_corner;
    }
};

enum class PredicateKind : UInt8
{
    /// The whole matrix: never stops early.
    Matrix,
    Intersects,
    Disjoint,
    Contains,
    Within,
    Covers,
    CoveredBy,
    Crosses,
    Overlaps,
    Touches,
    Equals,
    ContainsProperly,
    /// A pattern of the matrix.
    Pattern,
};

[[noreturn]] void throwUnknownPredicate(RelationPredicate predicate);

/// In the header: it is called for every row of a function of a named predicate.
inline PredicateKind predicateKind(RelationPredicate predicate)
{
    switch (predicate)
    {
        case RelationPredicate::Intersects: return PredicateKind::Intersects;
        case RelationPredicate::Disjoint: return PredicateKind::Disjoint;
        case RelationPredicate::Contains: return PredicateKind::Contains;
        case RelationPredicate::Within: return PredicateKind::Within;
        case RelationPredicate::Covers: return PredicateKind::Covers;
        case RelationPredicate::CoveredBy: return PredicateKind::CoveredBy;
        case RelationPredicate::Touches: return PredicateKind::Touches;
        case RelationPredicate::Crosses: return PredicateKind::Crosses;
        case RelationPredicate::Overlaps: return PredicateKind::Overlaps;
        case RelationPredicate::Equals: return PredicateKind::Equals;
        case RelationPredicate::ContainsProperly: return PredicateKind::ContainsProperly;
    }
    throwUnknownPredicate(predicate);
}

/// Reads the pattern of `ST_Relate(a, b, pattern)` into nine entries (`IntersectionMatrix::True`, `DontCare`, `False`
/// or a dimension). An exception if the pattern is shorter than nine characters or has an unknown character.
void parsePattern(std::string_view pattern, Int8 * entries);

/// The entry of a matrix satisfies the character of a pattern.
inline bool entryMatches(Int8 actual, Int8 required)
{
    if (required == IntersectionMatrix::DontCare)
        return true;
    if (required == IntersectionMatrix::True)
        return actual >= 0 || actual == IntersectionMatrix::True;
    return actual == required;
}

class Predicate
{
public:
    explicit Predicate(PredicateKind kind_)
        : kind(kind_)
        , is_basic(kind_ == PredicateKind::Intersects || kind_ == PredicateKind::Disjoint)
    {
        /// The exteriors of two geometries always have a common part of dimension 2.
        matrix.entries[8] = 2;
        if (kind == PredicateKind::ContainsProperly)
        {
            static constexpr Int8 contains_properly[9] = {
                IntersectionMatrix::True, IntersectionMatrix::DontCare, IntersectionMatrix::DontCare,
                IntersectionMatrix::False, IntersectionMatrix::False, IntersectionMatrix::DontCare,
                IntersectionMatrix::False, IntersectionMatrix::False, IntersectionMatrix::DontCare};
            setPattern(contains_properly);
        }
    }

    void setPattern(const Int8 * entries)
    {
        for (size_t i = 0; i < 9; ++i)
            pattern[i] = entries[i];
        auto is_interaction = [](Int8 entry) { return entry == IntersectionMatrix::True || entry >= 0; };
        pattern_requires_interaction
            = is_interaction(pattern[0]) || is_interaction(pattern[1]) || is_interaction(pattern[3]) || is_interaction(pattern[4]);
    }

    /// The predicate can be true only if the bounding box of the source (`a` or `b`) covers the one of the other geometry.
    [[nodiscard]] bool requireCovers(bool source_is_a) const
    {
        switch (kind)
        {
            case PredicateKind::Contains:
            case PredicateKind::Covers:
            case PredicateKind::ContainsProperly:
                return source_is_a;
            case PredicateKind::Within:
            case PredicateKind::CoveredBy:
                return !source_is_a;
            default:
                return false;
        }
    }

    /// The predicate can be true only if the geometries have a common point.
    [[nodiscard]] bool requireInteraction() const
    {
        switch (kind)
        {
            case PredicateKind::Matrix:
            case PredicateKind::Disjoint:
            case PredicateKind::Equals:
                return false;
            case PredicateKind::ContainsProperly:
            case PredicateKind::Pattern:
                return pattern_requires_interaction;
            default:
                return true;
        }
    }

    /// The predicate depends on whether the source geometry has points in the exterior of the other one.
    [[nodiscard]] bool requireExteriorCheck(bool source_is_a) const
    {
        switch (kind)
        {
            case PredicateKind::Intersects:
            case PredicateKind::Disjoint:
                return false;
            case PredicateKind::Contains:
            case PredicateKind::Covers:
                return !source_is_a;
            case PredicateKind::Within:
            case PredicateKind::CoveredBy:
                return source_is_a;
            default:
                return true;
        }
    }

    /// The dimensions of the geometries: 0, 1, 2, or -1 for an empty one; a line of zero length has dimension 0.
    void initDimensions(int dim_a_, int dim_b_)
    {
        dim_a = dim_a_;
        dim_b = dim_b_;
        switch (kind)
        {
            case PredicateKind::Contains:
            case PredicateKind::Covers:
                require(dimensionsAllowCovers(dim_a, dim_b));
                break;
            case PredicateKind::Within:
            case PredicateKind::CoveredBy:
                require(dimensionsAllowCovers(dim_b, dim_a));
                break;
            case PredicateKind::Crosses:
                require(!((dim_a == 0 && dim_b == 0) || (dim_a == 2 && dim_b == 2)));
                break;
            case PredicateKind::Overlaps:
                require(dim_a == dim_b);
                break;
            case PredicateKind::Touches:
                require(!(dim_a == 0 && dim_b == 0));
                break;
            default:
                break;
        }
    }

    void initExtents(const Extent & a, const Extent & b)
    {
        switch (kind)
        {
            case PredicateKind::Intersects:
                require(a.intersects(b));
                break;
            case PredicateKind::Disjoint:
                if (!a.intersects(b))
                    setValue(true);
                break;
            case PredicateKind::Contains:
            case PredicateKind::Covers:
                require(a.covers(b));
                break;
            case PredicateKind::Within:
            case PredicateKind::CoveredBy:
                require(b.covers(a));
                break;
            case PredicateKind::Equals:
                /// Two empty geometries are equal.
                if (a.empty && b.empty)
                    setValue(true);
                require(a.equals(b));
                break;
            case PredicateKind::ContainsProperly:
            case PredicateKind::Pattern:
                if (pattern_requires_interaction && !a.intersects(b))
                    setValue(false);
                break;
            default:
                break;
        }
    }

    /// A fact: the location `location_a` of `a` and the location `location_b` of `b` have a common part of the dimension.
    void update(int location_a, int location_b, int dimension)
    {
        if (is_basic)
        {
            if (location_a != location_exterior && location_b != location_exterior)
                setValue(kind == PredicateKind::Intersects);
            return;
        }

        Int8 & entry = matrix.entries[location_a * 3 + location_b];
        if (dimension > entry)
        {
            entry = static_cast<Int8>(dimension);
            if (kind != PredicateKind::Matrix && value < 0 && isDetermined())
                setValue(valueOfMatrix());
        }
    }

    /// Nothing more will be found: the entries that are not set are `F`.
    void finish()
    {
        if (is_basic)
            setValue(kind == PredicateKind::Disjoint);
        else
            setValue(valueOfMatrix());
    }

    [[nodiscard]] bool isKnown() const { return value >= 0; }
    [[nodiscard]] bool getValue() const { return value == 1; }
    [[nodiscard]] const IntersectionMatrix & getMatrix() const { return matrix; }
    [[nodiscard]] Int8 entry(int location_a, int location_b) const { return matrix.entries[location_a * 3 + location_b]; }
    [[nodiscard]] bool isBasic() const { return is_basic; }

private:
    PredicateKind kind;
    bool is_basic;
    bool pattern_requires_interaction = false;
    /// -1 while it is not known, then 0 or 1.
    Int8 value = -1;
    int dim_a = -1;
    int dim_b = -1;
    IntersectionMatrix matrix;
    Int8 pattern[9] = {};

    void setValue(bool new_value)
    {
        if (value < 0)
            value = new_value ? 1 : 0;
    }

    void require(bool condition)
    {
        if (!condition)
            setValue(false);
    }

    /// A point is covered by a line of zero length, so this pair of dimensions is allowed too.
    static bool dimensionsAllowCovers(int dim_covering, int dim_covered)
    {
        if (dim_covering == 0 && dim_covered == 1)
            return true;
        return dim_covering >= dim_covered;
    }

    [[nodiscard]] bool meets(size_t index) const { return matrix.entries[index] >= 0; }

    /// The entries known so far are enough: the value of the predicate is `valueOfMatrix` whatever is found later.
    [[nodiscard]] bool isDetermined() const;

    /// The value of the predicate for the current matrix.
    [[nodiscard]] bool valueOfMatrix() const;
};

}
