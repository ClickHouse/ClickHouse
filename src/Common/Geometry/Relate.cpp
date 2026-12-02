#include <Common/Geometry/Relate.h>

#include <Common/Exception.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/RelateAreal.h>
#include <Common/Geometry/RelateLinear.h>
#include <Common/Geometry/RelateLinearTurns.h>
#include <Common/Geometry/RelatePoints.h>
#include <Common/Geometry/RelateSegments.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SortLikeStd.h>
#include <Common/Geometry/SphericalTraverseStrategies.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/TraverseScratch.h>
#include <Common/Geometry/TraverseStrategies.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <type_traits>

/** The predicates follow Boost.Geometry step by step, because its answers for geometries that touch within
  * the tolerance of its comparisons, and for geometries that are not valid, are the outcome of its algorithms:
  *
  * - `intersects` is the negation of `disjoint`, which takes its arguments in the order of their types.
  *   Two geometries with boundaries (lines, rings) are not disjoint if a pair of their segments makes a turn
  *   (the rules of turns differ for lines and rings, and not every common point of two segments makes one),
  *   or if a point of one of them is inside the other one. A point is not disjoint from a geometry it is on or in.
  * - `within` and `covered_by` of areal geometries are patterns of the relation matrix (`relateAreal`).
  * - `equals` of areal geometries compares their areas and their sets of segments;
  *   for lines and for sets of points it is a pattern of the relation matrix.
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Geo
{

namespace
{

using Detail::LinearSubRange;
using Detail::PointLess;
using Detail::RelateField;
using Detail::RelateResult;
using Detail::Section;

/// The order of geometry types by which Boost.Geometry arranges the arguments of symmetric predicates.
int typeOrder(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return 1;
        case GeometryType::LineString: return 2;
        case GeometryType::Polygon: return 3;
        case GeometryType::MultiPoint: return 4;
        case GeometryType::MultiLineString: return 5;
        case GeometryType::MultiPolygon: return 6;
        case GeometryType::Ring: return 93;
        case GeometryType::Box: return 94;
    }
    return 0;
}

/// All points of a point-like geometry.
PointsView pointsOf(const GeometryView & geometry)
{
    return geometry.parts.empty() ? PointsView() : geometry.parts[0].points();
}


/// ---- A point and a line ----

/// The point is on a segment of the line of two or more points, as the winding strategy of Boost.Geometry
/// finds it (with the tolerance of its comparisons).
template <typename CS>
bool pointOnLine(const Point & point, PointsView line)
{
    return PointInRing<CS>::applyToLine(point, line) == 0;
}

/// The point is on a line of the geometry.
template <typename CS>
bool pointOnLines(const Point & point, const GeometryView & linear)
{
    for (const Part & line : linear.parts)
        if (line.size >= 2 && pointOnLine<CS>(point, line.points()))
            return true;
    return false;
}

/// The point is on a segment of the geometry, where every segment is looked at on its own, and a line of one point
/// is a segment without length. This is how Boost.Geometry looks up the points of a set of points (while a single
/// point is looked up in whole lines, and is never on a line of one point).
template <typename CS>
bool pointOnSegments(const Point & point, const GeometryView & linear)
{
    for (const Part & line : linear.parts)
    {
        if (line.size == 1)
        {
            const Point segment[2] = {line.data[0], line.data[0]};
            if (pointOnLine<CS>(point, PointsView(segment, 2)))
                return true;
        }
        else if constexpr (std::is_same_v<CS, Cartesian>)
        {
            /// In the plane a point is on a line if it is on one of its segments.
            if (line.size >= 2 && pointOnLine<CS>(point, line.points()))
                return true;
        }
        else
        {
            for (size_t i = 1; i < line.size; ++i)
                if (pointOnLine<CS>(point, PointsView(line.data + i - 1, 2)))
                    return true;
        }
    }
    return false;
}


/// ---- Geometries without common points: sets of points ----

template <typename CS>
bool disjointPointMultiPoint(const Point & point, PointsView points)
{
    for (const Point & other : points)
        if (PointEquals<CS>::apply(other, point))
            return false;
    return true;
}

/// Sorts points by `PointLess`, as `std::sort` does where its result is defined.
template <typename CS>
void sortPoints(Vector<Point> & points)
{
    const auto less = [](const Point & left, const Point & right) { return PointLess<CS>::apply(left, right); };
    const size_t size = points.size();

    if constexpr (std::is_same_v<CS, Cartesian>)
    {
        /// Many points are sorted by the plain order of the coordinates, which is fast. It is the order of `PointLess`
        /// if no two different coordinates that it compares are equal within the tolerance (such values would be
        /// neighbours in the plain order); then the sorted order is the same for every sort, up to the order of equal points.
        if (size > Detail::max_size_for_insertion_sort)
        {
            bool all_numbers = true;
            for (const Point & point : points)
                all_numbers &= (point.x == point.x) & (point.y == point.y);

            if (all_numbers)
            {
                Vector<Point> sorted(points);
                sortLikeStdWithOrdering(sorted.data(), sorted.data() + size, [](const Point & left, const Point & right)
                {
                    return left.x != right.x ? left.x < right.x : left.y < right.y;
                });

                bool is_plain_order = true;
                for (size_t i = 1; i < size && is_plain_order; ++i)
                {
                    const Point & previous = sorted[i - 1];
                    const Point & current = sorted[i];
                    if (previous.x != current.x)
                        is_plain_order = !Math::equals(previous.x, current.x);
                    else if (previous.y != current.y)
                        is_plain_order = !Math::equals(previous.y, current.y);
                }

                if (is_plain_order)
                {
                    points.swap(sorted);
                    return;
                }
            }
        }
    }

    sortLikeStd(points.data(), points.data() + size, less);
}

template <typename CS>
bool containsPoint(const Vector<Point> & sorted_points, const Point & point)
{
    const auto less = [](const Point & left, const Point & right) { return PointLess<CS>::apply(left, right); };
    return std::binary_search(sorted_points.begin(), sorted_points.end(), point, less);
}

template <typename CS>
bool disjointMultiPoints(PointsView points1, PointsView points2)
{
    /// The smaller set is sorted, and the points of the other one are looked up in it.
    if (points2.size() < points1.size())
        std::swap(points1, points2);

    /// For a few points it is the same as comparing every pair, but the answers must be those of the search.
    Vector<Point> sorted_points(points1.begin(), points1.end());
    sortPoints<CS>(sorted_points);

    for (const Point & point : points2)
        if (containsPoint<CS>(sorted_points, point))
            return false;
    return true;
}

/// Many points against many segments in the plane: the points are sorted by `x`, and a segment is compared only
/// with the points that are in its range of `x`, widened by more than the tolerance. A point outside of that range
/// is on one side of both ends of the segment, and not near to them: it is not on the segment.
/// Returns false if the points cannot be sorted (a coordinate is not a number); `disjoint` is the answer otherwise.
bool disjointManyPointsLinearInPlane(PointsView points, const GeometryView & linear, bool & disjoint)
{
    bool all_numbers = true;
    for (const Point & point : points)
        all_numbers &= (point.x == point.x) & (point.y == point.y);
    if (!all_numbers)
        return false;

    Vector<Point> sorted(points.begin(), points.end());
    sortLikeStdWithOrdering(sorted.data(), sorted.data() + sorted.size(), [](const Point & left, const Point & right) { return left.x < right.x; });

    const auto less_x = [](const Point & point, Float64 x) { return point.x < x; };
    constexpr Float64 margin = 16 * std::numeric_limits<Float64>::epsilon();

    disjoint = false;
    for (const Part & line : linear.parts)
    {
        /// A line of one point is a segment without length.
        const size_t segment_count = line.size == 1 ? 1 : (line.size == 0 ? 0 : line.size - 1);
        for (size_t i = 0; i < segment_count; ++i)
        {
            const Point segment[2] = {line.data[i], line.data[line.size == 1 ? i : i + 1]};
            const Float64 low = std::min(segment[0].x, segment[1].x);
            const Float64 high = std::max(segment[0].x, segment[1].x);
            const Float64 width = margin * std::max({std::fabs(low), std::fabs(high), 1.0});

            const Point * begin = sorted.data();
            const Point * end = sorted.data() + sorted.size();
            /// If the range is not made of numbers, all points are compared.
            if (low - width <= high + width)
            {
                begin = std::lower_bound(begin, end, low - width, less_x);
                end = std::lower_bound(begin, end, std::nextafter(high + width, std::numeric_limits<Float64>::infinity()), less_x);
            }

            for (const Point * point = begin; point != end; ++point)
                if (pointOnLine<Cartesian>(*point, PointsView(segment, 2)))
                    return true;
        }
    }

    disjoint = true;
    return true;
}

template <typename CS>
bool disjointMultiPointLinear(PointsView points, const GeometryView & linear)
{
    if constexpr (std::is_same_v<CS, Cartesian>)
    {
        if (points.size() > 16 && pointCount(linear) > 16)
        {
            bool disjoint = false;
            if (disjointManyPointsLinearInPlane(points, linear, disjoint))
                return disjoint;
        }
    }

    for (const Point & point : points)
        if (pointOnSegments<CS>(point, linear))
            return false;
    return true;
}

/// The box is extended in every direction by the smallest noticeable amount.
void expandByEpsilon(Box & box)
{
    constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();
    box.min_corner.x -= std::max(std::fabs(box.min_corner.x), 1.0) * epsilon;
    box.min_corner.y -= std::max(std::fabs(box.min_corner.y), 1.0) * epsilon;
    box.max_corner.x += std::max(std::fabs(box.max_corner.x), 1.0) * epsilon;
    box.max_corner.y += std::max(std::fabs(box.max_corner.y), 1.0) * epsilon;
}

template <typename CS>
bool disjointMultiPointAreal(PointsView points, const GeometryView & areal)
{
    if (points.empty())
        return true;

    const auto & parts = areal.parts;
    size_t begin = 0;
    while (begin < parts.size())
    {
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;

        /// A point is looked for in a polygon only if it is in the box of the polygon. The box is the one
        /// of the exterior ring; a ring of less than four points has nothing inside and nothing on it.
        const Part & outer = parts[begin];
        if (outer.size >= 4)
        {
            Box box = EnvelopeStrategy<CS>::envelope(outer.points());
            expandByEpsilon(box);

            const GeometryView polygon{Dimension::Areal, parts.subspan(begin, end - begin), GeometryType::Polygon};
            for (const Point & point : points)
                if (EnvelopeStrategy<CS>::covers(box, point) && pointInGeometry<CS>(point, polygon) >= 0)
                    return false;
        }

        begin = end;
    }
    return true;
}


/// ---- Geometries without common points: lines and rings ----

/// A pair of intersecting segments of two rings makes a turn that counts for `disjoint`
/// (every common point does, but for some arrangements of segments of opposite directions on one line).
bool ringsMakeTurn(const SegmentIntersectionResult & info)
{
    switch (info.how)
    {
        case SegmentRelation::Disjoint:
            return false;
        case SegmentRelation::Crosses:
        case SegmentRelation::Touch:
        case SegmentRelation::TouchInterior:
            return true;
        case SegmentRelation::Angle:
        case SegmentRelation::From:
        case SegmentRelation::Start:
        case SegmentRelation::Degenerate:
            return info.count > 0;
        case SegmentRelation::Equal:
            return !info.opposite || info.count > 0;
        case SegmentRelation::Collinear:
        {
            if (!info.opposite)
                return true;
            const int arrival_p = info.arrival[0];
            const int arrival_q = info.arrival[1];
            return arrival_p == 1 || arrival_q == 1
                || (((arrival_q == -1 && arrival_p == 0) || (arrival_p == -1 && arrival_q == 0)) && info.count > 0);
        }
    }
    return false;
}

/// The same for a segment of a line (the first one) and a segment of a ring. `qi` is the first point of the latter.
/// The rules differ at the ends of the line: a segment that only starts or ends on the ring makes a turn
/// if it is the first or the last segment of the line.
template <typename CS>
bool lineAndRingMakeTurn(bool is_p_first, bool is_p_last, const Point & pi, const Point & qi, const SegmentIntersectionResult & info)
{
    switch (info.how)
    {
        case SegmentRelation::Disjoint:
            return false;
        case SegmentRelation::Crosses:
        case SegmentRelation::Touch:
        case SegmentRelation::TouchInterior:
        case SegmentRelation::Degenerate:
            return true;
        case SegmentRelation::Equal:
            if (!info.opposite || info.count > 0)
                return true;
            break;
        case SegmentRelation::Collinear:
        {
            if (!info.opposite)
                return true;
            const int arrival_p = info.arrival[0];
            const int arrival_q = info.arrival[1];
            if ((arrival_p == 1 && !is_p_last) || arrival_q == 1
                || (((arrival_q == -1 && arrival_p == 0) || (arrival_p == -1 && arrival_q == 0)) && info.count > 0))
                return true;
            break;
        }
        case SegmentRelation::Angle:
        case SegmentRelation::From:
        case SegmentRelation::Start:
            break;
    }

    /// The turns of the ends of the line.
    if (info.count == 0 || (!is_p_first && !is_p_last))
        return false;

    const Detail::LinearEndpoints<CS> intersections(pi, qi, info, is_p_last, false);
    const auto & ip0 = intersections.points[0];
    const auto & ip1 = intersections.points[1];

    if (is_p_first && ip0.is_pi && !ip0.is_qi)
        return true;

    return is_p_last && (info.count > 1 ? (ip1.is_pj && !ip1.is_qi) : (ip0.is_pj && !ip0.is_qi));
}

/// The first point of an exterior ring of `inner` is in `outer` or on its boundary: when the boundaries
/// do not meet, this is the only way for the geometries to have a common point.
template <typename CS>
bool ringsContaining(const GeometryView & outer, const GeometryView & inner)
{
    for (const Part & part : inner.parts)
        if (part.starts_polygon && part.size != 0 && pointInGeometry<CS>(part.data[0], outer) >= 0)
            return true;
    return false;
}

/// `segments_apart`: it is known that no two segments of the geometries have a common point.
template <typename CS>
bool disjointArealAreal(const GeometryView & a, const GeometryView & b, bool segments_apart)
{
    if (!segments_apart)
    {
        const Detail::SectionedGeometry<CS> sections1(a);
        const Detail::SectionedGeometry<CS> sections2(b);

        auto visitor = [](const Section &, size_t, const Section &, size_t, const SegmentIntersectionResult & info) { return ringsMakeTurn(info); };
        if (!Detail::forEachIntersectingSegmentPair<CS>(sections1.sectionList(), sections2.sectionList(), visitor))
            return false;
    }

    return !ringsContaining<CS>(a, b) && !ringsContaining<CS>(b, a);
}

template <typename CS>
bool disjointLinearAreal(const GeometryView & linear, const GeometryView & areal, bool segments_apart)
{
    if (!segments_apart)
    {
        const Detail::SectionedGeometry<CS> sections1(linear);
        const Detail::SectionedGeometry<CS> sections2(areal);
        const Detail::LineEnds ends(linear.parts.size(), sections1.sectionList());

        auto visitor = [&](const Section & section1, size_t index1, const Section & section2, size_t index2, const SegmentIntersectionResult & info)
        {
            return lineAndRingMakeTurn<CS>(
                ends.isFirstSegment(section1, index1), ends.isLastSegment(section1, index1), section1.points[index1], section2.points[index2], info);
        };
        if (!Detail::forEachIntersectingSegmentPair<CS>(sections1.sectionList(), sections2.sectionList(), visitor))
            return false;
    }

    /// A line that does not meet the boundary is inside or outside as a whole: its first point tells.
    for (const Part & line : linear.parts)
        if (line.size != 0 && pointInGeometry<CS>(line.data[0], areal) >= 0)
            return false;
    return true;
}

/// Counts the turns instead of keeping them.
struct TurnCounter
{
    size_t count = 0;

    void push_back(const Detail::LinearTurn &) { ++count; } /// NOLINT(readability-identifier-naming)
};

template <typename CS>
bool disjointLinearLinear(const GeometryView & a, const GeometryView & b)
{
    const Detail::SectionedGeometry<CS> sections1(a);
    const Detail::SectionedGeometry<CS> sections2(b);
    const Detail::LineEnds ends1(a.parts.size(), sections1.sectionList());
    const Detail::LineEnds ends2(b.parts.size(), sections2.sectionList());

    const Detail::LinearTurnPolicy policy{.include_degenerate = true, .include_opposite = true};

    auto visitor = [&](const Section & section1, size_t index1, const Section & section2, size_t index2, const SegmentIntersectionResult & info)
    {
        const LinearSubRange<CS> range_p(
            section1.points, section1.range_count, index1, true, ends1.isFirstSegment(section1, index1), ends1.isLastSegment(section1, index1));
        const LinearSubRange<CS> range_q(
            section2.points, section2.range_count, index2, false, ends2.isFirstSegment(section2, index2), ends2.isLastSegment(section2, index2));

        TurnCounter counter;
        Detail::LinearTurnInfo<CS, TurnCounter> turn_info(
            range_p, range_q, info,
            SegmentId{0, section1.multi_index, -1, static_cast<Int32>(index1)},
            SegmentId{1, section2.multi_index, -1, static_cast<Int32>(index2)},
            policy, counter);
        turn_info.apply();
        return counter.count != 0;
    };
    return Detail::forEachIntersectingSegmentPair<CS>(sections1.sectionList(), sections2.sectionList(), visitor);
}

/// The arguments are in the order of their types.
template <typename CS>
bool disjointOrdered(const GeometryView & a, const GeometryView & b)
{
    /// For geometries with segments the ranges of the coordinates are looked at first: it costs little,
    /// and geometries that are apart are the most frequent case.
    bool segments_apart = false;
    if constexpr (std::is_same_v<CS, Cartesian>)
    {
        if (a.dimension != Dimension::Pointlike && b.dimension != Dimension::Pointlike)
        {
            const Detail::PlaneExtent extent_a = Detail::planeExtent(a);
            const Detail::PlaneExtent extent_b = Detail::planeExtent(b);
            if (extent_a.usable && extent_b.usable)
            {
                if (Detail::certainlyApartInX(extent_a, extent_b))
                    return true;
                segments_apart = Detail::segmentsCertainlyApart(extent_a, extent_b);
            }
        }
    }

    switch (a.dimension)
    {
        case Dimension::Pointlike:
        {
            const PointsView points1 = pointsOf(a);
            const bool is_point = a.type == GeometryType::Point;
            switch (b.dimension)
            {
                case Dimension::Pointlike:
                {
                    const PointsView points2 = pointsOf(b);
                    if (is_point && b.type == GeometryType::Point)
                        return !PointEquals<CS>::apply(points1[0], points2[0]);
                    if (is_point)
                        return disjointPointMultiPoint<CS>(points1[0], points2);
                    return disjointMultiPoints<CS>(points1, points2);
                }
                case Dimension::Linear:
                    if (is_point)
                        return !pointOnLines<CS>(points1[0], b);
                    return disjointMultiPointLinear<CS>(points1, b);
                case Dimension::Areal:
                    if (is_point)
                        return pointInGeometry<CS>(points1[0], b) < 0;
                    return disjointMultiPointAreal<CS>(points1, b);
            }
            break;
        }
        case Dimension::Linear:
        {
            switch (b.dimension)
            {
                case Dimension::Pointlike:
                    return disjointMultiPointLinear<CS>(pointsOf(b), a);
                case Dimension::Linear:
                    return segments_apart || disjointLinearLinear<CS>(a, b);
                case Dimension::Areal:
                    return disjointLinearAreal<CS>(a, b, segments_apart);
            }
            break;
        }
        case Dimension::Areal:
        {
            switch (b.dimension)
            {
                case Dimension::Pointlike:
                    return disjointMultiPointAreal<CS>(pointsOf(b), a);
                case Dimension::Linear:
                    return disjointLinearAreal<CS>(b, a, segments_apart);
                case Dimension::Areal:
                    return disjointArealAreal<CS>(a, b, segments_apart);
            }
            break;
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected kinds of geometries");
}


/// ---- The geometries are the same set of points ----

/// A segment of a ring as its first point and its direction (a unit vector).
/// Two areal geometries are equal if they have the same segments after the consecutive segments
/// of the same direction are joined: this does not depend on the first points of the rings, on the points
/// in the middle of straight edges, and on the order of the rings.
struct CollectedVector
{
    Float64 x;
    Float64 y;
    Float64 dx;
    Float64 dy;

    /// Returns false for a segment of zero length.
    bool normalize()
    {
        const Float64 magnitude = std::sqrt(dx * dx + dy * dy);
        if (magnitude > 0)
        {
            dx /= magnitude;
            dy /= magnitude;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool sameDirection(const CollectedVector & other) const { return Math::equals(dx, other.dx) && Math::equals(dy, other.dy); }

    bool operator<(const CollectedVector & other) const
    {
        if (Math::equals(x, other.x))
        {
            if (Math::equals(y, other.y))
            {
                if (Math::equals(dx, other.dx))
                    return dy < other.dy;
                return dx < other.dx;
            }
            return y < other.y;
        }
        return x < other.x;
    }

    bool operator==(const CollectedVector & other) const { return Math::equals(x, other.x) && Math::equals(y, other.y) && sameDirection(other); }
};

/// Appends the vectors of a ring to `collection` (which has room for one vector per point). Returns the new size.
size_t collectVectors(PointsView ring, CollectedVector * collection, size_t size)
{
    if (ring.size() < 2)
        return size;

    const size_t old_size = size;
    bool is_first = true;
    for (size_t i = 1; i < ring.size(); ++i)
    {
        CollectedVector vector{ring[i - 1].x, ring[i - 1].y, ring[i].x - ring[i - 1].x, ring[i].y - ring[i - 1].y};
        if (vector.normalize())
        {
            /// A segment that continues the previous one is not a new one.
            if (is_first || !collection[size - 1].sameDirection(vector))
                collection[size++] = vector;
            is_first = false;
        }
    }

    /// The same for the first segment, which continues the last one if the ring starts in the middle of an edge.
    if (size > old_size + 1 && collection[size - 1].sameDirection(collection[old_size]))
    {
        collection[old_size] = collection[size - 1];
        --size;
    }
    return size;
}

size_t collectVectors(const GeometryView & geometry, CollectedVector * collection)
{
    size_t size = 0;
    for (const Part & part : geometry.parts)
        size = collectVectors(part.points(), collection, size);
    return size;
}

/// The plain orders of the numbers of the vectors, from one of the numbers on.
bool lessFromX(const CollectedVector & left, const CollectedVector & right)
{
    if (left.x != right.x)
        return left.x < right.x;
    if (left.y != right.y)
        return left.y < right.y;
    if (left.dx != right.dx)
        return left.dx < right.dx;
    return left.dy < right.dy;
}

bool lessFromY(const CollectedVector & left, const CollectedVector & right)
{
    if (left.y != right.y)
        return left.y < right.y;
    if (left.dx != right.dx)
        return left.dx < right.dx;
    return left.dy < right.dy;
}

bool lessFromDx(const CollectedVector & left, const CollectedVector & right)
{
    if (left.dx != right.dx)
        return left.dx < right.dx;
    return left.dy < right.dy;
}

bool lessByDy(const CollectedVector & left, const CollectedVector & right)
{
    return left.dy < right.dy;
}

/// The vectors are sorted by the plain order of one of their numbers and of the numbers after it (`key` is that number).
/// Brings them to the order of the comparison with the tolerance: the values of the number that are equal within
/// the tolerance are neighbours, they make a group; inside a group the vectors are sorted by the next numbers
/// (`less_from_next`), and so on (`next_level`).
/// Returns false if the equality within the tolerance does not divide the values into groups (a chain of values
/// where neighbours are equal and the ends are not): then the comparison is not an ordering.
template <typename Key, typename LessFromNext, typename NextLevel>
bool sortGroups(CollectedVector * vectors, size_t size, Key && key, LessFromNext && less_from_next, NextLevel && next_level)
{
    for (size_t begin = 0; begin < size;)
    {
        size_t end = begin + 1;
        while (end < size && Math::equals(key(vectors[end - 1]), key(vectors[end])))
            ++end;

        if (end - begin > 1)
        {
            const Float64 first = key(vectors[begin]);
            const Float64 last = key(vectors[end - 1]);
            if (first != last)
            {
                /// Different values that are equal within the tolerance: all of them must be, pairwise
                /// (if the smallest and the largest are, then so are all values between them).
                if (!Math::equals(first, last))
                    return false;
                sortLikeStdWithOrdering(vectors + begin, vectors + end, less_from_next);
            }

            if (!next_level(vectors + begin, end - begin))
                return false;
        }

        begin = end;
    }
    return true;
}

/// Sorts the vectors by `CollectedVector::operator<`, as `std::sort` does where its result is defined.
///
/// The comparison has a tolerance, so it is slow and not always an ordering. But the vectors can be sorted by the plain
/// order of their four numbers first, which is fast; the order with the tolerance differs from it only inside the groups
/// of values that are equal within the tolerance, and such groups are small and rare (the mirrored vertices of
/// a symmetric polygon, whose coordinates differ in the last bit). If the groups are well defined at every level,
/// the comparison is an ordering, and the result is the sorted order: the same as of any sort, if the vectors
/// that compare equal are the same four numbers.
/// Returns false if it is not so: the vectors are then in an unspecified order and have to be collected again.
bool sortVectorsByGroups(CollectedVector * vectors, size_t size)
{
    /// Without numbers that are not comparable.
    for (size_t i = 0; i < size; ++i)
    {
        const CollectedVector & vector = vectors[i];
        if (!((vector.x == vector.x) & (vector.y == vector.y) & (vector.dx == vector.dx) & (vector.dy == vector.dy)))
            return false;
    }

    sortLikeStdWithOrdering(vectors, vectors + size, [](const CollectedVector & left, const CollectedVector & right) { return lessFromX(left, right); });

    /// Vectors that compare equal must be the same four numbers. Otherwise their order matters when the sorted sets
    /// are compared, and it is the order that `std::sort` leaves them in.
    const auto no_different_equivalents = [](CollectedVector * group, size_t group_size)
    {
        for (size_t i = 1; i < group_size; ++i)
        {
            const CollectedVector & previous = group[i - 1];
            const CollectedVector & current = group[i];
            if (previous.dy == current.dy && (previous.x != current.x || previous.y != current.y || previous.dx != current.dx))
                return false;
        }
        return true;
    };
    const auto by_dx = [&](CollectedVector * group, size_t group_size)
    {
        return sortGroups(group, group_size, [](const CollectedVector & vector) { return vector.dx; }, lessByDy, no_different_equivalents);
    };
    const auto by_y = [&](CollectedVector * group, size_t group_size)
    {
        return sortGroups(group, group_size, [](const CollectedVector & vector) { return vector.y; }, lessFromDx, by_dx);
    };
    return sortGroups(vectors, size, [](const CollectedVector & vector) { return vector.x; }, lessFromY, by_y);
}

void sortVectors(const GeometryView & geometry, CollectedVector * vectors, size_t size)
{
    if (sortVectorsByGroups(vectors, size))
        return;

    /// The general case: the same call of the sort as Boost.Geometry makes, from the same initial order.
    collectVectors(geometry, vectors);
    const auto less = [](const CollectedVector & left, const CollectedVector & right) { return left < right; };
    sortLikeStd(vectors, vectors + size, less);
}

/** The ranges of the coordinates of the rings that have vectors, to tell geometries apart before anything
  * expensive is calculated.
  *
  * Two geometries are not equal if a vector of one of them has no vector of the other one with the same first point
  * (within the tolerance). The first points of the vectors of a ring are its vertices, but not all of them:
  * a vertex in the middle of a straight edge is not, and neither is a vertex of an edge without length.
  * Still, if the ring is closed and has an edge with length, a vector starts next to the leftmost vertex
  * (and to the other three extremes): the vertices between the first points of two consecutive vectors are
  * on a line between them, up to the tolerance by which the directions of the joined edges can differ.
  * So that vector starts within `slack` of the extreme, where `slack` is far above that deviation.
  */
struct RingsExtent
{
    Float64 min_x = std::numeric_limits<Float64>::infinity();
    Float64 max_x = -std::numeric_limits<Float64>::infinity();
    Float64 min_y = std::numeric_limits<Float64>::infinity();
    Float64 max_y = -std::numeric_limits<Float64>::infinity();
    /// There is a ring that certainly has vectors.
    bool has_vectors = false;
    /// Nothing can be concluded: a coordinate is not a number, or a ring is not closed, or it is so small
    /// that its edges may have no length in the precision of the calculation.
    bool uncertain = false;

    explicit RingsExtent(const GeometryView & geometry)
    {
        /// An extent above this guarantees an edge whose squared length does not underflow.
        constexpr Float64 min_extent = 1e-140;

        bool all_numbers = true;
        for (const Part & part : geometry.parts)
        {
            /// A ring of less than two points has no vectors.
            const size_t size = part.size;
            if (size < 2)
                continue;

            const Point * data = part.data;
            Float64 ring_min_x = std::numeric_limits<Float64>::infinity();
            Float64 ring_max_x = -std::numeric_limits<Float64>::infinity();
            Float64 ring_min_y = std::numeric_limits<Float64>::infinity();
            Float64 ring_max_y = -std::numeric_limits<Float64>::infinity();
            Detail::accumulateExtent(data, size, ring_min_x, ring_max_x, ring_min_y, ring_max_y, all_numbers);

            const Float64 width = ring_max_x - ring_min_x;
            const Float64 height = ring_max_y - ring_min_y;
            if (width == 0 && height == 0)
            {
                /// All points are the same: no vectors.
                continue;
            }

            if (!(width > min_extent || height > min_extent) || !(data[0] == data[size - 1]))
            {
                uncertain = true;
                continue;
            }

            has_vectors = true;
            min_x = std::min(min_x, ring_min_x);
            max_x = std::max(max_x, ring_max_x);
            min_y = std::min(min_y, ring_min_y);
            max_y = std::max(max_y, ring_max_y);
        }

        if (!all_numbers || !(std::isfinite(min_x) && std::isfinite(max_x) && std::isfinite(min_y) && std::isfinite(max_y)))
            uncertain = uncertain || has_vectors || !all_numbers;
    }

    /// How far from an extreme the nearest first point of a vector can be.
    [[nodiscard]] Float64 slack() const { return 1e-12 * ((max_x - min_x) + (max_y - min_y)) + 1e-150; }
};

/// `low` and everything below it is less than `high` and everything above it, and not equal to it within the tolerance.
bool certainlyLess(Float64 low, Float64 high)
{
    return low < high && !Math::equals(low, high);
}

/// The geometries certainly have different sets of vectors.
bool certainlyDifferentVectors(const RingsExtent & a, const RingsExtent & b)
{
    if (a.uncertain || b.uncertain)
        return false;

    /// Only one of them has vectors.
    if (a.has_vectors != b.has_vectors)
        return true;
    if (!a.has_vectors)
        return false;

    /// A vector of one geometry starts beyond the range of the first points of the vectors of the other one.
    const Float64 slack_a = a.slack();
    const Float64 slack_b = b.slack();
    return certainlyLess(a.min_x + slack_a, b.min_x) || certainlyLess(b.min_x + slack_b, a.min_x)
        || certainlyLess(b.max_x, a.max_x - slack_a) || certainlyLess(a.max_x, b.max_x - slack_b)
        || certainlyLess(a.min_y + slack_a, b.min_y) || certainlyLess(b.min_y + slack_b, a.min_y)
        || certainlyLess(b.max_y, a.max_y - slack_a) || certainlyLess(a.max_y, b.max_y - slack_b);
}

bool equalsArealCartesian(const GeometryView & a, const GeometryView & b)
{
    /// Most pairs of geometries differ already by where they are.
    if (certainlyDifferentVectors(RingsExtent(a), RingsExtent(b)))
        return false;

    if (!Math::equals(area<Cartesian>(a), area<Cartesian>(b)))
        return false;

    /// The vectors of small geometries are kept on the stack.
    Detail::Scratch scratch;
    CollectedVector * vectors1 = scratch.allocate<CollectedVector>(pointCount(a));
    CollectedVector * vectors2 = scratch.allocate<CollectedVector>(pointCount(b));
    const size_t size = collectVectors(a, vectors1);
    if (size != collectVectors(b, vectors2))
        return false;

    sortVectors(a, vectors1, size);
    sortVectors(b, vectors2, size);
    return std::equal(vectors1, vectors1 + size, vectors2);
}

/// The relation of two sets of points: which points of one set are in the other one.
template <typename CS>
class MultiPointRelation
{
public:
    explicit MultiPointRelation(RelateResult & result_) : result(result_) {}

    void apply(PointsView points1, PointsView points2)
    {
        if (points1.empty() && points2.empty())
            return;

        if (points1.empty())
        {
            result.update(RelateField::Exterior, RelateField::Interior, '0');
            return;
        }

        if (points2.empty())
        {
            result.update(RelateField::Interior, RelateField::Exterior, '0');
            return;
        }

        /// The smaller set is sorted first.
        if (points1.size() < points2.size())
            searchBoth(false, points1, points2);
        else
            searchBoth(true, points2, points1);

        result.update(RelateField::Exterior, RelateField::Exterior, '2');
    }

private:
    RelateResult & result;

    [[nodiscard]] bool mayLearn() const
    {
        return result.mayUpdate(RelateField::Interior, RelateField::Interior, '0')
            || result.mayUpdate(RelateField::Interior, RelateField::Exterior, '0')
            || result.mayUpdate(RelateField::Exterior, RelateField::Interior, '0');
    }

    void searchBoth(bool transpose, PointsView first_sorted, PointsView first_iterated)
    {
        if (mayLearn())
        {
            const bool is_disjoint = search(transpose, first_sorted, first_iterated);
            if (is_disjoint || result.interrupt)
                return;
        }

        if (mayLearn())
            search(!transpose, first_iterated, first_sorted);
    }

    /// Looks the points of `iterated` up in `sorted`. Returns true if none is found.
    bool search(bool transpose, PointsView sorted, PointsView iterated)
    {
        Vector<Point> sorted_points(sorted.begin(), sorted.end());
        sortPoints<CS>(sorted_points);

        bool found_inside = false;
        bool found_outside = false;
        for (const Point & point : iterated)
        {
            if (containsPoint<CS>(sorted_points, point))
                found_inside = true;
            else
                found_outside = true;

            if (found_inside && found_outside)
                break;
        }

        if (found_inside)
        {
            result.update(RelateField::Interior, RelateField::Interior, '0', transpose);
            if (found_outside)
                result.update(RelateField::Exterior, RelateField::Interior, '0', transpose);
        }
        else
        {
            result.update(RelateField::Interior, RelateField::Exterior, '0', transpose);
            result.update(RelateField::Exterior, RelateField::Interior, '0', transpose);
        }

        return !found_inside;
    }
};

}

template <typename CS>
bool intersects(const GeometryView & a, const GeometryView & b)
{
    const TrigCacheFor<CS> trig_cache(pointCount(a) + pointCount(b));

    if (typeOrder(a.type) > typeOrder(b.type))
        return !disjointOrdered<CS>(b, a);
    return !disjointOrdered<CS>(a, b);
}

template <typename CS>
bool within(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension != Dimension::Areal || b.dimension != Dimension::Areal)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The predicate `within` is implemented only for areal geometries");
    return relateAreal<CS>(a, b, relate_mask_within);
}

template <typename CS>
bool coveredBy(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension != Dimension::Areal || b.dimension != Dimension::Areal)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The predicate `coveredBy` is implemented only for areal geometries");
    return relateAreal<CS>(a, b, relate_mask_covered_by);
}

template <>
bool equals<Cartesian>(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension != b.dimension)
        return false;

    switch (a.dimension)
    {
        case Dimension::Areal:
            return equalsArealCartesian(a, b);

        case Dimension::Linear:
            /// The relation is found with the arguments in the order of their types.
            if (typeOrder(a.type) > typeOrder(b.type))
                return relateLinear<Cartesian>(b, a, relate_mask_equals);
            return relateLinear<Cartesian>(a, b, relate_mask_equals);

        case Dimension::Pointlike:
        {
            if (a.type == GeometryType::Point && b.type == GeometryType::Point)
                return PointEquals<Cartesian>::apply(pointsOf(a)[0], pointsOf(b)[0]);
            if (a.type == GeometryType::Point || b.type == GeometryType::Point)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The predicate `equals` is not implemented for a point and a set of points");

            RelateResult result(relate_mask_equals);
            MultiPointRelation<Cartesian>(result).apply(pointsOf(a), pointsOf(b));
            return result.result();
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected kinds of geometries");
}

template bool intersects<Cartesian>(const GeometryView &, const GeometryView &);
template bool within<Cartesian>(const GeometryView &, const GeometryView &);
template bool coveredBy<Cartesian>(const GeometryView &, const GeometryView &);

template bool intersects<Spherical>(const GeometryView &, const GeometryView &);
template bool within<Spherical>(const GeometryView &, const GeometryView &);
template bool coveredBy<Spherical>(const GeometryView &, const GeometryView &);

}

}
