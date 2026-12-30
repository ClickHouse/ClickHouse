#include <Common/Geometry/Relate.h>

#include <Common/Exception.h>
#include <Common/Geometry/BoxPredicates.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/RelateAreal.h>
#include <Common/Geometry/RelateLinear.h>
#include <Common/Geometry/RelateLinearTurns.h>
#include <Common/Geometry/RelatePartition.h>
#include <Common/Geometry/RelatePoints.h>
#include <Common/Geometry/RelateSegments.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SortLikeStd.h>
#include <Common/Geometry/SphericalTraverseStrategies.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/TraverseScratch.h>
#include <Common/Geometry/TraverseStrategies.h>
#include <base/defines.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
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

/// Sorts points of the plane by the plain order of their coordinates, which is fast, and tells whether it is the order
/// of `PointLess`: it is so if no two different coordinates that `PointLess` compares are equal within the tolerance
/// (such values would be neighbours in the plain order). Then `PointLess` is an ordering of these points, and every
/// sort by it gives this order, up to the order of equal points.
/// Returns false if it is not so, or if a coordinate is not a number: the points are left in an unspecified order.
bool sortPointsInPlainOrder(Vector<Point> & points)
{
    const size_t size = points.size();

    bool all_numbers = true;
    for (const Point & point : points)
        all_numbers &= !std::isnan(point.x) && !std::isnan(point.y);
    if (!all_numbers)
        return false;

    sortLikeStdWithOrdering(points.data(), points.data() + size, [](const Point & left, const Point & right)
    {
        return left.x != right.x ? left.x < right.x : left.y < right.y;
    });

    for (size_t i = 1; i < size; ++i)
    {
        const Point & previous = points[i - 1];
        const Point & current = points[i];
        if (previous.x != current.x)
        {
            if (Math::equals(previous.x, current.x))
                return false;
        }
        else if (previous.y != current.y)
        {
            if (Math::equals(previous.y, current.y))
                return false;
        }
    }
    return true;
}

/// Sorts points by `PointLess`, as `std::sort` does. `points` are the points of `source` in the same order.
/// Returns false if `std::sort` makes nothing of them (see `SortLikeStd.h`).
template <typename CS>
bool sortPoints(Vector<Point> & points, PointsView source)
{
    const auto less = [](const Point & left, const Point & right) { return PointLess<CS>::apply(left, right); };
    const size_t size = points.size();

    if constexpr (std::is_same_v<CS, Cartesian>)
    {
        /// Many points are sorted by the plain order of the coordinates if it is the same order.
        if (size > Detail::max_size_for_insertion_sort)
        {
            if (sortPointsInPlainOrder(points))
                return true;
            /// Back to the initial order: the result of the sort depends on it.
            std::copy(source.begin(), source.end(), points.begin());
        }
    }

    return sortLikeStd(points.data(), points.data() + size, less) == SortLikeStdResult::LikeStd;
}

/// The bits of all coordinates of a set of points, combined in a way that does not depend on the order of the points.
/// A checksum: the products and the sums wrap around on purpose.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 fingerprintOfPointSet(PointsView points)
{
    UInt64 sum = 0;
    for (const Point & point : points)
        sum += std::bit_cast<UInt64>(point.x) * 0x9E3779B97F4A7C15ULL + std::bit_cast<UInt64>(point.y);
    return sum;
}

/// Two sets of the same number of points in the plane are the same points, possibly in another order
/// (the usual case of equal sets), and `PointLess` is an ordering of them.
bool sameSetOfPointsInPlainOrder(PointsView points1, PointsView points2)
{
    /// Sets of different points are told apart at once, most of the time.
    if (fingerprintOfPointSet(points1) != fingerprintOfPointSet(points2))
        return false;

    Vector<Point> sorted1(points1.begin(), points1.end());
    Vector<Point> sorted2(points2.begin(), points2.end());
    if (!sortPointsInPlainOrder(sorted1) || !sortPointsInPlainOrder(sorted2))
        return false;

    for (size_t i = 0; i < sorted1.size(); ++i)
        if (std::bit_cast<UInt64>(sorted1[i].x) != std::bit_cast<UInt64>(sorted2[i].x)
            || std::bit_cast<UInt64>(sorted1[i].y) != std::bit_cast<UInt64>(sorted2[i].y))
            return false;
    return true;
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
    sortPoints<CS>(sorted_points, points1);

    for (const Point & point : points2)
        if (containsPoint<CS>(sorted_points, point))
            return false;
    return true;
}

/// The number of segments of the lines, as they are counted where every segment is looked at on its own:
/// a line of one point is a segment without length.
size_t segmentCount(const GeometryView & linear)
{
    size_t count = 0;
    for (const Part & line : linear.parts)
        count += line.size == 1 ? 1 : (line.size == 0 ? 0 : line.size - 1);
    return count;
}

/// The points of a set and the segments of lines in the plane, for `PairPartition`: the boxes and the tests
/// of Boost.Geometry for a point and for a segment.
struct PlanePointsAndSegments
{
    const Point * points = nullptr;
    const Detail::PlaneSegment * segments = nullptr;
    /// The margin of the shortcuts of `PlaneSegment::overlaps`, if all coordinates are numbers that are not too large:
    /// then so are the bounds of every box of the partition, and they are ordered (a box is made of coordinates
    /// of the items and of half-sums of its bounds). A negative number otherwise.
    Float64 shortcut_margin = -1;
    /// The margin of `PlaneSegment::canHavePoint`.
    Float64 point_margin = std::numeric_limits<Float64>::infinity();

    void expandFirst(Box & box, UInt32 index) const { expand(box, points[index]); }

    void expandSecond(Box & box, UInt32 index) const
    {
        /// The box of the segment is made first: it matters if a coordinate is not a number.
        const Detail::PlaneSegment & segment = segments[index];
        Box segment_box(*segment.first, *segment.first);
        expand(segment_box, *segment.second);
        expand(box, segment_box);
    }

    /// `EnvelopeStrategy<Cartesian>::covers`, without branches: where a point goes is not predictable.
    [[nodiscard]] bool overlapsFirst(const Box & box, UInt32 index) const
    {
        using Detail::flag;
        const Point & point = points[index];
        return (flag(point.x >= box.min_corner.x) & flag(point.x <= box.max_corner.x)
            & flag(point.y >= box.min_corner.y) & flag(point.y <= box.max_corner.y)) != 0;
    }

    [[nodiscard]] bool overlapsSecond(const Box & box, UInt32 index) const { return segments[index].overlaps(box, shortcut_margin); }

    [[nodiscard]] bool visit(UInt32 first, UInt32 second) const
    {
        const Point & point = points[first];
        const Detail::PlaneSegment & segment = segments[second];
        if (!segment.canHavePoint(point, point_margin))
            return false;
        const Point ends[2] = {*segment.first, *segment.second};
        return pointOnLine<Cartesian>(point, PointsView(ends, 2));
    }
};

/// The same on the sphere.
struct SpherePointsAndSegments
{
    const Point * points = nullptr;
    const Detail::SphereSegment * segments = nullptr;
    Detail::SphereBoxTrig box_trig;

    void expandFirst(Box & box, UInt32 index) const { Detail::expandSphereBoxByPoint(box, points[index]); }

    void expandSecond(Box & box, UInt32 index) const { SegmentEnvelope<Spherical>::expandBox(box, segments[index].envelope); }

    [[nodiscard]] bool overlapsFirst(const Box & box, UInt32 index) const { return Detail::sphereBoxCovers(box, points[index]); }

    [[nodiscard]] bool overlapsSecond(const Box & box, UInt32 index) { return segments[index].overlaps(box, box_trig); }

    [[nodiscard]] bool visit(UInt32 first, UInt32 second) const
    {
        const Point & point = points[first];
        const Detail::SphereSegment & segment = segments[second];
        if (PointInRing<Spherical>::certainlyOutside(segment.bounds, PointInRing<Spherical>::probe(point)))
            return false;
        return pointOnLine<Spherical>(point, PointsView(segment.points, 2));
    }
};

/// The segments of the lines, as items of the partition.
Vector<Detail::PlaneSegment> segmentsOf(const GeometryView & linear, size_t segment_count)
{
    Vector<Detail::PlaneSegment> segments;
    segments.reserve(segment_count);
    for (const Part & line : linear.parts)
    {
        if (line.size == 1)
            segments.push_back(Detail::PlaneSegment{line.data, line.data});
        for (size_t i = 1; i < line.size; ++i)
            segments.push_back(Detail::PlaneSegment{line.data + i - 1, line.data + i});
    }
    return segments;
}

/// The same for arcs. The functions of the latitude of a point are found once for the two arcs that meet in it.
Vector<Detail::SphereSegment> arcsOf(const GeometryView & linear, size_t segment_count)
{
    using LatitudeTrig = Detail::SphereSegment::LatitudeTrig;

    Vector<Detail::SphereSegment> segments;
    segments.reserve(segment_count);
    for (const Part & line : linear.parts)
    {
        if (line.size == 0)
            continue;

        LatitudeTrig trig(line.data[0]);
        if (line.size == 1)
            segments.emplace_back(line.data[0], line.data[0], trig, trig);
        for (size_t i = 1; i < line.size; ++i)
        {
            const LatitudeTrig next_trig(line.data[i]);
            segments.emplace_back(line.data[i - 1], line.data[i], trig, next_trig);
            trig = next_trig;
        }
    }
    return segments;
}

/// Many points against many segments in the plane: the pairs to compare are found by `PairPartition`.
bool disjointManyPointsLinearInPlane(PointsView points, const GeometryView & linear, size_t segment_count)
{
    Detail::PlaneExtent extent_points;
    bool all_numbers = true;
    Detail::accumulateExtent(points.data(), points.size(), extent_points.min_x, extent_points.max_x, extent_points.min_y, extent_points.max_y, all_numbers);
    extent_points.usable = all_numbers;
    const Detail::PlaneExtent extent_lines = Detail::planeExtent(linear);

    /// Sets that are apart in `x` have no pair to find, whichever pairs are compared.
    if (extent_points.usable && extent_lines.usable && Detail::certainlyApartInX(extent_points, extent_lines))
        return true;

    const Vector<Detail::PlaneSegment> segments = segmentsOf(linear, segment_count);

    PlanePointsAndSegments policy{points.data(), segments.data()};
    Detail::PairPartition<PlanePointsAndSegments> partition(policy);

    /// The box of everything is the ranges of all coordinates, if all of them are numbers.
    if (extent_points.usable && extent_lines.usable)
    {
        const Box total(
            Point(std::min(extent_points.min_x, extent_lines.min_x), std::min(extent_points.min_y, extent_lines.min_y)),
            Point(std::max(extent_points.max_x, extent_lines.max_x), std::max(extent_points.max_y, extent_lines.max_y)));

        /// The margins are taken of the largest coordinate.
        const Float64 magnitude = std::max(
            {std::fabs(total.min_corner.x), std::fabs(total.max_corner.x), std::fabs(total.min_corner.y), std::fabs(total.max_corner.y)});
        policy.point_margin = Detail::PlaneSegment::margin(magnitude);
        if (magnitude <= Detail::PlaneSegment::max_magnitude_for_shortcuts)
            policy.shortcut_margin = policy.point_margin;

        return !partition.run(points.size(), segments.size(), &total);
    }
    return !partition.run(points.size(), segments.size());
}

/// Many points against many segments.
template <typename CS>
bool disjointManyPointsLinear(PointsView points, const GeometryView & linear, size_t segment_count)
{
    if constexpr (std::is_same_v<CS, Spherical>)
    {
        const Vector<Detail::SphereSegment> segments = arcsOf(linear, segment_count);
        SpherePointsAndSegments policy{points.data(), segments.data(), {}};
        Detail::PairPartition<SpherePointsAndSegments> partition(policy);
        return !partition.run(points.size(), segments.size());
    }
    else
    {
        return disjointManyPointsLinearInPlane(points, linear, segment_count);
    }
}

template <typename CS>
bool disjointMultiPointLinear(PointsView points, const GeometryView & linear)
{
    /// Of a few points or a few segments every pair is compared.
    if (points.size() > 16)
    {
        const size_t segment_count = segmentCount(linear);
        if (segment_count > 16)
            return disjointManyPointsLinear<CS>(points, linear, segment_count);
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

/// The box of the exterior ring of a polygon, extended by the smallest noticeable amount: a point is looked for
/// in the polygon only if it is in this box.
template <typename CS>
Box boxOfExteriorRing(PointsView ring)
{
    Box box;
    bool is_found = false;
    if constexpr (std::is_same_v<CS, Cartesian>)
    {
        /// The smallest and the largest coordinates, found several at a time if all of them are numbers. They are
        /// the bounds that the comparisons one by one give, but for the sign of a bound that is zero,
        /// and the extension makes the same number of both zeros.
        Float64 min_x = std::numeric_limits<Float64>::infinity();
        Float64 max_x = -std::numeric_limits<Float64>::infinity();
        Float64 min_y = std::numeric_limits<Float64>::infinity();
        Float64 max_y = -std::numeric_limits<Float64>::infinity();
        bool all_numbers = true;
        Detail::accumulateExtent(ring.data(), ring.size(), min_x, max_x, min_y, max_y, all_numbers);
        if (all_numbers)
        {
            box = Box(Point(min_x, min_y), Point(max_x, max_y));
            is_found = true;
        }
    }
    if (!is_found)
        box = EnvelopeStrategy<CS>::envelope(ring);
    expandByEpsilon(box);
    return box;
}

/// A point of the set is in the box: `EnvelopeStrategy<Cartesian>::covers` for some of the points.
/// Most of the time none is, and it is found by a pass without branches, several points at a time.
bool anyPointInPlaneBox(PointsView points, const Box & box)
{
    using Detail::flag;
    UInt32 any = 0;
    for (const Point & point : points)
        any |= flag(point.x >= box.min_corner.x) & flag(point.x <= box.max_corner.x)
            & flag(point.y >= box.min_corner.y) & flag(point.y <= box.max_corner.y);
    return any != 0;
}

/// A polygon of a multi-polygon as an item of `PairPartition`: its rings (a range of the parts of the geometry)
/// and its box.
struct PolygonItem
{
    Box box;
    UInt32 begin = 0;
    UInt32 end = 0;
};

/// The points of a set and the polygons of a multi-polygon, for `PairPartition`: a polygon is known by its box
/// until a point in the box is found.
template <typename CS>
struct PointsAndPolygons
{
    const Point * points = nullptr;
    const PolygonItem * polygons = nullptr;
    std::span<const Part> parts;

    void expandFirst(Box & box, UInt32 index) const
    {
        if constexpr (std::is_same_v<CS, Cartesian>)
            expand(box, points[index]);
        else
            Detail::expandSphereBoxByPoint(box, points[index]);
    }

    void expandSecond(Box & box, UInt32 index) const
    {
        if constexpr (std::is_same_v<CS, Cartesian>)
            expand(box, polygons[index].box);
        else
            SegmentEnvelope<Spherical>::expandBox(box, polygons[index].box);
    }

    [[nodiscard]] bool overlapsFirst(const Box & box, UInt32 index) const
    {
        const Point & point = points[index];
        if constexpr (std::is_same_v<CS, Cartesian>)
        {
            using Detail::flag;
            return (flag(point.x >= box.min_corner.x) & flag(point.x <= box.max_corner.x)
                & flag(point.y >= box.min_corner.y) & flag(point.y <= box.max_corner.y)) != 0;
        }
        else
        {
            return Detail::sphereBoxCovers(box, point);
        }
    }

    [[nodiscard]] bool overlapsSecond(const Box & box, UInt32 index) const
    {
        const Box & polygon_box = polygons[index].box;
        if constexpr (std::is_same_v<CS, Cartesian>)
        {
            using Detail::flag;
            return (flag(polygon_box.max_corner.x < box.min_corner.x) | flag(polygon_box.min_corner.x > box.max_corner.x)
                | flag(polygon_box.max_corner.y < box.min_corner.y) | flag(polygon_box.min_corner.y > box.max_corner.y)) == 0;
        }
        else
        {
            return !SegmentEnvelope<Spherical>::disjoint(polygon_box, box);
        }
    }

    [[nodiscard]] bool visit(UInt32 first, UInt32 second) const
    {
        const Point & point = points[first];
        const PolygonItem & polygon = polygons[second];
        if (!EnvelopeStrategy<CS>::covers(polygon.box, point))
            return false;
        /// A ring of less than four points has nothing inside and nothing on it.
        if (parts[polygon.begin].size < 4)
            return false;
        return pointInGeometry<CS>(point, GeometryView{Dimension::Areal, parts.subspan(polygon.begin, polygon.end - polygon.begin), GeometryType::Polygon}) >= 0;
    }
};

/// Many points against many polygons: the pairs of a point and a polygon to look at are found by `PairPartition`,
/// with the boxes of the polygons. Returns false if a box cannot be found here as Boost.Geometry finds it:
/// the box of a polygon on the sphere that has holes and no exterior ring.
template <typename CS>
bool disjointManyPointsManyPolygons(PointsView points, const GeometryView & areal, size_t polygon_count, bool & disjoint)
{
    const auto & parts = areal.parts;

    Vector<PolygonItem> polygons;
    polygons.reserve(polygon_count);

    size_t begin = 0;
    while (begin < parts.size())
    {
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;

        /// The box of a polygon is the one of its exterior ring; without it, of the holes; without any point it is
        /// the box that has nothing. Then it is extended by the smallest noticeable amount.
        PolygonItem polygon;
        polygon.begin = static_cast<UInt32>(begin);
        polygon.end = static_cast<UInt32>(end);
        const Part & outer = parts[begin];
        if (outer.size != 0)
        {
            polygon.box = boxOfExteriorRing<CS>(outer.points());
        }
        else
        {
            if constexpr (std::is_same_v<CS, Cartesian>)
            {
                polygon.box = envelope(GeometryView{Dimension::Areal, parts.subspan(begin, end - begin), GeometryType::Polygon});
            }
            else
            {
                for (size_t i = begin + 1; i < end; ++i)
                    if (parts[i].size != 0)
                        return false;
                polygon.box = inverseBox();
            }
            expandByEpsilon(polygon.box);
        }
        polygons.push_back(polygon);

        begin = end;
    }

    PointsAndPolygons<CS> policy{points.data(), polygons.data(), parts};
    Detail::PairPartition<PointsAndPolygons<CS>> partition(policy);
    disjoint = !partition.run(points.size(), polygons.size());
    return true;
}

template <typename CS>
bool disjointMultiPointAreal(PointsView points, const GeometryView & areal)
{
    if (points.empty())
        return true;

    const auto & parts = areal.parts;

    /// Of many points and many polygons of a multi-polygon not every pair is looked at.
    if (areal.type == GeometryType::MultiPolygon && points.size() > 16 && parts.size() > 16)
    {
        size_t polygon_count = 0;
        for (size_t i = 0; i < parts.size(); ++i)
            polygon_count += i == 0 || parts[i].starts_polygon;

        bool disjoint = false;
        if (polygon_count > 16 && parts.size() <= std::numeric_limits<UInt32>::max() && disjointManyPointsManyPolygons<CS>(points, areal, polygon_count, disjoint))
            return disjoint;
    }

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
            const Box box = boxOfExteriorRing<CS>(outer.points());

            bool can_have_point = true;
            if constexpr (std::is_same_v<CS, Cartesian>)
                can_have_point = anyPointInPlaneBox(points, box);

            if (can_have_point)
            {
                const GeometryView polygon{Dimension::Areal, parts.subspan(begin, end - begin), GeometryType::Polygon};
                for (const Point & point : points)
                    if (EnvelopeStrategy<CS>::covers(box, point) && pointInGeometry<CS>(point, polygon) >= 0)
                        return false;
            }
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
        if (a.dimension != Dimension::Pointlike && b.dimension != Dimension::Pointlike && !Detail::extentsCertainlyOverlap(a, b))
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
            {
                collection[size] = vector;
                ++size;
            }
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

/// `ring_ends`, if given, receives the number of vectors after every ring.
size_t collectVectors(const GeometryView & geometry, CollectedVector * collection, UInt32 * ring_ends = nullptr)
{
    size_t size = 0;
    for (size_t i = 0; i < geometry.parts.size(); ++i)
    {
        size = collectVectors(geometry.parts[i].points(), collection, size);
        if (ring_ends)
            ring_ends[i] = static_cast<UInt32>(size);
    }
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
        if (std::isnan(vector.x) || std::isnan(vector.y) || std::isnan(vector.dx) || std::isnan(vector.dy))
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

/// The general case: the same call of the sort as Boost.Geometry makes, from the same initial order
/// (the vectors are collected again). Returns false if `std::sort` makes nothing of these vectors.
bool sortVectorsLikeStd(const GeometryView & geometry, CollectedVector * vectors, size_t size)
{
    collectVectors(geometry, vectors);
    const auto less = [](const CollectedVector & left, const CollectedVector & right) { return left < right; };
    return sortLikeStd(vectors, vectors + size, less) == SortLikeStdResult::LikeStd;
}

bool sortVectors(const GeometryView & geometry, CollectedVector * vectors, size_t size)
{
    return sortVectorsByGroups(vectors, size) || sortVectorsLikeStd(geometry, vectors, size);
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

        /// The length of an edge is found from the squares of the differences of its coordinates. If they overflow,
        /// the edges have no directions, all of them are joined into one vector, and the extremes tell nothing.
        if (has_vectors && !(min_x >= -max_coordinate && max_x <= max_coordinate && min_y >= -max_coordinate && max_y <= max_coordinate))
            uncertain = true;
    }

    /// The square of a difference of two coordinates up to this magnitude is a number.
    static constexpr Float64 max_coordinate = 1e150;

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

/// The same vectors bit by bit: the same numbers, where zeros of different signs are different numbers.
bool sameBits(const CollectedVector * vectors1, const CollectedVector * vectors2, size_t size)
{
    static_assert(sizeof(CollectedVector) == 4 * sizeof(Float64));
    /// NOLINTNEXTLINE(bugprone-suspicious-memory-comparison, cert-exp42-c, cert-flp37-c): the representations are what is compared.
    return std::memcmp(vectors1, vectors2, size * sizeof(CollectedVector)) == 0;
}

/// The vectors of a ring are the vectors of another ring, from another first vector on: the same numbers, bit by bit.
bool isRotationOf(const CollectedVector * ring1, const CollectedVector * ring2, size_t size)
{
    if (sameBits(ring1, ring2, size))
        return true;

    /// The first vector of the second ring can be found at several places of the first ring only if the ring
    /// goes along the same edge several times; a few places are tried.
    size_t attempts = 0;
    for (size_t shift = 1; shift < size && attempts < 4; ++shift)
    {
        if (!sameBits(ring1 + shift, ring2, 1))
            continue;
        ++attempts;
        if (sameBits(ring1 + shift, ring2, size - shift) && sameBits(ring1, ring2 + (size - shift), shift))
            return true;
    }
    return false;
}

/// The two collections are the same vectors ring by ring, up to the first vector of every ring.
bool sameVectorsByRings(
    const CollectedVector * vectors1, const UInt32 * ring_ends1, size_t ring_count1,
    const CollectedVector * vectors2, const UInt32 * ring_ends2, size_t ring_count2)
{
    size_t ring1 = 0;
    size_t ring2 = 0;
    size_t begin1 = 0;
    size_t begin2 = 0;
    while (true)
    {
        /// The next rings that have vectors.
        while (ring1 < ring_count1 && ring_ends1[ring1] == begin1)
            ++ring1;
        while (ring2 < ring_count2 && ring_ends2[ring2] == begin2)
            ++ring2;

        if (ring1 == ring_count1 || ring2 == ring_count2)
            return ring1 == ring_count1 && ring2 == ring_count2;

        const size_t size = ring_ends1[ring1] - begin1;
        if (size != ring_ends2[ring2] - begin2 || !isRotationOf(vectors1 + begin1, vectors2 + begin2, size))
            return false;

        begin1 = ring_ends1[ring1];
        begin2 = ring_ends2[ring2];
        ++ring1;
        ++ring2;
    }
}

bool hasNotNumbers(const CollectedVector * vectors, size_t size)
{
    for (size_t i = 0; i < size; ++i)
        if (std::isnan(vectors[i].x) || std::isnan(vectors[i].y) || std::isnan(vectors[i].dx) || std::isnan(vectors[i].dy))
            return true;
    return false;
}

/// The areas of two rings, each as `ringArea<Cartesian>` finds it: the sum of `(x1 + x2) * (y1 - y2)` over the segments,
/// halved; a ring of less than four points has no area. The additions of a sum are done one by one, in the order
/// of the segments, so each sum is a chain of operations that wait for one another. The two chains do not wait
/// for each other: in one loop they take the time of one.
void areasOfTwoRings(PointsView ring1, PointsView ring2, Float64 & area1, Float64 & area2)
{
    constexpr size_t min_ring_size = 4;
    const Point * points1 = ring1.data();
    const Point * points2 = ring2.data();
    const size_t size1 = ring1.size() < min_ring_size ? 0 : ring1.size();
    const size_t size2 = ring2.size() < min_ring_size ? 0 : ring2.size();

    Float64 sum1 = 0;
    Float64 sum2 = 0;
    size_t i = 1;
    for (const size_t common_size = std::min(size1, size2); i < common_size; ++i)
    {
        sum1 += (points1[i - 1].x + points1[i].x) * (points1[i - 1].y - points1[i].y);
        sum2 += (points2[i - 1].x + points2[i].x) * (points2[i - 1].y - points2[i].y);
    }
    for (size_t j = i; j < size1; ++j)
        sum1 += (points1[j - 1].x + points1[j].x) * (points1[j - 1].y - points1[j].y);
    for (size_t j = i; j < size2; ++j)
        sum2 += (points2[j - 1].x + points2[j].x) * (points2[j - 1].y - points2[j].y);

    area1 = sum1 / 2;
    area2 = sum2 / 2;
}

/// Two areal geometries in the plane have the same vectors. The areas and the places of the geometries are compared
/// before it; it is apart from that, and not inlined into it, because of its large frame (the vectors of small
/// geometries are kept on the stack), which the geometries that are told apart by the first tests do not need.
NO_INLINE bool equalVectors(const GeometryView & a, const GeometryView & b, Detail::RelateDiagnostics * diagnostics)
{
    Detail::Scratch scratch;
    CollectedVector * vectors1 = scratch.allocate<CollectedVector>(pointCount(a));
    CollectedVector * vectors2 = scratch.allocate<CollectedVector>(pointCount(b));
    UInt32 * ring_ends1 = scratch.allocate<UInt32>(a.parts.size());
    UInt32 * ring_ends2 = scratch.allocate<UInt32>(b.parts.size());
    const size_t size = collectVectors(a, vectors1, ring_ends1);
    if (size != collectVectors(b, vectors2, ring_ends2))
        return false;

    /// The same polygons, stored the same way (the usual case of equal geometries): the two sets are the same
    /// numbers in the same order, and so they are after the same sort. The geometries are equal, unless a vector
    /// has a number that is not a number: it is not equal to anything, itself included.
    if (sameBits(vectors1, vectors2, size))
        return !hasNotNumbers(vectors1, size);

    bool defined1 = false;
    bool defined2 = false;
    if (sameVectorsByRings(vectors1, ring_ends1, a.parts.size(), vectors2, ring_ends2, b.parts.size()))
    {
        /// The same polygons from other first points of their rings: the two sets are the same numbers. If the comparison
        /// is an ordering of them (the sort by groups tells that), the sort of the other set gives the same order,
        /// up to the order of the vectors that the comparison does not tell apart, and those are equal to each other:
        /// the geometries are equal. If it is not, each set is sorted from its own initial order, and the results
        /// can differ. (The sort by groups looks only at which numbers there are: it goes the same way for both sets.)
        if (sortVectorsByGroups(vectors1, size))
            return true;
        defined1 = sortVectorsLikeStd(a, vectors1, size);
        defined2 = sortVectorsLikeStd(b, vectors2, size);
    }
    else
    {
        defined1 = sortVectors(a, vectors1, size);
        defined2 = sortVectors(b, vectors2, size);
    }

    if (diagnostics)
        diagnostics->undefined_vector_order = !(defined1 && defined2);
    return std::equal(vectors1, vectors1 + size, vectors2);
}

/// `equals` of two areal geometries in the plane.
bool equalsArealInPlane(const GeometryView & a, const GeometryView & b, Detail::RelateDiagnostics * diagnostics)
{
    const bool single_rings = a.parts.size() == 1 && b.parts.size() == 1;

    /// Two tests tell most geometries that are not equal, each with one pass over the points: by where they are,
    /// and by their areas. Either can go first; the one that is more likely to tell is tried first:
    /// geometries of many points whose first looks are at different places are compared by the places.
    const size_t point_count = single_rings ? a.parts[0].size + b.parts[0].size : pointCount(a) + pointCount(b);
    const bool places_first = point_count >= 64 && Detail::extentsLikelyDiffer(a, b);
    if (places_first && certainlyDifferentVectors(RingsExtent(a), RingsExtent(b)))
        return false;

    /// Geometries of different areas are not equal.
    /// The area of a geometry of one ring is the area of the ring (up to the sign of a zero, which does not matter here).
    Float64 area_a = 0;
    Float64 area_b = 0;
    if (single_rings)
    {
        areasOfTwoRings(a.parts[0].points(), b.parts[0].points(), area_a, area_b);
    }
    else
    {
        area_a = area<Cartesian>(a);
        area_b = area<Cartesian>(b);
    }
    if (!Math::equals(area_a, area_b))
        return false;

    /// Most geometries of the same area differ by where they are.
    if (!places_first && certainlyDifferentVectors(RingsExtent(a), RingsExtent(b)))
        return false;

    return equalVectors(a, b, diagnostics);
}

/// The relation of two sets of points: which points of one set are in the other one.
template <typename CS>
class MultiPointRelation
{
public:
    MultiPointRelation(RelateResult & result_, Detail::RelateDiagnostics * diagnostics_) : result(result_), diagnostics(diagnostics_) {}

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

        if constexpr (std::is_same_v<CS, Cartesian>)
        {
            /// The same points in another order: sorted by `PointLess`, which is an ordering of them, either set is
            /// in the plain order, up to the order of equal points, and every point of a set is found in the other one.
            /// This is all that the searches below would tell, and it is found without them.
            if (points1.size() == points2.size() && sameSetOfPointsInPlainOrder(points1, points2))
            {
                if (mayLearn())
                    result.update(RelateField::Interior, RelateField::Interior, '0');
                result.update(RelateField::Exterior, RelateField::Exterior, '2');
                return;
            }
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
    Detail::RelateDiagnostics * diagnostics;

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
        const bool defined = sortPoints<CS>(sorted_points, sorted);
        if (diagnostics && !defined)
            diagnostics->undefined_point_order = true;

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

bool Detail::equalsInPlane(const GeometryView & a, const GeometryView & b, RelateDiagnostics * diagnostics)
{
    if (a.dimension != b.dimension)
        return false;

    switch (a.dimension)
    {
        case Dimension::Areal:
            return equalsArealInPlane(a, b, diagnostics);

        case Dimension::Linear:
            /// The relation is found with the arguments in the order of their types.
            if (typeOrder(a.type) > typeOrder(b.type))
                return Detail::relateLinear<Cartesian>(b, a, relate_mask_equals, diagnostics);
            return Detail::relateLinear<Cartesian>(a, b, relate_mask_equals, diagnostics);

        case Dimension::Pointlike:
        {
            if (a.type == GeometryType::Point && b.type == GeometryType::Point)
                return PointEquals<Cartesian>::apply(pointsOf(a)[0], pointsOf(b)[0]);
            if (a.type == GeometryType::Point || b.type == GeometryType::Point)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The predicate `equals` is not implemented for a point and a set of points");

            RelateResult result(relate_mask_equals);
            MultiPointRelation<Cartesian>(result, diagnostics).apply(pointsOf(a), pointsOf(b));
            return result.result();
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected kinds of geometries");
}

template <>
bool equals<Cartesian>(const GeometryView & a, const GeometryView & b)
{
    return Detail::equalsInPlane(a, b, nullptr);
}

template bool intersects<Cartesian>(const GeometryView &, const GeometryView &);
template bool within<Cartesian>(const GeometryView &, const GeometryView &);
template bool coveredBy<Cartesian>(const GeometryView &, const GeometryView &);

template bool intersects<Spherical>(const GeometryView &, const GeometryView &);
template bool within<Spherical>(const GeometryView &, const GeometryView &);
template bool coveredBy<Spherical>(const GeometryView &, const GeometryView &);

}

}
