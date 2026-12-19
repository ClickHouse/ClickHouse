#include <Common/Geometry/Subdivide.h>

#include <Common/Exception.h>
#include <Common/Geometry/ClipByBox.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <span>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

/// The depth of the division at which PostGIS stops.
constexpr size_t max_depth = 50;

/// The line of a cut: `x = value` or `y = value`.
struct Cut
{
    bool is_vertical = true;
    Float64 value = 0;

    [[nodiscard]] Float64 across(const Point & point) const { return is_vertical ? point.x : point.y; }
};

class Subdivider
{
public:
    Subdivider(size_t max_vertices_, Vector<Geometry> & result_) : max_vertices(max_vertices_), result(result_) {}

    /// The next piece of the result. A geometry of tens of millions of points has millions of pieces.
    Geometry & addPiece(GeometryType type)
    {
        growIfFullWithInterrupt(result);
        return result.emplace_back(type);
    }

    /// The first division of a polygon that has too many points: `rings` are its rings as they are given,
    /// and `polygon` has them closed and oriented. The line of the cut is found in the rings as they are given:
    /// of the vertices at the same distance from the middle PostGIS takes the first one.
    void dividePolygon(std::span<const PointsView> rings, const Detail::ClipRings & polygon)
    {
        /// PostGIS does not remove the first point of a ring of a half. Its rings of the halves are oriented as the rings
        /// here, and such a ring begins with the first segment of the given ring that is in the half: its first point
        /// is the first point of the given ring if the given ring has this orientation, and the second point otherwise.
        /// This point matters if it is on the segment between its neighbours.
        ring_starts.clear();
        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterrupt();
            const PointsView ring = rings[i];
            if (ring.size() < 3)
                continue;

            /// Without the last point if it is the first one.
            const size_t count = ring[0] == ring.back() ? ring.size() - 1 : ring.size();
            /// The nearest point of the ring that is not the point `from`, or `count` if there is no such point.
            auto other_point = [&](size_t from, bool is_forward)
            {
                size_t index = from;
                for (size_t step = 1; step < count; ++step)
                {
                    /// A ring can begin with millions of equal points.
                    checkInterruptAtStep(step);
                    if (is_forward)
                        index = index + 1 == count ? 0 : index + 1;
                    else
                        index = index == 0 ? count - 1 : index - 1;
                    if (!(ring[index] == ring[from]))
                        return index;
                }
                return count;
            };

            const bool is_exterior = i == 0;
            const bool is_clockwise = Detail::doubledClockwiseArea(ring) > 0;
            const size_t start = is_clockwise == is_exterior ? 0 : other_point(0, true);
            if (start == count)
                continue;
            const size_t previous = other_point(start, false);
            const size_t next = other_point(start, true);
            if (previous != count && next != count && isOnSegment(ring[previous], ring[next], ring[start]))
                ring_starts.push_back(ring[start]);
        }
        /// The points are only looked up, so the order of the equal ones does not matter.
        interruptibleSort(ring_starts.begin(), ring_starts.end(), [](const Point & a, const Point & b) { return isLess(a, b); });

        /// If the rings have common points is not known yet.
        Cut cut;
        if (findPolygonCut(rings, cut))
            cutPolygon(polygon, cut, 0, true);
        else
            writePolygon(polygon);
    }

    /// A polygon: its rings are closed and oriented, the exterior ring is the first one.
    /// `can_touch` tells that its rings can have common points. `touch_points` of its points are on the segment
    /// between their neighbours and are kept only for the cuts: PostGIS does not have them, so they are not counted
    /// and they are not in the piece.
    void dividePolygon(const Detail::ClipRings & polygon, size_t depth, bool can_touch, size_t touch_points)
    {
        if (polygon.points.empty())
            return;

        Cut cut;
        bool has_cut = false;
        if (polygon.points.size() - touch_points > max_vertices && depth < max_depth)
        {
            Vector<PointsView> rings(polygon.ringCount());
            for (size_t i = 0; i < rings.size(); ++i)
                rings[i] = polygon.ring(i);
            checkInterruptAfterPass(rings.size());
            has_cut = findPolygonCut(rings, cut);
        }

        if (has_cut)
            cutPolygon(polygon, cut, depth, can_touch);
        else if (touch_points == 0)
            writePolygon(polygon);
        else
        {
            Detail::ClipRings piece = polygon;
            checkInterruptAfterPass(piece.points.size());
            removeVerticesOnSegments(piece, false);
            writePolygon(piece);
        }
    }

    /// Divides the polygon by the line and then its halves further.
    void cutPolygon(const Detail::ClipRings & polygon, const Cut & cut, size_t depth, bool can_touch)
    {
        /// The halves are kept in the objects of this depth: the division of the first one would spoil shared ones.
        if (levels.size() <= depth)
            levels.resize(depth + 1);

        for (const bool keep_greater : {false, true})
        {
            /// Every level of the division goes through all points: a polygon of millions of points is divided for seconds.
            checkInterrupt(polygon.points.size());

            bool can_touch_in_half = can_touch;
            {
                Level & level = levels[depth];
                const Detail::ClipOutcome outcome
                    = clipper.clip(polygon, Detail::ClipHalfPlane{cut.is_vertical, cut.value, keep_greater}, level.rings);

                /// A ring of the half can go through a point more than once: a hole that touches the line of the cut
                /// is a part of the ring around it. The rings of the standard form are made of them, so that every
                /// polygon of the half is divided by itself and is a piece when it has few points. The points where
                /// the rings touch are kept: the next cut needs them.
                if (outcome.has_meeting_pieces || (outcome.has_joined_rings && can_touch))
                {
                    can_touch_in_half = Detail::normalizeRings(level.rings, true, level.normalized);
                    std::swap(level.rings, level.normalized);
                }
                Detail::assemblePolygons(level.rings, level.polygons);
            }

            /// The polygons of the half one by one. A deeper call can add levels, which moves the objects of this one,
            /// so no reference to them is kept over the call.
            const size_t polygon_count = levels[depth].polygons.polygonCount();
            for (size_t i = 0; i < polygon_count; ++i)
            {
                checkInterrupt();
                Detail::ClipRings child;
                std::swap(child, levels[depth].polygon);
                child.clear();
                {
                    const Geometry & polygons = levels[depth].polygons;
                    for (size_t part = polygons.polygonBegin(i); part < polygons.polygonEnd(i); ++part)
                    {
                        checkInterrupt();
                        const PointsView ring = polygons.part(part);
                        appendWithInterrupt(child.points, ring.data(), ring.data() + ring.size());
                        child.ring_ends.push_back(child.points.size());
                    }
                }
                const size_t touch_points = removeVerticesOnSegments(child, can_touch_in_half);
                dividePolygon(child, depth + 1, can_touch_in_half, touch_points);
                /// The memory of `child` is used again for the next polygon.
                std::swap(child, levels[depth].polygon);
            }
        }
    }

    /// The line that divides a polygon, as PostGIS chooses it: across the longer side of the bounding box, through
    /// the vertex that is the nearest to the middle of the box (the first one of such vertices), so that the cut adds
    /// less points. The vertex is looked for in the exterior ring, or, if the holes together have not less points
    /// than the exterior ring, in the hole with the biggest area (the last one of such holes). If the vertex is
    /// on a side of the box, the line goes through the middle of the box.
    /// Returns false if there is no line with points on both sides.
    static bool findPolygonCut(std::span<const PointsView> rings, Cut & cut)
    {
        Float64 low = 0;
        Float64 high = 0;
        if (!findLongerSide(rings, cut, low, high))
            return false;

        size_t chosen = 0;
        size_t hole_points = 0;
        for (size_t i = 1; i < rings.size(); ++i)
            hole_points += rings[i].size();
        checkInterruptAfterPass(rings.size());
        if (rings.size() > 1 && hole_points >= rings[0].size())
        {
            Float64 biggest_area = -1;
            for (size_t i = 1; i < rings.size(); ++i)
            {
                checkInterrupt();
                const Float64 area = std::abs(Detail::doubledClockwiseArea(rings[i]));
                if (area >= biggest_area)
                {
                    biggest_area = area;
                    chosen = i;
                }
            }
        }

        /// The halves are added: the sum can overflow.
        const Float64 middle = low / 2 + high / 2;
        cut.value = middle;
        Float64 nearest_distance = std::numeric_limits<Float64>::infinity();
        forEachWithInterrupt(rings[chosen], [&](const Point & point)
        {
            const Float64 distance = std::abs(cut.across(point) - middle);
            if (distance < nearest_distance)
            {
                nearest_distance = distance;
                cut.value = cut.across(point);
            }
        });

        /// PostGIS compares the coordinates with this tolerance here.
        constexpr Float64 tolerance = 1e-12;
        if (!(cut.value - low > tolerance && high - cut.value > tolerance))
            cut.value = middle;

        return cut.value > low && cut.value < high;
    }

    void divideLine(PointsView line, size_t depth)
    {
        if (line.empty())
            return;
        checkInterrupt(line.size());

        Cut cut;
        if (line.size() <= max_vertices || depth >= max_depth || !findMiddleCut(line, cut))
        {
            addPiece(GeometryType::LineString).add(line);
            return;
        }

        /// The pieces of the two halves: all pieces of the lower half first.
        Vector<Point> points;
        Vector<UInt64> ends;
        for (const bool upper : {false, true})
        {
            const size_t first_piece = ends.size();
            bool is_open = false;
            auto add_segment = [&](const Point & a, const Point & b, bool is_upper)
            {
                if (is_upper != upper)
                {
                    if (is_open)
                        ends.push_back(points.size());
                    is_open = false;
                    return;
                }
                if (!is_open)
                    points.push_back(a);
                points.push_back(b);
                is_open = true;
            };

            Point previous = line[0];
            for (size_t i = 1; i < line.size(); ++i)
            {
                /// The points of the line are counted above, but a pass over millions of them is a long loop by itself.
                checkInterruptAtStep(i);
                const Point & current = line[i];
                if (current == previous)
                    continue;

                const Float64 from = cut.across(previous);
                const Float64 to = cut.across(current);
                if (from <= cut.value && to <= cut.value)
                {
                    /// Also a segment along the line of the cut: it goes to the lower half.
                    add_segment(previous, current, false);
                }
                else if (from >= cut.value && to >= cut.value)
                    add_segment(previous, current, true);
                else
                {
                    const Point middle = crossing(previous, current, cut);
                    add_segment(previous, middle, from > cut.value);
                    add_segment(middle, current, to > cut.value);
                }
                previous = current;
            }
            if (is_open)
                ends.push_back(points.size());
            /// Only the line as it is given: a piece that goes back along itself to its first point stays divided,
            /// otherwise its halves would not get smaller.
            if (depth == 0 && line[0] == line.back())
                joinEndsOfClosedLine(points, ends, first_piece);
        }

        /// The points of a half that are on the segment between their neighbours are removed, as in PostGIS.
        size_t begin = 0;
        for (const UInt64 end : ends)
        {
            const size_t count = removePointsOnSegments(points.data() + begin, end - begin);
            divideLine(PointsView(points.data() + begin, count), depth + 1);
            begin = end;
        }
    }

    /// The points of a set that has too many of them. As in PostGIS, a piece has every point once, in the order
    /// of the coordinates, and a piece of one point is a point. No coordinate is NaN, so the order is an order.
    void dividePoints(Vector<Point> & points)
    {
        interruptibleSort(points.begin(), points.end(), [](const Point & a, const Point & b) { return isLess(a, b); });
        /// As `std::unique` does it: the first one of the equal points stays.
        size_t kept = 0;
        for (size_t i = 0; i < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (kept == 0 || !(points[kept - 1] == points[i]))
            {
                points[kept] = points[i];
                ++kept;
            }
        }
        points.resize(kept);

        dividePoints(points.data(), points.size(), 0);
    }

    /// The points are reordered.
    void dividePoints(Point * points, size_t count, size_t depth)
    {
        if (count == 0)
            return;
        checkInterrupt(count);

        /// The first division is done even if without the repeated points the set is not too big: PostGIS does so.
        const bool fits = depth != 0 && count <= max_vertices;
        Cut cut;
        if (fits || depth >= max_depth || !findMiddleCut(PointsView(points, count), cut))
        {
            writePoints(points, count);
            return;
        }

        /// The order of the points of a half is kept. A point on the line of the cut goes to the lower half.
        Point * middle = std::stable_partition(points, points + count, [&](const Point & point) { return cut.across(point) <= cut.value; });
        checkInterruptAfterPass(count);
        const size_t lower_count = static_cast<size_t>(middle - points);
        if (lower_count == 0 || lower_count == count)
        {
            writePoints(points, count);
            return;
        }
        dividePoints(points, lower_count, depth + 1);
        dividePoints(middle, count - lower_count, depth + 1);
    }

private:
    struct Level
    {
        Detail::ClipRings rings;
        Detail::ClipRings normalized;
        Geometry polygons;
        Detail::ClipRings polygon;
    };

    const size_t max_vertices;
    Vector<Geometry> & result;
    Detail::RingClipper clipper;
    Vector<Level> levels;

    /// The points of the rings of the polygon that is divided where PostGIS begins the rings of the halves, if they are
    /// on the segment between their neighbours, in the order of `isLess`.
    Vector<Point> ring_starts;
    /// The points that a half has more than once, in the order of `isLess`.
    Vector<Point> repeated_points;
    Vector<Point> kept_points;

    static bool isLess(const Point & a, const Point & b) { return a.x < b.x || (a.x == b.x && a.y < b.y); }

    /// If the point is on the segment, its ends included. The answer is exact.
    static bool isOnSegment(const Point & from, const Point & to, const Point & point)
    {
        if (point.x < std::min(from.x, to.x) || point.x > std::max(from.x, to.x)
            || point.y < std::min(from.y, to.y) || point.y > std::max(from.y, to.y))
            return false;
        return sideExact(from, to, point) == 0;
    }

    /// Removes the points of a line that are on the segment between the point before them that is left and the point
    /// after them; the first and the last points stay. PostGIS does it with every half of a cut (but it calculates
    /// in floating point, so it can keep a point that is exactly on the segment if the coordinates have many digits).
    /// Returns the number of the points that are left.
    static size_t removePointsOnSegments(Point * points, size_t count)
    {
        if (count < 3)
            return count;

        size_t kept = 1;
        for (size_t i = 1; i + 1 < count; ++i)
        {
            checkInterruptAtStep(i);
            if (!isOnSegment(points[kept - 1], points[i + 1], points[i]))
            {
                points[kept] = points[i];
                ++kept;
            }
        }
        points[kept] = points[count - 1];
        return kept + 1;
    }

    /// The same for the rings of a polygon of a half. PostGIS keeps the first point of a ring, and the first point
    /// of a ring of a half is the point of `ring_starts`, if it is in the half, or a point on the line of the cut.
    /// So the points of `ring_starts` stay. With `keep_touch_points`, the points where the rings touch stay as well:
    /// the next cut needs them.
    /// Returns the number of the points that stay only because the rings touch in them.
    size_t removeVerticesOnSegments(Detail::ClipRings & polygon, bool keep_touch_points)
    {
        /// The points that the polygon has more than once are found when the first point on a segment is found:
        /// most polygons have no such points, and sorting the points of every half would take most of the time.
        bool has_repeated_points = false;
        auto find_repeated_points = [&]
        {
            repeated_points.clear();
            size_t begin = 0;
            for (const UInt64 end : polygon.ring_ends)
            {
                checkInterrupt();
                /// Without the last point of the ring, which is the first one.
                if (end > begin)
                    appendWithInterrupt(repeated_points, polygon.points.data() + begin, polygon.points.data() + end - 1);
                begin = end;
            }
            interruptibleSort(repeated_points.begin(), repeated_points.end(), [](const Point & a, const Point & b) { return isLess(a, b); });

            size_t count = 0;
            size_t i = 0;
            while (i < repeated_points.size())
            {
                size_t next = i + 1;
                while (next < repeated_points.size() && repeated_points[next] == repeated_points[i])
                    ++next;
                checkInterrupt(next - i);
                if (next > i + 1)
                {
                    repeated_points[count] = repeated_points[i];
                    ++count;
                }
                i = next;
            }
            repeated_points.resize(count);
        };

        auto is_ring_start = [&](const Point & point)
        {
            return std::binary_search(ring_starts.begin(), ring_starts.end(), point, isLess);
        };
        auto is_touch_point = [&](const Point & point)
        {
            if (!keep_touch_points)
                return false;
            if (!has_repeated_points)
            {
                find_repeated_points();
                has_repeated_points = true;
            }
            return std::binary_search(repeated_points.begin(), repeated_points.end(), point, isLess);
        };

        size_t touch_points = 0;
        kept_points.clear();
        size_t begin = 0;
        for (UInt64 & ring_end : polygon.ring_ends)
        {
            checkInterrupt();
            const size_t end = ring_end;
            const PointsView ring(polygon.points.data() + begin, end - begin);
            const size_t kept_begin = kept_points.size();

            size_t touch_points_of_ring = 0;
            if (!ring.empty())
                kept_points.push_back(ring[0]);
            for (size_t i = 1; i + 1 < ring.size(); ++i)
            {
                checkInterruptAtStep(i);
                if (!isOnSegment(kept_points.back(), ring[i + 1], ring[i]) || is_ring_start(ring[i]))
                    kept_points.push_back(ring[i]);
                else if (is_touch_point(ring[i]))
                {
                    kept_points.push_back(ring[i]);
                    ++touch_points_of_ring;
                }
            }

            /// The first point, which is also the last one, is between the last point that is left and the second one.
            size_t kept_count = kept_points.size() - kept_begin;
            if (kept_count >= 4 && isOnSegment(kept_points.back(), kept_points[kept_begin + 1], ring[0]) && !is_ring_start(ring[0]))
            {
                if (is_touch_point(ring[0]))
                {
                    /// Without it the ring has one point less: another point is the first one and the last one.
                    ++touch_points_of_ring;
                }
                else
                {
                    kept_points.erase(kept_points.begin() + kept_begin);
                    checkInterruptAfterPass(kept_count);
                    --kept_count;
                }
            }

            if (kept_count >= 3 + touch_points_of_ring)
            {
                /// The ring is closed again.
                kept_points.push_back(kept_points[kept_begin]);
                touch_points += touch_points_of_ring;
            }
            else
            {
                /// It is not a ring without these points: it stays as it is.
                kept_points.resize(kept_begin);
                appendWithInterrupt(kept_points, ring.data(), ring.data() + ring.size());
            }

            begin = end;
            ring_end = kept_points.size();
        }
        std::swap(polygon.points, kept_points);
        return touch_points;
    }

    /// The first piece and the last piece of a half of a closed line are one line through the point where the closed
    /// line begins and ends, if this point is in the half: PostGIS gives them as one piece. It is done with the first cut.
    /// `ends` are the ends of the pieces in `points`; the pieces of the half begin with the piece `first_piece`.
    static void joinEndsOfClosedLine(Vector<Point> & points, Vector<UInt64> & ends, size_t first_piece)
    {
        if (ends.size() < first_piece + 2)
            return;

        const size_t begin = first_piece == 0 ? 0 : ends[first_piece - 1];
        const size_t last_begin = ends[ends.size() - 2];
        if (!(points[begin] == points.back()))
            return;

        /// The last piece goes before the first one, and their common point is left once.
        const size_t first_size = ends[first_piece] - begin;
        const size_t last_size = points.size() - last_begin;
        rotateWithInterrupt(points.data() + begin, points.data() + last_begin, points.data() + points.size());
        points.erase(points.begin() + begin + last_size);
        checkInterruptAfterPass(points.size() - begin);

        /// The pieces between them are after the joined piece.
        ends[first_piece] = begin + last_size + first_size - 1;
        for (size_t i = first_piece + 1; i + 1 < ends.size(); ++i)
            ends[i] += last_size - 1;
        checkInterruptAfterPass(ends.size());
        ends.pop_back();
    }

    void writePoints(const Point * points, size_t count)
    {
        addPiece(count == 1 ? GeometryType::Point : GeometryType::MultiPoint).add(PointsView(points, count));
    }

    void writePolygon(const Detail::ClipRings & polygon)
    {
        Geometry & piece = addPiece(GeometryType::Polygon);
        piece.points = polygon.points;
        piece.part_ends = polygon.ring_ends;
        /// A polygon that cannot be divided further can still have many points.
        checkInterruptAfterPass(polygon.points.size());
    }

    /// The direction of the line that divides the points: across the longer side of their bounding box,
    /// which is from `low` to `high`. Returns false if there are no points.
    static bool findLongerSide(std::span<const PointsView> rings, Cut & cut, Float64 & low, Float64 & high)
    {
        constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
        Float64 min_x = infinity;
        Float64 max_x = -infinity;
        Float64 min_y = infinity;
        Float64 max_y = -infinity;
        for (const PointsView ring : rings)
        {
            checkInterrupt();
            forEachWithInterrupt(ring, [&](const Point & point)
            {
                min_x = std::min(min_x, point.x);
                max_x = std::max(max_x, point.x);
                min_y = std::min(min_y, point.y);
                max_y = std::max(max_y, point.y);
            });
        }
        if (!(min_x <= max_x))
            return false;

        Float64 width = max_x - min_x;
        Float64 height = max_y - min_y;
        if (std::isinf(width) && std::isinf(height))
        {
            /// Both are above the largest number: their halves are compared.
            width = max_x / 2 - min_x / 2;
            height = max_y / 2 - min_y / 2;
        }
        cut.is_vertical = width > height;
        low = cut.is_vertical ? min_x : min_y;
        high = cut.is_vertical ? max_x : max_y;
        return true;
    }

    /// The line that divides a line or a set of points: through the middle of the bounding box.
    /// Returns false if there is no line with points on both sides.
    static bool findMiddleCut(PointsView points, Cut & cut)
    {
        Float64 low = 0;
        Float64 high = 0;
        if (!findLongerSide(std::span<const PointsView>(&points, 1), cut, low, high))
            return false;

        /// The halves are added: the sum can overflow.
        cut.value = low / 2 + high / 2;
        return cut.value > low && cut.value < high;
    }

    /// The point of the segment on the line of the cut; the ends of the segment are on different sides of it.
    static Point crossing(const Point & a, const Point & b, const Cut & cut)
    {
        const bool a_is_lower = cut.across(a) < cut.across(b);
        const Point & lower = a_is_lower ? a : b;
        const Point & upper = a_is_lower ? b : a;

        const Float64 lower_along = cut.is_vertical ? lower.y : lower.x;
        const Float64 upper_along = cut.is_vertical ? upper.y : upper.x;
        const Float64 fraction = (cut.value - cut.across(lower)) / (cut.across(upper) - cut.across(lower));
        Float64 along = lower_along + fraction * (upper_along - lower_along);
        if (!std::isfinite(along))
            along = lower_along;
        along = std::clamp(along, std::min(lower_along, upper_along), std::max(lower_along, upper_along));

        return cut.is_vertical ? Point(cut.value, along) : Point(along, cut.value);
    }
};

}

void subdivide(const GeometryView & geometry, Int64 max_vertices, Vector<Geometry> & result)
{
    if (max_vertices < 5)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot subdivide to fewer than 5 vertices per piece, got {}", max_vertices);

    result.clear();
    const size_t limit = static_cast<size_t>(max_vertices);
    Subdivider subdivider(limit, result);

    /// Called before the first division: a geometry that is returned as it is can have any coordinates.
    bool is_checked = false;
    auto check_coordinates = [&]
    {
        if (is_checked)
            return;
        if (Detail::hasNaN(geometry))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot subdivide a geometry that has a coordinate that is NaN");
        is_checked = true;
    };

    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
        {
            const size_t count = pointCount(geometry);
            if (count == 0)
                return;
            if (geometry.type == GeometryType::Point || count <= limit)
            {
                result.emplace_back().assign(geometry);
                return;
            }
            check_coordinates();
            Vector<Point> points;
            points.reserve(count);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                appendWithInterrupt(points, part.data, part.data + part.size);
            }
            subdivider.dividePoints(points);
            break;
        }
        case Dimension::Linear:
        {
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size > limit)
                    check_coordinates();
                subdivider.divideLine(part.points(), 0);
            }
            break;
        }
        case Dimension::Areal:
        {
            const bool is_ring = geometry.type == GeometryType::Ring || geometry.type == GeometryType::Box;
            Detail::ClipRings polygon;
            Vector<PointsView> rings;

            const auto & parts = geometry.parts;
            size_t begin = 0;
            while (begin < parts.size())
            {
                size_t end = begin + 1;
                while (end < parts.size() && !parts[end].starts_polygon)
                    ++end;

                size_t count = 0;
                for (size_t i = begin; i < end; ++i)
                    count += parts[i].size;
                checkInterrupt(count + 1);

                if (count != 0 && count <= limit)
                {
                    /// The polygon as it is.
                    growIfFullWithInterrupt(result);
                    Geometry & piece = result.emplace_back(is_ring ? GeometryType::Ring : GeometryType::Polygon);
                    for (size_t i = begin; i < end; ++i)
                    {
                        piece.add(parts[i].points());
                        if (!is_ring)
                            piece.endPart();
                    }
                }
                else if (count != 0)
                {
                    check_coordinates();
                    polygon.clear();
                    Detail::appendOrientedRing(parts[begin].points(), true, polygon);
                    /// Holes of an exterior ring that has no area are nothing.
                    if (polygon.ringCount() != 0)
                    {
                        rings.clear();
                        rings.push_back(parts[begin].points());
                        for (size_t i = begin + 1; i < end; ++i)
                        {
                            checkInterrupt();
                            Detail::appendOrientedRing(parts[i].points(), false, polygon);
                            rings.push_back(parts[i].points());
                        }
                        /// A hole can touch another ring in a point that is not a vertex of both of them:
                        /// the cuts join such rings correctly only if it is.
                        Detail::insertTouchPoints(polygon);
                        subdivider.dividePolygon(rings, polygon);
                    }
                }
                begin = end;
            }
            break;
        }
    }
}

}

}
