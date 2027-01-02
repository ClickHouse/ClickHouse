#include <Common/Geometry/ClipByBox.h>

#include <Common/Exception.h>
#include <Common/Geometry/BoxIndex.h>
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

constexpr UInt32 none = std::numeric_limits<UInt32>::max();

/// The points and the pieces of rings are numbered with 32 bits.
void checkPointCount(const Detail::ClipRings & rings)
{
    if (rings.points.size() >= none)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many points of polygons to clip: {}", rings.points.size());
}

/// The coordinates of the points relative to the line of a half-plane.
struct LineFrame
{
    explicit LineFrame(const Detail::ClipHalfPlane & half_plane_)
        : half_plane(half_plane_), along_sign(half_plane_.is_vertical == half_plane_.keep_greater ? 1.0 : -1.0)
    {
    }

    /// The coordinate across the line.
    [[nodiscard]] Float64 across(const Point & point) const { return half_plane.is_vertical ? point.x : point.y; }

    /// The point is strictly inside the half-plane.
    [[nodiscard]] bool isInside(const Point & point) const
    {
        return half_plane.keep_greater ? across(point) > half_plane.value : across(point) < half_plane.value;
    }

    [[nodiscard]] bool isOnLine(const Point & point) const { return across(point) == half_plane.value; }

    /// How far inside the half-plane the point is: positive for the points that are strictly inside.
    [[nodiscard]] Float64 depth(const Point & point) const
    {
        return half_plane.keep_greater ? across(point) - half_plane.value : half_plane.value - across(point);
    }

    /// The coordinate along the line. It grows in the direction that has the half-plane on the right:
    /// the direction in which the border of the clipped polygons goes along the line, as their rings are clockwise.
    [[nodiscard]] Float64 position(const Point & point) const { return along_sign * (half_plane.is_vertical ? point.y : point.x); }

    /// The point where the segment between two points on different sides of the line meets it.
    /// It is calculated from the end with the lesser coordinate across the line, whatever the order of the arguments is:
    /// the clippings by the two halves of the plane get the same point.
    [[nodiscard]] Point crossing(const Point & a, const Point & b) const
    {
        const bool a_is_lower = across(a) < across(b);
        const Point & lower = a_is_lower ? a : b;
        const Point & upper = a_is_lower ? b : a;

        const Float64 lower_along = half_plane.is_vertical ? lower.y : lower.x;
        const Float64 upper_along = half_plane.is_vertical ? upper.y : upper.x;
        const Float64 fraction = (half_plane.value - across(lower)) / (across(upper) - across(lower));
        Float64 along = lower_along + fraction * (upper_along - lower_along);

        /// Rounding must not take the point out of the segment; an overflow gives the end of the segment.
        if (!std::isfinite(along))
            along = lower_along;
        along = std::clamp(along, std::min(lower_along, upper_along), std::max(lower_along, upper_along));

        return half_plane.is_vertical ? Point(half_plane.value, along) : Point(along, half_plane.value);
    }

    const Detail::ClipHalfPlane half_plane;
    const Float64 along_sign;
};

/// Where the point is relative to the closed ring: 1 inside, 0 on the border, -1 outside.
int locateInRing(const Point & point, PointsView ring)
{
    bool inside = false;
    for (size_t i = 1; i < ring.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Point & a = ring[i - 1];
        const Point & b = ring[i];
        if (a == point || b == point)
            return 0;

        if (a.y == point.y && b.y == point.y)
        {
            if (point.x >= std::min(a.x, b.x) && point.x <= std::max(a.x, b.x))
                return 0;
            continue;
        }

        /// The segment crosses the horizontal line of the point: is it on the right of the point?
        if ((a.y > point.y) != (b.y > point.y))
        {
            const int side = sideExact(a, b, point);
            if (side == 0)
                return 0;
            if ((side > 0) == (b.y > a.y))
                inside = !inside;
        }
    }
    return inside ? 1 : -1;
}

/// The hole is inside the exterior ring. The rings of valid polygons do not cross, so one point of the hole that
/// is not on the exterior ring tells it.
bool isHoleInRing(PointsView hole, PointsView ring)
{
    for (const Point & point : hole)
    {
        checkInterrupt();
        const int location = locateInRing(point, ring);
        if (location != 0)
            return location > 0;
    }
    return true;
}

Box boxOf(PointsView points)
{
    Box box(points[0], points[0]);
    forEachWithInterrupt(points, [&](const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    });
    return box;
}

/// The bounding box of all points of a geometry that has points.
Box boxOf(const GeometryView & geometry)
{
    bool has_box = false;
    Box box;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        const Box part_box = boxOf(part.points());
        if (!has_box)
            box = part_box;
        else
        {
            box.min_corner.x = std::min(box.min_corner.x, part_box.min_corner.x);
            box.min_corner.y = std::min(box.min_corner.y, part_box.min_corner.y);
            box.max_corner.x = std::max(box.max_corner.x, part_box.max_corner.x);
            box.max_corner.y = std::max(box.max_corner.y, part_box.max_corner.y);
        }
        has_box = true;
    }
    return box;
}

bool isBoxInBox(const Box & inner, const Box & outer)
{
    return inner.min_corner.x >= outer.min_corner.x && inner.max_corner.x <= outer.max_corner.x
        && inner.min_corner.y >= outer.min_corner.y && inner.max_corner.y <= outer.max_corner.y;
}

/// Removes the ring that starts at `begin` if it is not a ring with area, otherwise finishes it.
void finishRing(Detail::ClipRings & rings, size_t begin)
{
    const PointsView ring(rings.points.data() + begin, rings.points.size() - begin);
    if (ring.size() < 4 || Detail::doubledClockwiseArea(ring) == 0)
        rings.points.resize(begin);
    else
        rings.ring_ends.push_back(rings.points.size());
}

/// A number that grows with the angle of the direction from `origin` to `target`, counterclockwise from the direction
/// of the x axis, in [0, 4). Only divisions and additions are used: the result is the same everywhere.
Float64 pseudoAngle(const Point & origin, const Point & target)
{
    /// Parts of the coordinates: the differences and their sum must not overflow.
    const Float64 dx = target.x * 0.25 - origin.x * 0.25;
    const Float64 dy = target.y * 0.25 - origin.y * 0.25;
    Float64 ratio = dx / (std::abs(dx) + std::abs(dy));
    if (std::isnan(ratio))
        ratio = 1;
    return dy >= 0 ? 1 - ratio : 3 + ratio;
}

/// The three points are on a vertical or a horizontal line, and `point` is between the other two.
bool isInsideSideAlongAxis(const Point & before, const Point & point, const Point & after)
{
    if (before.x == point.x && point.x == after.x)
        return (before.y < point.y && point.y < after.y) || (before.y > point.y && point.y > after.y);
    if (before.y == point.y && point.y == after.y)
        return (before.x < point.x && point.x < after.x) || (before.x > point.x && point.x > after.x);
    return false;
}

/// Adds the points to the ring that starts at `begin`, without the points that repeat the previous one.
void appendWithoutRepeats(Detail::ClipRings & rings, size_t begin, PointsView points)
{
    for (size_t i = 0; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Point & point = points[i];
        if (rings.points.size() == begin || !(rings.points.back() == point))
            rings.points.push_back(point);
    }
}


/// The clipping of points: the ones strictly inside the box are kept.
void clipPoints(const GeometryView & geometry, const Box & box, Geometry & result)
{
    result.clear(GeometryType::MultiPoint);
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        forEachWithInterrupt(part.points(), [&](const Point & point)
        {
            if (point.x > box.min_corner.x && point.x < box.max_corner.x && point.y > box.min_corner.y && point.y < box.max_corner.y)
                result.add(point);
        });
    }
}

/// Cuts the segment by the box with its border. Returns false if nothing is left.
/// `a_moved` and `b_moved` tell which ends were outside.
bool clipSegment(Point & a, Point & b, const Box & box, bool & a_moved, bool & b_moved)
{
    const Detail::ClipHalfPlane sides[4] = {
        {true, box.min_corner.x, true},
        {true, box.max_corner.x, false},
        {false, box.min_corner.y, true},
        {false, box.max_corner.y, false},
    };

    for (const auto & side : sides)
    {
        const LineFrame frame(side);
        const bool a_is_out = !frame.isInside(a) && !frame.isOnLine(a);
        const bool b_is_out = !frame.isInside(b) && !frame.isOnLine(b);
        if (a_is_out && b_is_out)
            return false;
        if (a_is_out)
        {
            a = frame.isOnLine(b) ? b : frame.crossing(a, b);
            a_moved = true;
        }
        else if (b_is_out)
        {
            b = frame.isOnLine(a) ? a : frame.crossing(a, b);
            b_moved = true;
        }
    }
    return true;
}

/// The clipping of lines: the pieces that go through the inside of the box.
void clipLines(const GeometryView & geometry, const Box & box, Geometry & result)
{
    result.clear(GeometryType::MultiLineString);

    auto current_size = [&] { return result.points.size() - (result.part_ends.empty() ? 0 : result.part_ends.back()); };
    auto finish_line = [&]
    {
        if (current_size() != 0)
            result.endPart();
    };

    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        for (size_t i = 1; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            Point a = part.data[i - 1];
            Point b = part.data[i];
            bool a_moved = false;
            bool b_moved = false;
            if (!clipSegment(a, b, box, a_moved, b_moved))
            {
                finish_line();
                continue;
            }

            /// What is left is on the border: the segment goes along a side or touches it from the outside.
            const bool is_on_border
                = (a.x == b.x && (a.x == box.min_corner.x || a.x == box.max_corner.x))
                || (a.y == b.y && (a.y == box.min_corner.y || a.y == box.max_corner.y));
            if (is_on_border)
            {
                finish_line();
                continue;
            }

            if (a_moved)
                finish_line();
            if (current_size() == 0)
                result.add(a);
            result.add(b);
            if (b_moved)
                finish_line();
        }
        finish_line();
    }
}

/// The clipping of polygons: by the four sides of the box, one after another.
void clipPolygons(const GeometryView & geometry, const Box & geometry_box, const Box & box, Geometry & result)
{
    Detail::ClipRings rings;
    Detail::ClipRings clipped;
    rings.points.reserve(pointCount(geometry) + geometry.parts.size());
    bool has_holes = false;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        Detail::appendOrientedRing(part.points(), part.starts_polygon, rings);
        if (!part.starts_polygon)
            has_holes = true;
    }

    /// A hole can touch another ring of its polygon, and the clipping can join them.
    if (has_holes)
        Detail::insertTouchPoints(rings);

    Detail::RingClipper clipper;
    bool can_repeat_points = false;
    auto clip = [&](bool is_vertical, Float64 value, bool keep_greater)
    {
        const Detail::ClipOutcome outcome = clipper.clip(rings, Detail::ClipHalfPlane{is_vertical, value, keep_greater}, clipped);
        if (outcome.has_meeting_pieces || outcome.has_joined_rings)
            can_repeat_points = true;
        std::swap(rings, clipped);
    };

    /// A side that the geometry does not reach cuts nothing. A side that it only touches is not skipped:
    /// a hole that touches an edge of the exterior ring on this side must become a part of the ring.
    if (geometry_box.min_corner.x <= box.min_corner.x)
        clip(true, box.min_corner.x, true);
    if (geometry_box.max_corner.x >= box.max_corner.x)
        clip(true, box.max_corner.x, false);
    if (geometry_box.min_corner.y <= box.min_corner.y)
        clip(false, box.min_corner.y, true);
    if (geometry_box.max_corner.y >= box.max_corner.y)
        clip(false, box.max_corner.y, false);

    if (can_repeat_points)
    {
        Detail::normalizeRings(rings, false, clipped);
        std::swap(rings, clipped);
    }
    Detail::assemblePolygons(rings, result);
}

}


bool Detail::hasNaN(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            if (std::isnan(part.data[i].x) || std::isnan(part.data[i].y))
                return true;
        }
    }
    return false;
}

bool Detail::insertTouchPoints(ClipRings & rings)
{
    const size_t ring_count = rings.ringCount();
    if (ring_count < 2)
        return false;
    checkPointCount(rings);

    const Vector<Point> & points = rings.points;
    const size_t count = points.size();

    /// The edge `i` goes from the point `i` to the next one; the last point of a ring has no edge.
    /// The boxes are a bit wider than the edges: the index finds the boxes that have a point strictly inside.
    ///
    /// Every ring has an index of its edges, and there is an index of the boxes of the rings: a vertex is looked for
    /// in the edges of the other rings whose boxes it is in. With one index of all edges a vertex of a ring with long
    /// edges would go through many edges of its own ring.
    constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
    Vector<Box> boxes;
    resizeWithInterrupt(boxes, count);
    Vector<Box> ring_boxes(ring_count);
    checkInterruptAfterPass(ring_count);
    Vector<BoxIndex> edge_indexes;
    edge_indexes.reserve(ring_count);
    size_t begin = 0;
    for (size_t ring = 0; ring < ring_count; ++ring)
    {
        checkInterrupt();
        const size_t end = rings.ring_ends[ring];
        Box & ring_box = ring_boxes[ring];
        ring_box = Box(Point(infinity, infinity), Point(-infinity, -infinity));
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            if (i + 1 == end)
            {
                /// A box that contains nothing.
                boxes[i] = Box(Point(infinity, infinity), Point(-infinity, -infinity));
                continue;
            }
            const Point & a = points[i];
            const Point & b = points[i + 1];
            Box & box = boxes[i];
            box = Box(
                Point(std::nextafter(std::min(a.x, b.x), -infinity), std::nextafter(std::min(a.y, b.y), -infinity)),
                Point(std::nextafter(std::max(a.x, b.x), infinity), std::nextafter(std::max(a.y, b.y), infinity)));
            ring_box.min_corner.x = std::min(ring_box.min_corner.x, box.min_corner.x);
            ring_box.min_corner.y = std::min(ring_box.min_corner.y, box.min_corner.y);
            ring_box.max_corner.x = std::max(ring_box.max_corner.x, box.max_corner.x);
            ring_box.max_corner.y = std::max(ring_box.max_corner.y, box.max_corner.y);
        }
        edge_indexes.emplace_back(std::span<const Box>(boxes.data() + begin, end - begin));
        begin = end;
    }
    const BoxIndex ring_index{std::span<const Box>(ring_boxes.data(), ring_boxes.size())};

    /// A vertex of a ring that is inside an edge of another ring.
    struct Touch
    {
        UInt32 edge = 0;
        UInt32 vertex = 0;
    };
    Vector<Touch> touches;
    begin = 0;
    for (size_t ring = 0; ring < ring_count; ++ring)
    {
        checkInterrupt();
        /// The last point of a ring is its first point again.
        const size_t end = rings.ring_ends[ring];
        for (size_t i = begin; i + 1 < end; ++i)
        {
            checkInterruptAtStep(i);
            const Point & point = points[i];
            /// The calls of the index return false: all rings and all edges are looked at.
            [[maybe_unused]] const bool is_stopped = ring_index.anyOfBoxesContaining(point.x, point.y, [&](size_t other)
            {
                /// A point can be in the boxes of many rings: of all rings, if they are one inside another.
                checkInterrupt();
                if (other == ring)
                    return false;
                const size_t other_begin = other == 0 ? 0 : rings.ring_ends[other - 1];
                return edge_indexes[other].anyOfBoxesContaining(point.x, point.y, [&](size_t edge_of_ring)
                {
                    const size_t edge = other_begin + edge_of_ring;
                    const Point & a = points[edge];
                    const Point & b = points[edge + 1];
                    const bool is_in_box = point.x >= std::min(a.x, b.x) && point.x <= std::max(a.x, b.x)
                        && point.y >= std::min(a.y, b.y) && point.y <= std::max(a.y, b.y);
                    if (is_in_box && !(point == a) && !(point == b) && sideExact(a, b, point) == 0)
                        touches.push_back(Touch{static_cast<UInt32>(edge), static_cast<UInt32>(i)});
                    return false;
                });
            });
        }
        begin = end;
    }
    if (touches.empty())
        return false;

    /// The points of an edge in the order from its start: the coordinates are compared as they are, so the order
    /// is an order.
    interruptibleSort(touches.begin(), touches.end(), [&](const Touch & left, const Touch & right)
    {
        if (left.edge != right.edge)
            return left.edge < right.edge;
        const Point & a = points[left.edge];
        const Point & b = points[left.edge + 1];
        const Point & p = points[left.vertex];
        const Point & q = points[right.vertex];
        if (p.x != q.x)
            return (p.x < q.x) == (a.x < b.x);
        if (p.y != q.y)
            return (p.y < q.y) == (a.y < b.y);
        return left.vertex < right.vertex;
    });

    Vector<Point> new_points;
    new_points.reserve(count + touches.size());
    size_t next_touch = 0;
    size_t ring = 0;
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        new_points.push_back(points[i]);
        for (; next_touch < touches.size() && touches[next_touch].edge == i; ++next_touch)
        {
            const Point & touch = points[touches[next_touch].vertex];
            if (!(new_points.back() == touch))
                new_points.push_back(touch);
        }
        if (i + 1 == rings.ring_ends[ring])
        {
            rings.ring_ends[ring] = new_points.size();
            ++ring;
        }
    }
    rings.points = std::move(new_points);
    return true;
}

Float64 Detail::doubledClockwiseArea(PointsView ring)
{
    if (ring.size() < 3)
        return 0;

    /// The coordinates are taken relative to the first point: a small ring far from the origin keeps its precision.
    const Point & origin = ring[0];
    Float64 sum = 0;
    forEachIndexWithInterrupt(1, ring.size() - 1, [&](size_t i)
    {
        sum += (ring[i + 1].x - origin.x) * (ring[i].y - origin.y) - (ring[i].x - origin.x) * (ring[i + 1].y - origin.y);
    });
    return sum;
}

void Detail::appendOrientedRing(PointsView ring, bool is_exterior, ClipRings & rings)
{
    if (ring.size() < 3)
        return;

    const size_t begin = rings.points.size();
    appendWithInterrupt(rings.points, ring);
    if (!(ring.front() == ring.back()))
        rings.points.push_back(ring.front());

    const Float64 area = doubledClockwiseArea(PointsView(rings.points.data() + begin, rings.points.size() - begin));
    if (is_exterior ? area < 0 : area > 0)
        reverseWithInterrupt(rings.points.data() + begin, rings.points.data() + rings.points.size());
    finishRing(rings, begin);
}

Detail::ClipOutcome Detail::RingClipper::clip(const ClipRings & input, const ClipHalfPlane & half_plane, ClipRings & output)
{
    checkPointCount(input);
    const LineFrame frame(half_plane);
    ClipOutcome outcome;

    output.clear();
    piece_points.clear();
    pieces.clear();
    events.clear();

    auto add_event = [&](const Point & on_line, const Point & inside, bool is_start)
    {
        Event event;
        event.position = frame.position(on_line);
        event.slope = (frame.position(inside) - event.position) / frame.depth(inside);
        if (std::isnan(event.slope))
            event.slope = 0;
        event.piece = static_cast<UInt32>(pieces.size());
        event.is_start = is_start;
        events.push_back(event);
    };

    for (size_t ring_index = 0; ring_index < input.ringCount(); ++ring_index)
    {
        const PointsView ring = input.ring(ring_index);
        /// A ring is a step, and so is every point of it: the points are counted here, for both loops over them,
        /// so that a geometry of thousands of rings of thousands of points looks at the query between its rings.
        checkInterrupt(1 + ring.size());
        if (ring.size() < 4)
            continue;

        /// The points of the ring without the last one, which repeats the first one.
        const size_t count = ring.size() - 1;

        /// Only a ring that is longer than what is between two looks at the query looks at it on its way.
        bool has_inside = false;
        size_t first_not_inside = count;
        findIndexInCountedLoop(0, count, [&](size_t i)
        {
            if (frame.isInside(ring[i]))
                has_inside = true;
            else if (first_not_inside == count)
                first_not_inside = i;
            return false;
        });

        /// Only the rings that have something strictly inside the half-plane give something:
        /// a ring that touches the line from the other side does not.
        if (!has_inside)
            continue;

        if (first_not_inside == count)
        {
            const size_t begin = output.points.size();
            appendWithoutRepeats(output, begin, ring);
            finishRing(output, begin);
            continue;
        }

        /// The ring is cut in every point where it meets the line, also where it only touches the line:
        /// the pieces are its parts strictly inside the half-plane, with their ends on the line. The parts that go
        /// along the line are dropped: the joining of the pieces makes them anew where they are a border of what is left.
        /// The walk starts from a point that is not inside, so it starts between two pieces.
        Piece piece;
        piece.ring = ring_index;
        findIndexInCountedLoop(0, count, [&](size_t step)
        {
            const size_t index = first_not_inside + step < count ? first_not_inside + step : first_not_inside + step - count;
            const Point & a = ring[index];
            const Point & b = ring[index + 1];
            const bool a_is_inside = frame.isInside(a);
            const bool b_is_inside = frame.isInside(b);

            if (b_is_inside)
            {
                if (!a_is_inside)
                {
                    const Point start = frame.isOnLine(a) ? a : frame.crossing(a, b);
                    piece.begin = piece_points.size();
                    piece_points.push_back(start);
                    add_event(start, b, true);
                }
                piece_points.push_back(b);
            }
            else if (a_is_inside)
            {
                const Point end = frame.isOnLine(b) ? b : frame.crossing(a, b);
                piece_points.push_back(end);
                piece.end = piece_points.size();
                add_event(end, a, false);
                pieces.push_back(piece);
            }
            return false;
        });
    }

    if (pieces.empty())
        return outcome;

    /// The border of what is left goes along a piece to its end on the line, then along the line (with the half-plane
    /// on the right) to the next start of a piece, and so on. In a common point of several pieces the order is
    /// the one of the directions of the pieces: an end is followed by the start that is next to it in the turn
    /// from backwards to forwards, so two pieces that make a wedge of the inside are joined in its corner,
    /// and two pieces that make a wedge of the outside are not: the first of them is joined to what is before
    /// the point on the line, and the second one to what is after it. So a hole that touches the line in one point
    /// becomes a part of the ring around it, and a hole that touches the line in two points divides the polygon.
    ///
    /// The directions are compared as numbers: the order of the events must be an order whatever the coordinates are.
    interruptibleSort(events.begin(), events.end(), [](const Event & a, const Event & b)
    {
        if (a.position != b.position)
            return a.position < b.position;
        if (a.slope != b.slope)
            return a.slope < b.slope;
        if (a.is_start != b.is_start)
            return b.is_start;
        return a.piece < b.piece;
    });

    /// For a valid polygon ends and starts alternate along the line. Otherwise a start takes the last end that
    /// is still open, and what is left is joined in any order: there are as many ends as starts.
    assignWithInterrupt(next_piece, pieces.size(), none);
    open_ends.clear();
    unmatched_starts.clear();
    for (size_t i = 0; i < events.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Event & event = events[i];
        /// Pieces meet in a point of the line. If it is only an end and the start that takes it, they are joined
        /// there and the ring goes through the point once. Otherwise a ring can go through it more than once.
        if (i > 0 && event.position == events[i - 1].position)
        {
            const bool is_joined_pair = event.is_start && !events[i - 1].is_start
                && (i < 2 || events[i - 2].position != event.position)
                && (i + 1 == events.size() || events[i + 1].position != event.position);
            if (!is_joined_pair)
                outcome.has_meeting_pieces = true;
        }

        if (!event.is_start)
            open_ends.push_back(event.piece);
        else if (!open_ends.empty())
        {
            next_piece[open_ends.back()] = event.piece;
            open_ends.pop_back();
        }
        else
            unmatched_starts.push_back(event.piece);
    }
    for (size_t i = 0; i < open_ends.size(); ++i)
        next_piece[open_ends[i]] = unmatched_starts[i];
    checkInterruptAfterPass(open_ends.size());

    /// Every piece has one piece after it and one before it: the pieces make cycles, and a cycle is a ring.
    for (size_t first = 0; first < pieces.size(); ++first)
    {
        checkInterruptAtStep(first);
        if (pieces[first].end == 0)
            continue;

        const size_t begin = output.points.size();
        size_t current = first;
        while (pieces[current].end != 0)
        {
            checkInterrupt();
            Piece & piece = pieces[current];
            appendWithoutRepeats(output, begin, PointsView(piece_points.data() + piece.begin, piece.end - piece.begin));
            /// Rings of the input that are joined into one can have a common point (a hole can touch another ring).
            if (piece.ring != pieces[first].ring)
                outcome.has_joined_rings = true;
            /// Marks the piece as used.
            piece.end = 0;
            current = next_piece[current];
        }
        if (!(output.points.back() == output.points[begin]))
            output.points.push_back(output.points[begin]);

        /// The border of what is left of valid polygons has the inside on its right, so a ring that is made of pieces
        /// is clockwise. A ring that goes the other way comes from rings that cross. It is dropped: it would be taken
        /// for a hole, which it is not, and the subdivision would cut such a polygon again and again without an end.
        const PointsView ring(output.points.data() + begin, output.points.size() - begin);
        if (ring.size() < 4 || !(doubledClockwiseArea(ring) > 0))
            output.points.resize(begin);
        else
            output.ring_ends.push_back(output.points.size());
    }
    return outcome;
}

bool Detail::normalizeRings(const ClipRings & input, bool keep_touch_points, ClipRings & output)
{
    checkPointCount(input);
    checkInterrupt(input.points.size());
    output.clear();

    /// The points of all rings, without the points that repeat the previous one and without the last points of the rings;
    /// `next` is the next point of the ring.
    Vector<Point> points;
    Vector<UInt32> next;
    points.reserve(input.points.size());
    next.reserve(input.points.size());
    for (size_t ring_index = 0; ring_index < input.ringCount(); ++ring_index)
    {
        checkInterrupt();
        const PointsView ring = input.ring(ring_index);
        const size_t begin = points.size();
        for (size_t i = 0; i + 1 < ring.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (points.size() == begin || !(points.back() == ring[i]))
                points.push_back(ring[i]);
        }
        while (points.size() > begin + 1 && points.back() == points[begin])
            points.pop_back();

        if (points.size() - begin < 3)
        {
            points.resize(begin);
            continue;
        }
        for (size_t i = begin; i < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            next.push_back(static_cast<UInt32>(i + 1 == points.size() ? begin : i + 1));
        }
    }

    const size_t count = points.size();
    if (count == 0)
        return false;
    output.points.reserve(count + input.ringCount());

    Vector<UInt32> previous(count);
    checkInterruptAfterPass(count);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        previous[next[i]] = static_cast<UInt32>(i);
    }

    Vector<UInt32> order(count);
    checkInterruptAfterPass(count);
    forEachIndexWithInterrupt(0, count, [&](size_t i) { order[i] = static_cast<UInt32>(i); });
    interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b)
    {
        if (points[a].x != points[b].x)
            return points[a].x < points[b].x;
        if (points[a].y != points[b].y)
            return points[a].y < points[b].y;
        return a < b;
    });

    /// A group is a point that the rings go through more than once.
    ///
    /// In such a point the rings are joined anew, so that every ring goes around one connected part of the inside:
    /// the inside is on the right of a ring, so after an edge that comes to the point the ring goes on by the edge
    /// that is next to it counterclockwise. For example, a hole that touches the ring around it becomes a part of it.
    /// What rings there were before does not matter after it.
    struct Ray
    {
        Float64 angle = 0;
        UInt32 vertex = 0;
        bool is_outgoing = false;
    };
    Vector<Ray> rays;
    Vector<UInt32> group(count, none);
    checkInterruptAfterPass(count);
    Vector<UInt32> successor = next;
    checkInterruptAfterPass(count);
    UInt32 group_count = 0;
    for (size_t begin = 0; begin < count;)
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < count && points[order[end]] == points[order[begin]])
            ++end;

        if (end - begin >= 2)
        {
            rays.clear();
            for (size_t i = begin; i < end; ++i)
            {
                checkInterrupt();
                const UInt32 vertex = order[i];
                group[vertex] = group_count;
                rays.push_back(Ray{pseudoAngle(points[vertex], points[previous[vertex]]), vertex, false});
                rays.push_back(Ray{pseudoAngle(points[vertex], points[next[vertex]]), vertex, true});
            }
            ++group_count;

            /// All rings can go through one point.
            interruptibleSort(rays.begin(), rays.end(), [](const Ray & a, const Ray & b)
            {
                if (a.angle != b.angle)
                    return a.angle < b.angle;
                if (a.is_outgoing != b.is_outgoing)
                    return b.is_outgoing;
                return a.vertex < b.vertex;
            });

            /// The edges that come and the edges that go alternate around a point where rings of a valid polygon touch.
            /// If they do not, the rings are left as they are here.
            bool alternate = true;
            for (size_t i = 0; i < rays.size(); ++i)
                if (rays[i].is_outgoing == rays[i + 1 == rays.size() ? 0 : i + 1].is_outgoing)
                    alternate = false;

            if (alternate)
                for (size_t i = 0; i < rays.size(); ++i)
                    if (!rays[i].is_outgoing)
                        successor[rays[i].vertex] = next[rays[i + 1 == rays.size() ? 0 : i + 1].vertex];
            checkInterruptAfterPass(rays.size());
        }
        begin = end;
    }

    /// Now a ring can go through a point more than once: a hole that touches the ring around it is a part of it.
    /// The ring is walked, and when it comes to a point where it has been, the part of the path from that time
    /// is a ring by itself: it is written and taken out of the path.
    Vector<UInt8> is_passed(count, 0);
    checkInterruptAfterPass(count);
    /// For a group: the place of its point in the path, if it is there.
    Vector<UInt32> place(group_count, none);
    Vector<UInt32> path;

    /// Writes the ring of the points of the path from the place `from`.
    /// If the points where rings touch are not kept, such a point is not written if it is inside a straight side
    /// along an axis: it is there because a hole touches a line of a cut, and the side does not need it.
    auto write_ring = [&](size_t from)
    {
        const size_t size = path.size() - from;
        const size_t begin = output.points.size();
        for (size_t i = 0; i < size; ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 vertex = path[from + i];
            const Point & point = points[vertex];
            if (!keep_touch_points && group[vertex] != none && size > 3)
            {
                const Point & before = points[path[from + (i == 0 ? size - 1 : i - 1)]];
                const Point & after = points[path[from + (i + 1 == size ? 0 : i + 1)]];
                if (isInsideSideAlongAxis(before, point, after))
                    continue;
            }
            output.points.push_back(point);
        }
        if (output.points.size() > begin)
            output.points.push_back(output.points[begin]);
        finishRing(output, begin);
    };

    for (size_t first = 0; first < count; ++first)
    {
        checkInterruptAtStep(first);
        if (is_passed[first])
            continue;

        path.clear();
        for (UInt32 vertex = static_cast<UInt32>(first); !is_passed[vertex]; vertex = successor[vertex])
        {
            checkInterrupt();
            is_passed[vertex] = 1;
            const UInt32 point_group = group[vertex];
            if (point_group != none && place[point_group] != none)
            {
                const size_t from = place[point_group];
                write_ring(from);
                for (size_t i = from + 1; i < path.size(); ++i)
                    if (group[path[i]] != none)
                        place[group[path[i]]] = none;
                path.resize(from + 1);
                continue;
            }

            if (point_group != none)
                place[point_group] = static_cast<UInt32>(path.size());
            path.push_back(vertex);
        }

        write_ring(0);
        for (const UInt32 vertex : path)
            if (group[vertex] != none)
                place[group[vertex]] = none;
    }
    return group_count != 0;
}

void Detail::assemblePolygons(const ClipRings & rings, Geometry & result)
{
    result.clear(GeometryType::MultiPolygon);

    const size_t ring_count = rings.ringCount();

    /// The exterior rings, and for every hole its exterior ring.
    Vector<UInt32> exteriors;
    Vector<UInt32> holes;
    Vector<Float64> areas(ring_count);
    for (size_t i = 0; i < ring_count; ++i)
    {
        checkInterrupt();
        areas[i] = doubledClockwiseArea(rings.ring(i));
        if (areas[i] > 0)
            exteriors.push_back(static_cast<UInt32>(i));
        else if (areas[i] < 0)
            holes.push_back(static_cast<UInt32>(i));
    }
    if (exteriors.empty())
        return;

    Vector<UInt32> exterior_of_hole(holes.size(), none);
    if (exteriors.size() == 1)
    {
        /// A valid polygon has its holes inside.
        assignWithInterrupt(exterior_of_hole, holes.size(), 0);
    }
    else if (!holes.empty())
    {
        Vector<Box> boxes(exteriors.size());
        for (size_t i = 0; i < exteriors.size(); ++i)
        {
            checkInterrupt();
            boxes[i] = boxOf(rings.ring(exteriors[i]));
        }

        for (size_t i = 0; i < holes.size(); ++i)
        {
            const PointsView hole = rings.ring(holes[i]);
            const Box hole_box = boxOf(hole);
            /// Every hole is compared with the boxes of all exterior rings.
            checkInterrupt(hole.size() + exteriors.size());

            /// The holes of valid polygons are inside exterior rings, so if the hole is in the box of one exterior ring
            /// only, it is the ring: the look at the ring itself, which takes time, is not needed.
            size_t candidate_count = 0;
            for (size_t j = 0; j < exteriors.size() && candidate_count < 2; ++j)
            {
                if (isBoxInBox(hole_box, boxes[j]))
                {
                    exterior_of_hole[i] = static_cast<UInt32>(j);
                    ++candidate_count;
                }
            }
            if (candidate_count < 2)
                continue;

            exterior_of_hole[i] = none;
            for (size_t j = 0; j < exteriors.size(); ++j)
            {
                if (!isBoxInBox(hole_box, boxes[j]))
                    continue;
                /// Of the exterior rings around the hole (a polygon can be in a hole of another one) the smallest one.
                if (exterior_of_hole[i] != none && areas[exteriors[j]] >= areas[exteriors[exterior_of_hole[i]]])
                    continue;
                checkInterrupt(rings.ring(exteriors[j]).size());
                if (isHoleInRing(hole, rings.ring(exteriors[j])))
                    exterior_of_hole[i] = static_cast<UInt32>(j);
            }
        }
    }

    /// The holes of every exterior ring as a list: the first one, and the next one of every hole.
    Vector<UInt32> first_hole(exteriors.size(), none);
    Vector<UInt32> next_hole(holes.size(), none);
    for (size_t i = holes.size(); i > 0; --i)
    {
        const UInt32 exterior = exterior_of_hole[i - 1];
        if (exterior == none)
            continue;
        next_hole[i - 1] = first_hole[exterior];
        first_hole[exterior] = static_cast<UInt32>(i - 1);
    }
    checkInterruptAfterPass(holes.size());

    result.points.reserve(rings.points.size());
    for (size_t i = 0; i < exteriors.size(); ++i)
    {
        checkInterrupt();
        result.addPart(rings.ring(exteriors[i]));
        for (UInt32 hole = first_hole[i]; hole != none; hole = next_hole[hole])
        {
            checkInterrupt();
            result.addPart(rings.ring(holes[hole]));
        }
        result.endPolygon();
    }
}


bool clipByBox(const GeometryView & geometry, Float64 xmin, Float64 ymin, Float64 xmax, Float64 ymax, Geometry & result)
{
    const GeometryType type = geometry.type == GeometryType::Box ? GeometryType::Ring : geometry.type;
    result.clear(type);

    if (std::isnan(xmin) || std::isnan(ymin) || std::isnan(xmax) || std::isnan(ymax))
        return false;
    if (xmin > xmax)
        std::swap(xmin, xmax);
    if (ymin > ymax)
        std::swap(ymin, ymax);
    const Box box(Point(xmin, ymin), Point(xmax, ymax));

    if (isEmpty(geometry))
        return true;
    if (Detail::hasNaN(geometry))
        return false;

    const Box geometry_box = boxOf(geometry);
    if (geometry_box.max_corner.x < xmin || geometry_box.min_corner.x > xmax || geometry_box.max_corner.y < ymin || geometry_box.min_corner.y > ymax)
        return true;

    /// A box without the inside.
    if (xmin == xmax || ymin == ymax)
        return false;

    /// Nothing of the geometry is on the border of the box or outside it: the geometry is the result as it is.
    /// Polygons that touch the border from the inside are not: they are written anew, with the rings oriented.
    if (geometry_box.min_corner.x > xmin && geometry_box.max_corner.x < xmax && geometry_box.min_corner.y > ymin && geometry_box.max_corner.y < ymax)
    {
        result.assign(geometry);
        return true;
    }

    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
            clipPoints(geometry, box, result);
            break;
        case Dimension::Linear:
            clipLines(geometry, box, result);
            break;
        case Dimension::Areal:
            clipPolygons(geometry, geometry_box, box, result);
            break;
    }

    if (result.empty())
        result.clear(type);
    else
        result.unwrapSingle();
    return true;
}

bool clipByBoxOfGeometry(const GeometryView & geometry, const GeometryView & box, Geometry & result)
{
    if (isEmpty(box) || Detail::hasNaN(box))
    {
        result.clear(geometry.type == GeometryType::Box ? GeometryType::Ring : geometry.type);
        return false;
    }
    const Box bounds = boxOf(box);
    return clipByBox(geometry, bounds.min_corner.x, bounds.min_corner.y, bounds.max_corner.x, bounds.max_corner.y, result);
}

}

}
