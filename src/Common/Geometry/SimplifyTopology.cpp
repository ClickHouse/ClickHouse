#include <Common/Geometry/SimplifyTopology.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/SimplifyTopologyBoxTree.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <span>

/** The algorithm follows `TopologyPreservingSimplifier`, `TaggedLinesSimplifier`, `TaggedLineStringSimplifier`,
  * `LineSegmentIndex` and `ComponentJumpChecker` of JTS (which GEOS, and so PostGIS, has a port of), with other data:
  *
  * - All points are in one array, and a segment is a slot of an array: the slot `i` is the segment that starts
  *   at the point `i` and ends at the point `slot_end[i]`. At first every slot ends at the next point. When the
  *   section of the points `i .. j` is replaced by a segment, the slot `i` gets the end `j` and the slots between
  *   them die. So the segments that are not simplified yet (the "input index" of JTS) and the segments of the result
  *   (its "output index") are one set, which is all that the crossing test needs: the two differ only in that
  *   the segments of the section that is being replaced are not tested, and those are the slots `i .. j - 1`.
  * - The spatial index is a static packed R-tree of the runs of 16 consecutive slots of a line (`CountingBoxTree`):
  *   it is built without a sort of the segments, a run that is replaced is skipped by its counter, and the box
  *   of the run where a new segment starts grows to hold its end. JTS inserts and removes every segment
  *   in a quadtree.
  * - The Douglas-Peucker recursion is a loop with a stack of sections.
  * - The lines that a section could jump over are found by an index of their envelopes instead of a scan of all lines.
  */

/// A multiplication and an addition must not be contracted to one fused operation: the distances and the areas decide
/// which points are removed, and the results must be the same on every architecture and the same as in PostGIS.
/// ClickHouse is compiled with `-ffp-contract=off`; this keeps the code correct with the default setting of the compiler as well.
#pragma STDC FP_CONTRACT OFF

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

namespace
{

constexpr UInt32 dead_slot = std::numeric_limits<UInt32>::max();
constexpr UInt32 no_line = std::numeric_limits<UInt32>::max();
constexpr UInt32 run_size = 16;

Float64 distance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// The distance from a point to a segment, with the operations of JTS (`Distance.pointToSegment`):
/// the choice of the farthest point and the comparison with the tolerance depend on the last bit.
struct SegmentDistance
{
    Point a;
    Point b;
    Float64 dx;
    Float64 dy;
    Float64 length_squared;
    Float64 length;
    bool is_point;

    SegmentDistance(const Point & a_, const Point & b_)
        : a(a_)
        , b(b_)
        , dx(b.x - a.x)
        , dy(b.y - a.y)
        , length_squared(dx * dx + dy * dy)
        , length(std::sqrt(length_squared))
        , is_point(a.x == b.x && a.y == b.y)
    {
    }

    [[nodiscard]] Float64 to(const Point & p) const
    {
        if (is_point)
            return distance(p, a);

        const Float64 r = ((p.x - a.x) * dx + (p.y - a.y) * dy) / length_squared;
        if (r <= 0.0)
            return distance(p, a);
        if (r >= 1.0)
            return distance(p, b);

        const Float64 s = ((a.y - p.y) * dx - (a.x - p.x) * dy) / length_squared;
        return std::fabs(s) * length;
    }
};

Box boxOf(const Point & a, const Point & b)
{
    return Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y)));
}

void expandBox(Box & box, const Point & point)
{
    box.min_corner.x = std::min(box.min_corner.x, point.x);
    box.min_corner.y = std::min(box.min_corner.y, point.y);
    box.max_corner.x = std::max(box.max_corner.x, point.x);
    box.max_corner.y = std::max(box.max_corner.y, point.y);
}

bool boxesIntersect(const Box & a, const Box & b)
{
    return a.min_corner.x <= b.max_corner.x && a.max_corner.x >= b.min_corner.x && a.min_corner.y <= b.max_corner.y
        && a.max_corner.y >= b.min_corner.y;
}

/// The point is in the bounding box of the segment.
bool inBoxOf(const Point & a, const Point & b, const Point & q)
{
    return q.x >= std::min(a.x, b.x) && q.x <= std::max(a.x, b.x) && q.y >= std::min(a.y, b.y) && q.y <= std::max(a.y, b.y);
}

/// The segments `p1 p2` and `q1 q2` have a common point that is not an end of both of them: they cross, one of them
/// ends inside the other one, or they overlap. Two segments that only share an end do not.
/// This is `LineIntersector.isInteriorIntersection` of JTS after `RobustLineIntersector.computeIntersection`,
/// without the calculation of the point: it is one of the ends unless the segments cross properly.
/// The bounding boxes of the segments must intersect.
bool hasInteriorIntersection(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    const int p_q1 = sideExact(p1, p2, q1);
    const int p_q2 = sideExact(p1, p2, q2);
    if ((p_q1 > 0 && p_q2 > 0) || (p_q1 < 0 && p_q2 < 0))
        return false;

    const int q_p1 = sideExact(q1, q2, p1);
    const int q_p2 = sideExact(q1, q2, p2);
    if ((q_p1 > 0 && q_p2 > 0) || (q_p1 < 0 && q_p2 < 0))
        return false;

    if (p_q1 == 0 && p_q2 == 0 && q_p1 == 0 && q_p2 == 0)
    {
        /// The segments are on one line: the intersection is between two of the ends.
        const bool q1_in_p = inBoxOf(p1, p2, q1);
        const bool q2_in_p = inBoxOf(p1, p2, q2);
        const bool p1_in_q = inBoxOf(q1, q2, p1);
        const bool p2_in_q = inBoxOf(q1, q2, p2);

        Point first;
        Point second;
        bool is_one_point = false;
        if (q1_in_p && q2_in_p)
        {
            first = q1;
            second = q2;
        }
        else if (p1_in_q && p2_in_q)
        {
            first = p1;
            second = p2;
        }
        else if (q1_in_p && p1_in_q)
        {
            first = q1;
            second = p1;
            is_one_point = q1 == p1 && !q2_in_p && !p2_in_q;
        }
        else if (q1_in_p && p2_in_q)
        {
            first = q1;
            second = p2;
            is_one_point = q1 == p2 && !q2_in_p && !p1_in_q;
        }
        else if (q2_in_p && p1_in_q)
        {
            first = q2;
            second = p1;
            is_one_point = q2 == p1 && !q1_in_p && !p2_in_q;
        }
        else if (q2_in_p && p2_in_q)
        {
            first = q2;
            second = p2;
            is_one_point = q2 == p2 && !q1_in_p && !p1_in_q;
        }
        else
            return false;

        auto is_end_of_both = [&](const Point & point) { return (point == p1 || point == p2) && (point == q1 || point == q2); };
        return !is_end_of_both(first) || (!is_one_point && !is_end_of_both(second));
    }

    /// One point. If two ends are equal, it is that point; otherwise it is inside at least one of the segments.
    if (p_q1 == 0 || p_q2 == 0 || q_p1 == 0 || q_p2 == 0)
        return !(p1 == q1 || p1 == q2 || p2 == q1 || p2 == q2);

    return true;
}

/// `TaggedLineStringSimplifier.hasInvalidIntersection`: the segments are equal, or they intersect not only at ends.
bool hasInvalidIntersection(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    if ((p1 == q1 && p2 == q2) || (p1 == q2 && p2 == q1))
        return true;
    return hasInteriorIntersection(p1, p2, q1, q2);
}

/// Whether the segment `p1 p2` crosses the horizontal ray from `p` to the right: `RayCrossingCounter.countSegment`
/// of JTS. A segment that the point is on does not count.
bool crossesRay(const Point & p, const Point & p1, const Point & p2)
{
    if (p1.x < p.x && p2.x < p.x)
        return false;
    if (p.x == p2.x && p.y == p2.y)
        return false;
    if (p1.y == p.y && p2.y == p.y)
        return false;

    if ((p1.y > p.y && p2.y <= p.y) || (p2.y > p.y && p1.y <= p.y))
    {
        int side = sideExact(p1, p2, p);
        if (p2.y < p1.y)
            side = -side;
        return side > 0;
    }
    return false;
}

/// A line or a ring that is simplified.
struct Line
{
    /// Its points are `points[begin .. end)`.
    UInt32 begin = 0;
    UInt32 end = 0;
    /// The index of the run of its first slots.
    UInt32 first_run = 0;
    /// The least number of points of the result: 4 if the line is closed, 2 otherwise.
    UInt32 min_size = 2;
    /// The point that tells on which side of another line this line is: its second point before it is simplified,
    /// and the first point of the result after that.
    UInt32 component_point = 0;
    /// It is a ring of a polygon: its first point can be removed.
    bool is_ring = false;
    /// The points of the result are `result_points[result_begin .. result_end)`.
    size_t result_begin = 0;
    size_t result_end = 0;
};

struct Section
{
    UInt32 from;
    UInt32 to;
    UInt32 depth;
};

class Simplifier
{
public:
    /// `parts` are the lines and the rings that are simplified together: of one geometry, or of all the members
    /// of a collection. `is_ring` tells for every part whether it is a ring of a polygon.
    Simplifier(std::span<const Part> parts, std::span<const UInt8> is_ring, Float64 tolerance_) : tolerance(tolerance_)
    {
        size_t total = 0;
        for (const Part & part : parts)
            total += part.size;
        checkInterruptAfterPass(parts.size());
        /// The indexes of the points and of the slots after them are 32-bit.
        if (total >= dead_slot - 2 * run_size)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points to simplify: {}", total);

        points.reserve(total);
        part_lines.reserve(parts.size());
        for (size_t part_number = 0; part_number < parts.size(); ++part_number)
        {
            checkInterrupt();
            const Part & part = parts[part_number];
            /// A line of one point has no segments: it is copied to the result as it is.
            if (part.size < 2)
            {
                part_lines.push_back(no_line);
                continue;
            }

            Line line;
            line.begin = static_cast<UInt32>(points.size());
            appendWithInterrupt(points, part.data, part.data + part.size);
            line.end = static_cast<UInt32>(points.size());
            line.min_size = part.data[0] == part.data[part.size - 1] ? 4 : 2;
            line.is_ring = is_ring[part_number] != 0;
            line.component_point = line.begin + 1;
            part_lines.push_back(static_cast<UInt32>(lines.size()));
            lines.push_back(line);
        }

        resizeWithInterrupt(slot_end, points.size());
        Vector<Box> boxes;
        Vector<UInt32> weights;
        for (Line & line : lines)
        {
            checkInterrupt();
            line.first_run = static_cast<UInt32>(run_first.size());
            const UInt32 last = line.end - 1;
            forEachIndexWithInterrupt(line.begin, last, [&](size_t slot) { slot_end[slot] = static_cast<UInt32>(slot + 1); });
            slot_end[last] = dead_slot;

            for (UInt32 first = line.begin; first < last; first += run_size)
            {
                /// A run is a step: a line of millions of points has hundreds of thousands of them.
                checkInterrupt();
                const UInt32 count = std::min(run_size, last - first);
                Box box(points[first], points[first]);
                for (UInt32 i = first + 1; i <= first + count; ++i)
                    expandBox(box, points[i]);
                run_first.push_back(first);
                boxes.push_back(box);
                weights.push_back(count);
            }
        }
        /// The end of the slots of the last run.
        run_first.push_back(static_cast<UInt32>(points.size()));
        segment_index.build(boxes, weights);

        /// The lines that a section can jump over are looked for only if there is more than one line.
        if (lines.size() > 1)
        {
            boxes.clear();
            for (const Line & line : lines)
            {
                checkInterrupt();
                Box box(points[line.begin], points[line.begin]);
                forEachIndexWithInterrupt(line.begin + 1, line.end, [&](size_t i) { expandBox(box, points[i]); });
                boxes.push_back(box);
            }
            line_index.build(boxes);
        }

        result_points.reserve(points.size());
    }

    void simplifyAll()
    {
        for (size_t i = 0; i < lines.size(); ++i)
            simplifyLine(i);
    }

    /// Adds the simplified line of a part of the geometry to the result.
    void appendResult(size_t part_number, const Part & part, Geometry & result) const
    {
        if (part_lines[part_number] == no_line)
        {
            result.add(part.points());
            return;
        }
        const Line & line = lines[part_lines[part_number]];
        for (size_t i = line.result_begin; i < line.result_end; ++i)
        {
            checkInterruptAtStep(i);
            result.add(points[result_points[i]]);
        }
    }

private:
    const Float64 tolerance;

    Vector<Point> points;
    /// The end of the segment that starts at the point, or `dead_slot`.
    Vector<UInt32> slot_end;
    Vector<Line> lines;
    /// The line of every part of the geometry, or `no_line`.
    Vector<UInt32> part_lines;
    /// The first slot of every run, and the end of all slots. A run has `run_size` slots, or less at the end of a line:
    /// the slots of a run are `[run_first[run], min(run_first[run] + run_size, run_first[run + 1]))`, where the last one
    /// of a line (its last point) is dead from the start.
    Vector<UInt32> run_first;
    CountingBoxTree segment_index;
    CountingBoxTree line_index;
    /// The indexes of the points of the simplified lines.
    Vector<UInt32> result_points;
    Vector<Section> stack;

    [[nodiscard]] size_t runOf(const Line & line, UInt32 slot) const { return line.first_run + (slot - line.begin) / run_size; }

    /// Some segment, except the slots `[excluded_begin, excluded_end)`, has an invalid intersection with the segment `a b`.
    [[nodiscard]] bool hasIntersection(const Point & a, const Point & b, UInt32 excluded_begin, UInt32 excluded_end) const
    {
        const Box query = boxOf(a, b);
        return segment_index.anyIntersecting(query, [&](size_t run)
        {
            const UInt32 first = run_first[run];
            const UInt32 last = std::min(first + run_size, run_first[run + 1]);
            /// Nothing of the section that is being replaced is tested.
            if (first >= excluded_begin && last <= excluded_end)
                return false;
            for (UInt32 slot = first; slot < last; ++slot)
            {
                const UInt32 end = slot_end[slot];
                if (end == dead_slot || (slot >= excluded_begin && slot < excluded_end))
                    continue;
                const Point & p1 = points[slot];
                const Point & p2 = points[end];
                if (boxesIntersect(boxOf(p1, p2), query) && hasInvalidIntersection(p1, p2, a, b))
                    return true;
            }
            return false;
        });
    }

    /// `ComponentJumpChecker.hasJump`: another line has its point inside `section_box` and on the other side of
    /// the segment `a b` than of the section that the segment replaces. `section_crossings(point)` tells whether
    /// the number of the crossings of the section and the ray from the point is odd.
    template <typename SectionCrossings>
    [[nodiscard]] bool hasJump(
        size_t line_number, const Box & section_box, const Point & a, const Point & b, SectionCrossings && section_crossings) const
    {
        return line_index.anyIntersecting(section_box, [&](size_t other)
        {
            if (other == line_number)
                return false;
            const Point & point = points[lines[other].component_point];
            if (!coveredBy(point, section_box))
                return false;
            return section_crossings(point) != crossesRay(point, a, b);
        });
    }

    /// `TaggedLineStringSimplifier.isTopologyValid` for the section `from .. to` of a line.
    [[nodiscard]] bool isSectionReplaceable(size_t line_number, UInt32 from, UInt32 to) const
    {
        const Point & a = points[from];
        const Point & b = points[to];
        if (hasIntersection(a, b, from, to))
            return false;

        if (lines.size() < 2)
            return true;

        Box section_box(a, a);
        forEachIndexWithInterrupt(from + 1, static_cast<size_t>(to) + 1, [&](size_t i) { expandBox(section_box, points[i]); });
        return !hasJump(line_number, section_box, a, b, [&](const Point & point)
        {
            bool is_odd = false;
            for (UInt32 i = from; i < to; ++i)
            {
                checkInterruptAtStep(i);
                is_odd ^= crossesRay(point, points[i], points[i + 1]);
            }
            return is_odd;
        });
    }

    /// Replaces the section `from .. to` of a line by one segment.
    void flatten(const Line & line, UInt32 from, UInt32 to)
    {
        slot_end[from] = to;
        forEachIndexWithInterrupt(from + 1, to, [&](size_t slot) { slot_end[slot] = dead_slot; });

        const size_t last_run = runOf(line, to - 1);
        for (size_t run = runOf(line, from + 1); run <= last_run; ++run)
        {
            checkInterruptAtStep(run);
            const UInt32 dead_begin = std::max(run_first[run], from + 1);
            const UInt32 dead_end = std::min({run_first[run] + run_size, run_first[run + 1], to});
            segment_index.decrease(run, dead_end - dead_begin);
        }
        segment_index.expand(runOf(line, from), points[to]);
    }

    void simplifyLine(size_t line_number)
    {
        Line & line = lines[line_number];
        const UInt32 last = line.end - 1;

        /// The result is the first point and the ends of the segments.
        line.result_begin = result_points.size();
        result_points.push_back(line.begin);
        UInt32 segment_count = 0;

        stack.clear();
        stack.push_back(Section{line.begin, last, 0});
        while (!stack.empty())
        {
            const UInt32 from = stack.back().from;
            const UInt32 to = stack.back().to;
            const UInt32 depth = stack.back().depth + 1;
            stack.pop_back();

            /// Every section is searched for its farthest point, and the sections can shrink by one point at a time.
            checkInterrupt(to - from);

            /// A section of one segment stays as it is.
            if (from + 1 == to)
            {
                result_points.push_back(to);
                ++segment_count;
                continue;
            }

            bool is_replaceable = true;

            /// The result must have enough points. If it does not have them yet, and it would not have them
            /// in the worst case, when all sections that are still to be visited become one segment each,
            /// this section is not replaced.
            const UInt32 result_size = segment_count == 0 ? 0 : segment_count + 1;
            if (result_size < line.min_size && depth + 1 < line.min_size)
                is_replaceable = false;

            Float64 max_distance = -1.0;
            UInt32 farthest = from;
            {
                /// The points of the section are counted above, but a section of millions of points
                /// is a long loop by itself.
                const SegmentDistance segment(points[from], points[to]);
                forEachIndexWithInterrupt(from + 1, to, [&](size_t i)
                {
                    const Float64 point_distance = segment.to(points[i]);
                    if (point_distance > max_distance)
                    {
                        max_distance = point_distance;
                        farthest = static_cast<UInt32>(i);
                    }
                });
            }

            /// No distance is a number: the coordinates are so large that the calculation overflows.
            /// There is no point to split the section at, and it is left as it is, as PostGIS leaves it.
            if (farthest == from)
            {
                for (UInt32 i = from + 1; i <= to; ++i)
                {
                    checkInterruptAtStep(i);
                    result_points.push_back(i);
                }
                segment_count += to - from;
                continue;
            }

            if (max_distance > tolerance)
                is_replaceable = false;

            if (is_replaceable && isSectionReplaceable(line_number, from, to))
            {
                flatten(line, from, to);
                result_points.push_back(to);
                ++segment_count;
                continue;
            }

            stack.push_back(Section{farthest, to, depth});
            stack.push_back(Section{from, farthest, depth});
        }
        line.result_end = result_points.size();

        if (line.is_ring && line.end - line.begin >= 4 && points[line.begin] == points[last])
            simplifyRingEndpoint(line_number);

        line.component_point = result_points[line.result_begin];
    }

    /// `TaggedLineStringSimplifier.simplifyRingEndpoint`: the first point of a ring is not looked at by the loop above.
    /// It is removed if the segment between its neighbours in the result is within the tolerance from it and valid.
    void simplifyRingEndpoint(size_t line_number)
    {
        Line & line = lines[line_number];
        if (line.result_end - line.result_begin <= line.min_size)
            return;

        const UInt32 first_start = result_points[line.result_begin];
        const UInt32 first_end = result_points[line.result_begin + 1];
        const UInt32 last_start = result_points[line.result_end - 2];
        const UInt32 last_end = result_points[line.result_end - 1];

        const Point & end_point = points[first_start];
        const Point & a = points[last_start];
        const Point & b = points[first_end];
        if (!(SegmentDistance(a, b).to(end_point) <= tolerance))
            return;

        /// If the two segments are already on one line, nothing changes, and the tests below would find the segments themselves.
        if (sideExact(a, b, end_point) != 0)
        {
            if (hasIntersection(a, b, 0, 0))
                return;

            if (lines.size() > 1)
            {
                Box section_box = boxOf(end_point, b);
                expandBox(section_box, a);
                expandBox(section_box, points[last_end]);
                const bool has_jump = hasJump(line_number, section_box, a, b, [&](const Point & point)
                {
                    return crossesRay(point, end_point, b) != crossesRay(point, a, points[last_end]);
                });
                if (has_jump)
                    return;
            }
        }

        slot_end[first_start] = dead_slot;
        segment_index.decrease(runOf(line, first_start), 1);
        slot_end[last_start] = first_end;
        segment_index.expand(runOf(line, last_start), b);

        result_points[line.result_begin] = last_start;
        result_points.pop_back();
        --line.result_end;
    }
};

/// A geometry of points is returned as it is; a `MultiPoint` of one point as the point.
void copyPoints(const GeometryView & geometry, size_t point_count, Geometry & result)
{
    result.clear(point_count == 1 ? GeometryType::Point : GeometryType::MultiPoint);
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        result.add(part.points());
    }
}

/// Adds what is simplified of a geometry to `parts`: its lines and its rings that have points. A polygon without
/// the exterior ring is empty whatever holes it has (PostGIS has no such polygons), so its holes are dropped too.
/// Returns the number of the polygons that have points.
size_t collectParts(const GeometryView & geometry, Vector<Part> & parts, Vector<UInt8> & is_ring)
{
    const bool is_areal = geometry.dimension == Dimension::Areal;
    size_t polygon_count = 0;
    bool is_in_empty_polygon = false;
    for (size_t i = 0; i < geometry.parts.size(); ++i)
    {
        checkInterrupt();
        const Part & part = geometry.parts[i];
        const bool starts_polygon = is_areal && (i == 0 || part.starts_polygon);
        if (starts_polygon)
        {
            is_in_empty_polygon = part.size == 0;
            polygon_count += part.size != 0;
        }
        if (part.size == 0 || is_in_empty_polygon)
            continue;
        pushBackWithInterrupt(parts, part);
        parts.back().starts_polygon = starts_polygon;
        pushBackWithInterrupt(is_ring, static_cast<UInt8>(is_areal));
    }
    return polygon_count;
}

/// Writes a geometry that was simplified. `parts` are its parts that `collectParts` added, and `first_part` is
/// the number of the first one of them among the parts of the simplifier.
void writeSimplified(
    const GeometryView & geometry, std::span<const Part> parts, size_t first_part, size_t polygon_count, const Simplifier & simplifier,
    Geometry & result)
{
    if (geometry.dimension != Dimension::Areal)
    {
        const bool is_single = parts.size() == 1;
        result.clear(is_single ? GeometryType::LineString : GeometryType::MultiLineString);
        for (size_t i = 0; i < parts.size(); ++i)
        {
            checkInterrupt();
            simplifier.appendResult(first_part + i, parts[i], result);
            if (!is_single)
                result.endPart();
        }
        return;
    }

    if (geometry.type == GeometryType::Ring && parts.size() == 1)
    {
        result.clear(GeometryType::Ring);
        simplifier.appendResult(first_part, parts[0], result);
        return;
    }

    const bool is_single = polygon_count == 1;
    result.clear(is_single ? GeometryType::Polygon : GeometryType::MultiPolygon);
    for (size_t i = 0; i < parts.size(); ++i)
    {
        checkInterrupt();
        if (!is_single && i != 0 && parts[i].starts_polygon)
            result.endPolygon();
        simplifier.appendResult(first_part + i, parts[i], result);
        result.endPart();
    }
    if (!is_single)
        result.endPolygon();
}

[[noreturn]] void throwNegativeTolerance(Float64 tolerance)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The tolerance of the simplification must not be negative, got {}", tolerance);
}

}

void simplifyPreserveTopology(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    /// An empty geometry is returned before the tolerance is looked at, as PostGIS does.
    const size_t point_count = pointCount(geometry);
    if (point_count == 0)
    {
        result.assign(geometry);
        return;
    }

    if (tolerance < 0.0)
        throwNegativeTolerance(tolerance);

    if (geometry.dimension == Dimension::Pointlike)
    {
        copyPoints(geometry, point_count, result);
        return;
    }

    Vector<Part> parts;
    Vector<UInt8> is_ring;
    parts.reserve(geometry.parts.size());
    is_ring.reserve(geometry.parts.size());
    const size_t polygon_count = collectParts(geometry, parts, is_ring);

    if (parts.empty())
    {
        result.clear(geometry.type == GeometryType::Box ? GeometryType::Ring : geometry.type);
        return;
    }

    Simplifier simplifier(parts, is_ring, tolerance);
    simplifier.simplifyAll();
    writeSimplified(geometry, parts, 0, polygon_count, simplifier, result);
}

void simplifyPreserveTopologyOfCollection(const CollectionView & geometry, Float64 tolerance, GeometryOrCollection & result)
{
    if (!geometry.is_collection)
    {
        simplifyPreserveTopology(geometry.members.front(), tolerance, result.startGeometry());
        return;
    }

    result.startCollection();

    /// The lines and the rings of all members are simplified together, one after another in the order of the members:
    /// a segment that replaces a section of a line of one member must not cross a line or a ring of another one.
    struct MemberParts
    {
        size_t begin = 0;
        size_t end = 0;
        size_t polygon_count = 0;
        size_t point_count = 0;
    };
    Vector<MemberParts> parts_of_members;
    Vector<Part> parts;
    Vector<UInt8> is_ring;
    bool has_points = false;
    for (const GeometryView & member : geometry.members)
    {
        checkInterrupt();
        MemberParts of_member;
        of_member.point_count = pointCount(member);
        has_points |= of_member.point_count != 0;
        of_member.begin = parts.size();
        if (member.dimension != Dimension::Pointlike)
            of_member.polygon_count = collectParts(member, parts, is_ring);
        of_member.end = parts.size();
        pushBackWithInterrupt(parts_of_members, of_member);
    }

    /// A collection without points is returned before the tolerance is looked at, as a geometry is.
    if (has_points && tolerance < 0.0)
        throwNegativeTolerance(tolerance);

    std::optional<Simplifier> simplifier;
    if (!parts.empty())
    {
        simplifier.emplace(parts, is_ring, tolerance);
        simplifier->simplifyAll();
    }

    for (size_t i = 0; i < geometry.members.size(); ++i)
    {
        checkInterrupt();
        const GeometryView & member = geometry.members[i];
        const MemberParts & of_member = parts_of_members[i];

        /// The empty members are dropped, as the empty elements of a multi-geometry are, and so is a polygon that
        /// has only holes. But a collection without points is returned as it is, as an empty geometry is.
        if (!has_points)
        {
            result.addMember(member.type).assign(member);
            continue;
        }
        if (of_member.point_count == 0 || (member.dimension != Dimension::Pointlike && of_member.begin == of_member.end))
            continue;

        Geometry & simplified = result.addMember(member.type);
        if (member.dimension == Dimension::Pointlike)
            copyPoints(member, of_member.point_count, simplified);
        else
            writeSimplified(
                member, std::span<const Part>(parts.data() + of_member.begin, of_member.end - of_member.begin), of_member.begin,
                of_member.polygon_count, *simplifier, simplified);
    }
}

}

}
