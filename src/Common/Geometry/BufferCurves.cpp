#include <Common/Geometry/BufferCurves.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/NodingIntersection.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
}

}

namespace DB::Geo::BufferDetail
{

namespace
{

constexpr Float64 pi = std::numbers::pi;
constexpr Float64 pi_over_2 = pi / 2.0;
constexpr Float64 pi_times_2 = 2.0 * pi;

constexpr int clockwise = -1;
constexpr int counterclockwise = 1;

/// If the offset segments of a corner are nearer to each other than this part of the distance, one point is enough.
constexpr Float64 offset_segment_separation_factor = 1.0e-3;
/// The same for the ends of the offset segments of a concave corner.
constexpr Float64 inside_turn_vertex_snap_distance_factor = 1.0e-3;
/// Points of a curve nearer to the previous one than this part of the distance are dropped.
constexpr Float64 curve_vertex_snap_distance_factor = 1.0e-4;
/// How much nearer to the offset segment than to the vertex the closing points of a narrow concave corner are.
constexpr int max_closing_seg_len_factor = 80;

/// The tolerance of the simplification of the input, as a part of the distance.
constexpr Float64 simplify_factor = 0.01;
constexpr size_t simplify_points_to_check = 10;

/// The arcs of a circle are taken from a table up to this number of segments in a circle.
constexpr Int64 max_circle_table_size = 4096;

/// An arc with a huge number of segments has most of its points dropped as too near to the previous one.
/// The ones that are certainly dropped are not calculated at all; if the coordinates are so large compared
/// to the distance that it is not certain for any point, this is the limit of the points calculated in vain.
constexpr UInt64 max_dropped_arc_points = 1ULL << 26;

Float64 sinSnap(Float64 angle)
{
    const Float64 result = std::sin(angle);
    return std::abs(result) < 5e-16 ? 0.0 : result;
}

Float64 cosSnap(Float64 angle)
{
    const Float64 result = std::cos(angle);
    return std::abs(result) < 5e-16 ? 0.0 : result;
}

Float64 angleOf(const Point & p0, const Point & p1)
{
    const Float64 dx = p1.x - p0.x;
    const Float64 dy = p1.y - p0.y;
    return std::atan2(dy, dx);
}

/// The angle in the range (-pi, pi]. The angle is finite.
Float64 normalizeAngle(Float64 angle)
{
    while (angle > pi)
        angle -= pi_times_2;
    while (angle <= -pi)
        angle += pi_times_2;
    return angle;
}

Float64 angleBetweenOriented(const Point & tip1, const Point & tail, const Point & tip2)
{
    const Float64 a1 = angleOf(tail, tip1);
    const Float64 a2 = angleOf(tail, tip2);
    const Float64 difference = a2 - a1;
    if (difference <= -pi)
        return difference + pi_times_2;
    if (difference > pi)
        return difference - pi_times_2;
    return difference;
}

Point project(const Point & point, Float64 distance, Float64 direction)
{
    const Float64 x = point.x + distance * cosSnap(direction);
    const Float64 y = point.y + distance * sinSnap(direction);
    return Point(x, y);
}

Float64 pointToLinePerpendicular(const Point & p, const Point & a, const Point & b)
{
    const Float64 len2 = (b.x - a.x) * (b.x - a.x) + (b.y - a.y) * (b.y - a.y);
    const Float64 s = ((a.y - p.y) * (b.x - a.x) - (a.x - p.x) * (b.y - a.y)) / len2;
    return std::abs(s) * std::sqrt(len2);
}

/// The point where the line through `line1`, `line2` meets the segment `seg1`, `seg2` (`Intersection.lineSegment` of JTS).
bool lineSegmentIntersection(const Point & line1, const Point & line2, const Point & seg1, const Point & seg2, Point & result)
{
    const int orientation1 = NodingDetail::orientation(line1, line2, seg1);
    if (orientation1 == 0)
    {
        result = seg1;
        return true;
    }
    const int orientation2 = NodingDetail::orientation(line1, line2, seg2);
    if (orientation2 == 0)
    {
        result = seg2;
        return true;
    }
    if ((orientation1 > 0 && orientation2 > 0) || (orientation1 < 0 && orientation2 < 0))
        return false;

    if (NodingDetail::lineIntersectionPoint(line1, line2, seg1, seg2, result))
        return true;

    const Float64 distance1 = pointToLinePerpendicular(seg1, line1, line2);
    const Float64 distance2 = pointToLinePerpendicular(seg2, line1, line2);
    result = distance1 < distance2 ? seg1 : seg2;
    return true;
}

/// A coordinate on the grid of the reduced precision (`PrecisionModel.makePrecise` of JTS).
Float64 makePrecise(Float64 value, Float64 scale)
{
    return roundHalfUp(value * scale) / scale;
}

struct OffsetSegment
{
    Point p0;
    Point p1;
};

/// The segment moved aside by the distance. The order of the operations is the one of JTS.
void computeOffsetSegment(const Point & p0, const Point & p1, int side, Float64 distance, OffsetSegment & offset)
{
    const Float64 side_sign = side == side_left ? 1.0 : -1.0;
    const Float64 dx = p1.x - p0.x;
    const Float64 dy = p1.y - p0.y;
    const Float64 len = std::sqrt(dx * dx + dy * dy);
    const Float64 ux = side_sign * distance * dx / len;
    const Float64 uy = side_sign * distance * dy / len;
    offset.p0.x = p0.x - uy;
    offset.p0.y = p0.y + ux;
    offset.p1.x = p1.x - uy;
    offset.p1.y = p1.y + ux;
}

}

/// `OffsetSegmentGenerator` and `OffsetSegmentString` of JTS: the points of one curve, appended to `out`.
class SegmentGenerator
{
public:
    SegmentGenerator(CurveBuilder & builder_, Float64 distance_, Vector<Point> & out_)
        : builder(builder_)
        , parameters(builder_.parameters)
        , out(out_)
        , start(out_.size())
        , distance(std::abs(distance_))
    {
        const Int64 quad_segs = std::max<Int64>(parameters.quad_segs, 1);
        fillet_angle_quantum = pi_over_2 / static_cast<Float64>(quad_segs);
        /// Non-round joins cause issues with short closing segments, so they are not used then.
        if (parameters.quad_segs >= 8 && parameters.join == BufferJoin::Round)
            closing_seg_length_factor = max_closing_seg_len_factor;
        min_vertex_distance = distance * curve_vertex_snap_distance_factor;
    }

    void initSideSegments(const Point & s1_, const Point & s2_, int side_)
    {
        s1 = s1_;
        s2 = s2_;
        side = side_;
        computeOffsetSegment(s1, s2, side, distance, offset1);
    }

    void addPoint(const Point & raw_point)
    {
        Point point = raw_point;
        if (builder.precision_scale != 0)
        {
            point.x = makePrecise(point.x, builder.precision_scale);
            point.y = makePrecise(point.y, builder.precision_scale);
        }
        if (out.size() > start && NodingDetail::pointDistance(point, out.back()) < min_vertex_distance)
            return;
        /// The curves of all lines of a geometry are in one array: gigabytes for a geometry of millions of points.
        pushBackWithInterrupt(out, point);
    }

    void addSegments(PointsView points, bool is_forward)
    {
        if (is_forward)
        {
            for (size_t i = 0; i < points.size(); ++i)
            {
                checkInterruptAtStep(i);
                addPoint(points[i]);
            }
        }
        else
        {
            for (size_t i = points.size(); i > 0; --i)
            {
                checkInterruptAtStep(i);
                addPoint(points[i - 1]);
            }
        }
    }

    void addFirstSegment() { addPoint(offset1.p0); }
    void addLastSegment() { addPoint(offset1.p1); }

    void closeRing()
    {
        if (out.size() == start)
            return;
        if (out[start] == out.back())
            return;
        pushBackWithInterrupt(out, out[start]);
    }

    void addNextSegment(const Point & p, bool add_start_point)
    {
        /// A segment of the line, with the points of the join before it.
        checkInterrupt(8);
        s0 = s1;
        s1 = s2;
        s2 = p;
        computeOffsetSegment(s0, s1, side, distance, offset0);
        computeOffsetSegment(s1, s2, side, distance, offset1);

        if (s1 == s2)
            return;

        const int orientation = NodingDetail::orientation(s0, s1, s2);
        const bool is_outside_turn
            = (orientation == clockwise && side == side_left) || (orientation == counterclockwise && side == side_right);

        if (orientation == 0)
            addCollinear(add_start_point);
        else if (is_outside_turn)
            addOutsideTurn(orientation, add_start_point);
        else
            addInsideTurn();
    }

    /// The cap at the end `p1` of a line. The last segment of the line is `p0_left`, `p1` for the side of the line that
    /// arrives at the cap and `p0_right`, `p1` for the side that leaves it: these are different points if a vertex next to
    /// the end is deleted as a shallow concavity on one side only. PostGIS makes the cap between the offsets of these
    /// two segments (JTS makes it for the first of them, and the curve steps to the offset of the other one after the cap).
    void addLineEndCap(const Point & p0_left, const Point & p0_right, const Point & p1)
    {
        OffsetSegment offset_left;
        computeOffsetSegment(p0_left, p1, side_left, distance, offset_left);
        OffsetSegment offset_right;
        computeOffsetSegment(p0_right, p1, side_right, distance, offset_right);

        switch (parameters.end_cap)
        {
            case BufferEndCap::Round:
            {
                /// The arc between the ends of the two offset segments. PostGIS takes its angles from these points
                /// (JTS takes them from the direction of the segment, which differs in the last bits).
                addCornerFillet(p1, offset_left.p1, offset_right.p1, clockwise, distance);
                break;
            }
            case BufferEndCap::Flat:
            {
                addPoint(offset_left.p1);
                addPoint(offset_right.p1);
                break;
            }
            case BufferEndCap::Square:
            {
                /// The direction of the cap. PostGIS takes it from the start of one segment to the point as far
                /// beyond the end as the other segment is long: for one segment it is twice the difference of its
                /// two points, but for the rounding of the sums, which is in the last bits of the corners of the cap.
                /// (JTS takes the difference of the two points.)
                const Float64 dx = (2.0 * p1.x - p0_right.x) - p0_left.x;
                const Float64 dy = (2.0 * p1.y - p0_right.y) - p0_left.y;
                const Float64 angle = std::atan2(dy, dx);
                const Float64 side_offset_x = std::abs(distance) * cosSnap(angle);
                const Float64 side_offset_y = std::abs(distance) * sinSnap(angle);
                addPoint(Point(offset_left.p1.x + side_offset_x, offset_left.p1.y + side_offset_y));
                addPoint(Point(offset_right.p1.x + side_offset_x, offset_right.p1.y + side_offset_y));
                break;
            }
        }
    }

    void createCircle(const Point & p)
    {
        addPoint(Point(p.x + distance, p.y));

        const Float64 segments = pi_times_2 / fillet_angle_quantum + 0.5;
        if (segments >= 1 && segments < static_cast<Float64>(max_circle_table_size))
        {
            /// The points of the arc are `p + distance * (cos, sin)` of angles that depend only on the number
            /// of segments: the same numbers as `addDirectedFillet` calculates.
            const Int64 quad_segs = std::max<Int64>(parameters.quad_segs, 1);
            if (builder.circle_quad_segs != quad_segs)
            {
                const Int64 count = static_cast<Int64>(segments);
                const Float64 angle_inc = pi_times_2 / static_cast<Float64>(count);
                builder.circle_cos.resize(count);
                builder.circle_sin.resize(count);
                for (Int64 i = 0; i < count; ++i)
                {
                    const Float64 angle = 0.0 + static_cast<Float64>(-i) * angle_inc;
                    builder.circle_cos[i] = cosSnap(angle);
                    builder.circle_sin[i] = sinSnap(angle);
                }
                builder.circle_quad_segs = quad_segs;
            }
            const size_t count = builder.circle_cos.size();
            for (size_t i = 0; i < count; ++i)
                addPoint(Point(p.x + distance * builder.circle_cos[i], p.y + distance * builder.circle_sin[i]));
        }
        else
            addDirectedFillet(p, 0.0, pi_times_2, clockwise, distance);

        closeRing();
    }

    void createSquare(const Point & p)
    {
        addPoint(Point(p.x + distance, p.y + distance));
        addPoint(Point(p.x + distance, p.y - distance));
        addPoint(Point(p.x - distance, p.y - distance));
        addPoint(Point(p.x - distance, p.y + distance));
        closeRing();
    }

private:
    CurveBuilder & builder;
    const BufferParameters & parameters;
    Vector<Point> & out;
    const size_t start;

    Float64 distance;
    Float64 fillet_angle_quantum = 0;
    Float64 min_vertex_distance = 0;
    int closing_seg_length_factor = 1;

    Point s0;
    Point s1;
    Point s2;
    OffsetSegment offset0;
    OffsetSegment offset1;
    int side = side_left;

    void addCollinear(bool add_start_point)
    {
        /// Only a line that turns back onto itself has something to add: the offsets of the two segments are
        /// on the opposite sides of the line.
        NodingDetail::SegmentCrossing crossing;
        NodingDetail::intersectSegments(s0, s1, s1, s2, crossing);
        if (crossing.count < 2)
            return;

        if (parameters.join == BufferJoin::Bevel || parameters.join == BufferJoin::Mitre)
        {
            if (add_start_point)
                addPoint(offset0.p1);
            addPoint(offset1.p0);
        }
        else
            addCornerFillet(s1, offset0.p1, offset1.p0, clockwise, distance);
    }

    void addOutsideTurn(int orientation, bool add_start_point)
    {
        /// The offset segments nearly meet: one point is enough. (PostGIS takes the end of the first segment;
        /// JTS takes now the one of the longer segment, and has a larger factor.)
        if (NodingDetail::pointDistance(offset0.p1, offset1.p0) < distance * offset_segment_separation_factor)
        {
            addPoint(offset0.p1);
            return;
        }

        if (parameters.join == BufferJoin::Mitre)
            addMitreJoin(s1);
        else if (parameters.join == BufferJoin::Bevel)
            addBevelJoin();
        else
        {
            if (add_start_point)
                addPoint(offset0.p1);
            addCornerFillet(s1, offset0.p1, offset1.p0, orientation, distance);
            addPoint(offset1.p0);
        }
    }

    void addInsideTurn()
    {
        NodingDetail::SegmentCrossing crossing;
        NodingDetail::intersectSegments(offset0.p0, offset0.p1, offset1.p0, offset1.p1, crossing);
        if (crossing.count != 0)
        {
            addPoint(crossing.points[0]);
            return;
        }

        /// The offset segments do not meet: the corner is narrower than the distance. The curve goes back
        /// towards the vertex and out again, which is a part that the union of the curves removes; it is closed
        /// near the offset segments and not at the vertex, so that the noding has less to do.
        if (NodingDetail::pointDistance(offset0.p1, offset1.p0) < distance * inside_turn_vertex_snap_distance_factor)
        {
            addPoint(offset0.p1);
            return;
        }

        addPoint(offset0.p1);
        if (closing_seg_length_factor > 0)
        {
            const Float64 factor = closing_seg_length_factor;
            const Float64 divisor = closing_seg_length_factor + 1;
            addPoint(Point((factor * offset0.p1.x + s1.x) / divisor, (factor * offset0.p1.y + s1.y) / divisor));
            addPoint(Point((factor * offset1.p0.x + s1.x) / divisor, (factor * offset1.p0.y + s1.y) / divisor));
        }
        else
            addPoint(s1);
        addPoint(offset1.p0);
    }

    void addBevelJoin()
    {
        addPoint(offset0.p1);
        addPoint(offset1.p0);
    }

    void addMitreJoin(const Point & corner)
    {
        const Float64 mitre_limit_distance = parameters.mitre_limit * distance;

        /// The offset segments are continued as lines, so that the point does not depend on the lengths of the segments.
        Point intersection;
        if (NodingDetail::lineIntersectionPoint(offset0.p0, offset0.p1, offset1.p0, offset1.p1, intersection)
            && NodingDetail::pointDistance(intersection, corner) <= mitre_limit_distance)
        {
            addPoint(intersection);
            return;
        }

        /// The mitre is beyond the limit: a bevel, or a mitre cut at the limit if it is farther than the bevel.
        const Float64 bevel_distance = NodingDetail::pointToSegmentDistance(corner, offset0.p1, offset1.p0);
        if (bevel_distance >= mitre_limit_distance)
        {
            addBevelJoin();
            return;
        }
        addLimitedMitreJoin(mitre_limit_distance);
    }

    void addLimitedMitreJoin(Float64 mitre_limit_distance)
    {
        const Point & corner = s1;
        const Float64 interior_angle = angleBetweenOriented(s0, corner, s2);
        const Float64 half_interior_angle = interior_angle / 2;

        const Float64 direction0 = angleOf(corner, s0);
        const Float64 bisector_direction = normalizeAngle(direction0 + half_interior_angle);

        /// The middle of the cut: at the limit from the corner, away from the inside of the angle. PostGIS goes
        /// along the bisector of the outside of the angle and turns from it, which is the same but for the last
        /// bits of the angles. (JTS goes backwards along the bisector of the inside.)
        const Float64 outward_direction = normalizeAngle(bisector_direction + pi);
        const Point bevel_middle = project(corner, mitre_limit_distance, outward_direction);
        const Float64 bevel_direction = normalizeAngle(outward_direction + pi_over_2);

        const Point bevel0 = project(bevel_middle, distance, bevel_direction);
        const Point bevel1 = project(bevel_middle, distance, bevel_direction + pi);

        Point bevel_intersection0;
        Point bevel_intersection1;
        if (lineSegmentIntersection(offset0.p0, offset0.p1, bevel0, bevel1, bevel_intersection0)
            && lineSegmentIntersection(offset1.p0, offset1.p1, bevel0, bevel1, bevel_intersection1))
        {
            addPoint(bevel_intersection0);
            addPoint(bevel_intersection1);
            return;
        }
        addBevelJoin();
    }

    /// The arc around `p` from `p0` to `p1` in the direction.
    void addCornerFillet(const Point & p, const Point & p0, const Point & p1, int direction, Float64 radius)
    {
        const Float64 dx0 = p0.x - p.x;
        const Float64 dy0 = p0.y - p.y;
        Float64 start_angle = std::atan2(dy0, dx0);
        const Float64 dx1 = p1.x - p.x;
        const Float64 dy1 = p1.y - p.y;
        const Float64 end_angle = std::atan2(dy1, dx1);

        if (direction == clockwise)
        {
            if (start_angle <= end_angle)
                start_angle += pi_times_2;
        }
        else
        {
            if (start_angle >= end_angle)
                start_angle -= pi_times_2;
        }
        addPoint(p0);
        addDirectedFillet(p, start_angle, end_angle, direction, radius);
        addPoint(p1);
    }

    /// The points of the arc around `p` between the angles; the last point of the arc is not added.
    void addDirectedFillet(const Point & p, Float64 start_angle, Float64 end_angle, int direction, Float64 radius)
    {
        const Float64 direction_factor = direction == clockwise ? -1 : 1;

        const Float64 total_angle = std::abs(start_angle - end_angle);
        const Float64 segments = total_angle / fillet_angle_quantum + 0.5;
        /// The angle is less than the increment.
        if (!(segments >= 1))
            return;
        const Int64 count = segments < 0x1p62 ? static_cast<Int64>(segments) : (1LL << 62);
        const Float64 angle_inc = total_angle / static_cast<Float64>(count);

        /// The length of the arc of one segment. If it is less than the least distance between the points, most points
        /// are dropped, and the ones that certainly are need not be calculated.
        const Float64 step = radius * angle_inc;
        /// (On the grid of a reduced precision the distances between the points are other ones.)
        const bool can_skip = step < min_vertex_distance && builder.precision_scale == 0;
        /// The bound of the error of a calculated point and of a distance between two of them.
        const Float64 error = 16 * std::numeric_limits<Float64>::epsilon() * (std::abs(p.x) + std::abs(p.y) + 8 * radius);

        for (Int64 i = 0; i < count;)
        {
            checkInterrupt();
            const Float64 angle = start_angle + direction_factor * static_cast<Float64>(i) * angle_inc;
            const Point point(p.x + radius * cosSnap(angle), p.y + radius * sinSnap(angle));

            const size_t size_before = out.size();
            addPoint(point);
            if (out.size() != size_before)
            {
                ++builder.kept_arc_points;
            }
            else
            {
                ++builder.dropped_arc_points;
                if (builder.dropped_arc_points > max_dropped_arc_points + 2 * builder.kept_arc_points)
                    throw Exception(
                        ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                        "The number of segments in a quarter of a circle ({}) is too large for a buffer of the distance {} "
                        "at these coordinates",
                        parameters.quad_segs,
                        radius);
            }

            Int64 advance = 1;
            if (can_skip && out.size() > start)
            {
                /// A point is dropped if it is nearer to the last point of the curve than the least distance. The points
                /// that follow are farther from this one by at most the length of the arc between them.
                const Float64 slack = min_vertex_distance - NodingDetail::pointDistance(point, out.back()) - 8 * error;
                if (slack > 0)
                {
                    const Float64 steps = slack / step * (1 - 1e-9);
                    if (steps >= 2)
                        advance = steps < 0x1p62 ? static_cast<Int64>(steps) : (1LL << 62);
                }
            }
            i = advance < count - i ? i + advance : count;
        }
    }
};

void CurveBuilder::start(const BufferParameters & parameters_)
{
    parameters = parameters_;
    precision_scale = 0;
    dropped_arc_points = 0;
    kept_arc_points = 0;
}

void CurveBuilder::simplify(PointsView input, Float64 tolerance, Vector<Point> & simplified)
{
    simplified.clear();
    const size_t size = input.size();
    const Float64 distance_tolerance = std::abs(tolerance);
    const int angle_orientation = tolerance < 0 ? clockwise : counterclockwise;

    /// The next vertex that is not deleted.
    resizeWithInterrupt(next_alive, size);
    forEachIndexWithInterrupt(0, size, [&](size_t i) { next_alive[i] = static_cast<UInt32>(i + 1); });
    auto next_index = [&](size_t index) { return index < size ? static_cast<size_t>(next_alive[index]) : index + 1; };

    auto is_shallow = [&](const Point & p0, const Point & p1, const Point & p2)
    {
        return NodingDetail::pointToSegmentDistance(p1, p0, p2) < distance_tolerance;
    };

    /// A vertex is deleted if it is in a concavity that is nearer to the line through its neighbours than the tolerance.
    /// The check of the vertices between the neighbours is the one of PostGIS: the vertex is compared with the segments
    /// from the first neighbour to each of them, and the first of them is the first neighbour itself; so a vertex
    /// is deleted only if it is nearer to the first neighbour than the tolerance. (JTS compares now these vertices
    /// with the segment from the first neighbour to the vertex, and deletes much more.)
    auto is_deletable = [&](size_t i0, size_t i1, size_t i2)
    {
        const Point & p0 = input[i0];
        const Point & p1 = input[i1];
        const Point & p2 = input[i2];
        if (NodingDetail::orientation(p0, p1, p2) != angle_orientation)
            return false;
        if (!is_shallow(p0, p1, p2))
            return false;
        size_t increment = (i2 - i0) / simplify_points_to_check;
        if (increment == 0)
            increment = 1;
        for (size_t i = i0; i < i2; i += increment)
            if (!is_shallow(p0, p1, input[i]))
                return false;
        return true;
    };

    bool is_any_deleted = false;
    bool is_changed = true;
    while (is_changed)
    {
        /// There can be as many passes as there are vertices.
        checkInterrupt(size);
        is_changed = false;
        /// The first two vertices stay, of a ring as well (JTS deletes now the second vertex of a ring).
        size_t index = 1;
        size_t middle = next_index(index);
        size_t last = next_index(middle);
        while (last < size)
        {
            checkInterrupt();
            if (is_deletable(index, middle, last))
            {
                next_alive[index] = static_cast<UInt32>(last);
                is_changed = true;
                is_any_deleted = true;
                index = last;
            }
            else
                index = middle;
            middle = next_index(index);
            last = next_index(middle);
        }
    }

    if (!is_any_deleted)
    {
        appendWithInterrupt(simplified, input);
        return;
    }
    /// The first vertices of a line are never deleted: the walk over the ones that are left starts from the first one.
    reserveWithInterrupt(simplified, size);
    for (size_t i = 0; i < size; i = next_alive[i])
    {
        checkInterrupt();
        simplified.push_back(input[i]);
    }
}

void CurveBuilder::pointCurve(const Point & point, Float64 distance, Vector<Point> & out)
{
    SegmentGenerator generator(*this, distance, out);
    switch (parameters.end_cap)
    {
        case BufferEndCap::Round:
            generator.createCircle(point);
            break;
        case BufferEndCap::Square:
            generator.createSquare(point);
            break;
        case BufferEndCap::Flat:
            break;
    }
}

void CurveBuilder::lineCurve(PointsView input, Float64 distance, Vector<Point> & out)
{
    if (isLineOffsetEmpty(distance))
        return;
    if (input.empty())
        return;

    const Float64 positive_distance = std::abs(distance);
    if (input.size() <= 1)
    {
        pointCurve(input[0], positive_distance, out);
        return;
    }

    SegmentGenerator generator(*this, positive_distance, out);
    /// The tolerance has the sign of the distance: it is negative for the right side of a buffer on a single side.
    const Float64 tolerance = distance * simplify_factor;

    if (parameters.is_single_sided)
    {
        const bool is_right_side = distance < 0.0;
        if (is_right_side)
        {
            /// The line, and the offset on its right from the end to the start. The vertices that are deleted before
            /// the offset is made are the shallow concavities of that side, the clockwise turns: the tolerance is negative,
            /// as PostGIS has it. (JTS negates here the tolerance that is negative already, and so deletes
            /// the counterclockwise turns, which are on the other side of the line.)
            generator.addSegments(input, true);
            simplify(input, tolerance, simplified_points);
            const size_t last = simplified_points.size() - 1;
            generator.initSideSegments(simplified_points[last], simplified_points[last - 1], side_left);
            generator.addFirstSegment();
            for (size_t i = last - 1; i > 0; --i)
                generator.addNextSegment(simplified_points[i - 1], true);
        }
        else
        {
            /// The line backwards, and the offset on its left from the start to the end.
            generator.addSegments(input, false);
            simplify(input, tolerance, simplified_points);
            const size_t last = simplified_points.size() - 1;
            generator.initSideSegments(simplified_points[0], simplified_points[1], side_left);
            generator.addFirstSegment();
            for (size_t i = 2; i <= last; ++i)
                generator.addNextSegment(simplified_points[i], true);
        }
        generator.addLastSegment();
        generator.closeRing();
        return;
    }

    /// The left side from the start to the end, the cap, the right side from the end to the start, the cap.
    /// The vertices that are deleted are other ones for each side, so the last segment of the line can differ.
    Point left_before_end;
    {
        simplify(input, tolerance, simplified_points);
        const size_t last = simplified_points.size() - 1;
        generator.initSideSegments(simplified_points[0], simplified_points[1], side_left);
        for (size_t i = 2; i <= last; ++i)
            generator.addNextSegment(simplified_points[i], true);
        generator.addLastSegment();
        left_before_end = simplified_points[last - 1];
    }
    {
        simplify(input, -tolerance, simplified_points);
        const size_t last = simplified_points.size() - 1;
        generator.addLineEndCap(left_before_end, simplified_points[last - 1], simplified_points[last]);
        generator.initSideSegments(simplified_points[last], simplified_points[last - 1], side_left);
        for (size_t i = last - 1; i > 0; --i)
            generator.addNextSegment(simplified_points[i - 1], true);
        generator.addLastSegment();
        /// The first two vertices of a line are never deleted, so the first segment is the same for both sides.
        generator.addLineEndCap(simplified_points[1], simplified_points[1], simplified_points[0]);
    }
    generator.closeRing();
}

void CurveBuilder::ringCurve(PointsView input, int side, Float64 distance, Vector<Point> & out)
{
    if (input.size() <= 2)
    {
        lineCurve(input, distance, out);
        return;
    }
    if (distance == 0.0)
    {
        appendWithInterrupt(out, input);
        return;
    }

    SegmentGenerator generator(*this, distance, out);
    Float64 tolerance = distance * simplify_factor;
    if (side == side_right)
        tolerance = -tolerance;
    simplify(input, tolerance, simplified_points);

    const size_t last = simplified_points.size() - 1;
    generator.initSideSegments(simplified_points[last - 1], simplified_points[0], side);
    for (size_t i = 1; i <= last; ++i)
        generator.addNextSegment(simplified_points[i], i != 1);
    generator.closeRing();
}

void CurveBuilder::offsetCurve(PointsView input, Float64 distance, Vector<Point> & out)
{
    if (distance == 0.0 || input.empty())
        return;

    const bool is_right_side = distance < 0.0;
    const Float64 positive_distance = std::abs(distance);
    if (input.size() <= 1)
    {
        pointCurve(input[0], positive_distance, out);
        return;
    }

    SegmentGenerator generator(*this, positive_distance, out);
    const Float64 tolerance = positive_distance * simplify_factor;
    if (is_right_side)
    {
        simplify(input, -tolerance, simplified_points);
        const size_t last = simplified_points.size() - 1;
        generator.initSideSegments(simplified_points[last], simplified_points[last - 1], side_left);
        generator.addFirstSegment();
        for (size_t i = last - 1; i > 0; --i)
            generator.addNextSegment(simplified_points[i - 1], true);
    }
    else
    {
        simplify(input, tolerance, simplified_points);
        const size_t last = simplified_points.size() - 1;
        generator.initSideSegments(simplified_points[0], simplified_points[1], side_left);
        generator.addFirstSegment();
        for (size_t i = 2; i <= last; ++i)
            generator.addNextSegment(simplified_points[i], true);
    }
    generator.addLastSegment();

    /// The curve gets a segment from its end to its start, as PostGIS has it (JTS ends the curve at the end of the line).
    /// For a closed line it is the join at the point where the line closes (the bevel, or the chord of the arc of a round
    /// join), so the offset curve of a ring goes all the way around. For other lines it is a chord that nothing of the
    /// buffer lies along, except a segment between two nearly equal points at an end of the curve: such a segment is then
    /// where the sections of its ring are counted from.
    generator.closeRing();
}

}
