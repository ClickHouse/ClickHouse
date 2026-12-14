#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Side.h>

#include <base/defines.h>

#include <utility>

/** The intersection of two segments: the intersection points, where they are on both segments, and how the segments
  * meet there. Turns are made from it, so it is calculated the same way as Boost.Geometry does
  * (its segment intersection strategy with the policies `segments_intersection_points` and `segments_direction`).
  */

namespace DB::Geo
{

/// How two segments `a` (from `p1` to `p2`) and `b` (from `q1` to `q2`) meet.
enum class SegmentRelation : UInt8
{
    /// No common point.
    Disjoint,
    /// The interiors of the segments cross.
    Crosses,
    /// One segment ends in the interior of the other.
    TouchInterior,
    /// Both segments end at the common point.
    Touch,
    /// Both segments start at the common point.
    From,
    /// One segment ends where the other one starts.
    Angle,
    /// One segment starts in the interior of the other.
    Start,
    /// The segments are on one line and overlap.
    Collinear,
    /// The segments are on one line and both ends of each segment coincide with the ends of the other.
    Equal,
    /// One of the segments (or both) is a single point that lies on the other.
    Degenerate,
};

struct SegmentIntersectionResult
{
    SegmentRelation how = SegmentRelation::Disjoint;
    /// The segments are collinear and have opposite directions.
    bool opposite = false;

    /// For segments that are not collinear. How `a` and `b` meet the intersection point:
    /// 1 - the segment ends there, -1 - it starts there, 0 - neither.
    Int8 how_a = 0;
    Int8 how_b = 0;
    /// Where the rest of `a` (of `b`) goes from the intersection point relative to the other segment:
    /// 1 - to the left, -1 - to the right, 0 - the segments are collinear.
    Int8 dir_a = 0;
    Int8 dir_b = 0;

    /// As `how_a` and `how_b`, but also set for collinear segments:
    /// 1 - the segment ends strictly inside the other one, 0 - at an end of the other one, -1 - outside of it.
    Int8 arrival[2] = {0, 0};

    /// `sides[0]`: the sides of `p1` and `p2` relative to `b`; `sides[1]`: the sides of `q1` and `q2` relative to `a`.
    /// All zeros for collinear and degenerate segments.
    Int8 sides[2][2] = {{0, 0}, {0, 0}};

    /// The number of intersection points: two if collinear segments share more than one point.
    UInt8 count = 0;
    Point points[2];
    /// The positions of the intersection points on `a` and on `b`.
    SegmentRatio fractions_a[2];
    SegmentRatio fractions_b[2];
};

namespace Detail
{

/// The parts of the result that are made the same way in every coordinate system, from what the intersection
/// of the coordinate system finds (the policies `segments_intersection_points` and `segments_direction` of Boost.Geometry).

/// Both segments are points at the same place.
void setIntersectionOfPoints(SegmentIntersectionResult & result, const Point & point);

/// One segment is a point (`a` or `b`), and it lies on the other segment at `ratio`.
void setIntersectionWithPoint(SegmentIntersectionResult & result, const Point & point, const SegmentRatio & ratio, bool a_is_point);

/// One common point of segments that are not collinear; `sides` are as in the result.
void setIntersectionPoint(
    SegmentIntersectionResult & result, const Point & point, const SegmentRatio & ratio_a, const SegmentRatio & ratio_b, const int sides[2][2]);

/// Collinear segments with a common part. The positions say where an end of one segment is relative to the other
/// segment: 0 - before it, 1 - at its start, 2 - inside, 3 - at its end, 4 - after it; the ratios, where exactly.
void setCollinearIntersection(
    SegmentIntersectionResult & result,
    const Point & a1, const Point & a2, const Point & b1, const Point & b2, bool opposite,
    int a1_wrt_b, int a2_wrt_b, int b1_wrt_a, int b2_wrt_a,
    const SegmentRatio & ra_from, const SegmentRatio & ra_to, const SegmentRatio & rb_from, const SegmentRatio & rb_to);

}

/** `SegmentIntersection<CS>`:
  * - `apply(p1, p2, q1, q2, result)`: intersects the segments. Returns false if they are disjoint: `result` is not
  *   changed then. Otherwise fills every field of `result`;
  * - `Prepared`, `prepare(p1, p2)`: what is calculated once for a segment that is intersected with many segments;
  * - `apply(p1, p2, prepared_p, q1, q2, prepared_q, result)`: the same as `apply`, with the prepared data of both segments;
  * - `isPast(a, b, direction)`: the segment `b` is entirely past the segment `a` in the first dimension, in `direction`
  *   (1: where the coordinate grows, -1: where it decreases). It lets skip the segments that cannot intersect,
  *   so it must guarantee that:
  *   - `apply` for `a` and `b` (in any order) returns false then, or its result is `Degenerate`;
  *   - `b` is also past every segment that is before `a`, and every segment that is after `b` is also past `a`.
  *     Here "before" and "after" are in the order of the segments of a chain in which every segment goes
  *     in `direction` (as `SectionStrategy<CS>::directions` tells); in a chain that goes the opposite way,
  *     it is the reverse of the order of its segments.
  *   It is always correct to return false.
  */
template <typename CS>
struct SegmentIntersection;

template <>
struct SegmentIntersection<Cartesian>
{
    struct Prepared
    {
        /// The extents of the segment.
        Float64 min_x;
        Float64 max_x;
        Float64 min_y;
        Float64 max_y;
        /// The ends coincide.
        bool is_point;
    };

    static Prepared prepare(const Point & p1, const Point & p2)
    {
        Prepared prepared{};
        prepared.min_x = p1.x;
        prepared.max_x = p2.x;
        if (prepared.min_x > prepared.max_x)
            std::swap(prepared.min_x, prepared.max_x);
        prepared.min_y = p1.y;
        prepared.max_y = p2.y;
        if (prepared.min_y > prepared.max_y)
            std::swap(prepared.min_y, prepared.max_y);
        prepared.is_point = PointEquals<Cartesian>::apply(p1, p2);
        return prepared;
    }

    ALWAYS_INLINE static bool apply(
        const Point & p1, const Point & p2, const Prepared & prepared_p,
        const Point & q1, const Point & q2, const Prepared & prepared_q,
        SegmentIntersectionResult & result)
    {
        if (unlikely(prepared_p.is_point && prepared_q.is_point))
            return relatePoints(p1, q2, result);

        /// Most pairs of segments that get here are apart, and this is found by their extents:
        /// they do not overlap in one of the dimensions, and the gap between them is not negligible.
        if (Math::smaller(prepared_p.max_x, prepared_q.min_x) || Math::smaller(prepared_q.max_x, prepared_p.min_x)
            || Math::smaller(prepared_p.max_y, prepared_q.min_y) || Math::smaller(prepared_q.max_y, prepared_p.min_y))
            return false;

        return relate(p1, p2, q1, q2, prepared_p.is_point, prepared_q.is_point, result);
    }

    static bool apply(const Point & p1, const Point & p2, const Point & q1, const Point & q2, SegmentIntersectionResult & result)
    {
        return apply(p1, p2, prepare(p1, p2), q1, q2, prepare(q1, q2), result);
    }

    /// This is one of the conditions by which `apply` finds the segments disjoint. It is monotonic as required:
    /// if `x` is less than `y` by more than the tolerance, then so is any number below `x`, and `x` is less
    /// than any number above `y` by more than the tolerance (the tolerance grows slower than the difference).
    static bool isPast(const Prepared & a, const Prepared & b, int direction)
    {
        return direction == 1 ? Math::smaller(a.max_x, b.min_x) : (direction == -1 && Math::smaller(b.max_x, a.min_x));
    }

private:
    /// Both segments are points.
    static bool relatePoints(const Point & p1, const Point & q2, SegmentIntersectionResult & result);

    /// The extents of the segments overlap, and at most one of the segments is a point.
    static bool relate(
        const Point & p1, const Point & p2, const Point & q1, const Point & q2,
        bool p_is_point, bool q_is_point, SegmentIntersectionResult & result);
};

}
