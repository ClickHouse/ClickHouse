#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/Types.h>

#include <span>

/// The decisions of the enrichment of turns (see `Enrich.h`) that depend on the coordinate system, in addition to
/// `Side` and `PointEquals`. Each one is made in the same way as Boost.Geometry makes it by default
/// for the coordinate system, so that the enrichment gives the same result.

namespace DB::Geo
{

/// `ComparableDistance<CS>::apply(a, b)`: a value that grows with the distance between the points
/// and is cheaper to calculate than the distance.
template <typename CS>
struct ComparableDistance;

/// `DirectionCode<CS>::apply(a, b, p)` for a point `p` on the line of the segment from `a` to `b`:
/// -1 if `p` is before `b` (on the side of `a`), 1 if it is after `b`, 0 if it coincides with `b`
/// or the segment is degenerate. Whether `p` is on the line is not checked.
template <typename CS>
struct DirectionCode;

/// `DistanceMeasure<CS>::apply(p1, p2, p)`: a signed value that is positive if `p` is on the left of the line
/// from `p1` to `p2`, negative if it is on the right, and zero only if it is exactly on the line: no tolerance at all,
/// as opposed to `Side`. It is used to notice that two segments which `Side` calls collinear do diverge.
template <typename CS>
struct DistanceMeasure;

/// `ClusterColocation<CS>::apply(turn_indices, turns)`: gives the same point to all turns of a cluster
/// (`turn_indices` has at least two elements).
template <typename CS>
struct ClusterColocation;

/// The winding number of a ring around a point, accumulated segment by segment:
/// `Winding<CS>::apply(point, s1, s2, state)` for every segment of the ring in order, until it returns false
/// (the point is on the boundary, so the result is known); then `Winding<CS>::result(state)` is
/// 1 if the point is inside the ring, 0 if it is on the boundary, -1 if it is outside.
/// The result does not depend on the order of the segments.
///
/// `Winding<CS>::only_segments_at_x_matter`: `apply` changes the state only if `point.x` is within the range of `x`
/// of the segment, or is equal (in the sense of `Math::equals`) to the `x` of one of its ends. Then the segments
/// to apply can be found by `x`, when there are many points to look up in one geometry.
template <typename CS>
struct Winding;


template <>
struct ComparableDistance<Cartesian>
{
    /// The squared distance.
    static Float64 apply(const Point & a, const Point & b)
    {
        const Float64 dx = a.x - b.x;
        const Float64 dy = a.y - b.y;
        return dx * dx + dy * dy;
    }
};

template <>
struct DirectionCode<Cartesian>
{
    static int apply(const Point & a, const Point & b, const Point & p)
    {
        /// The line through `b` that is perpendicular to the segment, in the form `la * x + lb * y + lc = 0`:
        /// `a` is on its negative side.
        const Float64 la = b.x - a.x;
        const Float64 lb = -(a.y - b.y);
        const Float64 lc = -la * b.x - lb * b.y;

        if (Math::equals(la, 0.0) && Math::equals(lb, 0.0))
            return 0;

        const Float64 value = la * p.x + lb * p.y + lc;
        return value == 0 ? 0 : (value > 0 ? 1 : -1);
    }
};

template <>
struct DistanceMeasure<Cartesian>
{
    static Float64 apply(const Point & p1, const Point & p2, const Point & p)
    {
        /// The line through `p1` and `p2` in the form `la * x + lb * y + lc = 0`.
        const Float64 la = p1.y - p2.y;
        const Float64 lb = p2.x - p1.x;
        const Float64 lc = -la * p1.x - lb * p1.y;
        return la * p.x + lb * p.y + lc;
    }
};

template <>
struct ClusterColocation<Cartesian>
{
    /// The centroid of the points of the turns. (In the other coordinate systems the point of the first turn
    /// is taken instead, because a cluster can lie across the antimeridian.)
    static void apply(std::span<const Int64> turn_indices, Turns & turns)
    {
        Float64 x = 0;
        Float64 y = 0;
        for (Int64 index : turn_indices)
        {
            x += turns[index].point.x;
            y += turns[index].point.y;
        }
        x /= static_cast<Float64>(turn_indices.size());
        y /= static_cast<Float64>(turn_indices.size());
        for (Int64 index : turn_indices)
            turns[index].point = Point(x, y);
    }
};

template <>
struct Winding<Cartesian>
{
    struct State
    {
        int count = 0;
        bool touches = false;
    };

    static constexpr bool only_segments_at_x_matter = true;

    static bool apply(const Point & point, const Point & s1, const Point & s2, State & state)
    {
        const bool eq1 = Math::equals(s1.x, point.x);
        const bool eq2 = Math::equals(s2.x, point.x);

        /// The segment is vertical and on the vertical line of the point: the point is either on it or not.
        if (eq1 && eq2)
        {
            if ((s1.y <= point.y && s2.y >= point.y) || (s2.y <= point.y && s1.y >= point.y))
                state.touches = true;
            return !state.touches;
        }

        /// The segment passes the vertical line of the point eastwards (2) or westwards (-2);
        /// if it only starts or ends on this line, it is counted as a half (1 or -1).
        const int count = eq1 ? (s2.x > point.x ? 1 : -1)
            : eq2 ? (s1.x > point.x ? -1 : 1)
            : s1.x < point.x && s2.x > point.x ? 2
            : s2.x < point.x && s1.x > point.x ? -2
            : 0;

        if (count != 0)
        {
            int side;
            if (count == 1 || count == -1)
            {
                /// The point against the end of the segment that is on its vertical line.
                const Point & end = eq1 ? s1 : s2;
                side = Math::equals(point.y, end.y) ? 0 : (point.y < end.y ? -count : count);
            }
            else
                side = Side<Cartesian>::apply(s1, s2, point);

            if (side == 0)
            {
                state.touches = true;
                state.count = 0;
                return false;
            }

            /// Only the segments that pass on one side of the point (below it) are counted.
            if (side * count > 0)
                state.count += count;
        }
        return !state.touches;
    }

    static int result(const State & state)
    {
        return state.touches ? 0 : (state.count == 0 ? -1 : 1);
    }
};

}
