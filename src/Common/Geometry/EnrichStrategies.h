#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SphericalTraverseStrategies.h> // IWYU pragma: keep
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/TraverseStrategies.h> // IWYU pragma: keep
#include <Common/Geometry/Types.h>

#include <cmath>
#include <span>

/// The decisions of the enrichment of turns (see `Enrich.h`) that depend on the coordinate system, in addition to
/// `Side` (`Side.h`), `DirectionCode` (`TraverseStrategies.h`) and `PointInRing` (`PointInGeometry.h`).
/// Each one is made in the same way as Boost.Geometry makes it by default for the coordinate system,
/// so that the enrichment gives the same result.

namespace DB::Geo
{

/// `ComparableDistance<CS>::apply(a, b)`: a value that grows with the distance between the points
/// and is cheaper to calculate than the distance.
template <typename CS>
struct ComparableDistance;

/// `DistanceMeasure<CS>::apply(p1, p2, p)`: a signed value that is positive if `p` is on the left of the line
/// from `p1` to `p2`, negative if it is on the right, and zero only if it is exactly on the line: no tolerance at all,
/// as opposed to `Side`. It is used to notice that two segments which `Side` calls collinear do diverge.
/// It is not called if `p` is exactly `p1` or `p2`.
template <typename CS>
struct DistanceMeasure;

/// `ClusterColocation<CS>::apply(turn_indices, turns)`: gives the same point to all turns of a cluster
/// (`turn_indices` has at least two elements).
template <typename CS>
struct ClusterColocation;

/// The winding number of a ring around a point, accumulated segment by segment, for a coordinate system where
/// it can be accumulated from a part of the segments (`Winding<CS>::only_segments_at_x_matter`):
/// `Winding<CS>::apply(point, s1, s2, state)` for segments of the ring, until it returns false (the point is on
/// the boundary, so the result is known); then `Winding<CS>::result(state)` is 1 if the point is inside the ring,
/// 0 if it is on the boundary, -1 if it is outside: the same as `PointInRing<CS>::apply(point, ring)`.
///
/// `only_segments_at_x_matter` tells that `apply` changes the state only if `point.x` is within the range of `x`
/// of the segment, or is equal (in the sense of `Math::equals`) to the `x` of one of its ends, and that the result
/// does not depend on the order of the segments. Then, when there are many points to look up in one geometry,
/// the segments to apply are found by `x`. Otherwise (it is so on the sphere, where a segment matters for the points
/// on its meridians and on the opposite ones, and a ring can go around a pole) every point is looked up
/// with `PointInRing`, ring by ring.
template <typename CS>
struct Winding
{
    static constexpr bool only_segments_at_x_matter = false;
};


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
    /// The centroid of the points of the turns.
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
            int side = 0;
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


/// The unit sphere; the coordinates are the longitude and the latitude in degrees.

template <>
struct ComparableDistance<Spherical>
{
    /// The haversine of the angle between the points.
    static Float64 apply(const Point & a, const Point & b)
    {
        const Float64 lon1 = a.x * degrees_to_radians;
        const Float64 lat1 = a.y * degrees_to_radians;
        const Float64 lon2 = b.x * degrees_to_radians;
        const Float64 lat2 = b.y * degrees_to_radians;
        return haversine(lat2 - lat1) + sphericalTrig(a).cos_lat * sphericalTrig(b).cos_lat * haversine(lon2 - lon1);
    }

private:
    static Float64 haversine(Float64 angle)
    {
        const Float64 sine = std::sin(0.5 * angle);
        return sine * sine;
    }
};

template <>
struct DistanceMeasure<Spherical>
{
    /// No difference is measured on the sphere: segments that `Side` calls collinear are collinear.
    static Float64 apply(const Point &, const Point &, const Point &) { return 0; }
};

template <>
struct ClusterColocation<Spherical>
{
    /// The point of the first turn: the mean of longitudes would be wrong for a cluster on the antimeridian.
    static void apply(std::span<const Int64> turn_indices, Turns & turns)
    {
        const Point point = turns[turn_indices.front()].point;
        for (Int64 index : turn_indices.subspan(1))
            turns[index].point = point;
    }
};

}
