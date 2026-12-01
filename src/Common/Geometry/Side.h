#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Types.h>

/// The two decisions that the topology of every result is built from: whether two points coincide,
/// and on which side of a directed segment a point lies. They are made with a tolerance, in the same way as
/// Boost.Geometry makes them by default, so that the algorithms see the same degenerate configurations
/// (touching and collinear segments) as it does.

namespace DB::Geo
{

/// `PointEquals<CS>::apply(a, b)`: the points coincide.
template <typename CS>
struct PointEquals;

/// `Side<CS>::apply(p1, p2, p)`: 1 if `p` is on the left of the segment from `p1` to `p2`, -1 if it is on the right,
/// 0 if it is on the line (or on the great circle) of the segment.
template <typename CS>
struct Side;


template <>
struct PointEquals<Cartesian>
{
    static bool apply(const Point & a, const Point & b)
    {
        return Math::equals(a.x, b.x) && Math::equals(a.y, b.y);
    }
};

template <>
struct Side<Cartesian>
{
    static int apply(const Point & p1, const Point & p2, const Point & p)
    {
        if (PointEquals<Cartesian>::apply(p1, p2) || PointEquals<Cartesian>::apply(p1, p) || PointEquals<Cartesian>::apply(p2, p))
            return 0;

        /// The determinant is calculated from the points in a canonical order (a cyclic permutation that depends
        /// only on the set of points), so that the same three points give the same value with the opposite sign
        /// when the segment is reversed, whatever the rounding.
        Float64 factor = 1;
        Float64 value;
        if (lessPoint(p, p1))
        {
            if (lessPoint(p, p2))
                value = sideValue(p, p1, p2, factor);
            else
                value = sideValue(p2, p, p1, factor);
        }
        else if (lessPoint(p1, p2))
            value = sideValue(p1, p2, p, factor);
        else
            value = sideValue(p2, p, p1, factor);

        return Math::equalsByFactor(value, 0.0, factor) ? 0 : (value > 0 ? 1 : -1);
    }

private:
    /// Lexicographic order, where coordinates that are equal within the tolerance do not decide.
    static bool lessPoint(const Point & left, const Point & right)
    {
        if (!Math::equals(left.x, right.x))
            return left.x < right.x;
        if (!Math::equals(left.y, right.y))
            return left.y < right.y;
        return false;
    }

    static Float64 sideValue(const Point & p1, const Point & p2, const Point & p, Float64 & factor)
    {
        const Float64 dx = p2.x - p1.x;
        const Float64 dy = p2.y - p1.y;
        const Float64 dpx = p.x - p1.x;
        const Float64 dpy = p.y - p1.y;

        factor = Math::toleranceFactor(dx, dy, dpx, dpy);
        return dx * dpy - dy * dpx;
    }
};

}
