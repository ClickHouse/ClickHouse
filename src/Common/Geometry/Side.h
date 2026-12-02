#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/SphericalTrig.h>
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
        Float64 value = 0;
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


/// On the sphere a point is compared by its longitude brought to (-180, 180] (with the tolerance of the single
/// precision epsilon at the antimeridian) and by its latitude; at the poles every longitude is the same point.
template <>
struct PointEquals<Spherical>
{
    static bool apply(const Point & a, const Point & b)
    {
        /// Away from the antimeridian and the poles the comparable longitude is the longitude itself
        /// (none of the branches below is taken), so the coordinates are compared as they are.
        if (std::fabs(a.x) < 179.0 && std::fabs(b.x) < 179.0 && std::fabs(a.y) < 89.0 && std::fabs(b.y) < 89.0) [[likely]]
            return Math::equals(a.x, b.x) && Math::equals(a.y, b.y);

        return Math::equals(comparableLongitude(a), comparableLongitude(b)) && Math::equals(a.y, b.y);
    }

    static Float64 comparableLongitude(const Point & point)
    {
        constexpr Float64 tolerance = static_cast<Float64>(std::numeric_limits<Float32>::epsilon());

        Float64 lon = point.x;
        if (std::fabs(std::fabs(lon) - 180.0) <= tolerance)
        {
            lon = 180.0;
        }
        else if (lon > 180.0)
        {
            lon = std::fmod(lon + 180.0, 360.0) - 180.0;
            if (std::fabs(lon + 180.0) <= tolerance)
                lon = 180.0;
        }
        else if (lon < -180.0)
        {
            lon = std::fmod(lon - 180.0, 360.0) + 180.0;
        }

        if (Math::equals(std::fabs(point.y), 90.0))
            lon = 0;

        return lon;
    }
};

/// The side of a point relative to the great circle through two points: the sign of the scalar triple product
/// of the three points as vectors from the center of the sphere.
template <>
struct Side<Spherical>
{
    static int apply(const Point & p1, const Point & p2, const Point & p)
    {
        const SphericalTrig t1 = sphericalTrig(p1);
        const SphericalTrig t2 = sphericalTrig(p2);
        const SphericalTrig t = sphericalTrig(p);

        const Float64 c1x = t1.cos_lat * t1.cos_lon;
        const Float64 c1y = t1.cos_lat * t1.sin_lon;
        const Float64 c1z = t1.sin_lat;

        const Float64 c2x = t2.cos_lat * t2.cos_lon;
        const Float64 c2y = t2.cos_lat * t2.sin_lon;
        const Float64 c2z = t2.sin_lat;

        /// The order of the multiplications matters for the last bit, and the last bit can decide the sign.
        const Float64 dist
            = (c1y * c2z - c1z * c2y) * t.cos_lat * t.cos_lon
            + (c1z * c2x - c1x * c2z) * t.cos_lat * t.sin_lon
            + (c1x * c2y - c1y * c2x) * t.sin_lat;

        return Math::equals(dist, 0.0) ? 0 : (dist > 0 ? 1 : -1);
    }
};

}
