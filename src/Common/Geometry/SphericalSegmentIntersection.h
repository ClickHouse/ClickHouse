#pragma once

#include <Common/Geometry/SegmentIntersection.h>
#include <Common/Geometry/SphericalTrig.h> // IWYU pragma: keep

#include <cmath>

/** The intersection of two arcs of great circles on the sphere, calculated the same way as Boost.Geometry does
  * (`spherical_segments`): the ends of the arcs are taken as unit vectors from the center of the sphere,
  * an arc lies in the plane through the center and its ends, and the arcs meet on the line where the two planes cross.
  *
  * What depends on one arc only (the vectors of its ends, the normal of its plane, its length) is kept in `Prepared`,
  * so that it is calculated once for an arc that is intersected with many others.
  */

namespace DB::Geo
{

template <>
struct SegmentIntersection<Spherical>
{
    struct Vector3
    {
        Float64 x;
        Float64 y;
        Float64 z;
    };

    struct Prepared
    {
        /// The ends as unit vectors.
        Vector3 v1;
        Vector3 v2;
        /// The cross product of the ends: perpendicular to the plane of the arc, not of unit length.
        /// The sides of points relative to the arc are found with it.
        Vector3 raw_normal;
        /// A measure of the length: one minus the cosine of the angle between the ends. Zero for a degenerate arc.
        Float64 length;
        /// The ends are the same point.
        bool is_point;
        /// The ends are different points, but so close that the length is zero within the tolerance (this happens near the poles).
        bool is_point_by_length;

        /// What only `relate` needs, for the arcs that are not found apart by the sides of their ends: it takes
        /// a square root and three divisions, and most prepared arcs never get there. Calculated by `ensureNormal`.
        mutable bool has_normal;
        /// The ends are opposite points of the sphere, or the length of the normal is zero for another reason:
        /// the arc has no plane.
        mutable bool has_no_plane;
        /// The normal of unit length, if the arc is not degenerate; otherwise as it is.
        mutable Vector3 normal;
    };

    static Prepared prepare(const Point & p1, const Point & p2);

    ALWAYS_INLINE static bool apply(
        const Point & p1, const Point & p2, const Prepared & prepared_p,
        const Point & q1, const Point & q2, const Prepared & prepared_q,
        SegmentIntersectionResult & result)
    {
        bool p_is_point = prepared_p.is_point;
        bool q_is_point = prepared_q.is_point;

        if (unlikely(p_is_point && q_is_point))
            return relatePoints(p1, q2, result);

        /// Most pairs of arcs that get here are apart, and this is found by the sides of the ends of one arc
        /// relative to the other: both ends are on the same side.
        bool degenerate_by_length = false;
        int sides[2][2] = {{0, 0}, {0, 0}};

        if (!q_is_point)
        {
            if (unlikely(prepared_q.is_point_by_length))
            {
                degenerate_by_length = true;
                q_is_point = true;
            }
            else
            {
                sides[0][0] = sideValue(prepared_q.raw_normal, prepared_p.v1);
                sides[0][1] = sideValue(prepared_q.raw_normal, prepared_p.v2);
                if (sides[0][0] * sides[0][1] == 1)
                    return false;
            }
        }

        if (!p_is_point)
        {
            if (unlikely(prepared_p.is_point_by_length))
            {
                degenerate_by_length = true;
                p_is_point = true;
            }
            else
            {
                sides[1][0] = sideValue(prepared_p.raw_normal, prepared_q.v1);
                sides[1][1] = sideValue(prepared_p.raw_normal, prepared_q.v2);
                if (sides[1][0] * sides[1][1] == 1)
                    return false;
            }
        }

        return relate(p1, p2, prepared_p, q1, q2, prepared_q, p_is_point, q_is_point, degenerate_by_length, sides, result);
    }

    static bool apply(const Point & p1, const Point & p2, const Point & q1, const Point & q2, SegmentIntersectionResult & result)
    {
        return apply(p1, p2, prepare(p1, p2), q1, q2, prepare(q1, q2), result);
    }

    /// There is no cheap order of arcs on the sphere.
    static bool isPast(const Prepared &, const Prepared &, int) { return false; }

    static Float64 dot(const Vector3 & a, const Vector3 & b)
    {
        /// The order of the additions is the one of Boost.Geometry.
        return a.x * b.x + (a.y * b.y + a.z * b.z);
    }

    static Vector3 cross(const Vector3 & a, const Vector3 & b)
    {
        return Vector3{a.y * b.z - a.z * b.y, a.z * b.x - a.x * b.z, a.x * b.y - a.y * b.x};
    }

private:
    ALWAYS_INLINE static void ensureNormal(const Prepared & prepared)
    {
        if (prepared.has_normal)
            return;

        const Float64 normal_length = std::sqrt(dot(prepared.raw_normal, prepared.raw_normal));
        if (Math::equals(normal_length, 0.0))
        {
            prepared.has_no_plane = true;
        }
        else
        {
            prepared.normal.x = prepared.raw_normal.x / normal_length;
            prepared.normal.y = prepared.raw_normal.y / normal_length;
            prepared.normal.z = prepared.raw_normal.z / normal_length;
        }
        prepared.has_normal = true;
    }

    /// The side of a point relative to a plane with this normal.
    static int sideValue(const Vector3 & normal, const Vector3 & point)
    {
        const Float64 distance = dot(normal, point);
        return Math::equals(distance, 0.0) ? 0 : (distance > 0 ? 1 : -1);
    }

    /// Both arcs are points.
    static bool relatePoints(const Point & p1, const Point & q2, SegmentIntersectionResult & result);

    /// The ends of each arc are not on one side of the other arc.
    static bool relate(
        const Point & p1, const Point & p2, const Prepared & prepared_p,
        const Point & q1, const Point & q2, const Prepared & prepared_q,
        bool p_is_point, bool q_is_point, bool degenerate_by_length, int sides[2][2],
        SegmentIntersectionResult & result);
};

}
