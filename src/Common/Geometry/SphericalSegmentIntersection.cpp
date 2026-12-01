#include <Common/Geometry/SphericalSegmentIntersection.h>

#include <cmath>
#include <numbers>

namespace DB::Geo
{

namespace
{

using Intersection = SegmentIntersection<Spherical>;
using Vector3 = Intersection::Vector3;
using Prepared = Intersection::Prepared;
using Result = SegmentIntersectionResult;

/// Boost.Geometry converts radians to degrees by one multiplication by this (rounded) coefficient.
constexpr Float64 radians_to_degrees = 180.0 / std::numbers::pi;

Vector3 toVector(const Point & point)
{
    const SphericalTrig trig = sphericalTrig(point);
    return Vector3{trig.cos_lat * trig.cos_lon, trig.cos_lat * trig.sin_lon, trig.sin_lat};
}

/// The point of the sphere in the direction of a unit vector; the longitude is brought to (-180, 180],
/// and is zero at the poles.
Point fromVector(const Vector3 & vector)
{
    Float64 lon = std::atan2(vector.y, vector.x) * radians_to_degrees;
    const Float64 lat = std::asin(vector.z) * radians_to_degrees;

    if (Math::equals(std::fabs(lon), 180.0))
    {
        lon = 180.0;
    }
    else if (lon > 180.0)
    {
        lon = std::fmod(lon + 180.0, 360.0) - 180.0;
        if (Math::equals(lon, -180.0))
            lon = 180.0;
    }
    else if (lon < -180.0)
    {
        lon = std::fmod(lon - 180.0, 360.0) + 180.0;
    }

    if (Math::equals(std::fabs(lat), 90.0))
        lon = 0;

    return Point(lon, lat);
}

/// The position of the point `point` on the great circle of an arc, as a signed measure of the angle from the first end
/// of the arc: zero at the first end, growing to 2 at the opposite point of the sphere in the direction of the arc,
/// and negative, down to -2, in the other direction. The length of the arc is measured the same way.
Float64 distanceAlong(const Prepared & arc, const Vector3 & point)
{
    const bool is_forward = Intersection::dot(arc.normal, Intersection::cross(arc.v1, point)) >= 0;
    Float64 distance = -Intersection::dot(arc.v1, point) + 1;
    if (!is_forward)
        distance = -distance;
    if (distance <= -2)
        distance += 4;
    return distance;
}

bool isNear(Float64 distance)
{
    return std::fabs(distance) <= 0.00000001;
}

bool isEndpointEqual(Float64 distance, const Point & end, const Point & point)
{
    return isNear(distance) && (Math::equals(distance, 0.0) || PointEquals<Spherical>::apply(end, point));
}

/// For collinear arcs: where `point` is on the arc from `end1` to `end2`. Returns false if it is outside of the arc.
/// If the point belongs to an arc that is degenerate though its ends have different coordinates (`other_end` is
/// its other end, see `check_other_end`), the other end is tried too: this happens near a pole.
bool collinearPosition(
    const Point & end1, const Point & end2, const Prepared & arc,
    const Point & point, const Vector3 & point_vector, const Vector3 & other_end_vector,
    Float64 & distance, bool check_other_end = false)
{
    distance = distanceAlong(arc, point_vector);

    /// The point is one of the ends of the arc.
    if (isEndpointEqual(distance, end1, point))
    {
        distance = 0;
        return true;
    }
    if (isEndpointEqual(arc.length - distance, end2, point))
    {
        distance = arc.length;
        return true;
    }

    if (check_other_end)
    {
        const Float64 other_distance = distanceAlong(arc, other_end_vector);
        if (Math::equals(other_distance, 0.0))
        {
            distance = 0;
            return true;
        }
        if (Math::equals(arc.length - other_distance, 0.0))
        {
            distance = arc.length;
            return true;
        }
    }

    return SegmentRatio(distance, arc.length).onSegment();
}

/// Where the value `ca1` is relative to the interval from `cb1` to `cb2`:
/// 0 - before it, 1 - at its start, 2 - inside, 3 - at its end, 4 - after it.
int positionValue(Float64 ca1, Float64 cb1, Float64 cb2)
{
    return Math::equals(ca1, cb1) ? 1
        : Math::equals(ca1, cb2) ? 3
        : cb1 < cb2 ? (ca1 < cb1 ? 0 : (ca1 > cb2 ? 4 : 2))
        : (ca1 > cb1 ? 0 : (ca1 < cb2 ? 4 : 2));
}

/// How far the position is from the arc of this length: zero if it is on the arc.
Float64 distanceOutside(Float64 length, Float64 position)
{
    if (position < 0)
        return -position;
    if (position > length)
        return position - length;
    return 0;
}

/// The position of the opposite point of the sphere.
Float64 positionOfOpposite(Float64 position)
{
    Float64 opposite = position - 2;
    if (opposite <= -2)
        opposite += 4;
    return opposite;
}

struct Crossing
{
    bool is_on;
    bool is_near_start;
    bool is_near_end;

    Crossing(Float64 length, Float64 position)
        : is_on(SegmentRatio(position, length).onSegment())
        , is_near_start(isNear(position))
        , is_near_end(isNear(length - position))
    {
    }

    bool possible() const { return is_on || is_near_start || is_near_end; }
};

}

Prepared SegmentIntersection<Spherical>::prepare(const Point & p1, const Point & p2)
{
    Prepared prepared;
    prepared.v1 = toVector(p1);
    prepared.v2 = toVector(p2);
    prepared.raw_normal = cross(prepared.v1, prepared.v2);
    prepared.normal = prepared.raw_normal;
    prepared.length = 0;
    prepared.is_point = PointEquals<Spherical>::apply(p1, p2);
    prepared.is_point_by_length = false;
    prepared.has_no_plane = false;

    if (!prepared.is_point)
    {
        const Float64 length = -dot(prepared.v1, prepared.v2) + 1;
        if (Math::equals(length, 0.0))
        {
            prepared.is_point_by_length = true;
        }
        else
        {
            prepared.length = length;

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
        }
    }

    return prepared;
}

bool SegmentIntersection<Spherical>::relatePoints(const Point & p1, const Point & q2, Result & result)
{
    if (!PointEquals<Spherical>::apply(p1, q2))
        return false;

    Detail::setIntersectionOfPoints(result, p1);
    return true;
}

bool SegmentIntersection<Spherical>::relate(
    const Point & p1, const Point & p2, const Prepared & prepared_p,
    const Point & q1, const Point & q2, const Prepared & prepared_q,
    bool p_is_point, bool q_is_point, bool degenerate_by_length, int sides[2][2],
    Result & result)
{
    /// An arc without a plane (its ends are opposite points of the sphere) is taken as a point.
    if (!p_is_point && prepared_p.has_no_plane)
    {
        p_is_point = true;
        if (sides[0][0] == 0 || sides[0][1] == 0)
        {
            sides[0][0] = 0;
            sides[0][1] = 0;
        }
    }

    if (!q_is_point && prepared_q.has_no_plane)
    {
        q_is_point = true;
        if (sides[1][0] == 0 || sides[1][1] == 0)
        {
            sides[1][0] = 0;
            sides[1][1] = 0;
        }
    }

    if (p_is_point && q_is_point)
        return relatePoints(p1, q2, result);

    /// The arcs can still be disjoint here, and one of them can be degenerate.

    bool collinear = sides[0][0] == 0 && sides[0][1] == 0 && sides[1][0] == 0 && sides[1][1] == 0;
    if (!collinear)
    {
        /// If both ends of one arc are on the great circle of the other one, the arcs are on one great circle,
        /// whatever the sides of the ends of the other arc say.
        if (sides[0][0] == 0 && sides[0][1] == 0)
        {
            collinear = true;
            sides[1][0] = 0;
            sides[1][1] = 0;
        }
        else if (sides[1][0] == 0 && sides[1][1] == 0)
        {
            collinear = true;
            sides[0][0] = 0;
            sides[0][1] = 0;
        }
    }

    /// And so they are if the normals of their planes are equal or opposite.
    const Float64 dot_normals = dot(prepared_p.normal, prepared_q.normal);
    if (!collinear && Math::equals(std::fabs(dot_normals), 1.0))
    {
        collinear = true;
        sides[0][0] = 0;
        sides[0][1] = 0;
        sides[1][0] = 0;
        sides[1][1] = 0;
    }

    if (collinear)
    {
        if (p_is_point)
        {
            Float64 distance;
            if (!collinearPosition(q1, q2, prepared_q, p1, prepared_p.v1, prepared_p.v2, distance, degenerate_by_length))
                return false;
            Detail::setIntersectionWithPoint(result, p1, SegmentRatio(distance, prepared_q.length), true);
            return true;
        }

        if (q_is_point)
        {
            Float64 distance;
            if (!collinearPosition(p1, p2, prepared_p, q1, prepared_q.v1, prepared_q.v2, distance, degenerate_by_length))
                return false;
            Detail::setIntersectionWithPoint(result, q1, SegmentRatio(distance, prepared_p.length), false);
            return true;
        }

        const Float64 dist_a1_a2 = prepared_p.length;
        const Float64 dist_b1_b2 = prepared_q.length;

        /// The positions of the ends of each arc on the other one.
        Float64 dist_a1_b1;
        Float64 dist_a1_b2;
        Float64 dist_b1_a1;
        Float64 dist_b1_a2;
        collinearPosition(p1, p2, prepared_p, q1, prepared_q.v1, prepared_q.v2, dist_a1_b1);
        collinearPosition(p1, p2, prepared_p, q2, prepared_q.v2, prepared_q.v1, dist_a1_b2);
        collinearPosition(q1, q2, prepared_q, p1, prepared_p.v1, prepared_p.v2, dist_b1_a1);
        collinearPosition(q1, q2, prepared_q, p2, prepared_p.v2, prepared_p.v1, dist_b1_a2);

        SegmentRatio ra_from(dist_b1_a1, dist_b1_b2);
        SegmentRatio ra_to(dist_b1_a2, dist_b1_b2);
        SegmentRatio rb_from(dist_a1_b1, dist_a1_a2);
        SegmentRatio rb_to(dist_a1_b2, dist_a1_a2);

        const int a1_wrt_b = positionValue(0.0, dist_a1_b1, dist_a1_b2);
        const int a2_wrt_b = positionValue(dist_a1_a2, dist_a1_b1, dist_a1_b2);
        const int b1_wrt_a = positionValue(0.0, dist_b1_a1, dist_b1_a2);
        const int b2_wrt_a = positionValue(dist_b1_b2, dist_b1_a1, dist_b1_a2);

        if (a1_wrt_b == 1)
        {
            ra_from.assign(0, dist_b1_b2);
            rb_from.assign(0, dist_a1_a2);
        }
        else if (a1_wrt_b == 3)
        {
            ra_from.assign(dist_b1_b2, dist_b1_b2);
            rb_to.assign(0, dist_a1_a2);
        }

        if (a2_wrt_b == 1)
        {
            ra_to.assign(0, dist_b1_b2);
            rb_from.assign(dist_a1_a2, dist_a1_a2);
        }
        else if (a2_wrt_b == 3)
        {
            ra_to.assign(dist_b1_b2, dist_b1_b2);
            rb_to.assign(dist_a1_a2, dist_a1_a2);
        }

        if ((a1_wrt_b < 1 && a2_wrt_b < 1) || (a1_wrt_b > 3 && a2_wrt_b > 3))
            return false;

        const bool opposite = dot_normals < 0;

        Detail::setCollinearIntersection(
            result, p1, p2, q1, q2, opposite, a1_wrt_b, a2_wrt_b, b1_wrt_a, b2_wrt_a, ra_from, ra_to, rb_from, rb_to);
        return true;
    }

    /// The planes cross.
    if (p_is_point || q_is_point)
        return false;

    const Float64 dist_a1_a2 = prepared_p.length;
    const Float64 dist_b1_b2 = prepared_q.length;

    /// The two points where the line of the planes meets the sphere.
    Vector3 ip1 = cross(prepared_p.normal, prepared_q.normal);
    const Float64 ip_length = std::sqrt(dot(ip1, ip1));
    ip1.x = ip1.x / ip_length;
    ip1.y = ip1.y / ip_length;
    ip1.z = ip1.z / ip_length;
    const Vector3 ip2{-ip1.x, -ip1.y, -ip1.z};

    Float64 dist_a1_ip = distanceAlong(prepared_p, ip1);
    Vector3 ip = ip1;

    /// The one that is closer to the first arc is taken.
    {
        const Float64 outside = distanceOutside(dist_a1_a2, dist_a1_ip);
        if (outside > 0)
        {
            const Float64 dist_a1_ip2 = positionOfOpposite(dist_a1_ip);
            if (distanceOutside(dist_a1_a2, dist_a1_ip2) < outside)
            {
                dist_a1_ip = dist_a1_ip2;
                ip = ip2;
            }
        }
    }

    const Crossing on_a(dist_a1_a2, dist_a1_ip);
    if (!on_a.possible())
        return false;

    Float64 dist_b1_ip = distanceAlong(prepared_q, ip);
    const Crossing on_b(dist_b1_b2, dist_b1_ip);
    if (!on_b.possible())
        return false;

    /// The calculated point can be imprecise. If it is near the ends of the arcs, and the ends coincide
    /// or lie on the other arc, the intersection point is that end exactly.
    enum class At
    {
        Intersection,
        A1,
        A2,
        B1,
        B2,
    };

    At at = At::Intersection;
    bool found = false;

    if (on_a.is_near_start)
    {
        if (on_b.is_near_start && PointEquals<Spherical>::apply(p1, q1))
        {
            dist_a1_ip = 0;
            dist_b1_ip = 0;
            at = At::A1;
            found = true;
        }
        else if (on_b.is_near_end && PointEquals<Spherical>::apply(p1, q2))
        {
            dist_a1_ip = 0;
            dist_b1_ip = dist_b1_b2;
            at = At::A1;
            found = true;
        }
    }

    if (!found && on_a.is_near_end)
    {
        if (on_b.is_near_start && PointEquals<Spherical>::apply(p2, q1))
        {
            dist_a1_ip = dist_a1_a2;
            dist_b1_ip = 0;
            at = At::A2;
            found = true;
        }
        else if (on_b.is_near_end && PointEquals<Spherical>::apply(p2, q2))
        {
            dist_a1_ip = dist_a1_a2;
            dist_b1_ip = dist_b1_b2;
            at = At::A2;
            found = true;
        }
    }

    /// The ends do not coincide. An end of one arc can lie on the other arc.
    if (!found && on_a.is_on)
    {
        if (on_b.is_near_start && sides[1][0] == 0)
        {
            dist_a1_ip = distanceAlong(prepared_p, prepared_q.v1);
            dist_b1_ip = 0;
            at = At::B1;
            found = true;
        }
        else if (on_b.is_near_end && sides[1][1] == 0)
        {
            dist_a1_ip = distanceAlong(prepared_p, prepared_q.v2);
            dist_b1_ip = dist_b1_b2;
            at = At::B2;
            found = true;
        }
    }

    if (!found && on_b.is_on)
    {
        if (on_a.is_near_start && sides[0][0] == 0)
        {
            dist_a1_ip = 0;
            dist_b1_ip = distanceAlong(prepared_q, prepared_p.v1);
            at = At::A1;
            found = true;
        }
        else if (on_a.is_near_end && sides[0][1] == 0)
        {
            dist_a1_ip = dist_a1_a2;
            dist_b1_ip = distanceAlong(prepared_q, prepared_p.v2);
            at = At::A2;
            found = true;
        }
    }

    if (!found && !(on_a.is_on && on_b.is_on))
        return false;

    Point point;
    switch (at)
    {
        case At::Intersection: point = fromVector(ip); break;
        case At::A1: point = p1; break;
        case At::A2: point = p2; break;
        case At::B1: point = q1; break;
        case At::B2: point = q2; break;
    }

    Detail::setIntersectionPoint(result, point, SegmentRatio(dist_a1_ip, dist_a1_a2), SegmentRatio(dist_b1_ip, dist_b1_b2), sides);
    return true;
}

}
