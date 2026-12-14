#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Types.h>

#include <cmath>

/// The order of points by which sets of points are sorted and searched: by the first coordinate, then by the second one,
/// where coordinates that are equal within the tolerance do not decide. It is the default `less` of Boost.Geometry
/// for points; because of the tolerance it is not always an ordering.

namespace DB::Geo::Detail
{

/// `PointLess<CS>::apply(left, right)`: `left` is before `right`.
template <typename CS>
struct PointLess;

template <>
struct PointLess<Cartesian>
{
    static bool apply(const Point & left, const Point & right)
    {
        if (!Math::equals(left.x, right.x))
            return left.x < right.x;
        if (!Math::equals(left.y, right.y))
            return left.y < right.y;
        return false;
    }
};

/// On the sphere all points of the antimeridian have one longitude (180 and -180 are the same),
/// and the longitude of a pole does not matter.
template <>
struct PointLess<Spherical>
{
    static bool apply(const Point & left, const Point & right)
    {
        bool is_left_at_antimeridian = false;
        bool is_right_at_antimeridian = false;

        bool same_meridian = Math::equals(left.x, right.x);
        if (!same_meridian)
        {
            is_left_at_antimeridian = Math::equals(std::fabs(left.x), 180.0);
            is_right_at_antimeridian = Math::equals(std::fabs(right.x), 180.0);
            same_meridian = (is_left_at_antimeridian && is_right_at_antimeridian)
                || (Math::equals(left.y, right.y) && Math::equals(std::fabs(left.y), 90.0));
        }

        if (same_meridian)
            return !Math::equals(left.y, right.y) && left.y < right.y;

        /// The antimeridian is after every other meridian.
        if (is_left_at_antimeridian)
            return false;
        if (is_right_at_antimeridian)
            return true;
        return left.x < right.x;
    }
};

}
