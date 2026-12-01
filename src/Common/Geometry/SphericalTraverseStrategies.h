#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/TraverseStrategies.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>

/// What the last part of the overlay asks from the spherical coordinate system (the unit sphere, coordinates in degrees),
/// besides `Side`, `PointEquals`, `PointInRing` and `ringArea`. Every decision gives the same answer as Boost.Geometry.

namespace DB::Geo
{

namespace Detail
{

/// The longitude in (-180, 180]. A longitude that is equal to 180 or to -180 within the tolerance becomes 180.
inline Float64 normalizeLongitude(Float64 longitude)
{
    if (Math::equals(std::fabs(longitude), 180.0))
        return 180.0;

    if (longitude > 180.0)
    {
        longitude = std::fmod(longitude + 180.0, 360.0) - 180.0;
        if (Math::equals(longitude, -180.0))
            longitude = 180.0;
    }
    else if (longitude < -180.0)
    {
        longitude = std::fmod(longitude - 180.0, 360.0) + 180.0;
    }
    return longitude;
}

/// How far to the east the second longitude is from the first one, in (-180, 180].
inline Float64 longitudeDistanceSigned(Float64 longitude1, Float64 longitude2)
{
    return normalizeLongitude(longitude2 - longitude1);
}

/// The same in [0, 360).
inline Float64 longitudeDistanceUnsigned(Float64 longitude1, Float64 longitude2)
{
    Float64 distance = longitudeDistanceSigned(longitude1, longitude2);
    if (distance < 0)
        distance += 360.0;
    return distance;
}

}


template <>
struct DirectionCode<Spherical>
{
    /// The points are on one great circle. The direction is told by the coordinate that changes more:
    /// by the longitudes, unless the circle is close to a meridian or a point is a pole.
    static int apply(const Point & a, const Point & b, const Point & p)
    {
        if ((Math::equals(b.x, a.x) && Math::equals(b.y, a.y)) || (Math::equals(b.x, p.x) && Math::equals(b.y, p.y)))
            return 0;

        const bool is_a_pole = Math::equals(90.0, std::fabs(a.y));
        const bool is_b_pole = Math::equals(90.0, std::fabs(b.y));
        const bool is_p_pole = Math::equals(90.0, std::fabs(p.y));

        if (is_b_pole && ((is_a_pole && Math::sign(b.y) == Math::sign(a.y)) || (is_p_pole && Math::sign(b.y) == Math::sign(p.y))))
            return 0;

        /// The differences are taken from `b`.
        const Float64 longitude_difference1 = Detail::longitudeDistanceSigned(b.x, a.x);
        const Float64 longitude_difference2 = Detail::longitudeDistanceSigned(b.x, p.x);

        bool is_opposite1 = false;
        bool is_opposite2 = false;
        const Float64 latitude_difference1 = latitudeDistanceSigned(b.y, a.y, longitude_difference1, is_opposite1);
        const Float64 latitude_difference2 = latitudeDistanceSigned(b.y, p.y, longitude_difference2, is_opposite2);

        const Float64 longitude_extent = is_a_pole || is_b_pole || is_p_pole
            ? 0.0
            : std::min(is_opposite1 ? 0.0 : std::fabs(longitude_difference1), is_opposite2 ? 0.0 : std::fabs(longitude_difference2));
        const Float64 latitude_extent = std::min(std::fabs(latitude_difference1), std::fabs(latitude_difference2));

        int sign1;
        int sign2;
        if (longitude_extent >= latitude_extent)
        {
            sign1 = longitude_difference1 > 0 ? 1 : -1;
            sign2 = longitude_difference2 > 0 ? 1 : -1;
        }
        else
        {
            sign1 = latitude_difference1 > 0 ? 1 : -1;
            sign2 = latitude_difference2 > 0 ? 1 : -1;
        }

        return sign1 == sign2 ? -1 : 1;
    }

private:
    /// The way along a meridian from one latitude to another; over the pole if the meridians are opposite.
    static Float64 latitudeDistanceSigned(Float64 latitude1, Float64 latitude2, Float64 longitude_difference, bool & is_opposite)
    {
        Float64 res = latitude2 - latitude1;

        is_opposite = Math::equals(std::fabs(longitude_difference), 180.0);
        if (is_opposite)
        {
            res = latitude2 + latitude1;
            if (res >= 0)
                res = 180.0 - res;
            else
                res = -180.0 - res;
        }
        return res;
    }
};

/// A box on the sphere is between two meridians and two parallels. Its longitudes are normalized: the western one
/// is in (-180, 180], the eastern one is not less than it and can be up to 360 more (the box crosses the antimeridian
/// if it is greater than 180). The box of an arc is wider in latitude than the box of its ends: an arc bulges
/// towards the pole. The box of a ring that goes around a pole has the pole.
template <>
struct EnvelopeStrategy<Spherical>
{
    static Box envelope(PointsView ring);

    static void expand(Box & box, const Box & other);

    static bool disjoint(const Box & a, const Box & b)
    {
        const Float64 a_width = a.max_corner.x - a.min_corner.x;
        const Float64 b_width = b.max_corner.x - b.min_corner.x;

        if (a_width < 360.0 && b_width < 360.0)
        {
            /// The second box is moved to start to the east of the start of the first one.
            const Float64 b_min_translated = a.min_corner.x + Detail::longitudeDistanceUnsigned(a.min_corner.x, b.min_corner.x);
            Float64 b_max_translated = b_min_translated - 360.0 + b_width;
            if (std::fabs(b_max_translated - b.max_corner.x) < 360.0 / 2)
                b_max_translated = b.max_corner.x;

            if (b_min_translated > a.max_corner.x && b_max_translated < a.min_corner.x)
                return true;
        }

        if (a.max_corner.y < b.min_corner.y)
            return true;
        if (a.min_corner.y > b.max_corner.y)
            return true;
        return false;
    }

    static bool covers(const Box & box, const Point & point)
    {
        if (!(point.x >= box.min_corner.x && point.x <= box.max_corner.x))
        {
            /// The longitude can be in the box after a turn around the sphere, unless the box is all around it.
            if (!(box.max_corner.x - box.min_corner.x >= 360.0))
            {
                const Float64 from_min = Detail::longitudeDistanceUnsigned(box.min_corner.x, point.x);
                if (!(box.min_corner.x + from_min <= box.max_corner.x))
                    return false;
            }
        }
        return point.y >= box.min_corner.y && point.y <= box.max_corner.y;
    }
};

}
