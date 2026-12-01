#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Common/Geometry/Types.h>

#include <cmath>

/** Bounding boxes on the sphere, and the directions of arcs, as the sections of rings need them.
  *
  * A box is an interval of longitudes and an interval of latitudes, in degrees. The interval of longitudes
  * can cross the antimeridian: then its end is greater than 180 (the start is always in [-180, 180]).
  * An arc of a great circle can reach beyond the latitudes of its ends, so its box is not the box of the ends.
  *
  * Everything is calculated as Boost.Geometry does for its spherical equatorial coordinate system in degrees.
  */

namespace DB::Geo
{

namespace Detail
{

/// Brings a longitude to (-180, 180].
inline void normalizeLongitude(Float64 & longitude)
{
    if (Math::equals(std::fabs(longitude), 180.0))
    {
        longitude = 180.0;
    }
    else if (longitude > 180.0)
    {
        longitude = std::fmod(longitude + 180.0, 360.0) - 180.0;
        if (Math::equals(longitude, -180.0))
            longitude = 180.0;
    }
    else if (longitude < -180.0)
    {
        longitude = std::fmod(longitude - 180.0, 360.0) + 180.0;
    }
}

/// The difference of two longitudes in (-180, 180]: how far to the east the second one is from the first one.
inline Float64 longitudeDistanceSigned(Float64 longitude1, Float64 longitude2)
{
    Float64 difference = longitude2 - longitude1;
    normalizeLongitude(difference);
    return difference;
}

/// The same in [0, 360).
inline Float64 longitudeDistanceUnsigned(Float64 longitude1, Float64 longitude2)
{
    Float64 difference = longitudeDistanceSigned(longitude1, longitude2);
    if (difference < 0)
        difference += 360.0;
    return difference;
}

}

template <>
struct SegmentEnvelope<Spherical>
{
    /// The box of the first arc, extended with every next arc: the result depends on this order.
    static void assignChain(Box & box, const Point * points, size_t point_count, const Int8 directions[2]);

    static void expandBox(Box & box, const Box & other);

    static bool disjoint(const Box & box1, const Box & box2)
    {
        const Float64 b1_min = box1.min_corner.x;
        const Float64 b1_max = box1.max_corner.x;
        const Float64 b2_min = box2.min_corner.x;
        const Float64 b2_max = box2.max_corner.x;

        const Float64 width1 = b1_max - b1_min;
        const Float64 width2 = b2_max - b2_min;

        /// The longitudes are compared unless one of the boxes goes around the globe.
        if (width1 < 360.0 && width2 < 360.0)
        {
            /// The second box is moved by whole turns to start to the east of the start of the first one.
            const Float64 b2_min_moved = b1_min + Detail::longitudeDistanceUnsigned(b1_min, b2_min);
            Float64 b2_max_moved = b2_min_moved - 360.0 + width2;

            /// If the moved end is almost where it was, it is taken as it was.
            if (std::fabs(b2_max_moved - b2_max) < 180.0)
                b2_max_moved = b2_max;

            /// The second box starts after the end of the first one, and ends before the first one starts.
            if (b2_min_moved > b1_max && b2_max_moved < b1_min)
                return true;
        }

        return box1.max_corner.y < box2.min_corner.y || box1.min_corner.y > box2.max_corner.y;
    }

    /// The box of one arc.
    static void assignSegment(Box & box, const Point & p1, const Point & p2);

    /// Extends the box to cover an arc.
    static void expandSegment(Box & box, const Point & p1, const Point & p2);
};

template <>
struct SectionStrategy<Spherical>
{
    static void directions(const Point & p1, const Point & p2, Int8 directions[2])
    {
        /// East or west, by the shorter way.
        const Float64 difference = Detail::longitudeDistanceSigned(p1.x, p2.x);
        directions[0] = difference > 0 ? 1 : (difference < 0 ? -1 : 0);
        directions[1] = p2.y > p1.y ? 1 : (p2.y < p1.y ? -1 : 0);
    }

    static bool preceding(int direction, const Point & point, const Box & point_box, const Box & other_box)
    {
        const Float64 value = point.x;
        const Float64 other_min = other_box.min_corner.x;
        const Float64 other_max = other_box.max_corner.x;

        if (coveredByLongitudes(value, other_min, other_max))
            return false;

        /// The point is outside of the longitudes of the other box. It is before the box if it is on the side
        /// that the section comes from, and the section starts not closer to the box than the point is.
        if (direction == 1)
        {
            const Float64 from_min = Detail::longitudeDistanceSigned(other_min, value);
            const Float64 start_from_min = Detail::longitudeDistanceSigned(other_min, point_box.min_corner.x);
            return from_min < 0 && start_from_min <= 0 && start_from_min <= from_min;
        }
        if (direction == -1)
        {
            const Float64 from_max = Detail::longitudeDistanceSigned(other_max, value);
            const Float64 start_from_max = Detail::longitudeDistanceSigned(other_max, point_box.max_corner.x);
            return from_max > 0 && start_from_max >= 0 && from_max <= start_from_max;
        }
        return false;
    }

private:
    /// The longitude is in the interval (which can cross the antimeridian or cover the whole globe).
    static bool coveredByLongitudes(Float64 value, Float64 min_value, Float64 max_value)
    {
        if (value >= min_value && value <= max_value)
            return true;

        if (max_value - min_value >= 360.0)
            return true;

        return min_value + Detail::longitudeDistanceUnsigned(min_value, value) <= max_value;
    }
};

}
