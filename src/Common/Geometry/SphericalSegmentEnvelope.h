#pragma once

#include <Common/Geometry/Math.h> // IWYU pragma: keep
#include <Common/Geometry/Sections.h>
#include <Common/Geometry/SegmentEnvelope.h>
#include <Common/Geometry/SphericalLongitude.h>
#include <Common/Geometry/Types.h>

#include <base/defines.h>

#include <cmath> // IWYU pragma: keep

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

template <>
struct SegmentEnvelope<Spherical>
{
    /// The box of the first arc, extended with every next arc: the result depends on this order.
    static void assignChain(Box & box, const Point * points, size_t point_count, const Int8 directions[2]);

    static void expandBox(Box & box, const Box & other);

    /// It is called for every pair of boxes that the partition of the sections looks at, with the same first box
    /// for many second ones: the usual case is here, to be inlined into those loops.
    ALWAYS_INLINE static bool disjoint(const Box & box1, const Box & box2)
    {
        /// Boxes with disjoint latitudes are disjoint, whatever their longitudes are.
        if (box1.max_corner.y < box2.min_corner.y || box1.min_corner.y > box2.max_corner.y)
            return true;

        const Float64 b1_min = box1.min_corner.x;
        const Float64 b1_max = box1.max_corner.x;
        const Float64 b2_min = box2.min_corner.x;
        const Float64 b2_max = box2.max_corner.x;

        /// For boxes that are far from the antimeridian and not too far from each other, the general comparison
        /// of the longitudes (`disjointLongitudes`) comes to one comparison. If the second box starts to the east
        /// of the start of the first one, it is not moved (but its start is calculated through the difference,
        /// and the rounding of that is kept), and its end moved a turn back is before everything. Otherwise its start
        /// moves a turn forward, after everything, and its end stays.
        const Float64 difference = b2_min - b1_min;
        if (b1_min > -179.0 && b1_max < 179.0 && b1_min <= b1_max && b2_min > -179.0 && b2_max < 179.0 && b2_min <= b2_max
            && difference > -179.0 && difference < 179.0)
            return difference >= 0 ? (b1_min + difference > b1_max) : (b2_max < b1_min);

        return disjointLongitudes(box1, box2);
    }

    /// The intervals of the longitudes of two boxes have no common point.
    static bool disjointLongitudes(const Box & box1, const Box & box2);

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
        const Float64 difference = signedDistance(p1.x, p2.x);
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
            const Float64 from_min = signedDistance(other_min, value);
            const Float64 start_from_min = signedDistance(other_min, point_box.min_corner.x);
            return from_min < 0 && start_from_min <= 0 && start_from_min <= from_min;
        }
        if (direction == -1)
        {
            const Float64 from_max = signedDistance(other_max, value);
            const Float64 start_from_max = signedDistance(other_max, point_box.max_corner.x);
            return from_max > 0 && start_from_max >= 0 && from_max <= start_from_max;
        }
        return false;
    }

private:
    /// `Detail::longitudeDistanceSigned`; a difference that is far from a half of a turn is in the canonical form as it is.
    static Float64 signedDistance(Float64 longitude1, Float64 longitude2)
    {
        const Float64 difference = longitude2 - longitude1;
        if (difference > -179.0 && difference < 179.0)
            return difference;
        return Detail::longitudeDistanceSigned(longitude1, longitude2);
    }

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
