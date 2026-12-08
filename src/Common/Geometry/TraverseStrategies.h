#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Side.h> // IWYU pragma: keep
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>
#include <limits>

/// What the last part of the overlay (the traversal and the assembly of the result) asks from a coordinate system,
/// besides `Side`, `PointEquals`, `PointInRing` and `ringArea`. Every decision gives the same answer as Boost.Geometry.

namespace DB::Geo
{

/// `DirectionCode<CS>::apply(a, b, p)`, for a point `p` on the line of the segment from `a` to `b`:
/// 1 if the path `a`, `b`, `p` goes on in the same direction, -1 if it turns back at `b`,
/// 0 if `p` is at `b` or the segment has no length. It does not check that `p` is on the line.
template <typename CS>
struct DirectionCode;

/// Bounding boxes of rings: `assignParents` looks for the exterior ring of a hole only among the rings whose boxes
/// have the hole inside.
///
/// `EnvelopeStrategy<CS>::envelope(ring)`: the box of a ring that is not empty.
/// `EnvelopeStrategy<CS>::expand(box, other)`: makes `box` contain `other`.
/// `EnvelopeStrategy<CS>::disjoint(a, b)`: the boxes have no common point.
/// `EnvelopeStrategy<CS>::covers(box, point)`: the point is in the box or on its border.
template <typename CS>
struct EnvelopeStrategy;

/// `SideFilter<CS>::certainSide(p1, p2, p, magnitude)`: a cheap test that returns `Side<CS>::apply(p1, p2, p)`
/// if it is certainly 1 or -1, and 0 if it does not know (then `Side` has to be asked).
/// `magnitude` is not less than the absolute value of every coordinate of the three points and not less than 1:
/// `magnitudeOf` gives it for a set of points, so that it is found once for many tests.
/// A coordinate system can leave the filter as it is: it is not `enabled`, never knows, and `Side` is always asked.
template <typename CS>
struct SideFilter
{
    static constexpr bool enabled = false;
    static int certainSide(const Point &, const Point &, const Point &, Float64) { return 0; }
    static Float64 magnitudeOf(PointsView, Float64 magnitude) { return magnitude; }
};


template <>
struct DirectionCode<Cartesian>
{
    static int apply(const Point & a, const Point & b, const Point & p)
    {
        /// The line through `b` that is perpendicular to the segment: `p` is on its left if it is ahead.
        const Float64 line_a = b.x - a.x;
        const Float64 line_b = -(a.y - b.y);
        const Float64 line_c = -line_a * b.x - line_b * b.y;

        if (Math::equals(line_a, 0.0) && Math::equals(line_b, 0.0))
            return 0;

        const Float64 value = line_a * p.x + line_b * p.y + line_c;
        return value == 0 ? 0 : (value > 0 ? 1 : -1);
    }
};

template <>
struct EnvelopeStrategy<Cartesian>
{
    static Box envelope(PointsView ring)
    {
        /// A coordinate replaces a bound only if it is less (or greater): a coordinate that is not a number never does,
        /// and if the first one is not a number, the bound stays so.
        Float64 min_x = ring[0].x;
        Float64 max_x = ring[0].x;
        Float64 min_y = ring[0].y;
        Float64 max_y = ring[0].y;
        for (size_t i = 1; i < ring.size(); ++i)
        {
            const Float64 x = ring[i].x;
            const Float64 y = ring[i].y;
            min_x = x < min_x ? x : min_x;
            max_x = x > max_x ? x : max_x;
            min_y = y < min_y ? y : min_y;
            max_y = y > max_y ? y : max_y;
        }

        Box box;
        box.min_corner = Point(min_x, min_y);
        box.max_corner = Point(max_x, max_y);
        return box;
    }

    static void expand(Box & box, const Box & other)
    {
        expandCoordinate(box.min_corner.x, box.max_corner.x, other.min_corner.x);
        expandCoordinate(box.min_corner.y, box.max_corner.y, other.min_corner.y);
        expandCoordinate(box.min_corner.x, box.max_corner.x, other.max_corner.x);
        expandCoordinate(box.min_corner.y, box.max_corner.y, other.max_corner.y);
    }

    static bool disjoint(const Box & a, const Box & b)
    {
        if (a.max_corner.x < b.min_corner.x)
            return true;
        if (a.min_corner.x > b.max_corner.x)
            return true;
        if (a.max_corner.y < b.min_corner.y)
            return true;
        if (a.min_corner.y > b.max_corner.y)
            return true;
        return false;
    }

    static bool covers(const Box & box, const Point & point)
    {
        return point.x >= box.min_corner.x && point.x <= box.max_corner.x && point.y >= box.min_corner.y && point.y <= box.max_corner.y;
    }

private:
    /// A bound stays as it is if the value is equal to it or is not a number.
    static void expandCoordinate(Float64 & min, Float64 & max, Float64 value)
    {
        min = std::min(min, value);
        max = std::max(max, value);
    }
};

template <>
struct SideFilter<Cartesian>
{
    /// `Side<Cartesian>` answers 0 in two cases: two of the points are equal within the tolerance, or the determinant
    /// of the differences of the points is not larger than the machine epsilon multiplied by the largest difference
    /// (or by 1). It calculates the determinant from the points in an order that depends on the points, so its value
    /// can differ from the one calculated here, but only by rounding: by less than `8.2 * epsilon * m * m`,
    /// where `m` is not less than every difference of coordinates of the three points.
    /// And if two points are equal within the tolerance (which is relative to `magnitude`), the determinant is less than
    /// `2.01 * epsilon * magnitude * m`. A determinant above the sum of the three bounds, taken with a margin,
    /// proves that the answer is not 0, and that it has the sign of this determinant.
    /// If a coordinate is not a number or is infinite, the filter does not know.
    static constexpr bool enabled = true;

    static int certainSide(const Point & p1, const Point & p2, const Point & p, Float64 magnitude)
    {
        const Float64 dx = p2.x - p1.x;
        const Float64 dy = p2.y - p1.y;
        const Float64 dpx = p.x - p1.x;
        const Float64 dpy = p.y - p1.y;
        const Float64 determinant = dx * dpy - dy * dpx;

        /// The differences between `p2` and `p` are not larger than the sums of the differences from `p1`.
        const Float64 largest_of_segment = std::max(std::fabs(dx), std::fabs(dy));
        const Float64 largest_of_point = std::max(std::fabs(dpx), std::fabs(dpy));
        const Float64 m = 2 * std::max(largest_of_segment, largest_of_point);
        const Float64 bound = std::numeric_limits<Float64>::epsilon() * (m * (16 * m + 4 * magnitude + 2) + 2);
        if (determinant > bound)
            return 1;
        if (determinant < -bound)
            return -1;
        return 0;
    }

    /// The largest of `magnitude` and of the absolute values of the coordinates of the points.
    /// Coordinates that are not numbers are skipped: the filter does not know anything about their points anyway.
    static Float64 magnitudeOf(PointsView points, Float64 magnitude)
    {
        /// Several maximums at once: a single one would wait for itself. The larger coordinate of a point is found
        /// before the point is compared with the running maximum, for the same reason.
        const Point * data = points.data();
        size_t size = points.size();
        if (size >= 8)
        {
            Float64 maximums[4] = {magnitude, magnitude, magnitude, magnitude};
            for (; size >= 4; size -= 4, data += 4)
            {
                for (size_t i = 0; i < 4; ++i)
                {
                    const Float64 largest_of_point = std::max(std::fabs(data[i].x), std::fabs(data[i].y));
                    maximums[i] = std::max(maximums[i], largest_of_point);
                }
            }

            /// (All four are numbers: a running maximum stays when it is compared with a value that is not a number.)
            magnitude = std::max({maximums[0], maximums[1], maximums[2], maximums[3]});
        }
        for (size_t i = 0; i < size; ++i)
        {
            const Float64 largest_of_point = std::max(std::fabs(data[i].x), std::fabs(data[i].y));
            magnitude = std::max(magnitude, largest_of_point);
        }
        return magnitude;
    }
};

}
