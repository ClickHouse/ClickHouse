#pragma once

#include <Common/Geometry/BoxPredicates.h>
#include <Common/Geometry/Float32Types.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>
#include <limits>

/** Polygons whose coordinates are stored in single precision (the polygon dictionaries store them so):
  * the correction of the rings, the area, the position of a point, whether a box and a polygon intersect.
  *
  * The answers are the ones of Boost.Geometry for geometries with `Float32` coordinates, and they are not the answers
  * for the same coordinates converted to `Float64`. Boost.Geometry chooses the type of every comparison by the types
  * of the two coordinates that are compared:
  * - two coordinates of single precision are equal if they differ by at most the `Float32` machine epsilon multiplied
  *   by the largest of their magnitudes and of 1. Around 1e7 this is more than 1, so neighbouring integers are equal;
  * - the side of a point relative to a segment, when all three points have single precision, is the sign of a determinant
  *   of differences of coordinates that are rounded to single precision (the determinant itself has double precision,
  *   and is zero within the tolerance of double precision);
  * - if one of the two coordinates has double precision, the comparison is the one of double precision.
  *
  * So a point of single precision can be on the boundary of a polygon (and get the value of the polygon from
  * a dictionary) where the same point with exact arithmetic is near the boundary only.
  */

namespace DB::Geo
{

namespace Float32Math
{

/// `a` and `b` differ by at most the machine epsilon of single precision relative to the largest of their magnitudes
/// and of 1, as `boost::geometry::math::equals` for two numbers of single precision.
inline bool equals(Float32 a, Float32 b)
{
    if (a == b)
        return true;
    if (std::isfinite(a) && std::isfinite(b))
        return std::fabs(a - b) <= std::numeric_limits<Float32>::epsilon() * std::max({std::fabs(a), std::fabs(b), 1.0f});
    return false;
}

/// One function name for both precisions: for the algorithms that are written once for points of both precisions.
inline bool equals(Float64 a, Float64 b)
{
    return Math::equals(a, b);
}

}


/// The points coincide: both coordinates are equal within the tolerance of single precision.
struct Float32PointEquals
{
    static bool apply(const Float32Point & a, const Float32Point & b)
    {
        return Float32Math::equals(a.x, b.x) && Float32Math::equals(a.y, b.y);
    }
};


/// The side of a point relative to the directed segment from `p1` to `p2` of single precision:
/// 1 if the point is on the left, -1 if it is on the right, 0 if it is on the line of the segment.
/// The point has single precision (the first function) or double precision (the second one).
struct Float32Side
{
    static int apply(const Float32Point & p1, const Float32Point & p2, const Float32Point & p)
    {
        if (Float32PointEquals::apply(p1, p2) || Float32PointEquals::apply(p1, p) || Float32PointEquals::apply(p2, p))
            return 0;

        /// The determinant is calculated from the points in a canonical order: see `Side<Cartesian>`.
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

    static int apply(const Float32Point & p1, const Float32Point & p2, const Point & p)
    {
        const Point p1_f64(static_cast<Float64>(p1.x), static_cast<Float64>(p1.y));
        const Point p2_f64(static_cast<Float64>(p2.x), static_cast<Float64>(p2.y));

        /// Only the ends of the segment are compared with each other in single precision.
        if (Float32PointEquals::apply(p1, p2) || pointEquals(p1_f64, p) || pointEquals(p2_f64, p))
            return 0;

        Float64 factor = 1;
        Float64 value = 0;
        if (lessPoint(p, p1_f64))
        {
            if (lessPoint(p, p2_f64))
                value = sideValue(p, p1_f64, p2_f64, factor);
            else
                value = sideValue(p2_f64, p, p1_f64, factor);
        }
        else if (lessPoint(p1, p2))
            value = sideValue(p1_f64, p2_f64, p, factor);
        else
            value = sideValue(p2_f64, p, p1_f64, factor);

        return Math::equalsByFactor(value, 0.0, factor) ? 0 : (value > 0 ? 1 : -1);
    }

private:
    static bool pointEquals(const Point & a, const Point & b)
    {
        return Math::equals(a.x, b.x) && Math::equals(a.y, b.y);
    }

    /// Lexicographic order, where coordinates that are equal within the tolerance of their precision do not decide.
    template <typename PointType>
    static bool lessPoint(const PointType & left, const PointType & right)
    {
        if (!Float32Math::equals(left.x, right.x))
            return left.x < right.x;
        if (!Float32Math::equals(left.y, right.y))
            return left.y < right.y;
        return false;
    }

    /// The differences of the coordinates are rounded to single precision; the determinant is not.
    static Float64 sideValue(const Float32Point & p1, const Float32Point & p2, const Float32Point & p, Float64 & factor)
    {
        const Float64 dx = static_cast<Float64>(p2.x - p1.x);
        const Float64 dy = static_cast<Float64>(p2.y - p1.y);
        const Float64 dpx = static_cast<Float64>(p.x - p1.x);
        const Float64 dpy = static_cast<Float64>(p.y - p1.y);

        factor = Math::toleranceFactor(dx, dy, dpx, dpy);
        return dx * dpy - dy * dpx;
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


/// `Float32PointInRing::apply(point, ring)`: 1 if the point is inside the ring of single precision, 0 if it is on the ring,
/// -1 if it is outside. The point has single or double precision: the coordinates of the point and of the ring are
/// compared in the precision of the point. See `PointInRing<Cartesian>`: the algorithm is the same.
struct Float32PointInRing
{
    template <typename PointType>
    static int apply(const PointType & point, Float32PointsView ring)
    {
        /// `Float32` or `Float64`.
        using Coordinate = decltype(point.x);

        const size_t size = ring.size();
        if (size < 4)
            return -1;

        const Coordinate px = point.x;
        const Coordinate py = point.y;

        /// Most segments have both ends on one side of the vertical line of the point, farther from it than
        /// the tolerance of the comparison, and count for nothing: `x < lower` gives `x < px` and that `x` is not equal
        /// to `px` within the tolerance, `x > upper` gives the same on the other side. The margin is 8 epsilons of
        /// the precision of the comparison: see `PointInRing<Cartesian>::Probe`, the reasoning is the same for both
        /// precisions. If `px` is not finite, no coordinate is beyond the bounds.
        const Coordinate margin = 8 * std::numeric_limits<Coordinate>::epsilon() * std::max(std::fabs(px), static_cast<Coordinate>(1));
        const Coordinate lower = px - margin;
        const Coordinate upper = px + margin;

        /// The winding number is counted in halves: see `PointInRing<Cartesian>::applyToLine`.
        int count = 0;
        for (size_t i = 1; i < size; ++i)
        {
            const Float32Point & previous = ring[i - 1];
            const Float32Point & current = ring[i];

            const Coordinate previous_x = static_cast<Coordinate>(previous.x);
            const Coordinate current_x = static_cast<Coordinate>(current.x);

            if ((previous_x < lower && current_x < lower) || (previous_x > upper && current_x > upper))
                continue;

            const bool equal1 = Float32Math::equals(previous_x, px);
            const bool equal2 = Float32Math::equals(current_x, px);

            if (equal1 && equal2)
            {
                /// The segment is vertical within the tolerance: the point is on it or the segment does not count.
                const Coordinate previous_y = static_cast<Coordinate>(previous.y);
                const Coordinate current_y = static_cast<Coordinate>(current.y);
                if ((previous_y <= py && current_y >= py) || (current_y <= py && previous_y >= py))
                    return 0;
                continue;
            }

            int segment_count = 0;
            if (equal1)
                segment_count = current_x > px ? 1 : -1;
            else if (equal2)
                segment_count = previous_x > px ? -1 : 1;
            else if (previous_x < px && current_x > px)
                segment_count = 2;
            else if (current_x < px && previous_x > px)
                segment_count = -2;
            else
                continue;

            int side = 0;
            if (equal1 || equal2)
            {
                /// One end is on the vertical line of the point: only the height of this end tells the side.
                const Coordinate end_y = static_cast<Coordinate>(equal1 ? previous.y : current.y);
                if (Float32Math::equals(py, end_y))
                    side = 0;
                else
                    side = py < end_y ? -segment_count : segment_count;
            }
            else
                side = Float32Side::apply(previous, current, point);

            if (side == 0)
                return 0;

            if (side * segment_count > 0)
                count += segment_count;
        }

        return count == 0 ? -1 : 1;
    }
};


/// The position of a point of single or double precision relative to a polygon of single precision:
/// 1 if it is inside the polygon (and not in a hole), 0 if it is on the boundary, -1 if it is outside.
template <typename PointType>
int float32PointInPolygon(const PointType & point, const Float32Polygon & polygon)
{
    const int code = Float32PointInRing::apply(point, polygon.outer);
    if (code != 1)
        return code;

    /// Inside the exterior ring: the first hole that has the point inside or on its boundary decides.
    for (const Float32Ring & inner : polygon.inners)
    {
        const int hole_code = Float32PointInRing::apply(point, inner);
        if (hole_code != -1)
            return -hole_code;
    }
    return 1;
}


/// The box (of double precision) and the polygon of single precision have a common point:
/// a segment of a ring touches the box, or the box is inside the polygon. As `intersects` of `BoxPredicates.h`,
/// which is for a geometry of double precision.
inline bool float32Intersects(const Box & box, const Float32Polygon & polygon)
{
    auto ring_touches_box = [&](const Float32Ring & ring)
    {
        auto to_f64 = [](const Float32Point & point) { return Point(static_cast<Float64>(point.x), static_cast<Float64>(point.y)); };

        /// A ring of one point is a segment of zero length.
        if (ring.size() == 1)
            return !disjointSegmentBox(to_f64(ring[0]), to_f64(ring[0]), box);

        for (size_t i = 1; i < ring.size(); ++i)
            if (!disjointSegmentBox(to_f64(ring[i - 1]), to_f64(ring[i]), box))
                return true;
        return false;
    };

    if (ring_touches_box(polygon.outer))
        return true;
    for (const Float32Ring & inner : polygon.inners)
        if (ring_touches_box(inner))
            return true;

    return float32PointInPolygon(box.min_corner, polygon) >= 0;
}

/// The signed area of a ring of single precision, in double precision: positive for clockwise.
/// A ring of less than 4 points has no area. See `ringArea`.
inline Float64 float32RingArea(Float32PointsView ring)
{
    const size_t size = ring.size();
    if (size < 4)
        return 0;

    /// The trapezoidal rule. The additions must be done in this order, one by one.
    Float64 sum = 0;
    for (size_t i = 1; i < size; ++i)
        sum += (static_cast<Float64>(ring[i - 1].x) + static_cast<Float64>(ring[i].x))
            * (static_cast<Float64>(ring[i - 1].y) - static_cast<Float64>(ring[i].y));

    return sum / 2;
}

/// The area of a polygon whose rings are oriented: the area of the exterior ring plus the areas of the interior rings,
/// which are negative.
inline Float64 float32Area(const Float32Polygon & polygon)
{
    Float64 interiors = 0;
    for (const Float32Ring & inner : polygon.inners)
        interiors += float32RingArea(inner);
    return float32RingArea(polygon.outer) + interiors;
}

/// Closes the rings of a polygon and orients them: the exterior ring clockwise, the interior rings counterclockwise.
/// A ring is closed already if its first and last points coincide within the tolerance of single precision
/// (then it is left as it is, even if the points differ); the orientation is decided by the sign of the area.
/// A ring of one or two points is left as it is.
inline void float32Correct(Float32Polygon & polygon)
{
    auto correct_ring = [](Float32Ring & ring, bool is_exterior)
    {
        if (ring.size() > 2 && !Float32PointEquals::apply(ring.front(), ring.back()))
        {
            /// A copy: `push_back` may reallocate.
            const Float32Point first = ring.front();
            ring.push_back(first);
        }

        const Float64 area = float32RingArea(ring);
        if (is_exterior ? area < 0 : area > 0)
            std::reverse(ring.begin(), ring.end());
    };

    correct_ring(polygon.outer, true);
    for (Float32Ring & inner : polygon.inners)
        correct_ring(inner, false);
}

}
