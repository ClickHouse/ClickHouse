#pragma once

#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>

/** The intersection of two segments for the noding of linework.
  *
  * The topology (whether the segments meet, and how) is decided by the exact orientation predicate, and the point
  * where the interiors of two segments cross is calculated in double-double arithmetic with the formulas
  * and the order of operations of JTS (`RobustLineIntersector`, `CGAlgorithmsDD.intersection`, `DD`), which GEOS,
  * and so PostGIS, follow too: the results agree with PostGIS to the last bit.
  *
  * The arithmetic relies on IEEE 754 operations as written (`-ffp-contract=off`, no `-ffast-math`).
  */

namespace DB::Geo::NodingDetail
{

/// A number as the sum of two `Float64`: about 106 bits of mantissa. The operations are the ones of `DD` of JTS.
struct DoubleDouble
{
    Float64 hi = 0;
    Float64 lo = 0;

    DoubleDouble() = default;
    explicit DoubleDouble(Float64 value) : hi(value) {}

    void add(Float64 y_hi, Float64 y_lo)
    {
        Float64 big_s = hi + y_hi;
        const Float64 big_t = lo + y_lo;
        Float64 e = big_s - hi;
        const Float64 f = big_t - lo;
        Float64 s = big_s - e;
        Float64 t = big_t - f;
        s = (y_hi - e) + (hi - s);
        t = (y_lo - f) + (lo - t);
        e = s + big_t;
        const Float64 big_h = big_s + e;
        const Float64 h = e + (big_s - big_h);
        e = t + h;
        const Float64 z_hi = big_h + e;
        const Float64 z_lo = e + (big_h - z_hi);
        hi = z_hi;
        lo = z_lo;
    }

    void subtract(const DoubleDouble & y)
    {
        if (std::isnan(hi))
            return;
        add(-y.hi, -y.lo);
    }

    void subtract(Float64 y)
    {
        if (std::isnan(hi))
            return;
        add(-y, 0.0);
    }

    void multiply(Float64 y_hi, Float64 y_lo)
    {
        constexpr Float64 split = 134217729.0;
        Float64 big_c = split * hi;
        Float64 hx = big_c - hi;
        Float64 c = split * y_hi;
        hx = big_c - hx;
        const Float64 tx = hi - hx;
        Float64 hy = c - y_hi;
        big_c = hi * y_hi;
        hy = c - hy;
        const Float64 ty = y_hi - hy;
        c = ((((hx * hy - big_c) + hx * ty) + tx * hy) + tx * ty) + (hi * y_lo + lo * y_hi);
        const Float64 z_hi = big_c + c;
        hx = big_c - z_hi;
        const Float64 z_lo = c + hx;
        hi = z_hi;
        lo = z_lo;
    }

    void multiply(const DoubleDouble & y) { multiply(y.hi, y.lo); }

    void divide(const DoubleDouble & y)
    {
        constexpr Float64 split = 134217729.0;
        const Float64 big_c = hi / y.hi;
        Float64 c = split * big_c;
        Float64 hc = c - big_c;
        Float64 u = split * y.hi;
        hc = c - hc;
        const Float64 tc = big_c - hc;
        Float64 hy = u - y.hi;
        const Float64 big_u = big_c * y.hi;
        hy = u - hy;
        const Float64 ty = y.hi - hy;
        u = (((hc * hy - big_u) + hc * ty) + tc * hy) + tc * ty;
        c = ((((hi - big_u) - u) + lo) - big_c * y.lo) / y.hi;
        u = big_c + c;
        hi = u;
        lo = (big_c - u) + c;
    }

    [[nodiscard]] Float64 value() const { return hi + lo; }
};

/// `a * b - c * d`.
inline DoubleDouble productDifference(const DoubleDouble & a, const DoubleDouble & b, const DoubleDouble & c, const DoubleDouble & d)
{
    DoubleDouble left = a;
    left.multiply(b);
    DoubleDouble right = c;
    right.multiply(d);
    left.subtract(right);
    return left;
}

/// The point where the lines through `p1, p2` and through `q1, q2` cross (`CGAlgorithmsDD.intersection` of JTS).
/// Returns false if the result is not finite.
inline bool lineIntersectionPoint(const Point & p1, const Point & p2, const Point & q1, const Point & q2, Point & result)
{
    DoubleDouble px(p1.y);
    px.subtract(p2.y);
    DoubleDouble py(p2.x);
    py.subtract(p1.x);
    DoubleDouble pw(p1.x);
    pw.multiply(p2.y, 0.0);
    DoubleDouble pw2(p2.x);
    pw2.multiply(p1.y, 0.0);
    pw.subtract(pw2);

    DoubleDouble qx(q1.y);
    qx.subtract(q2.y);
    DoubleDouble qy(q2.x);
    qy.subtract(q1.x);
    DoubleDouble qw(q1.x);
    qw.multiply(q2.y, 0.0);
    DoubleDouble qw2(q2.x);
    qw2.multiply(q1.y, 0.0);
    qw.subtract(qw2);

    DoubleDouble x = productDifference(py, qw, qy, pw);
    DoubleDouble y = productDifference(qx, pw, px, qw);
    const DoubleDouble w = productDifference(px, qy, qx, py);

    x.divide(w);
    y.divide(w);
    result.x = x.value();
    result.y = y.value();
    return std::isfinite(result.x) && std::isfinite(result.y);
}

/// 1 if `q` is on the left of the directed line through `p1` and `p2`, -1 if on the right, 0 if on the line.
inline int orientation(const Point & p1, const Point & p2, const Point & q)
{
    return sideExact(p1, p2, q);
}

/// The point is in the bounding box of the segment (the borders count).
inline bool inSegmentBox(const Point & a, const Point & b, const Point & p)
{
    return p.x >= std::min(a.x, b.x) && p.x <= std::max(a.x, b.x) && p.y >= std::min(a.y, b.y) && p.y <= std::max(a.y, b.y);
}

inline bool segmentBoxesIntersect(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    return std::min(q1.x, q2.x) <= std::max(p1.x, p2.x) && std::max(q1.x, q2.x) >= std::min(p1.x, p2.x)
        && std::min(q1.y, q2.y) <= std::max(p1.y, p2.y) && std::max(q1.y, q2.y) >= std::min(p1.y, p2.y);
}

inline Float64 pointDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// The distance from a point to a segment (`Distance.pointToSegment` of JTS).
inline Float64 pointToSegmentDistance(const Point & p, const Point & a, const Point & b)
{
    if (a.x == b.x && a.y == b.y)
        return pointDistance(p, a);

    const Float64 len2 = (b.x - a.x) * (b.x - a.x) + (b.y - a.y) * (b.y - a.y);
    const Float64 r = ((p.x - a.x) * (b.x - a.x) + (p.y - a.y) * (b.y - a.y)) / len2;
    if (r <= 0.0)
        return pointDistance(p, a);
    if (r >= 1.0)
        return pointDistance(p, b);

    const Float64 s = ((a.y - p.y) * (b.x - a.x) - (a.x - p.x) * (b.y - a.y)) / len2;
    return std::abs(s) * std::sqrt(len2);
}

/// The end of one of the segments that is the nearest to the other segment: what the crossing point
/// is replaced by when it cannot be calculated or is calculated out of the boxes of the segments.
inline Point nearestEndpoint(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    Point nearest = p1;
    Float64 min_distance = pointToSegmentDistance(p1, q1, q2);

    Float64 distance = pointToSegmentDistance(p2, q1, q2);
    if (distance < min_distance)
    {
        min_distance = distance;
        nearest = p2;
    }
    distance = pointToSegmentDistance(q1, p1, p2);
    if (distance < min_distance)
    {
        min_distance = distance;
        nearest = q1;
    }
    distance = pointToSegmentDistance(q2, p1, p2);
    if (distance < min_distance)
        nearest = q2;
    return nearest;
}

struct SegmentCrossing
{
    /// The number of common points: 0, 1, or 2 if the segments are collinear and overlap.
    int count = 0;
    /// The only common point is in the interior of both segments.
    bool is_proper = false;
    Point points[2];

    /// A common point is not an end of the segment `a, b`.
    [[nodiscard]] bool isInteriorOf(const Point & a, const Point & b) const
    {
        for (int i = 0; i < count; ++i)
            if (!(points[i] == a) && !(points[i] == b))
                return true;
        return false;
    }
};

/// The common points of the segments `p1, p2` and `q1, q2` (`RobustLineIntersector` of JTS).
inline void intersectSegments(const Point & p1, const Point & p2, const Point & q1, const Point & q2, SegmentCrossing & result)
{
    result.count = 0;
    result.is_proper = false;

    if (!segmentBoxesIntersect(p1, p2, q1, q2))
        return;

    /// Both ends of a segment strictly on one side of the other segment: no common point.
    const int pq1 = orientation(p1, p2, q1);
    const int pq2 = orientation(p1, p2, q2);
    if ((pq1 > 0 && pq2 > 0) || (pq1 < 0 && pq2 < 0))
        return;

    const int qp1 = orientation(q1, q2, p1);
    const int qp2 = orientation(q1, q2, p2);
    if ((qp1 > 0 && qp2 > 0) || (qp1 < 0 && qp2 < 0))
        return;

    if (pq1 == 0 && pq2 == 0 && qp1 == 0 && qp2 == 0)
    {
        /// Collinear segments: the common part is between the ends that lie on the other segment.
        const bool q1_in_p = inSegmentBox(p1, p2, q1);
        const bool q2_in_p = inSegmentBox(p1, p2, q2);
        const bool p1_in_q = inSegmentBox(q1, q2, p1);
        const bool p2_in_q = inSegmentBox(q1, q2, p2);

        auto set = [&](const Point & first, const Point & second, bool single)
        {
            result.points[0] = first;
            result.points[1] = second;
            result.count = single ? 1 : 2;
        };

        if (q1_in_p && q2_in_p)
            set(q1, q2, false);
        else if (p1_in_q && p2_in_q)
            set(p1, p2, false);
        else if (q1_in_p && p1_in_q)
            set(q1, p1, q1 == p1 && !q2_in_p && !p2_in_q);
        else if (q1_in_p && p2_in_q)
            set(q1, p2, q1 == p2 && !q2_in_p && !p1_in_q);
        else if (q2_in_p && p1_in_q)
            set(q2, p1, q2 == p1 && !q1_in_p && !p2_in_q);
        else if (q2_in_p && p2_in_q)
            set(q2, p2, q2 == p2 && !q1_in_p && !p1_in_q);
        return;
    }

    result.count = 1;
    if (pq1 == 0 || pq2 == 0 || qp1 == 0 || qp2 == 0)
    {
        /// An end of a segment is on the other segment: the common point is that end, exactly.
        if (p1 == q1 || p1 == q2)
            result.points[0] = p1;
        else if (p2 == q1 || p2 == q2)
            result.points[0] = p2;
        else if (pq1 == 0)
            result.points[0] = q1;
        else if (pq2 == 0)
            result.points[0] = q2;
        else if (qp1 == 0)
            result.points[0] = p1;
        else
            result.points[0] = p2;
        return;
    }

    result.is_proper = true;
    Point point;
    if (!lineIntersectionPoint(p1, p2, q1, q2, point) || !inSegmentBox(p1, p2, point) || !inSegmentBox(q1, q2, point))
        point = nearestEndpoint(p1, p2, q1, q2);
    result.points[0] = point;
}

/// The octant of the direction from `p0` to `p1` (`Octant` of JTS): 0 is from the direction of the axis `x`
/// to the diagonal, and so on counterclockwise. 0 for equal points.
inline int octant(const Point & p0, const Point & p1)
{
    const Float64 dx = p1.x - p0.x;
    const Float64 dy = p1.y - p0.y;
    const Float64 adx = std::abs(dx);
    const Float64 ady = std::abs(dy);
    if (dx >= 0)
    {
        if (dy >= 0)
            return adx >= ady ? 0 : 1;
        return adx >= ady ? 7 : 6;
    }
    if (dy >= 0)
        return adx >= ady ? 3 : 2;
    return adx >= ady ? 4 : 5;
}

/// Compares two points of a segment whose direction is in `segment_octant` by their order along the segment
/// (`SegmentPointComparator` of JTS): -1, 0 or 1.
inline int compareAlongSegment(int segment_octant, const Point & p0, const Point & p1)
{
    if (p0 == p1)
        return 0;

    const int x_sign = (p0.x > p1.x) - (p0.x < p1.x);
    const int y_sign = (p0.y > p1.y) - (p0.y < p1.y);
    auto compare = [](int first, int second) { return first != 0 ? first : second; };
    switch (segment_octant)
    {
        case 0: return compare(x_sign, y_sign);
        case 1: return compare(y_sign, x_sign);
        case 2: return compare(y_sign, -x_sign);
        case 3: return compare(-x_sign, y_sign);
        case 4: return compare(-x_sign, -y_sign);
        case 5: return compare(-y_sign, -x_sign);
        case 6: return compare(-y_sign, x_sign);
        default: return compare(x_sign, -y_sign);
    }
}

/// The quadrant of the direction from `p0` to `p1` (`Quadrant` of JTS): 0 is north-east, then counterclockwise.
inline int quadrant(const Point & p0, const Point & p1)
{
    if (p1.x >= p0.x)
        return p1.y >= p0.y ? 0 : 3;
    return p1.y >= p0.y ? 1 : 2;
}

/** The precision grid is one number, as `PrecisionModel` of JTS takes it: a positive number is the count of cells
  * per unit of length (the scale), and a negative one is minus the size of a cell. The two ways give different
  * floating point numbers for the same node of the grid: the first multiplies by the scale and divides the rounded
  * number by it, the second divides by the size and multiplies.
  *
  * `gridOfScale` makes the grid of a scale the way PostGIS does (found by experiments with it, so that the coordinates
  * on the grid are bit for bit its ones): a scale below one is a grid with cells of the size 1 / scale, and a scale
  * or a size that is an integer up to 1e-5 is this integer (the reciprocal of 1e-9 is not 1e9 in floating point,
  * but the grid of the size 1e-9 has to have decimal numbers).
  */
inline Float64 gridOfScale(Float64 scale)
{
    constexpr Float64 integer_tolerance = 1e-5;
    if (scale >= 1)
    {
        const Float64 integer = std::floor(scale + 0.5);
        return std::abs(scale - integer) < integer_tolerance ? integer : scale;
    }
    const Float64 size = 1.0 / scale;
    const Float64 integer = std::floor(size + 0.5);
    return std::abs(size - integer) < integer_tolerance ? -integer : -size;
}

/// The size of a cell of the grid.
inline Float64 gridCellSize(Float64 grid)
{
    return grid > 0 ? 1.0 / grid : -grid;
}

/// A coordinate in the units of the grid: the nodes of the grid are the integers.
inline Float64 toGridUnits(Float64 value, Float64 grid)
{
    return grid > 0 ? value * grid : value / -grid;
}

/// A coordinate on the grid (`PrecisionModel.makePrecise` of JTS): the nearest node of the grid, a half goes up.
/// A coordinate that is too large to have a fraction on the grid is left as it is.
inline Float64 roundToGrid(Float64 value, Float64 grid)
{
    const Float64 scaled = toGridUnits(value, grid);
    if (!(std::abs(scaled) < 0x1p52))
        return value;
    if (grid > 0)
        return std::floor(scaled + 0.5) / grid;
    /// The multiplication can overflow for a number near to the largest one.
    const Float64 rounded = std::floor(scaled + 0.5) * -grid;
    return std::isfinite(rounded) ? rounded : value;
}

inline Point roundToGrid(const Point & point, Float64 grid)
{
    return Point(roundToGrid(point.x, grid), roundToGrid(point.y, grid));
}

}
