#include <Common/Geometry/SegmentIntersection.h>

#include <algorithm>
#include <cmath>

namespace DB::Geo
{

namespace
{

using Result = SegmentIntersectionResult;

/// The order of two points: lexicographic, where coordinates that are equal within the tolerance do not decide.
struct PointOrder
{
    /// The first point is before the second one.
    bool less;
    /// The second point is before the first one.
    bool greater;
    /// The points coincide (as `PointEquals<Cartesian>` tells).
    bool equal;
};

inline PointOrder comparePoints(const Point & a, const Point & b)
{
    if (!Math::equals(a.x, b.x))
        return {a.x < b.x, b.x < a.x, false};
    if (!Math::equals(a.y, b.y))
        return {a.y < b.y, b.y < a.y, false};
    return {false, false, true};
}

/// Twice the signed area of the triangle, and the scale of the tolerance for it.
inline Float64 sideValue(const Point & p1, const Point & p2, const Point & p, Float64 & factor)
{
    const Float64 dx = p2.x - p1.x;
    const Float64 dy = p2.y - p1.y;
    const Float64 dpx = p.x - p1.x;
    const Float64 dpy = p.y - p1.y;

    factor = Math::toleranceFactor(dx, dy, dpx, dpy);
    return dx * dpy - dy * dpx;
}

/// The same as `Side<Cartesian>::apply(s1, s2, p)` for three points none of which coincide, given their orders.
/// The area is calculated from the points in the order that starts with the smallest one (a cyclic permutation),
/// so that it does not depend on which of the points is called the first.
inline int sideOfDistinctPoints(const Point & s1, const Point & s2, const Point & p, bool p_less_s1, bool p_less_s2, bool s1_less_s2)
{
    Float64 factor = 0;
    Float64 value = 0;
    if (p_less_s1)
        value = p_less_s2 ? sideValue(p, s1, s2, factor) : sideValue(s2, p, s1, factor);
    else
        value = s1_less_s2 ? sideValue(s1, s2, p, factor) : sideValue(s2, p, s1, factor);

    return Math::equalsByFactor(value, 0.0, factor) ? 0 : (value > 0 ? 1 : -1);
}

/// The direction part of the result for segments that are not collinear, from the sides of their ends.
void setDirection(Result & result, const int sides[2][2], SegmentRelation how, int how_a, int how_b, int dir_a, int dir_b)
{
    result.how = how;
    result.opposite = false;
    result.how_a = static_cast<Int8>(how_a);
    result.how_b = static_cast<Int8>(how_b);
    result.dir_a = static_cast<Int8>(dir_a);
    result.dir_b = static_cast<Int8>(dir_b);
    result.arrival[0] = static_cast<Int8>(how_a);
    result.arrival[1] = static_cast<Int8>(how_b);
    for (size_t i = 0; i < 2; ++i)
        for (size_t j = 0; j < 2; ++j)
            result.sides[i][j] = static_cast<Int8>(sides[i][j]);
}

/// The direction part of the result for collinear and degenerate segments.
void setDirectionWithoutSides(Result & result, SegmentRelation how, bool opposite)
{
    result.how = how;
    result.opposite = opposite;
    result.how_a = 0;
    result.how_b = 0;
    result.dir_a = 0;
    result.dir_b = 0;
    result.arrival[0] = 0;
    result.arrival[1] = 0;
    for (auto & sides_of_segment : result.sides)
        for (auto & side : sides_of_segment)
            side = 0;
}

void setPoint(Result & result, size_t index, const Point & point, const SegmentRatio & fraction_a, const SegmentRatio & fraction_b)
{
    result.points[index] = point;
    result.fractions_a[index] = fraction_a;
    result.fractions_b[index] = fraction_b;
}

void clearPoint(Result & result, size_t index)
{
    setPoint(result, index, Point(), SegmentRatio(), SegmentRatio());
}

void setOnePoint(Result & result, const Point & point, const SegmentRatio & fraction_a, const SegmentRatio & fraction_b)
{
    result.count = 1;
    setPoint(result, 0, point, fraction_a, fraction_b);
    clearPoint(result, 1);
}

/// How the segments meet when they have exactly one common point, from the sides of the ends
/// (`sides[0]`: of `p1` and `p2` relative to `b`; `sides[1]`: of `q1` and `q2` relative to `a`).
void setDirectionOfCrossing(Result & result, const int sides[2][2])
{
    const bool ra0 = sides[0][0] == 0;
    const bool ra1 = sides[0][1] == 0;
    const bool rb0 = sides[1][0] == 0;
    const bool rb1 = sides[1][1] == 0;

    if (ra0 && rb0)
    {
        /// Both segments start at the common point.
        const int dir = sides[1][1] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::From, -1, -1, -dir, dir);
    }
    else if (ra1 && rb1)
    {
        /// Both segments end at the common point.
        const int dir = sides[1][0] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::Touch, 1, 1, -dir, dir);
    }
    else if (ra1 && rb0)
    {
        /// First `a`, then `b`.
        const int dir = sides[1][1] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::Angle, 1, -1, dir, dir);
    }
    else if (ra0 && rb1)
    {
        /// First `b`, then `a`.
        const int dir = sides[1][0] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::Angle, -1, 1, dir, dir);
    }
    else if (rb0)
    {
        /// `b` starts in the interior of `a`.
        const int dir = sides[1][1] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::Start, 0, -1, -dir, dir);
    }
    else if (ra0)
    {
        /// `a` starts in the interior of `b`.
        const int dir = sides[1][1] == 1 ? -1 : 1;
        setDirection(result, sides, SegmentRelation::Start, -1, 0, dir, -dir);
    }
    else if (rb1)
    {
        /// `b` ends in the interior of `a`.
        const int dir = sides[0][1] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::TouchInterior, 0, 1, dir, dir);
    }
    else if (ra1)
    {
        /// `a` ends in the interior of `b`.
        const int dir = sides[1][1] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::TouchInterior, 1, 0, dir, dir);
    }
    else
    {
        const int dir = sides[1][1] == 1 ? 1 : -1;
        setDirection(result, sides, SegmentRelation::Crosses, -1, -1, -dir, dir);
    }
}

/// The differences of the coordinates of the ends of both segments, and the positions of the intersection point
/// on the lines of the segments (when the segments are not collinear).
struct SegmentsInfo
{
    Float64 dx_a = 0;
    Float64 dy_a = 0;
    Float64 dx_b = 0;
    Float64 dy_b = 0;
    SegmentRatio ra;
    SegmentRatio rb;
};

/// The point is beyond the end `s0` of the segment from `s0` to `s1` (or from `s1` to `s0`) in one of the dimensions.
bool exceedsSideInDimension(Float64 c, Float64 c0, Float64 c1)
{
    return c0 < c1 ? Math::smaller(c, c0) : (c0 > c1 ? Math::larger(c, c0) : false);
}

bool exceedsSideOfSegment(const Point & point, const Point & s0, const Point & s1)
{
    return exceedsSideInDimension(point.x, s0.x, s1.x) || exceedsSideInDimension(point.y, s0.y, s1.y);
}

void assignIfExceeds(Point & point, const Point & s0, const Point & s1)
{
    if (exceedsSideOfSegment(point, s0, s1))
        point = s0;
    else if (exceedsSideOfSegment(point, s1, s0))
        point = s1;
}

Point pointOnSegment(const Point & from, Float64 dx, Float64 dy, const SegmentRatio & ratio)
{
    return Point(from.x + ratio.numerator * dx / ratio.denominator, from.y + ratio.numerator * dy / ratio.denominator);
}

/// The intersection point of segments that are not collinear.
/// It can be calculated from either segment. In theory the results are the same, in practice they differ in the last bits.
/// The segment for which the point is closer to an end is preferred, and of two about equal ones, the longer one.
Point calculatePoint(const SegmentsInfo & info, const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    const Float64 length_a = info.dx_a * info.dx_a + info.dy_a * info.dy_a;
    const Float64 length_b = info.dx_b * info.dx_b + info.dy_b * info.dy_b;

    bool use_a = true;
    const Float64 length_max = std::max(length_a, length_b);
    if (!(length_max <= 0))
    {
        /// The longer the segment, the lower the value.
        const Float64 relative_length_a = 1.0 - length_a / length_max;
        const Float64 relative_length_b = 1.0 - length_b / length_max;
        /// The weights of the closeness to an end and of the length.
        const Float64 edge_weight = 5;
        const Float64 length_weight = 1;
        use_a = edge_weight * info.ra.edgeValue() + length_weight * relative_length_a
            > edge_weight * info.rb.edgeValue() + length_weight * relative_length_b;
    }

    Point point = use_a ? pointOnSegment(p1, info.dx_a, info.dy_a, info.ra) : pointOnSegment(q1, info.dx_b, info.dy_b, info.rb);

    /// For nearly collinear segments the denominators are very small, and the calculated point can get outside
    /// of the segments. Then it is moved to an end of a segment (it does not matter much which one).
    if (info.ra.possiblyCollinear(1.0e-3) && info.rb.possiblyCollinear(1.0e-3))
    {
        assignIfExceeds(point, p1, p2);
        assignIfExceeds(point, q1, q2);
    }

    return point;
}

/// Where the coordinate `ca1` is relative to the interval from `cb1` to `cb2`:
/// 0 - before it, 1 - at its start, 2 - inside, 3 - at its end, 4 - after it.
int positionValue(Float64 ca1, Float64 cb1, Float64 cb2)
{
    return Math::equals(ca1, cb1) ? 1
        : Math::equals(ca1, cb2) ? 3
        : cb1 < cb2 ? (ca1 < cb1 ? 0 : (ca1 > cb2 ? 4 : 2))
        : (ca1 > cb1 ? 0 : (ca1 < cb2 ? 4 : 2));
}

int arrivalFromPositionValue(int position_of_end)
{
    return position_of_end == 2 ? 1 : ((position_of_end == 1 || position_of_end == 3) ? 0 : -1);
}

/// One segment is a point (with the coordinate `d` in the more significant dimension), the other one goes from `s1` to `s2`.
bool relateOneDegenerate(const Point & degenerate_point, Float64 d, Float64 s1, Float64 s2, bool a_degenerate, Result & result)
{
    const SegmentRatio ratio(d - s1, s2 - s1);
    if (!ratio.onSegment())
        return false;

    if (a_degenerate)
        setOnePoint(result, degenerate_point, SegmentRatio::zero(), ratio);
    else
        setOnePoint(result, degenerate_point, ratio, SegmentRatio::zero());
    setDirectionWithoutSides(result, SegmentRelation::Degenerate, false);
    return true;
}

/// Collinear segments, by their coordinates in the more significant dimension: `a` from `oa_1` to `oa_2`, `b` from `ob_1` to `ob_2`.
bool relateCollinear(
    const Point & a1, const Point & a2, const Point & b1, const Point & b2,
    Float64 oa_1, Float64 oa_2, Float64 ob_1, Float64 ob_2, Result & result)
{
    /// The lengths are signed: a negative one means that the segment goes backwards in this dimension.
    const Float64 length_a = oa_2 - oa_1;
    const Float64 length_b = ob_2 - ob_1;

    /// Where the ends of `a` are on `b`, and where the ends of `b` are on `a`.
    SegmentRatio ra_from(oa_1 - ob_1, length_b);
    SegmentRatio ra_to(oa_2 - ob_1, length_b);
    SegmentRatio rb_from(ob_1 - oa_1, length_a);
    SegmentRatio rb_to(ob_2 - oa_1, length_a);

    /// Coinciding ends are detected by the coordinates, not by the ratios.
    const int a1_wrt_b = positionValue(oa_1, ob_1, ob_2);
    const int a2_wrt_b = positionValue(oa_2, ob_1, ob_2);
    const int b1_wrt_a = positionValue(ob_1, oa_1, oa_2);
    const int b2_wrt_a = positionValue(ob_2, oa_1, oa_2);

    /// And then the ratios are made consistent with it.
    if (a1_wrt_b == 1)
    {
        ra_from.assign(0, 1);
        rb_from.assign(0, 1);
    }
    else if (a1_wrt_b == 3)
    {
        ra_from.assign(1, 1);
        rb_to.assign(0, 1);
    }

    if (a2_wrt_b == 1)
    {
        ra_to.assign(0, 1);
        rb_from.assign(1, 1);
    }
    else if (a2_wrt_b == 3)
    {
        ra_to.assign(1, 1);
        rb_to.assign(1, 1);
    }

    if ((a1_wrt_b < 1 && a2_wrt_b < 1) || (a1_wrt_b > 3 && a2_wrt_b > 3))
        return false;

    const bool opposite = Math::sign(length_a) != Math::sign(length_b);

    Detail::setCollinearIntersection(
        result, a1, a2, b1, b2, opposite, a1_wrt_b, a2_wrt_b, b1_wrt_a, b2_wrt_a, ra_from, ra_to, rb_from, rb_to);
    return true;
}

}

namespace Detail
{

void setIntersectionOfPoints(SegmentIntersectionResult & result, const Point & point)
{
    setOnePoint(result, point, SegmentRatio(), SegmentRatio());
    setDirectionWithoutSides(result, SegmentRelation::Degenerate, false);
}

void setIntersectionWithPoint(SegmentIntersectionResult & result, const Point & point, const SegmentRatio & ratio, bool a_is_point)
{
    if (a_is_point)
        setOnePoint(result, point, SegmentRatio::zero(), ratio);
    else
        setOnePoint(result, point, ratio, SegmentRatio::zero());
    setDirectionWithoutSides(result, SegmentRelation::Degenerate, false);
}

void setIntersectionPoint(
    SegmentIntersectionResult & result, const Point & point, const SegmentRatio & ratio_a, const SegmentRatio & ratio_b, const int sides[2][2])
{
    setOnePoint(result, point, ratio_a, ratio_b);
    setDirectionOfCrossing(result, sides);
}

void setCollinearIntersection(
    SegmentIntersectionResult & result,
    const Point & a1, const Point & a2, const Point & b1, const Point & b2, bool opposite,
    int a1_wrt_b, int a2_wrt_b, int b1_wrt_a, int b2_wrt_a,
    const SegmentRatio & ra_from, const SegmentRatio & ra_to, const SegmentRatio & rb_from, const SegmentRatio & rb_to)
{
    /// The intersection points: the ends of a segment that are on the other segment, in the order of `a`.
    size_t index = 0;
    if (a1_wrt_b >= 1 && a1_wrt_b <= 3 && index < 2)
    {
        setPoint(result, index, a1, SegmentRatio::zero(), ra_from);
        ++index;
    }
    /// An end of `b` is taken only if it is strictly inside `a`: otherwise it is an end of `a`, already taken.
    if (b1_wrt_a == 2 && index < 2)
    {
        setPoint(result, index, b1, rb_from, SegmentRatio::zero());
        ++index;
    }
    if (a2_wrt_b >= 1 && a2_wrt_b <= 3 && index < 2)
    {
        setPoint(result, index, a2, SegmentRatio::one(), ra_to);
        ++index;
    }
    if (b2_wrt_a == 2 && index < 2)
    {
        setPoint(result, index, b2, rb_to, SegmentRatio::one());
        ++index;
    }

    /// If both points are ends of `b` and `b` is opposite to `a`, they are swapped to be in the order of `a`.
    if (index == 2 && result.fractions_a[1] < result.fractions_a[0])
    {
        std::swap(result.points[0], result.points[1]);
        std::swap(result.fractions_a[0], result.fractions_a[1]);
        std::swap(result.fractions_b[0], result.fractions_b[1]);
    }

    result.count = static_cast<UInt8>(index);
    for (; index < 2; ++index)
        clearPoint(result, index);

    setDirectionWithoutSides(result, SegmentRelation::Collinear, opposite);
    result.arrival[0] = static_cast<Int8>(arrivalFromPositionValue(a2_wrt_b));
    result.arrival[1] = static_cast<Int8>(arrivalFromPositionValue(b2_wrt_a));

    auto on_end = [](int position) { return position == 1 || position == 3; };
    auto outside = [](int position) { return position == 0 || position == 4; };
    const int a_on_end_count = on_end(a1_wrt_b) + on_end(a2_wrt_b);
    const int b_on_end_count = on_end(b1_wrt_a) + on_end(b2_wrt_a);
    const int a_outside_count = outside(a1_wrt_b) + outside(a2_wrt_b);
    const int b_outside_count = outside(b1_wrt_a) + outside(b2_wrt_a);

    if (a_on_end_count == 1 && b_on_end_count == 1 && a_outside_count == 1 && b_outside_count == 1)
    {
        /// The segments only touch at their ends: one continues the other, or they go apart, or towards each other.
        if (!opposite)
            result.how = SegmentRelation::Angle;
        else
            result.how = result.arrival[0] == 0 ? SegmentRelation::Touch : SegmentRelation::From;
    }
    else if (a_on_end_count == 2 && b_on_end_count == 2)
        result.how = SegmentRelation::Equal;
}

}

bool SegmentIntersection<Cartesian>::relatePoints(const Point & p1, const Point & q2, Result & result)
{
    if (!PointEquals<Cartesian>::apply(p1, q2))
        return false;

    setOnePoint(result, p1, SegmentRatio(), SegmentRatio());
    setDirectionWithoutSides(result, SegmentRelation::Degenerate, false);
    return true;
}

bool SegmentIntersection<Cartesian>::relate(
    const Point & p1, const Point & p2, const Point & q1, const Point & q2, bool p_is_point, bool q_is_point, Result & result)
{
    /// The sides of the four ends relative to the other segment are the values of `Side<Cartesian>::apply`.
    /// They are calculated here from the pairwise orders of the four points, each of which several of the sides need.
    const PointOrder order_q = comparePoints(q1, q2);
    const PointOrder order_11 = comparePoints(p1, q1);
    const PointOrder order_12 = comparePoints(p1, q2);
    const PointOrder order_21 = comparePoints(p2, q1);
    const PointOrder order_22 = comparePoints(p2, q2);

    int sides[2][2] = {{0, 0}, {0, 0}};

    if (!q_is_point)
    {
        if (!order_11.equal && !order_12.equal)
            sides[0][0] = sideOfDistinctPoints(q1, q2, p1, order_11.less, order_12.less, order_q.less);
        if (!order_21.equal && !order_22.equal)
            sides[0][1] = sideOfDistinctPoints(q1, q2, p2, order_21.less, order_22.less, order_q.less);
    }
    /// Both ends of `a` are on the same side of `b`.
    if (sides[0][0] * sides[0][1] == 1)
        return false;

    if (!p_is_point)
    {
        const PointOrder order_p = comparePoints(p1, p2);
        if (!order_11.equal && !order_21.equal)
            sides[1][0] = sideOfDistinctPoints(p1, p2, q1, order_11.greater, order_21.greater, order_p.less);
        if (!order_12.equal && !order_22.equal)
            sides[1][1] = sideOfDistinctPoints(p1, p2, q2, order_12.greater, order_22.greater, order_p.less);
    }
    if (sides[1][0] * sides[1][1] == 1)
        return false;

    bool collinear = sides[0][0] == 0 && sides[0][1] == 0 && sides[1][0] == 0 && sides[1][1] == 0;

    SegmentsInfo info;
    info.dx_a = p2.x - p1.x;
    info.dx_b = q2.x - q1.x;
    info.dy_a = p2.y - p1.y;
    info.dy_b = q2.y - q1.y;

    if (!collinear)
    {
        /// Cramer's rule: the intersection point is at `p1 + r * (dx_a, dy_a)`, where `r = numerator_a / denominator_a`,
        /// and the same for `b`. The divisions are postponed: the fractions are kept as they are.
        const Float64 wx_a = p1.x - q1.x;
        const Float64 wy_a = p1.y - q1.y;
        const Float64 numerator_a = info.dx_b * wy_a - info.dy_b * wx_a;
        const Float64 denominator_a = info.dx_a * info.dy_b - info.dy_a * info.dx_b;

        const Float64 wx_b = q1.x - p1.x;
        const Float64 wy_b = q1.y - p1.y;
        const Float64 numerator_b = info.dx_a * wy_b - info.dy_a * wx_b;
        const Float64 denominator_b = info.dx_b * info.dy_a - info.dy_b * info.dx_a;

        const Float64 factor = Math::toleranceFactor(info.dx_a, info.dy_a, info.dx_b, info.dy_b);
        if (Math::equalsByFactor(denominator_a, 0.0, factor) || Math::equalsByFactor(denominator_b, 0.0, factor))
        {
            /// The sides say that the segments are not collinear, but they are too close to it
            /// to calculate the intersection point.
            sides[0][0] = 0;
            sides[0][1] = 0;
            sides[1][0] = 0;
            sides[1][1] = 0;
            collinear = true;
        }
        else
        {
            info.ra.assign(numerator_a, denominator_a);
            info.rb.assign(numerator_b, denominator_b);
        }
    }

    if (collinear)
    {
        /// Collinear segments are compared by their coordinates in the dimension where they are longer.
        const Float64 abs_dx_a = std::fabs(info.dx_a);
        const Float64 abs_dy_a = std::fabs(info.dy_a);
        const Float64 abs_dx_b = std::fabs(info.dx_b);
        const Float64 abs_dy_b = std::fabs(info.dy_b);

        bool use_x = false;
        bool significant = true;
        if (p_is_point)
            use_x = abs_dx_b >= abs_dy_b;
        else if (q_is_point)
            use_x = abs_dx_a >= abs_dy_a;
        else
        {
            const Float64 min_dx = std::min(abs_dx_a, abs_dx_b);
            const Float64 min_dy = std::min(abs_dy_a, abs_dy_b);
            if (min_dx == min_dy)
            {
                use_x = true;
                significant = min_dx > 0;
            }
            else
                use_x = min_dx > min_dy;
        }

        if (significant)
        {
            const Float64 oa_1 = use_x ? p1.x : p1.y;
            const Float64 oa_2 = use_x ? p2.x : p2.y;
            const Float64 ob_1 = use_x ? q1.x : q1.y;
            const Float64 ob_2 = use_x ? q2.x : q2.y;

            if (p_is_point)
                return relateOneDegenerate(p1, oa_1, ob_1, ob_2, true, result);
            if (q_is_point)
                return relateOneDegenerate(q1, ob_1, oa_1, oa_2, false, result);
            return relateCollinear(p1, p2, q1, q2, oa_1, oa_2, ob_1, ob_2, result);
        }
    }

    if (order_11.equal || order_12.equal)
        setOnePoint(result, p1, info.ra, info.rb);
    else if (order_21.equal || order_22.equal)
        setOnePoint(result, p2, info.ra, info.rb);
    else
        setOnePoint(result, calculatePoint(info, p1, p2, q1, q2), info.ra, info.rb);

    setDirectionOfCrossing(result, sides);
    return true;
}

}
