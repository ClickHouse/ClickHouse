#pragma once

#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/Types.h>

#include <cmath>

/** The in-circle predicates of the plane: an exact one with adaptive precision and a filtered one.
  *
  * `inCircleExact(a, b, c, p)` is the sign of the determinant
  *
  *     | ax - px   ay - py   (ax - px)^2 + (ay - py)^2 |
  *     | bx - px   by - py   (bx - px)^2 + (by - py)^2 |
  *     | cx - px   cy - py   (cx - px)^2 + (cy - py)^2 |
  *
  * which is positive if `p` is inside the circle through `a`, `b`, `c` when they are counterclockwise (and negative
  * if they are clockwise), and zero if the four points are on one circle or on one line.
  *
  * The method is the one of J. R. Shewchuk, "Adaptive Precision Floating-Point Arithmetic and Fast Robust Geometric
  * Predicates" (1997): the determinant is calculated in floating point with a bound of its rounding error; if its sign
  * is not certain, it is calculated exactly from the rounded differences of the coordinates (which is the answer
  * if the differences are exact, as they are for integer coordinates), then corrected by the rounding errors of the
  * differences, and at last calculated exactly as a sum of non-overlapping `Float64` components.
  *
  * The corners of a rectangle with sides parallel to the axes are on one circle whatever their coordinates are.
  * It is the most frequent case of an exact zero in real data (grids), and the only one that always needs the last,
  * slow stage when the coordinates are decimal fractions, so it is recognized first.
  *
  * The arithmetic is exact while nothing overflows or underflows (see `isInExactRange`: here the products have
  * the fourth degree, so the range of magnitudes is about 1e-70 .. 1e70). `a * b + c` must not be contracted.
  *
  * `inCircleCertain(a, b, c, p)` is the first stage alone: it is true if the determinant calculated in floating point
  * is greater than the bound of its rounding error, that is, if `p` is inside the circle whatever the rounding was.
  * It is never true when the exact sign is not positive, it needs no exact arithmetic, and it is false for the points
  * that are on one circle or are nearer to it than the rounding noise. The improvement of a triangulation of a polygon
  * uses it, because that is how PostGIS behaves there (see `PolygonTriangulation.cpp`).
  */

namespace DB::Geo
{

namespace InCircleDetail
{

/// The product of the expansion `e` of `n` components and the number `b`, without the components that are zero:
/// from 1 to `2 * n` components.
inline int scaleExpansion(const Float64 * e, int n, Float64 b, Float64 * h)
{
    Float64 q = 0;
    Float64 low = 0;
    Expansion::twoProduct(e[0], b, q, low);
    int size = 0;
    if (low != 0.0)
        h[size++] = low;
    for (int i = 1; i < n; ++i)
    {
        Float64 product = 0;
        Float64 product_tail = 0;
        Expansion::twoProduct(e[i], b, product, product_tail);
        Float64 sum = 0;
        Expansion::twoSum(q, product_tail, sum, low);
        if (low != 0.0)
            h[size++] = low;
        Expansion::fastTwoSum(product, sum, q, low);
        if (low != 0.0)
            h[size++] = low;
    }
    if (q != 0.0 || size == 0)
        h[size++] = q;
    return size;
}

/// The product of two expansions: up to `2 * m * n` components in `h`. `term` must have room for `2 * m` components
/// and `other` for `2 * m * n`. `h` and `other` are used in turns; the result is returned in `h`.
inline int expansionProduct(const Float64 * e, int m, const Float64 * f, int n, Float64 * h, Float64 * term, Float64 * other)
{
    Float64 * current = h;
    Float64 * next = other;
    int size = scaleExpansion(e, m, f[0], current);
    for (int i = 1; i < n; ++i)
    {
        const int term_size = scaleExpansion(e, m, f[i], term);
        size = Expansion::fastExpansionSum(current, size, term, term_size, next);
        std::swap(current, next);
    }
    if (current != h)
        for (int i = 0; i < size; ++i)
            h[i] = current[i];
    return size;
}

/// A difference of two coordinates with its rounding error as an expansion of one or two components.
inline int differenceExpansion(Float64 head, Float64 tail, Float64 * h)
{
    if (tail == 0.0)
    {
        h[0] = head;
        return 1;
    }
    h[0] = tail;
    h[1] = head;
    return 2;
}

/// `x1 * y2 - x2 * y1` of four differences given as expansions: up to 16 components.
inline int crossExpansion(
    const Float64 * x1, int x1_size, const Float64 * y2, int y2_size, const Float64 * x2, int x2_size, const Float64 * y1, int y1_size,
    Float64 * h)
{
    Float64 term[4];
    Float64 other[8];
    Float64 left[8];
    Float64 right[8];
    const int left_size = expansionProduct(x1, x1_size, y2, y2_size, left, term, other);
    int right_size = expansionProduct(x2, x2_size, y1, y1_size, right, term, other);
    for (int i = 0; i < right_size; ++i)
        right[i] = -right[i];
    return Expansion::fastExpansionSum(left, left_size, right, right_size, h);
}

/// `x * x + y * y`: up to 16 components.
inline int liftExpansion(const Float64 * x, int x_size, const Float64 * y, int y_size, Float64 * h)
{
    Float64 term[4];
    Float64 other[8];
    Float64 left[8];
    Float64 right[8];
    const int left_size = expansionProduct(x, x_size, x, x_size, left, term, other);
    const int right_size = expansionProduct(y, y_size, y, y_size, right, term, other);
    return Expansion::fastExpansionSum(left, left_size, right, right_size, h);
}

inline Float64 estimate(const Float64 * e, int n)
{
    Float64 sum = e[0];
    for (int i = 1; i < n; ++i)
        sum += e[i];
    return sum;
}

/// `(dx * dx + dy * dy) * cross`, where `cross` is an expansion of four components: up to 32 components.
inline int liftedTerm(const Float64 * cross, Float64 dx, Float64 dy, Float64 * h)
{
    Float64 x_cross[8];
    Float64 xx_cross[16];
    Float64 y_cross[8];
    Float64 yy_cross[16];
    const int x_size = scaleExpansion(cross, 4, dx, x_cross);
    const int xx_size = scaleExpansion(x_cross, x_size, dx, xx_cross);
    const int y_size = scaleExpansion(cross, 4, dy, y_cross);
    const int yy_size = scaleExpansion(y_cross, y_size, dy, yy_cross);
    return Expansion::fastExpansionSum(xx_cross, xx_size, yy_cross, yy_size, h);
}

/// The four points are the corners of a rectangle with sides parallel to the axes, where `p` is opposite to `q`.
inline bool isAxisParallelRectangle(const Point & p, const Point & q, const Point & r, const Point & s)
{
    return p.x != q.x && p.y != q.y
        && ((r.x == p.x && r.y == q.y && s.x == q.x && s.y == p.y) || (s.x == p.x && s.y == q.y && r.x == q.x && r.y == p.y));
}

/// The stages after the first one. Returns a number with the sign of the determinant.
inline Float64 inCircleAdaptive(const Point & a, const Point & b, const Point & c, const Point & p, Float64 permanent)
{
    constexpr Float64 epsilon = 0x1p-53;
    constexpr Float64 result_bound = (3.0 + 8.0 * epsilon) * epsilon;
    constexpr Float64 b_bound = (4.0 + 48.0 * epsilon) * epsilon;
    constexpr Float64 c_bound = (44.0 + 576.0 * epsilon) * epsilon * epsilon;

    if (isAxisParallelRectangle(p, a, b, c) || isAxisParallelRectangle(p, b, a, c) || isAxisParallelRectangle(p, c, a, b))
        return 0;

    const Float64 adx = a.x - p.x;
    const Float64 ady = a.y - p.y;
    const Float64 bdx = b.x - p.x;
    const Float64 bdy = b.y - p.y;
    const Float64 cdx = c.x - p.x;
    const Float64 cdy = c.y - p.y;

    /// The exact value of the determinant of the rounded differences.
    auto cross = [](Float64 x1, Float64 y2, Float64 x2, Float64 y1, Float64 * h)
    {
        Float64 left = 0;
        Float64 left_tail = 0;
        Float64 right = 0;
        Float64 right_tail = 0;
        Expansion::twoProduct(x1, y2, left, left_tail);
        Expansion::twoProduct(x2, y1, right, right_tail);
        Expansion::twoTwoDiff(left, left_tail, right, right_tail, h);
    };

    Float64 bc[4];
    Float64 ca[4];
    Float64 ab[4];
    cross(bdx, cdy, cdx, bdy, bc);
    cross(cdx, ady, adx, cdy, ca);
    cross(adx, bdy, bdx, ady, ab);

    Float64 a_det[32];
    Float64 b_det[32];
    Float64 c_det[32];
    const int a_size = liftedTerm(bc, adx, ady, a_det);
    const int b_size = liftedTerm(ca, bdx, bdy, b_det);
    const int c_size = liftedTerm(ab, cdx, cdy, c_det);

    Float64 ab_det[64];
    Float64 rounded[96];
    const int ab_size = Expansion::fastExpansionSum(a_det, a_size, b_det, b_size, ab_det);
    const int rounded_size = Expansion::fastExpansionSum(ab_det, ab_size, c_det, c_size, rounded);

    Float64 det = estimate(rounded, rounded_size);
    Float64 bound = b_bound * permanent;
    if (det >= bound || -det >= bound)
        return det;

    /// What the differences of coordinates lost by rounding.
    const Float64 adx_tail = Expansion::twoDiffTail(a.x, p.x, adx);
    const Float64 ady_tail = Expansion::twoDiffTail(a.y, p.y, ady);
    const Float64 bdx_tail = Expansion::twoDiffTail(b.x, p.x, bdx);
    const Float64 bdy_tail = Expansion::twoDiffTail(b.y, p.y, bdy);
    const Float64 cdx_tail = Expansion::twoDiffTail(c.x, p.x, cdx);
    const Float64 cdy_tail = Expansion::twoDiffTail(c.y, p.y, cdy);
    if (adx_tail == 0.0 && ady_tail == 0.0 && bdx_tail == 0.0 && bdy_tail == 0.0 && cdx_tail == 0.0 && cdy_tail == 0.0)
        return rounded[rounded_size - 1];

    /// A correction by the terms of the first order in the rounding errors, calculated in floating point.
    bound = c_bound * permanent + result_bound * std::abs(det);
    det += ((adx * adx + ady * ady) * ((bdx * cdy_tail + cdy * bdx_tail) - (bdy * cdx_tail + cdx * bdy_tail))
            + 2.0 * (adx * adx_tail + ady * ady_tail) * (bdx * cdy - bdy * cdx))
        + ((bdx * bdx + bdy * bdy) * ((cdx * ady_tail + ady * cdx_tail) - (cdy * adx_tail + adx * cdy_tail))
            + 2.0 * (bdx * bdx_tail + bdy * bdy_tail) * (cdx * ady - cdy * adx))
        + ((cdx * cdx + cdy * cdy) * ((adx * bdy_tail + bdy * adx_tail) - (ady * bdx_tail + bdx * ady_tail))
            + 2.0 * (cdx * cdx_tail + cdy * cdy_tail) * (adx * bdy - ady * bdx));
    if (det >= bound || -det >= bound)
        return det;

    /// The exact value: every difference is an expansion of two components.
    Float64 ax[2];
    Float64 ay[2];
    Float64 bx[2];
    Float64 by[2];
    Float64 cx[2];
    Float64 cy[2];
    const int ax_size = differenceExpansion(adx, adx_tail, ax);
    const int ay_size = differenceExpansion(ady, ady_tail, ay);
    const int bx_size = differenceExpansion(bdx, bdx_tail, bx);
    const int by_size = differenceExpansion(bdy, bdy_tail, by);
    const int cx_size = differenceExpansion(cdx, cdx_tail, cx);
    const int cy_size = differenceExpansion(cdy, cdy_tail, cy);

    Float64 cross_exact[16];
    Float64 lift[16];
    Float64 term[32];
    Float64 other[512];
    Float64 a_exact[512];
    Float64 b_exact[512];
    Float64 c_exact[512];

    int cross_size = crossExpansion(bx, bx_size, cy, cy_size, cx, cx_size, by, by_size, cross_exact);
    int lift_size = liftExpansion(ax, ax_size, ay, ay_size, lift);
    const int a_exact_size = expansionProduct(lift, lift_size, cross_exact, cross_size, a_exact, term, other);

    cross_size = crossExpansion(cx, cx_size, ay, ay_size, ax, ax_size, cy, cy_size, cross_exact);
    lift_size = liftExpansion(bx, bx_size, by, by_size, lift);
    const int b_exact_size = expansionProduct(lift, lift_size, cross_exact, cross_size, b_exact, term, other);

    cross_size = crossExpansion(ax, ax_size, by, by_size, bx, bx_size, ay, ay_size, cross_exact);
    lift_size = liftExpansion(cx, cx_size, cy, cy_size, lift);
    const int c_exact_size = expansionProduct(lift, lift_size, cross_exact, cross_size, c_exact, term, other);

    Float64 ab_exact[1024];
    Float64 exact[1536];
    const int ab_exact_size = Expansion::fastExpansionSum(a_exact, a_exact_size, b_exact, b_exact_size, ab_exact);
    const int exact_size = Expansion::fastExpansionSum(ab_exact, ab_exact_size, c_exact, c_exact_size, exact);

    /// The component of the largest magnitude has the sign of the sum.
    return exact[exact_size - 1];
}

/// The bound of the rounding error of `determinant` relative to its `permanent` (the first stage of the method).
constexpr Float64 determinant_error_bound = (10.0 + 96.0 * 0x1p-53) * 0x1p-53;

/// The determinant calculated in floating point, and the same sum with the absolute values of its terms, to which
/// the rounding error is proportional.
inline void determinant(const Point & a, const Point & b, const Point & c, const Point & p, Float64 & det, Float64 & permanent)
{
    const Float64 adx = a.x - p.x;
    const Float64 ady = a.y - p.y;
    const Float64 bdx = b.x - p.x;
    const Float64 bdy = b.y - p.y;
    const Float64 cdx = c.x - p.x;
    const Float64 cdy = c.y - p.y;

    const Float64 bdx_cdy = bdx * cdy;
    const Float64 cdx_bdy = cdx * bdy;
    const Float64 a_lift = adx * adx + ady * ady;

    const Float64 cdx_ady = cdx * ady;
    const Float64 adx_cdy = adx * cdy;
    const Float64 b_lift = bdx * bdx + bdy * bdy;

    const Float64 adx_bdy = adx * bdy;
    const Float64 bdx_ady = bdx * ady;
    const Float64 c_lift = cdx * cdx + cdy * cdy;

    det = a_lift * (bdx_cdy - cdx_bdy) + b_lift * (cdx_ady - adx_cdy) + c_lift * (adx_bdy - bdx_ady);
    permanent = (std::abs(bdx_cdy) + std::abs(cdx_bdy)) * a_lift + (std::abs(cdx_ady) + std::abs(adx_cdy)) * b_lift
        + (std::abs(adx_bdy) + std::abs(bdx_ady)) * c_lift;
}

}

/// The sign of the in-circle determinant: 1 if `p` is inside the circle through `a`, `b`, `c` given counterclockwise
/// (or outside of it if they are clockwise), -1 the other way round, 0 if the four points are on one circle or one line.
/// If the determinant is NaN (the coordinates are not finite or the products overflow), the result is 0.
inline int inCircleExact(const Point & a, const Point & b, const Point & c, const Point & p)
{
    Float64 det = 0;
    Float64 permanent = 0;
    InCircleDetail::determinant(a, b, c, p, det, permanent);
    const Float64 bound = InCircleDetail::determinant_error_bound * permanent;

    if (!(det > bound || -det > bound)) [[unlikely]]
    {
        if (!std::isfinite(permanent))
            return 0;
        det = InCircleDetail::inCircleAdaptive(a, b, c, p, permanent);
    }

    return (det > 0) - (det < 0);
}

/// `p` is inside the circle through `a`, `b`, `c` given counterclockwise, and further from it than the rounding error
/// of the calculation in floating point can be. False if the determinant is NaN or infinite.
inline bool inCircleCertain(const Point & a, const Point & b, const Point & c, const Point & p)
{
    Float64 det = 0;
    Float64 permanent = 0;
    InCircleDetail::determinant(a, b, c, p, det, permanent);
    return det > InCircleDetail::determinant_error_bound * permanent;
}

}
