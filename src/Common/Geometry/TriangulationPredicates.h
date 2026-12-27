#pragma once

#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/Types.h>

#include <cmath>
#include <limits>

/** The predicates and the constructions of the triangulations: the in-circle test, exact (`inCircleSign`) and filtered
  * (`inCircleCertain`), the circumcentre of a triangle and the point where two lines cross.
  *
  * JTS evaluates the in-circle determinant in floating point, and the results of PostGIS for points of one circle show
  * that GEOS is not exact either. Here the sign is exact, so that the triangulation of points that lie on one circle
  * (a grid) is the same on every platform and the algorithm never sees an inconsistent answer: the determinant is calculated in
  * `Float64` with a bound of its rounding error (the first stage of `incircle` from J. R. Shewchuk, "Adaptive Precision
  * Floating-Point Arithmetic and Fast Robust Geometric Predicates"), and if its sign is not certain, exactly,
  * as an expansion (see `Predicates.h`).
  *
  * The exact stage is exact unless a product overflows or underflows (coordinates whose differences are above 1e75
  * or below 1e-75 in magnitude); then the answer is still deterministic.
  */

namespace DB::Geo::Detail
{

/// The expansion `e` of `n` components multiplied by `b`, without the components that are zero: up to `2 * n` components.
inline int scaleExpansion(const Float64 * e, int n, Float64 b, Float64 * h)
{
    Float64 q = 0;
    Float64 tail = 0;
    Expansion::twoProduct(e[0], b, q, tail);
    int count = 0;
    if (tail != 0.0)
    {
        h[count] = tail;
        ++count;
    }
    for (int i = 1; i < n; ++i)
    {
        Float64 product = 0;
        Float64 product_tail = 0;
        Float64 sum = 0;
        Expansion::twoProduct(e[i], b, product, product_tail);
        Expansion::twoSum(q, product_tail, sum, tail);
        if (tail != 0.0)
        {
            h[count] = tail;
            ++count;
        }
        Expansion::fastTwoSum(product, sum, q, tail);
        if (tail != 0.0)
        {
            h[count] = tail;
            ++count;
        }
    }
    if (q != 0.0 || count == 0)
    {
        h[count] = q;
        ++count;
    }
    return count;
}

/// The product of the expansions `e` (up to `max_n` components) and `f`: up to `2 * n * m` components.
/// `scratch` and `h` have room for `2 * n * m` components each, and `partial` for `2 * n`.
inline int multiplyExpansions(const Float64 * e, int n, const Float64 * f, int m, Float64 * partial, Float64 * scratch, Float64 * h)
{
    /// The sum is accumulated alternately in `h` and `scratch`, so that it ends in `h`.
    Float64 * current = (m % 2 == 1) ? h : scratch;
    Float64 * other = (m % 2 == 1) ? scratch : h;
    int count = scaleExpansion(e, n, f[0], current);
    for (int j = 1; j < m; ++j)
    {
        const int partial_count = scaleExpansion(e, n, f[j], partial);
        count = Expansion::fastExpansionSum(current, count, partial, partial_count, other);
        std::swap(current, other);
    }
    return count;
}

/// `a - b` exactly, as an expansion of one or two components.
inline int exactDifference(Float64 a, Float64 b, Float64 * h)
{
    Float64 difference = 0;
    Float64 tail = 0;
    Expansion::twoDiff(a, b, difference, tail);
    if (tail == 0.0)
    {
        h[0] = difference;
        return 1;
    }
    h[0] = tail;
    h[1] = difference;
    return 2;
}

/// `x1 * y2 - y1 * x2` of expansions of up to two components: up to 16 components.
inline int exactCross(
    const Float64 * x1, int x1_n, const Float64 * y1, int y1_n, const Float64 * x2, int x2_n, const Float64 * y2, int y2_n, Float64 * h)
{
    Float64 partial[4];
    Float64 scratch[8];
    Float64 left[8];
    Float64 right[8];
    const int left_n = multiplyExpansions(x1, x1_n, y2, y2_n, partial, scratch, left);
    int right_n = multiplyExpansions(y1, y1_n, x2, x2_n, partial, scratch, right);
    for (int i = 0; i < right_n; ++i)
        right[i] = -right[i];
    return Expansion::fastExpansionSum(left, left_n, right, right_n, h);
}

/// `x * x + y * y` of expansions of up to two components: up to 16 components.
inline int exactSquaredLength(const Float64 * x, int x_n, const Float64 * y, int y_n, Float64 * h)
{
    Float64 partial[4];
    Float64 scratch[8];
    Float64 left[8];
    Float64 right[8];
    const int left_n = multiplyExpansions(x, x_n, x, x_n, partial, scratch, left);
    const int right_n = multiplyExpansions(y, y_n, y, y_n, partial, scratch, right);
    return Expansion::fastExpansionSum(left, left_n, right, right_n, h);
}

/// The sign of the in-circle determinant of `inCircle`, calculated exactly.
inline int inCircleSignExact(const Point & a, const Point & b, const Point & c, const Point & p)
{
    Float64 adx[2];
    Float64 ady[2];
    Float64 bdx[2];
    Float64 bdy[2];
    Float64 cdx[2];
    Float64 cdy[2];
    const int adx_n = exactDifference(a.x, p.x, adx);
    const int ady_n = exactDifference(a.y, p.y, ady);
    const int bdx_n = exactDifference(b.x, p.x, bdx);
    const int bdy_n = exactDifference(b.y, p.y, bdy);
    const int cdx_n = exactDifference(c.x, p.x, cdx);
    const int cdy_n = exactDifference(c.y, p.y, cdy);

    Float64 det[16];
    Float64 lift[16];
    Float64 partial[32];
    /// The terms are heavy, so they are not on the stack of every call of the cheap stage: this function is not inlined into it.
    Float64 scratch[512];
    Float64 term_a[512];
    Float64 term_b[512];
    Float64 term_c[512];

    int det_n = exactCross(bdx, bdx_n, bdy, bdy_n, cdx, cdx_n, cdy, cdy_n, det);
    int lift_n = exactSquaredLength(adx, adx_n, ady, ady_n, lift);
    const int term_a_n = multiplyExpansions(det, det_n, lift, lift_n, partial, scratch, term_a);

    det_n = exactCross(cdx, cdx_n, cdy, cdy_n, adx, adx_n, ady, ady_n, det);
    lift_n = exactSquaredLength(bdx, bdx_n, bdy, bdy_n, lift);
    const int term_b_n = multiplyExpansions(det, det_n, lift, lift_n, partial, scratch, term_b);

    det_n = exactCross(adx, adx_n, ady, ady_n, bdx, bdx_n, bdy, bdy_n, det);
    lift_n = exactSquaredLength(cdx, cdx_n, cdy, cdy_n, lift);
    const int term_c_n = multiplyExpansions(det, det_n, lift, lift_n, partial, scratch, term_c);

    Float64 sum_ab[1024];
    const int sum_ab_n = Expansion::fastExpansionSum(term_a, term_a_n, term_b, term_b_n, sum_ab);
    Float64 sum[1536];
    const int sum_n = Expansion::fastExpansionSum(sum_ab, sum_ab_n, term_c, term_c_n, sum);

    /// The component of the largest magnitude has the sign of the sum.
    const Float64 top = sum[sum_n - 1];
    return (top > 0) - (top < 0);
}

/// The in-circle determinant of `inCircleSign` calculated in floating point, and the bound of its rounding error
/// (the first stage of `incircle` from the paper): the sign of `det` is certain if its magnitude is above the bound.
inline void inCircleDeterminant(const Point & a, const Point & b, const Point & c, const Point & p, Float64 & det, Float64 & error_bound)
{
    const Float64 adx = a.x - p.x;
    const Float64 ady = a.y - p.y;
    const Float64 bdx = b.x - p.x;
    const Float64 bdy = b.y - p.y;
    const Float64 cdx = c.x - p.x;
    const Float64 cdy = c.y - p.y;

    const Float64 bdxcdy = bdx * cdy;
    const Float64 cdxbdy = cdx * bdy;
    const Float64 alift = adx * adx + ady * ady;

    const Float64 cdxady = cdx * ady;
    const Float64 adxcdy = adx * cdy;
    const Float64 blift = bdx * bdx + bdy * bdy;

    const Float64 adxbdy = adx * bdy;
    const Float64 bdxady = bdx * ady;
    const Float64 clift = cdx * cdx + cdy * cdy;

    det = alift * (bdxcdy - cdxbdy) + blift * (cdxady - adxcdy) + clift * (adxbdy - bdxady);

    const Float64 permanent
        = (std::abs(bdxcdy) + std::abs(cdxbdy)) * alift + (std::abs(cdxady) + std::abs(adxcdy)) * blift
        + (std::abs(adxbdy) + std::abs(bdxady)) * clift;

    /// The bound from the paper, where its epsilon is half of the one of `std::numeric_limits`.
    constexpr Float64 half_epsilon = std::numeric_limits<Float64>::epsilon() / 2;
    constexpr Float64 error_bound_factor = (10.0 + 96.0 * half_epsilon) * half_epsilon;
    error_bound = error_bound_factor * permanent;
}

/// The sign of the determinant that tells where `p` is relative to the circle through `a`, `b`, `c`:
/// if the triangle `a`, `b`, `c` is counterclockwise, 1 means inside the circle, -1 outside, 0 on the circle
/// (for a clockwise triangle the signs are the opposite; 0 also if the three points are on one line together with `p`).
inline int inCircleSign(const Point & a, const Point & b, const Point & c, const Point & p)
{
    Float64 det = 0;
    Float64 error_bound = 0;
    inCircleDeterminant(a, b, c, p, det, error_bound);
    if (det > error_bound)
        return 1;
    if (-det > error_bound)
        return -1;
    /// For four points of one circle with short coordinates (a grid) the exact stage is cheap: the expansions
    /// are of one component. A test whether `det` is exact as it is was measured not to be faster.
    return inCircleSignExact(a, b, c, p);
}

/// `p` is inside the circle through `a`, `b`, `c` given counterclockwise, and further from it than the rounding error
/// of the calculation in floating point can be: the first stage of `inCircleSign` alone. It is never true when
/// the exact sign is not positive, it needs no exact arithmetic, and it is false for the points that are on one circle
/// or are nearer to it than the rounding noise, and if the determinant is NaN or infinite.
/// The improvement of a triangulation of a polygon uses it (see `PolygonTriangulation.cpp`).
inline bool inCircleCertain(const Point & a, const Point & b, const Point & c, const Point & p)
{
    Float64 det = 0;
    Float64 error_bound = 0;
    inCircleDeterminant(a, b, c, p, det, error_bound);
    return det > error_bound;
}


/// A number as the sum of two doubles ("double-double"), with the operations of the class `DD` of JTS, which are
/// the ones of the library DDFUN of D. Bailey. They are repeated here operation by operation, in the same order,
/// so that the rounding errors are the same and the Voronoi vertices come out with the same last bits as in GEOS.
struct DoubleDouble
{
    Float64 hi = 0;
    Float64 lo = 0;

    DoubleDouble() = default;
    explicit DoubleDouble(Float64 value) : hi(value) {}

    [[nodiscard]] Float64 value() const { return hi + lo; }

    /// `DD.selfAdd(double)`.
    DoubleDouble & add(Float64 y)
    {
        const Float64 sum = hi + y;
        const Float64 e = sum - hi;
        Float64 s = sum - e;
        s = (y - e) + (hi - s);
        const Float64 f = s + lo;
        const Float64 high = sum + f;
        const Float64 low = f + (sum - high);
        hi = high + low;
        lo = low + (high - hi);
        return *this;
    }

    /// `DD.selfAdd(double, double)`.
    DoubleDouble & add(Float64 y_hi, Float64 y_lo)
    {
        const Float64 sum_hi = hi + y_hi;
        const Float64 sum_lo = lo + y_lo;
        Float64 e = sum_hi - hi;
        const Float64 f = sum_lo - lo;
        Float64 s = sum_hi - e;
        Float64 t = sum_lo - f;
        s = (y_hi - e) + (hi - s);
        t = (y_lo - f) + (lo - t);
        e = s + sum_lo;
        const Float64 high = sum_hi + e;
        const Float64 low = e + (sum_hi - high);
        e = t + low;
        hi = high + e;
        lo = e + (high - hi);
        return *this;
    }

    DoubleDouble & add(const DoubleDouble & y) { return add(y.hi, y.lo); }
    DoubleDouble & subtract(const DoubleDouble & y) { return add(-y.hi, -y.lo); }

    /// `DD.selfMultiply(double, double)`.
    DoubleDouble & multiply(Float64 y_hi, Float64 y_lo)
    {
        static constexpr Float64 split = 134217729.0; /// 2^27 + 1
        Float64 product = split * hi;
        Float64 x_high = product - hi;
        Float64 c = split * y_hi;
        x_high = product - x_high;
        const Float64 x_low = hi - x_high;
        Float64 y_high = c - y_hi;
        product = hi * y_hi;
        y_high = c - y_high;
        const Float64 y_low = y_hi - y_high;
        c = ((((x_high * y_high - product) + x_high * y_low) + x_low * y_high) + x_low * y_low) + (hi * y_lo + lo * y_hi);
        const Float64 z_hi = product + c;
        x_high = product - z_hi;
        lo = c + x_high;
        hi = z_hi;
        return *this;
    }

    DoubleDouble & multiply(const DoubleDouble & y) { return multiply(y.hi, y.lo); }

    /// `DD.selfDivide(double, double)`.
    DoubleDouble & divide(const DoubleDouble & y)
    {
        static constexpr Float64 split = 134217729.0;
        const Float64 quotient = hi / y.hi;
        Float64 c = split * quotient;
        Float64 q_high = c - quotient;
        Float64 u = split * y.hi;
        q_high = c - q_high;
        const Float64 q_low = quotient - q_high;
        Float64 y_high = u - y.hi;
        const Float64 product = quotient * y.hi;
        y_high = u - y_high;
        const Float64 y_low = y.hi - y_high;
        u = (((q_high * y_high - product) + q_high * y_low) + q_low * y_high) + q_low * y_low;
        c = ((((hi - product) - u) + lo) - quotient * y.lo) / y.hi;
        u = quotient + c;
        hi = u;
        lo = (quotient - u) + c;
        return *this;
    }

    /// `x1 * y2 - y1 * x2`, as `DD.determinant`.
    static DoubleDouble determinant(const DoubleDouble & x1, const DoubleDouble & y1, const DoubleDouble & x2, const DoubleDouble & y2)
    {
        DoubleDouble res = x1;
        res.multiply(y2);
        DoubleDouble other = y1;
        other.multiply(x2);
        return res.subtract(other);
    }
};

/// The centre of the circle through three points: `Triangle.circumcentreDD` of JTS, operation by operation.
/// The coordinates are not finite if the points are on one line.
inline Point circumcentre(const Point & a, const Point & b, const Point & c)
{
    const DoubleDouble ax = DoubleDouble(a.x).add(-c.x);
    const DoubleDouble ay = DoubleDouble(a.y).add(-c.y);
    const DoubleDouble bx = DoubleDouble(b.x).add(-c.x);
    const DoubleDouble by = DoubleDouble(b.y).add(-c.y);

    const DoubleDouble denominator = DoubleDouble::determinant(ax, ay, bx, by).multiply(2.0, 0.0);
    const DoubleDouble a_squared = DoubleDouble(ax).multiply(ax).add(DoubleDouble(ay).multiply(ay));
    const DoubleDouble b_squared = DoubleDouble(bx).multiply(bx).add(DoubleDouble(by).multiply(by));
    const DoubleDouble numerator_x = DoubleDouble::determinant(ay, a_squared, by, b_squared);
    const DoubleDouble numerator_y = DoubleDouble::determinant(ax, a_squared, bx, b_squared);

    const Float64 x = DoubleDouble(c.x).subtract(DoubleDouble(numerator_x).divide(denominator)).value();
    const Float64 y = DoubleDouble(c.y).add(DoubleDouble(numerator_y).divide(denominator)).value();
    return Point(x, y);
}

/// The point where the lines through `p1`, `p2` and through `q1`, `q2` cross: `CGAlgorithmsDD.intersection` of JTS,
/// operation by operation. The coordinates are not finite if the lines are parallel.
inline Point lineIntersection(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    const DoubleDouble px = DoubleDouble(p1.y).add(-p2.y, 0.0);
    const DoubleDouble py = DoubleDouble(p2.x).add(-p1.x, 0.0);
    const DoubleDouble pw = DoubleDouble(p1.x).multiply(p2.y, 0.0).subtract(DoubleDouble(p2.x).multiply(p1.y, 0.0));

    const DoubleDouble qx = DoubleDouble(q1.y).add(-q2.y, 0.0);
    const DoubleDouble qy = DoubleDouble(q2.x).add(-q1.x, 0.0);
    const DoubleDouble qw = DoubleDouble(q1.x).multiply(q2.y, 0.0).subtract(DoubleDouble(q2.x).multiply(q1.y, 0.0));

    DoubleDouble x = DoubleDouble(py).multiply(qw).subtract(DoubleDouble(qy).multiply(pw));
    DoubleDouble y = DoubleDouble(qx).multiply(pw).subtract(DoubleDouble(px).multiply(qw));
    const DoubleDouble w = DoubleDouble(px).multiply(qy).subtract(DoubleDouble(qx).multiply(py));

    return Point(x.divide(w).value(), y.divide(w).value());
}

}
