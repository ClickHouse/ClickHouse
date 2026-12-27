#pragma once

#include <Common/Geometry/Types.h>

#include <cmath>
#include <limits>

/** The orientation predicate of the plane, with adaptive precision.
  *
  * `sideExact` gives the same answers as `boost::geometry::strategy::side::side_robust` (with `fp_equals_policy`),
  * which Boost.Geometry uses for the convex hull. It is `orient2d` from J. R. Shewchuk, "Adaptive Precision Floating-Point
  * Arithmetic and Fast Robust Geometric Predicates": the determinant is calculated in floating point together with
  * a bound of its rounding error, and only if its sign is not certain, more and more terms of its exact value are calculated.
  * The exact value is kept as an expansion: a sum of `Float64` components that do not overlap, in the order of increasing magnitude.
  *
  * Every operation is done in the same order as in Boost.Geometry, so the answer is the same for all arguments, including
  * the ones for which it is not the true sign: the arithmetic is exact only while nothing overflows or underflows,
  * see `isInExactRange`.
  *
  * The code relies on IEEE 754 arithmetic as written: `a * b + c` must not be contracted to a fused operation
  * and nothing must be reassociated (`-ffp-contract=off`, no `-ffast-math`).
  */

namespace DB::Geo
{

/// Arithmetic with rounding errors: every function returns the rounded result of an operation and what was lost by rounding.
namespace Expansion
{

/// `sum + error` is exactly `a + b`.
inline void twoSum(Float64 a, Float64 b, Float64 & sum, Float64 & error)
{
    sum = a + b;
    const Float64 b_virtual = sum - a;
    const Float64 a_virtual = sum - b_virtual;
    const Float64 b_roundoff = b - b_virtual;
    const Float64 a_roundoff = a - a_virtual;
    error = a_roundoff + b_roundoff;
}

/// The same, if the magnitude of `a` is not less than the magnitude of `b`.
inline void fastTwoSum(Float64 a, Float64 b, Float64 & sum, Float64 & error)
{
    sum = a + b;
    const Float64 b_virtual = sum - a;
    error = b - b_virtual;
}

/// The rounding error of `difference`, which is `a - b` rounded.
inline Float64 twoDiffTail(Float64 a, Float64 b, Float64 difference)
{
    const Float64 b_virtual = a - difference;
    const Float64 a_virtual = difference + b_virtual;
    const Float64 b_roundoff = b_virtual - b;
    const Float64 a_roundoff = a - a_virtual;
    return a_roundoff + b_roundoff;
}

/// `difference + error` is exactly `a - b`.
inline void twoDiff(Float64 a, Float64 b, Float64 & difference, Float64 & error)
{
    difference = a - b;
    error = twoDiffTail(a, b, difference);
}

/// The rounding error of `product`, which is `a * b` rounded.
inline Float64 twoProductTail(Float64 a, Float64 b, Float64 product)
{
    return std::fma(a, b, -product);
}

/// `product + error` is exactly `a * b`.
inline void twoProduct(Float64 a, Float64 b, Float64 & product, Float64 & error)
{
    product = a * b;
    error = twoProductTail(a, b, product);
}

/// The expansion `h` of four components is exactly `(a + a_tail) - (b + b_tail)`,
/// where each pair is a number with its rounding error.
inline void twoTwoDiff(Float64 a, Float64 a_tail, Float64 b, Float64 b_tail, Float64 * h)
{
    Float64 q = 0;
    Float64 r = 0;
    Float64 j = 0;
    twoDiff(a_tail, b_tail, q, h[0]);
    twoSum(a, q, j, r);
    twoDiff(r, b, q, h[1]);
    twoSum(j, q, h[3], h[2]);
}

/// The sum of the expansions `e` of `m` components and `f` of `n` components, without the components that are zero.
/// Returns the number of components written to `h`: from 1 to `m + n`.
inline int fastExpansionSum(const Float64 * e, int m, const Float64 * f, int n, Float64 * h)
{
    Float64 q = 0;
    Float64 r = 0;
    int i_e = 0;
    int i_f = 0;
    int i_h = 0;

    /// The components of both expansions are merged in the order of increasing magnitude.
    if (std::abs(f[0]) > std::abs(e[0]))
    {
        q = e[i_e];
        ++i_e;
    }
    else
    {
        q = f[i_f];
        ++i_f;
    }

    if (i_e < m && i_f < n)
    {
        if (std::abs(f[i_f]) > std::abs(e[i_e]))
        {
            fastTwoSum(e[i_e], q, q, r);
            ++i_e;
        }
        else
        {
            fastTwoSum(f[i_f], q, q, r);
            ++i_f;
        }
        if (r != 0.0)
        {
            h[i_h] = r;
            ++i_h;
        }

        while (i_e < m && i_f < n)
        {
            if (std::abs(f[i_f]) > std::abs(e[i_e]))
            {
                twoSum(q, e[i_e], q, r);
                ++i_e;
            }
            else
            {
                twoSum(q, f[i_f], q, r);
                ++i_f;
            }
            if (r != 0.0)
            {
                h[i_h] = r;
                ++i_h;
            }
        }
    }

    while (i_e < m)
    {
        twoSum(q, e[i_e], q, r);
        ++i_e;
        if (r != 0.0)
        {
            h[i_h] = r;
            ++i_h;
        }
    }

    while (i_f < n)
    {
        twoSum(q, f[i_f], q, r);
        ++i_f;
        if (r != 0.0)
        {
            h[i_h] = r;
            ++i_h;
        }
    }

    if (q != 0.0 || i_h == 0)
    {
        h[i_h] = q;
        ++i_h;
    }
    return i_h;
}

}


/// The rounding error of the determinant of `sideExact` calculated in floating point
/// is at most this constant multiplied by the sum of the magnitudes of its two products.
inline constexpr Float64 side_error_bound = (1.5 + 4 * std::numeric_limits<Float64>::epsilon()) * std::numeric_limits<Float64>::epsilon();

/// If all coordinates of the points are zeros or have magnitudes in this range, nothing overflows or underflows in `sideExact`:
/// the differences of such coordinates and their rounding errors are multiples of 2^-532, their products are multiples
/// of 2^-1064, which `Float64` can hold, and they are less than 2^1012. Then `sideExact` returns the true sign,
/// and `sideIfCertain` is right when it answers.
inline constexpr Float64 min_exact_coordinate = 0x1p-480;
inline constexpr Float64 max_exact_coordinate = 0x1p505;

/// NaN and infinity are not in the range.
inline bool isInExactRange(Float64 coordinate)
{
    const Float64 magnitude = std::abs(coordinate);
    return (magnitude <= max_exact_coordinate) & ((magnitude >= min_exact_coordinate) | (magnitude == 0));
}

/// The stages of `sideExact` after the first one: returns a number with the sign of the determinant.
/// The points are passed by value, so that a caller that has them in registers does not have to keep them in memory.
inline Float64 sideExactAdaptive(Point p1, Point p2, Point p)
{
    constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();

    /// The same values as in `sideExact`.
    const Float64 t1 = p1.x - p.x;
    const Float64 t2 = p2.y - p.y;
    const Float64 t3 = p1.y - p.y;
    const Float64 t4 = p2.x - p.x;
    const Float64 t5 = t1 * t2;
    const Float64 t6 = t3 * t4;
    const Float64 magnitude = std::abs(t5) + std::abs(t6);

    /// The exact value of `t5 - t6`: the determinant of the rounded differences of coordinates.
    Float64 rounded[4];
    Expansion::twoTwoDiff(t5, Expansion::twoProductTail(t1, t2, t5), t6, Expansion::twoProductTail(t3, t4, t6), rounded);
    Float64 det = (((0.0 + rounded[0]) + rounded[1]) + rounded[2]) + rounded[3];

    constexpr Float64 b_relative_bound = (1 + 3 * epsilon) * epsilon;
    Float64 absolute_bound = b_relative_bound * magnitude;
    if (std::abs(det) >= absolute_bound)
        return det;

    /// What the differences of coordinates lost by rounding.
    const Float64 t1_tail = Expansion::twoDiffTail(p1.x, p.x, t1);
    const Float64 t2_tail = Expansion::twoDiffTail(p2.y, p.y, t2);
    const Float64 t3_tail = Expansion::twoDiffTail(p1.y, p.y, t3);
    const Float64 t4_tail = Expansion::twoDiffTail(p2.x, p.x, t4);
    if (t1_tail == 0 && t3_tail == 0 && t2_tail == 0 && t4_tail == 0)
        return det;

    /// A correction by the products of the differences and the rounding errors, calculated in floating point.
    constexpr Float64 sub_bound = (1.5 + 2 * epsilon) * epsilon;
    constexpr Float64 c_relative_bound = (2.25 + 8 * epsilon) * epsilon * epsilon;
    absolute_bound = c_relative_bound * magnitude + sub_bound * std::abs(det);
    det += (t1 * t2_tail + t2 * t1_tail) - (t3 * t4_tail + t4 * t3_tail);
    if (std::abs(det) >= absolute_bound)
        return det;

    /// The exact value of the determinant is the sum of four determinants: of the rounded differences (it is already calculated),
    /// of the rounding errors, and two of the mixed ones.
    auto determinant = [](Float64 a1, Float64 a2, Float64 a3, Float64 a4, Float64 * h)
    {
        Float64 left = 0;
        Float64 left_tail = 0;
        Float64 right = 0;
        Float64 right_tail = 0;
        Expansion::twoProduct(a1, a2, left, left_tail);
        Expansion::twoProduct(a3, a4, right, right_tail);
        Expansion::twoTwoDiff(left, left_tail, right, right_tail, h);
    };

    Float64 term[4];
    Float64 other_term[4];

    Float64 d_left[8];
    determinant(t1_tail, t2, t3_tail, t4, term);
    const int d_left_size = Expansion::fastExpansionSum(rounded, 4, term, 4, d_left);

    Float64 d_right[8];
    determinant(t1, t2_tail, t3, t4_tail, term);
    determinant(t1_tail, t2_tail, t3_tail, t4_tail, other_term);
    const int d_right_size = Expansion::fastExpansionSum(term, 4, other_term, 4, d_right);

    Float64 d[16];
    const int d_size = Expansion::fastExpansionSum(d_left, d_left_size, d_right, d_right_size, d);

    /// The component of the largest magnitude has the sign of the sum.
    return d[d_size - 1];
}

/// The sign of the orientation of `p` relative to the directed line through `p1` and `p2`, computed exactly
/// (as Boost.Geometry's `side_robust` does): 1 if `p` is on the left, -1 if on the right, 0 if on the line.
/// It is exact unless the differences of coordinates or their products overflow or underflow, see `isInExactRange`;
/// then the result is still the same as of `side_robust`. If the determinant is NaN, the result is -1.
inline int sideExact(const Point & p1, const Point & p2, const Point & p)
{
    const Float64 t1 = p1.x - p.x;
    const Float64 t2 = p2.y - p.y;
    const Float64 t3 = p1.y - p.y;
    const Float64 t4 = p2.x - p.x;
    const Float64 t5 = t1 * t2;
    const Float64 t6 = t3 * t4;
    Float64 det = t5 - t6;
    const Float64 magnitude = std::abs(t5) + std::abs(t6);

    /// The sign is certain if the determinant is not less than the bound of its rounding error,
    /// or if the products have different signs. The conditions are written so that NaN goes the same way as in Boost.Geometry.
    if (!(std::abs(det) >= side_error_bound * magnitude) && !((t5 > 0 && t6 <= 0) || (t5 < 0 && t6 >= 0))) [[unlikely]]
        det = sideExactAdaptive(p1, p2, p);

    return det == 0 ? 0 : (det > 0 ? 1 : -1);
}

/// The same sign as `sideExact` if the calculation in floating point is enough to be certain that it is not zero, otherwise 0:
/// a cheap test for when "do not know" is an acceptable answer. The coordinates must be in the range of `isInExactRange`.
inline int sideIfCertain(const Point & p1, const Point & p2, const Point & p)
{
    const Float64 t5 = (p1.x - p.x) * (p2.y - p.y);
    const Float64 t6 = (p1.y - p.y) * (p2.x - p.x);
    const Float64 det = t5 - t6;
    const Float64 absolute_bound = side_error_bound * (std::abs(t5) + std::abs(t6));
    return (det > absolute_bound) - (det < -absolute_bound);
}

}
