#include <Common/Geometry/GeographyGeodesic.h>

#include <Common/Geometry/Interrupt.h>

#include <array>
#include <cmath>
#include <limits>
#include <numbers>
#include <utility>

/** Geodesics on the WGS 84 spheroid.
  *
  * The algorithms are from C. F. F. Karney, "Algorithms for geodesics", J. Geodesy 87, 43-55 (2013),
  * https://doi.org/10.1007/s00190-012-0578-z (its equations are referred to below as "Karney (N)").
  * The code follows GeographicLib, the implementation by the author of the paper (`geodesic.c` of
  * https://github.com/geographiclib/geographiclib-c):
  *
  *     Copyright (c) Charles Karney (2012-2025) <karney@alum.mit.edu> and licensed under the MIT/X11 License.
  *     For more information, see https://geographiclib.sourceforge.io/
  *
  * It is specialized for one spheroid (so what depends only on the spheroid is calculated at compile time,
  * and the branches for a prolate spheroid and for a large flattening are absent), and the series are of the 6-th order,
  * as there. The names of the variables are the ones of the paper: `bet` is the reduced latitude, `alp` is an azimuth,
  * `sig` is the arc length and `omg` is the longitude on the auxiliary sphere, `lam` is a longitude; the prefixes `s` and `c`
  * are for the sine and the cosine; `1` and `2` are for the ends of the geodesic, `0` is for its crossing of the equator.
  */

/// A multiplication and an addition must not be contracted to one fused operation: the error-free sums rely on it.
#pragma STDC FP_CONTRACT OFF

namespace DB::Geo
{

namespace
{

constexpr size_t order = 6;

constexpr Float64 pi = std::numbers::pi;
constexpr Float64 degree = pi / 180;

constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();
/// The square root of the smallest normal number: it stands for a zero that can be divided by.
constexpr Float64 tiny = 0x1p-511;
constexpr Float64 tol0 = epsilon;
constexpr Float64 tol1 = 200 * tol0;
/// The square root of the epsilon.
constexpr Float64 tol2 = 0x1p-26;
constexpr Float64 tolb = tol0;
constexpr Float64 xthresh = 1000 * tol2;

/// Newton's method usually takes two or three iterations; if it has not converged in `maxit1` iterations, the range
/// that brackets the solution is bisected, and `maxit2` iterations are enough to bisect it down to the precision.
constexpr size_t maxit1 = 20;
constexpr size_t maxit2 = maxit1 + std::numeric_limits<Float64>::digits + 10;

constexpr Float64 a = wgs84_equatorial_radius;
constexpr Float64 f = wgs84_flattening;
constexpr Float64 f1 = 1 - f;
constexpr Float64 e2 = f * (2 - f);
constexpr Float64 ep2 = e2 / (f1 * f1);
constexpr Float64 n = f / (2 - f);
constexpr Float64 b = a * f1;

constexpr Float64 sq(Float64 x)
{
    return x * x;
}

/// The square root at compile time, by Newton's method. It is for thresholds: the last bit can differ from `std::sqrt`.
constexpr Float64 constexprSqrt(Float64 x)
{
    Float64 res = x > 1 ? x : 1;
    for (size_t i = 0; i < 200; ++i)
        res = (res + x / res) / 2;
    return res;
}

/// The square of the authalic radius (the radius of the sphere with the area of the spheroid):
/// (a^2 + b^2 * atanh(e) / e) / 2, where atanh(e) / e is the series 1 + e^2 / 3 + e^4 / 5 + ...
constexpr Float64 makeAuthalicRadiusSquared()
{
    Float64 series = 0;
    Float64 power = 1;
    for (size_t k = 0; k < 40; ++k)
    {
        series += power / static_cast<Float64>(2 * k + 1);
        power *= e2;
    }
    return (sq(a) + sq(b) * series) / 2;
}

constexpr Float64 c2 = makeAuthalicRadiusSquared();

/// A geodesic with the arc on the auxiliary sphere shorter than this is solved without iterations.
constexpr Float64 etol2 = 0.1 * tol2 / constexprSqrt(f * (1 - f / 2) / 2);

/// The value of the polynomial of the degree `power` with the coefficients `p[0]`, ..., from the highest power to the lowest.
constexpr Float64 polyval(size_t power, const Float64 * p, Float64 x)
{
    Float64 y = p[0];
    for (size_t i = 1; i <= power; ++i)
        y = y * x + p[i];
    return y;
}

/// A3, Karney (24), is a polynomial in eps: here are its coefficients for the third flattening `n`.
constexpr std::array<Float64, order> makeA3()
{
    constexpr Float64 coeff[] = {
        /// The coefficient of eps^5, a polynomial in n of the degree 0, and its divisor; and so on.
        -3, 128,
        -2, -3, 64,
        -1, -3, -1, 16,
        3, -1, -2, 8,
        1, -1, 2,
        1, 1,
    };
    std::array<Float64, order> res{};
    size_t o = 0;
    size_t k = 0;
    for (size_t j = order; j > 0; --j)
    {
        const size_t power = j - 1;
        const size_t m = order - power - 1 < power ? order - power - 1 : power;
        res[k] = polyval(m, coeff + o, n) / coeff[o + m + 1];
        ++k;
        o += m + 2;
    }
    return res;
}

/// C3, Karney (25): the l-th coefficient is eps^l multiplied by a polynomial in eps.
/// Here are the coefficients of these polynomials for the third flattening `n`, one polynomial after another.
constexpr size_t c3_size = order * (order - 1) / 2;

constexpr std::array<Float64, c3_size> makeC3()
{
    constexpr Float64 coeff[] = {
        /// C3[1]: the coefficients of eps^5, ..., eps^1.
        3, 128,
        2, 5, 128,
        -1, 3, 3, 64,
        -1, 0, 1, 8,
        -1, 1, 4,
        /// C3[2]: eps^5, ..., eps^2.
        5, 256,
        1, 3, 128,
        -3, -2, 3, 64,
        1, -3, 2, 32,
        /// C3[3].
        7, 512,
        -10, 9, 384,
        5, -9, 5, 192,
        /// C3[4].
        7, 512,
        -14, 7, 512,
        /// C3[5].
        21, 2560,
    };
    std::array<Float64, c3_size> res{};
    size_t o = 0;
    size_t k = 0;
    for (size_t l = 1; l < order; ++l)
    {
        for (size_t j = order; j > l; --j)
        {
            const size_t power = j - 1;
            const size_t m = order - power - 1 < power ? order - power - 1 : power;
            res[k] = polyval(m, coeff + o, n) / coeff[o + m + 1];
            ++k;
            o += m + 2;
        }
    }
    return res;
}

/// C4, Karney (63): the coefficients of the series for the area, in the same form as C3.
constexpr size_t c4_size = order * (order + 1) / 2;

constexpr std::array<Float64, c4_size> makeC4()
{
    constexpr Float64 coeff[] = {
        /// C4[0]: the coefficients of eps^5, ..., eps^0.
        97, 15015,
        1088, 156, 45045,
        -224, -4784, 1573, 45045,
        -10656, 14144, -4576, -858, 45045,
        64, 624, -4576, 6864, -3003, 15015,
        100, 208, 572, 3432, -12012, 30030, 45045,
        /// C4[1]: eps^5, ..., eps^1.
        1, 9009,
        -2944, 468, 135135,
        5792, 1040, -1287, 135135,
        5952, -11648, 9152, -2574, 135135,
        -64, -624, 4576, -6864, 3003, 135135,
        /// C4[2].
        8, 10725,
        1856, -936, 225225,
        -8448, 4992, -1144, 225225,
        -1440, 4160, -4576, 1716, 225225,
        /// C4[3].
        -136, 63063,
        1024, -208, 105105,
        3584, -3328, 1144, 315315,
        /// C4[4].
        -128, 135135,
        -2560, 832, 405405,
        /// C4[5].
        128, 99099,
    };
    std::array<Float64, c4_size> res{};
    size_t o = 0;
    size_t k = 0;
    for (size_t l = 0; l < order; ++l)
    {
        for (size_t j = order; j > l; --j)
        {
            const size_t m = order - j;
            res[k] = polyval(m, coeff + o, n) / coeff[o + m + 1];
            ++k;
            o += m + 2;
        }
    }
    return res;
}

constexpr std::array<Float64, order> a3x = makeA3();
constexpr std::array<Float64, c3_size> c3x = makeC3();
constexpr std::array<Float64, c4_size> c4x = makeC4();

inline Float64 seriesA3(Float64 eps)
{
    return polyval(order - 1, a3x.data(), eps);
}

/// Sets c[1], ..., c[order - 1].
inline void seriesC3(Float64 eps, Float64 * c)
{
    Float64 mult = 1;
    size_t o = 0;
    for (size_t l = 1; l < order; ++l)
    {
        const size_t m = order - l - 1;
        mult *= eps;
        c[l] = mult * polyval(m, c3x.data() + o, eps);
        o += m + 1;
    }
}

/// Sets c[0], ..., c[order - 1].
inline void seriesC4(Float64 eps, Float64 * c)
{
    Float64 mult = 1;
    size_t o = 0;
    for (size_t l = 0; l < order; ++l)
    {
        const size_t m = order - l - 1;
        c[l] = mult * polyval(m, c4x.data() + o, eps);
        o += m + 1;
        mult *= eps;
    }
}

/// A1 - 1, Karney (17).
inline Float64 seriesA1MinusOne(Float64 eps)
{
    const Float64 eps2 = sq(eps);
    const Float64 t = ((eps2 + 4) * eps2 + 64) * eps2 / 256;
    return (t + eps) / (1 - eps);
}

/// C1, Karney (18). Sets c[1], ..., c[order].
inline void seriesC1(Float64 eps, Float64 * c)
{
    const Float64 eps2 = sq(eps);
    Float64 d = eps;
    c[1] = d * ((6 - eps2) * eps2 - 16) / 32;
    d *= eps;
    c[2] = d * ((64 - 9 * eps2) * eps2 - 128) / 2048;
    d *= eps;
    c[3] = d * (9 * eps2 - 16) / 768;
    d *= eps;
    c[4] = d * (3 * eps2 - 5) / 512;
    d *= eps;
    c[5] = -7 * d / 1280;
    d *= eps;
    c[6] = -7 * d / 2048;
}

/// C1', Karney (21): the coefficients of the series that reverts the one of C1. Sets c[1], ..., c[order].
inline void seriesC1p(Float64 eps, Float64 * c)
{
    const Float64 eps2 = sq(eps);
    Float64 d = eps;
    c[1] = d * (eps2 * (205 * eps2 - 432) + 768) / 1536;
    d *= eps;
    c[2] = d * (eps2 * (4005 * eps2 - 4736) + 3840) / 12288;
    d *= eps;
    c[3] = d * (116 - 225 * eps2) / 384;
    d *= eps;
    c[4] = d * (2695 - 7173 * eps2) / 7680;
    d *= eps;
    c[5] = 3467 * d / 7680;
    d *= eps;
    c[6] = 38081 * d / 61440;
}

/// A2 - 1, Karney (42).
inline Float64 seriesA2MinusOne(Float64 eps)
{
    const Float64 eps2 = sq(eps);
    const Float64 t = ((-11 * eps2 - 28) * eps2 - 192) * eps2 / 256;
    return (t - eps) / (1 + eps);
}

/// C2, Karney (43). Sets c[1], ..., c[order].
inline void seriesC2(Float64 eps, Float64 * c)
{
    const Float64 eps2 = sq(eps);
    Float64 d = eps;
    c[1] = d * (eps2 * (eps2 + 2) + 16) / 32;
    d *= eps;
    c[2] = d * (eps2 * (35 * eps2 + 64) + 384) / 2048;
    d *= eps;
    c[3] = d * (15 * eps2 + 80) / 768;
    d *= eps;
    c[4] = d * (7 * eps2 + 35) / 512;
    d *= eps;
    c[5] = 63 * d / 1280;
    d *= eps;
    c[6] = 77 * d / 2048;
}

/// The sum of c[i] * sin(2 * i * x) for i = 1, ..., count by Clenshaw summation; c[0] is not used.
inline Float64 sinSeries(Float64 sinx, Float64 cosx, const Float64 * c, size_t count)
{
    const Float64 * p = c + count + 1;
    const Float64 ar = 2 * (cosx - sinx) * (cosx + sinx);
    Float64 y0 = 0;
    if (count & 1)
    {
        --p;
        y0 = *p;
    }
    Float64 y1 = 0;
    for (size_t i = count / 2; i > 0; --i)
    {
        --p;
        y1 = ar * y0 - y1 + *p;
        --p;
        y0 = ar * y1 - y0 + *p;
    }
    return 2 * sinx * cosx * y0;
}

/// The sum of c[i] * cos((2 * i + 1) * x) for i = 0, ..., count - 1.
inline Float64 cosSeries(Float64 sinx, Float64 cosx, const Float64 * c, size_t count)
{
    const Float64 * p = c + count;
    const Float64 ar = 2 * (cosx - sinx) * (cosx + sinx);
    Float64 y0 = 0;
    if (count & 1)
    {
        --p;
        y0 = *p;
    }
    Float64 y1 = 0;
    for (size_t i = count / 2; i > 0; --i)
    {
        --p;
        y1 = ar * y0 - y1 + *p;
        --p;
        y0 = ar * y1 - y0 + *p;
    }
    return cosx * (y0 - y1);
}

/// u + v is exactly the result plus `t`.
inline Float64 exactSum(Float64 u, Float64 v, Float64 & t)
{
    const Float64 s = u + v;
    Float64 up = s - v;
    Float64 vpp = s - up;
    up -= u;
    vpp -= v;
    t = s != 0 ? 0 - (up + vpp) : s;
    return s;
}

inline void normalize(Float64 & sinx, Float64 & cosx)
{
    const Float64 r = std::hypot(sinx, cosx);
    sinx /= r;
    cosx /= r;
}

/// `std::remainder(x, 360)`; it is `x` for |x| <= 180, so the function is not called for the angles in the usual range.
inline Float64 remainderOfTurn(Float64 x)
{
    return std::fabs(x) <= 180 ? x : std::remainder(x, 360.0);
}

/// Brings an angle in degrees to [-180, 180].
inline Float64 angleNormalize(Float64 x)
{
    const Float64 y = remainderOfTurn(x);
    return std::fabs(y) == 180 ? std::copysign(180.0, x) : y;
}

/// y - x in degrees, reduced to [-180, 180], with its rounding error `e`.
inline Float64 angleDifference(Float64 x, Float64 y, Float64 & e)
{
    Float64 t = 0;
    Float64 d = exactSum(remainderOfTurn(-x), remainderOfTurn(y), t);
    d = exactSum(remainderOfTurn(d), t, t);
    /// The sign of -180, 0 and 180 is the sign of the difference.
    if (d == 0 || std::fabs(d) == 180)
        d = std::copysign(d, t == 0 ? y - x : -t);
    e = t;
    return d;
}

/// Rounds an angle in degrees that is less than 1/16 by magnitude to a multiple of 2^-57,
/// so that a point very close to the equator is on it.
inline Float64 angleRound(Float64 x)
{
    constexpr Float64 z = 1.0 / 16;
    Float64 y = std::fabs(x);
    const Float64 w = z - y;
    /// It is not `y`: the subtractions round it.
    y = w > 0 ? z - w : y;
    return std::copysign(y, x);
}

/// Reduces an angle in degrees to [-45, 45] exactly: x = 90 * quadrant + remainder.
inline Float64 reduceToQuadrant(Float64 x, int & quadrant)
{
    if (std::fabs(x) <= 1e9) [[likely]]
    {
        /// The subtraction is exact; the quotient is rounded to the nearest integer.
        const Float64 q = std::nearbyint(x / 90.0);
        quadrant = static_cast<int>(q);
        return x - 90.0 * q;
    }
    quadrant = 0;
    return std::remquo(x, 90.0, &quadrant);
}

inline void sinCosOfReduced(Float64 r, int quadrant, Float64 x, Float64 & sinx, Float64 & cosx)
{
    r *= degree;
    const Float64 s = std::sin(r);
    const Float64 c = std::cos(r);
    switch (static_cast<unsigned>(quadrant) & 3U)
    {
        case 0U:
            sinx = s;
            cosx = c;
            break;
        case 1U:
            sinx = c;
            cosx = -s;
            break;
        case 2U:
            sinx = -s;
            cosx = -c;
            break;
        default:
            sinx = -c;
            cosx = s;
            break;
    }
    /// A negative zero of the cosine becomes positive; a zero of the sine has the sign of the angle.
    cosx += 0;
    if (sinx == 0)
        sinx = std::copysign(sinx, x);
}

/// The sine and the cosine of an angle in degrees. The values for the multiples of 90 degrees are exact.
inline void sinCosDegrees(Float64 x, Float64 & sinx, Float64 & cosx)
{
    int quadrant = 0;
    const Float64 r = reduceToQuadrant(x, quadrant);
    sinCosOfReduced(r, quadrant, x, sinx, cosx);
}

/// The same for the angle x + t, where t is a small correction.
inline void sinCosDegreesWithError(Float64 x, Float64 t, Float64 & sinx, Float64 & cosx)
{
    int quadrant = 0;
    const Float64 r = angleRound(reduceToQuadrant(x, quadrant) + t);
    sinCosOfReduced(r, quadrant, x, sinx, cosx);
}

/// The angle in degrees by its sine and cosine: `atan2` is called with a result in [-45, 45] degrees,
/// so the values for the multiples of 90 degrees are exact.
inline Float64 atan2Degrees(Float64 y, Float64 x)
{
    int q = 0;
    if (std::fabs(y) > std::fabs(x))
    {
        std::swap(x, y);
        q = 2;
    }
    if (std::signbit(x))
    {
        x = -x;
        ++q;
    }
    Float64 ang = std::atan2(y, x) / degree;
    switch (q)
    {
        case 1:
            ang = std::copysign(180.0, y) - ang;
            break;
        case 2:
            ang = 90.0 - ang;
            break;
        case 3:
            ang = -90.0 + ang;
            break;
        default:
            break;
    }
    return ang;
}

/// A latitude out of the range gives NaN results.
inline Float64 latitudeFix(Float64 x)
{
    return std::fabs(x) > 90 ? std::numeric_limits<Float64>::quiet_NaN() : x;
}

/// The length of the geodesic, `s12b`, and its reduced length, `m12b`, both in units of the polar radius:
/// Karney (7), (15), (38), (40). If `need_distance` is false, only the reduced length is calculated.
inline void lengths(
    Float64 eps,
    Float64 sig12,
    Float64 ssig1,
    Float64 csig1,
    Float64 dn1,
    Float64 ssig2,
    Float64 csig2,
    Float64 dn2,
    bool need_distance,
    bool need_reduced_length,
    Float64 & s12b,
    Float64 & m12b)
{
    Float64 ca[order + 1];
    Float64 cb[order + 1];

    Float64 a1 = seriesA1MinusOne(eps);
    seriesC1(eps, ca);
    Float64 a2 = 0;
    Float64 m0 = 0;
    if (need_reduced_length)
    {
        a2 = seriesA2MinusOne(eps);
        seriesC2(eps, cb);
        m0 = a1 - a2;
        a2 = 1 + a2;
    }
    a1 = 1 + a1;

    Float64 j12 = 0;
    if (need_distance)
    {
        const Float64 b1 = sinSeries(ssig2, csig2, ca, order) - sinSeries(ssig1, csig1, ca, order);
        s12b = a1 * (sig12 + b1);
        if (need_reduced_length)
        {
            const Float64 b2 = sinSeries(ssig2, csig2, cb, order) - sinSeries(ssig1, csig1, cb, order);
            j12 = m0 * sig12 + (a1 * b1 - a2 * b2);
        }
    }
    else if (need_reduced_length)
    {
        for (size_t l = 1; l <= order; ++l)
            cb[l] = a1 * ca[l] - a2 * cb[l];
        j12 = m0 * sig12 + (sinSeries(ssig2, csig2, cb, order) - sinSeries(ssig1, csig1, cb, order));
    }

    if (need_reduced_length)
        m12b = dn2 * (csig1 * ssig2) - dn1 * (ssig1 * csig2) - csig1 * csig2 * j12;
}

/// The positive root of the equation k^4 + 2 * k^3 - (x^2 + y^2 - 1) * k^2 - 2 * y^2 * k - y^2 = 0, Karney (55).
inline Float64 astroid(Float64 x, Float64 y)
{
    const Float64 p = sq(x);
    const Float64 q = sq(y);
    const Float64 r = (p + q - 1) / 6;

    /// y = 0 and |x| <= 1.
    if (q == 0 && r <= 0)
        return 0;

    const Float64 s = p * q / 4;
    const Float64 r2 = sq(r);
    const Float64 r3 = r * r2;
    /// It is zero on the evolute of the astroid.
    const Float64 disc = s * (s + 2 * r3);
    Float64 u = r;
    if (disc >= 0)
    {
        Float64 t3 = s + r3;
        /// The sign of the square root that does not lead to a cancellation.
        t3 += t3 < 0 ? -std::sqrt(disc) : std::sqrt(disc);
        const Float64 t = std::cbrt(t3);
        u += t + (t != 0 ? r2 / t : 0);
    }
    else
    {
        const Float64 ang = std::atan2(std::sqrt(-disc), -(s + r3));
        u += 2 * r * std::cos(ang / 3);
    }
    const Float64 v = std::sqrt(sq(u) + q);
    const Float64 uv = u < 0 ? q / (v - u) : u + v;
    const Float64 w = (uv - q) / (2 * v);
    return uv / (std::sqrt(uv + sq(w)) + w);
}

/// The first approximation of the azimuth at the first point for Newton's method: Karney, section 5.
/// If the points are so close that the solution is known without iterations, returns the length of the arc
/// on the auxiliary sphere and sets the azimuth at the second point and `dnm`. Otherwise returns a negative number.
inline Float64 inverseStart(
    Float64 sbet1,
    Float64 cbet1,
    Float64 sbet2,
    Float64 cbet2,
    Float64 lam12,
    Float64 slam12,
    Float64 clam12,
    Float64 & salp1,
    Float64 & calp1,
    Float64 & salp2,
    Float64 & calp2,
    Float64 & dnm)
{
    Float64 sig12 = -1;
    /// bet12 = bet2 - bet1 in [0, pi); bet12a = bet2 + bet1 in (-pi, 0].
    const Float64 sbet12 = sbet2 * cbet1 - cbet2 * sbet1;
    const Float64 cbet12 = cbet2 * cbet1 + sbet2 * sbet1;
    const Float64 sbet12a = sbet2 * cbet1 + cbet2 * sbet1;
    const bool shortline = cbet12 >= 0 && sbet12 < 0.5 && cbet2 * lam12 < 0.5;
    Float64 somg12 = 0;
    Float64 comg12 = 0;
    if (shortline)
    {
        /// For a short line, the spheroid is close to a sphere with the radius of curvature at the middle latitude.
        Float64 sbetm2 = sq(sbet1 + sbet2);
        sbetm2 /= sbetm2 + sq(cbet1 + cbet2);
        dnm = std::sqrt(1 + ep2 * sbetm2);
        const Float64 omg12 = lam12 / (f1 * dnm);
        somg12 = std::sin(omg12);
        comg12 = std::cos(omg12);
    }
    else
    {
        somg12 = slam12;
        comg12 = clam12;
    }

    salp1 = cbet2 * somg12;
    calp1 = comg12 >= 0 ? sbet12 + cbet2 * sbet1 * sq(somg12) / (1 + comg12) : sbet12a - cbet2 * sbet1 * sq(somg12) / (1 - comg12);

    const Float64 ssig12 = std::hypot(salp1, calp1);
    const Float64 csig12 = sbet1 * sbet2 + cbet1 * cbet2 * comg12;

    if (shortline && ssig12 < etol2)
    {
        /// A really short line.
        salp2 = cbet1 * somg12;
        calp2 = sbet12 - cbet1 * sbet2 * (comg12 >= 0 ? sq(somg12) / (1 + comg12) : 1 - comg12);
        normalize(salp2, calp2);
        sig12 = std::atan2(ssig12, csig12);
    }
    else if (csig12 >= 0 || ssig12 >= 6 * n * pi * sq(cbet1))
    {
        /// The points are not close to antipodal: the azimuth on a sphere is a good approximation.
    }
    else
    {
        /// The points are nearly antipodal. Let the origin of the plane (x, y) be the point that is antipodal
        /// to the first one, and the longitude and the latitude be scaled so that the astroid, the envelope
        /// of the geodesics from the first point, has the unit size: Karney (53).
        const Float64 lam12x = std::atan2(-slam12, -clam12);
        const Float64 k2 = sq(sbet1) * ep2;
        const Float64 eps = k2 / (2 * (1 + std::sqrt(1 + k2)) + k2);
        const Float64 lamscale = f * cbet1 * seriesA3(eps) * pi;
        const Float64 betscale = lamscale * cbet1;
        const Float64 x = lam12x / lamscale;
        const Float64 y = sbet12a / betscale;

        if (y > -tol1 && x > -1 - xthresh)
        {
            /// The second point is on the line where the geodesics that go eastwards and westwards meet.
            salp1 = std::min(1.0, -x);
            calp1 = -std::sqrt(1 - sq(salp1));
        }
        else
        {
            /// Estimate the longitude difference on the auxiliary sphere from the astroid
            /// and take the azimuth on a sphere for it.
            const Float64 k = astroid(x, y);
            const Float64 omg12a = lamscale * (-x * k / (1 + k));
            somg12 = std::sin(omg12a);
            comg12 = -std::cos(omg12a);
            salp1 = cbet2 * somg12;
            calp1 = sbet12a - cbet2 * sbet1 * sq(somg12) / (1 - comg12);
        }
    }

    /// The comparison is written so that a NaN goes to the first branch.
    if (!(salp1 <= 0))
    {
        normalize(salp1, calp1);
    }
    else
    {
        salp1 = 1;
        calp1 = 0;
    }
    return sig12;
}

/// What `lambda12` finds for a trial azimuth.
struct TrialGeodesic
{
    Float64 salp2 = 0;
    Float64 calp2 = 0;
    Float64 sig12 = 0;
    Float64 ssig1 = 0;
    Float64 csig1 = 0;
    Float64 ssig2 = 0;
    Float64 csig2 = 0;
    Float64 eps = 0;
    Float64 domg12 = 0;
    /// The derivative of the result by the azimuth, Karney (46).
    Float64 dlam12 = 0;
};

/// The geodesic that leaves the first point with the azimuth alp1 reaches the latitude of the second point
/// at some longitude. Returns the difference between this longitude and the longitude of the second point
/// (`slam120` and `clam120` are of the longitude difference of the points): Karney, section 4.
/// It is zero for the geodesic between the points.
inline Float64 lambda12(
    Float64 sbet1,
    Float64 cbet1,
    Float64 dn1,
    Float64 sbet2,
    Float64 cbet2,
    Float64 dn2,
    Float64 salp1,
    Float64 calp1,
    Float64 slam120,
    Float64 clam120,
    bool need_derivative,
    TrialGeodesic & trial)
{
    /// The geodesic along the equator is a degenerate case.
    if (sbet1 == 0 && calp1 == 0)
        calp1 = -tiny;

    const Float64 salp0 = salp1 * cbet1;
    const Float64 calp0 = std::hypot(calp1, salp1 * sbet1);

    Float64 ssig1 = sbet1;
    const Float64 somg1 = salp0 * sbet1;
    Float64 csig1 = calp1 * cbet1;
    const Float64 comg1 = csig1;
    normalize(ssig1, csig1);

    /// The azimuth at the second point, Karney (45). If the latitudes are symmetric or equal, so are the azimuths.
    const Float64 salp2 = cbet2 != cbet1 ? salp0 / cbet2 : salp1;
    const Float64 calp2 = cbet2 != cbet1 || std::fabs(sbet2) != -sbet1
        ? std::sqrt(sq(calp1 * cbet1) + (cbet1 < -sbet1 ? (cbet2 - cbet1) * (cbet1 + cbet2) : (sbet1 - sbet2) * (sbet1 + sbet2)))
            / cbet2
        : std::fabs(calp1);

    Float64 ssig2 = sbet2;
    const Float64 somg2 = salp0 * sbet2;
    Float64 csig2 = calp2 * cbet2;
    const Float64 comg2 = csig2;
    normalize(ssig2, csig2);

    /// sig2 - sig1 and omg2 - omg1 are in [0, pi].
    const Float64 sig12 = std::atan2(std::max(0.0, csig1 * ssig2 - ssig1 * csig2) + 0, csig1 * csig2 + ssig1 * ssig2);
    const Float64 somg12 = std::max(0.0, comg1 * somg2 - somg1 * comg2) + 0;
    const Float64 comg12 = comg1 * comg2 + somg1 * somg2;
    /// omg12 minus the longitude difference of the points.
    const Float64 eta = std::atan2(somg12 * clam120 - comg12 * slam120, comg12 * clam120 + somg12 * slam120);
    const Float64 k2 = sq(calp0) * ep2;
    const Float64 eps = k2 / (2 * (1 + std::sqrt(1 + k2)) + k2);
    Float64 ca[order];
    seriesC3(eps, ca);
    const Float64 b312 = sinSeries(ssig2, csig2, ca, order - 1) - sinSeries(ssig1, csig1, ca, order - 1);
    /// The longitude difference of the geodesic minus omg12, Karney (8), (23).
    const Float64 domg12 = -f * seriesA3(eps) * salp0 * (sig12 + b312);

    if (need_derivative)
    {
        if (calp2 == 0)
        {
            trial.dlam12 = -2 * f1 * dn1 / sbet1;
        }
        else
        {
            Float64 unused = 0;
            Float64 m12b = 0;
            lengths(eps, sig12, ssig1, csig1, dn1, ssig2, csig2, dn2, false, true, unused, m12b);
            trial.dlam12 = m12b * (f1 / (calp2 * cbet2));
        }
    }

    trial.salp2 = salp2;
    trial.calp2 = calp2;
    trial.sig12 = sig12;
    trial.ssig1 = ssig1;
    trial.csig1 = csig1;
    trial.ssig2 = ssig2;
    trial.csig2 = csig2;
    trial.eps = eps;
    trial.domg12 = domg12;
    return eta + domg12;
}

/// The reduced latitude for a latitude in degrees: tan(bet) = (1 - f) * tan(latitude), Karney (6).
inline void reducedLatitude(Float64 latitude, Float64 & sbet, Float64 & cbet)
{
    sinCosDegrees(latitude, sbet, cbet);
    sbet *= f1;
    normalize(sbet, cbet);
    /// The cosine is a divisor, so it is not zero at a pole.
    cbet = std::max(tiny, cbet);
}

void inverse(Float64 lon1, Float64 lat1, Float64 lon2, Float64 lat2, bool need_area, GeodesicInverse & result)
{
    /// A geodesic is a lot of work, and there is one for every segment of a geometry (or more).
    checkInterrupt(32);

    /// The longitude difference in [-180, 180] and its rounding error.
    Float64 lon12s = 0;
    Float64 lon12 = angleDifference(lon1, lon2, lon12s);
    int lonsign = std::signbit(lon12) ? -1 : 1;
    lon12 *= lonsign;
    lon12s *= lonsign;
    const Float64 lam12 = lon12 * degree;
    Float64 slam12 = 0;
    Float64 clam12 = 0;
    sinCosDegreesWithError(lon12, lon12s, slam12, clam12);
    /// What the longitude difference lacks to 180 degrees.
    lon12s = (180 - lon12) - lon12s;

    lat1 = angleRound(latitudeFix(lat1));
    lat2 = angleRound(latitudeFix(lat2));

    /// The canonical configuration, Karney (44): the first point is not closer to the equator than the second one,
    /// and it is not to the north of the equator. The signs keep what was changed to get to it.
    const int swapp = std::fabs(lat1) < std::fabs(lat2) || std::isnan(lat2) ? -1 : 1;
    if (swapp < 0)
    {
        lonsign *= -1;
        std::swap(lat1, lat2);
    }
    const int latsign = std::signbit(lat1) ? 1 : -1;
    lat1 *= latsign;
    lat2 *= latsign;

    Float64 sbet1 = 0;
    Float64 cbet1 = 0;
    Float64 sbet2 = 0;
    Float64 cbet2 = 0;
    reducedLatitude(lat1, sbet1, cbet1);
    reducedLatitude(lat2, sbet2, cbet2);

    /// If the latitudes are symmetric or equal up to the rounding errors, make the reduced latitudes exactly so.
    /// Which of the differences is the sensitive measure of it depends on the latitude.
    if (cbet1 < -sbet1)
    {
        if (cbet2 == cbet1)
            sbet2 = std::copysign(sbet1, sbet2);
    }
    else
    {
        if (std::fabs(sbet2) == -sbet1)
            cbet2 = cbet1;
    }

    const Float64 dn1 = std::sqrt(1 + ep2 * sq(sbet1));
    const Float64 dn2 = std::sqrt(1 + ep2 * sq(sbet2));

    Float64 s12x = 0;
    Float64 sig12 = 0;
    Float64 salp1 = 0;
    Float64 calp1 = 0;
    Float64 salp2 = 0;
    Float64 calp2 = 0;
    /// The longitude difference on the auxiliary sphere; `somg12 == 2` says that it is not calculated yet.
    Float64 omg12 = 0;
    Float64 somg12 = 2;
    Float64 comg12 = 0;

    bool meridian = lat1 == -90 || slam12 == 0;
    if (meridian)
    {
        /// The points are on one meridian or on two opposite ones, so the geodesic can be a meridian.
        calp1 = clam12;
        salp1 = slam12;
        calp2 = 1;
        salp2 = 0;

        const Float64 ssig1 = sbet1;
        const Float64 csig1 = calp1 * cbet1;
        const Float64 ssig2 = sbet2;
        const Float64 csig2 = calp2 * cbet2;

        sig12 = std::atan2(std::max(0.0, csig1 * ssig2 - ssig1 * csig2) + 0, csig1 * csig2 + ssig1 * ssig2);
        Float64 m12x = 0;
        lengths(n, sig12, ssig1, csig1, dn1, ssig2, csig2, dn2, true, true, s12x, m12x);
        /// The reduced length is negative if the geodesic is not the shortest path (it does not happen on an oblate
        /// spheroid), or because of rounding errors for a very short line.
        if (sig12 < tol2 || m12x >= 0)
        {
            if (sig12 < 3 * tiny || (sig12 < tol0 && (s12x < 0 || m12x < 0)))
                s12x = 0;
            s12x *= b;
        }
        else
        {
            meridian = false;
        }
    }

    if (!meridian && sbet1 == 0 && lon12s >= f * 180)
    {
        /// The points are on the equator, and the geodesic goes along it: it does
        /// if the longitude difference is not more than (1 - f) * 180 degrees.
        calp1 = 0;
        calp2 = 0;
        salp1 = 1;
        salp2 = 1;
        s12x = a * lam12;
        sig12 = lam12 / f1;
        omg12 = sig12;
    }
    else if (!meridian)
    {
        Float64 dnm = 0;
        sig12 = inverseStart(sbet1, cbet1, sbet2, cbet2, lam12, slam12, clam12, salp1, calp1, salp2, calp2, dnm);

        if (sig12 >= 0)
        {
            /// A short line.
            s12x = sig12 * b * dnm;
            omg12 = lam12 / (f1 * dnm);
        }
        else
        {
            /// Newton's method for the azimuth at the first point: Karney, section 4. The range of azimuths
            /// that brackets the solution is kept, and it is bisected if a step is not possible.
            TrialGeodesic trial;
            Float64 salp1a = tiny;
            Float64 calp1a = 1;
            Float64 salp1b = tiny;
            Float64 calp1b = -1;
            /// The mismatch before the last Newton step was already about the precision of the calculations.
            bool tripn = false;
            /// The bracketing range is as small as it can be.
            bool tripb = false;
            for (size_t numit = 0;; ++numit)
            {
                const Float64 v
                    = lambda12(sbet1, cbet1, dn1, sbet2, cbet2, dn2, salp1, calp1, slam12, clam12, numit < maxit1, trial);

                /// The comparison is written so that a NaN ends the loop.
                if (tripb || !(std::fabs(v) >= (tripn ? 8 : 1) * tol0) || numit == maxit2)
                    break;

                if (v > 0 && (numit > maxit1 || calp1 / salp1 > calp1b / salp1b))
                {
                    salp1b = salp1;
                    calp1b = calp1;
                }
                else if (v < 0 && (numit > maxit1 || calp1 / salp1 < calp1a / salp1a))
                {
                    salp1a = salp1;
                    calp1a = calp1;
                }

                if (numit < maxit1 && trial.dlam12 > 0)
                {
                    const Float64 dalp1 = -v / trial.dlam12;
                    if (std::fabs(dalp1) < pi)
                    {
                        const Float64 sdalp1 = std::sin(dalp1);
                        const Float64 cdalp1 = std::cos(dalp1);
                        const Float64 nsalp1 = salp1 * cdalp1 + calp1 * sdalp1;
                        if (nsalp1 > 0)
                        {
                            calp1 = calp1 * cdalp1 - salp1 * sdalp1;
                            salp1 = nsalp1;
                            normalize(salp1, calp1);
                            /// The convergence is not always quadratic, so the mismatch is checked once more.
                            tripn = std::fabs(v) <= 16 * tol0;
                            continue;
                        }
                    }
                }

                /// The derivative is not positive or the new azimuth is out of the range:
                /// take the middle of the bracketing range.
                salp1 = (salp1a + salp1b) / 2;
                calp1 = (calp1a + calp1b) / 2;
                normalize(salp1, calp1);
                tripn = false;
                tripb = std::fabs(salp1a - salp1) + (calp1a - calp1) < tolb || std::fabs(salp1 - salp1b) + (calp1 - calp1b) < tolb;
            }

            salp2 = trial.salp2;
            calp2 = trial.calp2;
            sig12 = trial.sig12;
            Float64 unused = 0;
            lengths(trial.eps, sig12, trial.ssig1, trial.csig1, dn1, trial.ssig2, trial.csig2, dn2, true, false, s12x, unused);
            s12x *= b;
            if (need_area)
            {
                /// omg12 = lam12 - domg12.
                const Float64 sdomg12 = std::sin(trial.domg12);
                const Float64 cdomg12 = std::cos(trial.domg12);
                somg12 = slam12 * cdomg12 - clam12 * sdomg12;
                comg12 = clam12 * cdomg12 + slam12 * sdomg12;
            }
        }
    }

    /// A negative zero becomes positive.
    result.distance = 0 + s12x;

    if (need_area)
    {
        /// Karney (59): the area is c^2 * (alp2 - alp1) plus the series in the arc length.
        const Float64 salp0 = salp1 * cbet1;
        const Float64 calp0 = std::hypot(calp1, salp1 * sbet1);
        Float64 s12_area = 0;
        if (calp0 != 0 && salp0 != 0)
        {
            Float64 ssig1 = sbet1;
            Float64 csig1 = calp1 * cbet1;
            Float64 ssig2 = sbet2;
            Float64 csig2 = calp2 * cbet2;
            const Float64 k2 = sq(calp0) * ep2;
            const Float64 eps = k2 / (2 * (1 + std::sqrt(1 + k2)) + k2);
            const Float64 a4 = sq(a) * calp0 * salp0 * e2;
            normalize(ssig1, csig1);
            normalize(ssig2, csig2);
            Float64 ca[order];
            seriesC4(eps, ca);
            const Float64 b41 = cosSeries(ssig1, csig1, ca, order);
            const Float64 b42 = cosSeries(ssig2, csig2, ca, order);
            s12_area = a4 * (b42 - b41);
        }

        if (!meridian && somg12 == 2)
        {
            somg12 = std::sin(omg12);
            comg12 = std::cos(omg12);
        }

        Float64 alp12 = 0;
        if (!meridian && comg12 > -0.7071 && sbet2 - sbet1 < 1.75)
        {
            /// The longitude and the latitude differences are not too big: the formula for the excess
            /// of a spherical trapezium is more accurate than the difference of the azimuths.
            const Float64 domg12 = 1 + comg12;
            const Float64 dbet1 = 1 + cbet1;
            const Float64 dbet2 = 1 + cbet2;
            alp12 = 2 * std::atan2(somg12 * (sbet1 * dbet2 + sbet2 * dbet1), domg12 * (sbet1 * sbet2 + dbet1 * dbet2));
        }
        else
        {
            Float64 salp12 = salp2 * calp1 - calp2 * salp1;
            Float64 calp12 = calp2 * calp1 + salp2 * salp1;
            /// alp1 = +-180 and alp2 = 0 must give alp12 = -180: do not depend on the sign of the zero.
            if (salp12 == 0 && calp12 < 0)
            {
                salp12 = tiny * calp1;
                calp12 = -1;
            }
            alp12 = std::atan2(salp12, calp12);
        }
        s12_area += c2 * alp12;
        s12_area *= swapp * lonsign * latsign;
        result.area = 0 + s12_area;
    }

    /// Bring the azimuths back from the canonical configuration.
    if (swapp < 0)
    {
        std::swap(salp1, salp2);
        std::swap(calp1, calp2);
    }
    result.sin_azimuth1 = salp1 * (swapp * lonsign);
    result.cos_azimuth1 = calp1 * (swapp * latsign);
    result.sin_azimuth2 = salp2 * (swapp * lonsign);
    result.cos_azimuth2 = calp2 * (swapp * latsign);
}

/// 1 or -1 if the shortest way from the first longitude to the second one crosses the prime meridian eastwards or westwards.
inline int transit(Float64 lon1, Float64 lon2)
{
    Float64 unused = 0;
    const Float64 lon12 = angleDifference(lon1, lon2, unused);
    lon1 = angleNormalize(lon1);
    lon2 = angleNormalize(lon2);
    if (lon12 > 0 && ((lon1 < 0 && lon2 >= 0) || (lon1 > 0 && lon2 == 0)))
        return 1;
    if (lon12 < 0 && lon1 >= 0 && lon2 < 0)
        return -1;
    return 0;
}

}

const Float64 wgs84_area = 4 * pi * c2;

void geodesicInverse(
    Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2, bool with_area, GeodesicInverse & result)
{
    inverse(longitude1, latitude1, longitude2, latitude2, with_area, result);
}

Float64 geodesicInverseDistance(Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2)
{
    GeodesicInverse result;
    inverse(longitude1, latitude1, longitude2, latitude2, false, result);
    return result.distance;
}

Float64 geodesicAngleDegrees(Float64 sine, Float64 cosine)
{
    return atan2Degrees(sine, cosine);
}


GeodesicLine::GeodesicLine(Float64 longitude1, Float64 latitude1, Float64 azimuth1)
{
    Float64 salp1 = 0;
    Float64 calp1 = 0;
    sinCosDegrees(angleRound(angleNormalize(azimuth1)), salp1, calp1);
    init(longitude1, latitude1, salp1, calp1);
}

GeodesicLine::GeodesicLine(Float64 longitude1, Float64 latitude1, Float64 sin_azimuth1, Float64 cos_azimuth1)
{
    init(longitude1, latitude1, sin_azimuth1, cos_azimuth1);
}

void GeodesicLine::init(Float64 longitude1, Float64 latitude1, Float64 salp1, Float64 calp1)
{
    checkInterrupt(32);
    lon1 = longitude1;

    Float64 sbet1 = 0;
    Float64 cbet1 = 0;
    reducedLatitude(angleRound(latitudeFix(latitude1)), sbet1, cbet1);

    /// alp0 is the azimuth of the geodesic where it crosses the equator: sin(alp1) * cos(bet1) = sin(alp0).
    salp0 = salp1 * cbet1;
    calp0 = std::hypot(calp1, salp1 * sbet1);

    /// sig is the arc length and omg is the longitude on the auxiliary sphere, both from the crossing of the equator.
    ssig1 = sbet1;
    somg1 = salp0 * sbet1;
    csig1 = sbet1 != 0 || calp1 != 0 ? cbet1 * calp1 : 1;
    comg1 = csig1;
    normalize(ssig1, csig1);

    const Float64 k2 = sq(calp0) * ep2;
    const Float64 eps = k2 / (2 * (1 + std::sqrt(1 + k2)) + k2);

    a1m1 = seriesA1MinusOne(eps);
    Float64 c1a[order + 1];
    seriesC1(eps, c1a);
    b11 = sinSeries(ssig1, csig1, c1a, order);
    const Float64 s = std::sin(b11);
    const Float64 c = std::cos(b11);
    /// tau1 = sig1 + B11.
    stau1 = ssig1 * c + csig1 * s;
    ctau1 = csig1 * c - ssig1 * s;
    seriesC1p(eps, c1pa);

    seriesC3(eps, c3a);
    a3c = -f * salp0 * seriesA3(eps);
    b31 = sinSeries(ssig1, csig1, c3a, order - 1);
}

void GeodesicLine::position(Float64 distance, Float64 & longitude2, Float64 & latitude2) const
{
    /// The arc length for the distance, by the reverted series: Karney (20), (21).
    const Float64 tau12 = distance / (b * (1 + a1m1));
    const Float64 s = std::sin(tau12);
    const Float64 c = std::cos(tau12);
    const Float64 b12 = -sinSeries(stau1 * c + ctau1 * s, ctau1 * c - stau1 * s, c1pa, order);
    const Float64 sig12 = tau12 - (b12 - b11);
    const Float64 ssig12 = std::sin(sig12);
    const Float64 csig12 = std::cos(sig12);

    const Float64 ssig2 = ssig1 * csig12 + csig1 * ssig12;
    Float64 csig2 = csig1 * csig12 - ssig1 * ssig12;
    const Float64 sbet2 = calp0 * ssig2;
    Float64 cbet2 = std::hypot(salp0, calp0 * csig2);
    if (cbet2 == 0)
    {
        /// The second point is a pole and the geodesic is a meridian.
        cbet2 = tiny;
        csig2 = tiny;
    }

    const Float64 somg2 = salp0 * ssig2;
    const Float64 comg2 = csig2;
    const Float64 omg12 = std::atan2(somg2 * comg1 - comg2 * somg1, comg2 * comg1 + somg2 * somg1);
    const Float64 lam12 = omg12 + a3c * (sig12 + (sinSeries(ssig2, csig2, c3a, order - 1) - b31));
    const Float64 lon12 = lam12 / degree;

    longitude2 = angleNormalize(angleNormalize(lon1) + angleNormalize(lon12));
    latitude2 = atan2Degrees(sbet2, f1 * cbet2);
}

void geodesicDirect(
    Float64 longitude1, Float64 latitude1, Float64 azimuth1, Float64 distance, Float64 & longitude2, Float64 & latitude2)
{
    GeodesicLine line(longitude1, latitude1, azimuth1);
    line.position(distance, longitude2, latitude2);
}


void GeodesicPolygonArea::Accumulator::add(Float64 value)
{
    Float64 u = 0;
    const Float64 z = exactSum(value, error, u);
    sum = exactSum(z, sum, error);
    if (sum == 0)
        sum = u;
    else
        error += u;
}

void GeodesicPolygonArea::add(Float64 longitude, Float64 latitude)
{
    if (count == 0)
    {
        lon0 = longitude;
        lat0 = latitude;
    }
    else
    {
        GeodesicInverse edge;
        inverse(lon, lat, longitude, latitude, true, edge);
        perimeter_sum.add(edge.distance);
        area_sum.add(edge.area);
        crossings += transit(lon, longitude);
    }
    lon = longitude;
    lat = latitude;
    ++count;
}

Float64 GeodesicPolygonArea::signedArea() const
{
    if (count < 2)
        return 0;

    GeodesicInverse edge;
    inverse(lon, lat, lon0, lat0, true, edge);
    Accumulator area = area_sum;
    area.add(edge.area);
    const Int64 all_crossings = crossings + transit(lon, lon0);

    /// The sum is the area between the boundary and the equator. If the boundary goes around a pole
    /// (it crosses the prime meridian an odd number of times), half of the area of the spheroid is missing.
    const Float64 area0 = wgs84_area;
    area.sum = std::remainder(area.sum, area0);
    area.add(0.0);
    if (all_crossings & 1)
        area.add((area.sum < 0 ? 1 : -1) * area0 / 2);

    /// The sum is positive for a clockwise ring.
    area.sum = -area.sum;
    area.error = -area.error;

    if (area.sum > area0 / 2)
        area.add(-area0);
    else if (area.sum <= -area0 / 2)
        area.add(area0);
    return 0 + area.sum;
}

Float64 GeodesicPolygonArea::perimeter() const
{
    if (count < 2)
        return 0;
    Accumulator sum = perimeter_sum;
    sum.add(geodesicInverseDistance(lon, lat, lon0, lat0));
    return sum.sum;
}

}
