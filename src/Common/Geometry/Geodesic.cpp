#include <Common/Geometry/Geodesic.h>

#include <Common/Geometry/Math.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <numbers>
#include <utility>

/** The inverse geodesic problem on the WGS 84 spheroid: the distance between two points.
  *
  * The algorithm is from C. F. F. Karney, "Algorithms for geodesics", J. Geodesy 87, 43-55 (2013),
  * https://doi.org/10.1007/s00190-012-0578-z (its equations are referred to below as "Karney (N)"),
  * with the series extended to the 8-th order, as GeographicLib has them (it is the implementation by the author
  * of the paper, https://geographiclib.sourceforge.io, under the MIT license).
  *
  * Boost.Geometry has a version of this algorithm, `strategy::karney`, and this implementation reproduces its results
  * bit for bit. It defines most of the details:
  * - every floating-point operation has the same operands and is done in the same order as there. Do not rearrange
  *   the expressions, do not replace a division by a multiplication, do not replace the functions of the standard library;
  * - where Boost.Geometry deviates from GeographicLib, the deviation is kept: see `meridianArc`, `reducedLength`,
  *   `normalizeAngle`, `max_iterations`;
  * - what depends only on the spheroid is calculated at compile time. It is done with the same operations,
  *   so the values are the same as if they were calculated at run time;
  * - the result is NaN for some valid coordinates, see the comment in the header.
  */

/// A multiplication and an addition must not be contracted to one fused operation: it changes the results.
/// ClickHouse is compiled with `-ffp-contract=off`; this keeps the code correct with the default setting of the compiler as well.
#pragma STDC FP_CONTRACT OFF

namespace DB::Geo
{

namespace
{

constexpr Float64 pi = std::numbers::pi;
constexpr Float64 half_pi = pi / 2;
constexpr Float64 two_pi = 2 * pi;
constexpr Float64 degrees_to_radians = pi / 180.0;
constexpr Float64 radians_to_degrees = 180.0 / pi;

constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();
/// The square root of the epsilon.
constexpr Float64 sqrt_epsilon = 0x1p-26;
/// The square root of the smallest normal number: it stands for a zero that can be divided by.
constexpr Float64 tiny = 0x1p-511;

/// The equatorial and the polar radius of the WGS 84 spheroid in meters.
constexpr Float64 equatorial_radius = 6378137.0;
constexpr Float64 polar_radius = 6356752.3142451793;
/// The flattening f; the third flattening n; the square of the second eccentricity e'^2.
constexpr Float64 flattening = (equatorial_radius - polar_radius) / equatorial_radius;
constexpr Float64 one_minus_flattening = 1 - flattening;
constexpr Float64 third_flattening = flattening / (2 - flattening);
constexpr Float64 second_eccentricity_squared = flattening * (2 - flattening) / (one_minus_flattening * one_minus_flattening);

constexpr Float64 sqr(Float64 x)
{
    return x * x;
}

/// The value of the polynomial with the coefficients `coefficients[0]`, ..., `coefficients[size - 1]`,
/// from the lowest degree to the highest.
constexpr Float64 polynomial(Float64 x, const Float64 * coefficients, size_t size)
{
    Float64 res = 0;
    for (size_t i = size; i != 0; --i)
        res = res * x + coefficients[i - 1];
    return res;
}


/// The integrals of the algorithm are series in sin(2 * k * sigma), whose coefficients are polynomials in a small parameter,
/// eps. The series are truncated after the term of this order.
constexpr size_t series_order = 8;

/// The coefficients of sin(2 * k * sigma) for k = 1, ..., N are the elements 1, ..., N of an array; the element 0 is not used.
template <size_t N>
using SeriesCoefficients = std::array<Float64, N + 1>;

/// The sum of `coefficients[k] * sin(2 * k * x)` for k = 1, ..., `Size - 1` by Clenshaw summation.
template <size_t Size>
inline Float64 sinSeries(Float64 sin_x, Float64 cos_x, const std::array<Float64, Size> & coefficients)
{
    size_t count = Size - 1;
    size_t index = Size;
    Float64 ar = 2 * (cos_x - sin_x) * (cos_x + sin_x);
    Float64 k0 = 0;
    if (count & 1)
    {
        --index;
        k0 = coefficients[index];
    }
    Float64 k1 = 0;
    for (size_t i = count / 2; i != 0; --i)
    {
        --index;
        k1 = ar * k0 - k1 + coefficients[index];
        --index;
        k0 = ar * k1 - k0 + coefficients[index];
    }
    return 2 * sin_x * cos_x * k0;
}

/// A1 - 1, Karney (17). The distance along a geodesic is b * A1 * (sigma + B1(sigma)), where B1 is the series
/// with the coefficients C1, Karney (15).
constexpr Float64 seriesA1MinusOne(Float64 eps)
{
    Float64 eps2 = sqr(eps);
    Float64 t = eps2 * (eps2 * (eps2 * (25 * eps2 + 64) + 256) + 4096) / 16384;
    return (t + eps) / (1 - eps);
}

/// C1, Karney (18).
constexpr SeriesCoefficients<series_order> seriesC1(Float64 eps)
{
    SeriesCoefficients<series_order> c{};
    Float64 eps2 = sqr(eps);
    Float64 d = eps;
    c[1] = d * (eps2 * (eps2 * (19 * eps2 - 64) + 384) - 1024) / 2048;
    d *= eps;
    c[2] = d * (eps2 * (eps2 * (7 * eps2 - 18) + 128) - 256) / 4096;
    d *= eps;
    c[3] = d * ((72 - 9 * eps2) * eps2 - 128) / 6144;
    d *= eps;
    c[4] = d * ((96 - 11 * eps2) * eps2 - 160) / 16384;
    d *= eps;
    c[5] = d * (35 * eps2 - 56) / 10240;
    d *= eps;
    c[6] = d * (9 * eps2 - 14) / 4096;
    d *= eps;
    c[7] = -33 * d / 14336;
    d *= eps;
    c[8] = -429 * d / 262144;
    return c;
}

/// A2 - 1, Karney (42): the second integral, which the reduced length needs, is A2 * (sigma + B2(sigma)).
constexpr Float64 seriesA2MinusOne(Float64 eps)
{
    Float64 eps2 = sqr(eps);
    Float64 t = eps2 * (eps2 * ((-375 * eps2 - 704) * eps2 - 1792) - 12288) / 16384;
    return (t - eps) / (1 + eps);
}

/// C2, Karney (43).
constexpr SeriesCoefficients<series_order> seriesC2(Float64 eps)
{
    SeriesCoefficients<series_order> c{};
    Float64 eps2 = sqr(eps);
    Float64 d = eps;
    c[1] = d * (eps2 * (eps2 * (41 * eps2 + 64) + 128) + 1024) / 2048;
    d *= eps;
    c[2] = d * (eps2 * (eps2 * (47 * eps2 + 70) + 128) + 768) / 4096;
    d *= eps;
    c[3] = d * (eps2 * (69 * eps2 + 120) + 640) / 6144;
    d *= eps;
    c[4] = d * (eps2 * (133 * eps2 + 224) + 1120) / 16384;
    d *= eps;
    c[5] = d * (105 * eps2 + 504) / 10240;
    d *= eps;
    c[6] = d * (33 * eps2 + 154) / 4096;
    d *= eps;
    c[7] = 429 * d / 14336;
    d *= eps;
    c[8] = 6435 * d / 262144;
    return c;
}

/// A3, Karney (24), is a polynomial in eps: here are its coefficients for the third flattening `n`.
/// The longitude differs from the longitude on the auxiliary sphere by f * sin(alpha0) * A3 * (sigma + B3(sigma)).
constexpr std::array<Float64, series_order> seriesA3Polynomial(Float64 n)
{
    std::array<Float64, series_order> c{};
    c[0] = 1;
    c[1] = (n - 1) / 2;
    c[2] = (n * (3 * n - 1) - 2) / 8;
    c[3] = (n * (n * (5 * n - 1) - 3) - 1) / 16;
    c[4] = (n * ((-5 * n - 20) * n - 4) - 6) / 128;
    c[5] = ((-5 * n - 10) * n - 6) / 256;
    c[6] = (-15 * n - 20) / 1024;
    c[7] = -25.0 / 2048;
    return c;
}

/// C3, Karney (25): the k-th coefficient is eps^k multiplied by a polynomial in eps of `series_order - k` terms.
/// Here are the coefficients of these polynomials for the third flattening `n`, one polynomial after another.
constexpr size_t series_c3_polynomials_size = series_order * (series_order - 1) / 2;

constexpr std::array<Float64, series_c3_polynomials_size> seriesC3Polynomials(Float64 n)
{
    std::array<Float64, series_c3_polynomials_size> c{};
    Float64 n2 = sqr(n);
    c[0] = (1 - n) / 4;
    c[1] = (1 - n2) / 8;
    c[2] = (n * ((-5 * n - 1) * n + 3) + 3) / 64;
    c[3] = (n * ((2 - 2 * n) * n + 2) + 5) / 128;
    c[4] = (n * (3 * n + 11) + 12) / 512;
    c[5] = (10 * n + 21) / 1024;
    c[6] = 243.0 / 16384;
    c[7] = ((n - 3) * n + 2) / 32;
    c[8] = (n * (n * (2 * n - 3) - 2) + 3) / 64;
    c[9] = (n * ((-6 * n - 9) * n + 2) + 6) / 256;
    c[10] = ((1 - 2 * n) * n + 5) / 256;
    c[11] = (69 * n + 108) / 8192;
    c[12] = 187.0 / 16384;
    c[13] = (n * ((5 - n) * n - 9) + 5) / 192;
    c[14] = (n * (n * (10 * n - 6) - 10) + 9) / 384;
    c[15] = ((-77 * n - 8) * n + 42) / 3072;
    c[16] = (12 - n) / 1024;
    c[17] = 139.0 / 16384;
    c[18] = (n * ((20 - 7 * n) * n - 28) + 14) / 1024;
    c[19] = ((-7 * n - 40) * n + 28) / 2048;
    c[20] = (72 - 43 * n) / 8192;
    c[21] = 127.0 / 16384;
    c[22] = (n * (75 * n - 90) + 42) / 5120;
    c[23] = (9 - 15 * n) / 1024;
    c[24] = 99.0 / 16384;
    c[25] = (44 - 99 * n) / 8192;
    c[26] = 99.0 / 16384;
    c[27] = 429.0 / 114688;
    return c;
}

/// The series that depend only on the spheroid.
constexpr Float64 a1_minus_one_of_third_flattening = seriesA1MinusOne(third_flattening);
constexpr SeriesCoefficients<series_order> c1_of_third_flattening = seriesC1(third_flattening);
constexpr std::array<Float64, series_order> a3_polynomial = seriesA3Polynomial(third_flattening);
constexpr std::array<Float64, series_c3_polynomials_size> c3_polynomials = seriesC3Polynomials(third_flattening);

inline Float64 seriesA3(Float64 eps)
{
    return polynomial(eps, a3_polynomial.data(), a3_polynomial.size());
}

/// C3 for `eps`: the coefficients of sin(2 * k * sigma) for k = 1, ..., `series_order - 1`.
inline SeriesCoefficients<series_order - 1> seriesC3(Float64 eps)
{
    SeriesCoefficients<series_order - 1> c{};
    Float64 multiplier = 1;
    size_t offset = 0;
    for (size_t k = 1; k < series_order; ++k)
    {
        size_t size = series_order - k;
        multiplier *= eps;
        c[k] = multiplier * polynomial(eps, c3_polynomials.data() + offset, size);
        offset += size;
    }
    return c;
}


/// The length of the arc of a meridian from the equator to a latitude in radians, as a series in the third flattening
/// up to the 5-th order (see https://en.wikipedia.org/wiki/Meridian_arc).
/// Boost.Geometry calculates with it, and not with Karney's algorithm, the distance between points of one meridian.
/// The coefficient of the latitude lacks the term n^4 / 64, so the error is up to 2.5 micrometers,
/// and two of the constants have only 9 digits (they are 35/48 and 175/768).
struct MeridianArcSeries
{
    Float64 scale = 0;
    Float64 c0 = 0;
    Float64 c2 = 0;
    Float64 c4 = 0;
    Float64 c6 = 0;
    Float64 c8 = 0;
    Float64 c10 = 0;
};

constexpr MeridianArcSeries makeMeridianArcSeries()
{
    MeridianArcSeries res;
    Float64 n = third_flattening;
    res.scale = equatorial_radius / (1 + n);
    res.c0 = 1;
    res.c2 = -1.5 * n;
    Float64 n2 = n * n;
    res.c0 += 0.25 * n2;
    res.c4 = 0.9375 * n2;
    Float64 n3 = n2 * n;
    res.c2 += 0.1875 * n3;
    res.c6 = -0.729166667 * n3;
    Float64 n4 = n2 * n2;
    res.c4 -= 0.234375 * n4;
    res.c8 = 0.615234375 * n4;
    Float64 n5 = n4 * n;
    res.c6 += 0.227864583 * n5;
    res.c10 = -0.54140625 * n5;
    return res;
}

constexpr MeridianArcSeries meridian_arc_series = makeMeridianArcSeries();

inline Float64 meridianArc(Float64 latitude)
{
    const MeridianArcSeries & s = meridian_arc_series;
    return s.scale
        * (s.c0 * latitude + s.c2 * std::sin(2 * latitude) + s.c4 * std::sin(4 * latitude) + s.c6 * std::sin(6 * latitude)
            + s.c8 * std::sin(8 * latitude) + s.c10 * std::sin(10 * latitude));
}


/// `sqrt(x * x + y * y)` that does not overflow. It is not `std::hypot`: the last bit of the result can differ.
inline Float64 hypotenuse(Float64 x, Float64 y)
{
    x = std::fabs(x);
    y = std::fabs(y);
    if (y > x)
        std::swap(x, y);
    if (x * epsilon >= y)
        return x;
    Float64 ratio = y / x;
    return x * std::sqrt(1 + ratio * ratio);
}

inline void normalizeUnitVector(Float64 & x, Float64 & y)
{
    Float64 h = hypotenuse(x, y);
    x /= h;
    y /= h;
}

/// The sine and the cosine of an angle in degrees. The angle is reduced to [-45, 45] before the conversion to radians,
/// so the values for the multiples of 90 degrees are exact.
inline void sinCosDegrees(Float64 x, Float64 & sin_x, Float64 & cos_x)
{
    /// `fmod` returns its first argument if it is less than the second one by magnitude: it is the usual case,
    /// and a branch that is expected not to be taken makes the compiler really skip the call.
    Float64 remainder = x;
    if (!(std::fabs(x) < 360)) [[unlikely]]
        remainder = std::fmod(x, 360.0);

    Float64 quotient = std::floor(remainder / 90.0 + 0.5);
    remainder -= 90.0 * quotient;
    remainder *= degrees_to_radians;

    Float64 s = std::sin(remainder);
    Float64 c = std::cos(remainder);

    /// The quotient is within [-4, 4] for a finite `x`. For a NaN or infinite `x` it cannot be converted to an integer,
    /// and the results are NaN for any quadrant.
    int quadrant = std::isfinite(quotient) ? static_cast<int>(quotient) : 0;
    switch (static_cast<unsigned>(quadrant) & 3U)
    {
        case 0U:
            sin_x = s;
            cos_x = c;
            break;
        case 1U:
            sin_x = c;
            cos_x = -s;
            break;
        case 2U:
            sin_x = -s;
            cos_x = -c;
            break;
        default:
            sin_x = -c;
            cos_x = s;
            break;
    }

    /// Make a negative zero positive: only the sine of a negative zero is a negative zero.
    if (x != 0)
    {
        sin_x += 0.0;
        cos_x += 0.0;
    }
}

/// Rounds an angle in degrees that is less than 1/16 by magnitude to a multiple of 2^-57,
/// so that a point very close to the equator is on it.
inline Float64 roundAngle(Float64 x)
{
    constexpr Float64 z = 1.0 / 16;
    if (x == 0)
        return 0;
    Float64 y = std::fabs(x);
    /// It is not `y`: the subtractions round it.
    y = y < z ? z - (z - y) : y;
    return x < 0 ? -y : y;
}

/// Brings an angle to the range (-half_period, half_period]. An angle that is equal to an end of the range
/// within the tolerance of `Math::equals` becomes `half_period`: this is how Boost.Geometry normalizes a longitude,
/// while GeographicLib has no tolerance here.
inline void normalizeAngle(Float64 & angle, Float64 half_period, Float64 period)
{
    if (Math::equals(std::fabs(angle), half_period))
    {
        angle = half_period;
    }
    else if (angle > half_period)
    {
        angle = std::fmod(angle + half_period, period) - half_period;
        if (Math::equals(angle, -half_period))
            angle = half_period;
    }
    else if (angle < -half_period)
    {
        angle = std::fmod(angle - half_period, period) + half_period;
    }
}

/// The sum of two numbers and its rounding error: `a + b` is exactly `sum + error`.
struct ExactSum
{
    Float64 sum;
    Float64 error;
};

inline ExactSum twoSum(Float64 a, Float64 b)
{
    Float64 x = a + b;
    Float64 b_virtual = x - a;
    Float64 a_virtual = x - b_virtual;
    Float64 b_roundoff = b - b_virtual;
    Float64 a_roundoff = a - a_virtual;
    return {x, a_roundoff + b_roundoff};
}

/// `std::remainder(x, 360)`. It is `x` if |x| <= 180 (in the halfway cases the quotient is rounded to the even number, zero),
/// so the function is not called for the longitudes in the usual range.
inline Float64 remainderOfTurn(Float64 x)
{
    return std::fabs(x) <= 180 ? x : std::remainder(x, 360.0);
}

/// The difference of two longitudes in degrees, reduced to (-180, 180], with its rounding error.
inline ExactSum longitudeDifference(Float64 longitude1, Float64 longitude2)
{
    ExactSum res = twoSum(remainderOfTurn(-longitude1), remainderOfTurn(longitude2));
    normalizeAngle(res.sum, 180.0, 360.0);
    return twoSum(res.sum == 180 && res.error > 0 ? -180.0 : res.sum, res.error);
}


/// The reduced latitudes of the ends of a geodesic, beta1 and beta2: tan(beta) = (1 - f) * tan(latitude), Karney (6).
/// The points are in the canonical configuration, Karney (44): beta1 <= 0 and beta1 <= beta2 <= -beta1.
struct Latitudes
{
    Float64 sin_beta1 = 0;
    Float64 cos_beta1 = 0;
    Float64 sin_beta2 = 0;
    Float64 cos_beta2 = 0;
    /// sqrt(1 + e'^2 * sin(beta)^2).
    Float64 dn1 = 0;
    Float64 dn2 = 0;
};

/// The sine and the cosine of the reduced latitude for a latitude in degrees.
inline void reducedLatitude(Float64 latitude, Float64 & sin_beta, Float64 & cos_beta)
{
    sinCosDegrees(latitude, sin_beta, cos_beta);
    sin_beta *= one_minus_flattening;
    normalizeUnitVector(sin_beta, cos_beta);
    /// The cosine is a divisor, so it is not zero at a pole. A NaN becomes `tiny` as well.
    cos_beta = std::max(tiny, cos_beta);
}

/// For latitudes in degrees that are already in the canonical configuration.
inline Latitudes reducedLatitudes(Float64 latitude1, Float64 latitude2)
{
    Latitudes lat;
    reducedLatitude(latitude1, lat.sin_beta1, lat.cos_beta1);
    reducedLatitude(latitude2, lat.sin_beta2, lat.cos_beta2);

    /// If the latitudes are symmetric or equal up to the rounding errors, make the reduced latitudes exactly so.
    /// Which of the differences is the sensitive measure of it depends on the latitude.
    if (lat.cos_beta1 < -lat.sin_beta1)
    {
        if (lat.cos_beta1 == lat.cos_beta2)
            lat.sin_beta2 = lat.sin_beta2 < 0 ? lat.sin_beta1 : -lat.sin_beta1;
    }
    else
    {
        if (std::fabs(lat.sin_beta2) == -lat.sin_beta1)
            lat.cos_beta2 = lat.cos_beta1;
    }

    lat.dn1 = std::sqrt(1 + second_eccentricity_squared * sqr(lat.sin_beta1));
    lat.dn2 = std::sqrt(1 + second_eccentricity_squared * sqr(lat.sin_beta2));
    return lat;
}

/// The arc of a great circle on the auxiliary sphere that corresponds to a geodesic.
struct Arc
{
    /// The length of the arc.
    Float64 sigma12 = 0;
    /// The ends of the arc, as the arc lengths from the point where the great circle crosses the equator northwards.
    Float64 sin_sigma1 = 0;
    Float64 cos_sigma1 = 0;
    Float64 sin_sigma2 = 0;
    Float64 cos_sigma2 = 0;
    /// The expansion parameter of the series, Karney (16).
    Float64 eps = 0;
};

/// The length of the geodesic in units of the polar radius, Karney (7), (15),
/// by the series for the parameter that `a1_minus_one` and `c1` were calculated for.
inline Float64 arcDistance(const Arc & arc, Float64 a1_minus_one, const SeriesCoefficients<series_order> & c1)
{
    Float64 b1 = sinSeries(arc.sin_sigma2, arc.cos_sigma2, c1) - sinSeries(arc.sin_sigma1, arc.cos_sigma1, c1);
    return (a1_minus_one + 1) * (arc.sigma12 + b1);
}

/// The reduced length of the geodesic in units of the polar radius, Karney (38), (40). The difference of the two integrals
/// in it is summed up as one series with the coefficients A1 * C1 - A2 * C2.
///
/// The coefficients C1 here should be the ones for `eps` of the geodesic, but Boost.Geometry takes the ones
/// for the third flattening, so the value is approximate. It is used only as the derivative in Newton's method,
/// so the method converges to the same solution in more iterations; but the azimuth after every iteration,
/// the number of iterations and the last bits of the distance depend on it.
inline Float64 reducedLength(const Latitudes & lat, const Arc & arc)
{
    SeriesCoefficients<series_order> c = seriesC2(arc.eps);
    Float64 a1 = seriesA1MinusOne(arc.eps);
    Float64 a2 = seriesA2MinusOne(arc.eps);
    Float64 a12 = a1 - a2;
    a2 += 1;
    a1 += 1;
    for (size_t i = 1; i <= series_order; ++i)
        c[i] = a1 * c1_of_third_flattening[i] - a2 * c[i];

    Float64 j12 = a12 * arc.sigma12 + (sinSeries(arc.sin_sigma2, arc.cos_sigma2, c) - sinSeries(arc.sin_sigma1, arc.cos_sigma1, c));

    return lat.dn2 * (arc.cos_sigma1 * arc.sin_sigma2) - lat.dn1 * (arc.sin_sigma1 * arc.cos_sigma2)
        - arc.cos_sigma1 * arc.cos_sigma2 * j12;
}

/// The positive root of the equation k^4 + 2 * k^3 - (x^2 + y^2 - 1) * k^2 - 2 * y^2 * k - y^2 = 0, Karney (55).
inline Float64 astroid(Float64 x, Float64 y)
{
    Float64 p = sqr(x);
    Float64 q = sqr(y);
    Float64 r = (p + q - 1) / 6;

    /// y = 0 and |x| <= 1.
    if (q == 0 && r <= 0)
        return 0;

    Float64 s = p * q / 4;
    Float64 r2 = sqr(r);
    Float64 r3 = r * r2;
    /// It is zero on the evolute of the astroid.
    Float64 discriminant = s * (s + 2 * r3);
    Float64 u = r;

    if (discriminant >= 0)
    {
        Float64 t3 = s + r3;
        /// The sign of the square root that does not lead to a cancellation.
        t3 += t3 < 0 ? -std::sqrt(discriminant) : std::sqrt(discriminant);
        Float64 t = std::cbrt(t3);
        u += t + (t != 0 ? r2 / t : 0);
    }
    else
    {
        Float64 angle = std::atan2(std::sqrt(-discriminant), -(s + r3));
        u += 2 * r * std::cos(angle / 3);
    }

    Float64 v = std::sqrt(sqr(u) + q);
    Float64 uv = u < 0 ? q / (v - u) : u + v;
    Float64 w = (uv - q) / (2 * v);
    return uv / (std::sqrt(uv + sqr(w)) + w);
}

/// The first approximation of the azimuth at the first point, alpha1, for Newton's method: Karney, section 5.
/// `lam12` is the longitude difference in radians.
///
/// If the points are so close that the distance is known without iterations, returns the length of the arc
/// on the auxiliary sphere, and `dnm` is the factor that converts it to the distance in units of the polar radius.
/// Otherwise returns a negative number.
inline Float64 startingAzimuth(
    const Latitudes & lat, Float64 lam12, Float64 sin_lam12, Float64 cos_lam12, Float64 & sin_alpha1, Float64 & cos_alpha1, Float64 & dnm)
{
    /// The tolerances are the ones of GeographicLib. The last one is for a geodesic of about 0.2 m.
    constexpr Float64 tol1 = 200 * epsilon;
    constexpr Float64 x_threshold = 1000 * sqrt_epsilon;
    const Float64 etol2 = 0.1 * sqrt_epsilon / std::sqrt(flattening * (1 - flattening / 2) / 2);

    Float64 sin_beta1 = lat.sin_beta1;
    Float64 cos_beta1 = lat.cos_beta1;
    Float64 sin_beta2 = lat.sin_beta2;
    Float64 cos_beta2 = lat.cos_beta2;

    Float64 sigma12 = -1;

    /// beta2 - beta1 and beta2 + beta1.
    Float64 sin_beta12 = sin_beta2 * cos_beta1 - cos_beta2 * sin_beta1;
    Float64 cos_beta12 = cos_beta2 * cos_beta1 + sin_beta2 * sin_beta1;
    Float64 sin_beta12a = sin_beta2 * cos_beta1 + cos_beta2 * sin_beta1;

    bool short_line = cos_beta12 >= 0 && sin_beta12 < 0.5 && cos_beta2 * lam12 < 0.5;

    /// The difference of the longitudes on the auxiliary sphere: on a sphere it is the longitude difference.
    Float64 sin_omega12 = 0;
    Float64 cos_omega12 = 0;
    if (short_line)
    {
        /// For a short line, the spheroid is close to a sphere with the radius of curvature at the middle latitude.
        Float64 sin_beta_m2 = sqr(sin_beta1 + sin_beta2);
        sin_beta_m2 /= sin_beta_m2 + sqr(cos_beta1 + cos_beta2);
        dnm = std::sqrt(1 + second_eccentricity_squared * sin_beta_m2);
        Float64 omega12 = lam12 / (one_minus_flattening * dnm);
        sin_omega12 = std::sin(omega12);
        cos_omega12 = std::cos(omega12);
    }
    else
    {
        sin_omega12 = sin_lam12;
        cos_omega12 = cos_lam12;
    }

    /// The azimuth and the arc length of the great circle on a sphere.
    sin_alpha1 = cos_beta2 * sin_omega12;
    cos_alpha1 = cos_omega12 >= 0
        ? sin_beta12 + cos_beta2 * sin_beta1 * sqr(sin_omega12) / (1 + cos_omega12)
        : sin_beta12a - cos_beta2 * sin_beta1 * sqr(sin_omega12) / (1 - cos_omega12);

    Float64 sin_sigma12 = hypotenuse(sin_alpha1, cos_alpha1);
    Float64 cos_sigma12 = sin_beta1 * sin_beta2 + cos_beta1 * cos_beta2 * cos_omega12;

    if (short_line && sin_sigma12 < etol2)
    {
        sigma12 = std::atan2(sin_sigma12, cos_sigma12);
    }
    else if (cos_sigma12 >= 0 || sin_sigma12 >= 6 * third_flattening * pi * sqr(cos_beta1))
    {
        /// The points are not close to antipodal: the azimuth on a sphere is a good approximation.
    }
    else
    {
        /// The points are nearly antipodal. Let the origin of the plane (x, y) be the point that is antipodal
        /// to the first one, and the longitude and the latitude be scaled so that the astroid, the envelope of the geodesics
        /// from the first point, has the unit size: Karney (53).
        Float64 lam12x = std::atan2(-sin_lam12, -cos_lam12);

        Float64 k2 = sqr(sin_beta1) * second_eccentricity_squared;
        Float64 eps = k2 / (2 * (1 + std::sqrt(1 + k2)) + k2);

        Float64 lambda_scale = flattening * cos_beta1 * seriesA3(eps) * pi;
        Float64 beta_scale = lambda_scale * cos_beta1;

        Float64 x = lam12x / lambda_scale;
        Float64 y = sin_beta12a / beta_scale;

        if (y > -tol1 && x > -1 - x_threshold)
        {
            /// The second point is on the line where the geodesics that go eastwards and westwards meet.
            sin_alpha1 = std::min(1.0, -x);
            cos_alpha1 = -std::sqrt(1 - sqr(sin_alpha1));
        }
        else
        {
            Float64 k = astroid(x, y);
            Float64 omega12a = lambda_scale * (-x * k / (1 + k));
            sin_omega12 = std::sin(omega12a);
            cos_omega12 = -std::cos(omega12a);

            /// The azimuth on a sphere for this difference of the longitudes on the auxiliary sphere.
            sin_alpha1 = cos_beta2 * sin_omega12;
            cos_alpha1 = sin_beta12a - cos_beta2 * sin_beta1 * sqr(sin_omega12) / (1 - cos_omega12);
        }
    }

    /// The comparison is written so that a NaN goes to the first branch.
    if (!(sin_alpha1 <= 0))
    {
        normalizeUnitVector(sin_alpha1, cos_alpha1);
    }
    else
    {
        sin_alpha1 = 1;
        cos_alpha1 = 0;
    }

    return sigma12;
}

/// The geodesic that leaves the first point with the azimuth alpha1 reaches the latitude of the second point
/// at some longitude. Returns the difference between this longitude and the longitude of the second point
/// (`sin_lam12` and `cos_lam12` are of the longitude difference of the points): Karney, section 4.
/// It is zero for the geodesic between the points. Sets `arc` to the arc of the geodesic with this azimuth
/// and `cos_alpha2` to the cosine of its azimuth at the second point.
inline Float64 longitudeMismatch(
    const Latitudes & lat, Float64 sin_alpha1, Float64 cos_alpha1, Float64 sin_lam12, Float64 cos_lam12, Arc & arc, Float64 & cos_alpha2)
{
    Float64 sin_beta1 = lat.sin_beta1;
    Float64 cos_beta1 = lat.cos_beta1;
    Float64 sin_beta2 = lat.sin_beta2;
    Float64 cos_beta2 = lat.cos_beta2;

    /// The geodesic along the equator is a degenerate case.
    if (sin_beta1 == 0 && cos_alpha1 == 0)
        cos_alpha1 = -tiny;

    /// alpha0 is the azimuth of the geodesic where it crosses the equator.
    Float64 sin_alpha0 = sin_alpha1 * cos_beta1;
    Float64 cos_alpha0 = hypotenuse(cos_alpha1, sin_alpha1 * sin_beta1);

    /// sigma is the arc length and omega is the longitude on the auxiliary sphere, both from the crossing of the equator.
    Float64 sin_sigma1 = sin_beta1;
    Float64 sin_omega1 = sin_alpha0 * sin_beta1;
    Float64 cos_sigma1 = cos_alpha1 * cos_beta1;
    Float64 cos_omega1 = cos_sigma1;
    normalizeUnitVector(sin_sigma1, cos_sigma1);

    /// The azimuth at the second point, Karney (45). If the latitudes are symmetric or equal, so are the azimuths.
    cos_alpha2 = (cos_beta2 != cos_beta1 || std::fabs(sin_beta2) != -sin_beta1)
        ? std::sqrt(sqr(cos_alpha1 * cos_beta1)
            + (cos_beta1 < -sin_beta1
                ? (cos_beta2 - cos_beta1) * (cos_beta1 + cos_beta2)
                : (sin_beta1 - sin_beta2) * (sin_beta1 + sin_beta2))) / cos_beta2
        : std::fabs(cos_alpha1);

    Float64 sin_sigma2 = sin_beta2;
    Float64 sin_omega2 = sin_alpha0 * sin_beta2;
    Float64 cos_sigma2 = cos_alpha2 * cos_beta2;
    Float64 cos_omega2 = cos_sigma2;
    normalizeUnitVector(sin_sigma2, cos_sigma2);

    /// sigma2 - sigma1 and omega2 - omega1 are in [0, pi].
    arc.sigma12 = std::atan2(
        std::max(0.0, cos_sigma1 * sin_sigma2 - sin_sigma1 * cos_sigma2), cos_sigma1 * cos_sigma2 + sin_sigma1 * sin_sigma2);

    Float64 sin_omega12 = std::max(0.0, cos_omega1 * sin_omega2 - sin_omega1 * cos_omega2);
    Float64 cos_omega12 = cos_omega1 * cos_omega2 + sin_omega1 * sin_omega2;

    /// omega12 minus the longitude difference of the points.
    Float64 eta = std::atan2(sin_omega12 * cos_lam12 - cos_omega12 * sin_lam12, cos_omega12 * cos_lam12 + sin_omega12 * sin_lam12);

    Float64 k2 = sqr(cos_alpha0) * second_eccentricity_squared;
    arc.eps = k2 / (2 * (1 + std::sqrt(1 + k2)) + k2);
    arc.sin_sigma1 = sin_sigma1;
    arc.cos_sigma1 = cos_sigma1;
    arc.sin_sigma2 = sin_sigma2;
    arc.cos_sigma2 = cos_sigma2;

    /// The longitude difference of the geodesic minus omega12, Karney (8), (23).
    SeriesCoefficients<series_order - 1> c3 = seriesC3(arc.eps);
    Float64 b312 = sinSeries(sin_sigma2, cos_sigma2, c3) - sinSeries(sin_sigma1, cos_sigma1, c3);
    Float64 diff_omega12 = -flattening * seriesA3(arc.eps) * sin_alpha0 * (arc.sigma12 + b312);

    return eta + diff_omega12;
}

/// The derivative of the result of `longitudeMismatch` by alpha1, Karney (46).
inline Float64 longitudeMismatchDerivative(const Latitudes & lat, const Arc & arc, Float64 cos_alpha2)
{
    if (cos_alpha2 == 0)
        return -2 * one_minus_flattening * lat.dn1 / lat.sin_beta1;
    return reducedLength(lat, arc) * (one_minus_flattening / (cos_alpha2 * lat.cos_beta2));
}

/// The number of iterations is limited as in Boost.Geometry
/// (GeographicLib takes here the number of bits of the mantissa instead of the number of bits of `size_t`).
constexpr size_t max_iterations = 20 + std::numeric_limits<size_t>::digits + 10;

/// Finds the azimuth at the first point with which the geodesic reaches the second point, by Newton's method
/// from the approximation `sin_alpha1`, `cos_alpha1`: Karney, section 4. Returns the arc of this geodesic.
///
/// The method converges in a few iterations for almost all pairs of points (the header tells about the exceptions).
/// If a step is not possible, the range of azimuths that brackets the solution is bisected instead.
inline Arc solveForAzimuth(const Latitudes & lat, Float64 sin_lam12, Float64 cos_lam12, Float64 sin_alpha1, Float64 cos_alpha1)
{
    constexpr Float64 tolerance = epsilon;
    constexpr Float64 bisection_tolerance = epsilon * sqrt_epsilon;

    Arc arc;

    /// The bracketing range.
    Float64 sin_alpha1a = tiny;
    Float64 cos_alpha1a = 1;
    Float64 sin_alpha1b = tiny;
    Float64 cos_alpha1b = -1;

    /// The mismatch before the last Newton step was already about the precision of the calculations.
    bool almost_converged = false;
    /// The bracketing range is as small as it can be.
    bool bisection_finished = false;

    for (size_t iteration = 0; iteration < max_iterations; ++iteration)
    {
        Float64 cos_alpha2 = 0;
        Float64 mismatch = longitudeMismatch(lat, sin_alpha1, cos_alpha1, sin_lam12, cos_lam12, arc, cos_alpha2);

        /// The comparison is written so that a NaN ends the loop.
        if (bisection_finished || !(std::fabs(mismatch) >= (almost_converged ? 8 : 1) * tolerance))
            break;

        /// It is calculated only now: it takes a third of the time of an iteration, and the last one does not need it.
        Float64 derivative = longitudeMismatchDerivative(lat, arc, cos_alpha2);

        /// Update the bracketing range.
        if (mismatch > 0 && cos_alpha1 / sin_alpha1 > cos_alpha1b / sin_alpha1b)
        {
            sin_alpha1b = sin_alpha1;
            cos_alpha1b = cos_alpha1;
        }
        else if (mismatch < 0 && cos_alpha1 / sin_alpha1 < cos_alpha1a / sin_alpha1a)
        {
            sin_alpha1a = sin_alpha1;
            cos_alpha1a = cos_alpha1;
        }

        if (derivative > 0)
        {
            Float64 diff_alpha1 = -mismatch / derivative;
            Float64 sin_diff_alpha1 = std::sin(diff_alpha1);
            Float64 cos_diff_alpha1 = std::cos(diff_alpha1);
            Float64 new_sin_alpha1 = sin_alpha1 * cos_diff_alpha1 + cos_alpha1 * sin_diff_alpha1;
            if (new_sin_alpha1 > 0 && std::fabs(diff_alpha1) < pi)
            {
                cos_alpha1 = cos_alpha1 * cos_diff_alpha1 - sin_alpha1 * sin_diff_alpha1;
                sin_alpha1 = new_sin_alpha1;
                normalizeUnitVector(sin_alpha1, cos_alpha1);
                /// The convergence is not always quadratic, so the mismatch is checked once more, with a larger tolerance.
                almost_converged = std::fabs(mismatch) <= 16 * tolerance;
                continue;
            }
        }

        /// The derivative is not positive or the new azimuth is out of the range: take the middle of the bracketing range.
        sin_alpha1 = (sin_alpha1a + sin_alpha1b) / 2;
        cos_alpha1 = (cos_alpha1a + cos_alpha1b) / 2;
        normalizeUnitVector(sin_alpha1, cos_alpha1);
        almost_converged = false;
        bisection_finished = std::fabs(sin_alpha1a - sin_alpha1) + (cos_alpha1a - cos_alpha1) < bisection_tolerance
            || std::fabs(sin_alpha1 - sin_alpha1b) + (cos_alpha1 - cos_alpha1b) < bisection_tolerance;
    }

    return arc;
}

/// The distance between two points with the coordinates in degrees by Karney's algorithm.
Float64 karneyDistance(Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2)
{
    ExactSum lon12 = longitudeDifference(longitude1, longitude2);

    /// The magnitude of the longitude difference, in [0, 180], and what it lacks to 180 degrees:
    /// the latter is known more precisely when the points are nearly antipodal.
    Float64 lon12_sign = lon12.sum >= 0 ? 1 : -1;
    Float64 lon12_abs = lon12_sign * lon12.sum;
    Float64 lon12_supplement = (180 - lon12_abs) - lon12_sign * lon12.error;

    Float64 lam12 = lon12_abs * degrees_to_radians;
    Float64 sin_lam12 = 0;
    Float64 cos_lam12 = 0;
    if (lon12_abs > 90)
    {
        sinCosDegrees(lon12_supplement, sin_lam12, cos_lam12);
        cos_lam12 *= -1.0;
    }
    else
    {
        sinCosDegrees(lon12_abs, sin_lam12, cos_lam12);
    }

    /// A latitude out of the range is replaced with the latitude of the north pole.
    Float64 lat1 = roundAngle(std::fabs(latitude1) > 90 ? 90.0 : latitude1);
    Float64 lat2 = roundAngle(std::fabs(latitude2) > 90 ? 90.0 : latitude2);

    /// The canonical configuration, Karney (44): the first point is not closer to the equator than the second one,
    /// and it is not to the north of the equator. The distance is the same when the points are swapped or reflected.
    if (std::fabs(lat1) < std::fabs(lat2))
        std::swap(lat1, lat2);

    Float64 lat_sign = lat1 < 0 ? 1 : -1;
    lat1 *= lat_sign;
    lat2 *= lat_sign;

    Latitudes lat = reducedLatitudes(lat1, lat2);

    if (lat1 == -90 || sin_lam12 == 0)
    {
        /// The points are on one meridian or on two opposite ones: the azimuth is known.
        /// Usually it is a line from a pole: the other lines along a meridian are calculated by `meridianArc`.
        Arc arc;
        arc.sin_sigma1 = lat.sin_beta1;
        arc.cos_sigma1 = cos_lam12 * lat.cos_beta1;
        arc.sin_sigma2 = lat.sin_beta2;
        arc.cos_sigma2 = lat.cos_beta2;
        arc.sigma12 = std::atan2(
            std::max(0.0, arc.cos_sigma1 * arc.sin_sigma2 - arc.sin_sigma1 * arc.cos_sigma2),
            arc.cos_sigma1 * arc.cos_sigma2 + arc.sin_sigma1 * arc.sin_sigma2);

        /// The parameter of the series is the third flattening for a meridian.
        Float64 distance = arcDistance(arc, a1_minus_one_of_third_flattening, c1_of_third_flattening);
        if (arc.sigma12 < 3 * tiny)
            distance = 0;
        return distance * polar_radius;
    }

    /// The points are on the equator, and the geodesic goes along it: it does
    /// if the longitude difference is not more than (1 - f) * 180 degrees.
    if (lat.sin_beta1 == 0 && lon12_supplement >= flattening * 180)
        return equatorial_radius * lam12;

    Float64 sin_alpha1 = 0;
    Float64 cos_alpha1 = 0;
    Float64 dnm = 1;
    Float64 short_sigma12 = startingAzimuth(lat, lam12, sin_lam12, cos_lam12, sin_alpha1, cos_alpha1, dnm);
    if (short_sigma12 >= 0)
        return short_sigma12 * polar_radius * dnm;

    Arc arc = solveForAzimuth(lat, sin_lam12, cos_lam12, sin_alpha1, cos_alpha1);
    return arcDistance(arc, seriesA1MinusOne(arc.eps), seriesC1(arc.eps)) * polar_radius;
}

/// The distance between two points with the coordinates in radians, as the geographic distance strategy
/// of Boost.Geometry calculates it for `strategy::karney`.
Float64 distanceBetween(Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2)
{
    Float64 longitude_difference = longitude2 - longitude1;
    normalizeAngle(longitude_difference, pi, two_pi);

    Float64 south = latitude1;
    Float64 north = latitude2;
    if (south > north)
        std::swap(south, north);

    /// The points are on one meridian, or they are the two poles. The longitudes are compared with a tolerance,
    /// so a longitude difference of up to 1.27e-14 degrees is ignored.
    if (Math::equals(longitude_difference, 0.0) || (Math::equals(north, half_pi) && Math::equals(south, -half_pi)))
        return std::fabs(meridianArc(north) - meridianArc(south));

    /// The points are on two opposite meridians (with a tolerance as well): the geodesic goes through the nearest pole.
    if (Math::equals(std::fabs(longitude_difference), pi))
    {
        Float64 sign = south + north < 0 ? -1 : 1;
        return std::fabs(sign * 2 * meridianArc(half_pi) - meridianArc(south) - meridianArc(north));
    }

    /// Karney's algorithm takes degrees. These are not the original coordinates in degrees:
    /// they have the rounding errors of the two conversions, and the results depend on them.
    return karneyDistance(
        longitude1 * radians_to_degrees, latitude1 * radians_to_degrees, longitude2 * radians_to_degrees, latitude2 * radians_to_degrees);
}

/// The length of a line. The distances are summed up in `long double`, as `boost::geometry::length` sums them:
/// the result can differ in the last bit from a sum in `Float64`. Note that `long double` is not the same type
/// on different platforms.
long double lineLength(PointsView line)
{
    long double sum = 0;
    if (line.empty())
        return sum;

    Float64 previous_longitude = line[0].x * degrees_to_radians;
    Float64 previous_latitude = line[0].y * degrees_to_radians;
    for (size_t i = 1; i < line.size(); ++i)
    {
        Float64 longitude = line[i].x * degrees_to_radians;
        Float64 latitude = line[i].y * degrees_to_radians;
        sum += static_cast<long double>(distanceBetween(previous_longitude, previous_latitude, longitude, latitude));
        previous_longitude = longitude;
        previous_latitude = latitude;
    }
    return sum;
}

}


Float64 geodesicDistance(Float64 longitude1, Float64 latitude1, Float64 longitude2, Float64 latitude2)
{
    return distanceBetween(
        longitude1 * degrees_to_radians, latitude1 * degrees_to_radians, longitude2 * degrees_to_radians, latitude2 * degrees_to_radians);
}

Float64 geodesicLength(PointsView line)
{
    return static_cast<Float64>(lineLength(line));
}

Float64 geodesicLength(std::span<const Part> lines)
{
    long double sum = 0;
    for (const Part & line : lines)
        sum += lineLength(line.points());
    return static_cast<Float64>(sum);
}

}
