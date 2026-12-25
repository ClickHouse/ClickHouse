#pragma once

#include <base/types.h>

#include <cmath>
#include <numbers>

/** Mathematical helpers shared by the map projections of `ProjectionMethods.h`: the auxiliary latitudes of an
  * ellipsoid of revolution (conformal, authalic, rectifying) and their inverses.
  *
  * The formulas are the ones of J. P. Snyder, "Map Projections: A Working Manual" (USGS Professional Paper 1395, 1987)
  * and of C. F. F. Karney, "Transverse Mercator with an accuracy of a few nanometers" (J. Geodesy 85, 2011), arranged
  * the way the PROJ library (https://proj.org, MIT license) evaluates them, so that the results agree with it
  * to the rounding errors.
  *
  * All angles are in radians. Distances are in units of the semi-major axis.
  */

namespace DB::Geo
{

namespace ProjectionMath
{

inline constexpr Float64 PI = std::numbers::pi;
inline constexpr Float64 HALF_PI = 0.5 * std::numbers::pi;
inline constexpr Float64 QUARTER_PI = 0.25 * std::numbers::pi;
inline constexpr Float64 TWO_PI = 2 * std::numbers::pi;
inline constexpr Float64 DEG_TO_RAD = 0.017453292519943295769236907684886;
/// Not `180 / pi`: PROJ converts radians to degrees by the reciprocal of the factor above, which can differ in the last bit.
inline constexpr Float64 RAD_TO_DEG = 1.0 / DEG_TO_RAD;
inline constexpr Float64 ARCSEC_TO_RAD = 4.84813681109535993589914102357e-6;

/// Brings a longitude to [-pi, pi]. A value that overshoots the range by less than 1e-12 is left as is,
/// so that a point of the antimeridian does not jump to the other side because of rounding.
inline Float64 wrapLongitude(Float64 longitude)
{
    if (std::fabs(longitude) < PI + 1e-12)
        return longitude;
    longitude += PI;
    longitude -= TWO_PI * std::floor(longitude / TWO_PI);
    longitude -= PI;
    return longitude;
}

/// Brings a longitude in degrees to [-180, 180] by whole turns. The reduction is exact: `fmod` has no rounding,
/// and its remainder is within a turn of the range, so one turn added or taken away has no rounding either.
inline Float64 reduceLongitudeDegrees(Float64 longitude)
{
    if (longitude >= -180 && longitude <= 180)
        return longitude;
    longitude = std::fmod(longitude, 360.0);
    if (longitude > 180)
        longitude -= 360;
    else if (longitude < -180)
        longitude += 360;
    return longitude;
}

/// `asin` that accepts an argument slightly outside [-1, 1]. Returns false if it is outside by more than the tolerance.
inline bool arcsineTolerant(Float64 value, Float64 & result)
{
    const Float64 magnitude = std::fabs(value);
    if (magnitude >= 1)
    {
        result = value < 0 ? -HALF_PI : HALF_PI;
        return magnitude <= 1.00000000000001;
    }
    result = std::asin(value);
    return true;
}

/// The radius of the parallel of latitude phi divided by the semi-major axis: Snyder (14-15).
inline Float64 parallelRadius(Float64 sin_phi, Float64 cos_phi, Float64 es)
{
    return cos_phi / std::sqrt(1 - es * sin_phi * sin_phi);
}

/// `exp(-psi)`, where psi is the isometric latitude: Snyder (15-9). It is `tan(pi/4 - chi/2)` for the conformal latitude chi.
inline Float64 isometricExp(Float64 phi, Float64 sin_phi, Float64 e)
{
    const Float64 cos_phi = std::cos(phi);
    return std::exp(e * std::atanh(e * sin_phi)) * (sin_phi > 0 ? cos_phi / (1 + sin_phi) : (1 - sin_phi) / cos_phi);
}

/// The tangent of the geodetic latitude from `sinh(psi)` (the tangent of the conformal latitude):
/// Newton's method of Karney (2011), equations (19)-(21).
inline Float64 tangentOfLatitudeFromConformal(Float64 tau_conformal, Float64 e)
{
    static constexpr Float64 root_epsilon = 1.4901161193847656e-08;
    static constexpr Float64 tolerance = root_epsilon / 10;
    static constexpr Float64 large = 2 / root_epsilon;
    const Float64 e2m = 1 - e * e;
    const Float64 stop = tolerance * std::fmax(1.0, std::fabs(tau_conformal));
    Float64 tau = std::fabs(tau_conformal) > 70 ? tau_conformal * std::exp(e * std::atanh(e)) : tau_conformal / e2m;
    if (!(std::fabs(tau) < large))
        return tau;
    for (int i = 0; i < 5; ++i)
    {
        const Float64 tau1 = std::sqrt(1 + tau * tau);
        const Float64 sigma = std::sinh(e * std::atanh(e * tau / tau1));
        const Float64 tau_a = std::sqrt(1 + sigma * sigma) * tau - sigma * tau1;
        const Float64 delta = (tau_conformal - tau_a) * (1 + e2m * (tau * tau)) / (e2m * tau1 * std::sqrt(1 + tau_a * tau_a));
        tau += delta;
        if (!(std::fabs(delta) >= stop))
            break;
    }
    return tau;
}

/// The geodetic latitude from `exp(-psi)`: the inverse of `isometricExp`.
inline Float64 latitudeFromIsometricExp(Float64 ts, Float64 e)
{
    return std::atan(tangentOfLatitudeFromConformal((1 / ts - ts) / 2, e));
}

/// q of Snyder (3-12): `2 * sin(beta)` scaled, where beta is the authalic latitude.
inline Float64 authalicQ(Float64 sin_phi, Float64 e, Float64 one_es)
{
    if (e < 1e-7)
        return sin_phi + sin_phi;
    const Float64 con = e * sin_phi;
    const Float64 div1 = 1 - con * con;
    const Float64 div2 = 1 + con;
    return one_es * (sin_phi / div1 - (0.5 / e) * std::log((1 - con) / div2));
}

/// The geodetic latitude from the authalic latitude beta: the series of Snyder (3-18) refined by Newton's method
/// on q of (3-12), so that the result is exact to the rounding errors for any eccentricity of a planet.
inline Float64 latitudeFromAuthalic(Float64 beta, Float64 es, Float64 e, Float64 one_es, Float64 qp)
{
    if (e < 1e-7)
        return beta;
    const Float64 es2 = es * es;
    const Float64 es3 = es2 * es;
    Float64 phi = beta + (es / 3 + 31 * es2 / 180 + 517 * es3 / 5040) * std::sin(2 * beta)
        + (23 * es2 / 360 + 251 * es3 / 3780) * std::sin(4 * beta) + (761 * es3 / 45360) * std::sin(6 * beta);
    const Float64 q = qp * std::sin(beta);
    for (int i = 0; i < 4; ++i)
    {
        const Float64 sin_phi = std::sin(phi);
        const Float64 cos_phi = std::cos(phi);
        /// Near a pole the correction is the ratio of two vanishing numbers; the series is already exact there.
        if (std::fabs(cos_phi) < 1e-9)
            break;
        const Float64 con = e * sin_phi;
        const Float64 com = 1 - con * con;
        const Float64 delta = 0.5 * com * com / cos_phi * (q / one_es - sin_phi / com + 0.5 / e * std::log((1 - con) / (1 + con)));
        phi += delta;
        if (std::fabs(delta) < 1e-15)
            break;
    }
    return phi;
}

/// The length of the meridian from the equator to a latitude, and the latitude from the length (the rectifying latitude):
/// the series of Helmert in the third flattening n, to n^6.
struct MeridianArc
{
    Float64 es = 0;
    /// The length is `scale * (phi + sum of coefficients[k] * sin(2 * (k + 1) * phi))`.
    Float64 scale = 1;
    Float64 coefficients[6] = {};
    Float64 inverse_coefficients[6] = {};

    MeridianArc() = default;

    MeridianArc(Float64 n, Float64 es_) : es(es_)
    {
        const Float64 n2 = n * n;
        const Float64 n3 = n2 * n;
        const Float64 n4 = n2 * n2;
        const Float64 n5 = n4 * n;
        const Float64 n6 = n3 * n3;
        scale = (1 + n2 / 4 + n4 / 64 + n6 / 256) / (1 + n);
        coefficients[0] = -3 * n / 2 + 9 * n3 / 16 - 3 * n5 / 32;
        coefficients[1] = 15 * n2 / 16 - 15 * n4 / 32 + 135 * n6 / 2048;
        coefficients[2] = -35 * n3 / 48 + 105 * n5 / 256;
        coefficients[3] = 315 * n4 / 512 - 189 * n6 / 512;
        coefficients[4] = -693 * n5 / 1280;
        coefficients[5] = 1001 * n6 / 2048;
        inverse_coefficients[0] = 3 * n / 2 - 27 * n3 / 32 + 269 * n5 / 512;
        inverse_coefficients[1] = 21 * n2 / 16 - 55 * n4 / 32 + 6759 * n6 / 4096;
        inverse_coefficients[2] = 151 * n3 / 96 - 417 * n5 / 128;
        inverse_coefficients[3] = 1097 * n4 / 512 - 15543 * n6 / 2560;
        inverse_coefficients[4] = 8011 * n5 / 2560;
        inverse_coefficients[5] = 293393 * n6 / 61440;
    }

    /// Clenshaw summation of `sum c[k] * sin(2 * (k + 1) * angle)`.
    static Float64 sineSeries(const Float64 * c, Float64 angle)
    {
        const Float64 two_cos = 2 * std::cos(2 * angle);
        Float64 h1 = 0;
        Float64 h2 = 0;
        for (int k = 5; k >= 0; --k)
        {
            const Float64 h = two_cos * h1 - h2 + c[k];
            h2 = h1;
            h1 = h;
        }
        return h1 * std::sin(2 * angle);
    }

    [[nodiscard]] Float64 length(Float64 phi) const { return scale * (phi + sineSeries(coefficients, phi)); }

    [[nodiscard]] Float64 latitude(Float64 distance) const
    {
        const Float64 mu = distance / scale;
        Float64 phi = mu + sineSeries(inverse_coefficients, mu);
        /// One or two steps of Newton's method make the result the exact inverse of `length`.
        for (int i = 0; i < 3; ++i)
        {
            const Float64 sin_phi = std::sin(phi);
            const Float64 t = 1 - es * sin_phi * sin_phi;
            const Float64 delta = (length(phi) - distance) * t * std::sqrt(t) / (1 - es);
            phi -= delta;
            if (std::fabs(delta) < 1e-15)
                break;
        }
        return phi;
    }
};

}

}
