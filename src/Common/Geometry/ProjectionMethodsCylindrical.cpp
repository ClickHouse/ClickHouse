#include <Common/Geometry/ProjectionMethods.h>

#include <Common/Exception.h>
#include <Common/Geometry/ProjectionMath.h>

#include <cmath>
#include <limits>

/// The cylindrical projections: Mercator, transverse Mercator, oblique Mercator, equidistant and equal-area cylindrical,
/// Miller, the Swiss oblique Mercator and Cassini.

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

using namespace ProjectionMath;

constexpr Float64 EPS10 = 1e-10;

/// Mercator: Snyder, chapter 7.
struct Mercator
{
    Float64 e = 0;
    Float64 k_0 = 1;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        x = k_0 * lam;
        if (sphere)
            y = k_0 * std::asinh(std::tan(phi));
        else
            y = k_0 * (std::asinh(std::tan(phi)) - e * std::atanh(e * std::sin(phi)));
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        lam = x / k_0;
        if (sphere)
            phi = std::atan(std::sinh(y / k_0));
        else
            phi = std::atan(tangentOfLatitudeFromConformal(std::sinh(y / k_0), e));
        return true;
    }
};

/// Transverse Mercator on an ellipsoid: the series of Krueger in the third flattening, to the sixth order,
/// in the form of Poder and Engsager (the one that PROJ uses). Exact to nanometers within 3900 km of the central meridian.
struct TransverseMercator
{
    /// The scaled radius of the rectifying sphere.
    Float64 qn = 1;
    /// The northing of the origin.
    Float64 zb = 0;
    /// The series: the geodetic latitude from the conformal one and back, the ellipsoidal northing and easting
    /// from the spherical ones and back.
    Float64 cgb[6] = {};
    Float64 cbg[6] = {};
    Float64 utg[6] = {};
    Float64 gtu[6] = {};

    /// Beyond this easting on the sphere the series do not converge.
    static constexpr Float64 max_ce = 2.623395162778;

    static Float64 realSeries(const Float64 * c, Float64 angle, Float64 cos_2, Float64 sin_2)
    {
        const Float64 two_cos = 2 * cos_2;
        Float64 h = 0;
        Float64 h1 = c[5];
        Float64 h2 = 0;
        for (int k = 4; k >= 0; --k)
        {
            h = -h2 + two_cos * h1 + c[k];
            h2 = h1;
            h1 = h;
        }
        return angle + h * sin_2;
    }

    static void complexSeries(const Float64 * c, Float64 sin_r, Float64 cos_r, Float64 sinh_i, Float64 cosh_i, Float64 & re, Float64 & im)
    {
        Float64 r = 2 * cos_r * cosh_i;
        Float64 i = -2 * sin_r * sinh_i;
        Float64 hr = c[5];
        Float64 hi = 0;
        Float64 hr1 = 0;
        Float64 hi1 = 0;
        for (int k = 4; k >= 0; --k)
        {
            const Float64 hr2 = hr1;
            const Float64 hi2 = hi1;
            hr1 = hr;
            hi1 = hi;
            hr = -hr2 + r * hr1 - i * hi1 + c[k];
            hi = -hi2 + i * hr1 + r * hi1;
        }
        r = sin_r * cosh_i;
        i = cos_r * sinh_i;
        re = r * hr - i * hi;
        im = r * hi + i * hr;
    }

    static Float64 realSineSeries(const Float64 * c, Float64 angle)
    {
        const Float64 two_cos = 2 * std::cos(angle);
        Float64 h = 0;
        Float64 h1 = c[5];
        Float64 h2 = 0;
        for (int k = 4; k >= 0; --k)
        {
            h = -h2 + two_cos * h1 + c[k];
            h2 = h1;
            h1 = h;
        }
        return h * std::sin(angle);
    }

    TransverseMercator(const ProjectionEllipsoid & ellipsoid, Float64 lat_0, Float64 k_0)
    {
        const Float64 n = ellipsoid.n;
        Float64 np = n;
        cgb[0] = n * (2 + n * (-2 / 3.0 + n * (-2 + n * (116 / 45.0 + n * (26 / 45.0 + n * (-2854 / 675.0))))));
        cbg[0] = n * (-2 + n * (2 / 3.0 + n * (4 / 3.0 + n * (-82 / 45.0 + n * (32 / 45.0 + n * (4642 / 4725.0))))));
        np *= n;
        cgb[1] = np * (7 / 3.0 + n * (-8 / 5.0 + n * (-227 / 45.0 + n * (2704 / 315.0 + n * (2323 / 945.0)))));
        cbg[1] = np * (5 / 3.0 + n * (-16 / 15.0 + n * (-13 / 9.0 + n * (904 / 315.0 + n * (-1522 / 945.0)))));
        np *= n;
        cgb[2] = np * (56 / 15.0 + n * (-136 / 35.0 + n * (-1262 / 105.0 + n * (73814 / 2835.0))));
        cbg[2] = np * (-26 / 15.0 + n * (34 / 21.0 + n * (8 / 5.0 + n * (-12686 / 2835.0))));
        np *= n;
        cgb[3] = np * (4279 / 630.0 + n * (-332 / 35.0 + n * (-399572 / 14175.0)));
        cbg[3] = np * (1237 / 630.0 + n * (-12 / 5.0 + n * (-24832 / 14175.0)));
        np *= n;
        cgb[4] = np * (4174 / 315.0 + n * (-144838 / 6237.0));
        cbg[4] = np * (-734 / 315.0 + n * (109598 / 31185.0));
        np *= n;
        cgb[5] = np * (601676 / 22275.0);
        cbg[5] = np * (444337 / 155925.0);

        np = n * n;
        qn = k_0 / (1 + n) * (1 + np * (1 / 4.0 + np * (1 / 64.0 + np / 256.0)));
        utg[0] = n * (-0.5 + n * (2 / 3.0 + n * (-37 / 96.0 + n * (1 / 360.0 + n * (81 / 512.0 + n * (-96199 / 604800.0))))));
        gtu[0] = n * (0.5 + n * (-2 / 3.0 + n * (5 / 16.0 + n * (41 / 180.0 + n * (-127 / 288.0 + n * (7891 / 37800.0))))));
        utg[1] = np * (-1 / 48.0 + n * (-1 / 15.0 + n * (437 / 1440.0 + n * (-46 / 105.0 + n * (1118711 / 3870720.0)))));
        gtu[1] = np * (13 / 48.0 + n * (-3 / 5.0 + n * (557 / 1440.0 + n * (281 / 630.0 + n * (-1983433 / 1935360.0)))));
        np *= n;
        utg[2] = np * (-17 / 480.0 + n * (37 / 840.0 + n * (209 / 4480.0 + n * (-5569 / 90720.0))));
        gtu[2] = np * (61 / 240.0 + n * (-103 / 140.0 + n * (15061 / 26880.0 + n * (167603 / 181440.0))));
        np *= n;
        utg[3] = np * (-4397 / 161280.0 + n * (11 / 504.0 + n * (830251 / 7257600.0)));
        gtu[3] = np * (49561 / 161280.0 + n * (-179 / 168.0 + n * (6601661 / 7257600.0)));
        np *= n;
        utg[4] = np * (-4583 / 161280.0 + n * (108847 / 3991680.0));
        gtu[4] = np * (34729 / 80640.0 + n * (-3418889 / 1995840.0));
        np *= n;
        utg[5] = np * (-20648693 / 638668800.0);
        gtu[5] = np * (212378941 / 319334400.0);

        const Float64 z = realSeries(cbg, lat_0, std::cos(2 * lat_0), std::sin(2 * lat_0));
        zb = -qn * (z + realSineSeries(gtu, 2 * z));
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        /// The conformal latitude, then the spherical transverse Mercator, then the correction to the ellipsoid.
        Float64 cn = realSeries(cbg, phi, std::cos(2 * phi), std::sin(2 * phi));
        const Float64 sin_cn = std::sin(cn);
        const Float64 cos_cn = std::cos(cn);
        const Float64 sin_ce = std::sin(lam);
        const Float64 cos_ce = std::cos(lam);

        const Float64 cos_cn_cos_ce = cos_cn * cos_ce;
        cn = std::atan2(sin_cn, cos_cn_cos_ce);
        const Float64 inv_denom = 1 / std::hypot(sin_cn, cos_cn_cos_ce);
        const Float64 tan_ce = sin_ce * cos_cn * inv_denom;
        Float64 ce = std::asinh(tan_ce);

        /// The sines and cosines of the doubled angles without calling the trigonometric functions again.
        const Float64 two_inv_denom = 2 * inv_denom;
        const Float64 two_inv_denom_sq = two_inv_denom * inv_denom;
        const Float64 tmp_r = cos_cn_cos_ce * two_inv_denom_sq;
        const Float64 sin_arg_r = sin_cn * tmp_r;
        const Float64 cos_arg_r = cos_cn_cos_ce * tmp_r - 1;
        const Float64 sinh_arg_i = tan_ce * two_inv_denom;
        const Float64 cosh_arg_i = two_inv_denom_sq - 1;

        Float64 d_cn = 0;
        Float64 d_ce = 0;
        complexSeries(gtu, sin_arg_r, cos_arg_r, sinh_arg_i, cosh_arg_i, d_cn, d_ce);
        cn += d_cn;
        ce += d_ce;
        if (!(std::fabs(ce) <= max_ce))
            return false;
        y = qn * cn + zb;
        x = qn * ce;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        Float64 cn = (y - zb) / qn;
        Float64 ce = x / qn;
        if (!(std::fabs(ce) <= max_ce))
            return false;

        const Float64 sin_arg_r = std::sin(2 * cn);
        const Float64 cos_arg_r = std::cos(2 * cn);
        const Float64 exp_2_ce = std::exp(2 * ce);
        const Float64 half_inv_exp_2_ce = 0.5 / exp_2_ce;
        const Float64 sinh_arg_i = 0.5 * exp_2_ce - half_inv_exp_2_ce;
        const Float64 cosh_arg_i = 0.5 * exp_2_ce + half_inv_exp_2_ce;

        Float64 d_cn = 0;
        Float64 d_ce = 0;
        complexSeries(utg, sin_arg_r, cos_arg_r, sinh_arg_i, cosh_arg_i, d_cn, d_ce);
        cn += d_cn;
        ce += d_ce;

        const Float64 sin_cn = std::sin(cn);
        const Float64 cos_cn = std::cos(cn);
        const Float64 sinh_ce = std::sinh(ce);
        ce = std::atan2(sinh_ce, cos_cn);
        const Float64 modulus_ce = std::hypot(sinh_ce, cos_cn);
        cn = std::atan2(sin_cn, modulus_ce);

        const Float64 tmp = 2 * modulus_ce / (sinh_ce * sinh_ce + 1);
        const Float64 sin_2_cn = sin_cn * tmp;
        const Float64 cos_2_cn = tmp * modulus_ce - 1;
        phi = realSeries(cgb, cn, cos_2_cn, sin_2_cn);
        lam = ce;
        return true;
    }
};

/// Transverse Mercator on a sphere: Snyder (8-1) to (8-8).
struct TransverseMercatorSphere
{
    Float64 lat_0 = 0;
    Float64 k_0 = 1;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 cos_phi = std::cos(phi);
        Float64 b = cos_phi * std::sin(lam);
        if (std::fabs(std::fabs(b) - 1) <= EPS10)
            return false;
        x = 0.5 * k_0 * std::log((1 + b) / (1 - b));
        y = cos_phi * std::cos(lam) / std::sqrt(1 - b * b);
        b = std::fabs(y);
        if (cos_phi == 1 && (lam < -HALF_PI || lam > HALF_PI))
        {
            /// The equator on the far side of the globe.
            y = PI;
        }
        else if (b >= 1)
        {
            if (b - 1 > EPS10)
                return false;
            y = 0;
        }
        else
            y = std::acos(y);
        if (phi < 0)
            y = -y;
        y = k_0 * (y - lat_0);
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        Float64 h = std::exp(x / k_0);
        const Float64 g = 0.5 * (h - 1 / h);
        const Float64 d = lat_0 + y / k_0;
        h = std::cos(d);
        phi = std::asin(std::sqrt((1 - h * h) / (1 + g * g)));
        if (d < 0)
            phi = -phi;
        lam = (g != 0 || h != 0) ? std::atan2(g, h) : 0;
        return true;
    }
};

/// Equidistant cylindrical (plate carree): Snyder, chapter 12, for a sphere; for an ellipsoid the northing
/// is the length of the meridian (the method 1028 of EPSG).
struct EquidistantCylindrical
{
    Float64 lat_0 = 0;
    Float64 rc = 1;
    Float64 m0 = 0;
    MeridianArc arc;
    bool sphere = true;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        x = rc * lam;
        y = sphere ? phi - lat_0 : arc.length(phi) - m0;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        lam = x / rc;
        phi = sphere ? y + lat_0 : arc.latitude(y + m0);
        return true;
    }
};

/// Cylindrical equal-area: Snyder, chapter 10.
struct CylindricalEqualArea
{
    Float64 e = 0;
    Float64 es = 0;
    Float64 one_es = 1;
    Float64 k_0 = 1;
    Float64 qp = 2;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        x = k_0 * lam;
        if (sphere)
            y = std::sin(phi) / k_0;
        else
            y = 0.5 * authalicQ(std::sin(phi), e, one_es) / k_0;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        lam = x / k_0;
        if (sphere)
        {
            const Float64 t = y * k_0;
            if (!(std::fabs(t) - EPS10 <= 1))
                return false;
            phi = std::fabs(t) >= 1 ? (t < 0 ? -HALF_PI : HALF_PI) : std::asin(t);
            return true;
        }
        const Float64 t = 2 * y * k_0 / qp;
        if (!(std::fabs(t) - EPS10 <= 1))
            return false;
        const Float64 beta = std::fabs(t) >= 1 ? (t < 0 ? -HALF_PI : HALF_PI) : std::asin(t);
        phi = latitudeFromAuthalic(beta, es, e, one_es, qp);
        return true;
    }
};

/// Miller cylindrical on a sphere: Snyder, chapter 11.
struct Miller
{
    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        x = lam;
        y = std::log(std::tan(QUARTER_PI + phi * 0.4)) * 1.25;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        lam = x;
        phi = 2.5 * (std::atan(std::exp(0.8 * y)) - QUARTER_PI);
        return true;
    }
};

/// The Swiss oblique Mercator: the ellipsoid is mapped to a sphere conformally, and the sphere to the plane
/// by the oblique Mercator projection whose equator passes through the origin (Bern for the Swiss grid).
struct SwissObliqueMercator
{
    Float64 e = 0;
    Float64 rone_es = 1;
    Float64 k = 0;
    Float64 c = 1;
    Float64 hlf_e = 0;
    Float64 k_r = 1;
    Float64 cosp0 = 1;
    Float64 sinp0 = 0;

    SwissObliqueMercator(const ProjectionEllipsoid & ellipsoid, Float64 lat_0, Float64 k_0)
    {
        e = ellipsoid.e;
        rone_es = ellipsoid.rone_es;
        hlf_e = 0.5 * e;
        Float64 cp = std::cos(lat_0);
        cp *= cp;
        c = std::sqrt(1 + ellipsoid.es * cp * cp * rone_es);
        Float64 sp = std::sin(lat_0);
        sinp0 = sp / c;
        const Float64 phip0 = std::asin(sinp0);
        cosp0 = std::cos(phip0);
        sp *= e;
        k = std::log(std::tan(QUARTER_PI + 0.5 * phip0))
            - c * (std::log(std::tan(QUARTER_PI + 0.5 * lat_0)) - hlf_e * std::log((1 + sp) / (1 - sp)));
        k_r = k_0 * std::sqrt(ellipsoid.one_es) / (1 - sp * sp);
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 sp = e * std::sin(phi);
        const Float64 phip
            = 2 * std::atan(std::exp(c * (std::log(std::tan(QUARTER_PI + 0.5 * phi)) - hlf_e * std::log((1 + sp) / (1 - sp))) + k))
            - HALF_PI;
        const Float64 lamp = c * lam;
        const Float64 cp = std::cos(phip);
        Float64 phipp = 0;
        Float64 lampp = 0;
        if (!arcsineTolerant(cosp0 * std::sin(phip) - sinp0 * cp * std::cos(lamp), phipp))
            return false;
        if (!arcsineTolerant(cp * std::sin(lamp) / std::cos(phipp), lampp))
            return false;
        x = k_r * lampp;
        y = k_r * std::log(std::tan(QUARTER_PI + 0.5 * phipp));
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 phipp = 2 * (std::atan(std::exp(y / k_r)) - QUARTER_PI);
        const Float64 lampp = x / k_r;
        const Float64 cp = std::cos(phipp);
        Float64 phip = 0;
        Float64 lamp = 0;
        if (!arcsineTolerant(cosp0 * std::sin(phipp) + sinp0 * cp * std::cos(lampp), phip))
            return false;
        if (!arcsineTolerant(cp * std::sin(lampp) / std::cos(phip), lamp))
            return false;
        const Float64 con = (k - std::log(std::tan(QUARTER_PI + 0.5 * phip))) / c;
        for (int i = 0; i < 6; ++i)
        {
            const Float64 esp = e * std::sin(phip);
            const Float64 delp = (con + std::log(std::tan(QUARTER_PI + 0.5 * phip)) - hlf_e * std::log((1 + esp) / (1 - esp)))
                * (1 - esp * esp) * std::cos(phip) * rone_es;
            phip -= delp;
            if (std::fabs(delp) < 1e-10)
            {
                phi = phip;
                lam = lamp / c;
                return true;
            }
        }
        return false;
    }
};

/// Oblique Mercator of Hotine: Snyder, chapter 9. The central line is given by a point and an azimuth
/// (the variants A and B of EPSG differ in `no_uoff`) or by two points.
struct ObliqueMercator
{
    Float64 e = 0;
    Float64 a = 0;
    Float64 b = 0;
    Float64 big_e = 0;
    Float64 ab = 0;
    Float64 arb = 0;
    Float64 bra = 0;
    Float64 rb = 0;
    Float64 singam = 0;
    Float64 cosgam = 0;
    Float64 sinrot = 0;
    Float64 cosrot = 0;
    Float64 v_pole_n = 0;
    Float64 v_pole_s = 0;
    Float64 u_0 = 0;
    bool no_rot = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 u = 0;
        Float64 v = 0;
        if (std::fabs(std::fabs(phi) - HALF_PI) > EPS10)
        {
            const Float64 w = big_e / std::pow(isometricExp(phi, std::sin(phi), e), b);
            const Float64 temp = 1 / w;
            const Float64 s = 0.5 * (w - temp);
            const Float64 t = 0.5 * (w + temp);
            const Float64 vv = std::sin(b * lam);
            const Float64 uu = (s * singam - vv * cosgam) / t;
            if (std::fabs(std::fabs(uu) - 1) < EPS10)
                return false;
            v = 0.5 * arb * std::log((1 - uu) / (1 + uu));
            const Float64 cos_b_lam = std::cos(b * lam);
            if (std::fabs(cos_b_lam) < 1e-7)
                u = a * lam;
            else
                u = arb * std::atan2(s * cosgam + vv * singam, cos_b_lam);
        }
        else
        {
            v = phi > 0 ? v_pole_n : v_pole_s;
            u = arb * phi;
        }
        if (no_rot)
        {
            x = u;
            y = v;
        }
        else
        {
            u -= u_0;
            x = v * cosrot + u * sinrot;
            y = u * cosrot - v * sinrot;
        }
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        Float64 u = 0;
        Float64 v = 0;
        if (no_rot)
        {
            v = y;
            u = x;
        }
        else
        {
            v = x * cosrot - y * sinrot;
            u = y * cosrot + x * sinrot + u_0;
        }
        const Float64 qp = std::exp(-bra * v);
        if (qp == 0)
            return false;
        const Float64 sp = 0.5 * (qp - 1 / qp);
        const Float64 tp = 0.5 * (qp + 1 / qp);
        const Float64 vp = std::sin(bra * u);
        const Float64 up = (vp * cosgam + sp * singam) / tp;
        if (std::fabs(std::fabs(up) - 1) < EPS10)
        {
            lam = 0;
            phi = up < 0 ? -HALF_PI : HALF_PI;
            return true;
        }
        const Float64 ts = std::pow(big_e / std::sqrt((1 + up) / (1 - up)), 1 / b);
        if (!(ts > 0) || !std::isfinite(ts))
            return false;
        phi = latitudeFromIsometricExp(ts, e);
        lam = -rb * std::atan2(sp * cosgam - vp * singam, std::cos(bra * u));
        return true;
    }
};

/// Cassini-Soldner: Snyder, chapter 13. The series are the ones of PROJ, and so is the refinement of the inverse.
struct Cassini
{
    Float64 es = 0;
    Float64 m0 = 0;
    Float64 lat_0 = 0;
    MeridianArc arc;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        if (sphere)
        {
            x = std::asin(std::cos(phi) * std::sin(lam));
            y = std::atan2(std::tan(phi), std::cos(lam)) - lat_0;
            return true;
        }
        Float64 n = std::sin(phi);
        Float64 c = std::cos(phi);
        const Float64 m = arc.length(phi);
        n = 1 / std::sqrt(1 - es * n * n);
        const Float64 tn = std::tan(phi);
        const Float64 t = tn * tn;
        const Float64 a1 = lam * c;
        c *= es * c / (1 - es);
        const Float64 a2 = a1 * a1;
        x = n * a1 * (1 - a2 * t * (1 / 6.0 + (8 - t + 8 * c) * a2 / 120.0));
        y = m - (m0 - n * tn * a2 * (0.5 + (5 - t + 6 * c) * a2 / 24.0));
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (sphere)
        {
            const Float64 dd = y + lat_0;
            phi = std::asin(std::sin(dd) * std::cos(x));
            lam = std::atan2(std::tan(x), std::cos(dd));
            return true;
        }
        const Float64 ph1 = arc.latitude(m0 + y);
        const Float64 tn = std::tan(ph1);
        const Float64 t = tn * tn;
        Float64 n = std::sin(ph1);
        Float64 r = 1 / (1 - es * n * n);
        n = std::sqrt(r);
        r *= (1 - es) * n;
        const Float64 dd = x / n;
        const Float64 d2 = dd * dd;
        phi = ph1 - (n * tn / r) * d2 * (0.5 - (1 + 3 * t) * d2 / 24.0);
        lam = dd * (1 + t * d2 * (-1 / 3.0 + (1 + 3 * t) * d2 / 15.0)) / std::cos(ph1);

        /// The series of the inverse is not the exact inverse of the series of the forward projection
        /// (millimeters at a few degrees from the central meridian). Newton's method on the forward projection makes it
        /// exact: the method of PROJ (`pj_generic_inverse_2d`), with the derivatives by finite differences, the corrections
        /// limited to 0.3 radian and the point kept on the sphere. Far from the central meridian, where the series
        /// of the forward projection is not a projection any more, it does not converge: the point is outside of the range.
        Float64 lam_by_x = 0;
        Float64 lam_by_y = 0;
        Float64 phi_by_x = 0;
        Float64 phi_by_y = 0;
        for (int i = 0; i < 15; ++i)
        {
            Float64 fx = 0;
            Float64 fy = 0;
            forward(lam, phi, fx, fy);
            const Float64 dx = fx - x;
            const Float64 dy = fy - y;
            if (std::fabs(dx) < 1e-12 && std::fabs(dy) < 1e-12)
                return true;

            /// The derivatives are calculated again while the point is not close to the answer.
            if (i == 0 || std::fabs(dx) > 1e-6 || std::fabs(dy) > 1e-6)
            {
                Float64 x_step = 0;
                Float64 y_step = 0;
                const Float64 lam_step = lam > 0 ? -1e-6 : 1e-6;
                forward(lam + lam_step, phi, x_step, y_step);
                const Float64 dx_dlam = (x_step - fx) / lam_step;
                const Float64 dy_dlam = (y_step - fy) / lam_step;
                const Float64 phi_step = phi > 0 ? -1e-6 : 1e-6;
                forward(lam, phi + phi_step, x_step, y_step);
                const Float64 dx_dphi = (x_step - fx) / phi_step;
                const Float64 dy_dphi = (y_step - fy) / phi_step;
                const Float64 det = dx_dlam * dy_dphi - dx_dphi * dy_dlam;
                if (det != 0)
                {
                    lam_by_x = dy_dphi / det;
                    lam_by_y = -dx_dphi / det;
                    phi_by_x = -dy_dlam / det;
                    phi_by_y = dx_dlam / det;
                }
            }

            lam -= std::max(std::min(dx * lam_by_x + dy * lam_by_y, 0.3), -0.3);
            lam = std::max(std::min(lam, PI), -PI);
            phi -= std::max(std::min(dx * phi_by_x + dy * phi_by_y, 0.3), -0.3);
            phi = std::max(std::min(phi, HALF_PI), -HALF_PI);
        }
        return false;
    }
};

ObliqueMercator setupObliqueMercator(ProjectionSetup & setup)
{
    const ProjectionParameters & parameters = setup.parameters;
    const ProjectionEllipsoid & ellipsoid = setup.ellipsoid;
    const Float64 e = ellipsoid.e;
    const Float64 es = ellipsoid.es;
    const Float64 one_es = ellipsoid.one_es;
    const Float64 lat_0 = setup.lat_0;
    constexpr Float64 tolerance = 1e-7;

    ObliqueMercator res;
    res.e = e;
    res.no_rot = parameters.flag("no_rot");
    const bool has_alpha = parameters.has("alpha");
    const bool has_gamma = parameters.has("gamma");
    Float64 alpha_c = has_alpha ? parameters.angle("alpha") : 0;
    Float64 gamma = has_gamma ? parameters.angle("gamma") : 0;
    Float64 gamma0 = 0;
    Float64 lam_c = 0;
    Float64 lam_1 = 0;
    Float64 phi_1 = 0;
    Float64 lam_2 = 0;
    Float64 phi_2 = 0;
    bool no_off = false;

    if (has_alpha || has_gamma)
    {
        lam_c = parameters.angle("lonc");
        no_off = parameters.flag("no_off", true) || parameters.flag("no_uoff", true);
        if (std::fabs(std::fabs(lat_0) - HALF_PI) <= tolerance)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid parameters of the projection `omerc`: `lat_0` must not be a pole");
    }
    else
    {
        lam_1 = parameters.angle("lon_1");
        phi_1 = parameters.angle("lat_1");
        lam_2 = parameters.angle("lon_2");
        phi_2 = parameters.angle("lat_2");
        const Float64 con = std::fabs(phi_1);
        if (std::fabs(phi_1) > HALF_PI || std::fabs(phi_2) > HALF_PI)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid parameters of the projection `omerc`: `lat_1` and `lat_2` must be within 90 degrees");
        if (std::fabs(phi_1 - phi_2) <= tolerance || con <= tolerance || std::fabs(con - HALF_PI) <= tolerance
            || std::fabs(std::fabs(lat_0) - HALF_PI) <= tolerance || std::fabs(std::fabs(phi_2) - HALF_PI) <= tolerance)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid parameters of the projection `omerc`: the two points of the central line (`lat_1`, `lon_1`, `lat_2`, `lon_2`) "
                "must have different latitudes, not on the equator and not at a pole, and `lat_0` must not be a pole");
    }

    const Float64 com = std::sqrt(one_es);
    Float64 d = 1;
    Float64 f = 1;
    if (std::fabs(lat_0) > EPS10)
    {
        const Float64 sinph0 = std::sin(lat_0);
        const Float64 cosph0 = std::cos(lat_0);
        const Float64 con = 1 - es * sinph0 * sinph0;
        res.b = cosph0 * cosph0;
        res.b = std::sqrt(1 + es * res.b * res.b / one_es);
        res.a = res.b * setup.k_0 * com / con;
        d = res.b * com / (cosph0 * std::sqrt(con));
        f = d * d - 1;
        if (f <= 0)
            f = 0;
        else
        {
            f = std::sqrt(f);
            if (lat_0 < 0)
                f = -f;
        }
        f += d;
        res.big_e = f * std::pow(isometricExp(lat_0, sinph0, e), res.b);
    }
    else
    {
        res.b = 1 / com;
        res.a = setup.k_0;
        res.big_e = 1;
        d = 1;
        f = 1;
    }

    auto arcsine = [](Float64 value)
    {
        Float64 result = 0;
        if (!arcsineTolerant(value, result))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid parameters of the projection `omerc`: the azimuth of the central line is not possible at this latitude");
        return result;
    };

    if (has_alpha || has_gamma)
    {
        /// With `gamma` alone, PostGIS takes the azimuth of the central line as zero
        /// (the command line tools of PROJ derive it from `gamma`).
        gamma0 = arcsine(std::sin(alpha_c) / d);
        if (!has_gamma)
            gamma = alpha_c;
        /// At an azimuth of 90 degrees this sine is 1, where the arc sine is infinitely steep: a rounding error in the
        /// last bit moves the central meridian by 1.5e-8 radians, 10 cm on the ground, and the math libraries differ
        /// in the last bit of the tangent. So a sine that is 1 up to the rounding errors is 1, as it is in PROJ with glibc.
        Float64 sine_to_center = 0.5 * (f - 1 / f) * std::tan(gamma0);
        if (std::fabs(std::fabs(sine_to_center) - 1) <= 4 * std::numeric_limits<Float64>::epsilon())
            sine_to_center = sine_to_center < 0 ? -1 : 1;
        setup.lon_0 = lam_c - arcsine(sine_to_center) / res.b;
    }
    else
    {
        const Float64 h = std::pow(isometricExp(phi_1, std::sin(phi_1), e), res.b);
        const Float64 l = std::pow(isometricExp(phi_2, std::sin(phi_2), e), res.b);
        f = res.big_e / h;
        const Float64 p = (l - h) / (l + h);
        if (p == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid parameters of the projection `omerc`: the central line is not defined");
        Float64 j = res.big_e * res.big_e;
        j = (j - l * h) / (j + l * h);
        const Float64 con = lam_1 - lam_2;
        if (con < -PI)
            lam_2 -= TWO_PI;
        else if (con > PI)
            lam_2 += TWO_PI;
        setup.lon_0 = wrapLongitude(0.5 * (lam_1 + lam_2) - std::atan(j * std::tan(0.5 * res.b * (lam_1 - lam_2)) / p) / res.b);
        const Float64 denominator = f - 1 / f;
        if (denominator == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid parameters of the projection `omerc`: the central line is not defined");
        gamma0 = std::atan(2 * std::sin(res.b * wrapLongitude(lam_1 - setup.lon_0)) / denominator);
        alpha_c = arcsine(d * std::sin(gamma0));
        gamma = alpha_c;
    }

    res.singam = std::sin(gamma0);
    res.cosgam = std::cos(gamma0);
    res.sinrot = std::sin(gamma);
    res.cosrot = std::cos(gamma);
    res.arb = res.a / res.b;
    res.bra = 1 / res.arb;
    res.rb = 1 / res.b;
    res.ab = res.a * res.b;
    if (no_off)
        res.u_0 = 0;
    else
    {
        res.u_0 = std::fabs(res.arb * std::atan(std::sqrt(d * d - 1) / std::cos(alpha_c)));
        if (lat_0 < 0)
            res.u_0 = -res.u_0;
    }
    const Float64 half_gamma0 = 0.5 * gamma0;
    res.v_pole_n = res.arb * std::log(std::tan(QUARTER_PI - half_gamma0));
    res.v_pole_s = res.arb * std::log(std::tan(QUARTER_PI + half_gamma0));
    return res;
}

template <typename Formulas>
std::unique_ptr<ProjectionMethod> make(const Formulas & formulas)
{
    return std::make_unique<ProjectionMethodOf<Formulas>>(formulas);
}

std::unique_ptr<ProjectionMethod> makeTransverseMercator(const ProjectionSetup & setup)
{
    if (setup.ellipsoid.isSphere())
    {
        TransverseMercatorSphere res;
        res.lat_0 = setup.lat_0;
        res.k_0 = setup.k_0;
        return make(res);
    }
    return make(TransverseMercator(setup.ellipsoid, setup.lat_0, setup.k_0));
}

}

std::unique_ptr<ProjectionMethod> createCylindricalProjectionMethod(std::string_view name, ProjectionSetup & setup)
{
    const ProjectionParameters & parameters = setup.parameters;
    ProjectionEllipsoid & ellipsoid = setup.ellipsoid;

    if (name == "merc")
    {
        Mercator res;
        res.e = ellipsoid.e;
        res.sphere = ellipsoid.isSphere();
        res.k_0 = setup.k_0;
        if (parameters.has("lat_ts"))
        {
            const Float64 lat_ts = std::fabs(parameters.angle("lat_ts"));
            if (lat_ts >= HALF_PI)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Invalid value of the parameter `lat_ts` of the projection `merc`: "
                    "the latitude of true scale must be less than 90 degrees");
            res.k_0 = res.sphere ? std::cos(lat_ts) : parallelRadius(std::sin(lat_ts), std::cos(lat_ts), ellipsoid.es);
        }
        return make(res);
    }

    if (name == "webmerc")
    {
        /// The formulas of a sphere with the coordinates of an ellipsoid: what the web maps do.
        makeProjectionSphere(ellipsoid);
        Mercator res;
        res.sphere = true;
        return make(res);
    }

    /// `etmerc` is the old name of the exact formulas, which `tmerc` uses now.
    if (name == "tmerc" || name == "etmerc")
        return makeTransverseMercator(setup);

    if (name == "utm")
    {
        if (ellipsoid.isSphere())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The projection `utm` needs an ellipsoid, not a sphere");
        if (!parameters.has("zone"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The projection `utm` needs the parameter `zone`");
        const Int64 zone = parameters.integer("zone");
        if (zone < 1 || zone > 60)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `zone` of the projection `utm`: {}, must be from 1 to 60", zone);
        setup.y_0 = parameters.flag("south", true) ? 10000000.0 : 0.0;
        setup.x_0 = 500000.0;
        setup.lon_0 = (static_cast<Float64>(zone - 1) + 0.5) * PI / 30.0 - PI;
        setup.k_0 = 0.9996;
        setup.lat_0 = 0;
        return makeTransverseMercator(setup);
    }

    if (name == "eqc")
    {
        EquidistantCylindrical res;
        const Float64 lat_ts = parameters.angle("lat_ts");
        res.rc = std::cos(lat_ts);
        if (res.rc <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `lat_ts` of the projection `eqc`: the latitude of true scale must be less than 90 degrees");
        res.lat_0 = setup.lat_0;
        res.sphere = ellipsoid.isSphere();
        if (!res.sphere)
        {
            const Float64 sin_ts = std::sin(lat_ts);
            res.rc /= std::sqrt(1 - ellipsoid.es * sin_ts * sin_ts);
            res.arc = MeridianArc(ellipsoid.n, ellipsoid.es);
            res.m0 = res.arc.length(setup.lat_0);
        }
        return make(res);
    }

    if (name == "cea")
    {
        CylindricalEqualArea res;
        res.sphere = ellipsoid.isSphere();
        res.e = ellipsoid.e;
        res.es = ellipsoid.es;
        res.one_es = ellipsoid.one_es;
        res.k_0 = setup.k_0;
        Float64 t = 0;
        if (parameters.has("lat_ts"))
        {
            t = parameters.angle("lat_ts");
            res.k_0 = std::cos(t);
            if (res.k_0 < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Invalid value of the parameter `lat_ts` of the projection `cea`: "
                    "the latitude of true scale must be within 90 degrees");
        }
        if (!res.sphere)
        {
            t = std::sin(t);
            res.k_0 /= std::sqrt(1 - ellipsoid.es * t * t);
            res.qp = authalicQ(1.0, ellipsoid.e, ellipsoid.one_es);
        }
        if (!(res.k_0 > 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid parameters of the projection `cea`: the scale is not positive");
        return make(res);
    }

    if (name == "mill")
    {
        makeProjectionAuthalicSphere(ellipsoid);
        return make(Miller{});
    }

    if (name == "somerc")
        return make(SwissObliqueMercator(ellipsoid, setup.lat_0, setup.k_0));

    if (name == "omerc")
        return make(setupObliqueMercator(setup));

    if (name == "cass")
    {
        Cassini res;
        res.sphere = ellipsoid.isSphere();
        res.es = ellipsoid.es;
        res.lat_0 = setup.lat_0;
        if (!res.sphere)
        {
            res.arc = MeridianArc(ellipsoid.n, ellipsoid.es);
            res.m0 = res.arc.length(setup.lat_0);
        }
        return make(res);
    }

    return nullptr;
}

}

}
