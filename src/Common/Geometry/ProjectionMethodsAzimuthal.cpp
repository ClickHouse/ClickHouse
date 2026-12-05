#include <Common/Geometry/ProjectionMethods.h>

#include <Common/Exception.h>
#include <Common/Geometry/ProjectionMath.h>

#include <cmath>
#include <limits>

/// The azimuthal projections: Lambert equal-area, stereographic (polar, oblique, the double one of the Netherlands),
/// gnomonic, orthographic and equidistant.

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

/// Where the center of an azimuthal projection is.
enum class Aspect : UInt8
{
    NorthPole,
    SouthPole,
    Equatorial,
    Oblique,
};

Aspect aspectOf(Float64 lat_0)
{
    const Float64 t = std::fabs(lat_0);
    if (std::fabs(t - HALF_PI) < EPS10)
        return lat_0 < 0 ? Aspect::SouthPole : Aspect::NorthPole;
    return t < EPS10 ? Aspect::Equatorial : Aspect::Oblique;
}

void checkCenter(std::string_view name, Float64 lat_0)
{
    if (std::fabs(lat_0) > HALF_PI + EPS10)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of the parameter `lat_0` of the projection `{}`: the latitude of the center must be within 90 degrees", name);
}

/// Lambert azimuthal equal-area: Snyder, chapter 24.
struct LambertAzimuthalEqualArea
{
    Aspect aspect = Aspect::Equatorial;
    bool sphere = false;
    Float64 lat_0 = 0;
    Float64 e = 0;
    Float64 es = 0;
    Float64 one_es = 1;
    Float64 qp = 2;
    Float64 rq = 1;
    Float64 dd = 1;
    Float64 xmf = 1;
    Float64 ymf = 1;
    Float64 sinb1 = 0;
    Float64 cosb1 = 1;

    bool forwardSphere(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 sin_phi = std::sin(phi);
        const Float64 cos_phi = std::cos(phi);
        Float64 cos_lam = std::cos(lam);
        switch (aspect)
        {
            case Aspect::Equatorial:
            case Aspect::Oblique:
            {
                y = aspect == Aspect::Equatorial ? 1 + cos_phi * cos_lam : 1 + sinb1 * sin_phi + cosb1 * cos_phi * cos_lam;
                if (y <= EPS10)
                    return false;
                y = std::sqrt(2 / y);
                x = y * cos_phi * std::sin(lam);
                y *= aspect == Aspect::Equatorial ? sin_phi : cosb1 * sin_phi - sinb1 * cos_phi * cos_lam;
                return true;
            }
            case Aspect::NorthPole:
                cos_lam = -cos_lam;
                [[fallthrough]];
            case Aspect::SouthPole:
            {
                if (std::fabs(phi + lat_0) < EPS10)
                    return false;
                y = QUARTER_PI - phi * 0.5;
                y = 2 * (aspect == Aspect::SouthPole ? std::cos(y) : std::sin(y));
                x = y * std::sin(lam);
                y *= cos_lam;
                return true;
            }
        }
        return false;
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        if (sphere)
            return forwardSphere(lam, phi, x, y);

        const Float64 cos_lam = std::cos(lam);
        const Float64 sin_lam = std::sin(lam);
        Float64 q = authalicQ(std::sin(phi), e, one_es);
        Float64 sinb = 0;
        Float64 cosb = 0;
        Float64 b = 0;
        if (aspect == Aspect::Oblique || aspect == Aspect::Equatorial)
        {
            sinb = q / qp;
            const Float64 cosb2 = 1 - sinb * sinb;
            cosb = cosb2 > 0 ? std::sqrt(cosb2) : 0;
        }
        switch (aspect)
        {
            case Aspect::Oblique:
                b = 1 + sinb1 * sinb + cosb1 * cosb * cos_lam;
                break;
            case Aspect::Equatorial:
                b = 1 + cosb * cos_lam;
                break;
            case Aspect::NorthPole:
                b = HALF_PI + phi;
                q = qp - q;
                break;
            case Aspect::SouthPole:
                b = phi - HALF_PI;
                q = qp + q;
                break;
        }
        if (std::fabs(b) < EPS10)
            return false;
        switch (aspect)
        {
            case Aspect::Oblique:
                b = std::sqrt(2 / b);
                y = ymf * b * (cosb1 * sinb - sinb1 * cosb * cos_lam);
                x = xmf * b * cosb * sin_lam;
                break;
            case Aspect::Equatorial:
                b = std::sqrt(2 / (1 + cosb * cos_lam));
                y = b * sinb * ymf;
                x = xmf * b * cosb * sin_lam;
                break;
            case Aspect::NorthPole:
            case Aspect::SouthPole:
                if (q >= 1e-15)
                {
                    b = std::sqrt(q);
                    x = b * sin_lam;
                    y = cos_lam * (aspect == Aspect::SouthPole ? b : -b);
                }
                else
                {
                    x = 0;
                    y = 0;
                }
                break;
        }
        return true;
    }

    bool inverseSphere(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 rh = std::hypot(x, y);
        phi = rh * 0.5;
        if (phi > 1)
            return false;
        phi = 2 * std::asin(phi);
        Float64 sinz = 0;
        Float64 cosz = 0;
        if (aspect == Aspect::Oblique || aspect == Aspect::Equatorial)
        {
            sinz = std::sin(phi);
            cosz = std::cos(phi);
        }
        switch (aspect)
        {
            case Aspect::Equatorial:
                phi = std::fabs(rh) <= EPS10 ? 0 : std::asin(y * sinz / rh);
                x *= sinz;
                y = cosz * rh;
                break;
            case Aspect::Oblique:
                phi = std::fabs(rh) <= EPS10 ? lat_0 : std::asin(cosz * sinb1 + y * sinz * cosb1 / rh);
                x *= sinz * cosb1;
                y = (cosz - std::sin(phi) * sinb1) * rh;
                break;
            case Aspect::NorthPole:
                y = -y;
                phi = HALF_PI - phi;
                break;
            case Aspect::SouthPole:
                phi -= HALF_PI;
                break;
        }
        /// `y` is zero for the points 90 degrees to the east and to the west of the center, and for the center itself.
        if (y == 0 && (aspect == Aspect::Equatorial || aspect == Aspect::Oblique))
            lam = x == 0 ? 0 : (x < 0 ? -HALF_PI : HALF_PI);
        else
            lam = std::atan2(x, y);
        return std::isfinite(phi);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (sphere)
            return inverseSphere(x, y, lam, phi);

        Float64 ab = 0;
        switch (aspect)
        {
            case Aspect::Equatorial:
            case Aspect::Oblique:
            {
                x /= dd;
                y *= dd;
                const Float64 rho = std::hypot(x, y);
                if (rho < EPS10)
                {
                    lam = 0;
                    phi = lat_0;
                    return true;
                }
                const Float64 half = 0.5 * rho / rq;
                if (!(half <= 1))
                    return false;
                Float64 s_ce = 2 * std::asin(half);
                const Float64 c_ce = std::cos(s_ce);
                s_ce = std::sin(s_ce);
                x *= s_ce;
                if (aspect == Aspect::Oblique)
                {
                    ab = c_ce * sinb1 + y * s_ce * cosb1 / rho;
                    y = rho * cosb1 * c_ce - y * sinb1 * s_ce;
                }
                else
                {
                    ab = y * s_ce / rho;
                    y = rho * c_ce;
                }
                break;
            }
            case Aspect::NorthPole:
                y = -y;
                [[fallthrough]];
            case Aspect::SouthPole:
            {
                const Float64 q = x * x + y * y;
                if (q == 0)
                {
                    lam = 0;
                    phi = lat_0;
                    return true;
                }
                ab = 1 - q / qp;
                if (aspect == Aspect::SouthPole)
                    ab = -ab;
                break;
            }
        }
        lam = std::atan2(x, y);
        if (!(std::fabs(ab) <= 1 + 1e-12))
            return false;
        phi = latitudeFromAuthalic(std::asin(std::fmax(-1.0, std::fmin(1.0, ab))), es, e, one_es, qp);
        return true;
    }
};

/// Stereographic: Snyder, chapter 21.
struct Stereographic
{
    Aspect aspect = Aspect::Equatorial;
    bool sphere = false;
    Float64 lat_0 = 0;
    Float64 e = 0;
    Float64 akm1 = 0;
    Float64 sin_x1 = 0;
    Float64 cos_x1 = 1;

    static Float64 conformalTangent(Float64 phit, Float64 sin_phi, Float64 eccentricity)
    {
        sin_phi *= eccentricity;
        return std::tan(0.5 * (HALF_PI + phit)) * std::pow((1 - sin_phi) / (1 + sin_phi), 0.5 * eccentricity);
    }

    bool forwardSphere(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 sin_phi = std::sin(phi);
        const Float64 cos_phi = std::cos(phi);
        Float64 cos_lam = std::cos(lam);
        const Float64 sin_lam = std::sin(lam);
        switch (aspect)
        {
            case Aspect::Equatorial:
            case Aspect::Oblique:
            {
                y = aspect == Aspect::Equatorial ? 1 + cos_phi * cos_lam : 1 + sin_x1 * sin_phi + cos_x1 * cos_phi * cos_lam;
                if (y <= EPS10)
                    return false;
                y = akm1 / y;
                x = y * cos_phi * sin_lam;
                y *= aspect == Aspect::Equatorial ? sin_phi : cos_x1 * sin_phi - sin_x1 * cos_phi * cos_lam;
                return true;
            }
            case Aspect::NorthPole:
                cos_lam = -cos_lam;
                phi = -phi;
                [[fallthrough]];
            case Aspect::SouthPole:
            {
                if (std::fabs(phi - HALF_PI) < 1e-8)
                    return false;
                y = akm1 * std::tan(QUARTER_PI + 0.5 * phi);
                x = sin_lam * y;
                y *= cos_lam;
                return true;
            }
        }
        return false;
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        if (sphere)
            return forwardSphere(lam, phi, x, y);

        Float64 cos_lam = std::cos(lam);
        const Float64 sin_lam = std::sin(lam);
        Float64 sin_phi = std::sin(phi);
        Float64 sin_x = 0;
        Float64 cos_x = 0;
        if (aspect == Aspect::Oblique || aspect == Aspect::Equatorial)
        {
            const Float64 chi = 2 * std::atan(conformalTangent(phi, sin_phi, e)) - HALF_PI;
            sin_x = std::sin(chi);
            cos_x = std::cos(chi);
        }
        switch (aspect)
        {
            case Aspect::Oblique:
            {
                const Float64 denom = cos_x1 * (1 + sin_x1 * sin_x + cos_x1 * cos_x * cos_lam);
                if (denom == 0)
                    return false;
                const Float64 a = akm1 / denom;
                y = a * (cos_x1 * sin_x - sin_x1 * cos_x * cos_lam);
                x = a * cos_x;
                break;
            }
            case Aspect::Equatorial:
            {
                const Float64 denom = 1 + cos_x * cos_lam;
                if (denom == 0)
                    return false;
                const Float64 a = akm1 / denom;
                y = a * sin_x;
                x = a * cos_x;
                break;
            }
            case Aspect::SouthPole:
                phi = -phi;
                cos_lam = -cos_lam;
                sin_phi = -sin_phi;
                [[fallthrough]];
            case Aspect::NorthPole:
                if (std::fabs(phi - HALF_PI) < 1e-15)
                    x = 0;
                else
                    x = akm1 * isometricExp(phi, sin_phi, e);
                y = -x * cos_lam;
                break;
        }
        x = x * sin_lam;
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverseSphere(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 rh = std::hypot(x, y);
        Float64 c = 2 * std::atan(rh / akm1);
        const Float64 sinc = std::sin(c);
        const Float64 cosc = std::cos(c);
        lam = 0;
        switch (aspect)
        {
            case Aspect::Equatorial:
                phi = std::fabs(rh) <= EPS10 ? 0 : std::asin(y * sinc / rh);
                if (cosc != 0 || x != 0)
                    lam = std::atan2(x * sinc, cosc * rh);
                break;
            case Aspect::Oblique:
                phi = std::fabs(rh) <= EPS10 ? lat_0 : std::asin(cosc * sin_x1 + y * sinc * cos_x1 / rh);
                c = cosc - sin_x1 * std::sin(phi);
                if (c != 0 || x != 0)
                    lam = std::atan2(x * sinc * cos_x1, c * rh);
                break;
            case Aspect::NorthPole:
                y = -y;
                [[fallthrough]];
            case Aspect::SouthPole:
                phi = std::fabs(rh) <= EPS10 ? lat_0 : std::asin(aspect == Aspect::SouthPole ? -cosc : cosc);
                lam = (x == 0 && y == 0) ? 0 : std::atan2(x, y);
                break;
        }
        return std::isfinite(phi);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (sphere)
            return inverseSphere(x, y, lam, phi);

        const Float64 rho = std::hypot(x, y);
        Float64 tp = 0;
        Float64 phi_l = 0;
        Float64 halfpi = 0;
        Float64 halfe = 0;
        switch (aspect)
        {
            case Aspect::Oblique:
            case Aspect::Equatorial:
            {
                tp = 2 * std::atan2(rho * cos_x1, akm1);
                const Float64 cos_tp = std::cos(tp);
                const Float64 sin_tp = std::sin(tp);
                if (rho == 0)
                    phi_l = std::asin(cos_tp * sin_x1);
                else
                    phi_l = std::asin(cos_tp * sin_x1 + (y * sin_tp * cos_x1 / rho));
                tp = std::tan(0.5 * (HALF_PI + phi_l));
                x *= sin_tp;
                y = rho * cos_x1 * cos_tp - y * sin_x1 * sin_tp;
                halfpi = HALF_PI;
                halfe = 0.5 * e;
                break;
            }
            case Aspect::NorthPole:
                y = -y;
                [[fallthrough]];
            case Aspect::SouthPole:
                tp = -rho / akm1;
                phi_l = HALF_PI - 2 * std::atan(tp);
                halfpi = -HALF_PI;
                halfe = -0.5 * e;
                break;
        }
        /// The fixed-point iteration of Snyder (7-9), with the stopping rule of PROJ.
        for (int i = 0; i < 8; ++i)
        {
            const Float64 sin_phi = e * std::sin(phi_l);
            phi = 2 * std::atan(tp * std::pow((1 + sin_phi) / (1 - sin_phi), halfe)) - halfpi;
            if (std::fabs(phi_l - phi) < EPS10)
            {
                if (aspect == Aspect::SouthPole)
                    phi = -phi;
                lam = (x == 0 && y == 0) ? 0 : std::atan2(x, y);
                return true;
            }
            phi_l = phi;
        }
        return false;
    }
};

/// The double stereographic projection (of the Netherlands, Poland, Romania, New Brunswick):
/// the ellipsoid is mapped to the sphere of Gauss conformally, and the sphere to the plane stereographically.
struct DoubleStereographic
{
    Float64 e = 0;
    Float64 k_0 = 1;
    Float64 c = 1;
    Float64 k = 1;
    Float64 ratexp = 0;
    Float64 phic0 = 0;
    Float64 cosc0 = 1;
    Float64 sinc0 = 0;
    Float64 r2 = 2;

    static Float64 ratio(Float64 esinp, Float64 exponent)
    {
        return std::pow((1 - esinp) / (1 + esinp), exponent);
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        phi = 2 * std::atan(k * std::pow(std::tan(0.5 * phi + QUARTER_PI), c) * ratio(e * std::sin(phi), ratexp)) - HALF_PI;
        lam *= c;
        const Float64 sinc = std::sin(phi);
        const Float64 cosc = std::cos(phi);
        const Float64 cosl = std::cos(lam);
        const Float64 denom = 1 + sinc0 * sinc + cosc0 * cosc * cosl;
        if (denom == 0)
            return false;
        const Float64 scale = k_0 * r2 / denom;
        x = scale * cosc * std::sin(lam);
        y = scale * (cosc0 * sinc - sinc0 * cosc * cosl);
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        x /= k_0;
        y /= k_0;
        const Float64 rho = std::hypot(x, y);
        Float64 sphere_phi = phic0;
        Float64 sphere_lam = 0;
        if (rho != 0)
        {
            const Float64 angle = 2 * std::atan2(rho, r2);
            const Float64 sinc = std::sin(angle);
            const Float64 cosc = std::cos(angle);
            sphere_phi = std::asin(cosc * sinc0 + y * sinc * cosc0 / rho);
            sphere_lam = std::atan2(x * sinc, rho * cosc0 * cosc - y * sinc0 * sinc);
        }
        lam = sphere_lam / c;
        const Float64 num = std::pow(std::tan(0.5 * sphere_phi + QUARTER_PI) / k, 1 / c);
        for (int i = 0; i < 20; ++i)
        {
            phi = 2 * std::atan(num * ratio(e * std::sin(sphere_phi), -0.5 * e)) - HALF_PI;
            if (std::fabs(phi - sphere_phi) < 1e-14)
                return true;
            sphere_phi = phi;
        }
        return false;
    }
};

/// Gnomonic on a sphere: Snyder, chapter 22.
struct Gnomonic
{
    Aspect aspect = Aspect::Equatorial;
    Float64 lat_0 = 0;
    Float64 sinph0 = 0;
    Float64 cosph0 = 1;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 sin_phi = std::sin(phi);
        const Float64 cos_phi = std::cos(phi);
        Float64 cos_lam = std::cos(lam);
        switch (aspect)
        {
            case Aspect::Equatorial:
                y = cos_phi * cos_lam;
                break;
            case Aspect::Oblique:
                y = sinph0 * sin_phi + cosph0 * cos_phi * cos_lam;
                break;
            case Aspect::SouthPole:
                y = -sin_phi;
                break;
            case Aspect::NorthPole:
                y = sin_phi;
                break;
        }
        if (y <= EPS10)
            return false;
        y = 1 / y;
        x = y * cos_phi * std::sin(lam);
        switch (aspect)
        {
            case Aspect::Equatorial:
                y *= sin_phi;
                break;
            case Aspect::Oblique:
                y *= cosph0 * sin_phi - sinph0 * cos_phi * cos_lam;
                break;
            case Aspect::NorthPole:
                cos_lam = -cos_lam;
                [[fallthrough]];
            case Aspect::SouthPole:
                y *= cos_phi * cos_lam;
                break;
        }
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 rh = std::hypot(x, y);
        phi = std::atan(rh);
        const Float64 sinz = std::sin(phi);
        const Float64 cosz = std::sqrt(1 - sinz * sinz);
        if (std::fabs(rh) <= EPS10)
        {
            phi = lat_0;
            lam = 0;
            return true;
        }
        switch (aspect)
        {
            case Aspect::Oblique:
                phi = cosz * sinph0 + y * sinz * cosph0 / rh;
                phi = std::fabs(phi) >= 1 ? (phi > 0 ? HALF_PI : -HALF_PI) : std::asin(phi);
                y = (cosz - sinph0 * std::sin(phi)) * rh;
                x *= sinz * cosph0;
                break;
            case Aspect::Equatorial:
                phi = y * sinz / rh;
                phi = std::fabs(phi) >= 1 ? (phi > 0 ? HALF_PI : -HALF_PI) : std::asin(phi);
                y = cosz * rh;
                x *= sinz;
                break;
            case Aspect::SouthPole:
                phi -= HALF_PI;
                break;
            case Aspect::NorthPole:
                phi = HALF_PI - phi;
                y = -y;
                break;
        }
        lam = std::atan2(x, y);
        return true;
    }
};

/// Orthographic: Snyder, chapter 20, for a sphere; for an ellipsoid the projection of the ellipsoid
/// on the plane tangent at the center (the points keep their positions in space).
struct Orthographic
{
    Aspect aspect = Aspect::Equatorial;
    bool sphere = false;
    Float64 lat_0 = 0;
    Float64 sinph0 = 0;
    Float64 cosph0 = 1;
    Float64 es = 0;
    Float64 nu0 = 1;
    /// `+alpha` and `+k_0`: the plane is turned about the center and scaled (the local orthographic projection).
    Float64 k_0 = 1;
    Float64 sin_alpha = 0;
    Float64 cos_alpha = 1;
    /// The limb of the ellipsoid in the oblique aspect is the unit circle moved by `y_shift` and scaled by `y_scale` along Y.
    Float64 y_shift = 0;
    Float64 y_scale = 1;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 plain_x = 0;
        Float64 plain_y = 0;
        if (!forwardPlain(lam, phi, plain_x, plain_y))
            return false;
        x = (plain_x * cos_alpha - plain_y * sin_alpha) * k_0;
        y = (plain_x * sin_alpha + plain_y * cos_alpha) * k_0;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 plain_x = (x * cos_alpha + y * sin_alpha) / k_0;
        const Float64 plain_y = (-x * sin_alpha + y * cos_alpha) / k_0;
        return inversePlain(plain_x, plain_y, lam, phi);
    }

    bool forwardPlain(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 cos_phi = std::cos(phi);
        const Float64 sin_phi = std::sin(phi);
        Float64 cos_lam = std::cos(lam);
        if (!sphere)
        {
            /// The point must be on the visible half.
            if (sinph0 * sin_phi + cosph0 * cos_phi * cos_lam < -EPS10)
                return false;
            const Float64 nu = 1 / std::sqrt(1 - es * sin_phi * sin_phi);
            x = nu * cos_phi * std::sin(lam);
            y = nu * (sin_phi * cosph0 - cos_phi * sinph0 * cos_lam) + es * (nu0 * sinph0 - nu * sin_phi) * cosph0;
            return true;
        }
        switch (aspect)
        {
            case Aspect::Equatorial:
                if (cos_phi * cos_lam < -EPS10)
                    return false;
                y = sin_phi;
                break;
            case Aspect::Oblique:
                if (sinph0 * sin_phi + cosph0 * cos_phi * cos_lam < -EPS10)
                    return false;
                y = cosph0 * sin_phi - sinph0 * cos_phi * cos_lam;
                break;
            case Aspect::NorthPole:
                cos_lam = -cos_lam;
                [[fallthrough]];
            case Aspect::SouthPole:
                if (std::fabs(phi - lat_0) - EPS10 > HALF_PI)
                    return false;
                y = cos_phi * cos_lam;
                break;
        }
        x = cos_phi * std::sin(lam);
        return true;
    }

    bool inverseSphere(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 rh = std::hypot(x, y);
        Float64 sinc = rh;
        if (sinc > 1)
        {
            if (sinc - 1 > EPS10)
                return false;
            sinc = 1;
        }
        const Float64 cosc = std::sqrt(1 - sinc * sinc);
        if (std::fabs(rh) <= EPS10)
        {
            phi = lat_0;
            lam = 0;
            return true;
        }
        switch (aspect)
        {
            case Aspect::NorthPole:
                y = -y;
                phi = std::acos(sinc);
                break;
            case Aspect::SouthPole:
                phi = -std::acos(sinc);
                break;
            case Aspect::Equatorial:
                phi = y * sinc / rh;
                x *= sinc;
                y = cosc * rh;
                phi = std::fabs(phi) >= 1 ? (phi < 0 ? -HALF_PI : HALF_PI) : std::asin(phi);
                break;
            case Aspect::Oblique:
                phi = cosc * sinph0 + y * sinc * cosph0 / rh;
                y = (cosc - sinph0 * phi) * rh;
                x *= sinc * cosph0;
                phi = std::fabs(phi) >= 1 ? (phi < 0 ? -HALF_PI : HALF_PI) : std::asin(phi);
                break;
        }
        if (y == 0 && (aspect == Aspect::Oblique || aspect == Aspect::Equatorial))
            lam = x == 0 ? 0 : (x < 0 ? -HALF_PI : HALF_PI);
        else
            lam = std::atan2(x, y);
        return true;
    }

    bool inversePlain(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (sphere)
            return inverseSphere(x, y, lam, phi);

        /// The polar and the equatorial aspects have closed forms, as in PROJ.
        static constexpr Float64 limb_tolerance = 1e-14;
        if (aspect == Aspect::NorthPole || aspect == Aspect::SouthPole)
        {
            /// x = nu cos(phi) sin(lam) and y = -+ nu cos(phi) cos(lam), so x^2 + y^2 = cos^2(phi) / (1 - es sin^2(phi)).
            /// The coordinates of the plane do not tell a point closer than a meter to the limb from the limb: there
            /// a few units of the last place of them are a meter of the latitude. Such a point is on the limb,
            /// so that the points of the limb are returned as they are, whatever the rounding of the projection was.
            const Float64 rh2 = x * x + y * y;
            if (rh2 >= 1 - limb_tolerance)
            {
                if (rh2 - 1 > EPS10)
                    return false;
                phi = 0;
            }
            else
            {
                phi = std::acos(std::sqrt(rh2 * (1 - es) / (1 - es * rh2)));
                if (aspect == Aspect::SouthPole)
                    phi = -phi;
            }
            lam = std::atan2(x, aspect == Aspect::NorthPole ? -y : y);
            return true;
        }
        if (aspect == Aspect::Equatorial)
        {
            /// x = nu cos(phi) sin(lam) and y = nu sin(phi) (1 - es). The limb is an ellipse with the semi-axes 1 and b / a.
            if (x * x + y * y / (1 - es) > 1 + 1e-11)
                return false;
            const Float64 ratio = (1 - es) / y;
            const Float64 sin_phi2 = y == 0 ? 0 : 1 / (ratio * ratio + es);
            /// A point closer than a meter to a pole is the pole, for the same reason. PROJ takes every point closer
            /// than 20 meters for it.
            if (sin_phi2 >= 1 - limb_tolerance)
            {
                phi = y > 0 ? HALF_PI : -HALF_PI;
                lam = 0;
                return true;
            }
            phi = std::asin(std::sqrt(sin_phi2));
            if (y < 0)
                phi = -phi;
            const Float64 sin_lam = x * std::sqrt((1 - es * sin_phi2) / (1 - sin_phi2));
            if (std::fabs(sin_lam) - 1 > -limb_tolerance)
                lam = x > 0 ? HALF_PI : -HALF_PI;
            else
                lam = std::asin(sin_lam);
            return true;
        }

        /// The oblique aspect. The limb is an ellipse: the one of the sphere, moved and compressed along the meridian
        /// of the center. The inverse on the sphere of the point in that ellipse is the first approximation
        /// (EPSG guidance note 7-2, 3.3.5, and PROJ); Newton's method on the two equations refines it.
        const Float64 y_recentered = (y - y_shift) / y_scale;
        if (x * x + y_recentered * y_recentered > 1 + 1e-11)
            return false;
        if (!inverseSphere(x, y_recentered, lam, phi))
            return false;

        /// The residual that only rounding errors leave is a few units of the last place of coordinates that are below 1.
        static constexpr Float64 residual_of_rounding = 1e-12;
        Float64 best_residual = std::numeric_limits<Float64>::infinity();
        Float64 best_lam = lam;
        Float64 best_phi = phi;
        for (int i = 0; i < 30; ++i)
        {
            const Float64 sin_phi = std::sin(phi);
            const Float64 cos_phi = std::cos(phi);
            const Float64 sin_lam = std::sin(lam);
            const Float64 cos_lam = std::cos(lam);
            const Float64 nu = 1 / std::sqrt(1 - es * sin_phi * sin_phi);
            const Float64 rho = (1 - es) * nu * nu * nu;
            const Float64 fx = nu * cos_phi * sin_lam - x;
            const Float64 fy = nu * (sin_phi * cosph0 - cos_phi * sinph0 * cos_lam) + es * (nu0 * sinph0 - nu * sin_phi) * cosph0 - y;

            /// Close to the limb the determinant is small, and the corrections are the rounding errors of the residual
            /// divided by it, which no limit on the corrections can be below. There the iteration has converged when
            /// the residual, already as small as rounding makes it, does not decrease any more.
            const Float64 residual = std::max(std::fabs(fx), std::fabs(fy));
            if (residual >= best_residual && best_residual < residual_of_rounding)
            {
                lam = best_lam;
                phi = best_phi;
                return isVisible(lam, phi);
            }
            if (residual < best_residual)
            {
                best_residual = residual;
                best_lam = lam;
                best_phi = phi;
            }

            const Float64 dx_dlam = nu * cos_phi * cos_lam;
            const Float64 dx_dphi = -rho * sin_phi * sin_lam;
            const Float64 dy_dlam = nu * cos_phi * sinph0 * sin_lam;
            const Float64 dy_dphi = rho * (cos_phi * cosph0 + sin_phi * sinph0 * cos_lam);
            const Float64 det = dx_dlam * dy_dphi - dx_dphi * dy_dlam;
            if (det == 0 || !std::isfinite(det))
                break;
            const Float64 d_lam = (fx * dy_dphi - fy * dx_dphi) / det;
            const Float64 d_phi = (fy * dx_dlam - fx * dy_dlam) / det;
            lam -= d_lam;
            phi -= d_phi;
            /// A step over a pole comes down on the other side of it.
            if (std::fabs(phi) > HALF_PI)
            {
                phi = phi > 0 ? PI - phi : -PI - phi;
                lam = wrapLongitude(lam + PI);
            }
            if (std::fabs(d_lam) < 1e-14 && std::fabs(d_phi) < 1e-14)
                return isVisible(lam, phi);
        }

        /// The determinant is zero on the limb itself, and the corrections can stay large next to it.
        /// The best point is the answer if it is projected to the given one as exactly as the numbers allow.
        if (best_residual < residual_of_rounding)
        {
            lam = best_lam;
            phi = best_phi;
            return isVisible(lam, phi);
        }
        return false;
    }

    /// The point is on the half of the ellipsoid that the projection shows.
    [[nodiscard]] bool isVisible(Float64 lam, Float64 phi) const
    {
        return sinph0 * std::sin(phi) + cosph0 * std::cos(phi) * std::cos(lam) >= -EPS10;
    }
};

/// Azimuthal equidistant: Snyder, chapter 25. For an ellipsoid only the polar aspect:
/// the other ones need the geodesic from the center to every point.
struct AzimuthalEquidistant
{
    Aspect aspect = Aspect::Equatorial;
    bool sphere = false;
    Float64 lat_0 = 0;
    Float64 sinph0 = 0;
    Float64 cosph0 = 1;
    Float64 mp = 0;
    MeridianArc arc;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 cos_lam = std::cos(lam);
        if (!sphere)
        {
            if (aspect == Aspect::NorthPole)
                cos_lam = -cos_lam;
            const Float64 rho = std::fabs(mp - arc.length(phi));
            x = rho * std::sin(lam);
            y = rho * cos_lam;
            return true;
        }
        const Float64 sin_phi = std::sin(phi);
        const Float64 cos_phi = std::cos(phi);
        switch (aspect)
        {
            case Aspect::Equatorial:
            case Aspect::Oblique:
            {
                /// `c` is the angular distance from the center. Its sine from `hypot` and the angle from `atan2` keep
                /// the digits near the center and near the opposite point, where the arccosine of the cosine loses them:
                /// 11 meters from the opposite point it is wrong by hundreds of meters (PROJ does the same since 9.9).
                const Float64 sin_lam = std::sin(lam);
                const Float64 cos_phi_cos_lam = cos_phi * cos_lam;
                const Float64 cosc = aspect == Aspect::Equatorial ? cos_phi_cos_lam : sinph0 * sin_phi + cosph0 * cos_phi_cos_lam;
                const Float64 t = aspect == Aspect::Equatorial ? sin_phi : cosph0 * sin_phi - sinph0 * cos_phi_cos_lam;
                const Float64 sinc = std::hypot(cos_phi * sin_lam, t);
                /// The opposite point is the whole boundary circle.
                if (cosc < 1e-14 - 1)
                    return false;
                /// c / sin(c), which is 1 at the center.
                const Float64 k = sinc == 0 ? 1 : std::atan2(sinc, cosc) / sinc;
                x = k * cos_phi * sin_lam;
                y = k * t;
                return true;
            }
            case Aspect::NorthPole:
                phi = -phi;
                cos_lam = -cos_lam;
                [[fallthrough]];
            case Aspect::SouthPole:
                if (std::fabs(phi - HALF_PI) < EPS10)
                    return false;
                y = HALF_PI + phi;
                x = y * std::sin(lam);
                y *= cos_lam;
                return true;
        }
        return false;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        Float64 c = std::hypot(x, y);
        if (!sphere)
        {
            if (c < EPS10)
            {
                phi = lat_0;
                lam = 0;
                return true;
            }
            phi = arc.latitude(aspect == Aspect::NorthPole ? mp - c : mp + c);
            lam = std::atan2(x, aspect == Aspect::NorthPole ? -y : y);
            return true;
        }
        if (c > PI)
        {
            if (c - EPS10 > PI)
                return false;
            c = PI;
        }
        else if (c < EPS10)
        {
            phi = lat_0;
            lam = 0;
            return true;
        }
        if (aspect == Aspect::Oblique || aspect == Aspect::Equatorial)
        {
            const Float64 sinc = std::sin(c);
            const Float64 cosc = std::cos(c);
            if (aspect == Aspect::Equatorial)
            {
                if (!arcsineTolerant(y * sinc / c, phi))
                    return false;
                x *= sinc;
                y = cosc * c;
            }
            else
            {
                if (!arcsineTolerant(cosc * sinph0 + y * sinc * cosph0 / c, phi))
                    return false;
                y = (cosc - sinph0 * std::sin(phi)) * c;
                x *= sinc * cosph0;
            }
            /// `y` is zero for the points 90 degrees to the east and to the west of the center.
            if (y == 0)
                lam = x == 0 ? 0 : (x < 0 ? -HALF_PI : HALF_PI);
            else
                lam = std::atan2(x, y);
        }
        else if (aspect == Aspect::NorthPole)
        {
            phi = HALF_PI - c;
            lam = std::atan2(x, -y);
        }
        else
        {
            phi = c - HALF_PI;
            lam = std::atan2(x, y);
        }
        return true;
    }
};

template <typename Formulas>
std::unique_ptr<ProjectionMethod> make(const Formulas & formulas)
{
    return std::make_unique<ProjectionMethodOf<Formulas>>(formulas);
}

std::unique_ptr<ProjectionMethod> makeStereographic(std::string_view name, const ProjectionSetup & setup, Float64 lat_ts)
{
    const ProjectionEllipsoid & ellipsoid = setup.ellipsoid;
    const Float64 e = ellipsoid.e;
    const Float64 phi0 = setup.lat_0;
    const Float64 k_0 = setup.k_0;
    checkCenter(name, phi0);

    Stereographic res;
    res.aspect = aspectOf(phi0);
    res.sphere = ellipsoid.isSphere();
    res.lat_0 = phi0;
    res.e = e;
    const Float64 phits = std::fabs(lat_ts);
    const bool polar = res.aspect == Aspect::NorthPole || res.aspect == Aspect::SouthPole;
    if (!res.sphere)
    {
        if (polar)
        {
            if (std::fabs(phits - HALF_PI) < EPS10)
                res.akm1 = 2 * k_0 / std::sqrt(std::pow(1 + e, 1 + e) * std::pow(1 - e, 1 - e));
            else
            {
                Float64 t = std::sin(phits);
                res.akm1 = std::cos(phits) / isometricExp(phits, t, e);
                t *= e;
                res.akm1 /= std::sqrt(1 - t * t);
            }
        }
        else
        {
            Float64 t = std::sin(phi0);
            const Float64 chi = 2 * std::atan(Stereographic::conformalTangent(phi0, t, e)) - HALF_PI;
            t *= e;
            res.akm1 = 2 * k_0 * std::cos(phi0) / std::sqrt(1 - t * t);
            res.sin_x1 = std::sin(chi);
            res.cos_x1 = std::cos(chi);
        }
    }
    else
    {
        if (res.aspect == Aspect::Oblique)
        {
            res.sin_x1 = std::sin(phi0);
            res.cos_x1 = std::cos(phi0);
        }
        if (polar)
            res.akm1 = std::fabs(phits - HALF_PI) >= EPS10 ? std::cos(phits) / std::tan(QUARTER_PI - 0.5 * phits) : 2 * k_0;
        else
            res.akm1 = 2 * k_0;
    }
    if (!(res.akm1 > 0) || !std::isfinite(res.akm1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid parameters of the projection `{}`: the scale is not positive", name);
    return make(res);
}

}

std::unique_ptr<ProjectionMethod> createAzimuthalProjectionMethod(std::string_view name, ProjectionSetup & setup)
{
    const ProjectionParameters & parameters = setup.parameters;
    ProjectionEllipsoid & ellipsoid = setup.ellipsoid;
    const Float64 e = ellipsoid.e;
    const Float64 es = ellipsoid.es;
    const Float64 phi0 = setup.lat_0;

    if (name == "laea")
    {
        checkCenter(name, phi0);
        LambertAzimuthalEqualArea res;
        res.aspect = aspectOf(phi0);
        res.sphere = ellipsoid.isSphere();
        res.lat_0 = phi0;
        res.e = e;
        res.es = es;
        res.one_es = ellipsoid.one_es;
        if (!res.sphere)
        {
            res.qp = authalicQ(1.0, e, ellipsoid.one_es);
            switch (res.aspect)
            {
                case Aspect::NorthPole:
                case Aspect::SouthPole:
                    res.dd = 1;
                    break;
                case Aspect::Equatorial:
                    res.rq = std::sqrt(0.5 * res.qp);
                    res.dd = 1 / res.rq;
                    res.xmf = 1;
                    res.ymf = 0.5 * res.qp;
                    break;
                case Aspect::Oblique:
                {
                    res.rq = std::sqrt(0.5 * res.qp);
                    const Float64 sin_phi = std::sin(phi0);
                    res.sinb1 = authalicQ(sin_phi, e, ellipsoid.one_es) / res.qp;
                    res.cosb1 = std::sqrt(1 - res.sinb1 * res.sinb1);
                    res.dd = std::cos(phi0) / (std::sqrt(1 - es * sin_phi * sin_phi) * res.rq * res.cosb1);
                    res.xmf = res.rq;
                    res.ymf = res.xmf / res.dd;
                    res.xmf *= res.dd;
                    break;
                }
            }
        }
        else if (res.aspect == Aspect::Oblique)
        {
            res.sinb1 = std::sin(phi0);
            res.cosb1 = std::cos(phi0);
        }
        return make(res);
    }

    if (name == "stere")
    {
        Float64 lat_ts = HALF_PI;
        if (parameters.has("lat_ts"))
        {
            lat_ts = parameters.angle("lat_ts");
            if (std::fabs(std::fabs(phi0) - HALF_PI) < EPS10)
            {
                /// The polar aspect with a latitude of true scale: PostGIS takes the pole from the sign of that latitude
                /// (the definition of EPSG), whatever `lat_0` says, and refuses a scale factor next to it
                /// unless that latitude is the pole of `lat_0` itself.
                const bool other_pole = (lat_ts < 0) != (phi0 < 0);
                setup.lat_0 = lat_ts < 0 ? -HALF_PI : HALF_PI;
                if ((other_pole || std::fabs(std::fabs(lat_ts) - HALF_PI) >= EPS10) && setup.k_0 != 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid parameters of the projection `stere`: "
                        "both the latitude of true scale (`lat_ts`) and the scale factor (`k_0`) are given");
            }
        }
        return makeStereographic(name, setup, lat_ts);
    }

    if (name == "ups")
    {
        if (ellipsoid.isSphere())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The projection `ups` needs an ellipsoid, not a sphere");
        /// Unlike the one of `utm`, this flag is read by the projection of PROJ: `+south=F` is the northern pole.
        setup.lat_0 = parameters.flag("south") ? -HALF_PI : HALF_PI;
        setup.k_0 = 0.994;
        setup.x_0 = 2000000.0;
        setup.y_0 = 2000000.0;
        setup.lon_0 = 0;
        return makeStereographic(name, setup, HALF_PI);
    }

    if (name == "sterea")
    {
        checkCenter(name, phi0);
        DoubleStereographic res;
        res.e = e;
        res.k_0 = setup.k_0;
        const Float64 sin_phi = std::sin(phi0);
        Float64 cos_phi = std::cos(phi0);
        cos_phi *= cos_phi;
        const Float64 radius = std::sqrt(1 - es) / (1 - es * sin_phi * sin_phi);
        res.c = std::sqrt(1 + es * cos_phi * cos_phi / (1 - es));
        res.phic0 = std::asin(sin_phi / res.c);
        res.ratexp = 0.5 * res.c * e;
        const Float64 ratio = DoubleStereographic::ratio(e * sin_phi, res.ratexp);
        if (0.5 * phi0 + QUARTER_PI < 1e-10)
            res.k = 1 / ratio;
        else
            res.k = std::tan(0.5 * res.phic0 + QUARTER_PI) / (std::pow(std::tan(0.5 * phi0 + QUARTER_PI), res.c) * ratio);
        if (!(res.k > 0) || !std::isfinite(res.k))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `lat_0` of the projection `sterea`: the center must not be at a pole");
        res.sinc0 = std::sin(res.phic0);
        res.cosc0 = std::cos(res.phic0);
        res.r2 = 2 * radius;
        return make(res);
    }

    if (name == "gnom")
    {
        checkCenter(name, phi0);
        if (!ellipsoid.isSphere())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The projection `gnom` is implemented for a sphere only: give the radius as `+R`");
        Gnomonic res;
        res.aspect = aspectOf(phi0);
        res.lat_0 = phi0;
        res.sinph0 = std::sin(phi0);
        res.cosph0 = std::cos(phi0);
        return make(res);
    }

    if (name == "ortho")
    {
        checkCenter(name, phi0);
        Orthographic res;
        res.aspect = aspectOf(phi0);
        res.sphere = ellipsoid.isSphere();
        res.lat_0 = phi0;
        res.sinph0 = std::sin(phi0);
        res.cosph0 = std::cos(phi0);
        res.es = es;
        res.nu0 = 1 / std::sqrt(1 - es * res.sinph0 * res.sinph0);
        res.y_shift = es * res.nu0 * res.sinph0 * res.cosph0;
        res.y_scale = 1 / std::sqrt(1 - es * res.cosph0 * res.cosph0);
        res.k_0 = setup.k_0;
        const Float64 alpha = parameters.angle("alpha");
        res.sin_alpha = std::sin(alpha);
        res.cos_alpha = std::cos(alpha);
        return make(res);
    }

    if (name == "aeqd")
    {
        checkCenter(name, phi0);
        AzimuthalEquidistant res;
        res.aspect = aspectOf(phi0);
        res.sphere = ellipsoid.isSphere();
        res.lat_0 = phi0;
        res.sinph0 = std::sin(phi0);
        res.cosph0 = std::cos(phi0);
        if (!res.sphere)
        {
            if (res.aspect != Aspect::NorthPole && res.aspect != Aspect::SouthPole)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The projection `aeqd` on an ellipsoid is implemented for the polar aspect only (`+lat_0=90` or `+lat_0=-90`); "
                    "for another center give a sphere as `+R`");
            res.arc = MeridianArc(ellipsoid.n, es);
            res.mp = res.arc.length(res.aspect == Aspect::NorthPole ? HALF_PI : -HALF_PI);
        }
        return make(res);
    }

    return nullptr;
}

}

}
